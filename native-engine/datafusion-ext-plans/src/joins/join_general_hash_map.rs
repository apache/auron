// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    fmt::{Debug, Formatter},
    io::{Read, Write},
};

use arrow::{
    array::{Array, ArrayRef},
    buffer::NullBuffer,
};
use datafusion::{common::Result, physical_plan::metrics::Time};
use datafusion_ext_commons::{
    SliceAsRawBytes, UninitializedInit,
    io::{read_len, write_len},
    prefetch_read_data, unchecked,
};
use fearless_simd::{Level, Simd, dispatch, prelude::*, u32x8};
use itertools::Itertools;
use unchecked_index::UncheckedIndex;

use super::join_hash_map::{
    JoinHashMap, JoinHashMapData, MapValue, join_create_hashes, write_table_header,
};

use crate::common::timer_helper::TimerHelper;

pub struct JoinGeneralHashMap {
    data: JoinHashMapData,
    table: Table,
}

impl Debug for JoinGeneralHashMap {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "JoinGeneralHashMap(..)")
    }
}

impl JoinGeneralHashMap {
    pub(super) fn create(data: JoinHashMapData) -> Result<Self> {
        let table = Table::create_from_key_columns(data.num_rows(), data.key_columns())?;
        Ok(Self { data, table })
    }

    pub(super) fn create_with_hashes(data: JoinHashMapData, hashes: Vec<u32>) -> Result<Self> {
        let table =
            Table::create_from_key_columns_and_hashes(data.num_rows(), data.key_columns(), hashes)?;
        Ok(Self { data, table })
    }

    pub(super) fn read_from(data: JoinHashMapData, bytes: &[u8]) -> Result<Self> {
        Ok(Self {
            data,
            table: Table::read_from(bytes)?,
        })
    }
}

impl JoinHashMap for JoinGeneralHashMap {
    fn data(&self) -> &JoinHashMapData {
        &self.data
    }

    fn mapped_indices(&self) -> &[u32] {
        self.table.mapped_indices.as_slice()
    }

    fn num_valid_items(&self) -> usize {
        self.table.num_valid_items
    }

    fn exact_key_matches(&self) -> bool {
        false
    }

    fn probe_batch(
        &self,
        num_rows: usize,
        keys: &[ArrayRef],
        hash_time: &Time,
        search_time: &Time,
    ) -> Result<Vec<MapValue>> {
        let hashes = hash_time.with_timer(|| join_create_hashes(num_rows, keys));
        let valids = keys
            .iter()
            .map(|col| col.logical_nulls())
            .reduce(|a, b| NullBuffer::union(a.as_ref(), b.as_ref()))
            .flatten();
        search_time.with_timer(|| {
            Ok(if let Some(valids) = valids {
                let hashes = hashes
                    .into_iter()
                    .enumerate()
                    .filter_map(|(row, hash)| valids.is_valid(row).then_some(hash))
                    .collect();
                let mut values = self.table.lookup_many(hashes).into_iter();
                (0..num_rows)
                    .map(|row| {
                        if valids.is_valid(row) {
                            values.next().expect("valid probe map value")
                        } else {
                            MapValue::EMPTY
                        }
                    })
                    .collect()
            } else {
                self.table.lookup_many(hashes)
            })
        })
    }

    fn write_table(&self, w: &mut dyn Write) -> Result<()> {
        write_table_header(w, 0)?;
        self.table.write_to(w)
    }
}

const MAP_VALUE_GROUP_SIZE: usize = 8;

#[derive(Clone, Copy, Default)]
#[repr(align(64))] // ensure one group can be cached into a cache line
struct MapValueGroup {
    hashes: [u32; MAP_VALUE_GROUP_SIZE],
    values: [MapValue; MAP_VALUE_GROUP_SIZE],
}
const _MAP_VALUE_GROUP_SIZE_CHECKER: [(); 64] = [(); size_of::<MapValueGroup>()];

pub(super) struct Table {
    num_valid_items: usize,
    map_mod_bits: u32,
    map: UncheckedIndex<Vec<MapValueGroup>>,
    mapped_indices: UncheckedIndex<Vec<u32>>,
}

impl Table {
    pub(super) fn create_from_key_columns(
        num_rows: usize,
        key_columns: &[ArrayRef],
    ) -> Result<Self> {
        assert!(
            num_rows < 1073741824,
            "join hash table: number of rows exceeded 2^30: {num_rows}"
        );
        let hashes = join_create_hashes(num_rows, key_columns);
        Self::create_from_key_columns_and_hashes(num_rows, key_columns, hashes)
    }

    pub(super) fn create_from_key_columns_and_hashes(
        num_rows: usize,
        key_columns: &[ArrayRef],
        hashes: Vec<u32>,
    ) -> Result<Self> {
        dispatch!(Level::new(), simd => Self::create_from_key_columns_and_hashes_impl(simd, num_rows, key_columns, hashes))
    }

    #[inline(always)]
    fn create_from_key_columns_and_hashes_impl<S: Simd>(
        simd: S,
        num_rows: usize,
        key_columns: &[ArrayRef],
        hashes: Vec<u32>,
    ) -> Result<Self> {
        assert!(
            num_rows < 1073741824,
            "join hash table: number of rows exceeded 2^30: {num_rows}"
        );

        let key_nulls: Vec<_> = key_columns
            .iter()
            .filter_map(|col| col.logical_nulls())
            .collect();
        let key_is_valid = |row_idx| key_nulls.iter().all(|nulls| nulls.is_valid(row_idx));
        let mut mapped_indices = unchecked!(vec![]);
        let mut num_valid_items = 0;

        // collect map items
        let mut map_items = unchecked!(vec![]);
        for (hash, chunk) in hashes
            .into_iter()
            .enumerate()
            .filter(|(idx, _)| key_is_valid(*idx))
            .map(|(idx, hash)| {
                num_valid_items += 1;
                (idx as u32, hash)
            })
            .sorted_unstable_by_key(|&(idx, hash)| (hash, idx))
            .chunk_by(|(_, hash)| *hash)
            .into_iter()
        {
            let pos = mapped_indices.len() as u32;
            mapped_indices.push(0);
            mapped_indices.extend(chunk.map(|(idx, _hash)| idx));

            let start = pos + 1;
            let len = mapped_indices.len() as u32 - start;
            mapped_indices[pos as usize] = len;

            map_items.push((
                hash,
                match len {
                    0 => unreachable!(),
                    1 => {
                        let single = mapped_indices.pop().expect("missing index");
                        let _len = mapped_indices.pop().expect("missing length");
                        MapValue::new_single(single)
                    }
                    _ => MapValue::new_range(start),
                },
            ));
        }

        // build map
        let map_mod_bits = (map_items.len().max(128) * 2 / MAP_VALUE_GROUP_SIZE)
            .next_power_of_two()
            .trailing_zeros();
        let mut map = unchecked!(vec![MapValueGroup::default(); 1usize << map_mod_bits]);
        let zeros = u32x8::splat(simd, 0);

        macro_rules! entries {
            [$i:expr] => (map_items[$i].0 % (1 << map_mod_bits))
        }

        const PREFETCH_AHEAD: usize = 4;
        for i in 0..map_items.len() {
            if i + PREFETCH_AHEAD < map_items.len() {
                prefetch_read_data!(&map[entries![i + PREFETCH_AHEAD] as usize]);
            }

            let mut e = entries![i] as usize;
            loop {
                let empty_bits = u32x8::from_slice(simd, &map[e].hashes)
                    .simd_eq(zeros)
                    .to_bitmask();
                if empty_bits != 0 {
                    let empty_pos = empty_bits.trailing_zeros() as usize;
                    map[e].hashes[empty_pos] = map_items[i].0;
                    map[e].values[empty_pos] = map_items[i].1;
                    break;
                }
                e += 1;
                e %= 1 << map_mod_bits;
            }
        }

        Ok(Table {
            num_valid_items,
            map_mod_bits,
            map,
            mapped_indices,
        })
    }

    pub fn read_from(mut r: impl Read) -> Result<Self> {
        // read map
        let num_valid_items = read_len(&mut r)?;
        let map_mod_bits = read_len(&mut r)? as u32;
        let mut map = Vec::uninitialized_init(1usize << map_mod_bits);
        r.read_exact(map.as_raw_bytes_mut())?;

        // read mapped indices
        let mapped_indices_len = read_len(&mut r)?;
        let mut mapped_indices = Vec::with_capacity(mapped_indices_len);
        for _ in 0..mapped_indices_len {
            mapped_indices.push(read_len(&mut r)? as u32);
        }

        Ok(Self {
            num_valid_items,
            map_mod_bits,
            map: unchecked!(map),
            mapped_indices: unchecked!(mapped_indices),
        })
    }

    pub fn write_to(&self, mut w: impl Write) -> Result<()> {
        // write map
        write_len(self.num_valid_items, &mut w)?;
        write_len(self.map_mod_bits as usize, &mut w)?;
        w.write_all(self.map.as_raw_bytes())?;

        // write mapped indices
        write_len(self.mapped_indices.len(), &mut w)?;
        for &v in self.mapped_indices.as_slice() {
            write_len(v as usize, &mut w)?;
        }
        Ok(())
    }

    pub fn lookup_many(&self, hashes: Vec<u32>) -> Vec<MapValue> {
        dispatch!(Level::new(), simd => self.lookup_many_impl(simd, hashes))
    }

    #[inline(always)]
    fn lookup_many_impl<S: Simd>(&self, simd: S, hashes: Vec<u32>) -> Vec<MapValue> {
        let mut hashes = unchecked!(hashes);
        const PREFETCH_AHEAD: usize = 4;
        let zeros = u32x8::splat(simd, 0);

        macro_rules! entries {
            [$i:expr] => (hashes[$i] % (1 << self.map_mod_bits))
        }

        macro_rules! prefetch_at {
            ($i:expr) => {{
                if $i < hashes.len() {
                    prefetch_read_data!(&self.map[entries!($i) as usize]);
                }
            }};
        }

        for i in 0..PREFETCH_AHEAD {
            prefetch_at!(i);
        }

        for i in 0..hashes.len() {
            prefetch_at!(i + PREFETCH_AHEAD);
            let mut e = entries![i] as usize;
            loop {
                let group_hashes = u32x8::from_slice(simd, &self.map[e].hashes);
                let hash_matched = group_hashes.simd_eq(u32x8::splat(simd, hashes[i]));
                let empty = group_hashes.simd_eq(zeros);
                let bits = (hash_matched | empty).to_bitmask();

                if bits != 0 {
                    let pos = bits.trailing_zeros() as usize;
                    hashes[i] = unsafe {
                        // safety: transmute MapValue(u32) to u32
                        std::mem::transmute(self.map[e].values[pos])
                    };
                    break;
                }
                e += 1;
                e %= 1 << self.map_mod_bits;
            }
        }

        unsafe {
            // safety: transmute Vec<u32> to Vec<MapValue(u32)>
            std::mem::transmute(hashes)
        }
    }
}
