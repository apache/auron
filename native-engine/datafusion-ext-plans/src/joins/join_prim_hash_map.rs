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
    io::{Cursor, Read, Write},
};

use arrow::{
    array::{Array, ArrayRef, PrimitiveArray, as_primitive_array},
    datatypes::*,
};
use datafusion::{common::Result, physical_plan::metrics::Time};
use datafusion_ext_commons::prefetch_read_data;
use fearless_simd::{Level, Simd, dispatch, i64x4, prelude::*, u32x4};

use super::join_hash_map::{JoinHashMap, JoinHashMapData, MapValue, write_table_header};

use crate::common::{
    prim_hash::{GROUP_SLOTS, WidenToI64, entry_of, num_groups},
    timer_helper::TimerHelper,
};

#[derive(Clone, Copy)]
#[repr(C, align(64))]
struct PrimGroup {
    keys: [i64; GROUP_SLOTS],
    values: [u32; GROUP_SLOTS],
    _pad: [u8; 16],
}

impl PrimGroup {
    const EMPTY: Self = Self {
        keys: [0; GROUP_SLOTS],
        values: [0; GROUP_SLOTS],
        _pad: [0; 16],
    };
}
const _PRIM_GROUP_SIZE_CHECKER: [(); 64] = [(); size_of::<PrimGroup>()];

struct PrimTable {
    key_type: DataType,
    num_valid_items: usize,
    groups: Vec<PrimGroup>,
    mapped_indices: Vec<u32>,
}

pub(super) fn supports_key_columns(key_columns: &[ArrayRef]) -> bool {
    key_columns.len() == 1
        && matches!(
            key_columns[0].data_type(),
            DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
        )
}

pub struct JoinPrimHashMap {
    data: JoinHashMapData,
    table: PrimTable,
}

impl Debug for JoinPrimHashMap {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "JoinPrimHashMap(..)")
    }
}

impl JoinPrimHashMap {
    pub(super) fn create(data: JoinHashMapData) -> Result<Self> {
        let table = PrimTable::create_from_key_columns(data.num_rows(), data.key_columns())?;
        Ok(Self { data, table })
    }

    pub(super) fn read_from(
        data: JoinHashMapData,
        bytes: &[u8],
        key_type: DataType,
    ) -> Result<Self> {
        Ok(Self {
            data,
            table: PrimTable::read_from(bytes, key_type)?,
        })
    }
}

impl JoinHashMap for JoinPrimHashMap {
    fn data(&self) -> &JoinHashMapData {
        &self.data
    }
    fn mapped_indices(&self) -> &[u32] {
        self.table.mapped_indices()
    }
    fn num_valid_items(&self) -> usize {
        self.table.num_valid_items()
    }
    fn exact_key_matches(&self) -> bool {
        true
    }
    fn probe_batch(
        &self,
        _num_rows: usize,
        keys: &[ArrayRef],
        _hash_time: &Time,
        search_time: &Time,
    ) -> Result<Vec<MapValue>> {
        search_time.with_timer(|| self.table.lookup_keys(keys))
    }
    fn write_table(&self, w: &mut dyn Write) -> Result<()> {
        write_table_header(w, 1)?;
        self.table.write_to(w)
    }
}

impl PrimTable {
    pub(super) fn create_from_key_columns(
        num_rows: usize,
        key_columns: &[ArrayRef],
    ) -> Result<Self> {
        assert!(
            num_rows < 1 << 30,
            "join hash table: number of rows exceeded 2^30: {num_rows}"
        );
        macro_rules! create {
            ($ty:ty) => {
                Self::create_typed(as_primitive_array::<$ty>(&key_columns[0]))
            };
        }
        Ok(match key_columns[0].data_type() {
            DataType::Int8 => create!(Int8Type),
            DataType::Int16 => create!(Int16Type),
            DataType::Int32 => create!(Int32Type),
            DataType::Int64 => create!(Int64Type),
            DataType::UInt8 => create!(UInt8Type),
            DataType::UInt16 => create!(UInt16Type),
            DataType::UInt32 => create!(UInt32Type),
            DataType::UInt64 => create!(UInt64Type),
            _ => unreachable!(),
        })
    }

    fn create_typed<T: ArrowPrimitiveType>(keys: &PrimitiveArray<T>) -> Self
    where
        T::Native: WidenToI64,
    {
        let mut items = keys
            .values()
            .iter()
            .enumerate()
            .filter(|&(row, _)| keys.is_valid(row))
            .map(|(row, &key)| (key.widen(), row as u32))
            .collect::<Vec<_>>();
        items.sort_unstable();
        let num_valid_items = items.len();
        let distinct = items
            .iter()
            .enumerate()
            .filter(|&(i, item)| i == 0 || items[i - 1].0 != item.0)
            .count();
        let mut map = Self {
            key_type: keys.data_type().clone(),
            num_valid_items,
            groups: vec![PrimGroup::EMPTY; num_groups(distinct)],
            mapped_indices: vec![],
        };
        let mut start = 0;
        while start < items.len() {
            let key = items[start].0;
            let mut end = start + 1;
            while end < items.len() && items[end].0 == key {
                end += 1;
            }
            let value = if end == start + 1 {
                MapValue::new_single(items[start].1)
            } else {
                map.mapped_indices.push((end - start) as u32);
                let value = MapValue::new_range(map.mapped_indices.len() as u32);
                map.mapped_indices
                    .extend(items[start..end].iter().map(|&(_, row)| row));
                value
            };
            map.insert(key, value);
            start = end;
        }
        map
    }

    fn insert(&mut self, key: i64, value: MapValue) {
        let mask = self.groups.len() - 1;
        let mut entry = entry_of(key, mask);
        loop {
            let group = &mut self.groups[entry];
            if let Some(slot) = group.values.iter().position(|&value| value == 0) {
                group.keys[slot] = key;
                group.values[slot] = value.0;
                return;
            }
            entry = (entry + 1) & mask;
        }
    }

    #[inline(always)]
    fn lookup_one<S: Simd>(&self, simd: S, key: i64) -> MapValue {
        let mask = self.groups.len() - 1;
        let mut entry = entry_of(key, mask);
        let keys = i64x4::splat(simd, key);
        let zeros = u32x4::splat(simd, 0);
        loop {
            let group = &self.groups[entry];
            let empty = u32x4::from_slice(simd, &group.values)
                .simd_eq(zeros)
                .to_bitmask();
            let matched = i64x4::from_slice(simd, &group.keys)
                .simd_eq(keys)
                .to_bitmask()
                & !empty;
            if matched != 0 {
                return MapValue(group.values[matched.trailing_zeros() as usize]);
            }
            if empty != 0 {
                return MapValue::EMPTY;
            }
            entry = (entry + 1) & mask;
        }
    }

    fn lookup_typed<T: ArrowPrimitiveType>(&self, keys: &PrimitiveArray<T>) -> Vec<MapValue>
    where
        T::Native: WidenToI64,
    {
        dispatch!(Level::new(), simd => self.lookup_typed_impl(simd, keys))
    }

    #[inline(always)]
    fn lookup_typed_impl<S: Simd, T: ArrowPrimitiveType>(
        &self,
        simd: S,
        keys: &PrimitiveArray<T>,
    ) -> Vec<MapValue>
    where
        T::Native: WidenToI64,
    {
        let mask = self.groups.len() - 1;
        let mut output = vec![MapValue::EMPTY; keys.len()];
        for (row, &key) in keys.values().iter().enumerate() {
            if row + 4 < keys.len() {
                let entry = entry_of(keys.value(row + 4).widen(), mask);
                prefetch_read_data!(&self.groups[entry]);
            }
            if keys.is_valid(row) {
                output[row] = self.lookup_one(simd, key.widen());
            }
        }
        output
    }

    pub fn lookup_keys(&self, key_columns: &[ArrayRef]) -> Result<Vec<MapValue>> {
        macro_rules! lookup {
            ($ty:ty) => {
                self.lookup_typed(as_primitive_array::<$ty>(&key_columns[0]))
            };
        }
        Ok(match &self.key_type {
            DataType::Int8 => lookup!(Int8Type),
            DataType::Int16 => lookup!(Int16Type),
            DataType::Int32 => lookup!(Int32Type),
            DataType::Int64 => lookup!(Int64Type),
            DataType::UInt8 => lookup!(UInt8Type),
            DataType::UInt16 => lookup!(UInt16Type),
            DataType::UInt32 => lookup!(UInt32Type),
            DataType::UInt64 => lookup!(UInt64Type),
            _ => unreachable!(),
        })
    }

    pub(super) fn num_valid_items(&self) -> usize {
        self.num_valid_items
    }

    pub(super) fn mapped_indices(&self) -> &[u32] {
        &self.mapped_indices
    }

    pub(super) fn write_to(&self, mut w: impl Write) -> Result<()> {
        let entries = self
            .groups
            .iter()
            .flat_map(|group| {
                (0..GROUP_SLOTS)
                    .filter(|&slot| group.values[slot] != 0)
                    .map(|slot| (group.keys[slot], group.values[slot]))
            })
            .collect::<Vec<_>>();
        for value in [
            self.num_valid_items,
            entries.len(),
            self.mapped_indices.len(),
        ] {
            w.write_all(&(value as u32).to_le_bytes())?;
        }
        for (key, value) in entries {
            w.write_all(&key.to_le_bytes())?;
            w.write_all(&value.to_le_bytes())?;
        }
        for value in &self.mapped_indices {
            w.write_all(&value.to_le_bytes())?;
        }
        Ok(())
    }

    pub(super) fn read_from(bytes: &[u8], key_type: DataType) -> Result<Self> {
        let mut r = Cursor::new(bytes);
        let read_u32 = |r: &mut Cursor<&[u8]>| -> Result<u32> {
            let mut bytes = [0; 4];
            r.read_exact(&mut bytes)?;
            Ok(u32::from_le_bytes(bytes))
        };
        let num_valid_items = read_u32(&mut r)? as usize;
        let num_entries = read_u32(&mut r)? as usize;
        let num_indices = read_u32(&mut r)? as usize;
        let mut map = Self {
            key_type,
            num_valid_items,
            groups: vec![PrimGroup::EMPTY; num_groups(num_entries)],
            mapped_indices: Vec::with_capacity(num_indices),
        };
        for _ in 0..num_entries {
            let mut bytes = [0; 8];
            r.read_exact(&mut bytes)?;
            let key = i64::from_le_bytes(bytes);
            let value = MapValue(read_u32(&mut r)?);
            map.insert(key, value);
        }
        for _ in 0..num_indices {
            map.mapped_indices.push(read_u32(&mut r)?);
        }
        Ok(map)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::*;

    use super::*;
    use crate::joins::join_hash_map::{
        create_join_hash_map_from_data_batch, load_join_hash_map_batches,
    };
    use datafusion::physical_expr::{PhysicalExprRef, expressions::Column};

    fn create(keys: &[ArrayRef]) -> Result<Arc<dyn JoinHashMap>> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "k",
            keys[0].data_type().clone(),
            true,
        )]));
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        create_join_hash_map_from_data_batch(RecordBatch::try_new(schema, keys.to_vec())?, &[key])
    }

    fn probe(map: &dyn JoinHashMap, keys: &[ArrayRef]) -> Result<Vec<MapValue>> {
        map.probe_batch(keys[0].len(), keys, &Time::default(), &Time::default())
    }

    #[test]
    fn all_integer_types_extremes_nulls_duplicates_and_slices() -> Result<()> {
        macro_rules! check {
            ($array:ty, $native:ty) => {{
                let keys: ArrayRef = Arc::new(<$array>::from(vec![
                    Some(<$native>::MIN),
                    None,
                    Some(1),
                    Some(<$native>::MAX),
                    Some(1),
                    Some(<$native>::MIN),
                    None,
                ]));
                let map = create(std::slice::from_ref(&keys))?;
                let values = probe(map.as_ref(), std::slice::from_ref(&keys))?;
                assert_eq!(map.num_valid_items(), 5);
                assert!(values[1].is_empty());
                assert!(values[6].is_empty());
                assert_eq!(values[3].get_single(), 3);
                assert_eq!(values[0], values[5]);
                for (value, expected) in [(values[0], vec![0, 5]), (values[2], vec![2, 4])] {
                    assert_eq!(value.get_range(map.mapped_indices()), expected.as_slice());
                }
                assert_eq!(probe(map.as_ref(), &[keys.slice(1, 5)])?, values[1..6]);
                let batches = map.to_hash_map_batches(None)?;
                assert_eq!(probe(map.as_ref(), std::slice::from_ref(&keys))?, values);
                let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
                let loaded = load_join_hash_map_batches(batches, &[key])?;
                assert_eq!(probe(loaded.as_ref(), &[keys])?, values);
            }};
        }
        check!(Int8Array, i8);
        check!(Int16Array, i16);
        check!(Int32Array, i32);
        check!(Int64Array, i64);
        check!(UInt8Array, u8);
        check!(UInt16Array, u16);
        check!(UInt32Array, u32);
        check!(UInt64Array, u64);
        Ok(())
    }

    #[test]
    fn unsigned_high_bits_and_collisions() -> Result<()> {
        let keys: ArrayRef = Arc::new(UInt64Array::from(vec![0, 1 << 63, u64::MAX, (1 << 63) + 1]));
        let map = create(std::slice::from_ref(&keys))?;
        for (row, value) in probe(map.as_ref(), &[keys])?.iter().enumerate() {
            assert_eq!(value.get_single(), row as u32);
        }
        let keys = (0..100_000)
            .filter(|&key| entry_of(key, 63) == 63)
            .take(80)
            .collect::<Vec<_>>();
        assert_eq!(keys.len(), 80);
        let array: ArrayRef = Arc::new(Int64Array::from(keys.clone()));
        let map = create(std::slice::from_ref(&array))?;
        for (row, value) in probe(map.as_ref(), &[array])?.iter().enumerate() {
            assert!(value.is_single());
            assert_eq!(value.get_single(), row as u32);
        }
        let missing: ArrayRef = Arc::new(Int64Array::from(vec![i64::MIN, -1, i64::MAX]));
        assert!(
            probe(map.as_ref(), &[missing])?
                .iter()
                .all(MapValue::is_empty)
        );
        Ok(())
    }

    #[test]
    fn empty_and_all_null_keys() -> Result<()> {
        for keys in [
            Int32Array::from(vec![] as Vec<i32>),
            Int32Array::from(vec![None, None]),
        ] {
            let keys: ArrayRef = Arc::new(keys);
            let map = create(std::slice::from_ref(&keys))?;
            assert_eq!(map.num_valid_items(), 0);
            assert!(
                probe(map.as_ref(), std::slice::from_ref(&keys))?
                    .iter()
                    .all(MapValue::is_empty)
            );
        }
        Ok(())
    }
}
