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

//! Shared byte-key probe table of [`AggRowBasedHashMap`] and
//! [`AggBinaryHashMap`]: map<key: bytes, value: u32> where value is the index
//! of accumulators. Keys are kept in a side table and probed by byte equality
//! on 8-slot cache-line groups, with look-ahead prefetching on both upsert
//! and rehash. Key sources differ per map (row-format bytes vs raw array
//! values), the probing does not.
//!
//! [`AggRowBasedHashMap`]: crate::agg::agg_row_based_hash_map::AggRowBasedHashMap
//! [`AggBinaryHashMap`]: crate::agg::agg_binary_hash_map::AggBinaryHashMap

use std::hash::BuildHasher;

use datafusion_ext_commons::{likely, prefetch_write_data, unchecked};
use fearless_simd::{Level, Simd, dispatch, prelude::*, u32x8};
use unchecked_index::UncheckedIndex;

use crate::agg::agg_table::OwnedKey;

const MAP_VALUE_GROUP_SIZE: usize = 8;

#[derive(Clone, Copy, Default)]
#[repr(align(64))] // ensure one group can be cached into a cache line
struct MapValueGroup {
    hashes: [u32; MAP_VALUE_GROUP_SIZE],
    values: [u32; MAP_VALUE_GROUP_SIZE],
}
const _MAP_VALUE_GROUP_SIZE_CHECKER: [(); 64] = [(); size_of::<MapValueGroup>()];

pub struct ByteKeyTable {
    map: UncheckedIndex<Vec<MapValueGroup>>,
    map_mod_bits: u32,
    key_heap_mem_size: usize,
    keys: UncheckedIndex<Vec<OwnedKey>>,
}

impl Default for ByteKeyTable {
    fn default() -> Self {
        Self {
            map: unchecked!(vec![]),
            map_mod_bits: 0,
            key_heap_mem_size: 0,
            keys: unchecked!(vec![]),
        }
    }
}

impl ByteKeyTable {
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn mem_size(&self) -> usize {
        size_of_val(self)
            + self.map.capacity() * 2 * size_of::<MapValueGroup>()
            + self.keys.capacity() * 2 * size_of::<OwnedKey>()
            + self.key_heap_mem_size
    }

    pub fn reserve(&mut self, num_new_items: usize) {
        let num_reserved_items = self.len() + num_new_items;
        let new_map_mod_bits = (num_reserved_items.max(128) * 2 / MAP_VALUE_GROUP_SIZE)
            .next_power_of_two()
            .trailing_zeros();

        if new_map_mod_bits > self.map_mod_bits {
            self.rehash(new_map_mod_bits);
        }
    }

    /// Upserts one batch of byte keys, returning the record index of each key
    /// in input order.
    pub fn upsert_many(&mut self, keys: Vec<impl AggHashMapKey>) -> Vec<u32> {
        dispatch!(Level::new(), simd => self.upsert_many_impl(simd, keys))
    }

    #[inline(always)]
    fn upsert_many_impl<S: Simd>(&mut self, simd: S, keys: Vec<impl AggHashMapKey>) -> Vec<u32> {
        let mut hashes = unchecked!(keys.iter().map(agg_hash).collect::<Vec<_>>());
        const PREFETCH_AHEAD: usize = 4;

        macro_rules! prefetch_at {
            ($i:expr) => {{
                if $i < hashes.len() {
                    self.prefetch_hash(hashes[$i]);
                }
            }};
        }

        for i in 0..PREFETCH_AHEAD {
            prefetch_at!(i);
        }

        for (i, key) in keys.into_iter().enumerate() {
            prefetch_at!(i + PREFETCH_AHEAD);
            hashes[i] = self.upsert_one(simd, key, hashes[i]);
        }

        // safety: transmute to Vec<u32>
        unsafe { std::mem::transmute(hashes) }
    }

    /// Inserts one key with a precomputed non-zero hash, returning its record
    /// index. Callers driving their own look-ahead prefetching prefetch the
    /// probe group via [`Self::prefetch_hash`].
    #[inline(always)]
    pub fn upsert_one<S: Simd>(&mut self, simd: S, key: impl AggHashMapKey, hash: u32) -> u32 {
        let hashes = u32x8::splat(simd, hash);
        let zeros = u32x8::splat(simd, 0);
        let mut entries = (hash % (1 << self.map_mod_bits)) as usize;
        loop {
            let group_hashes = u32x8::from_slice(simd, &self.map[entries].hashes);
            let hash_matched = group_hashes.simd_eq(hashes);
            let mut bits = hash_matched.to_bitmask();
            while bits != 0 {
                let i = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let record_idx = self.map[entries].values[i] as usize;
                if likely!(self.keys[record_idx].as_ref() == key.as_bytes()) {
                    return record_idx as u32;
                }
            }

            let empty = group_hashes.simd_eq(zeros);
            let empty_bits = empty.to_bitmask();
            if empty_bits != 0 {
                let empty_pos = empty_bits.trailing_zeros() as usize;
                let record_idx = self.len();
                self.map[entries].hashes[empty_pos] = hash;
                self.map[entries].values[empty_pos] = record_idx as u32;

                let key = key.into_owned();
                if key.spilled() {
                    self.key_heap_mem_size += key.len();
                }
                self.keys.push(key);
                return record_idx as u32;
            }
            entries += 1;
            entries %= 1 << self.map_mod_bits;
        }
    }

    /// Prefetches the group `hash` probes first, for caller-driven look-ahead
    /// prefetching.
    pub fn prefetch_hash(&self, hash: u32) {
        prefetch_write_data!(&self.map[(hash % (1 << self.map_mod_bits)) as usize]);
    }

    /// Reserves a record id without key bytes, for a caller's reserved null
    /// group. The id follows the same first-seen numbering as upserted keys,
    /// and [`Self::take_keys`] returns an empty placeholder at its slot.
    pub fn reserve_record(&mut self) -> u32 {
        let record = self.keys.len() as u32;
        self.keys.push(OwnedKey::default());
        record
    }

    /// Drains all keys in record order, leaving the table empty and reusable.
    pub fn take_keys(&mut self) -> Vec<OwnedKey> {
        self.map.fill(MapValueGroup::default());
        self.key_heap_mem_size = 0;
        std::mem::take(&mut *self.keys)
    }

    #[inline]
    fn rehash(&mut self, map_mod_bits: u32) {
        dispatch!(Level::new(), simd => self.rehash_impl(simd, map_mod_bits))
    }

    #[inline(always)]
    fn rehash_impl<S: Simd>(&mut self, simd: S, map_mod_bits: u32) {
        let mut rehashed_map = unchecked!(vec![MapValueGroup::default(); 1 << map_mod_bits]);
        let zeros = u32x8::splat(simd, 0);
        let new_mods_mask = (1u32 << map_mod_bits) - 1;

        for group in self.map.drain(..) {
            let group_hashes = u32x8::from_slice(simd, &group.hashes);
            let new_entries: [u32; MAP_VALUE_GROUP_SIZE] =
                (group_hashes & new_mods_mask).to_array();
            for &e in new_entries.iter().rev() {
                prefetch_write_data!(&rehashed_map[e as usize]);
            }

            let non_empty = group_hashes.simd_ne(zeros);
            for j in 0..MAP_VALUE_GROUP_SIZE {
                if non_empty.test(j) {
                    let mut e = new_entries[j] as usize;
                    loop {
                        let empty_bits = u32x8::from_slice(simd, &rehashed_map[e].hashes)
                            .simd_eq(zeros)
                            .to_bitmask();
                        if empty_bits != 0 {
                            let empty_pos = empty_bits.trailing_zeros() as usize;
                            rehashed_map[e].hashes[empty_pos] = group.hashes[j];
                            rehashed_map[e].values[empty_pos] = group.values[j];
                            break;
                        }
                        e += 1;
                        e %= 1 << map_mod_bits;
                    }
                }
            }
        }
        self.map_mod_bits = map_mod_bits;
        self.map = rehashed_map;
    }
}

pub trait AggHashMapKey {
    fn as_bytes(&self) -> &[u8];
    fn into_owned(self) -> OwnedKey;
}

impl AggHashMapKey for &[u8] {
    fn as_bytes(&self) -> &[u8] {
        self
    }

    fn into_owned(self) -> OwnedKey {
        OwnedKey::from_slice_copy(self)
    }
}

impl AggHashMapKey for OwnedKey {
    fn as_bytes(&self) -> &[u8] {
        self.as_ref()
    }
    fn into_owned(self) -> OwnedKey {
        self
    }
}

#[inline]
pub fn agg_hash(value: &impl AggHashMapKey) -> u32 {
    // 32-bits non-zero hash
    const AGG_HASH_SEED_HASHING: i64 = 0x3F6F1B93;
    const HASHER: foldhash::fast::FixedState =
        foldhash::fast::FixedState::with_seed(AGG_HASH_SEED_HASHING as u64);
    HASHER.hash_one(value.as_bytes()) as u32 | 0x80000000
}
