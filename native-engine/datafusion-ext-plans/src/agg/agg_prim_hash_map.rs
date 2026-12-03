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

//! Hash map for grouping on a single fixed-width key column. Keys are kept
//! inline in the map's own cache lines (no side key table), so probing and
//! comparing touch one line per group; the reserved null group
//! ([`AggPrimHashMap::null_record`]) keeps validity out of the probing
//! path entirely. Other key shapes (row-format, binary) use
//! [`AggRowBasedHashMap`] instead.
//!
//! [`AggRowBasedHashMap`]: crate::agg::agg_row_based_hash_map::AggRowBasedHashMap

use std::sync::Arc;

use arrow::{
    array::{Array, ArrayRef, PrimitiveArray, as_primitive_array},
    datatypes::*,
};
use datafusion_ext_commons::{prefetch_write_data, unchecked};
use fearless_simd::{Level, Simd, dispatch, i64x4, prelude::*, u32x4};

use crate::{
    agg::agg_hash_map::{AggHashMap, AggKeySet, AggKeys},
    common::prim_hash::{GROUP_SLOTS, WidenToI64, entry_of, num_groups},
};

/// Sentinel record index of an empty slot (record indices never reach it).
const EMPTY: u32 = u32::MAX;

/// One cache line: 4 keys in a single ymm-friendly block, their record
/// indices beside them, rest padded.
#[derive(Clone, Copy)]
#[repr(C, align(64))]
struct PrimGroup {
    keys: [i64; GROUP_SLOTS],
    records: [u32; GROUP_SLOTS],
    _pad: [u8; 16],
}

impl PrimGroup {
    const EMPTY: Self = Self {
        keys: [0; GROUP_SLOTS],
        records: [EMPTY; GROUP_SLOTS],
        _pad: [0; 16],
    };
}
const _PRIM_GROUP_SIZE_CHECKER: [(); 64] = [(); size_of::<PrimGroup>()];

#[derive(Default)]
pub struct AggPrimHashMap {
    /// number of slots is a power of two; slot group = (hash & mask)
    groups: Vec<PrimGroup>,
    mod_bits: u32,
    num_records: usize,
    /// record index of the reserved null group (all null keys share it),
    /// allocated on the first null row
    null_record: Option<u32>,
}

impl AggPrimHashMap {
    /// Inserts one non-null key probed from `entry`, returning its record
    /// index. The group is probed with one SIMD comparison over all slots,
    /// matching the row-based map's probing behavior.
    #[inline(always)]
    fn upsert_one<S: Simd>(&mut self, simd: S, key: i64, entry: usize, mask: usize) -> u32 {
        let key_splat = i64x4::splat(simd, key);
        let empty_splat = u32x4::splat(simd, EMPTY);
        let mut g = entry;
        loop {
            let mut insert_at = None;
            {
                let group = &self.groups[g];
                let keys_matched = i64x4::from_slice(simd, &group.keys)
                    .simd_eq(key_splat)
                    .to_bitmask();
                let empty_matched = u32x4::from_slice(simd, &group.records)
                    .simd_eq(empty_splat)
                    .to_bitmask();
                // empty slots hold garbage key values, so a key match only
                // counts on a non-empty slot; `0b1111` = one bit per slot
                let hit = keys_matched & !empty_matched & 0b1111;
                if hit != 0 {
                    return group.records[hit.trailing_zeros() as usize];
                }
                if empty_matched != 0 {
                    insert_at = Some(empty_matched.trailing_zeros() as usize);
                }
            }
            if let Some(slot) = insert_at {
                return self.insert_at(g, slot, key);
            }
            g = (g + 1) & mask;
        }
    }

    #[inline(always)]
    fn insert_at(&mut self, group: usize, slot: usize, key: i64) -> u32 {
        let record = self.num_records;
        self.num_records += 1;
        self.groups[group].keys[slot] = key;
        self.groups[group].records[slot] = record as u32;
        record as u32
    }

    fn reserve(&mut self, num_new_items: usize) {
        let num_reserved_items = self.num_records + num_new_items;
        let new_mod_bits = num_groups(num_reserved_items).trailing_zeros();
        if new_mod_bits > self.mod_bits {
            self.rehash(new_mod_bits);
        }
    }

    #[inline]
    fn rehash(&mut self, mod_bits: u32) {
        dispatch!(Level::new(), simd => self.rehash_impl(simd, mod_bits))
    }

    #[inline(always)]
    fn rehash_impl<S: Simd>(&mut self, simd: S, mod_bits: u32) {
        let mask = (1usize << mod_bits) - 1;
        let mut groups = vec![PrimGroup::EMPTY; 1 << mod_bits];
        let empty_splat = u32x4::splat(simd, EMPTY);
        for group in std::mem::take(&mut self.groups) {
            // prefetch this group's target groups before moving it, matching
            // the row-based map's rehash behavior
            for slot in (0..GROUP_SLOTS).rev() {
                if group.records[slot] != EMPTY {
                    prefetch_write_data!(&groups[entry_of(group.keys[slot], mask)]);
                }
            }
            for slot in 0..GROUP_SLOTS {
                let record = group.records[slot];
                if record == EMPTY {
                    continue;
                }
                let key = group.keys[slot];
                let mut g = entry_of(key, mask);
                loop {
                    let mut insert_at = None;
                    {
                        let target = &groups[g];
                        let empty_matched = u32x4::from_slice(simd, &target.records)
                            .simd_eq(empty_splat)
                            .to_bitmask();
                        if empty_matched != 0 {
                            insert_at = Some(empty_matched.trailing_zeros() as usize);
                        }
                    }
                    if let Some(s) = insert_at {
                        groups[g].keys[s] = key;
                        groups[g].records[s] = record;
                        break;
                    }
                    g = (g + 1) & mask;
                }
            }
        }
        self.groups = groups;
        self.mod_bits = mod_bits;
    }

    /// Non-null rows are upserted into the map while null rows fold into the
    /// reserved null group - nulls never touch the hash structure.
    fn upsert_typed<T: ArrowPrimitiveType>(&mut self, keys: &PrimitiveArray<T>) -> Vec<u32>
    where
        T::Native: WidenToI64,
    {
        dispatch!(Level::new(), simd => self.upsert_typed_impl(simd, keys))
    }

    #[inline(always)]
    fn upsert_typed_impl<S: Simd, T: ArrowPrimitiveType>(
        &mut self,
        simd: S,
        keys: &PrimitiveArray<T>,
    ) -> Vec<u32>
    where
        T::Native: WidenToI64,
    {
        let values = keys.values();
        let mask = self.groups.len() - 1;

        // precompute probe entries once per key (mirroring
        // ByteKeyTable::upsert_many), overwritten in place with record indices
        let mut entries = unchecked!(
            values
                .iter()
                .map(|&value| entry_of(value.widen(), mask) as u32)
                .collect::<Vec<_>>()
        );
        const PREFETCH_AHEAD: usize = 4;

        macro_rules! prefetch_at {
            ($i:expr) => {{
                if $i < entries.len() {
                    prefetch_write_data!(&self.groups[entries[$i] as usize]);
                }
            }};
        }

        for i in 0..PREFETCH_AHEAD {
            prefetch_at!(i);
        }

        if keys.null_count() == 0 {
            for (row, &value) in values.iter().enumerate() {
                prefetch_at!(row + PREFETCH_AHEAD);
                let entry = entries[row] as usize;
                entries[row] = self.upsert_one(simd, value.widen(), entry, mask);
            }
        } else if let Some(nulls) = keys.nulls() {
            for (row, &value) in values.iter().enumerate() {
                prefetch_at!(row + PREFETCH_AHEAD);
                if nulls.is_valid(row) {
                    let entry = entries[row] as usize;
                    entries[row] = self.upsert_one(simd, value.widen(), entry, mask);
                } else {
                    // all null keys share one record, allocated on first use
                    entries[row] = *self.null_record.get_or_insert_with(|| {
                        let record = self.num_records;
                        self.num_records += 1;
                        record as u32
                    });
                }
            }
        }

        // safety: transmute to Vec<u32>
        unsafe { std::mem::transmute(entries) }
    }
}

impl AggHashMap for AggPrimHashMap {
    fn upsert_records(&mut self, keys: AggKeys<'_>) -> Vec<u32> {
        let AggKeys::Prim(array) = keys else {
            unreachable!("AggPrimHashMap only supports primitive keys");
        };
        self.reserve(array.len());

        macro_rules! upsert_prim {
            ($ty:ident) => {{
                let array = as_primitive_array::<paste::paste! {[<$ty Type>]}>(array);
                return self.upsert_typed(array);
            }};
        }
        match array.data_type() {
            DataType::Int8 => upsert_prim!(Int8),
            DataType::Int16 => upsert_prim!(Int16),
            DataType::Int32 => upsert_prim!(Int32),
            DataType::Date32 => upsert_prim!(Date32),
            DataType::Int64 => upsert_prim!(Int64),
            DataType::Date64 => upsert_prim!(Date64),
            DataType::UInt8 => upsert_prim!(UInt8),
            DataType::UInt16 => upsert_prim!(UInt16),
            DataType::UInt32 => upsert_prim!(UInt32),
            DataType::UInt64 => upsert_prim!(UInt64),
            DataType::Timestamp(TimeUnit::Second, _) => upsert_prim!(TimestampSecond),
            DataType::Timestamp(TimeUnit::Millisecond, _) => upsert_prim!(TimestampMillisecond),
            DataType::Timestamp(TimeUnit::Microsecond, _) => upsert_prim!(TimestampMicrosecond),
            DataType::Timestamp(TimeUnit::Nanosecond, _) => upsert_prim!(TimestampNanosecond),
            other => unreachable!("unsupported key type for AggPrimHashMap: {other:?}"),
        }
    }

    fn len(&self) -> usize {
        self.num_records
    }

    fn mem_used(&self) -> usize {
        size_of_val(self) + self.groups.capacity() * size_of::<PrimGroup>()
    }

    fn take_keys(&mut self) -> AggKeySet {
        let mut keys = vec![None; self.num_records];
        for group in &self.groups {
            for slot in 0..GROUP_SLOTS {
                let record = group.records[slot];
                if record != EMPTY {
                    keys[record as usize] = Some(group.keys[slot]);
                }
            }
        }
        // the reserved null group keeps its `None`
        self.groups.fill(PrimGroup::EMPTY);
        self.num_records = 0;
        self.null_record = None;
        AggKeySet::Prim(keys)
    }
}

/// Whether `data_type` can be used as an [`AggPrimHashMap`] key. Keep in sync
/// with the dispatch in [`AggHashMap::upsert_records`] and [`keys_to_array`].
pub fn supports_key_data_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Date32
            | DataType::Int64
            | DataType::Date64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Timestamp(
                TimeUnit::Second
                    | TimeUnit::Millisecond
                    | TimeUnit::Microsecond
                    | TimeUnit::Nanosecond,
                _
            )
    )
}

/// Rebuilds a key array of `data_type` from widened `i64` keys (the inverse of
/// `WidenToI64`), used to turn [`AggKeySet::Prim`] back into grouping values.
/// `None` keys become null entries. Keep the type table in sync with
/// [`supports_key_data_type`].
pub fn keys_to_array(keys: &[Option<i64>], data_type: &DataType) -> ArrayRef {
    macro_rules! build_prim {
        ($ty:ident, $native:ty) => {{
            return Arc::new(
                PrimitiveArray::<paste::paste! {[<$ty Type>]}>::from_iter(
                    keys.iter().map(|key| key.map(|v| v as $native)),
                )
                .with_data_type(data_type.clone()),
            );
        }};
    }
    match data_type {
        DataType::Int8 => build_prim!(Int8, i8),
        DataType::Int16 => build_prim!(Int16, i16),
        DataType::Int32 => build_prim!(Int32, i32),
        DataType::Date32 => build_prim!(Date32, i32),
        DataType::Int64 => build_prim!(Int64, i64),
        DataType::Date64 => build_prim!(Date64, i64),
        DataType::UInt8 => build_prim!(UInt8, u8),
        DataType::UInt16 => build_prim!(UInt16, u16),
        DataType::UInt32 => build_prim!(UInt32, u32),
        DataType::UInt64 => build_prim!(UInt64, u64),
        DataType::Timestamp(TimeUnit::Second, _) => build_prim!(TimestampSecond, i64),
        DataType::Timestamp(TimeUnit::Millisecond, _) => build_prim!(TimestampMillisecond, i64),
        DataType::Timestamp(TimeUnit::Microsecond, _) => build_prim!(TimestampMicrosecond, i64),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => build_prim!(TimestampNanosecond, i64),
        other => unreachable!("unsupported key type for AggPrimHashMap: {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::Int64Array;

    use super::*;

    fn to_i64(values: Vec<Option<i64>>) -> Int64Array {
        Int64Array::from(values)
    }

    #[test]
    fn test_upsert_duplicates_and_records() {
        let mut map = AggPrimHashMap::default();
        let mut expected: HashMap<Option<i64>, u32> = HashMap::new();
        for _ in 0..3 {
            let keys = to_i64((0..500).map(|i| Some(i % 100)).collect());
            let ids = map.upsert_records(AggKeys::Prim(&keys));
            assert_eq!(ids.len(), 500);
            for (i, &id) in ids.iter().enumerate() {
                let key = Some((i % 100) as i64);
                match expected.get(&key) {
                    Some(&prev) => assert_eq!(prev, id, "key {key:?} got different id"),
                    None => {
                        expected.insert(key, id);
                        assert_eq!(id, (expected.len() - 1) as u32);
                    }
                }
            }
            assert_eq!(map.len(), expected.len());
        }
    }

    #[test]
    fn test_null_group_and_edge_keys() -> Result<(), String> {
        let mut map = AggPrimHashMap::default();
        // edge keys + nulls mixed: all nulls share one record
        let keys = to_i64(vec![
            Some(i64::MIN),
            None,
            Some(0),
            None,
            Some(i64::MAX),
            Some(0),
        ]);
        let ids = map.upsert_records(AggKeys::Prim(&keys));
        assert_eq!(ids[0], 0);
        assert_eq!(ids[1], 1); // null group, allocated at first null row
        assert_eq!(ids[2], 2);
        assert_eq!(ids[3], 1); // same null group record
        assert_eq!(ids[4], 3);
        assert_eq!(ids[5], 2); // duplicate of 0
        assert_eq!(map.len(), 4);

        // an all-null batch keeps using the same null group record
        let all_null = to_i64(vec![None, None]);
        let ids = map.upsert_records(AggKeys::Prim(&all_null));
        assert_eq!(ids, vec![1, 1]);
        assert_eq!(map.len(), 4);

        // no-null batch takes the fast path
        let none = to_i64(vec![Some(7)]);
        let ids = map.upsert_records(AggKeys::Prim(&none));
        assert_eq!(ids, vec![4]);

        // keys come back in record order, null group as None
        let AggKeySet::Prim(keys) = map.take_keys() else {
            return Err("expected prim keys".to_owned());
        };
        assert_eq!(
            keys,
            vec![Some(i64::MIN), None, Some(0), Some(i64::MAX), Some(7)]
        );
        Ok(())
    }

    #[test]
    fn test_date_keys_and_slices_roundtrip() -> Result<(), String> {
        for data_type in [DataType::Date32, DataType::Date64] {
            let values = vec![Some(-1), None, Some(0), Some(-1), Some(1), None];
            let array = keys_to_array(&values, &data_type);
            let mut map = AggPrimHashMap::default();
            let ids = map.upsert_records(AggKeys::Prim(array.as_ref()));
            assert_eq!(ids, vec![0, 1, 2, 0, 3, 1]);
            assert_eq!(map.len(), 4);

            let sliced = array.slice(1, 4);
            assert_eq!(
                map.upsert_records(AggKeys::Prim(sliced.as_ref())),
                vec![1, 2, 0, 3]
            );

            let AggKeySet::Prim(keys) = map.take_keys() else {
                return Err("expected primitive keys".to_owned());
            };
            assert_eq!(keys, vec![Some(-1), None, Some(0), Some(1)]);
            let actual = keys_to_array(&keys, &data_type);
            let expected = arrow::compute::take(
                array.as_ref(),
                &arrow::array::UInt32Array::from(vec![0, 1, 2, 4]),
                None,
            )
            .expect("valid date key indices");
            assert_eq!(actual.data_type(), &data_type);
            assert_eq!(actual.to_data(), expected.to_data());
        }
        Ok(())
    }

    #[test]
    fn test_rehash_consistency_and_sliced_keys() {
        let mut map = AggPrimHashMap::default();
        let mut expected: HashMap<i64, u32> = HashMap::new();
        for round in 0..5 {
            // wide values force several rehashes along the way
            let keys = to_i64((0..1000).map(|i| Some(i as i64 * 1000 + round)).collect());
            let ids = map.upsert_records(AggKeys::Prim(&keys));
            for (i, &id) in ids.iter().enumerate() {
                let key = i as i64 * 1000 + round;
                match expected.get(&key) {
                    Some(&prev) => assert_eq!(prev, id, "key {key} got different id"),
                    None => {
                        expected.insert(key, id);
                    }
                }
            }
            assert_eq!(map.len(), expected.len());
        }

        // sliced arrays: values()/nulls() windows must be respected - the same
        // keys must map to the same records as when seen unsliced
        let base = to_i64(vec![Some(21), None, Some(22), None, Some(23)]);
        let base_ids = map.upsert_records(AggKeys::Prim(&base)); // [21, null, 22, null, 23]
        let sliced = base.slice(1, 4); // [None, 22, None, 23]
        let ids = map.upsert_records(AggKeys::Prim(&sliced));
        assert_eq!(
            ids,
            vec![base_ids[1], base_ids[2], base_ids[1], base_ids[4]]
        );
    }
}
