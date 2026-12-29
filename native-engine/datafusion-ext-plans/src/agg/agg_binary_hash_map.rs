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

//! Hash map for grouping on a single variable-length key column
//! (StringArray/BinaryArray). Keys are probed directly on their raw value
//! bytes (zero-copy from the input arrays), so no row-format conversion is
//! needed; the reserved null group ([`AggBinaryHashMap::null_record`]) keeps
//! nulls out of the probing path. Probing/rehashing is delegated to the
//! [`ByteKeyTable`] shared with [`AggRowBasedHashMap`]. Other key shapes use
//! [`AggPrimHashMap`] (single fixed-width column) or [`AggRowBasedHashMap`].
//!
//! [`ByteKeyTable`]: crate::agg::byte_key_table::ByteKeyTable
//! [`AggRowBasedHashMap`]: crate::agg::agg_row_based_hash_map::AggRowBasedHashMap
//! [`AggPrimHashMap`]: crate::agg::agg_prim_hash_map::AggPrimHashMap

use std::sync::Arc;

use arrow::{
    array::{Array, ArrayRef, BinaryArray, GenericByteArray, StringArray},
    datatypes::*,
};
use datafusion_ext_commons::unchecked;
use fearless_simd::{Level, Simd, dispatch};

use crate::agg::{
    agg_hash_map::{AggHashMap, AggKeySet, AggKeys},
    agg_table::OwnedKey,
    byte_key_table::{ByteKeyTable, agg_hash},
};

#[derive(Default)]
pub struct AggBinaryHashMap {
    table: ByteKeyTable,
    /// record index of the reserved null group (all null keys share it),
    /// reserved on the first null row
    null_record: Option<u32>,
}

impl AggBinaryHashMap {
    fn upsert_typed<B: ByteArrayType>(&mut self, keys: &GenericByteArray<B>) -> Vec<u32> {
        dispatch!(Level::new(), simd => self.upsert_typed_impl(simd, keys))
    }

    #[inline(always)]
    fn upsert_typed_impl<S: Simd, B: ByteArrayType>(
        &mut self,
        simd: S,
        keys: &GenericByteArray<B>,
    ) -> Vec<u32>
    where
        B::Native: AsRef<[u8]>,
    {
        let num_rows = keys.len();

        // precompute non-zero hashes once per key (mirroring
        // ByteKeyTable::upsert_many); null rows hash to a dummy value
        let mut hashes = unchecked!(Vec::with_capacity(num_rows));
        for row in 0..num_rows {
            hashes.push(if keys.is_valid(row) {
                agg_hash(&keys.value(row).as_ref())
            } else {
                0
            });
        }

        // prefetch look-ahead matching the row-based map's upsert behavior
        const PREFETCH_AHEAD: usize = 4;
        macro_rules! prefetch_at {
            ($i:expr) => {{
                if $i < num_rows && keys.is_valid($i) {
                    self.table.prefetch_hash(hashes[$i]);
                }
            }};
        }

        let mut indices = Vec::with_capacity(num_rows);
        for i in 0..PREFETCH_AHEAD {
            prefetch_at!(i);
        }
        for row in 0..num_rows {
            prefetch_at!(row + PREFETCH_AHEAD);
            if keys.is_valid(row) {
                let key: &[u8] = keys.value(row).as_ref();
                indices.push(self.table.upsert_one(simd, key, hashes[row]));
            } else {
                // all null keys share one record, reserved on first use
                let null_record = *self
                    .null_record
                    .get_or_insert_with(|| self.table.reserve_record());
                indices.push(null_record);
            }
        }
        indices
    }
}

impl AggHashMap for AggBinaryHashMap {
    fn upsert_records(&mut self, keys: AggKeys<'_>) -> Vec<u32> {
        let AggKeys::Bytes(array) = keys else {
            unreachable!("AggBinaryHashMap only supports string/binary keys");
        };
        self.table.reserve(array.len());
        match array.data_type() {
            DataType::Utf8 => {
                let keys = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("Utf8 key array must be a StringArray");
                self.upsert_typed(keys)
            }
            DataType::Binary => {
                let keys = array
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .expect("Binary key array must be a BinaryArray");
                self.upsert_typed(keys)
            }
            other => unreachable!("unsupported key type for AggBinaryHashMap: {other:?}"),
        }
    }

    fn len(&self) -> usize {
        // includes the reserved null group's placeholder record
        self.table.len()
    }

    fn mem_used(&self) -> usize {
        size_of_val(self) + self.table.mem_size()
    }

    fn take_keys(&mut self) -> AggKeySet {
        let null_record = self.null_record.take();
        AggKeySet::Bytes(
            self.table
                .take_keys()
                .into_iter()
                .enumerate()
                .map(|(record, key)| match null_record {
                    Some(null_record) if record as u32 == null_record => None,
                    _ => Some(key),
                })
                .collect(),
        )
    }
}

/// Whether `data_type` can be used as an [`AggBinaryHashMap`] key. Keep in
/// sync with the dispatch in [`AggHashMap::upsert_records`] and
/// [`keys_to_array`].
pub fn supports_key_data_type(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Utf8 | DataType::Binary)
}

/// Rebuilds a key array of `data_type` from drained keys (the inverse of
/// upsert), used to turn [`AggKeySet::Bytes`] back into grouping values.
/// `None` keys become null entries. Keep the type table in sync with
/// [`supports_key_data_type`].
pub fn keys_to_array(keys: &[Option<OwnedKey>], data_type: &DataType) -> ArrayRef {
    match data_type {
        DataType::Utf8 => Arc::new(StringArray::from_iter(keys.iter().map(|key| {
            key.as_deref()
                .map(|key| std::str::from_utf8(key).expect("string key must be valid utf-8"))
        }))),
        DataType::Binary => Arc::new(BinaryArray::from_iter(
            keys.iter().map(|key| key.as_deref()),
        )),
        other => unreachable!("unsupported key type for AggBinaryHashMap: {other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn to_strings(values: Vec<Option<&str>>) -> StringArray {
        StringArray::from(values)
    }

    #[test]
    fn test_upsert_duplicates_and_records() {
        let mut map = AggBinaryHashMap::default();
        let mut expected: HashMap<Option<String>, u32> = HashMap::new();
        for round in 0..3 {
            let values: Vec<String> = (0..500)
                .map(|i| format!("k{}-{}", i % 100, round % 2))
                .collect();
            let keys = StringArray::from_iter(values.iter().map(|v| Some(v.as_str())));
            let ids = map.upsert_records(AggKeys::Bytes(&keys));
            assert_eq!(ids.len(), 500);
            for (i, &id) in ids.iter().enumerate() {
                let key = Some(values[i].clone());
                match expected.get(&key) {
                    Some(&prev) => assert_eq!(prev, id, "key {key:?} got different id"),
                    None => {
                        expected.insert(key, id);
                    }
                }
            }
            assert_eq!(map.len(), expected.len());
        }
    }

    #[test]
    fn test_null_group_empty_string_and_edge_keys() -> Result<(), String> {
        let mut map = AggBinaryHashMap::default();
        // null (reserved group) and empty string (a real key) must differ
        let keys = to_strings(vec![Some("x"), None, Some(""), None, Some("x"), Some("")]);
        let ids = map.upsert_records(AggKeys::Bytes(&keys));
        assert_eq!(ids[0], 0);
        assert_eq!(ids[1], 1); // null group, reserved at first null row
        assert_eq!(ids[2], 2); // empty string is a real key
        assert_eq!(ids[3], 1);
        assert_eq!(ids[4], 0);
        assert_eq!(ids[5], 2);
        assert_eq!(map.len(), 3);

        // an all-null batch keeps using the same null group record
        let all_null = to_strings(vec![None, None]);
        let ids = map.upsert_records(AggKeys::Bytes(&all_null));
        assert_eq!(ids, vec![1, 1]);

        // keys come back in record order, null group as None
        let AggKeySet::Bytes(keys) = map.take_keys() else {
            return Err("expected bytes keys".to_owned());
        };
        assert_eq!(keys.len(), 3);
        assert_eq!(keys[0].as_deref(), Some(b"x".as_slice()));
        assert_eq!(keys[1].as_deref(), None);
        assert_eq!(keys[2].as_deref(), Some(b"".as_slice()));
        Ok(())
    }

    #[test]
    fn test_rehash_consistency_and_sliced_keys() {
        let mut map = AggBinaryHashMap::default();
        let mut expected: HashMap<String, u32> = HashMap::new();
        for round in 0..5 {
            // many distinct keys force several rehashes along the way
            let values: Vec<String> = (0..1000).map(|i| format!("key-{}-{}", i, round)).collect();
            let keys = StringArray::from_iter(values.iter().map(|v| Some(v.as_str())));
            let ids = map.upsert_records(AggKeys::Bytes(&keys));
            for (i, &id) in ids.iter().enumerate() {
                match expected.get(&values[i]) {
                    Some(&prev) => assert_eq!(prev, id, "key {} got different id", values[i]),
                    None => {
                        expected.insert(values[i].clone(), id);
                    }
                }
            }
            assert_eq!(map.len(), expected.len());
        }

        // sliced arrays: values()/nulls() windows must be respected - the same
        // keys must map to the same records as when seen unsliced
        let base = BinaryArray::from(vec![
            Some(b"21".as_slice()),
            None,
            Some(b"22".as_slice()),
            None,
            Some(b"23".as_slice()),
        ]);
        let base_ids = map.upsert_records(AggKeys::Bytes(&base)); // [21, null, 22, null, 23]
        let sliced = base.slice(1, 4); // [None, 22, None, 23]
        let ids = map.upsert_records(AggKeys::Bytes(&sliced));
        assert_eq!(
            ids,
            vec![base_ids[1], base_ids[2], base_ids[1], base_ids[4]]
        );
    }
}
