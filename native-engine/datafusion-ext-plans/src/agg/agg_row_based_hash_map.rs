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

//! Row-format hash map for general grouping key shapes. Keys are row-format
//! bytes, probed by byte equality on the shared [`ByteKeyTable`]; a single
//! fixed-width primitive key column uses [`AggPrimHashMap`] and a single
//! StringArray/BinaryArray key column uses [`AggBinaryHashMap`] instead, both
//! avoiding the row conversion.
//!
//! [`ByteKeyTable`]: crate::agg::byte_key_table::ByteKeyTable
//! [`AggPrimHashMap`]: crate::agg::agg_prim_hash_map::AggPrimHashMap
//! [`AggBinaryHashMap`]: crate::agg::agg_binary_hash_map::AggBinaryHashMap

use crate::agg::{
    agg_hash_map::{AggHashMap, AggKeySet, AggKeys},
    byte_key_table::ByteKeyTable,
};

// map<key: row-format bytes, value: u32> where value is the index of accumulators
#[derive(Default)]
pub struct AggRowBasedHashMap {
    table: ByteKeyTable,
}

impl AggHashMap for AggRowBasedHashMap {
    fn upsert_records(&mut self, keys: AggKeys<'_>) -> Vec<u32> {
        match keys {
            AggKeys::Rows(rows) => {
                self.table.reserve(rows.len());
                self.table.upsert_many(rows)
            }
            AggKeys::OwnedRows(rows) => {
                self.table.reserve(rows.len());
                self.table.upsert_many(rows)
            }
            AggKeys::Prim(_) | AggKeys::Bytes(_) => {
                unreachable!("AggRowBasedHashMap only supports row-format keys")
            }
        }
    }

    fn len(&self) -> usize {
        self.table.len()
    }

    fn mem_used(&self) -> usize {
        self.table.mem_size()
    }

    fn take_keys(&mut self) -> AggKeySet {
        AggKeySet::Rows(self.table.take_keys())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use super::*;

    /// Inserts the same set of keys across multiple batches (forcing several
    /// `rehash` calls along the way) and checks that:
    /// - the same key always maps to the same record index across batches
    /// - distinct keys always map to distinct record indices
    ///
    /// This exercises the fearless_simd based probing/rehashing logic
    /// (in particular the `& mask` replacement for the old `% new_mods`
    /// SIMD modulo).
    #[test]
    fn test_upsert_many_rehash_consistency() {
        let mut map = AggRowBasedHashMap::default();
        let n = 2000u32;
        let mut ids_by_key: HashMap<u32, u32> = HashMap::default();

        for _round in 0..3 {
            let batch: Vec<Vec<u8>> = (0..n).map(|i| i.to_le_bytes().to_vec()).collect();
            let batch_refs: Vec<&[u8]> = batch.iter().map(|v| v.as_slice()).collect();
            let ids = map.upsert_records(AggKeys::Rows(batch_refs));
            assert_eq!(ids.len(), n as usize);
            for (i, &id) in ids.iter().enumerate() {
                match ids_by_key.get(&(i as u32)) {
                    Some(&prev) => assert_eq!(prev, id, "key {i} got different id across rounds"),
                    None => {
                        ids_by_key.insert(i as u32, id);
                    }
                }
            }
        }

        assert_eq!(map.len(), n as usize);
        let mut seen = HashSet::new();
        for &id in ids_by_key.values() {
            assert!(seen.insert(id), "duplicate id assigned to different keys");
        }
    }
}
