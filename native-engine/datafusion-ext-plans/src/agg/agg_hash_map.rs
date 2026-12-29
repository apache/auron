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

//! Grouping-key hash map abstractions for aggregation.
//!
//! An [`AggHashMap`] maps grouping keys of one batch to dense record indices
//! (one per group, assigned in first-seen order). Three implementations exist:
//! - `agg_prim_hash_map::AggPrimHashMap`: a single fixed-width primitive key
//!   column, kept inline in the map's own cache lines
//! - `agg_binary_hash_map::AggBinaryHashMap`: a single StringArray/BinaryArray
//!   key column, probed on its raw value bytes without row conversion
//! - `agg_row_based_hash_map::AggRowBasedHashMap`: general key shapes
//!   (row-format keys)

use std::ops::Range;

use arrow::{array::Array, datatypes::DataType};

use crate::agg::agg_table::OwnedKey;

/// Grouping keys of one batch, fed into [`AggHashMap::upsert_records`].
pub enum AggKeys<'a> {
    /// single fixed-width primitive key column
    Prim(&'a dyn Array),
    /// single StringArray/BinaryArray key column, keyed by raw value bytes
    Bytes(&'a dyn Array),
    /// row-format keys (one per record), borrowed from arrow `Rows`
    Rows(Vec<&'a [u8]>),
    /// owned row-format keys, moved in without copying
    OwnedRows(Vec<OwnedKey>),
}

/// Owned grouping keys drained from an [`AggHashMap`] by
/// [`AggHashMap::take_keys`], in record order.
pub enum AggKeySet {
    /// fixed-width keys widened to `i64`; `None` is the reserved null group
    Prim(Vec<Option<i64>>),
    /// raw value bytes; `None` is the reserved null group
    Bytes(Vec<Option<OwnedKey>>),
    /// row-format keys
    Rows(Vec<OwnedKey>),
}

impl AggKeySet {
    pub fn len(&self) -> usize {
        match self {
            AggKeySet::Prim(keys) => keys.len(),
            AggKeySet::Bytes(keys) => keys.len(),
            AggKeySet::Rows(keys) => keys.len(),
        }
    }

    pub fn truncate(&mut self, len: usize) {
        match self {
            AggKeySet::Prim(keys) => keys.truncate(len),
            AggKeySet::Bytes(keys) => keys.truncate(len),
            AggKeySet::Rows(keys) => keys.truncate(len),
        }
    }

    pub fn shrink_to_fit(&mut self) {
        match self {
            AggKeySet::Prim(keys) => keys.shrink_to_fit(),
            AggKeySet::Bytes(keys) => keys.shrink_to_fit(),
            AggKeySet::Rows(keys) => keys.shrink_to_fit(),
        }
    }

    pub fn slice(&self, range: Range<usize>) -> AggKeySlice<'_> {
        match self {
            AggKeySet::Prim(keys) => AggKeySlice::Prim(&keys[range]),
            AggKeySet::Bytes(keys) => AggKeySlice::Bytes(&keys[range]),
            AggKeySet::Rows(keys) => AggKeySlice::Rows(&keys[range]),
        }
    }
}

/// Borrowed view over a slice of grouping keys, as accepted by
/// `AggContext::convert_records_to_batch`.
pub enum AggKeySlice<'a> {
    /// fixed-width keys widened to `i64`; `None` is the reserved null group
    Prim(&'a [Option<i64>]),
    /// raw value bytes; `None` is the reserved null group
    Bytes(&'a [Option<OwnedKey>]),
    /// row-format keys
    Rows(&'a [OwnedKey]),
}

/// Grouping key shape of an aggregation, chosen once per `AggContext` to
/// select a matching [`AggHashMap`] implementation.
pub enum GroupingKeyShape {
    /// single fixed-width primitive column, keyed by value
    Prim(DataType),
    /// single StringArray/BinaryArray column, keyed by raw value bytes
    Bytes(DataType),
    /// row-format keys (general case)
    Rows,
}

impl GroupingKeyShape {
    /// Data type of the single value-backed grouping column, if any.
    pub fn value_key_type(&self) -> Option<&DataType> {
        match self {
            GroupingKeyShape::Prim(data_type) | GroupingKeyShape::Bytes(data_type) => {
                Some(data_type)
            }
            GroupingKeyShape::Rows => None,
        }
    }
}

/// map<grouping key: ..., value: u32> where value is the index of accumulators.
pub trait AggHashMap: Send {
    /// Upserts one batch of grouping keys, returning the record index of each
    /// key in input order. All keys of the reserved null group share one record.
    fn upsert_records(&mut self, keys: AggKeys<'_>) -> Vec<u32>;

    /// Number of distinct records (groups) in the map.
    fn len(&self) -> usize;

    /// Estimated memory used by the map.
    fn mem_used(&self) -> usize;

    /// Drains all keys out of the map in record order, leaving it empty and
    /// reusable. Keys of the reserved null group come back as null keys.
    fn take_keys(&mut self) -> AggKeySet;
}
