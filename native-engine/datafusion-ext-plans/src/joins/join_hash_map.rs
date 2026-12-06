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
    hash::{BuildHasher, Hasher},
    io::{Cursor, Read, Write},
    sync::{Arc, OnceLock},
};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BinaryBuilder, Int32Array, RecordBatch, RecordBatchOptions,
        UInt32Array, new_null_array,
    },
    buffer::ScalarBuffer,
    datatypes::{DataType, Field, FieldRef, Schema, SchemaRef},
};
use datafusion::{
    common::{DataFusionError, Result},
    physical_expr::PhysicalExprRef,
    physical_plan::metrics::Time,
};
use datafusion_ext_commons::{
    arrow::{
        array_size::{BatchSize, max_i32_offset_span},
        coalesce::coalesce_arrays_unchecked,
        selection::{create_array_interleaver, take_cols},
    },
    io::{read_len, write_len},
    spark_hash::create_hashes,
    suggested_batch_mem_size,
};
use once_cell::sync::OnceCell;

use super::{
    join_general_hash_map::JoinGeneralHashMap,
    join_prim_hash_map::{JoinPrimHashMap, supports_key_columns},
};
use crate::common::lazy::{
    LazyBatchRef, LazyColumnRef, concat_batches_lazy, evaluate_columns, take_columns,
};

/// Zero-copy reinterpret of u32 global row ids as i32 row indices. Row
/// spaces are int-bounded (Spark row ids), so values always fit.
pub fn i32_row_indices(indices: &UInt32Array) -> Int32Array {
    Int32Array::new(
        ScalarBuffer::new(indices.values().inner().clone(), 0, indices.len()),
        indices.nulls().cloned(),
    )
}

fn is_identity_u32(indices: &UInt32Array, len: usize) -> bool {
    if indices.len() != len || indices.null_count() != 0 {
        return false;
    }
    // cheap first/last rejection before the full scan
    if len > 0 && (indices.value(0) != 0 || indices.value(len - 1) != (len - 1) as u32) {
        return false;
    }
    indices
        .values()
        .iter()
        .enumerate()
        .all(|(row, &index)| index as usize == row)
}

// empty:  lead=0, value=0
// range:  lead=0, value=start, mapped_indices[start-1]=len
// single: lead=1, value=idx
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct MapValue(pub(super) u32);

impl MapValue {
    pub const EMPTY: MapValue = MapValue(0);

    pub fn new_single(idx: u32) -> Self {
        Self(1 << 31 | idx)
    }

    pub fn new_range(start: u32) -> Self {
        Self(start)
    }

    pub fn is_empty(&self) -> bool {
        self.0 == 0
    }

    pub fn is_single(&self) -> bool {
        self.0 >> 31 == 1
    }

    pub fn is_range(&self) -> bool {
        self.0 >> 31 == 0 && !self.is_empty()
    }

    pub fn get_single(&self) -> u32 {
        self.0 & 0x7fffffff
    }

    pub fn get_range<'a>(&self, indices: &'a [u32]) -> &'a [u32] {
        let start = self.0 as usize;
        let len = indices[start - 1] as usize;
        let end = start + len;
        &indices[start..end]
    }
}

pub trait JoinHashMap: Send + Sync + Debug {
    fn data(&self) -> &JoinHashMapData;
    fn mapped_indices(&self) -> &[u32];
    fn num_valid_items(&self) -> usize;
    fn exact_key_matches(&self) -> bool;
    fn probe_batch(
        &self,
        num_rows: usize,
        keys: &[ArrayRef],
        hash_time: &Time,
        search_time: &Time,
    ) -> Result<Vec<MapValue>>;
    fn write_table(&self, w: &mut dyn Write) -> Result<()>;

    fn materialized_build_rows(&self) -> Result<JoinBuildRows> {
        let data_batches = self
            .data()
            .data_batches
            .iter()
            .map(|batch| batch.materialize())
            .collect::<Result<Vec<_>>>()?;
        JoinBuildRows::from_batches(data_batches)
    }
    fn data_schema(&self) -> SchemaRef {
        self.data().data_schema()
    }
    fn num_rows(&self) -> usize {
        self.data().num_rows()
    }
    fn key_columns(&self) -> &[ArrayRef] {
        self.data().key_columns()
    }
    fn is_all_nulls(&self) -> bool {
        self.num_valid_items() == 0
    }
    fn has_null_keys(&self) -> bool {
        self.num_valid_items() < self.num_rows()
    }
    fn is_empty(&self) -> bool {
        self.num_rows() == 0
    }
    fn get_range(&self, value: MapValue) -> &[u32] {
        value.get_range(self.mapped_indices())
    }
    fn build_column(&self, index: usize) -> Result<LazyColumnRef> {
        self.data().build_column(index)
    }
    fn gather_columns(
        &self,
        col_indices: &[usize],
        row_indices: UInt32Array,
    ) -> Result<Vec<ArrayRef>> {
        self.data().gather_columns(col_indices, row_indices)
    }
    fn gather_lazy_columns(
        &self,
        col_indices: &[usize],
        row_indices: UInt32Array,
    ) -> Result<Vec<LazyColumnRef>> {
        self.data().gather_lazy_columns(col_indices, row_indices)
    }

    /// `group_max_bucket` should be `None` for a plain (non hybrid-join)
    /// hash map, or `Some(bucket)` when this hash map represents one
    /// bucketed-group of a hybrid (bucketed hash) join. It is encoded into
    /// `~TABLE`'s own metadata (see [`encode_metadata`]) so the declared
    /// schema - `data columns + ~TABLE` - is identical in both cases.
    ///
    /// For hybrid-join batches (`group_max_bucket = Some(..)`): the **very
    /// last row of the last output batch** carries both the bucket sentinel
    /// and the table bytes (`encode_metadata(Some(bucket),
    /// Some(table_bytes))`). Every other row carries a non-null but
    /// payload-less marker (`encode_metadata(None, None)`) rather than a
    /// real null - this lets a consumer tell "hybrid join, no sentinel in
    /// this row" apart from "plain hash map, no data in this row" by
    /// looking at **any single row** (typically row 0), without needing to
    /// see the sentinel row at all. This matters because peeking only the
    /// stream's first physical batch to detect hybrid join must work
    /// correctly even when the first bucket group itself spans multiple
    /// physical batches (so its first batch has no sentinel row yet) - see
    /// [`peek_is_hybrid_join`]/`broadcast_join_exec.rs`.
    ///
    /// The `IpcReaderExec` on the read side only ever _coalesces_
    /// consecutive input batches (never splits one), so the sentinel row
    /// always remains the last non-null row of whatever coalesced batch the
    /// reader emits. The consumer scans backward from the end of each
    /// received batch to find sentinels.
    ///
    /// For non-hybrid batches the cheaper "row 0 only" sparse encoding
    /// (real SQL null elsewhere) is kept, since there is only one group and
    /// no boundary detection is needed.
    fn to_hash_map_batches(&self, group_max_bucket: Option<i32>) -> Result<Vec<RecordBatch>> {
        let schema = join_hash_map_schema(&self.data().data_batches[0].schema());
        if self.num_rows() == 0 {
            return Ok(vec![RecordBatch::new_empty(schema)]);
        }

        let mut table_data = vec![];
        self.write_table(&mut table_data)?;

        let total_batches = self.data().data_batches.len();
        let mut output = Vec::with_capacity(total_batches);
        for (i, data_batch) in self.data().data_batches.iter().enumerate() {
            let data_batch = data_batch.materialize()?;
            let is_last_batch = i == total_batches - 1;
            let mut metadata_col_builder = BinaryBuilder::new();
            for j in 0..data_batch.num_rows() {
                let is_last_row = j == data_batch.num_rows() - 1;
                match group_max_bucket {
                    None => {
                        // plain hash map: only row 0 gets the table bytes.
                        if i == 0 && j == 0 {
                            metadata_col_builder
                                .append_value(encode_metadata(None, Some(table_data.as_slice())));
                        } else {
                            metadata_col_builder.append_null();
                        }
                    }
                    Some(bucket) => {
                        // hybrid-join: only the last row of the last batch
                        // carries the sentinel - bucket id + table bytes.
                        // Every other row carries a non-null, payload-less
                        // marker (see doc comment above) rather than a real
                        // null, so a consumer can detect "hybrid join" from
                        // any single row without needing the sentinel.
                        if is_last_batch && is_last_row {
                            metadata_col_builder.append_value(encode_metadata(
                                Some(bucket),
                                Some(table_data.as_slice()),
                            ));
                        } else {
                            metadata_col_builder.append_value(encode_metadata(None, None));
                        }
                    }
                }
            }
            let metadata_col: ArrayRef = Arc::new(metadata_col_builder.finish());
            let num_rows = data_batch.num_rows();
            output.push(RecordBatch::try_new_with_options(
                schema.clone(),
                vec![data_batch.columns().to_vec(), vec![metadata_col]].concat(),
                &RecordBatchOptions::new().with_row_count(Some(num_rows)),
            )?);
        }
        Ok(output)
    }
}

/// Build-side data shared by hash joins and nested loop joins. Rows retain their
/// Arrow batch boundaries so variable-length columns need not be concatenated.
pub struct JoinBuildRows {
    // Raw broadcasts and skewed hybrid groups can span multiple physical batches.
    data_batches: Vec<RecordBatch>,
    // row-count prefix sums over `data_batches`, length == data_batches.len()
    // + 1, used to resolve a global (virtual) row id into (batch_idx,
    // local_row_idx).
    row_offsets: Vec<u32>,
    offset_spans: OnceLock<Vec<usize>>,
}

const TABLE_DISCRIMINATOR: usize = 1 << 30;
const TABLE_MAGIC: [u8; 4] = *b"JPHM";
const TABLE_VERSION: u8 = 2;

pub(super) fn write_table_header(mut w: &mut dyn Write, kind: u8) -> Result<()> {
    write_len(TABLE_DISCRIMINATOR, &mut w)?;
    w.write_all(&TABLE_MAGIC)?;
    w.write_all(&[TABLE_VERSION, kind])?;
    Ok(())
}

fn read_join_hash_map(data: JoinHashMapData, bytes: &[u8]) -> Result<Arc<dyn JoinHashMap>> {
    let mut r = Cursor::new(bytes);
    let discriminator = read_len(&mut r)?;
    if discriminator != TABLE_DISCRIMINATOR {
        return Err(DataFusionError::Execution(
            "unknown join table discriminator".to_owned(),
        ));
    }
    let mut header = [0; 6];
    r.read_exact(&mut header)?;
    if header[..4] != TABLE_MAGIC || header[4] != TABLE_VERSION {
        return Err(DataFusionError::Execution(
            "unknown join table magic or version".to_owned(),
        ));
    }
    match header[5] {
        0 => Ok(Arc::new(JoinGeneralHashMap::read_from(
            data,
            &bytes[r.position() as usize..],
        )?)),
        1 => {
            let key_type = data.key_columns()[0].data_type().clone();
            Ok(Arc::new(JoinPrimHashMap::read_from(
                data,
                &bytes[r.position() as usize..],
                key_type,
            )?))
        }
        _ => Err(DataFusionError::Execution(
            "unknown join table kind".to_owned(),
        )),
    }
}

pub fn create_join_hash_map(
    data_batches: Vec<LazyBatchRef>,
    keys: &[PhysicalExprRef],
) -> Result<Arc<dyn JoinHashMap>> {
    let data = JoinHashMapData::create_from_lazy_batches(data_batches, keys)?;
    if supports_key_columns(data.key_columns()) {
        Ok(Arc::new(JoinPrimHashMap::create(data)?))
    } else {
        Ok(Arc::new(JoinGeneralHashMap::create(data)?))
    }
}

pub fn create_join_hash_map_from_data_batch(
    data_batch: RecordBatch,
    keys: &[PhysicalExprRef],
) -> Result<Arc<dyn JoinHashMap>> {
    create_join_hash_map_from_data_batches(vec![data_batch], keys)
}

pub fn create_join_hash_map_from_data_batches(
    data_batches: Vec<RecordBatch>,
    keys: &[PhysicalExprRef],
) -> Result<Arc<dyn JoinHashMap>> {
    create_join_hash_map(
        data_batches
            .into_iter()
            .map(|batch| Arc::new(batch) as LazyBatchRef)
            .collect(),
        keys,
    )
}

pub fn create_join_hash_map_with_hashes(
    data_batch: RecordBatch,
    key_columns: Vec<ArrayRef>,
    hashes: Vec<u32>,
) -> Result<Arc<dyn JoinHashMap>> {
    let data = JoinHashMapData::create_with_key_columns(data_batch, key_columns)?;
    Ok(Arc::new(JoinGeneralHashMap::create_with_hashes(
        data, hashes,
    )?))
}

pub fn create_empty_join_hash_map(
    schema: SchemaRef,
    keys: &[PhysicalExprRef],
) -> Result<Arc<dyn JoinHashMap>> {
    create_join_hash_map_from_data_batch(RecordBatch::new_empty(schema), keys)
}

pub fn load_join_hash_map(
    batch: RecordBatch,
    keys: &[PhysicalExprRef],
) -> Result<Arc<dyn JoinHashMap>> {
    load_join_hash_map_batches(vec![batch], keys)
}

pub fn load_join_hash_map_batches(
    hash_map_batches: Vec<RecordBatch>,
    key_exprs: &[PhysicalExprRef],
) -> Result<Arc<dyn JoinHashMap>> {
    let mut data_batches = hash_map_batches;

    // Strip the metadata column from every batch and find the last non-null
    // metadata value, which for both plain and hybrid-join groups always
    // carries the table bytes (and the bucket id for hybrid groups).
    let mut last_metadata: Option<Vec<u8>> = None;
    for batch in &mut data_batches {
        let col_idx = batch.num_columns() - 1;
        let col = batch.remove_column(col_idx);
        let col = col.as_binary::<i32>();
        for i in (0..col.len()).rev() {
            if !col.is_null(i) {
                last_metadata = Some(col.value(i).to_vec());
                break;
            }
        }
    }

    let last = last_metadata.ok_or_else(|| {
        datafusion::common::DataFusionError::Execution(
            "first hash-map-batch must carry table bytes".to_string(),
        )
    })?;
    let (_, table_bytes) = decode_metadata(&last)?;
    let table_bytes =
        table_bytes.ok_or_else(|| DataFusionError::Execution("missing table bytes".to_owned()))?;

    let data_batches = data_batches
        .into_iter()
        .map(|batch| Arc::new(batch) as LazyBatchRef)
        .collect::<Vec<_>>();
    let row_offsets = compute_row_offsets(&data_batches);
    let key_columns = evaluate_merged_key_columns(&data_batches, key_exprs)?;
    let build_batch = concat_batches_lazy(data_batches[0].schema(), &data_batches)?;
    let data = JoinHashMapData {
        data_batches,
        build_batch,
        row_offsets,
        key_columns,
    };
    read_join_hash_map(data, table_bytes)
}

pub struct JoinHashMapData {
    // normally a single batch; may hold multiple un-coalesced batches when a
    // hybrid-join bucket group is too skewed to safely coalesce into one
    // `RecordBatch` without risking a >2GB offset overflow on variable-length
    // columns (see `crate::joins::bucketed_group`).
    data_batches: Vec<LazyBatchRef>,
    build_batch: LazyBatchRef,
    // row-count prefix sums over `data_batches`, length == data_batches.len()
    // + 1, used to resolve a global (virtual) row id into (batch_idx,
    // local_row_idx).
    row_offsets: Vec<u32>,
    key_columns: Vec<ArrayRef>,
}

unsafe impl Send for JoinHashMapData {}
unsafe impl Sync for JoinHashMapData {}

impl Debug for JoinHashMapData {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "JoinHashMapData(..)")
    }
}

fn compute_row_offsets(data_batches: &[LazyBatchRef]) -> Vec<u32> {
    let mut offsets = Vec::with_capacity(data_batches.len() + 1);
    let mut acc = 0u32;
    offsets.push(acc);
    for batch in data_batches {
        acc += batch.num_rows() as u32;
        offsets.push(acc);
    }
    offsets
}

/// Evaluate `key_exprs` against every batch in `data_batches` and merge each
/// key column into a single flat `ArrayRef` spanning all batches (using the
/// same global row-id numbering as `row_offsets`).
///
/// NOTE: this still goes through `coalesce_arrays_unchecked`, so if a key
/// column is itself Utf8/Binary and its total size across one skewed bucket
/// exceeds 2GB, the i32 offset overflow described in `bucketed_group.rs`
/// still applies here. This is treated as an out-of-scope, extremely rare
/// edge case (real-world join keys are not multi-GB blobs).
fn evaluate_merged_key_columns(
    data_batches: &[LazyBatchRef],
    key_exprs: &[PhysicalExprRef],
) -> Result<Vec<ArrayRef>> {
    let per_batch = data_batches
        .iter()
        .map(|batch| evaluate_columns(batch.as_ref(), key_exprs))
        .collect::<Result<Vec<_>>>()?;
    if per_batch.len() == 1 {
        return per_batch
            .into_iter()
            .next()
            .ok_or_else(|| DataFusionError::Internal("missing join keys".to_owned()));
    }
    (0..key_exprs.len())
        .map(|i| {
            let arrays = per_batch
                .iter()
                .map(|cols| cols[i].clone())
                .collect::<Vec<_>>();
            Ok(coalesce_arrays_unchecked(arrays[0].data_type(), &arrays))
        })
        .collect()
}

impl JoinHashMapData {
    fn create_from_lazy_batches(
        data_batches: Vec<LazyBatchRef>,
        key_exprs: &[PhysicalExprRef],
    ) -> Result<Self> {
        if data_batches.is_empty() {
            return Err(DataFusionError::Execution(
                "join hash map requires at least one batch to determine its schema".to_string(),
            ));
        }
        let row_offsets = compute_row_offsets(&data_batches);
        let key_columns = evaluate_merged_key_columns(&data_batches, key_exprs)?;

        let build_batch = concat_batches_lazy(data_batches[0].schema(), &data_batches)?;
        Ok(Self {
            data_batches,
            build_batch,
            row_offsets,
            key_columns,
        })
    }

    fn create_with_key_columns(
        data_batch: RecordBatch,
        key_columns: Vec<ArrayRef>,
    ) -> Result<Self> {
        let data_batches = vec![Arc::new(data_batch) as LazyBatchRef];
        let row_offsets = compute_row_offsets(&data_batches);

        let build_batch = concat_batches_lazy(data_batches[0].schema(), &data_batches)?;
        Ok(Self {
            data_batches,
            build_batch,
            row_offsets,
            key_columns,
        })
    }

    pub fn data_schema(&self) -> SchemaRef {
        self.data_batches[0].schema()
    }

    pub fn num_rows(&self) -> usize {
        *self.row_offsets.last().expect("row_offsets non-empty") as usize
    }

    pub fn key_columns(&self) -> &[ArrayRef] {
        &self.key_columns
    }

    /// The build-side data column at `index`, for callers that read build
    /// values at candidate row indices without gathering.
    pub fn build_column(&self, index: usize) -> Result<LazyColumnRef> {
        self.build_batch.get_column(index)
    }

    pub fn gather_columns(
        &self,
        col_indices: &[usize],
        row_indices: impl Into<UInt32Array>,
    ) -> Result<Vec<ArrayRef>> {
        let row_indices = row_indices.into();
        let columns = col_indices
            .iter()
            .map(|&index| self.build_batch.get_column(index))
            .collect::<Result<Vec<_>>>()?;
        take_columns(&columns, &i32_row_indices(&row_indices))
    }

    pub fn gather_lazy_columns(
        &self,
        col_indices: &[usize],
        row_indices: impl Into<UInt32Array>,
    ) -> Result<Vec<LazyColumnRef>> {
        let row_indices = row_indices.into();
        if is_identity_u32(&row_indices, self.num_rows()) {
            return col_indices
                .iter()
                .map(|&index| self.build_batch.get_column(index))
                .collect();
        }
        let indices = i32_row_indices(&row_indices);
        let selected = self.build_batch.take(Some(col_indices), &indices)?;
        (0..col_indices.len())
            .map(|index| selected.get_column(index))
            .collect()
    }
}

impl JoinBuildRows {
    pub(crate) fn try_new(mut batches: Vec<RecordBatch>, schema: SchemaRef) -> Result<Self> {
        batches.retain(|batch| batch.num_rows() > 0);
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(schema.clone()));
        }
        let mut rows = Self::from_batches(batches)?;
        // A single modest batch makes repeated nested-loop gathers contiguous.
        // Keep larger builds segmented and avoid overflowing nested Arrow offsets.
        if rows.data_batches.len() > 1 {
            let mut bytes = 0usize;
            let mut span = 0usize;
            let fits = rows.data_batches.iter().all(|batch| {
                bytes = bytes.saturating_add(batch.get_batch_mem_size());
                span = span.saturating_add(
                    batch
                        .columns()
                        .iter()
                        .map(|col| max_i32_offset_span(col.as_ref(), 0..batch.num_rows()))
                        .max()
                        .unwrap_or(0),
                );
                bytes <= suggested_batch_mem_size() && span <= i32::MAX as usize
            });
            if fits && let Ok(batch) = arrow::compute::concat_batches(&schema, &rows.data_batches) {
                rows.row_offsets = vec![0, rows.num_rows() as u32];
                rows.data_batches = vec![batch];
            }
        }
        Ok(rows)
    }

    fn from_batches(data_batches: Vec<RecordBatch>) -> Result<Self> {
        if data_batches.is_empty() {
            return datafusion_ext_commons::df_execution_err!("missing build batch schema");
        }
        let mut row_offsets = Vec::with_capacity(data_batches.len() + 1);
        row_offsets.push(0);
        let mut total = 0u32;
        for batch in &data_batches {
            total = u32::try_from(batch.num_rows())
                .ok()
                .and_then(|n| total.checked_add(n))
                .ok_or_else(|| {
                    datafusion::common::DataFusionError::Execution(
                        "broadcast join build exceeds the u32 row index limit".into(),
                    )
                })?;
            row_offsets.push(total);
        }
        Ok(Self {
            data_batches,
            row_offsets,
            offset_spans: OnceLock::new(),
        })
    }

    pub(super) fn data_batches(&self) -> &[RecordBatch] {
        &self.data_batches
    }

    pub(crate) fn num_rows(&self) -> usize {
        *self.row_offsets.last().expect("row_offsets non-empty") as usize
    }

    pub(super) fn is_empty(&self) -> bool {
        self.num_rows() == 0
    }

    /// Cache the source spans once across physical batches. A keyless join can
    /// revisit the same column for every probe row and candidate chunk.
    pub(super) fn offset_span(&self, col: usize) -> usize {
        if self.data_batches.len() == 1 {
            let values = self.data_batches[0].column(col);
            return max_i32_offset_span(values.as_ref(), 0..values.len());
        }
        self.offset_spans.get_or_init(|| {
            (0..self.data_batches[0].num_columns())
                .map(|c| {
                    self.data_batches
                        .iter()
                        .map(|b| max_i32_offset_span(b.column(c).as_ref(), 0..b.num_rows()))
                        .fold(0usize, usize::saturating_add)
                })
                .collect()
        })[col]
    }

    /// Resolve a global (virtual) row id into `(batch_idx, local_row_idx)`.
    pub(super) fn resolve_row(&self, global_row_id: u32) -> (usize, usize) {
        if self.data_batches.len() == 1 {
            return (0, global_row_id as usize);
        }
        // row_offsets[0] == 0 always, so partition_point - 1 is safe and in
        // range for any global_row_id < num_rows().
        let batch_idx = self.row_offsets.partition_point(|&o| o <= global_row_id) - 1;
        (
            batch_idx,
            (global_row_id - self.row_offsets[batch_idx]) as usize,
        )
    }

    /// Gather `col_indices` columns at `row_indices` (global row ids, may
    /// contain nulls - e.g. unmatched outer-join rows - which produce null
    /// output rows, same as `take_cols`) from the build-side data. Replaces
    /// the previous `project_left/right(map.data_batch().columns())` +
    /// `take_cols(..)` two-step for callers that only needed to read
    /// build-side output columns at a given set of row indices.
    pub fn gather_columns(
        &self,
        col_indices: &[usize],
        row_indices: impl Into<UInt32Array>,
    ) -> Result<Vec<ArrayRef>> {
        let row_indices: UInt32Array = row_indices.into();

        let take_from = |batch: &RecordBatch, indices: UInt32Array| {
            let cols = col_indices
                .iter()
                .map(|&i| batch.column(i).clone())
                .collect::<Vec<_>>();
            take_cols(&cols, indices)
        };
        if self.data_batches.len() == 1 {
            return take_from(&self.data_batches[0], row_indices);
        }
        if col_indices.is_empty() {
            return Ok(vec![]);
        }

        let Some(min_row) = arrow::compute::min(&row_indices) else {
            return Ok(col_indices
                .iter()
                .map(|&c| {
                    new_null_array(
                        self.data_batches[0].column(c).data_type(),
                        row_indices.len(),
                    )
                })
                .collect());
        };
        let max_row = arrow::compute::max(&row_indices).expect("nonempty indices");
        let first = self.resolve_row(min_row).0;
        let last = self.resolve_row(max_row).0;
        if first == last {
            let base = self.row_offsets[first];
            let local = if base == 0 {
                row_indices
            } else {
                row_indices.unary(|i| i.wrapping_sub(base))
            };
            return take_from(&self.data_batches[first], local);
        }

        // Candidates usually belong to a small run of batches even for a large broadcast.
        let batches = &self.data_batches[first..=last];
        let mut current = first;
        let pairs = row_indices
            .iter()
            .map(|idx| match idx {
                Some(row) => {
                    if !(self.row_offsets[current]..self.row_offsets[current + 1]).contains(&row) {
                        current = self.resolve_row(row).0;
                    }
                    (current - first, (row - self.row_offsets[current]) as usize)
                }
                None => (batches.len(), 0),
            })
            .collect::<Vec<_>>();
        col_indices
            .iter()
            .map(|&c| {
                let mut arrays = batches
                    .iter()
                    .map(|b| b.column(c).clone())
                    .collect::<Vec<_>>();
                if row_indices.null_count() > 0 {
                    arrays.push(new_null_array(arrays[0].data_type(), 1));
                }
                create_array_interleaver(&arrays, false)?(&pairs)
            })
            .collect()
    }
}

#[inline]
pub fn join_data_schema(hash_map_schema: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new(
        hash_map_schema
            .fields()
            .iter()
            .take(hash_map_schema.fields().len() - 1) // exclude hash map column
            .cloned()
            .collect::<Vec<_>>(),
    ))
}

#[inline]
pub fn join_hash_map_schema(data_schema: &SchemaRef) -> SchemaRef {
    Arc::new(Schema::new(
        data_schema
            .fields()
            .iter()
            .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
            .chain(std::iter::once(join_table_field()))
            .collect::<Vec<_>>(),
    ))
}

#[inline]
pub fn join_create_hashes(num_rows: usize, key_columns: &[ArrayRef]) -> Vec<u32> {
    const JOIN_HASH_RANDOM_SEED: u32 = 0x1E39FA04;
    const HASHER: foldhash::fast::FixedState =
        foldhash::fast::FixedState::with_seed(JOIN_HASH_RANDOM_SEED as u64);
    let mut hashes = create_hashes(num_rows, key_columns, JOIN_HASH_RANDOM_SEED, |v, h| {
        let mut hasher = HASHER.build_hasher();
        hasher.write_u32(h);
        hasher.write(v);
        hasher.finish() as u32
    });

    // Normalize the seed so single-column NULL keys map to hybrid bucket 0.
    // Keep hashes non-zero for the hash table's empty-slot sentinel.
    for h in &mut hashes {
        *h = (*h ^ JOIN_HASH_RANDOM_SEED) | 0x80000000;
    }
    hashes
}

#[inline]
pub fn join_table_field() -> FieldRef {
    static BHJ_KEY_FIELD: OnceCell<FieldRef> = OnceCell::new();
    BHJ_KEY_FIELD
        .get_or_init(|| Arc::new(Field::new("~TABLE", DataType::Binary, true)))
        .clone()
}

/// Encode a hash-map-batch row-0 metadata value (the `~TABLE` column).
///
/// value: `[group_max_bucket: varint (0 = None, else value+1)][has_table:
/// varint][table_len: varint][table_bytes]` (the last two fields only
/// present when `has_table != 0`). This keeps the declared schema
/// identical regardless of whether hybrid join is in effect.
fn encode_metadata(group_max_bucket: Option<i32>, table_bytes: Option<&[u8]>) -> Vec<u8> {
    let mut buf = vec![];
    write_len(
        group_max_bucket.map(|b| b as usize + 1).unwrap_or(0),
        &mut buf,
    )
    .expect("write to Vec<u8> never fails");
    match table_bytes {
        Some(bytes) => {
            write_len(1, &mut buf).expect("write to Vec<u8> never fails");
            write_len(bytes.len(), &mut buf).expect("write to Vec<u8> never fails");
            buf.extend_from_slice(bytes);
        }
        None => {
            write_len(0, &mut buf).expect("write to Vec<u8> never fails");
        }
    }
    buf
}

/// Decode a metadata value produced by [`encode_metadata`]. Returns
/// `(group_max_bucket, table_bytes)`, where `table_bytes` borrows directly
/// from `bytes`.
fn decode_metadata(bytes: &[u8]) -> Result<(Option<i32>, Option<&[u8]>)> {
    let mut cursor = Cursor::new(bytes);
    let encoded_bucket = read_len(&mut cursor)?;
    let group_max_bucket = if encoded_bucket == 0 {
        None
    } else {
        Some((encoded_bucket - 1) as i32)
    };
    let has_table = read_len(&mut cursor)? != 0;
    let table_bytes = if has_table {
        let len = read_len(&mut cursor)?;
        let start = cursor.position() as usize;
        let end = start
            .checked_add(len)
            .ok_or_else(|| DataFusionError::Execution("metadata length overflow".to_owned()))?;
        Some(
            bytes
                .get(start..end)
                .ok_or_else(|| DataFusionError::Execution("truncated metadata".to_owned()))?,
        )
    } else {
        None
    };
    Ok((group_max_bucket, table_bytes))
}

/// Peek whether a hash-map-batch is part of a hybrid (bucketed hash) join,
/// by decoding **row 0** of its `~TABLE` metadata column. This is reliable
/// even when row 0 isn't the sentinel row of its group (i.e. the batch is
/// a non-final fragment of a multi-batch bucket group), because
/// [`JoinHashMap::to_hash_map_batches`] always writes a non-null,
/// payload-less marker (`encode_metadata(None, None)`) into hybrid-join
/// rows that aren't the sentinel, whereas a plain (non hybrid-join) batch
/// always carries the table bytes at row 0 (`encode_metadata(None,
/// Some(table_bytes))`) and never writes this marker. A 0-row batch is
/// reported as non-hybrid (there is nothing to peek; the caller should
/// keep looking at the next batch).
pub fn peek_is_hybrid_join(hash_map_batch: &RecordBatch) -> Result<bool> {
    if hash_map_batch.num_rows() == 0 {
        return Ok(false);
    }
    let col = hash_map_batch
        .column(hash_map_batch.num_columns() - 1)
        .as_binary::<i32>();
    if col.is_null(0) {
        // Only plain (non hybrid-join) batches ever have an empty/null row
        // 0; see doc comment above.
        return Ok(false);
    }
    let (bucket, table_bytes) = decode_metadata(col.value(0))?;
    Ok(bucket.is_some() || table_bytes.is_none())
}

/// Peek the bucket group id (if any) a hash-map-batch belongs to, by
/// scanning its `~TABLE` metadata column backward from the last row to
/// find the bucket sentinel (see [`JoinHashMap::to_hash_map_batches`]).
/// Returns `None` for a plain (non hybrid-join) batch, or for a
/// hybrid-join batch that doesn't contain its group's sentinel row (e.g. a
/// non-final fragment of a multi-batch bucket group) - use
/// [`peek_is_hybrid_join`] to detect hybrid join in that case instead.
/// Returns `Some(bucket)` when the sentinel row is found.
pub fn peek_group_max_bucket(hash_map_batch: &RecordBatch) -> Result<Option<i32>> {
    let num_rows = hash_map_batch.num_rows();
    if num_rows == 0 {
        return Ok(None);
    }
    let col = hash_map_batch
        .column(hash_map_batch.num_columns() - 1)
        .as_binary::<i32>();
    for i in (0..num_rows).rev() {
        if !col.is_null(i) {
            let (bucket, _) = decode_metadata(col.value(i))?;
            if bucket.is_some() {
                return Ok(bucket);
            }
        }
    }
    Ok(None)
}

/// Split a hybrid-join hash-map-batch into maximal runs of consecutive rows
/// belonging to the same logical bucket group, returned as `(bucket, slice)`
/// pairs in original row order. A group ends at the row whose `~TABLE`
/// metadata carries a bucket sentinel (the non-marker, non-null value
/// written by [`JoinHashMap::to_hash_map_batches`] as the last row of
/// every group). All rows up to and including that sentinel belong to the
/// same group; rows after it start the next group. Payload-less marker
/// rows (non-null but no bucket - see [`peek_is_hybrid_join`]) are treated
/// the same as ordinary data rows here (not a boundary).
///
/// After an `IpcReaderExec` coalesce pass, a single incoming physical batch
/// may contain multiple complete groups (sentinel rows interleaved with
/// data rows), or just a fragment of a group with no sentinel yet. Callers
/// must accumulate fragments across batches until a sentinel is seen.
pub fn split_hash_map_batch_by_group(batch: RecordBatch) -> Result<Vec<(i32, RecordBatch)>> {
    if batch.num_rows() == 0 {
        return Ok(vec![]);
    }
    let col = batch.column(batch.num_columns() - 1).as_binary::<i32>();

    let mut result = vec![];
    let mut start = 0usize;
    for i in 0..batch.num_rows() {
        if !col.is_null(i) {
            let (bucket, _) = decode_metadata(col.value(i))?;
            if let Some(bucket) = bucket {
                result.push((bucket, batch.slice(start, i - start + 1)));
                start = i + 1;
            }
            // else: payload-less hybrid marker row - not a group boundary.
        }
    }
    if start < batch.num_rows() {
        result.push((-1, batch.slice(start, batch.num_rows() - start)));
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::{Int32Array, StringArray},
        datatypes::{DataType, Field, Schema},
    };
    use datafusion::physical_expr::expressions::Column;

    use super::*;
    use crate::common::lazy::{ColumnBatch, column, take_lazy_columns};

    #[test]
    fn is_identity_u32_rejects_quickly_and_exactly() {
        assert!(is_identity_u32(&UInt32Array::from(vec![0, 1, 2]), 3));
        assert!(is_identity_u32(&UInt32Array::from(Vec::<u32>::new()), 0));
        // first mismatch
        assert!(!is_identity_u32(&UInt32Array::from(vec![1, 1, 2]), 3));
        // last mismatch
        assert!(!is_identity_u32(&UInt32Array::from(vec![0, 1, 3]), 3));
        // middle mismatch only
        assert!(!is_identity_u32(&UInt32Array::from(vec![0, 5, 2]), 3));
        // length mismatch
        assert!(!is_identity_u32(&UInt32Array::from(vec![0, 1]), 3));
        // nulls are never identity
        assert!(!is_identity_u32(&UInt32Array::from(vec![Some(0), None]), 2));
    }

    fn int32_data_batch(values: Vec<i32>) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values)) as ArrayRef])
            .expect("valid Int32 test batch")
    }

    #[test]
    fn void_keys_have_no_valid_items() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("k", DataType::Null, true)])),
            vec![Arc::new(arrow::array::NullArray::new(2))],
        )?;
        let map = create_join_hash_map_from_data_batch(batch, std::slice::from_ref(&key))?;
        assert_eq!(map.num_rows(), 2);
        assert!(map.is_all_nulls());
        let loaded = load_join_hash_map_batches(map.to_hash_map_batches(None)?, &[key])?;
        assert_eq!(loaded.num_rows(), 2);
        assert!(loaded.is_all_nulls());
        Ok(())
    }

    #[test]
    fn gather_nullable_build_rows_across_batches() -> Result<()> {
        let batches = vec![int32_data_batch(vec![1, 2]), int32_data_batch(vec![3, 4])];
        let rows = JoinBuildRows::from_batches(batches)?;
        for (indices, expected) in [
            (vec![None, Some(3)], vec![None, Some(4)]),
            (vec![Some(2), None, Some(0)], vec![Some(3), None, Some(1)]),
            (vec![None, None], vec![None, None]),
        ] {
            let cols = rows.gather_columns(&[0], UInt32Array::from(indices))?;
            assert_eq!(cols[0].as_ref(), &Int32Array::from(expected) as &dyn Array);
        }
        Ok(())
    }

    #[test]
    fn reject_build_rows_beyond_u32_limit() -> Result<()> {
        let schema = Arc::new(Schema::empty());
        let batch = |rows| {
            RecordBatch::try_new_with_options(
                schema.clone(),
                vec![],
                &RecordBatchOptions::new().with_row_count(Some(rows)),
            )
        };
        let result = JoinBuildRows::try_new(vec![batch(u32::MAX as usize)?, batch(1)?], schema);
        assert!(
            result
                .err()
                .expect("overflow must fail")
                .to_string()
                .contains("u32 row index limit")
        );
        Ok(())
    }

    #[test]
    fn loading_broadcast_batches_preserves_multiple_sources() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let sources: [ArrayRef; 2] = [
            Arc::new(StringArray::from(vec![Some("a"), None])),
            Arc::new(StringArray::from(vec![Some("c"), Some("d")])),
        ];
        let data_batches = vec![
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int32Array::from(vec![10, 20])), sources[0].clone()],
            )?,
            RecordBatch::try_new(
                schema,
                vec![Arc::new(Int32Array::from(vec![30, 40])), sources[1].clone()],
            )?,
        ];
        let batches = create_join_hash_map_from_data_batches(
            data_batches.clone(),
            std::slice::from_ref(&key),
        )?
        .to_hash_map_batches(None)?;
        assert_eq!(batches.len(), 2);
        let map = load_join_hash_map_batches(batches, std::slice::from_ref(&key))?;
        assert_eq!(map.data().data_batches.len(), 2);
        assert!(!map.data().build_batch.is_materialized());
        assert!(
            !map.gather_lazy_columns(&[1], UInt32Array::from(vec![0, 1, 2, 3]))?[0]
                .is_materialized()
        );
        for (batch, source) in map.data().data_batches.iter().zip(&sources) {
            assert_eq!(
                batch.get_column(1)?.materialize()?.to_data(),
                source.to_data()
            );
        }
        let counts = sources.iter().map(Arc::strong_count).collect::<Vec<_>>();
        let first = map.gather_lazy_columns(&[1], UInt32Array::from(vec![3, 0]))?;
        for (source, count) in sources.iter().zip(counts) {
            assert_eq!(Arc::strong_count(source), count);
        }
        let second = map.gather_lazy_columns(&[1], UInt32Array::from(vec![2, 1]))?;
        let counts = sources.iter().map(Arc::strong_count).collect::<Vec<_>>();
        let taken = take_lazy_columns(&first, &Int32Array::from(vec![Some(1), None, Some(0)]))?;

        for (source, count) in sources.iter().zip(counts) {
            assert_eq!(Arc::strong_count(source), count);
        }
        drop(map);
        assert_eq!(
            first[0].materialize()?.as_string::<i32>(),
            &StringArray::from(vec!["d", "a"])
        );
        assert_eq!(
            second[0].materialize()?.as_string::<i32>(),
            &StringArray::from(vec![Some("c"), None])
        );
        assert_eq!(
            taken[0].materialize()?.as_string::<i32>(),
            &StringArray::from(vec![Some("a"), None, Some("d")])
        );
        let hybrid =
            create_join_hash_map_from_data_batches(data_batches, std::slice::from_ref(&key))?
                .to_hash_map_batches(Some(1))?;
        let hybrid = load_join_hash_map_batches(hybrid, &[key])?;
        assert_eq!(hybrid.data().data_batches.len(), 2);
        Ok(())
    }

    /// Normal (non hybrid-join) and hybrid-join hash-map-batches must share
    /// *exactly* the same declared schema (`data columns + ~TABLE`) -
    /// otherwise reading them back through the broadcast exchange's fixed
    /// Scala-declared schema (`NativeBroadcastExchangeBase.hashMapOutput`)
    /// silently decodes the wrong number of columns and corrupts the whole
    /// IPC stream. See the module-level docs on `encode_metadata`.
    #[test]
    fn normal_and_hybrid_batches_share_identical_schema() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));

        let normal_batches = create_join_hash_map_from_data_batch(
            int32_data_batch(vec![1, 2, 3]),
            std::slice::from_ref(&key),
        )?
        .to_hash_map_batches(None)?;

        let hybrid_batches = create_join_hash_map_from_data_batches(
            vec![int32_data_batch(vec![1, 2]), int32_data_batch(vec![3])],
            &[key],
        )?
        .to_hash_map_batches(Some(7))?;

        assert_eq!(normal_batches[0].schema(), hybrid_batches[0].schema());
        for b in normal_batches.iter().chain(hybrid_batches.iter()) {
            assert_eq!(b.num_columns(), 2); // k + ~TABLE, never a 3rd column
        }

        assert_eq!(peek_group_max_bucket(&normal_batches[0])?, None);
        // Multi-batch hybrid group: only the last batch has the sentinel.
        assert_eq!(
            peek_group_max_bucket(
                hybrid_batches
                    .last()
                    .expect("expected hybrid hash-map batches")
            )?,
            Some(7)
        );
        Ok(())
    }

    /// Regression test: `collect_join_hash_map_without_caching` in
    /// `broadcast_join_exec.rs` decides whether a build-side stream is a
    /// hybrid (bucketed hash) join by peeking only its *first* physical
    /// batch. If the very first bucket group itself spans multiple
    /// physical batches (oversized group), that first batch carries no
    /// bucket sentinel at all - every row is a payload-less marker. Using
    /// [`peek_group_max_bucket`] (which only finds `Some(bucket)` at an
    /// actual sentinel row) for that detection would wrongly report "not
    /// hybrid", causing the caller to collect the *entire* build stream
    /// into memory via `try_collect` instead of streaming group by group -
    /// defeating hybrid join's whole memory-bounding purpose.
    /// [`peek_is_hybrid_join`] must correctly say "yes" from row 0 alone.
    #[test]
    fn peek_is_hybrid_join_detects_first_batch_of_oversized_first_group() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));

        // multi-batch hybrid group: to_hash_map_batches(Some(_)) emits one
        // batch per input data batch; take the FIRST one, which (being an
        // oversized group spanning >1 batches) carries no sentinel.
        let hybrid_batches = create_join_hash_map_from_data_batches(
            vec![int32_data_batch(vec![1, 2]), int32_data_batch(vec![3])],
            std::slice::from_ref(&key),
        )?
        .to_hash_map_batches(Some(7))?;
        assert_eq!(hybrid_batches.len(), 2, "expected one batch per data batch");
        let first_batch_of_oversized_group = &hybrid_batches[0];

        // this batch has no sentinel row - peek_group_max_bucket can't see it.
        assert_eq!(peek_group_max_bucket(first_batch_of_oversized_group)?, None);
        // but peek_is_hybrid_join must still correctly identify it as hybrid.
        assert!(peek_is_hybrid_join(first_batch_of_oversized_group)?);

        // sanity check: a plain (non hybrid-join) batch must still be
        // correctly identified as NOT hybrid.
        let normal_batches =
            create_join_hash_map_from_data_batch(int32_data_batch(vec![1, 2, 3]), &[key])?
                .to_hash_map_batches(None)?;
        assert!(!peek_is_hybrid_join(&normal_batches[0])?);
        Ok(())
    }

    #[test]
    fn gather_no_columns_from_multiple_batches_preserves_rows() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let map = create_join_hash_map_from_data_batches(
            vec![int32_data_batch(vec![1, 2]), int32_data_batch(vec![3])],
            &[key],
        )?;

        // Column pruning can remove every build-side output column while
        // the join still needs to gather matched and unmatched build rows.
        let columns = map.gather_columns(&[], UInt32Array::from(vec![Some(0), Some(2), None]))?;
        assert!(columns.is_empty());
        assert_eq!(map.num_rows(), 3);
        Ok(())
    }

    #[test]
    fn gather_plain_multi_batch_columns_share_output_keys() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, true),
            Field::new("payload", DataType::Utf8, true),
        ]));
        let batches = vec![
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![10, 20])),
                    Arc::new(StringArray::from(vec!["a", "b"])),
                ],
            )?,
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(Int32Array::from(vec![30])),
                    Arc::new(StringArray::from(vec!["c"])),
                ],
            )?,
        ];
        let sources = batches
            .iter()
            .map(|batch| batch.columns().to_vec())
            .collect::<Vec<_>>();
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let map = create_join_hash_map_from_data_batches(batches, &[key])?;
        for _ in 0..3 {
            let counts = sources
                .iter()
                .map(|sources| sources.iter().map(Arc::strong_count).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            let output =
                map.gather_lazy_columns(&[0, 1], UInt32Array::from(vec![Some(2), None, Some(0)]))?;
            for (batch_sources, counts) in sources.iter().zip(counts) {
                for (source, count) in batch_sources.iter().zip(counts) {
                    assert_eq!(Arc::strong_count(source), count);
                }
            }
            assert_eq!(
                output[0]
                    .materialize()?
                    .as_primitive::<arrow::datatypes::Int32Type>(),
                &Int32Array::from(vec![Some(30), None, Some(10)])
            );
            assert_eq!(
                output[1].materialize()?.as_string::<i32>(),
                &StringArray::from(vec![Some("c"), None, Some("a")])
            );
        }
        Ok(())
    }

    #[test]
    fn gather_identity_reuses_payload_buffers() -> Result<()> {
        let batch = int32_data_batch(vec![10, 20, 30]);
        let source = batch.column(0).clone();
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let map = create_join_hash_map_from_data_batch(batch, &[key])?;
        let cols = map.gather_lazy_columns(&[0, 0], UInt32Array::from(vec![0, 1, 2]))?;
        for col in cols {
            assert!(Arc::ptr_eq(&source, &col.materialize()?));
        }
        for indices in [
            UInt32Array::from(vec![2, 1, 0]),
            UInt32Array::from(vec![Some(0), None, Some(2)]),
        ] {
            assert_eq!(
                map.gather_lazy_columns(&[0], indices.clone())?[0]
                    .materialize()?
                    .to_data(),
                arrow::compute::take(source.as_ref(), &indices, None)?.to_data()
            );
        }
        Ok(())
    }

    #[test]
    fn gather_lazy_columns_preserves_shared_source() -> Result<()> {
        let source: ArrayRef = Arc::new(Int32Array::from(vec![Some(10), None, Some(30), Some(40)]));
        let schema = int32_data_batch(vec![]).schema();
        let batches = vec![
            ColumnBatch::try_new(
                schema.clone(),
                vec![column(source.clone()).take_lazy(&Int32Array::from(vec![
                    Some(2),
                    None,
                    Some(0),
                ]))?],
                3,
            )?,
            ColumnBatch::try_new(
                schema,
                vec![column(source.clone()).take_lazy(&Int32Array::from(vec![3, 1]))?],
                2,
            )?,
        ];
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let map = create_join_hash_map(batches, &[key])?;
        let gathered = map.gather_lazy_columns(
            &[0],
            UInt32Array::from(vec![Some(3), Some(0), None, Some(1), Some(4), Some(2)]),
        )?;
        drop(map);
        assert_eq!(Arc::strong_count(&source), 1);
        assert_eq!(
            gathered[0]
                .materialize()?
                .as_primitive::<arrow::datatypes::Int32Type>(),
            &Int32Array::from(vec![Some(40), Some(30), None, None, None, Some(10)]),
        );
        Ok(())
    }

    #[test]
    fn gather_lazy_columns_retains_source_metadata() -> Result<()> {
        let source: ArrayRef = Arc::new(Int32Array::from(vec![10, 20]));
        let schema = int32_data_batch(vec![]).schema();
        let batches = vec![
            ColumnBatch::try_new(schema.clone(), vec![column(source.clone())], 2)?,
            ColumnBatch::try_new(
                schema,
                vec![column(source.clone()).take_lazy(&Int32Array::from(vec![1, 0]))?],
                2,
            )?,
            Arc::new(int32_data_batch(vec![30])) as LazyBatchRef,
        ];
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let map = create_join_hash_map(batches, &[key])?;
        let gathered = map.gather_lazy_columns(&[0], UInt32Array::from(vec![0, 2, 3]))?;
        drop(map);
        assert_eq!(Arc::strong_count(&source), 1);
        assert_eq!(
            gathered[0]
                .materialize()?
                .as_primitive::<arrow::datatypes::Int32Type>(),
            &Int32Array::from(vec![10, 20, 10])
        );
        drop(gathered);
        assert_eq!(Arc::strong_count(&source), 1);
        Ok(())
    }

    #[test]
    fn gather_lazy_columns_interleaves_selected_sources() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let batches = vec![
            int32_data_batch(vec![10, 20]),
            int32_data_batch(vec![30, 40]),
        ];
        let sources = batches
            .iter()
            .map(|batch| batch.column(0).clone())
            .collect::<Vec<_>>();
        let map = create_join_hash_map_from_data_batches(batches, &[key])?;
        let indices = UInt32Array::from(vec![Some(3), None, Some(0), Some(2), Some(3)]);
        let gathered = map.gather_lazy_columns(&[0], indices.clone())?;

        for source in &sources {
            assert!(Arc::strong_count(source) > 1);
        }
        let expected = Int32Array::from(vec![Some(40), None, Some(10), Some(30), Some(40)]);
        assert_eq!(
            gathered[0]
                .materialize()?
                .as_primitive::<arrow::datatypes::Int32Type>(),
            &expected
        );
        assert_eq!(
            map.gather_columns(&[0], indices)?[0].as_primitive::<arrow::datatypes::Int32Type>(),
            &expected
        );
        Ok(())
    }

    #[test]
    fn gather_lazy_columns_handles_empty_and_null_only_selections() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        for batches in [
            vec![int32_data_batch(vec![])],
            vec![int32_data_batch(vec![]), int32_data_batch(vec![])],
            vec![
                int32_data_batch(vec![]),
                int32_data_batch(vec![10]),
                int32_data_batch(vec![]),
            ],
        ] {
            let map = create_join_hash_map_from_data_batches(batches, std::slice::from_ref(&key))?;
            let empty = map.gather_lazy_columns(&[0], UInt32Array::from(Vec::<u32>::new()))?;
            assert_eq!(empty[0].materialize()?.len(), 0);
            assert!(
                map.gather_lazy_columns(&[], UInt32Array::from(vec![None]))?
                    .is_empty()
            );
            let nulls = map.gather_lazy_columns(&[0], UInt32Array::from(vec![None, None]))?;
            assert_eq!(nulls[0].materialize()?.null_count(), 2);
            if !map.is_empty() {
                assert_eq!(
                    map.gather_columns(&[0], UInt32Array::from(vec![0]))?[0]
                        .as_primitive::<arrow::datatypes::Int32Type>(),
                    &Int32Array::from(vec![10])
                );
            }
        }
        assert!(create_join_hash_map(vec![], &[key]).is_err());
        Ok(())
    }

    #[test]
    fn metadata_round_trips_with_and_without_table_bytes() -> Result<()> {
        let encoded = encode_metadata(None, Some(b"hello"));
        assert_eq!(decode_metadata(&encoded)?, (None, Some(b"hello".as_ref())));

        let encoded = encode_metadata(Some(42), Some(b"world"));
        assert_eq!(
            decode_metadata(&encoded)?,
            (Some(42), Some(b"world".as_ref()))
        );

        let encoded = encode_metadata(Some(0), None);
        assert_eq!(decode_metadata(&encoded)?, (Some(0), None));

        let encoded = encode_metadata(None, None);
        assert_eq!(decode_metadata(&encoded)?, (None, None));
        Ok(())
    }

    fn probe(map: &dyn JoinHashMap, keys: &[ArrayRef]) -> Result<Vec<MapValue>> {
        map.probe_batch(keys[0].len(), keys, &Time::default(), &Time::default())
    }

    fn batch_with_table(batch: &RecordBatch, bytes: &[u8]) -> Result<RecordBatch> {
        let mut metadata = BinaryBuilder::new();
        metadata.append_value(encode_metadata(None, Some(bytes)));
        metadata.append_nulls(batch.num_rows() - 1);
        Ok(RecordBatch::try_new(
            join_hash_map_schema(&batch.schema()),
            vec![
                batch.columns().to_vec(),
                vec![Arc::new(metadata.finish()) as ArrayRef],
            ]
            .concat(),
        )?)
    }

    #[test]
    fn primitive_and_general_round_trips() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let keys: ArrayRef = Arc::new(Int32Array::from(vec![Some(7), None, Some(-1), Some(7)]));
        let batch = RecordBatch::try_new(int32_data_batch(vec![]).schema(), vec![keys.clone()])?;
        let maps = [
            create_join_hash_map_from_data_batch(batch.clone(), std::slice::from_ref(&key))?,
            create_join_hash_map_with_hashes(
                batch.clone(),
                vec![keys.clone()],
                join_create_hashes(4, std::slice::from_ref(&keys)),
            )?,
        ];
        for (i, map) in maps.iter().enumerate() {
            assert_eq!(map.exact_key_matches(), i == 0);
            assert!(map.has_null_keys());
            let hash_time = Time::default();
            let expected = map.probe_batch(
                keys.len(),
                std::slice::from_ref(&keys),
                &hash_time,
                &Time::default(),
            )?;
            if map.exact_key_matches() {
                assert_eq!(hash_time.value(), 0);
            }
            assert_eq!(expected[0].get_range(map.mapped_indices()), &[0, 3]);
            assert!(expected[1].is_empty());
            assert_eq!(expected[2].get_single(), 2);
            let loaded = load_join_hash_map_batches(
                map.to_hash_map_batches(None)?,
                std::slice::from_ref(&key),
            )?;
            assert_eq!(loaded.exact_key_matches(), map.exact_key_matches());
            assert_eq!(
                probe(loaded.as_ref(), std::slice::from_ref(&keys))?,
                expected
            );
            assert_eq!(loaded.get_range(expected[0]), &[0, 3]);
            let mut bytes = vec![];
            map.write_table(&mut bytes)?;
            let mut cursor = Cursor::new(bytes.as_slice());
            assert_eq!(read_len(&mut cursor)?, TABLE_DISCRIMINATOR);
            let header = cursor.position() as usize;
            assert_eq!(bytes[header + 4], TABLE_VERSION);
            if map.exact_key_matches() {
                assert_eq!(bytes.len(), header + 6 + 12 + 2 * 12 + 3 * 4);
            }
        }
        Ok(())
    }

    #[test]
    fn current_table_format_rejects_unknown_and_truncation() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let keys: ArrayRef = Arc::new(Int32Array::from(vec![1, 1, 2]));
        let batch = RecordBatch::try_new(int32_data_batch(vec![]).schema(), vec![keys.clone()])?;
        let maps = [
            create_join_hash_map_from_data_batch(batch.clone(), std::slice::from_ref(&key))?,
            create_join_hash_map_with_hashes(
                batch.clone(),
                vec![keys.clone()],
                join_create_hashes(3, std::slice::from_ref(&keys)),
            )?,
        ];
        for map in maps {
            let mut bytes = vec![];
            map.write_table(&mut bytes)?;
            for end in 0..bytes.len() {
                assert!(
                    load_join_hash_map(
                        batch_with_table(&batch, &bytes[..end])?,
                        std::slice::from_ref(&key)
                    )
                    .is_err()
                );
            }
            let mut cursor = Cursor::new(bytes.as_slice());
            read_len(&mut cursor)?;
            let header = cursor.position() as usize;
            for offset in [header, header + 4, header + 5] {
                let mut unknown = bytes.clone();
                unknown[offset] = 255;
                assert!(
                    load_join_hash_map(
                        batch_with_table(&batch, &unknown)?,
                        std::slice::from_ref(&key)
                    )
                    .is_err()
                );
            }
            for discriminator in [TABLE_DISCRIMINATOR - 1, TABLE_DISCRIMINATOR + 1] {
                let mut unknown = vec![];
                write_len(discriminator, &mut unknown)?;
                unknown.extend_from_slice(&bytes[header..]);
                assert!(
                    load_join_hash_map(
                        batch_with_table(&batch, &unknown)?,
                        std::slice::from_ref(&key)
                    )
                    .is_err()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn general_probe_aligns_composite_nulls_and_string_keys() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Utf8, true),
            Field::new("b", DataType::Int32, true),
        ]));
        let columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![
                Some("x"),
                None,
                Some("y"),
                Some("x"),
                Some("x"),
            ])),
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(1),
                None,
                Some(1),
                Some(2),
            ])),
        ];
        let exprs: Vec<PhysicalExprRef> =
            vec![Arc::new(Column::new("a", 0)), Arc::new(Column::new("b", 1))];
        let map = create_join_hash_map_from_data_batch(
            RecordBatch::try_new(schema, columns.clone())?,
            &exprs,
        )?;
        assert!(!map.exact_key_matches());
        let values = probe(map.as_ref(), &columns)?;
        assert_eq!(values.len(), 5);
        assert!(values[1].is_empty());
        assert!(values[2].is_empty());
        assert_eq!(map.get_range(values[0]), &[0, 3]);
        assert_eq!(values[4].get_single(), 4);
        let loaded = load_join_hash_map_batches(map.to_hash_map_batches(Some(2))?, &exprs)?;
        assert_eq!(probe(loaded.as_ref(), &columns)?, values);
        let missing: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![Some("z"), None])),
            Arc::new(Int32Array::from(vec![1, 2])),
        ];
        assert!(
            probe(loaded.as_ref(), &missing)?
                .iter()
                .all(MapValue::is_empty)
        );
        Ok(())
    }

    #[test]
    fn empty_factory_and_general_null_only_probe() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        for data_type in [DataType::Int32, DataType::Utf8] {
            let schema = Arc::new(Schema::new(vec![Field::new("k", data_type, true)]));
            let map = create_empty_join_hash_map(schema, std::slice::from_ref(&key))?;
            assert!(map.is_empty());
            assert!(map.is_all_nulls());
            assert!(probe(map.as_ref(), map.key_columns())?.is_empty());
            assert_eq!(map.to_hash_map_batches(None)?[0].num_rows(), 0);
        }
        let keys: ArrayRef = Arc::new(StringArray::from(vec![None, None] as Vec<Option<&str>>));
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
        let map = create_join_hash_map_from_data_batch(
            RecordBatch::try_new(schema, vec![keys.clone()])?,
            &[key],
        )?;
        assert!(!map.exact_key_matches());
        assert!(map.is_all_nulls());
        assert_eq!(probe(map.as_ref(), &[keys])?, vec![MapValue::EMPTY; 2]);
        Ok(())
    }

    #[test]
    fn load_from_hash_map_batches_round_trips_multi_batch_group() -> Result<()> {
        let key: PhysicalExprRef = Arc::new(Column::new("k", 0));
        let batches = create_join_hash_map_from_data_batches(
            vec![int32_data_batch(vec![1, 2]), int32_data_batch(vec![3, 1])],
            std::slice::from_ref(&key),
        )?
        .to_hash_map_batches(Some(3))?;

        let loaded = load_join_hash_map_batches(batches, &[key])?;
        assert_eq!(loaded.num_rows(), 4);
        Ok(())
    }
}
