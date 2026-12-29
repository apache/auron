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

use std::{collections::VecDeque, io::Write, ops::Range};

use arrow::{array::AsArray, record_batch::RecordBatch};
use auron_jni_bridge::{is_task_running, jni_call};
use bytesize::ByteSize;
use count_write::CountWrite;
use datafusion::{common::Result, physical_plan::metrics::Time};
use datafusion_ext_commons::{
    arrow::{
        array_size::BatchSize,
        selection::{BatchInterleaver, create_batch_interleaver},
    },
    batch_size, df_execution_err,
    io::{WriteBatchRequest, ipc_compression::IpcCompressionWriter},
    suggested_batch_mem_size,
};
use jni::objects::GlobalRef;
#[cfg(test)]
use parking_lot::Mutex;

use crate::{
    common::{
        lazy::{LazyBatch, LazyBatchRef},
        offsetted::{Offsetted, OffsettedMergeIterator},
        timer_helper::TimerHelper,
    },
    shuffle::{
        Partitioning, evaluate_partition_ids, evaluate_range_partition_ids,
        evaluate_robin_partition_ids, rss::RssWriter,
    },
};

pub struct BufferedData {
    partition_id: usize,
    partitioning: Partitioning,
    staging_batches: Vec<LazyBatchRef>,
    staging_num_rows: usize,
    staging_mem_used: usize,
    sorted_batches: Vec<RecordBatch>,
    sorted_offsets: Vec<Vec<u32>>,
    num_rows: usize,
    sorted_mem_used: usize,
    output_io_time: Time,
    sort_time: Time,
    serialize_time: Time,
    compress_time: Time,
}

impl BufferedData {
    pub fn new(
        partitioning: Partitioning,
        partition_id: usize,
        output_io_time: Time,
        sort_time: Time,
        serialize_time: Time,
        compress_time: Time,
    ) -> Self {
        Self {
            partition_id,
            partitioning,
            staging_batches: vec![],
            staging_num_rows: 0,
            staging_mem_used: 0,
            sorted_batches: vec![],
            sorted_offsets: vec![],
            num_rows: 0,
            sorted_mem_used: 0,
            output_io_time,
            sort_time,
            serialize_time,
            compress_time,
        }
    }

    pub fn drain(&mut self) -> Self {
        std::mem::replace(
            self,
            Self::new(
                self.partitioning.clone(),
                self.partition_id,
                self.output_io_time.clone(),
                self.sort_time.clone(),
                self.serialize_time.clone(),
                self.compress_time.clone(),
            ),
        )
    }

    pub fn add_batch(&mut self, batch: LazyBatchRef) -> Result<()> {
        // first add to staging, mem used is doubled for later sorting
        self.num_rows += batch.num_rows();
        self.staging_num_rows += batch.num_rows();
        self.staging_mem_used += batch.get_estimated_materialized_mem_size() * 2;
        self.staging_batches.push(batch);

        // staging_mem_used is doubled for the sorted copy (see above), so this
        // bounds the transient memory of one flush (staging + sorted copy) to
        // SUGGESTED_BATCH_MEM_SIZE
        if self.staging_mem_used >= suggested_batch_mem_size() {
            self.flush_staging()?;
        }
        Ok(())
    }

    fn flush_staging(&mut self) -> Result<()> {
        let sorted_num_rows = self.num_rows - self.staging_num_rows;
        let staging_batches = std::mem::take(&mut self.staging_batches);
        let (offsets, sorted_batch) = self.sort_time.with_timer(|| {
            sort_batches_by_partition_id(
                staging_batches,
                &self.partitioning,
                sorted_num_rows,
                self.partition_id,
            )
        })?;
        self.staging_num_rows = 0;
        self.staging_mem_used = 0;

        self.sorted_mem_used += sorted_batch.get_batch_mem_size() + offsets.len() * 4;
        self.sorted_batches.push(sorted_batch);
        self.sorted_offsets.push(offsets);
        Ok(())
    }

    // write buffered data to spill/target file, returns uncompressed size and
    // offsets to each partition
    pub fn write<W: Write>(mut self, mut w: W) -> Result<Vec<u64>> {
        if self.num_rows == 0 {
            return Ok(vec![0; self.partitioning.partition_count() + 1]);
        }

        let mem_used = ByteSize(self.mem_used() as u64);
        log::info!("draining all buffered data, total_mem={mem_used}");

        if !self.staging_batches.is_empty() {
            self.flush_staging()?;
        }

        let output_io_time = self.output_io_time.clone();
        let serialize_time = self.serialize_time.clone();
        let compress_time = self.compress_time.clone();
        let num_partitions = self.partitioning.partition_count();
        // sink writes are timed into output_io_time; serialize_time covers the
        // write_batch scope (batch encoding into the compression stream) and
        // compress_time covers the finish_current_buf scope (compression block
        // finishing), both net of output io (with_timer_excluding)
        let mut writer =
            IpcCompressionWriter::new(CountWrite::from(output_io_time.wrap_writer(&mut w)));
        let mut offsets = vec![];
        let mut iter = self.into_sorted_batches()?;
        let mut cur_partition = None;
        let max_batch_rows = batch_size().max(1);

        while let Some((_group, runs)) = iter.next_partitions_chunk() {
            if !is_task_running() {
                df_execution_err!("task completed/killed")?;
            }

            for run in runs {
                if cur_partition != Some(run.partition_id) {
                    // finish the previous partition's compression block so
                    // that each partition's byte range can be decompressed
                    // independently, then record this partition's start
                    // offset (empty partitions in between are filled with
                    // the same boundary offset)
                    if cur_partition.is_some() {
                        compress_time.with_timer_excluding(&output_io_time, || {
                            writer.finish_current_buf()
                        })?;
                    }
                    offsets.resize(run.partition_id + 1, writer.inner().count());
                    cur_partition = Some(run.partition_id);
                }
                serialize_time.with_timer_excluding(&output_io_time, || {
                    run.write_to(&mut writer, max_batch_rows)
                })?;
            }
        }
        if cur_partition.is_some() {
            compress_time.with_timer_excluding(&output_io_time, || writer.finish_current_buf())?;
        }
        offsets.resize(num_partitions + 1, writer.inner().count());

        let compressed_size = ByteSize(offsets.last().cloned().unwrap_or_default());
        log::info!("all buffered data drained, compressed_size={compressed_size}");
        Ok(offsets)
    }

    // write buffered data to rss, returns uncompressed size
    pub fn write_rss(mut self, rss_partition_writer: GlobalRef) -> Result<()> {
        if self.num_rows == 0 {
            return Ok(());
        }

        let mem_used = ByteSize(self.mem_used() as u64);
        log::info!("draining all buffered data to rss, total_mem={mem_used}");

        if !self.staging_batches.is_empty() {
            self.flush_staging()?;
        }

        let output_io_time = self.output_io_time.clone();
        let serialize_time = self.serialize_time.clone();
        let compress_time = self.compress_time.clone();
        let mut iter = self.into_sorted_batches()?;
        // rss pushes are timed into output_io_time; serialize_time covers the
        // write_batch scope and compress_time covers the finish_current_buf
        // scope, both net of output io (with_timer_excluding)
        let mut writer = IpcCompressionWriter::new(
            output_io_time.wrap_writer(RssWriter::new(rss_partition_writer.clone(), 0)),
        );
        let mut total_pushed: u64 = 0;
        let mut cur_partition = None;
        let max_batch_rows = batch_size().max(1);

        while let Some((_group, runs)) = iter.next_partitions_chunk() {
            if !is_task_running() {
                df_execution_err!("task completed/killed")?;
            }

            for run in runs {
                if cur_partition != Some(run.partition_id) {
                    // finish the previous partition's compression block
                    // before retargeting the writer to this partition
                    // (set_output requires an empty block)
                    if cur_partition.is_some() {
                        compress_time.with_timer_excluding(&output_io_time, || {
                            writer.finish_current_buf()
                        })?;
                        total_pushed += writer.inner().0.total_written();
                    }
                    writer.set_output(output_io_time.wrap_writer(RssWriter::new(
                        rss_partition_writer.clone(),
                        run.partition_id,
                    )));
                    cur_partition = Some(run.partition_id);
                }
                serialize_time.with_timer_excluding(&output_io_time, || {
                    run.write_to(&mut writer, max_batch_rows)
                })?;
            }
        }
        if cur_partition.is_some() {
            compress_time.with_timer_excluding(&output_io_time, || writer.finish_current_buf())?;
            total_pushed += writer.inner().0.total_written();
        }

        output_io_time.with_timer(
            || jni_call!(AuronRssPartitionWriterBase(rss_partition_writer.as_obj()).flush() -> ()),
        )?;
        log::info!(
            "all buffered data drained to rss, pushed_compressed={}, uncompressed_mem={}",
            ByteSize(total_pushed),
            mem_used
        );
        Ok(())
    }

    pub(crate) fn into_sorted_batches(mut self) -> Result<PartitionedBatchesIterator<'static>> {
        if !self.staging_batches.is_empty() {
            self.flush_staging()?;
        }
        let num_partitions = self.partitioning.partition_count();
        // a partitions group accumulates about SUGGESTED_BATCH_MEM_SIZE of
        // data, measured from the sorted batches' memory sizes while merging
        PartitionedBatchesIterator::try_new(
            self.sorted_batches,
            self.sorted_offsets,
            num_partitions,
            suggested_batch_mem_size(),
        )
    }

    pub fn mem_used(&self) -> usize {
        self.sorted_mem_used + self.staging_mem_used
    }

    pub fn is_empty(&self) -> bool {
        self.sorted_batches.is_empty() && self.staging_batches.is_empty()
    }
}

/// One partition's rows within a partitions group (or one split of an
/// oversized partition chunk), as source-batch slices to be serialized
/// without gathering them first. Runs of one group have non-decreasing
/// partition ids.
pub struct PartitionRun {
    pub partition_id: usize,
    /// source slices in row order (views into the sorted batches)
    pub pieces: Vec<WriteBatchRequest>,
}

impl PartitionRun {
    fn write_to<W: Write>(
        &self,
        writer: &mut IpcCompressionWriter<W>,
        max_batch_rows: usize,
    ) -> Result<()> {
        let total_rows: usize = self.pieces.iter().map(|piece| piece.num_rows).sum();
        if total_rows <= max_batch_rows {
            return writer.write_batches_coalesced(&self.pieces);
        }

        let mut batch = Vec::new();
        let mut batch_rows = 0;
        for piece in &self.pieces {
            let mut offset = 0;
            while offset < piece.num_rows {
                let num_rows = (piece.num_rows - offset).min(max_batch_rows - batch_rows);
                let cols = if num_rows == piece.num_rows {
                    piece.cols.clone()
                } else {
                    piece
                        .cols
                        .iter()
                        .map(|col| col.slice(offset, num_rows))
                        .collect()
                };
                batch.push(WriteBatchRequest { num_rows, cols });
                offset += num_rows;
                batch_rows += num_rows;
                if batch_rows == max_batch_rows {
                    writer.write_batches_coalesced(&batch)?;
                    batch.clear();
                    batch_rows = 0;
                }
            }
        }
        if !batch.is_empty() {
            writer.write_batches_coalesced(&batch)?;
        }
        Ok(())
    }
}

/// A group of partitions returned by
/// [`PartitionedBatchesIterator::next_partitions_chunk`], carrying about
/// [`suggested_batch_mem_size`] of data in total.
pub struct PartitionsGroup {
    /// partition id range `[start, end)` covered by this group; may contain
    /// empty partitions in between
    pub partition_range: Range<usize>,
}

/// one merge item: `(part_id, batch_idx, rows of that sorted batch)`
type MergeItem = (usize, usize, Range<u32>);

pub(crate) struct PartitionedBatchesIterator<'a> {
    /// sorted source batches that runs' pieces slice into
    sorted_batches: Vec<RecordBatch>,
    merge_iter: OffsettedMergeIterator<'a, u32, usize>,
    /// estimated bytes per row of each sorted batch, used to measure merged
    /// data volume when forming partitions groups
    batch_mem_per_row: Vec<u64>,
    /// merge whole partitions into one group until the group carries about
    /// this much data; a group ends up with `[group_target_mem,
    /// 2 * group_target_mem)` of data unless merging runs out of partitions
    group_target_mem: usize,
    /// groups split out of an oversized partition chunk, served by subsequent
    /// calls before resuming partition merging
    pending_groups: VecDeque<(Range<usize>, Vec<MergeItem>)>,
}

impl<'a> PartitionedBatchesIterator<'a> {
    pub fn try_new(
        batches: Vec<RecordBatch>,
        batch_offsets: Vec<Vec<u32>>,
        num_partitions: usize,
        group_target_mem: usize,
    ) -> Result<Self> {
        let batch_mem_per_row = batches
            .iter()
            .map(|batch| ((batch.get_batch_mem_size() / batch.num_rows().max(1)) as u64).max(1))
            .collect();
        Ok(Self {
            sorted_batches: batches,
            merge_iter: OffsettedMergeIterator::new(
                num_partitions,
                batch_offsets
                    .into_iter()
                    .enumerate()
                    .map(|(idx, offsets)| Offsetted::new(offsets, idx))
                    .collect(),
            ),
            batch_mem_per_row,
            group_target_mem,
            pending_groups: VecDeque::new(),
        })
    }

    /// Returns the next group of partitions merged into one [`PartitionRun`]
    /// per partition (or per split of an oversized partition chunk). Runs
    /// carry the source-batch slices of their rows, so writers can serialize
    /// each partition straight from the sorted batches via
    /// [`IpcCompressionWriter::write_batches_coalesced`] - no gathering.
    ///
    /// Partitions are merged one by one through
    /// [`OffsettedMergeIterator::next_partition_chunk`], checking the group's
    /// data volume after each chunk (offsetted merging knows row counts only,
    /// so data volume is measured here from the sorted batches' memory sizes):
    ///
    /// * `[0, group_target_mem)`: merge the chunk and continue with the next
    ///   partition chunk;
    /// * `[group_target_mem, 2 * group_target_mem)`: merge the chunk and
    ///   finish the group;
    /// * `[2 * group_target_mem, ..)`: the chunk is oversized - keep it out of
    ///   this group, finish the group first, then split the oversized chunk
    ///   into `chunk_mem / group_target_mem` independent groups, served by
    ///   subsequent calls.
    pub fn next_partitions_chunk(&mut self) -> Option<(PartitionsGroup, Vec<PartitionRun>)> {
        // serve groups split out of an earlier oversized partition chunk
        // before resuming partition merging
        let (partition_range, items) = match self.pending_groups.pop_front() {
            Some(pending) => pending,
            None => match self.merge_next_group() {
                Some(group) => group,
                // the first merged chunk was oversized: its split groups were
                // queued into pending_groups, serve the first one now
                None => self.pending_groups.pop_front()?,
            },
        };

        // group consecutive items of the same partition into one run
        let mut runs: Vec<PartitionRun> = vec![];
        for (part_id, batch_idx, range) in items {
            let piece = WriteBatchRequest {
                num_rows: range.len(),
                cols: self.sorted_batches[batch_idx]
                    .slice(range.start as usize, range.len())
                    .columns()
                    .to_vec(),
            };
            match runs.last_mut() {
                Some(run) if run.partition_id == part_id => run.pieces.push(piece),
                _ => runs.push(PartitionRun {
                    partition_id: part_id,
                    pieces: vec![piece],
                }),
            }
        }
        if runs.is_empty() {
            return None;
        }
        Some((PartitionsGroup { partition_range }, runs))
    }

    /// Merges whole partitions (one [`OffsettedMergeIterator::next_partition_chunk`]
    /// each) into one group, measuring merged data volume along the way and
    /// applying the three-way merge policy documented on
    /// [`Self::next_partitions_chunk`]. Returns `None` when no partitions are
    /// left or the very first chunk is oversized (its split groups are queued
    /// into [`Self::pending_groups`]).
    fn merge_next_group(&mut self) -> Option<(Range<usize>, Vec<MergeItem>)> {
        let target_mem = self.group_target_mem.max(1) as u64;
        let mut items: Vec<MergeItem> = vec![];
        let mut group_mem: u64 = 0;
        let mut partition_range: Option<Range<usize>> = None;

        loop {
            let (part_id, chunk) = match self.merge_iter.next_partition_chunk() {
                Some(next) => next,
                None => break,
            };

            // collect this partition's items and measure their data volume.
            // items are (part_id, batch_idx, rows) - only offsets, row data
            // stays in the interleaver's source batches
            let mut chunk_items: Vec<MergeItem> = vec![];
            let mut chunk_mem: u64 = 0;
            for (batch_idx, range) in chunk {
                let batch_idx = *batch_idx;
                chunk_mem += (range.end - range.start) as u64 * self.batch_mem_per_row[batch_idx];
                chunk_items.push((part_id, batch_idx, range));
            }

            match group_mem + chunk_mem {
                // [0, group_target_mem): merge the chunk and continue with
                // the next partition chunk
                total if total < target_mem => {
                    items.extend(chunk_items);
                    group_mem = total;
                    match &mut partition_range {
                        Some(range) => range.end = part_id + 1,
                        None => partition_range = Some(part_id..part_id + 1),
                    }
                }
                // [group_target_mem, 2 * group_target_mem): merge the chunk
                // and finish the group
                total if total < target_mem * 2 => {
                    items.extend(chunk_items);
                    partition_range = Some(match partition_range {
                        Some(mut range) => {
                            range.end = part_id + 1;
                            range
                        }
                        None => part_id..part_id + 1,
                    });
                    break;
                }
                // [2 * group_target_mem, ..): the chunk is oversized - keep
                // it out of this group, finish the group first, then split
                // the oversized chunk into chunk_mem / group_target_mem
                // independent groups served by subsequent calls
                _ => {
                    let num_groups = (chunk_mem / target_mem).max(1) as usize;
                    for group_items in
                        split_chunk_items(chunk_items, &self.batch_mem_per_row, num_groups)
                    {
                        let part_id = group_items[0].0;
                        self.pending_groups
                            .push_back((part_id..part_id + 1, group_items));
                    }
                    break;
                }
            }
        }

        let partition_range = partition_range?;
        Some((partition_range, items))
    }
}

/// Split one partition chunk's items into `num_groups` groups carrying
/// roughly equal data volume. Row ranges are cut at row boundaries - every row
/// lands in exactly one group. Used to cut an oversized partition chunk into
/// independent partitions groups.
fn split_chunk_items(
    items: Vec<MergeItem>,
    batch_mem_per_row: &[u64],
    num_groups: usize,
) -> Vec<Vec<MergeItem>> {
    let num_groups = num_groups.max(1);
    let total_mem: u64 = items
        .iter()
        .map(|(_, batch_idx, rows)| rows.len() as u64 * batch_mem_per_row[*batch_idx])
        .sum();
    // ceil so all rows fit within num_groups groups
    let group_target = (total_mem.div_ceil(num_groups as u64)).max(1);

    let mut groups = Vec::with_capacity(num_groups);
    let mut queue: VecDeque<MergeItem> = items.into_iter().collect();
    let mut group: Vec<MergeItem> = Vec::new();
    let mut group_mem: u64 = 0;

    while let Some((part_id, batch_idx, rows)) = queue.pop_front() {
        let mem_per_row = batch_mem_per_row[batch_idx].max(1);
        let rows_mem = rows.len() as u64 * mem_per_row;
        let last_group = groups.len() + 1 >= num_groups;
        if group_mem + rows_mem <= group_target || rows.len() <= 1 || last_group {
            group_mem += rows_mem;
            group.push((part_id, batch_idx, rows));
        } else {
            let rows_needed = (group_target - group_mem).div_ceil(mem_per_row) as u32;
            let cut = rows.start + rows_needed.clamp(1, rows.len() as u32 - 1);
            group_mem += (cut - rows.start) as u64 * mem_per_row;
            group.push((part_id, batch_idx, rows.start..cut));
            queue.push_front((part_id, batch_idx, cut..rows.end));
        }
        // close the group once full - except when it is the last one, which
        // carries the remainder
        if group_mem >= group_target && groups.len() + 1 < num_groups {
            groups.push(std::mem::take(&mut group));
            group_mem = 0;
        }
    }
    if !group.is_empty() {
        groups.push(group);
    }
    groups
}

fn sort_batches_by_partition_id(
    batches: Vec<LazyBatchRef>,
    partitioning: &Partitioning,
    current_num_rows: usize,
    partition_id: usize,
) -> Result<(Vec<u32>, RecordBatch)> {
    let num_partitions = partitioning.partition_count();
    let mut round_robin_start_rows =
        (partition_id * 1000193 + current_num_rows) % partitioning.partition_count();

    let mut part_ids = Vec::new();
    let mut part_counts = vec![0u32; num_partitions];
    for batch in &batches {
        match partitioning {
            Partitioning::HashPartitioning(expr, num_partitions) => {
                let ids = evaluate_partition_ids(expr, batch.as_ref(), *num_partitions)?;
                extend_batch_part_ids(&mut part_ids, &mut part_counts, ids);
            }
            Partitioning::RoundRobinPartitioning(..) => {
                let ids = evaluate_robin_partition_ids(
                    partitioning,
                    batch.as_ref(),
                    round_robin_start_rows,
                );
                round_robin_start_rows += batch.num_rows();
                round_robin_start_rows %= partitioning.partition_count();
                extend_batch_part_ids(&mut part_ids, &mut part_counts, ids);
            }
            Partitioning::RangePartitioning(sort_expr, _, bounds) => {
                let ids = evaluate_range_partition_ids(batch.as_ref(), sort_expr, bounds)
                    .expect("failed to evaluate range partition ids");
                extend_batch_part_ids(&mut part_ids, &mut part_counts, ids);
            }
            Partitioning::BucketPartitioning(bucket_col_idx, ..) => {
                let ids = evaluate_bucket_partition_ids(batch.as_ref(), *bucket_col_idx)?;
                extend_batch_part_ids(&mut part_ids, &mut part_counts, ids);
            }
            _ => unreachable!("unsupported partitioning: {:?}", partitioning),
        }
    }

    counting_sort_and_interleave(&batches, part_ids, part_counts, num_partitions)
}

fn evaluate_bucket_partition_ids(batch: &dyn LazyBatch, bucket_col_idx: usize) -> Result<Vec<u32>> {
    Ok(batch
        .get_column(bucket_col_idx)?
        .materialize()?
        .as_primitive::<arrow::datatypes::Int32Type>()
        .values()
        .iter()
        .map(|&v| v as u32)
        .collect())
}

/// Appends one batch's partition ids to `part_ids`, counting each partition's
/// rows into `part_counts` in the same pass.
fn extend_batch_part_ids(
    part_ids: &mut Vec<u32>,
    part_counts: &mut [u32],
    batch_part_ids: impl IntoIterator<Item = u32>,
) {
    for part_id in batch_part_ids {
        part_counts[part_id as usize] += 1;
        part_ids.push(part_id);
    }
}

/// Counting-sorts one partition id per row (batch-major row order across
/// `batches`) into non-decreasing partition order and interleaves the rows into
/// a single `RecordBatch`. `part_counts` holds the per-partition row counts
/// computed while evaluating the ids. The scatter pass emits the interleaver's
/// `(batch_idx, row_idx)` index pairs directly while placing each row at its
/// partition's cursor - iterating the rows in input order keeps the sort
/// stable - so no intermediate sorted row-index array or repackaging pass is
/// needed. This is the common tail shared by every [`Partitioning`] variant in
/// [`sort_batches_by_partition_id`] - the only thing that differs between
/// variants is how partition ids are computed for each row.
pub(crate) fn counting_sort_and_interleave(
    batches: &[LazyBatchRef],
    part_ids: Vec<u32>,
    part_counts: Vec<u32>,
    num_partitions: usize,
) -> Result<(Vec<u32>, RecordBatch)> {
    // compute partitions: partition_offsets[p] is where partition p starts in
    // sorted order
    let mut partition_offsets = Vec::with_capacity(num_partitions + 1);
    let mut offset = 0;
    for part_count in part_counts {
        partition_offsets.push(offset);
        offset += part_count;
    }
    partition_offsets.push(offset);

    // scatter rows into (batch_idx, row_idx) index pairs at their partition's
    // cursor
    let mut cursors = partition_offsets[..num_partitions].to_vec();
    let mut sorted_indices = vec![(0u32, 0u32); part_ids.len()];
    let mut rows_done = 0;
    for (batch_idx, batch) in batches.iter().enumerate() {
        let batch_part_ids = &part_ids[rows_done..rows_done + batch.num_rows()];
        for (row_idx, &part_id) in batch_part_ids.iter().enumerate() {
            let cursor = &mut cursors[part_id as usize];
            sorted_indices[*cursor as usize] = (batch_idx as u32, row_idx as u32);
            *cursor += 1;
        }
        rows_done += batch.num_rows();
    }

    // get sorted batch
    let batches = batches
        .iter()
        .map(|batch| batch.materialize())
        .collect::<Result<Vec<_>>>()?;
    let batches_interleaver: BatchInterleaver<(u32, u32)> =
        create_batch_interleaver(&batches, true)?;
    let sorted_batch = batches_interleaver(&sorted_indices)?;
    Ok((partition_offsets, sorted_batch))
}

#[cfg(test)]
mod test {
    use std::sync::Arc;

    use arrow::{
        array::{ArrayRef, Int32Array},
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
        row::{RowConverter, Rows, SortField},
    };
    use arrow_schema::SortOptions;
    use datafusion::{
        assert_batches_eq,
        common::Result,
        physical_expr::{PhysicalSortExpr, expressions::Column},
    };

    use super::*;
    use crate::common::lazy::{ColumnBatch, column, concat_batches};

    #[test]
    fn test_lazy_grouping_matches_raw_batches() -> Result<()> {
        use arrow::array::StringArray;
        use datafusion::{common::ScalarValue, physical_expr::expressions::Literal};

        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int32, true),
            Field::new("payload", DataType::Utf8, true),
            Field::new("null", DataType::Null, true),
        ]));
        let raw = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(1), Some(0), None, Some(1)])),
                Arc::new(StringArray::from(vec![
                    Some("a"),
                    None,
                    Some("ccc"),
                    Some("d"),
                ])),
                Arc::new(arrow::array::NullArray::new(4)),
            ],
        )?;
        let selected = LazyBatch::take(
            &raw,
            None,
            &Int32Array::from(vec![Some(3), None, Some(1), Some(0)]),
        )?;
        let composite = concat_batches(schema.clone(), &[selected.clone(), selected.clone()])?;
        let converter = RowConverter::new(vec![SortField::new(DataType::Int32)])?;
        let bounds = Arc::new(converter.convert_columns(&[Arc::new(Int32Array::from(vec![0]))])?);
        let partitionings = vec![
            Partitioning::HashPartitioning(Arc::new(Literal::new(ScalarValue::Int32(Some(1)))), 3),
            Partitioning::RoundRobinPartitioning(3),
            Partitioning::RangePartitioning(
                vec![PhysicalSortExpr {
                    expr: Arc::new(Column::new("key", 0)),
                    options: SortOptions::default(),
                }],
                2,
                bounds,
            ),
        ];
        for input in [Arc::new(raw.clone()) as LazyBatchRef, selected, composite] {
            for mixed in [false, true] {
                let mut batches = vec![input.clone(), input.clone()];
                if mixed {
                    batches.insert(1, Arc::new(raw.clone()));
                    batches.push(Arc::new(RecordBatch::new_empty(schema.clone())));
                }
                let eager = batches
                    .iter()
                    .map(|batch| {
                        batch
                            .materialize()
                            .map(|batch| Arc::new(batch) as LazyBatchRef)
                    })
                    .collect::<Result<Vec<_>>>()?;
                for partitioning in &partitionings {
                    let (expected_offsets, expected) =
                        sort_batches_by_partition_id(eager.clone(), partitioning, 5, 2)?;
                    let (offsets, actual) =
                        sort_batches_by_partition_id(batches.clone(), partitioning, 5, 2)?;
                    assert_eq!(offsets, expected_offsets);
                    assert_eq!(actual, expected);
                    for partition in 0..partitioning.partition_count() {
                        let start = offsets[partition] as usize;
                        let len = (offsets[partition + 1] - offsets[partition]) as usize;
                        assert_eq!(actual.slice(start, len), expected.slice(start, len));
                    }
                }
            }
        }
        let empty: LazyBatchRef = Arc::new(RecordBatch::new_empty(schema));
        let (offsets, output) =
            sort_batches_by_partition_id(vec![empty.clone(), empty], &partitionings[0], 0, 0)?;
        assert_eq!(offsets, vec![0, 0, 0, 0]);
        assert_eq!(output.num_rows(), 0);
        let zero_columns: LazyBatchRef = Arc::new(RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(4)),
        )?);
        for zero_columns in [zero_columns.clone(), zero_columns.project(&[])?] {
            let (offsets, output) = sort_batches_by_partition_id(
                vec![zero_columns.clone(), zero_columns],
                &partitionings[0],
                0,
                0,
            )?;
            // constant hash key -> all rows land in a single partition
            assert_eq!(offsets.first(), Some(&0));
            assert_eq!(offsets.last(), Some(&8));
            assert_eq!(offsets.windows(2).filter(|w| w[0] != w[1]).count(), 1);
            assert_eq!(output.num_rows(), 8);
            assert_eq!(output.num_columns(), 0);
        }
        Ok(())
    }

    #[test]
    fn test_lazy_drain_releases_staging_and_preserves_partitions() -> Result<()> {
        let source: ArrayRef = Arc::new(Int32Array::from(vec![1, 0, 1, 0]));
        let weak = Arc::downgrade(&source);
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, false)]));
        let input = ColumnBatch::try_new(schema, vec![column(source)], 4)?
            .take(None, &Int32Array::from(vec![3, 2, 1, 0]))?;
        let mut data = BufferedData::new(
            Partitioning::HashPartitioning(Arc::new(Column::new("key", 0)), 3),
            0,
            Time::new(),
            Time::new(),
            Time::new(),
            Time::new(),
        );
        data.add_batch(input)?;
        assert!(weak.upgrade().is_some());
        let mut drained = data.drain();
        assert!(data.is_empty());
        assert_eq!(data.mem_used(), 0);
        drained.flush_staging()?;
        assert!(weak.upgrade().is_none());
        assert_eq!(
            drained.mem_used(),
            drained.sorted_batches[0].get_batch_mem_size() + 16
        );
        let mut iter = drained.into_sorted_batches()?;
        let mut counts = vec![0; 3];
        while let Some((group, runs)) = iter.next_partitions_chunk() {
            // runs must be in non-decreasing partition order, inside the
            // group's partition range
            let mut last_part = 0;
            for (i, run) in runs.iter().enumerate() {
                if i > 0 {
                    assert!(run.partition_id >= last_part);
                }
                last_part = run.partition_id;
                assert!(group.partition_range.contains(&run.partition_id));
                counts[run.partition_id] +=
                    run.pieces.iter().map(|piece| piece.num_rows).sum::<usize>();
            }
        }
        // equal keys hash into the same partition: two rows per key group
        assert_eq!(counts.iter().sum::<usize>(), 4);
        assert!(counts.iter().all(|&count| count % 2 == 0));
        Ok(())
    }

    #[test]
    fn test_next_partitions_chunk_groups_align_to_target() -> Result<()> {
        // 7 partitions with rows [2, 0, 2, 2, 0, 2, 4]; rows of partition p
        // carry value p in column "a"
        let batch = build_table_i32(
            ("a", &vec![0, 0, 2, 2, 3, 3, 5, 5, 6, 6, 6, 6]),
            ("b", &(0..12).collect::<Vec<i32>>()),
            ("c", &(0..12).collect::<Vec<i32>>()),
        )?;
        let offsets = vec![0, 2, 2, 4, 6, 6, 8, 12];
        let num_partitions = 7;
        // groups merge whole partitions until ~3 rows worth of data
        let group_target_mem = batch.get_batch_mem_size() * 3 / 12;
        let mut iter = PartitionedBatchesIterator::try_new(
            vec![batch],
            vec![offsets.clone()],
            num_partitions,
            group_target_mem,
        )?;

        let mut groups = vec![];
        let mut counts = vec![0; num_partitions];
        let mut num_batches = 0;
        let mut num_multi_partition_groups = 0;
        while let Some((group, runs)) = iter.next_partitions_chunk() {
            groups.push(group.partition_range.clone());
            num_batches += 1;
            if runs.len() > 1 {
                num_multi_partition_groups += 1;
            }
            for run in &runs {
                assert!(group.partition_range.contains(&run.partition_id));
                for piece in &run.pieces {
                    counts[run.partition_id] += piece.num_rows;

                    // rows of a piece all belong to its partition (column
                    // "a" holds the partition id)
                    let a = piece.cols[0].as_primitive::<arrow::datatypes::Int32Type>();
                    for row in 0..piece.num_rows {
                        assert_eq!(a.value(row), run.partition_id as i32);
                    }
                }
            }
        }

        // groups are ascending, non-overlapping and cover every non-empty
        // partition; each holds ~3 rows of data (last one may be less), and
        // one group is emitted as one logical batch per partition run
        assert_eq!(groups, vec![0..3, 3..6, 6..7]);
        assert_eq!(counts, vec![2, 0, 2, 2, 0, 2, 4]);
        assert_eq!(num_batches, 3);
        assert!(num_multi_partition_groups >= 1);
        Ok(())
    }

    #[test]
    fn test_oversized_partition_chunk_is_split() -> Result<()> {
        // 3 partitions with rows [2, 8, 2]; rows of partition p carry value p
        // in column "a". the p1 chunk alone exceeds 2 * group_target_mem and
        // must not join group 1: it is split into chunk_mem / group_target_mem
        // independent groups instead
        let batch = build_table_i32(
            ("a", &vec![0, 0, 1, 1, 1, 1, 1, 1, 1, 1, 2, 2]),
            ("b", &(0..12).collect::<Vec<i32>>()),
            ("c", &(0..12).collect::<Vec<i32>>()),
        )?;
        let offsets = vec![0, 2, 10, 12];
        let num_partitions = 3;
        // group target = 3 rows worth of data (same per-row estimate as
        // try_new: batch mem / batch rows)
        let group_target_mem = batch.get_batch_mem_size() / 12 * 3;
        let mut iter = PartitionedBatchesIterator::try_new(
            vec![batch],
            vec![offsets.clone()],
            num_partitions,
            group_target_mem,
        )?;

        let mut groups = vec![];
        let mut group_rows = vec![];
        let mut counts = vec![0; num_partitions];
        while let Some((group, runs)) = iter.next_partitions_chunk() {
            groups.push(group.partition_range.clone());
            let mut rows = 0;
            for run in &runs {
                assert!(group.partition_range.contains(&run.partition_id));
                for piece in &run.pieces {
                    counts[run.partition_id] += piece.num_rows;
                    rows += piece.num_rows;
                    let a = piece.cols[0].as_primitive::<arrow::datatypes::Int32Type>();
                    for row in 0..piece.num_rows {
                        assert_eq!(a.value(row), run.partition_id as i32);
                    }
                }
            }
            group_rows.push(rows);
        }

        // group 1 = p0 only (the oversized p1 chunk is kept out), then the
        // p1 chunk split into 8/3 = 2 groups of ~4 rows each, then p2 alone
        assert_eq!(groups, vec![0..1, 1..2, 1..2, 2..3]);
        assert_eq!(counts, vec![2, 8, 2]);
        assert_eq!(group_rows, vec![2, 4, 4, 2]);
        Ok(())
    }

    #[test]
    fn test_oversized_first_chunk_is_split() -> Result<()> {
        // 2 partitions with rows [10, 2]: the very first chunk is oversized,
        // so no group can be merged before it - all its split groups must be
        // served before the p1 group
        let batch = build_table_i32(
            ("a", &vec![0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1]),
            ("b", &(0..12).collect::<Vec<i32>>()),
            ("c", &(0..12).collect::<Vec<i32>>()),
        )?;
        let offsets = vec![0, 10, 12];
        let num_partitions = 2;
        let group_target_mem = batch.get_batch_mem_size() / 12 * 3;
        let mut iter = PartitionedBatchesIterator::try_new(
            vec![batch],
            vec![offsets.clone()],
            num_partitions,
            group_target_mem,
        )?;

        let mut groups = vec![];
        let mut counts = vec![0; num_partitions];
        while let Some((group, runs)) = iter.next_partitions_chunk() {
            groups.push(group.partition_range.clone());
            for run in &runs {
                counts[run.partition_id] +=
                    run.pieces.iter().map(|piece| piece.num_rows).sum::<usize>();
            }
        }

        // p0's chunk (10 rows > 2 * target) splits into 10/3 = 3 groups,
        // then p1 forms its own group
        assert_eq!(groups, vec![0..1, 0..1, 0..1, 1..2]);
        assert_eq!(counts, vec![10, 2]);
        Ok(())
    }

    #[test]
    fn test_write_offsets_partition_roundtrip() -> Result<()> {
        use std::io::Cursor;

        use datafusion_ext_commons::io::ipc_compression::IpcCompressionReader;

        // 8 partitions with rows [3, 0, 0, 1, 2, 0, 4, 1] (consecutive empty
        // partitions included); rows of partition p carry value p in "~BUCKET"
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("~BUCKET", DataType::Int32, false),
        ]));
        let bucket_values = vec![0, 0, 0, 3, 4, 4, 6, 6, 6, 6, 7];
        let num_rows = bucket_values.len();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from((0..num_rows as i32).collect::<Vec<i32>>())) as ArrayRef,
                Arc::new(Int32Array::from(bucket_values)) as ArrayRef,
            ],
        )?;

        let num_partitions = 8;
        let mut data = BufferedData::new(
            Partitioning::BucketPartitioning(1, num_partitions),
            0,
            Time::new(),
            Time::new(),
            Time::new(),
            Time::new(),
        );
        data.add_batch(Arc::new(batch))?;

        let mut buf = vec![];
        let offsets = data.write(&mut buf)?;

        assert_eq!(offsets.len(), num_partitions + 1);
        assert!(offsets.windows(2).all(|w| w[0] <= w[1]));
        assert_eq!(offsets[num_partitions] as usize, buf.len());

        let expected_rows = vec![3, 0, 0, 1, 2, 0, 4, 1];
        for part in 0..num_partitions {
            let range = offsets[part] as usize..offsets[part + 1] as usize;
            let mut ipc_reader = IpcCompressionReader::new(Cursor::new(buf[range].to_vec()));
            let mut rows = 0;
            while let Some((num_rows, cols)) = ipc_reader.read_batch(&schema)? {
                rows += num_rows;
                let buckets = cols[1].as_primitive::<arrow::datatypes::Int32Type>();
                for row in 0..num_rows {
                    assert_eq!(buckets.value(row), part as i32);
                }
            }
            assert_eq!(rows, expected_rows[part]);
        }
        Ok(())
    }

    fn build_table_i32(
        a: (&str, &Vec<i32>),
        b: (&str, &Vec<i32>),
        c: (&str, &Vec<i32>),
    ) -> Result<RecordBatch> {
        let schema = Schema::new(vec![
            Field::new(a.0, DataType::Int32, false),
            Field::new(b.0, DataType::Int32, false),
            Field::new(c.0, DataType::Int32, false),
        ]);

        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(a.1.clone())),
                Arc::new(Int32Array::from(b.1.clone())),
                Arc::new(Int32Array::from(c.1.clone())),
            ],
        )?;
        Ok(batch)
    }

    #[test]
    fn test_add_batch_flushes_by_mem_size() -> Result<()> {
        let values = (0..1000).collect::<Vec<_>>();
        let record_batch = build_table_i32(("a", &values), ("b", &values), ("c", &values))?;
        let batch_mem_used = record_batch.get_estimated_materialized_mem_size() * 2;

        // Ensure this fixture needs several batches to cross the threshold.
        assert!(batch_mem_used < suggested_batch_mem_size());

        let num_batches = suggested_batch_mem_size().div_ceil(batch_mem_used);
        let mut buffered_data = BufferedData::new(
            Partitioning::RoundRobinPartitioning(4),
            0,
            Time::new(),
            Time::new(),
            Time::new(),
            Time::new(),
        );

        for _ in 1..num_batches {
            buffered_data.add_batch(Arc::new(record_batch.clone()))?;
        }
        assert!(buffered_data.sorted_batches.is_empty());

        buffered_data.add_batch(Arc::new(record_batch))?;
        assert_eq!(buffered_data.sorted_batches.len(), 1);
        assert_eq!(
            buffered_data.sorted_batches[0].num_rows(),
            num_batches * values.len()
        );
        assert!(buffered_data.staging_batches.is_empty());
        Ok(())
    }

    #[test]
    fn test_hash_partition_id_expr() -> Result<()> {
        use datafusion::{
            common::ScalarValue,
            logical_expr::Operator,
            physical_expr::expressions::{BinaryExpr, Literal},
        };

        let batch = build_table_i32(
            ("a", &vec![10, 20, 30, 40]),
            ("b", &vec![1, 0, 1, 0]),
            ("c", &vec![0, 0, 0, 0]),
        )?;
        let expr = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b", 1)),
            Operator::Plus,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
        ));
        let partitioning = Partitioning::HashPartitioning(expr, 3);
        let (offsets, sorted) = sort_batches_by_partition_id(
            vec![Arc::new(batch.clone()), Arc::new(batch)],
            &partitioning,
            0,
            0,
        )?;
        assert_eq!(offsets, vec![0, 0, 4, 8]);
        let ids = sorted
            .column(1)
            .as_primitive::<arrow::datatypes::Int32Type>();
        for partition in 0..3 {
            for row in offsets[partition]..offsets[partition + 1] {
                assert_eq!(ids.value(row as usize) + 1, partition as i32);
            }
        }
        Ok(())
    }

    #[test]
    fn test_scalar_partition_id_expr() -> Result<()> {
        use datafusion::{common::ScalarValue, physical_expr::expressions::Literal};

        let batch = build_table_i32(
            ("a", &vec![10, 20, 30]),
            ("b", &vec![0, 1, 2]),
            ("c", &vec![0, 0, 0]),
        )?;
        let partitioning =
            Partitioning::HashPartitioning(Arc::new(Literal::new(ScalarValue::Int32(Some(2)))), 4);
        let (offsets, sorted) =
            sort_batches_by_partition_id(vec![Arc::new(batch.clone())], &partitioning, 0, 0)?;
        assert_eq!(offsets, vec![0, 0, 0, 3, 3]);
        assert_eq!(sorted.num_rows(), batch.num_rows());
        for value in [
            ScalarValue::Int32(Some(-1)),
            ScalarValue::Int32(Some(4)),
            ScalarValue::Int32(None),
            ScalarValue::Int64(Some(0)),
        ] {
            let partitioning = Partitioning::HashPartitioning(Arc::new(Literal::new(value)), 4);
            assert!(
                sort_batches_by_partition_id(vec![Arc::new(batch.clone())], &partitioning, 0, 0)
                    .is_err()
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_round_robin() -> Result<()> {
        let record_batch = build_table_i32(
            ("a", &vec![19, 18, 17, 16, 15, 14, 13, 12, 11, 10]),
            ("b", &vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
            ("c", &vec![5, 6, 7, 8, 9, 0, 1, 2, 3, 4]),
        )?;

        let round_robin_partitioning = Partitioning::RoundRobinPartitioning(4);
        let (_parts, sorted_batch) = sort_batches_by_partition_id(
            vec![Arc::new(record_batch)],
            &round_robin_partitioning,
            3,
            0,
        )?;

        // rows within a partition stay in input order (the counting sort is
        // stable)
        let expected = vec![
            "+----+---+---+",
            "| a  | b | c |",
            "+----+---+---+",
            "| 18 | 1 | 6 |",
            "| 14 | 5 | 0 |",
            "| 10 | 9 | 4 |",
            "| 17 | 2 | 7 |",
            "| 13 | 6 | 1 |",
            "| 16 | 3 | 8 |",
            "| 12 | 7 | 2 |",
            "| 19 | 0 | 5 |",
            "| 15 | 4 | 9 |",
            "| 11 | 8 | 3 |",
            "+----+---+---+",
        ];
        assert_batches_eq!(expected, &vec![sorted_batch]);
        Ok(())
    }

    #[tokio::test]
    async fn test_range_partition() -> Result<()> {
        let record_batch = build_table_i32(
            ("a", &vec![19, 18, 17, 16, 15, 14, 13, 12, 11, 10]),
            ("b", &vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
            ("c", &vec![5, 6, 7, 8, 9, 0, 1, 2, 3, 4]),
        )?;
        let sort_exprs = vec![PhysicalSortExpr {
            expr: Arc::new(Column::new("a", 0)),
            options: SortOptions::default(),
        }];
        let bound1 = Arc::new(Int32Array::from_iter_values([11, 14, 17])) as ArrayRef;
        let bounds = vec![bound1];

        let sort_row_converter = Arc::new(Mutex::new(RowConverter::new(
            sort_exprs
                .iter()
                .map(|expr: &PhysicalSortExpr| {
                    Ok(SortField::new_with_options(
                        expr.expr.data_type(&record_batch.schema())?,
                        expr.options,
                    ))
                })
                .collect::<Result<Vec<SortField>>>()?,
        )?));

        let rows: Rows = sort_row_converter.lock().convert_columns(&bounds)?;
        let partition_num = rows.num_rows() + 1;

        let range_repartitioning =
            Partitioning::RangePartitioning(sort_exprs, partition_num, Arc::from(rows));
        let (_parts, sorted_batch) = sort_batches_by_partition_id(
            vec![Arc::new(record_batch)],
            &range_repartitioning,
            0,
            0,
        )?;

        let expected = vec![
            "+----+---+---+",
            "| a  | b | c |",
            "+----+---+---+",
            "| 11 | 8 | 3 |",
            "| 10 | 9 | 4 |",
            "| 14 | 5 | 0 |",
            "| 13 | 6 | 1 |",
            "| 12 | 7 | 2 |",
            "| 17 | 2 | 7 |",
            "| 16 | 3 | 8 |",
            "| 15 | 4 | 9 |",
            "| 19 | 0 | 5 |",
            "| 18 | 1 | 6 |",
            "+----+---+---+",
        ];
        assert_batches_eq!(expected, &vec![sorted_batch]);
        Ok(())
    }

    #[tokio::test]
    async fn test_range_partition_2() -> Result<()> {
        let record_batch = build_table_i32(
            ("a", &vec![19, 18, 17, 16, 15, 14, 13, 12, 11, 10]),
            ("b", &vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
            ("c", &vec![5, 6, 7, 8, 9, 0, 1, 2, 3, 4]),
        )?;
        let sort_exprs = vec![
            PhysicalSortExpr {
                expr: Arc::new(Column::new("a", 0)),
                options: SortOptions::default(),
            },
            PhysicalSortExpr {
                expr: Arc::new(Column::new("b", 1)),
                options: SortOptions::default(),
            },
        ];
        let bound1 = Arc::new(Int32Array::from_iter_values([11, 14, 17])) as ArrayRef;
        let bound2 = Arc::new(Int32Array::from_iter_values([1, 3, 5])) as ArrayRef;

        let bounds = vec![bound1, bound2];

        let sort_row_converter = Arc::new(Mutex::new(RowConverter::new(
            sort_exprs
                .iter()
                .map(|expr: &PhysicalSortExpr| {
                    Ok(SortField::new_with_options(
                        expr.expr.data_type(&record_batch.schema())?,
                        expr.options,
                    ))
                })
                .collect::<Result<Vec<SortField>>>()?,
        )?));

        let rows: Rows = sort_row_converter.lock().convert_columns(&bounds)?;
        let partition_num = rows.num_rows() + 1;

        let range_repartitioning =
            Partitioning::RangePartitioning(sort_exprs, partition_num, Arc::from(rows));
        let (_parts, sorted_batch) = sort_batches_by_partition_id(
            vec![Arc::new(record_batch)],
            &range_repartitioning,
            0,
            0,
        )?;

        let expected = vec![
            "+----+---+---+",
            "| a  | b | c |",
            "+----+---+---+",
            "| 10 | 9 | 4 |",
            "| 13 | 6 | 1 |",
            "| 12 | 7 | 2 |",
            "| 11 | 8 | 3 |",
            "| 17 | 2 | 7 |",
            "| 16 | 3 | 8 |",
            "| 15 | 4 | 9 |",
            "| 14 | 5 | 0 |",
            "| 19 | 0 | 5 |",
            "| 18 | 1 | 6 |",
            "+----+---+---+",
        ];
        assert_batches_eq!(expected, &vec![sorted_batch]);
        Ok(())
    }

    #[tokio::test]
    async fn test_bucket_partitioning() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("~BUCKET", DataType::Int32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![10, 20, 30, 40, 50, 60, 70, 80])) as ArrayRef,
                Arc::new(Int32Array::from(vec![2, 0, 1, 0, 2, 1, 0, 2])) as ArrayRef,
            ],
        )?;
        let bucket_col_idx = 1;
        let num_buckets = 3;
        let bucket_partitioning = Partitioning::BucketPartitioning(bucket_col_idx, num_buckets);
        let (offsets, sorted_batch) =
            sort_batches_by_partition_id(vec![Arc::new(batch)], &bucket_partitioning, 0, 0)?;

        // every row must land in the bucket range implied by its own ~BUCKET value
        let bucket_col = sorted_batch
            .column(bucket_col_idx)
            .as_primitive::<arrow::datatypes::Int32Type>();
        for bucket in 0..num_buckets {
            let (start, end) = (offsets[bucket] as usize, offsets[bucket + 1] as usize);
            for row in start..end {
                assert_eq!(bucket_col.value(row), bucket as i32);
            }
        }
        assert_eq!(offsets.len(), num_buckets + 1);
        assert_eq!(
            *offsets.last().expect("expected final bucket offset") as usize,
            sorted_batch.num_rows()
        );
        assert_eq!(sorted_batch.num_rows(), 8);
        Ok(())
    }
}
