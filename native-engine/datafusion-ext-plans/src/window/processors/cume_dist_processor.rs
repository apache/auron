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

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, Float64Builder},
    record_batch::RecordBatch,
};
use datafusion::common::Result;

use crate::window::{WindowFunctionProcessor, window_context::WindowContext};

pub struct CumeDistProcessor {
    batches: Vec<RecordBatch>,
    batch_offsets: Vec<usize>,
    partition_size: usize,
    batch_idx: usize,
    /// Cached (order key, exclusive global end index) of a trailing peer group
    /// that continues into subsequent batches.
    open_group: Option<(Vec<u8>, usize)>,
}

impl CumeDistProcessor {
    pub fn new() -> Self {
        Self {
            batches: Vec::new(),
            batch_offsets: Vec::new(),
            partition_size: 0,
            batch_idx: 0,
            open_group: None,
        }
    }

    fn find_group_end(
        &self,
        context: &WindowContext,
        key: &[u8],
        from_batch_idx: usize,
    ) -> Result<usize> {
        for batch_idx in from_batch_idx..self.batches.len() {
            let batch = &self.batches[batch_idx];
            if batch.num_rows() == 0 {
                continue;
            }
            let order_rows = context.get_order_rows(batch)?;
            if order_rows.row(0).as_ref() != key {
                return Ok(self.batch_offsets[batch_idx]);
            }
            let mut idx = 1;
            while idx < batch.num_rows() && order_rows.row(idx).as_ref() == key {
                idx += 1;
            }
            if idx < batch.num_rows() {
                return Ok(self.batch_offsets[batch_idx] + idx);
            }
        }
        Ok(self.partition_size)
    }
}

impl Default for CumeDistProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl WindowFunctionProcessor for CumeDistProcessor {
    fn begin_partition(&mut self, partition_size: usize) {
        self.partition_size = partition_size;
        self.batch_idx = 0;
        self.open_group = None;
    }

    fn prepare_partition(
        &mut self,
        _context: &WindowContext,
        batches: &[RecordBatch],
    ) -> Result<()> {
        self.batches = batches.to_vec();
        self.batch_offsets.clear();
        self.batch_offsets.push(0);
        for batch in batches {
            let offset = *self.batch_offsets.last().unwrap_or(&0);
            self.batch_offsets.push(offset + batch.num_rows());
        }
        self.partition_size = *self.batch_offsets.last().unwrap_or(&0);
        Ok(())
    }

    fn process_batch(&mut self, context: &WindowContext, batch: &RecordBatch) -> Result<ArrayRef> {
        let order_rows = context.get_order_rows(batch)?;
        let mut builder = Float64Builder::with_capacity(batch.num_rows());
        let base_idx = self.batch_offsets[self.batch_idx];
        let num_rows = batch.num_rows();
        let partition_size = self.partition_size as f64;

        let mut peer_start = 0usize;
        while peer_start < num_rows {
            let peer_key = order_rows.row(peer_start).as_ref().to_vec();
            let mut peer_end = peer_start + 1;
            while peer_end < num_rows && order_rows.row(peer_end).as_ref() == peer_key.as_slice() {
                peer_end += 1;
            }

            let group_end = if peer_end < num_rows {
                // Peer group closes inside this batch.
                self.open_group = None;
                base_idx + peer_end
            } else if let Some((open_key, open_end)) = &self.open_group
                && open_key.as_slice() == peer_key.as_slice()
            {
                // Same trailing group as the previous batch.
                *open_end
            } else {
                let end = self.find_group_end(context, &peer_key, self.batch_idx + 1)?;
                self.open_group = Some((peer_key.clone(), end));
                end
            };

            let cume_dist = group_end as f64 / partition_size;
            for _ in peer_start..peer_end {
                builder.append_value(cume_dist);
            }
            peer_start = peer_end;
        }

        self.batch_idx += 1;
        Ok(Arc::new(builder.finish()))
    }

    fn end_partition(&mut self) -> Result<()> {
        self.batches.clear();
        self.batch_offsets.clear();
        self.open_group = None;
        Ok(())
    }
}
