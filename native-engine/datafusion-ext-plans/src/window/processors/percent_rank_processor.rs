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

pub struct PercentRankProcessor {
    cur_partition: Box<[u8]>,
    cur_order: Vec<u8>,
    cur_rank: usize,
    cur_equals: usize,
    partition_size: usize,
    has_prev_row: bool,
}

impl PercentRankProcessor {
    pub fn new() -> Self {
        Self {
            cur_partition: Box::default(),
            cur_order: Vec::new(),
            cur_rank: 1,
            cur_equals: 1,
            partition_size: 0,
            has_prev_row: false,
        }
    }
}

impl Default for PercentRankProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl WindowFunctionProcessor for PercentRankProcessor {
    fn begin_partition(&mut self, partition_size: usize) {
        self.cur_partition = Box::default();
        self.cur_order.clear();
        self.cur_rank = 1;
        self.cur_equals = 1;
        self.partition_size = partition_size;
        self.has_prev_row = false;
    }

    fn process_batch(&mut self, context: &WindowContext, batch: &RecordBatch) -> Result<ArrayRef> {
        let partition_rows = context.get_partition_rows(batch)?;
        let order_rows = context.get_order_rows(batch)?;
        let mut builder = Float64Builder::with_capacity(batch.num_rows());

        let denominator = (self.partition_size.saturating_sub(1)) as f64;
        for row_idx in 0..batch.num_rows() {
            let same_partition = !context.has_partition() || {
                let partition_row = partition_rows.row(row_idx);
                if partition_row.as_ref() != self.cur_partition.as_ref() {
                    self.cur_partition = partition_row.as_ref().into();
                    false
                } else {
                    true
                }
            };

            let order_row = order_rows.row(row_idx);
            if !same_partition {
                self.cur_rank = 1;
                self.cur_equals = 1;
                self.cur_order = order_row.as_ref().into();
            } else if self.has_prev_row {
                if order_row.as_ref() == self.cur_order.as_slice() {
                    self.cur_equals += 1;
                } else {
                    self.cur_rank += self.cur_equals;
                    self.cur_equals = 1;
                    self.cur_order = order_row.as_ref().into();
                }
            } else {
                self.cur_order = order_row.as_ref().into();
            }
            self.has_prev_row = true;

            let percent_rank = if self.partition_size <= 1 {
                0.0
            } else {
                (self.cur_rank - 1) as f64 / denominator
            };
            builder.append_value(percent_rank);
        }

        Ok(Arc::new(builder.finish()))
    }
}
