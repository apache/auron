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

use arrow::{array::ArrayRef, datatypes::DataType, record_batch::RecordBatch};
use datafusion::{
    common::{DataFusionError, Result, ScalarValue},
    physical_expr::PhysicalExprRef,
};
use datafusion_ext_commons::arrow::cast::cast;

use crate::window::{WindowFunctionProcessor, window_context::WindowContext};

pub struct LeadProcessor {
    children: Vec<PhysicalExprRef>,
    batches: Vec<RecordBatch>,
    batch_offsets: Vec<usize>,
    partition_size: usize,
    offset: Option<i64>,
    batch_idx: usize,
    cached_src_batch_idx: Option<usize>,
    cached_src_values: Option<ArrayRef>,
}

impl LeadProcessor {
    pub fn new(children: Vec<PhysicalExprRef>) -> Self {
        Self {
            children,
            batches: Vec::new(),
            batch_offsets: Vec::new(),
            partition_size: 0,
            offset: None,
            batch_idx: 0,
            cached_src_batch_idx: None,
            cached_src_values: None,
        }
    }

    fn evaluate_children(&self, batch: &RecordBatch) -> Result<(ArrayRef, i64, ArrayRef)> {
        assert_eq!(
            self.children.len(),
            3,
            "lead expects input/offset/default children",
        );

        let input_values = self.children[0]
            .evaluate(batch)
            .and_then(|v| v.into_array(batch.num_rows()))?;

        let offset_values = self.children[1]
            .evaluate(batch)
            .and_then(|v| v.into_array(batch.num_rows()))?;
        let offset_values = if offset_values.data_type() == &DataType::Int32 {
            offset_values
        } else {
            cast(&offset_values, &DataType::Int32)?
        };
        let offset = match ScalarValue::try_from_array(&offset_values, 0)? {
            ScalarValue::Int32(Some(offset)) => offset as i64,
            other => {
                return Err(DataFusionError::Execution(format!(
                    "lead offset must be a non-null foldable integer, got {other:?}",
                )));
            }
        };

        let default_values = self.children[2]
            .evaluate(batch)
            .and_then(|v| v.into_array(batch.num_rows()))?;
        let default_values = if default_values.data_type() == input_values.data_type() {
            default_values
        } else {
            cast(&default_values, input_values.data_type())?
        };

        Ok((input_values, offset, default_values))
    }

    fn source_value(&mut self, context: &WindowContext, target_idx: usize) -> Result<ScalarValue> {
        let mut src_batch_idx = self.cached_src_batch_idx.unwrap_or(0);
        while src_batch_idx + 1 < self.batch_offsets.len()
            && self.batch_offsets[src_batch_idx + 1] <= target_idx
        {
            src_batch_idx += 1;
        }
        if self.cached_src_batch_idx != Some(src_batch_idx) {
            let src_batch = &self.batches[src_batch_idx];
            let values = self.children[0]
                .evaluate(src_batch)
                .and_then(|v| v.into_array(src_batch.num_rows()))?;
            self.cached_src_batch_idx = Some(src_batch_idx);
            self.cached_src_values = Some(values);
        }
        let src_row_idx = target_idx - self.batch_offsets[src_batch_idx];
        ScalarValue::try_from_array(
            self.cached_src_values
                .as_ref()
                .expect("source values must be cached"),
            src_row_idx,
        )
        .map_err(|err| DataFusionError::Execution(format!("lead source value error: {err}")))
    }
}

impl WindowFunctionProcessor for LeadProcessor {
    fn begin_partition(&mut self, partition_size: usize) {
        self.partition_size = partition_size;
        self.batch_idx = 0;
        self.cached_src_batch_idx = None;
        self.cached_src_values = None;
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
        self.offset = None;
        Ok(())
    }

    fn process_batch(&mut self, context: &WindowContext, batch: &RecordBatch) -> Result<ArrayRef> {
        let (_, offset, default_values) = self.evaluate_children(batch)?;
        if self.offset.is_none() {
            self.offset = Some(offset);
        }
        let offset = self.offset.unwrap_or(offset);
        let base_idx = self.batch_offsets[self.batch_idx];
        let num_rows = batch.num_rows();
        let mut output = Vec::with_capacity(num_rows);
        for row_idx in 0..num_rows {
            let target_idx = (base_idx + row_idx) as i64 + offset;
            let value = if target_idx >= 0 && (target_idx as usize) < self.partition_size {
                self.source_value(context, target_idx as usize)?
            } else {
                ScalarValue::try_from_array(&default_values, row_idx)?
            };
            output.push(value);
        }
        self.batch_idx += 1;
        ScalarValue::iter_to_array(output)
    }

    fn end_partition(&mut self) -> Result<()> {
        self.batches.clear();
        self.batch_offsets.clear();
        self.cached_src_batch_idx = None;
        self.cached_src_values = None;
        Ok(())
    }
}
