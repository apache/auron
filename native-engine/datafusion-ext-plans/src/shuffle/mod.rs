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
    any::Any,
    fmt,
    fs::{File, OpenOptions},
    os::unix::fs::PermissionsExt,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    },
};

use arrow::{
    array::{Array, ArrayRef, Int32Array},
    datatypes::SchemaRef,
    row::{Row, RowConverter, Rows, SortField},
};
use async_trait::async_trait;
use bytesize::ByteSize;
use datafusion::{
    common::{Result, ScalarValue},
    error::DataFusionError,
    physical_expr::{PhysicalExprRef, PhysicalSortExpr, ScalarFunctionExpr, expressions::Literal},
    physical_plan::SendableRecordBatchStream,
};
use datafusion_ext_commons::{
    arrow::sort_key_normalizer::normalize_sort_columns, df_execution_err,
    spark_hash::create_murmur3_hashes,
};
use futures::StreamExt;
use parking_lot::Mutex as SyncMutex;

use crate::common::{
    execution_context::ExecutionContext,
    lazy::{LazyBatch, LazyBatchRef, SendableLazyBatchStream, evaluate_columns},
};

pub mod single_repartitioner;
pub mod sort_repartitioner;

pub mod buffered_data;
mod rss;
pub mod rss_single_repartitioner;
pub mod rss_sort_repartitioner;

#[async_trait]
#[allow(
    clippy::double_must_use,
    reason = "async_trait adds #[must_use] to methods returning futures"
)]
pub trait ShuffleRepartitioner: Send + Sync {
    async fn insert_batch(&self, input: LazyBatchRef) -> Result<()>;
    async fn shuffle_write(&self) -> Result<()>;
}

impl dyn ShuffleRepartitioner {
    pub fn execute(
        self: Arc<Self>,
        exec_ctx: Arc<ExecutionContext>,
        input: SendableLazyBatchStream,
    ) -> Result<SendableRecordBatchStream> {
        let data_size_counter = exec_ctx.register_counter_metric("data_size");
        let mut coalesced = input;

        // process all input batches
        Ok(exec_ctx
            .clone()
            .output_with_sender("Shuffle", move |_| async move {
                let batches_num_rows = AtomicUsize::default();
                let batches_mem_size = AtomicUsize::default();
                while let Some(batch) = coalesced.next().await.transpose()? {
                    let _timer = exec_ctx.baseline_metrics().elapsed_compute().timer();
                    let batch_num_rows = batch.num_rows();
                    let batch_mem_size = batch.get_estimated_materialized_mem_size();
                    if batches_num_rows.load(SeqCst) == 0 {
                        log::info!(
                            "start shuffle writing, first batch num_rows={}, mem_size={}",
                            batch_num_rows,
                            ByteSize(batch_mem_size as u64),
                        );
                    }
                    batches_num_rows.fetch_add(batch_num_rows, SeqCst);
                    batches_mem_size.fetch_add(batch_mem_size, SeqCst);
                    exec_ctx.baseline_metrics().record_output(batch.num_rows());
                    self.insert_batch(batch)
                        .await
                        .map_err(|err| err.context("shuffle: executing insert_batch() error"))?;
                }
                data_size_counter.add(batches_mem_size.load(SeqCst));

                let _timer = exec_ctx.baseline_metrics().elapsed_compute().timer();
                log::info!(
                    "finishing shuffle writing, num_rows={}, mem_size={}",
                    batches_num_rows.load(SeqCst),
                    ByteSize(batches_mem_size.load(SeqCst) as u64),
                );
                self.shuffle_write()
                    .await
                    .map_err(|err| err.context("shuffle: executing shuffle_write() error"))?;
                log::info!("finishing shuffle writing");
                Ok::<_, DataFusionError>(())
            }))
    }
}

#[derive(Debug, Clone)]
pub enum Partitioning {
    /// Allocate batches using a round-robin algorithm and the specified number
    /// of partitions
    RoundRobinPartitioning(usize),
    /// Allocate rows based on a hash of one of more expressions and the
    /// specified number of partitions
    HashPartitioning(PhysicalExprRef, usize),
    /// Single partitioning scheme with a known number of partitions
    SinglePartitioning(),
    /// Range partitioning
    RangePartitioning(Vec<PhysicalSortExpr>, usize, Arc<Rows>),
    /// Each row's partition (bucket) id has already been computed and
    /// appended as an `Int32` column at `.0` (see
    /// `joins::bucketed_group::append_bucket_id_column`); this variant just
    /// reads that column directly instead of hashing/evaluating expressions.
    /// Used by [`crate::joins::bucket_repartitioner::BucketRepartitioner`] to
    /// reuse [`BufferedData`](buffered_data::BufferedData)'s radix-sort-based
    /// grouping for hybrid (bucketed hash) join.
    BucketPartitioning(usize, usize),
}

impl Partitioning {
    /// Constructs a [`Partitioning::RangePartitioning`] by encoding `bound_cols`
    /// with Spark-normalized floating-point sort keys so bounds match the keys
    /// produced by [`evaluate_range_partition_ids`].
    pub fn try_new_range_partitioning(
        sort_exprs: Vec<PhysicalSortExpr>,
        partition_count: usize,
        input_schema: &SchemaRef,
        bound_cols: &[ArrayRef],
    ) -> Result<Self> {
        let sort_row_converter = RowConverter::new(
            sort_exprs
                .iter()
                .map(|expr: &PhysicalSortExpr| {
                    Ok(SortField::new_with_options(
                        expr.expr.data_type(input_schema)?,
                        expr.options,
                    ))
                })
                .collect::<Result<Vec<SortField>>>()?,
        )?;
        let bound_cols = normalize_sort_columns(bound_cols)?;
        let bound_rows = sort_row_converter.convert_columns(&bound_cols)?;
        Ok(Partitioning::RangePartitioning(
            sort_exprs,
            partition_count,
            Arc::new(bound_rows),
        ))
    }

    /// Returns the number of partitions in this partitioning scheme
    pub fn partition_count(&self) -> usize {
        use Partitioning::*;
        match self {
            RoundRobinPartitioning(n) | HashPartitioning(_, n) | RangePartitioning(_, n, _) => *n,
            SinglePartitioning() => 1,
            BucketPartitioning(_, num_buckets) => *num_buckets,
        }
    }
}

impl fmt::Display for Partitioning {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Partitioning::RoundRobinPartitioning(size) => write!(f, "RoundRobinBatch({size})"),
            Partitioning::HashPartitioning(expr, size) => {
                write!(f, "Hash({expr}, {size})")
            }
            Partitioning::SinglePartitioning() => {
                write!(f, "SinglePartitioning()")
            }
            Partitioning::RangePartitioning(sort_exprs, size, bounds) => {
                let phy_exprs_str = sort_exprs
                    .iter()
                    .map(|e| format!("{e}"))
                    .collect::<Vec<String>>()
                    .join(", ");
                write!(f, "Range([{phy_exprs_str}], {size}, {bounds:?})")
            }
            Partitioning::BucketPartitioning(bucket_col_idx, num_buckets) => {
                write!(f, "Bucket(col={bucket_col_idx}, {num_buckets})")
            }
        }
    }
}

fn evaluate_partition_ids(
    expr: &PhysicalExprRef,
    batch: &dyn LazyBatch,
    num_partitions: usize,
) -> Result<Vec<u32>> {
    if let Ok(divisor) = i32::try_from(num_partitions)
        && let Some(keys) = murmur3_partitioning_exprs(expr, divisor)
    {
        let arrays = evaluate_columns(batch, keys)?;
        let mut hashes = create_murmur3_hashes(batch.num_rows(), &arrays, 42);
        for hash in &mut hashes {
            *hash = hash.rem_euclid(divisor);
        }
        let (ptr, len, capacity) = hashes.into_raw_parts();
        return Ok(unsafe { Vec::from_raw_parts(ptr.cast::<u32>(), len, capacity) });
    }

    let array = evaluate_columns(batch, std::slice::from_ref(expr))?.remove(0);
    let ids = array
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| DataFusionError::Execution("partition_id_expr must return Int32".into()))?;
    if ids.null_count() != 0 {
        return df_execution_err!("partition_id_expr returned null partition ids");
    }
    ids.values()
        .iter()
        .map(|&id| {
            if id < 0 || id as usize >= num_partitions {
                return df_execution_err!(
                    "partition_id_expr returned invalid partition id {id} for {num_partitions} partitions"
                );
            }
            Ok(id as u32)
        })
        .collect()
}

fn murmur3_partitioning_exprs(expr: &PhysicalExprRef, divisor: i32) -> Option<&[PhysicalExprRef]> {
    let pmod = (expr.as_ref() as &dyn Any).downcast_ref::<ScalarFunctionExpr>()?;
    let [hash, modulus] = pmod.args() else {
        return None;
    };
    if pmod.fun().name() != "pmod" || divisor <= 0 {
        return None;
    }
    let modulus = (modulus.as_ref() as &dyn Any).downcast_ref::<Literal>()?;
    if modulus.value() != &ScalarValue::Int32(Some(divisor)) {
        return None;
    }
    let hash = (hash.as_ref() as &dyn Any).downcast_ref::<ScalarFunctionExpr>()?;
    (hash.fun().name() == "spark_ext_function_Spark_Murmur3Hash" && !hash.args().is_empty())
        .then_some(hash.args())
}

fn evaluate_robin_partition_ids(
    partitioning: &Partitioning,
    batch: &dyn LazyBatch,
    start_rows: usize,
) -> Vec<u32> {
    let partition_num = partitioning.partition_count();
    let num_rows = batch.num_rows();
    let mut vec_u32 = Vec::with_capacity(num_rows);
    for i in 0..num_rows {
        vec_u32.push(((i + start_rows) % partition_num) as u32);
    }
    vec_u32
}

fn evaluate_range_partition_ids(
    batch: &dyn LazyBatch,
    sort_expr: &Vec<PhysicalSortExpr>,
    bound_rows: &Arc<Rows>,
) -> Result<Vec<u32>> {
    let num_rows = batch.num_rows();

    let sort_row_converter = Arc::new(SyncMutex::new(RowConverter::new(
        sort_expr
            .iter()
            .map(|expr: &PhysicalSortExpr| {
                Ok(SortField::new_with_options(
                    expr.expr.data_type(&batch.schema())?,
                    expr.options,
                ))
            })
            .collect::<Result<Vec<SortField>>>()?,
    )?));

    let key_cols: Vec<ArrayRef> = evaluate_columns(
        batch,
        &sort_expr
            .iter()
            .map(|expr| expr.expr.clone())
            .collect::<Vec<_>>(),
    )?;
    let key_cols = normalize_sort_columns(&key_cols)?;
    let key_rows = sort_row_converter.lock().convert_columns(&key_cols)?;
    let mut vec_u32 = Vec::with_capacity(num_rows);
    for key_row in key_rows.iter() {
        let partition = get_partition(key_row, bound_rows, true);
        vec_u32.push(partition);
    }
    Ok(vec_u32)
}

fn get_partition(key_row: Row, bound_rows: &Arc<Rows>, ascending: bool) -> u32 {
    let mut partition = 0;
    let num_rows = bound_rows.num_rows();
    if num_rows <= 128 {
        // If we have less than 128 partitions naive search
        while partition < num_rows && key_row > bound_rows.row(partition) {
            partition += 1;
        }
    } else {
        // Determine which binary search method to use only once.
        partition = binary_search(bound_rows, key_row, 0, num_rows as isize);
        // binarySearch either returns the match location or -[insertion point]-1
        if partition > num_rows {
            partition = num_rows
        }
    }
    if !ascending {
        partition = num_rows - partition
    }
    partition as u32
}

fn binary_search(rows: &Arc<Rows>, target: Row, from_index: isize, to_index: isize) -> usize {
    let mut low: isize = from_index;
    let mut high: isize = to_index - 1;

    while low <= high {
        let mid = (low + high) >> 1;
        let mid_val = rows.row(mid as usize);

        if mid_val < target {
            low = mid + 1;
        } else if mid_val > target {
            high = mid - 1;
        } else {
            return mid as usize; // key found
        }
    }
    return low as usize; // key not found.
}

pub fn open_shuffle_file<P: AsRef<Path>>(path: P) -> std::io::Result<File> {
    let path_ref = path.as_ref();
    let file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path_ref)?;

    // Set the shuffle file permissions to 0644 to keep it consistent with the
    // permissions of the built-in shuffler manager in Spark.
    std::fs::set_permissions(path_ref, std::fs::Permissions::from_mode(0o644))?;

    Ok(file)
}

#[cfg(test)]
mod tests {
    use arrow::{
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    };
    use datafusion::{common::config::ConfigOptions, physical_expr::expressions::Column};
    use datafusion_ext_functions::create_auron_ext_udf;

    use super::*;

    #[test]
    fn murmur3_partition_ids_match_generic_evaluation() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![Field::new("key", DataType::Int32, true)]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![Some(-5), None, Some(7)]))],
        )?;
        let call = |name: &str, args: Vec<PhysicalExprRef>| -> Result<PhysicalExprRef> {
            let udf =
                create_auron_ext_udf(name, 0, vec![DataType::Int32; args.len()], DataType::Int32)?;
            Ok(Arc::new(ScalarFunctionExpr::new(
                udf.name(),
                udf.clone(),
                args,
                Arc::new(Field::new(name, DataType::Int32, true)),
                Arc::new(ConfigOptions::default()),
            )))
        };
        let hash = call("Spark_Murmur3Hash", vec![Arc::new(Column::new("key", 0))])?;
        let divisor = Arc::new(Literal::new(ScalarValue::Int32(Some(3))));
        let expr = call("Spark_Pmod", vec![hash, divisor])?;

        assert!(murmur3_partitioning_exprs(&expr, 3).is_some());
        assert!(murmur3_partitioning_exprs(&expr, 4).is_none());
        assert_eq!(
            evaluate_partition_ids(&expr, &batch, 3)?,
            evaluate_partition_ids(&expr, &batch, 4)?,
        );
        Ok(())
    }

    #[test]
    fn range_partition_ids_normalize_signed_zero_and_nan() -> Result<()> {
        use arrow::{array::Float64Array, compute::SortOptions};

        let neg_nan = f64::from_bits(0xfff8_0000_0000_0000);
        let pos_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let schema = Arc::new(Schema::new(vec![Field::new("d", DataType::Float64, true)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Float64Array::from(vec![
                None,
                Some(f64::NEG_INFINITY),
                Some(-0.0),
                Some(0.0),
                Some(f64::INFINITY),
                Some(neg_nan),
                Some(pos_nan),
            ]))],
        )?;
        let sort_exprs = vec![PhysicalSortExpr {
            expr: Arc::new(Column::new("d", 0)),
            options: SortOptions {
                descending: false,
                nulls_first: true,
            },
        }];
        // Bounds use -0.0 and +Inf; -0.0 and +0.0 must both fall in partition 0,
        // and both -NaN and +NaN must fall in partition 2 (after +Inf).
        let bound_cols: Vec<ArrayRef> =
            vec![Arc::new(Float64Array::from(vec![-0.0, f64::INFINITY]))];
        let Partitioning::RangePartitioning(_, _, bound_rows) =
            Partitioning::try_new_range_partitioning(sort_exprs.clone(), 3, &schema, &bound_cols)?
        else {
            unreachable!()
        };
        let ids = evaluate_range_partition_ids(&batch, &sort_exprs, &bound_rows)?;
        assert_eq!(ids, vec![0, 0, 0, 0, 1, 2, 2]);
        Ok(())
    }
}
