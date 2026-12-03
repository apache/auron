// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Execution plan for reading Parquet files

#![allow(deprecated)] // Deprecated method: fetch_parquet_metadata
use std::{
    any::Any,
    collections::BTreeMap,
    fmt::{Debug, Formatter},
    ops::Range,
    sync::Arc,
};

use arrow::datatypes::SchemaRef;
use arrow_schema::Fields;
use arrow_schema::{DataType, TimeUnit};
use auron_jni_bridge::{
    conf,
    conf::{BooleanConf, IntConf},
    jni_call_static, jni_new_global_ref, jni_new_string,
};
use bytes::Bytes;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::{
    common::ScalarValue,
    datasource::{
        physical_plan::{
            FileOpenFuture, FileOpener, FileScanConfig, ParquetFileMetrics,
            ParquetFileReaderFactory,
        },
        schema_adapter::SchemaAdapterFactory,
    },
    error::{DataFusionError, Result},
    execution::context::TaskContext,
    logical_expr_common::casts::try_cast_literal_to_type,
    parquet::{
        arrow::PARQUET_FIELD_ID_META_KEY, arrow::arrow_reader::ArrowReaderOptions,
        errors::ParquetError, file::metadata::ParquetMetaData,
    },
    physical_expr::{EquivalenceProperties, PhysicalExprRef, expressions::Column},
    physical_expr_adapter::PhysicalExprAdapterFactory,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
        SendableRecordBatchStream, Statistics,
        execution_plan::{Boundedness, EmissionType},
        metrics::{ExecutionPlanMetricsSet, MetricsSet},
    },
};
use datafusion_datasource::{PartitionedFile, file_groups::FileGroup};
use datafusion_datasource_parquet::ParquetOpener;
use datafusion_ext_commons::{batch_size, hadoop_fs::FsProvider};
use futures::{FutureExt, StreamExt, TryStreamExt, future::BoxFuture};
use itertools::Itertools;
use object_store::ObjectMeta;
use once_cell::sync::OnceCell;
use parking_lot::Mutex;

use crate::{
    common::execution_context::ExecutionContext,
    scan::{
        AuronPhysicalExprAdapterFactory, AuronSchemaAdapterFactory,
        internal_file_reader::InternalFileReader, parallel::parallel_scan,
    },
};

/// Execution plan for scanning one or more Parquet partitions
#[derive(Debug, Clone)]
pub struct ParquetExec {
    fs_resource_id: String,
    base_config: FileScanConfig,
    projected_statistics: Statistics,
    projected_schema: SchemaRef,
    metrics: ExecutionPlanMetricsSet,
    predicate: Option<PhysicalExprRef>,
    accepts_join_range_filter: bool,
    // Ordinal in the reader's file-column projection, followed by inclusive bounds.
    join_range_filter: Option<(usize, ScalarValue, ScalarValue)>,
    props: OnceCell<Arc<PlanProperties>>,
}

impl ParquetExec {
    /// Create a new Parquet reader execution plan provided file list and
    /// schema.
    pub fn new(
        base_config: FileScanConfig,
        fs_resource_id: String,
        predicate: Option<PhysicalExprRef>,
    ) -> Self {
        let metrics = ExecutionPlanMetricsSet::new();
        let projected_schema = base_config.projected_schema().unwrap_or_else(|_| {
            base_config
                .file_source
                .table_schema()
                .table_schema()
                .clone()
        });
        let projected_statistics = base_config.statistics();

        Self {
            fs_resource_id,
            base_config,
            projected_schema,
            projected_statistics,
            metrics,
            predicate,
            accepts_join_range_filter: false,
            join_range_filter: None,
            props: OnceCell::new(),
        }
    }

    pub fn with_accepts_join_range_filter(mut self, accepts: bool) -> Self {
        self.accepts_join_range_filter = accepts;
        self
    }

    pub(crate) fn with_join_range_filter(
        &self,
        index: usize,
        bounds: impl FnOnce() -> Option<(i64, i64)>,
    ) -> Option<Self> {
        if !self.accepts_join_range_filter || self.base_config.limit.is_some() {
            return None;
        }
        let file_index = match self.base_config.file_source.projection() {
            Some(projection) => projection
                .iter()
                .nth(index)?
                .expr
                .downcast_ref::<Column>()?
                .index(),
            None => index,
        };
        let data_type = self
            .base_config
            .file_schema()
            .fields()
            .get(file_index)?
            .data_type();
        if !data_type.is_signed_integer() {
            return None;
        }
        let projected_index = match self.base_config.file_column_projection_indices() {
            Some(projection) => projection.iter().position(|&index| index == file_index)?,
            None => file_index,
        };
        let (min, max) = bounds()?;
        let min = try_cast_literal_to_type(&ScalarValue::Int64(Some(min)), data_type)?;
        let max = try_cast_literal_to_type(&ScalarValue::Int64(Some(max)), data_type)?;
        Some(Self {
            join_range_filter: Some((projected_index, min, max)),
            ..self.clone()
        })
    }

    fn opener_factory(
        &self,
        partition: usize,
        parquet_file_reader_factory: Arc<dyn ParquetFileReaderFactory>,
        page_filtering_enabled: bool,
        bloom_filter_enabled: bool,
    ) -> impl Fn() -> PartitionSplicingOpener + use<> {
        let logical_file_schema = self.base_config.file_schema().clone();
        let num_file_schema_fields = logical_file_schema.fields().len();
        let table_partition_cols: Fields = self.base_config.table_partition_cols().clone();
        let schema_adapter_factory = Arc::new(AuronSchemaAdapterFactory);
        let expr_adapter_factory = logical_file_schema
            .fields()
            .iter()
            .any(|field| field.metadata().contains_key(PARQUET_FIELD_ID_META_KEY))
            .then(|| {
                Arc::new(AuronPhysicalExprAdapterFactory) as Arc<dyn PhysicalExprAdapterFactory>
            });
        let projection: Arc<[usize]> = match self.base_config.file_column_projection_indices() {
            Some(proj) => proj.into(),
            None => (0..num_file_schema_fields).collect::<Vec<_>>().into(),
        };
        // The legacy opener projects file columns. Keep the full projection to
        // splice partition values into the output at their original positions.
        let full_projection: Arc<[usize]> = match self.base_config.file_source.projection() {
            Some(proj) => proj.ordered_column_indices().into(),
            None => (0..num_file_schema_fields + table_partition_cols.len())
                .collect::<Vec<_>>()
                .into(),
        };
        let output_schema = self.projected_schema.clone();
        let limit = self.base_config.limit;
        let predicate = self.predicate.clone();
        let join_range_filter = self.join_range_filter.clone();
        let metrics = self.metrics.clone();

        move || PartitionSplicingOpener {
            inner: ParquetOpener {
                partition_index: partition,
                projection: projection.clone(),
                batch_size: batch_size(),
                limit,
                predicate: predicate.clone(),
                join_range_filter: join_range_filter.clone(),
                logical_file_schema: logical_file_schema.clone(),
                partition_fields: table_partition_cols.to_vec(),
                metadata_size_hint: None,
                metrics: metrics.clone(),
                parquet_file_reader_factory: parquet_file_reader_factory.clone(),
                pushdown_filters: page_filtering_enabled,
                reorder_filters: page_filtering_enabled,
                enable_page_index: page_filtering_enabled,
                enable_bloom_filter: bloom_filter_enabled,
                schema_adapter_factory: schema_adapter_factory.clone(),
                enable_row_group_stats_pruning: true,
                coerce_int96: Some(TimeUnit::Millisecond),
                file_decryption_properties: None,
                expr_adapter_factory: expr_adapter_factory.clone(),
            },
            full_projection: full_projection.clone(),
            num_file_schema_fields,
            output_schema: output_schema.clone(),
        }
    }
}

impl DisplayAs for ParquetExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        struct FmtPartitionedFile<'a>(&'a PartitionedFile);
        struct FmtFileGroup<'a>(&'a FileGroup);
        struct FmtPredicate<'a>(&'a Option<PhysicalExprRef>);

        impl Debug for FmtPartitionedFile<'_> {
            fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
                let file = self.0;
                let mut d = f.debug_struct("PartitionedFile");
                d.field("path", &file.path().as_ref());
                d.field("size", &file.object_meta.size);
                d.field("partition_values", &file.partition_values);
                if let Some(range) = &file.range {
                    d.field("range", &(range.start..range.end));
                }
                d.finish()
            }
        }

        impl Debug for FmtFileGroup<'_> {
            fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
                let files = self.0.iter().map(FmtPartitionedFile).collect_vec();
                f.debug_struct("FileGroup").field("files", &files).finish()
            }
        }

        impl Debug for FmtPredicate<'_> {
            fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
                if let Some(expr) = self.0 {
                    write!(f, "{expr}")
                } else {
                    write!(f, "None")
                }
            }
        }

        let limit = self.base_config.limit;
        let file_groups: BTreeMap<usize, _> = self
            .base_config
            .file_groups
            .iter()
            .enumerate()
            .filter(|(_, file_group)| !file_group.is_empty())
            .map(|(idx, file_group)| (idx, FmtFileGroup(file_group)))
            .collect();
        let pred = FmtPredicate(&self.predicate);

        f.debug_struct("ParquetExec")
            .field("limit", &limit)
            .field("file_groups", &file_groups)
            .field("predicate", &pred)
            .finish()
    }
}

impl ExecutionPlan for ParquetExec {
    fn name(&self) -> &str {
        "ParquetExec"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.props.get_or_init(|| {
            Arc::new(PlanProperties::new(
                EquivalenceProperties::new(self.schema()),
                Partitioning::UnknownPartitioning(self.base_config.file_groups.len()),
                EmissionType::Both,
                Boundedness::Bounded,
            ))
        })
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let exec_ctx = ExecutionContext::new(context, partition, self.schema(), &self.metrics);
        let elapsed_compute = exec_ctx.baseline_metrics().elapsed_compute().clone();
        let _timer = elapsed_compute.timer();
        let io_time = exec_ctx.register_timer_metric("io_time");

        // get fs object from jni bridge resource
        let resource_id = jni_new_string!(&self.fs_resource_id)?;
        let fs = jni_call_static!(JniBridge.getResource(resource_id.as_obj()) -> JObject)?;
        let fs_provider = Arc::new(FsProvider::new(jni_new_global_ref!(fs.as_obj())?, &io_time));
        let create_opener = self.opener_factory(
            partition,
            Arc::new(FsReaderFactory::new(fs_provider)),
            conf::PARQUET_ENABLE_PAGE_FILTERING.value()?,
            conf::PARQUET_ENABLE_BLOOM_FILTER.value()?,
        );

        let num_parallel_scan_files = conf::NUM_PARALLEL_SCAN_FILES.value()? as usize;
        let scan_stream = parallel_scan(
            exec_ctx.clone(),
            self.base_config.clone(),
            move |_| create_opener(),
            num_parallel_scan_files,
        )?;
        Ok(exec_ctx.coalesce_with_default_batch_size(scan_stream))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// auron: wraps the restored legacy `ParquetOpener` to splice Hive-style
/// partition column values back into the output batch, since datafusion
/// 55.2.0 no longer does this generically in `FileStream` (that logic moved
/// into the internal, private `ParquetMorselizer` state machine that Auron
/// can't reuse).
struct PartitionSplicingOpener {
    inner: ParquetOpener,
    full_projection: Arc<[usize]>,
    num_file_schema_fields: usize,
    output_schema: SchemaRef,
}

impl FileOpener for PartitionSplicingOpener {
    fn open(&self, partitioned_file: PartitionedFile) -> Result<FileOpenFuture> {
        let partition_values = partitioned_file.partition_values.clone();
        let full_projection = self.full_projection.clone();
        let num_file_schema_fields = self.num_file_schema_fields;
        let output_schema = self.output_schema.clone();
        let fut = self.inner.open(partitioned_file)?;

        Ok(Box::pin(async move {
            let stream = fut.await?;
            if partition_values.is_empty() {
                return Ok(stream);
            }
            let adapted = stream.map(move |maybe_batch| {
                maybe_batch.and_then(|batch| {
                    datafusion_ext_commons::arrow::scan_util::splice_partition_columns(
                        batch,
                        &full_projection,
                        num_file_schema_fields,
                        &partition_values,
                        output_schema.clone(),
                    )
                })
            });
            Ok(adapted.boxed())
        }))
    }
}

#[derive(Clone)]
pub struct FsReaderFactory {
    fs_provider: Arc<FsProvider>,
}

impl FsReaderFactory {
    pub fn new(fs_provider: Arc<FsProvider>) -> Self {
        Self { fs_provider }
    }
}

impl Debug for FsReaderFactory {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "FsReaderFactory")
    }
}

impl ParquetFileReaderFactory for FsReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let internal_reader = Arc::new(InternalFileReader::try_new(
            self.fs_provider.clone(),
            partitioned_file.object_meta.clone(),
        )?);
        let reader = ParquetFileReaderRef(Arc::new(ParquetFileReader {
            internal_reader,
            metrics: ParquetFileMetrics::new(
                partition_index,
                partitioned_file
                    .object_meta
                    .location
                    .filename()
                    .unwrap_or("__default_filename__"),
                metrics,
            ),
        }));
        Ok(Box::new(reader))
    }
}

struct ParquetFileReader {
    internal_reader: Arc<InternalFileReader>,
    metrics: ParquetFileMetrics,
}

#[derive(Clone)]
struct ParquetFileReaderRef(Arc<ParquetFileReader>);

impl ParquetFileReader {
    fn get_meta(&self) -> ObjectMeta {
        self.internal_reader.get_meta()
    }

    fn get_internal_reader(&self) -> Arc<InternalFileReader> {
        self.internal_reader.clone()
    }
}

impl AsyncFileReader for ParquetFileReaderRef {
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, datafusion::parquet::errors::Result<Bytes>> {
        let inner = self.0.clone();
        inner
            .metrics
            .bytes_scanned
            .add((range.end - range.start) as usize);
        async move {
            tokio::task::spawn_blocking(move || {
                inner
                    .get_internal_reader()
                    .read_fully(range)
                    .map_err(|e| ParquetError::External(Box::new(e)))
            })
            .await
            .expect("tokio spawn_blocking error")
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, datafusion::parquet::errors::Result<Vec<Bytes>>> {
        let max_over_read_size = conf::PARQUET_MAX_OVER_READ_SIZE.value().unwrap_or(16384) as usize;
        let num_ranges = ranges.len();
        let (sorted_range_indices, sorted_ranges): (Vec<usize>, Vec<Range<u64>>) = ranges
            .into_iter()
            .enumerate()
            .sorted_unstable_by_key(|(_, r)| r.start)
            .unzip();
        let mut merged_ranges = vec![];

        for range in sorted_ranges.iter().cloned() {
            if merged_ranges.is_empty() {
                merged_ranges.push(range);
                continue;
            }

            let last_merged_range = merged_ranges.last_mut().expect("missing last range");
            if range.start <= last_merged_range.end + max_over_read_size as u64 {
                last_merged_range.end = range.end.max(last_merged_range.end);
            } else {
                merged_ranges.push(range);
            }
        }

        async move {
            let inner = self.0.clone();
            let merged_bytes = Arc::new(Mutex::new(Vec::with_capacity(merged_ranges.len())));
            let merged_bytes_cloned = merged_bytes.clone();
            let merged_ranges_cloned = merged_ranges.clone();
            tokio::task::spawn_blocking(move || {
                let merged_bytes = &mut *merged_bytes_cloned.lock();
                for range in merged_ranges_cloned {
                    inner
                        .metrics
                        .bytes_scanned
                        .add((range.end - range.start) as usize);
                    if range.is_empty() {
                        merged_bytes.push(Bytes::new());
                        continue;
                    }
                    let bytes = inner.get_internal_reader().read_fully(range)?;
                    merged_bytes.push(bytes);
                }
                Ok::<_, DataFusionError>(())
            })
            .await
            .expect("tokio spawn_blocking error")
            .map_err(|e| ParquetError::External(Box::new(e)))?;

            let merged_bytes = &*merged_bytes.lock();
            let mut sorted_range_bytes = Vec::with_capacity(num_ranges);
            let mut m = 0;
            for range in sorted_ranges {
                if range.is_empty() {
                    sorted_range_bytes.push(Bytes::new());
                    continue;
                }
                while merged_ranges[m].end <= range.start {
                    m += 1;
                }
                let len = range.end - range.start;
                if len < merged_ranges[m].end - merged_ranges[m].start {
                    let offset = range.start - merged_ranges[m].start;
                    sorted_range_bytes
                        .push(merged_bytes[m].slice(offset as usize..(offset + len) as usize));
                } else {
                    sorted_range_bytes.push(merged_bytes[m].clone());
                }
            }

            let mut range_bytes = Vec::with_capacity(num_ranges);
            for i in 0..num_ranges {
                range_bytes.push(sorted_range_bytes[sorted_range_indices[i]].clone());
            }
            Ok(range_bytes)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, datafusion::parquet::errors::Result<Arc<ParquetMetaData>>> {
        let metadata_cache_size = conf::PARQUET_METADATA_CACHE_SIZE.value().unwrap_or(5) as usize;
        type ParquetMetaDataSlot = tokio::sync::OnceCell<Arc<ParquetMetaData>>;
        type ParquetMetaDataCacheTable = Vec<(ObjectMeta, ParquetMetaDataSlot)>;
        static METADATA_CACHE: OnceCell<Mutex<ParquetMetaDataCacheTable>> = OnceCell::new();

        let inner = self.0.clone();
        let meta_size = inner.get_meta().size as usize;
        let cache_slot = (move || {
            let mut metadata_cache = METADATA_CACHE.get_or_init(|| Mutex::new(Vec::new())).lock();

            // find existed cache slot
            for (cache_meta, cache_slot) in metadata_cache.iter() {
                if cache_meta.location == self.0.get_meta().location {
                    return cache_slot.clone();
                }
            }

            // reserve a new cache slot
            if metadata_cache.len() >= metadata_cache_size {
                metadata_cache.remove(0); // remove eldest
            }
            let cache_slot = ParquetMetaDataSlot::default();
            metadata_cache.push((self.0.get_meta().clone(), cache_slot.clone()));
            cache_slot
        })();

        // fetch metadata from file and update to cache
        async move {
            cache_slot
                .get_or_try_init(move || async move {
                    struct FetchFn<F>(F);
                    impl<F, Fut> datafusion::parquet::arrow::async_reader::MetadataFetch for FetchFn<F>
                    where
                        F: FnMut(Range<u64>) -> Fut + Send,
                        Fut: std::future::Future<Output = datafusion::parquet::errors::Result<Bytes>>
                            + Send
                            + 'static,
                    {
                        fn fetch(
                            &mut self,
                            range: Range<u64>,
                        ) -> BoxFuture<'_, datafusion::parquet::errors::Result<Bytes>> {
                            (self.0)(range).boxed()
                        }
                    }

                    datafusion::parquet::file::metadata::ParquetMetaDataReader::new()
                        // auron: keep full page_encoding_stats (not collapsed
                        // into a bitmask) so that dictionary-page detection
                        // for parquet dictionary row-group pruning (auron
                        // patch 0005, `get_dictionary_for_pruning`) keeps
                        // working; the default mask drops the
                        // `DICTIONARY_PAGE` markers it relies on.
                        .with_metadata_options(Some(
                            datafusion::parquet::file::metadata::ParquetMetaDataOptions::new()
                                .with_encoding_stats_as_mask(false),
                        ))
                        .load_and_finish(
                            FetchFn(move |range: Range<u64>| {
                                let inner = inner.clone();
                                inner
                                    .metrics
                                    .bytes_scanned
                                    .add((range.end - range.start) as usize);
                                async move {
                                    tokio::task::spawn_blocking(move || {
                                        inner
                                            .get_internal_reader()
                                            .read_fully(range.start..range.end)
                                            .map_err(|e| ParquetError::External(Box::new(e)))
                                    })
                                    .await
                                    .expect("tokio spawn_blocking error")
                                }
                            }),
                            meta_size as u64,
                        )
                        .await
                        .map(Arc::new)
                })
                .map(|parquet_metadata| parquet_metadata.cloned())
                .await
        }
        .boxed()
    }

    fn get_bytes_sync(&mut self, range: Range<u64>) -> datafusion::parquet::errors::Result<Bytes> {
        self.0
            .get_internal_reader()
            .read_fully(range)
            .map_err(|e| ParquetError::External(Box::new(e)))
    }
}

#[allow(dead_code)]
fn expr_contains_decimal_type(expr: &PhysicalExprRef, schema: &SchemaRef) -> Result<bool> {
    if matches!(expr.data_type(schema)?, DataType::Decimal128(..)) {
        return Ok(true);
    }
    for child_expr in expr.children().iter() {
        if expr_contains_decimal_type(&child_expr, schema)? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use std::{fs::File, path::PathBuf};

    use arrow::{
        array::{ArrayRef, AsArray, Int32Array},
        datatypes::{ArrowPrimitiveType, Field, Int32Type, Int64Type, Schema},
        record_batch::RecordBatch,
    };
    use datafusion::{
        common::internal_err,
        datasource::{physical_plan::FileScanConfigBuilder, table_schema::TableSchema},
        execution::object_store::ObjectStoreUrl,
        logical_expr::Operator,
        parquet::{
            arrow::ArrowWriter,
            file::properties::{EnabledStatistics, WriterProperties},
        },
        physical_expr::expressions::{BinaryExpr, Literal},
        physical_plan::metrics::MetricValue,
    };
    use datafusion_datasource_parquet::{DefaultParquetFileReaderFactory, source::ParquetSource};
    use object_store::{local::LocalFileSystem, path::Path};

    use super::*;

    struct TestParquet(PathBuf);

    impl Drop for TestParquet {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn key_field(data_type: DataType, name: &str, id: &str) -> Field {
        Field::new(name, data_type, false)
            .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_owned())].into())
    }

    fn write_parquet(with_name_collision: bool) -> Result<TestParquet> {
        let mut fields = vec![
            key_field(DataType::Int32, "key", "1"),
            Field::new("payload", DataType::Int32, false),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int32Array::from_iter_values(0..300)),
            Arc::new(Int32Array::from_iter_values(1000..1300)),
        ];
        if with_name_collision {
            fields.push(key_field(DataType::Int32, "KEY", "2"));
            columns.push(Arc::new(Int32Array::from_value(9999, 300)));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
        let path = std::env::temp_dir().join(format!(
            "auron-join-range-{:016x}.parquet",
            rand::random::<u64>()
        ));
        let file = File::create_new(&path)?;
        let fixture = TestParquet(path);
        let properties = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_max_row_group_size(100)
            .set_data_page_row_count_limit(5)
            .set_write_batch_size(5)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(properties))?;
        writer.write(&batch)?;
        writer.close()?;
        Ok(fixture)
    }

    async fn scan_parquet(
        file: &TestParquet,
        key_type: DataType,
        predicate: Option<PhysicalExprRef>,
        bounds: Option<(i64, i64)>,
        page_filtering: bool,
    ) -> Result<(Vec<RecordBatch>, MetricsSet)> {
        let file_path = Path::from_absolute_path(&file.0)?;
        let file = PartitionedFile::new(file_path.to_string(), file.0.metadata()?.len())
            .with_partition_values(vec![ScalarValue::Int32(Some(42))]);
        let file_schema = Arc::new(Schema::new(vec![
            key_field(key_type, "key", "1"),
            Field::new("payload", DataType::Int32, false),
        ]));
        let table_schema = TableSchema::builder(file_schema)
            .with_table_partition_cols(vec![Arc::new(Field::new("part", DataType::Int32, true))])
            .build();
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(table_schema)),
        )
        .with_projection_indices(Some(vec![2, 1, 0]))?
        .with_file_group(FileGroup::new(vec![file.clone()]))
        .build();
        let scan =
            ParquetExec::new(config, String::new(), predicate).with_accepts_join_range_filter(true);
        let scan = if let Some(bounds) = bounds {
            scan.with_join_range_filter(2, || Some(bounds))
                .expect("expected the scan to accept the join range filter")
        } else {
            scan
        };
        let reader = Arc::new(DefaultParquetFileReaderFactory::new(Arc::new(
            LocalFileSystem::new(),
        )));
        let opener = scan.opener_factory(0, reader, page_filtering, false)();
        let batches = opener.open(file)?.await?.try_collect().await?;
        let metrics = scan.metrics().expect("expected Parquet scan metrics");
        Ok((batches, metrics))
    }

    fn keys<T: ArrowPrimitiveType>(batches: &[RecordBatch]) -> Vec<T::Native> {
        batches
            .iter()
            .flat_map(|batch| batch.column(2).as_primitive::<T>().values().iter().copied())
            .collect()
    }

    #[tokio::test]
    async fn join_range_prunes_parquet_row_groups_and_pages() -> Result<()> {
        let file = write_parquet(false)?;
        for (bounds, page_filtering, expected_keys) in [
            (None, false, 0..300),
            (Some((125, 169)), false, 100..200),
            (Some((125, 169)), true, 125..170),
        ] {
            let (batches, metrics) =
                scan_parquet(&file, DataType::Int32, None, bounds, page_filtering).await?;
            assert_eq!(
                keys::<Int32Type>(&batches),
                expected_keys.collect::<Vec<_>>()
            );
            if page_filtering {
                let Some(MetricValue::PruningMetrics {
                    pruning_metrics, ..
                }) = metrics.sum_by_name("page_index_rows_pruned")
                else {
                    return internal_err!("expected Parquet page-index pruning metrics");
                };
                assert_eq!(pruning_metrics.pruned(), 55);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn join_range_preserves_static_parquet_predicates() -> Result<()> {
        let file = write_parquet(false)?;
        let collision = write_parquet(true)?;
        let predicate: PhysicalExprRef = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("payload", 1)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(1150)))),
        ));
        let bounds = Some((125, 169));
        for (file, expected_keys) in [(&file, 125..150), (&collision, 0..150)] {
            let (batches, _) =
                scan_parquet(file, DataType::Int32, Some(predicate.clone()), bounds, true).await?;
            assert_eq!(
                keys::<Int32Type>(&batches),
                expected_keys.collect::<Vec<_>>()
            );
        }
        let (batches, _) =
            scan_parquet(&file, DataType::Int64, Some(predicate), bounds, true).await?;
        assert_eq!(keys::<Int64Type>(&batches), (0..150).collect::<Vec<_>>());
        Ok(())
    }
}
