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
    error::Error,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{Receiver, RecvTimeoutError},
    },
    time::Duration,
};

use arrow::{
    array::StructArray,
    ffi::{FFI_ArrowArray, FFI_ArrowSchema},
    record_batch::RecordBatch,
};
use auron_jni_bridge::{
    conf::{IntConf, TASK_CPUS, TOKIO_WORKER_THREADS_PER_CPU},
    is_task_running, jni_call, jni_call_static, jni_convert_byte_array, jni_exception_check,
    jni_exception_occurred, jni_new_global_ref, jni_new_object, jni_new_string,
};
use auron_planner::{planner::PhysicalPlanner, protobuf::TaskDefinition};
use datafusion::{
    common::Result,
    error::DataFusionError,
    execution::{SendableRecordBatchStream, context::TaskContext},
    physical_plan::{
        ExecutionPlan, ExecutionPlanProperties, displayable, empty::EmptyExec,
        metrics::ExecutionPlanMetricsSet,
    },
};
use datafusion_ext_commons::{
    arrow::ffi::export_ffi_array, df_execution_err, downcast_any, downcast_any_dyn,
};
use datafusion_ext_plans::{
    common::{
        execution_context::{ExecutionContext, cancel_all_tasks},
        optimized_batch::{ExecuteOptimizedProps, materialize_optimized_stream},
    },
    ipc_writer_exec::IpcWriterExec,
    orc_sink_exec::OrcSinkExec,
    parquet_sink_exec::ParquetSinkExec,
    shuffle_writer_exec::ShuffleWriterExec,
};
use futures::{FutureExt, StreamExt};
use jni::objects::{GlobalRef, JObject};
use prost::Message;
use tokio::{runtime::Runtime, task::JoinHandle};

use crate::{
    handle_unwinded_scope,
    logging::{THREAD_PARTITION_ID, THREAD_STAGE_ID, THREAD_TID},
    metrics::update_metric_node,
};

pub struct NativeExecutionRuntime {
    exec_ctx: Arc<ExecutionContext>,
    native_wrapper: GlobalRef,
    plan: Arc<dyn ExecutionPlan>,
    batch_receiver: Receiver<Result<Option<RecordBatch>>>,
    tokio_runtime: Runtime,
    join_handle: JoinHandle<()>,
    // Flag to indicate runtime is being finalized - used to gracefully handle SendError
    is_finalizing: Arc<AtomicBool>,
}

impl NativeExecutionRuntime {
    pub fn start(native_wrapper: GlobalRef, context: Arc<TaskContext>) -> Result<Self> {
        // decode plan
        let native_wrapper_cloned = native_wrapper.clone();
        let raw_task_definition = jni_call!(
            AuronCallNativeWrapper(native_wrapper_cloned.as_obj()).getRawTaskDefinition() -> JObject
        )?;
        let raw_task_definition = jni_convert_byte_array!(raw_task_definition.as_obj())?;
        let task_definition = TaskDefinition::decode(raw_task_definition.as_slice())
            .or_else(|err| df_execution_err!("cannot decode execution plan: {err:?}"))?;

        let task_id = &task_definition.task_id.expect("task_id is empty");
        let stage_id = task_id.stage_id as usize;
        let partition_id = task_id.partition_id as usize;
        let tid = task_id.task_id as usize;
        let plan = &task_definition.plan.expect("plan is empty");
        drop(raw_task_definition);

        let planner = PhysicalPlanner::new(partition_id);

        // get execution plan
        let execution_plan: Arc<dyn ExecutionPlan> = planner
            .create_plan(plan)
            .or_else(|err| df_execution_err!("cannot create execution plan: {err:?}"))?;

        let exec_ctx = ExecutionContext::new(
            context.clone(),
            partition_id,
            execution_plan.schema(),
            &ExecutionPlanMetricsSet::new(),
        );

        let num_worker_threads = {
            let worker_threads_per_cpu = TOKIO_WORKER_THREADS_PER_CPU.value().unwrap_or(1);
            let task_cpus = TASK_CPUS.value().unwrap_or(1);
            worker_threads_per_cpu * task_cpus
        };

        // create tokio runtime
        // propagate classloader and task context to spawned children threads
        let thread_context = jni_call_static!(JniBridge.getThreadContext() -> JObject)?;
        let thread_context_global = jni_new_global_ref!(thread_context.as_obj())?;
        // classloader
        let classloader = jni_call_static!(JniBridge.getContextClassLoader() -> JObject)?;
        let classloader_global = jni_new_global_ref!(classloader.as_obj())?;
        let mut tokio_runtime_builder = tokio::runtime::Builder::new_multi_thread();
        tokio_runtime_builder
            .enable_time()
            .thread_name(format!(
                "auron-native-stage-{stage_id}-part-{partition_id}-tid-{tid}"
            ))
            .on_thread_start(move || {
                let _ = jni_call_static!(
                    JniBridge.setContextClassLoader(classloader_global.as_obj()) -> ()
                );
                let _ = jni_call_static!(
                    JniBridge.setThreadContext(thread_context_global.as_obj()) -> ()
                );
                THREAD_STAGE_ID.set(stage_id);
                THREAD_PARTITION_ID.set(partition_id);
                THREAD_TID.set(tid);
            });
        if num_worker_threads > 0 {
            tokio_runtime_builder.worker_threads(num_worker_threads as usize);
        }
        let tokio_runtime = tokio_runtime_builder.build()?;

        // spawn batch producer
        let (batch_sender, batch_receiver) = std::sync::mpsc::sync_channel(1);
        let err_sender = batch_sender.clone();
        let is_finalizing = Arc::new(AtomicBool::new(false));
        let is_finalizing_clone = is_finalizing.clone();
        let execution_plan_cloned = execution_plan.clone();
        let exec_ctx_cloned = exec_ctx.clone();
        let native_wrapper_cloned = native_wrapper.clone();
        let consume_stream = async move {
            // execute plan to output stream
            let displayable = displayable(execution_plan_cloned.as_ref())
                .set_show_schema(true)
                .indent(true)
                .to_string();
            log::info!("start executing plan:\n{displayable}");
            let mut stream = execute_plan(&exec_ctx_cloned, &execution_plan_cloned)?;

            // init ffi schema
            let ffi_schema = FFI_ArrowSchema::try_from(stream.schema().as_ref())?;
            jni_call!(AuronCallNativeWrapper(native_wrapper_cloned.as_obj())
                .importSchema(&ffi_schema as *const FFI_ArrowSchema as i64) -> ()
            )?;

            // produce batches
            while let Some(batch) = AssertUnwindSafe(stream.next())
                .catch_unwind()
                .await
                .unwrap_or_else(|err| {
                    let panic_message =
                        panic_message::get_panic_message(&err).unwrap_or("unknown error");
                    Some(df_execution_err!("{}", panic_message))
                })
                .transpose()
                .or_else(|err| df_execution_err!("{err}"))?
            {
                if let Err(err) = batch_sender.send(Ok(Some(batch))) {
                    if is_finalizing_clone.load(Ordering::Acquire) {
                        log::debug!("send skipped: runtime is finalizing");
                        return Ok(());
                    } else {
                        return df_execution_err!("unexpected send error: {err}");
                    }
                }
            }
            log::info!("stream exhausted, sending Ok(None) to signal completion");
            if let Err(err) = batch_sender.send(Ok(None)) {
                if is_finalizing_clone.load(Ordering::Acquire) {
                    log::debug!("send skipped: runtime is finalizing");
                    return Ok(());
                } else {
                    return df_execution_err!("unexpected send error: {err}");
                }
            }
            Ok::<_, DataFusionError>(())
        };

        let native_wrapper_cloned = native_wrapper.clone();
        let is_finalizing_for_handler = is_finalizing.clone();
        let join_handle = tokio_runtime.spawn(async move {
            consume_stream.await.unwrap_or_else(|err| {
                handle_unwinded_scope(|| {
                    let task_running = is_task_running();
                    if !task_running || is_finalizing_for_handler.load(Ordering::Acquire) {
                        log::warn!("task completed before native execution done");
                        return Ok(());
                    }

                    let cause = if jni_exception_check!()? {
                        let err_text = format!("native execution panics with exception: {err}");
                        err_sender.send(df_execution_err!("{err_text}"))?;
                        log::error!("{err_text}");
                        Some(jni_exception_occurred!()?)
                    } else {
                        let err_text = format!("native execution panics: {err}");
                        err_sender.send(df_execution_err!("{err_text}"))?;
                        log::error!("{err_text}");
                        None
                    };

                    set_error(
                        &native_wrapper_cloned,
                        &format!("task panics: {err}"),
                        cause.map(|e| e.as_obj()),
                    )?;
                    log::info!("task exited abnormally.");
                    Ok::<_, Box<dyn Error>>(())
                })
            });
        });

        let native_execution_runtime = Self {
            exec_ctx: exec_ctx.clone(),
            native_wrapper: native_wrapper.clone(),
            plan: execution_plan.clone(),
            tokio_runtime,
            batch_receiver,
            join_handle,
            is_finalizing,
        };
        Ok(native_execution_runtime)
    }

    pub fn next_batch(&self) -> bool {
        let next_batch = || -> Result<bool> {
            match receive_batch(&self.batch_receiver, is_task_running)? {
                Some(batch) => {
                    let struct_array = StructArray::from(batch);
                    let ffi_array = export_ffi_array(&struct_array);
                    jni_call!(AuronCallNativeWrapper(self.native_wrapper.as_obj())
                        .importBatch(&ffi_array as *const FFI_ArrowArray as i64) -> ()
                    )?;
                    Ok(true)
                }
                None => Ok(false),
            }
        };

        match next_batch() {
            Ok(ret) => ret,
            Err(err) => {
                if !self.is_finalizing.load(Ordering::Acquire) {
                    let _ = set_error(
                        &self.native_wrapper,
                        &format!("poll record batch error: {err}"),
                        None,
                    );
                }
                false
            }
        }
    }

    pub fn finalize(self) {
        let partition = self.exec_ctx.partition_id();

        log::info!("(partition={partition}) native execution finalizing");
        self.update_metrics().unwrap_or_default();
        drop(self.plan);

        // Set finalizing flag before dropping receiver and native_wrapper to
        // prevent concurrent set_error calls from next_batch/tokio
        // workers from accessing a freed GlobalRef after finalize
        // completes.
        self.is_finalizing.store(true, Ordering::Release);
        drop(self.batch_receiver);

        cancel_all_tasks(&self.exec_ctx.task_ctx()); // cancel all pending streams
        self.join_handle.abort();
        self.tokio_runtime.shutdown_background();
        log::info!("(partition={partition}) native execution finalized");
    }

    fn update_metrics(&self) -> Result<()> {
        let metrics = jni_call!(
            AuronCallNativeWrapper(self.native_wrapper.as_obj()).getMetrics() -> JObject
        )?;
        update_metric_node(metrics.as_obj(), self.plan.clone())?;
        Ok(())
    }
}

/// Executes `plan`, coalescing small output batches if necessary.
fn execute_plan(
    exec_ctx: &Arc<ExecutionContext>,
    plan: &Arc<dyn ExecutionPlan>,
) -> Result<SendableRecordBatchStream> {
    let stream = materialize_optimized_stream(
        exec_ctx.execute_optimized(plan, &ExecuteOptimizedProps::default())?,
    );

    // An unbounded plan never reaches the end of input that flushes the coalescer,
    // so its last rows would be held back forever.
    if !plan.boundedness().is_unbounded()
        && downcast_any_dyn!(plan, EmptyExec).is_err()
        && downcast_any_dyn!(plan, OrcSinkExec).is_err()
        && downcast_any_dyn!(plan, ParquetSinkExec).is_err()
        && downcast_any_dyn!(plan, IpcWriterExec).is_err()
        && downcast_any_dyn!(plan, ShuffleWriterExec).is_err()
    {
        return Ok(exec_ctx.coalesce_with_default_batch_size(stream));
    }
    Ok(stream)
}

fn receive_batch(
    receiver: &Receiver<Result<Option<RecordBatch>>>,
    mut task_running: impl FnMut() -> bool,
) -> Result<Option<RecordBatch>> {
    if task_running() {
        loop {
            match receiver.recv_timeout(Duration::from_millis(100)) {
                Ok(result) => return result,
                Err(RecvTimeoutError::Timeout) => {
                    if !task_running() {
                        log::warn!(
                            "native batch receive timed out and task is no longer running; exiting nextBatch"
                        );
                        break;
                    }
                }
                Err(err) => return df_execution_err!("receive batch error: {err}"),
            }
        }
    }
    df_execution_err!("task completed/cancelled while waiting for a native batch")
}

fn set_error(native_wrapper: &GlobalRef, message: &str, cause: Option<JObject>) -> Result<()> {
    let message = jni_new_string!(message.to_owned())?;
    let e = jni_new_object!(JavaRuntimeException(
        message.as_obj(),
        cause.unwrap_or(JObject::null()),
    ))?;
    jni_call!(AuronCallNativeWrapper(native_wrapper.as_obj())
        .setError(e.as_obj()) -> ())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow::{
        array::Int32Array,
        datatypes::{DataType, Field, Schema, SchemaRef},
    };
    use datafusion::physical_plan::{
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    };

    use super::*;

    /// Yields two single-row batches, then stays pending if `infinite`.
    #[derive(Debug)]
    struct TwoSmallBatches {
        schema: SchemaRef,
        infinite: bool,
    }

    impl PartitionStream for TwoSmallBatches {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }

        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            let schema = self.schema.clone();
            let batches = futures::stream::iter([1, 2]).map(move |value| {
                let column = Arc::new(Int32Array::from(vec![value]));
                Ok(RecordBatch::try_new(schema.clone(), vec![column])?)
            });
            let stream = if self.infinite {
                batches.chain(futures::stream::pending()).boxed()
            } else {
                batches.boxed()
            };
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream))
        }
    }

    async fn first_batch_num_rows(infinite: bool) -> Result<usize> {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let source = Arc::new(TwoSmallBatches {
            schema: schema.clone(),
            infinite,
        });
        let plan: Arc<dyn ExecutionPlan> = Arc::new(StreamingTableExec::try_new(
            schema.clone(),
            vec![source],
            None,
            vec![],
            infinite,
            None,
        )?);
        let exec_ctx = ExecutionContext::new(
            Arc::new(TaskContext::default()),
            0,
            schema,
            &ExecutionPlanMetricsSet::new(),
        );
        let mut stream = execute_plan(&exec_ctx, &plan)?;
        let batch = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .expect("batch must not be held back")
            .expect("stream must not be empty")?;
        Ok(batch.num_rows())
    }

    #[tokio::test]
    async fn execute_plan_does_not_hold_back_unbounded_output() -> Result<()> {
        assert_eq!(first_batch_num_rows(true).await?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn execute_plan_coalesces_bounded_output() -> Result<()> {
        assert_eq!(first_batch_num_rows(false).await?, 2);
        Ok(())
    }

    #[test]
    fn receive_batch_rechecks_task_status_with_sender_still_connected() {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        let mut checks = 0;
        let result = receive_batch(&receiver, || {
            checks += 1;
            checks == 1
        });
        assert_eq!(checks, 2);
        let err = result.expect_err("cancelled receive should fail");
        assert!(err.to_string().contains("task completed/cancelled"));
        assert!(sender.send(Ok(None)).is_ok());
    }

    #[test]
    fn receive_batch_preserves_eof_and_disconnection() -> Result<()> {
        let (sender, receiver) = std::sync::mpsc::sync_channel(1);
        assert!(sender.send(Ok(None)).is_ok());
        assert!(receive_batch(&receiver, || true)?.is_none());
        drop(sender);
        let result = receive_batch(&receiver, || true);
        let err = result.expect_err("disconnected receive should fail");
        assert!(err.to_string().contains("receive batch error"));
        Ok(())
    }
}
