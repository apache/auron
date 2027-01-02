/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.auron.flink.runtime.operator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.auron.flink.arrow.FlinkArrowFFIExporter;
import org.apache.auron.flink.arrow.FlinkArrowReader;
import org.apache.auron.flink.arrow.FlinkArrowUtils;
import org.apache.auron.flink.configuration.FlinkAuronConfiguration;
import org.apache.auron.flink.metric.FlinkMetricNode;
import org.apache.auron.flink.utils.SchemaConverters;
import org.apache.auron.jni.AuronAdaptor;
import org.apache.auron.jni.AuronCallNativeWrapper;
import org.apache.auron.jni.JniBridge;
import org.apache.auron.metric.MetricNode;
import org.apache.auron.protobuf.FFIReaderExecNode;
import org.apache.auron.protobuf.Field;
import org.apache.auron.protobuf.PhysicalColumn;
import org.apache.auron.protobuf.PhysicalExprNode;
import org.apache.auron.protobuf.PhysicalPlanNode;
import org.apache.auron.protobuf.ProjectionExecNode;
import org.apache.flink.annotation.VisibleForTesting;
import org.apache.flink.streaming.api.operators.OneInputStreamOperator;
import org.apache.flink.streaming.api.operators.StreamingRuntimeContext;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.operators.TableStreamOperator;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.TinyIntType;
import org.apache.flink.types.RowKind;

/**
 * Flink {@link TableStreamOperator} that executes a pre-composed native Calc plan of shape
 * {@code Project[Filter[FFIReader]]} (or any single/combination of {@code Project} / {@code
 * Filter} above an {@code FFIReader} leaf) by streaming {@link RowData} through Auron's native
 * engine.
 *
 * <p>Architecture:
 *
 * <ul>
 *   <li>Input bridge: {@link FlinkArrowFFIExporter} buffers JVM {@link RowData} into an Arrow
 *       {@link VectorSchemaRoot} and exports it across the Arrow C-Data FFI to native code.
 *   <li>Native runtime: an {@link AuronCallNativeWrapper} executes the {@link PhysicalPlanNode}
 *       and pulls input batches from the exporter (registered in {@link JniBridge}'s resource
 *       map under a per-subtask resource ID).
 *   <li>Output bridge: {@link FlinkArrowReader} wraps each native output batch as Flink
 *       {@link RowData}; rows are forwarded via the inherited {@code output} collector.
 * </ul>
 *
 * <p>Change types: native output rows are inserts until the first input row with another {@link
 * RowKind}. From then on a hidden TINYINT column carries the change type of each row through the
 * native plan, as the last input column and the first output column. Insert-only input never pays for
 * that column.
 *
 * <p>Resource ID convention: {@code FlinkAuronCalc-<flinkOpUniqueId>-<subtaskIndex>:<UUID>}. The
 * Flink operator unique ID and subtask index keep the key unique per subtask so native-side
 * registrations from concurrent subtasks of the same operator do not collide; the UUID
 * disambiguates re-runs after operator restart. The {@link FFIReaderExecNode} proto has no
 * {@code auron_operator_id} field, so identity lives exclusively in the resource ID.
 *
 * <p>Lifecycle and drain semantics:
 *
 * <ul>
 *   <li>{@link #processElement(StreamRecord)} buffers each row; if the exporter signals
 *       batch-full it eagerly drains the native pipeline.
 *   <li>{@link #processWatermark(Watermark)} drains BEFORE forwarding the watermark — otherwise
 *       a downstream operator could receive a watermark that crosses rows still buffered here.
 *   <li>{@link #prepareSnapshotPreBarrier(long)} drains so buffered rows reach downstream
 *       before the checkpoint barrier crosses them. Calc is stateless; no operator-state writes
 *       are needed.
 *   <li>{@link #close()} signals end-of-input, performs a final drain, then closes the native
 *       runtime, exporter, and child allocator in nested try/finally so partial failure still
 *       releases resources. Idempotent: fields are nulled after close.
 * </ul>
 *
 * <p>Valid construction (well-formed plan tree, matching row types, non-null operator ID) is
 * the caller's responsibility — no defensive null checks are performed.
 */
public class FlinkAuronCalcOperator extends TableStreamOperator<RowData>
        implements OneInputStreamOperator<RowData, RowData>, FlinkAuronOperator {

    private static final long serialVersionUID = 1L;

    /**
     * Soft row-count threshold above which the exporter reports {@link
     * FlinkArrowFFIExporter#isBatchFull()} and the operator eagerly drains the pipeline. 8192 is
     * the conventional batch size for vectorized engines (matches the Spark integration's
     * batch-size default of ~10000 and DataFusion's typical batch size).
     */
    private static final int BATCH_ROW_LIMIT = 8192;

    private static final String ROW_KIND_COLUMN = "__auron_row_kind";

    private static final String UNEXPECTED_SHAPE = "FlinkAuronCalcOperator expects Project[Filter[FFIReader]] / "
            + "Project[FFIReader] / Filter[FFIReader] / FFIReader shape; got: ";

    private final PhysicalPlanNode plan;
    private final RowType inputRowType;
    private final RowType outputRowType;
    private final String auronOperatorId;
    private final NativeRuntimeFactory nativeRuntimeFactory;

    // Per-subtask runtime state (transient — re-initialized in open()).
    private transient String resourceId;
    private transient BufferAllocator childAllocator;
    private transient FlinkArrowFFIExporter exporter;
    private transient FlinkMetricNode metricNode;
    private transient NativeRuntime nativeRuntime;
    private transient PhysicalPlanNode runtimePlan;
    private transient StreamRecord<RowData> outputRecord;
    private transient boolean carriesRowKinds;
    // Output type of runtimePlan, including the change type column when there is one.
    private transient RowType nativeOutputRowType;
    // Cached so reinitExporterAndRuntime() can reuse the value resolved once in open().
    private transient long nativeMemory;
    // Set in close() before the final drain so drainNative() skips its post-loop reinit.
    private transient boolean closing;

    /**
     * Production constructor: uses the default factory that creates an
     * {@link AuronCallNativeWrapper}.
     *
     * @param plan the pre-composed native plan tree (Project / Filter / FFIReader shape)
     * @param inputRowType the Flink row type of the input stream
     * @param outputRowType the Flink row type of the output stream
     * @param auronOperatorId the Auron operator ID for metric and identity propagation; the
     *     subtask-suffixed variant is held only in the runtime resource ID
     */
    public FlinkAuronCalcOperator(
            PhysicalPlanNode plan, RowType inputRowType, RowType outputRowType, String auronOperatorId) {
        this(plan, inputRowType, outputRowType, auronOperatorId, defaultNativeRuntimeFactory());
    }

    /** Test seam constructor accepting a {@link NativeRuntimeFactory}. */
    @VisibleForTesting
    FlinkAuronCalcOperator(
            PhysicalPlanNode plan,
            RowType inputRowType,
            RowType outputRowType,
            String auronOperatorId,
            NativeRuntimeFactory nativeRuntimeFactory) {
        this.plan = plan;
        this.inputRowType = inputRowType;
        this.outputRowType = outputRowType;
        this.auronOperatorId = auronOperatorId;
        this.nativeRuntimeFactory = nativeRuntimeFactory;
    }

    @Override
    public void open() throws Exception {
        super.open();
        StreamingRuntimeContext rc = (StreamingRuntimeContext) getRuntimeContext();
        String opIdWithSubtask = rc.getOperatorUniqueID() + "-" + rc.getIndexOfThisSubtask();

        this.childAllocator = FlinkArrowUtils.createChildAllocator("FlinkAuronCalc-" + opIdWithSubtask);
        this.metricNode = buildMetricTree(plan, getMetricGroup());
        this.exporter = new FlinkArrowFFIExporter(childAllocator, inputRowType, BATCH_ROW_LIMIT);
        // UUID disambiguates re-runs after operator restart so a stale registration cannot
        // collide with the new one.
        this.resourceId = "FlinkAuronCalc-" + opIdWithSubtask + ":" + UUID.randomUUID();
        JniBridge.putResource(resourceId, exporter);

        this.runtimePlan = injectFfiReaderLeaf(plan, resourceId);
        this.nativeOutputRowType = outputRowType;

        this.nativeMemory =
                AuronAdaptor.getInstance().getAuronConfiguration().getLong(FlinkAuronConfiguration.NATIVE_MEMORY_SIZE);
        // Native runtime construction starts a tokio task that immediately begins streaming
        // output through the FFI Reader; on the first pull from an empty exporter the reader
        // sees end-of-stream and calls exporter.close(), nulling the writer. Defer construction
        // to the first non-empty drain so the runtime always starts against a populated buffer.

        this.outputRecord = new StreamRecord<>(null);
    }

    @Override
    public void processElement(StreamRecord<RowData> element) throws Exception {
        RowData row = element.getValue();
        if (!carriesRowKinds && row.getRowKind() != RowKind.INSERT) {
            startCarryingRowKinds();
        }
        exporter.offer(row);
        if (exporter.isBatchFull()) {
            drainNative();
        }
    }

    @Override
    public void processWatermark(Watermark mark) throws Exception {
        drainNative();
        super.processWatermark(mark);
    }

    @Override
    public void prepareSnapshotPreBarrier(long checkpointId) throws Exception {
        drainNative();
        super.prepareSnapshotPreBarrier(checkpointId);
    }

    @Override
    public void close() throws Exception {
        // Set first so the final drainNative() below skips its post-loop reinit; otherwise
        // we'd allocate a new wrapper + exporter root only to tear them down immediately.
        closing = true;
        try {
            // drainNative is responsible for constructing the native runtime on demand when
            // the exporter has rows, so close() only needs to guard against open() failing
            // before the exporter was created. Each resource is null-guarded individually in
            // the nested finally below so partial-init still releases what exists.
            if (exporter != null) {
                drainNative();
            }
        } finally {
            try {
                if (nativeRuntime != null) {
                    nativeRuntime.close();
                    nativeRuntime = null;
                }
            } finally {
                try {
                    if (exporter != null) {
                        exporter.close();
                        exporter = null;
                    }
                } finally {
                    try {
                        if (childAllocator != null) {
                            childAllocator.close();
                            childAllocator = null;
                        }
                    } finally {
                        super.close();
                    }
                }
            }
        }
    }

    /**
     * Drains all output of the current cycle, then rebuilds the exporter + native runtime for
     * the next cycle. Each batch is emitted via {@link #emitArrowBatch(VectorSchemaRoot)}.
     *
     * <p>Early-returns when the exporter has no buffered rows: a drain on an empty exporter
     * would produce zero output and still tear down the wrapper (because
     * {@link FlinkArrowFFIExporter#exportNextBatch(long)} returns false on empty, and
     * {@link org.apache.auron.jni.AuronCallNativeWrapper#loadNextBatch} auto-closes the
     * native runtime on a false return). Skipping the round trip keeps the wrapper alive
     * across no-op watermark/checkpoint drains.
     *
     * <p>After a non-empty drain, the underlying {@code AuronCallNativeWrapper} has auto-closed
     * itself, and the native FFI Reader's drop has already called
     * {@link FlinkArrowFFIExporter#close()} on the Java exporter. Without per-cycle reinit, the
     * next {@code processElement} would either silently drop rows (the wrapper's invalid native
     * pointer fast-fails {@code loadNextBatch}) or NPE on {@code exporter.offer(row)} (writer
     * nulled by the FFI Reader's drop). Reinit is suppressed during operator {@link #close()}
     * via the {@link #closing} guard so the final drain does not allocate replacement resources
     * only to tear them down.
     */
    private void drainNative() {
        if (exporter.isEmpty()) {
            return;
        }
        if (nativeRuntime == null) {
            this.nativeRuntime = nativeRuntimeFactory.create(
                    FlinkArrowUtils.getRootAllocator(), runtimePlan, metricNode, nativeMemory);
        }
        while (nativeRuntime.loadNextBatch(this::emitArrowBatch)) {
            // loop
        }
        if (!closing) {
            reinitExporterAndRuntime();
        }
    }

    /**
     * Re-prepares the exporter and re-registers it under {@link #resourceId} so the next drain
     * cycle can buffer rows. The native runtime is intentionally left {@code null}: the next
     * {@link #drainNative()} call constructs a fresh one once the exporter has rows, so the
     * tokio batch producer never starts against an empty buffer (which would otherwise short the
     * FFI Reader's read loop on its very first pull and close the exporter mid-cycle).
     */
    private void reinitExporterAndRuntime() {
        exporter.reset();
        JniBridge.putResource(resourceId, exporter);
        this.nativeRuntime = null;
    }

    /**
     * Switches the exporter and the native plan to the ones that carry the change type column. Rows
     * buffered so far are all inserts and do not have the column, so they are drained first.
     */
    private void startCarryingRowKinds() {
        drainNative();

        RowType.RowField rowKindField = rowKindField();
        PhysicalPlanNode rowKindPlan = addRowKindColumn(runtimePlan, rowKindField, inputRowType.getFieldCount());
        List<RowType.RowField> nativeInputFields = new ArrayList<>(inputRowType.getFields());
        nativeInputFields.add(rowKindField);
        List<RowType.RowField> nativeOutputFields = new ArrayList<>(outputRowType.getFields());
        nativeOutputFields.add(0, rowKindField);

        exporter.close();
        exporter = new FlinkArrowFFIExporter(childAllocator, new RowType(nativeInputFields), BATCH_ROW_LIMIT, true);
        JniBridge.putResource(resourceId, exporter);
        runtimePlan = rowKindPlan;
        nativeOutputRowType = new RowType(nativeOutputFields);
        carriesRowKinds = true;
    }

    /**
     * Returns the hidden change type column. The native engine resolves columns by name, so the name is
     * one that neither the input nor the output uses.
     */
    private RowType.RowField rowKindField() {
        String name = ROW_KIND_COLUMN;
        while (inputRowType.getFieldNames().contains(name)
                || outputRowType.getFieldNames().contains(name)) {
            name += "_";
        }
        return new RowType.RowField(name, new TinyIntType(false));
    }

    /** Adds the change type column to {@code plan}, as the last input and the first projection. */
    private static PhysicalPlanNode addRowKindColumn(
            PhysicalPlanNode plan, RowType.RowField rowKindField, int inputIndex) {
        if (!plan.hasProjection()) {
            throw new IllegalStateException("Only a native Calc plan with a projection at its root can emit rows "
                    + "other than inserts; got: " + plan.getPhysicalPlanTypeCase());
        }
        Field column = SchemaConverters.convertField(rowKindField, false);
        ProjectionExecNode projection = AuronPlanTreeRewriter.rewriteFfiReaderLeaf(
                        plan,
                        leaf -> {
                            PhysicalPlanNode.Builder builder = leaf.toBuilder();
                            builder.getFfiReaderBuilder().getSchemaBuilder().addColumns(column);
                            return builder.build();
                        },
                        UNEXPECTED_SHAPE)
                .getProjection();
        return PhysicalPlanNode.newBuilder()
                .setProjection(projection.toBuilder()
                        .addExpr(
                                0,
                                PhysicalExprNode.newBuilder()
                                        .setColumn(PhysicalColumn.newBuilder()
                                                .setName(column.getName())
                                                .setIndex(inputIndex)))
                        .clearExprName()
                        .addExprName(column.getName())
                        .addAllExprName(projection.getExprNameList())
                        .addDataType(0, column.getArrowType()))
                .build();
    }

    /**
     * Wraps the Arrow batch as a Flink {@link FlinkArrowReader} and emits each row downstream
     * through the inherited {@code output} collector.
     */
    private void emitArrowBatch(VectorSchemaRoot root) {
        FlinkArrowReader reader = FlinkArrowReader.create(root, nativeOutputRowType, carriesRowKinds ? 1 : 0);
        TinyIntVector rowKinds = carriesRowKinds ? (TinyIntVector) root.getVector(0) : null;
        int n = reader.getRowCount();
        for (int i = 0; i < n; i++) {
            RowData row = reader.read(i);
            // Set on every row, because the reader reuses the row and a chained operator may have
            // changed its kind.
            row.setRowKind(rowKinds == null ? RowKind.INSERT : RowKind.fromByteValue(rowKinds.get(i)));
            output.collect(outputRecord.replace(row));
        }
    }

    /**
     * Recursively walks the plan tree, locates the {@link FFIReaderExecNode} leaf, and rebuilds
     * the path so that the leaf has the runtime-bound resource ID. All other FFI Reader fields
     * ({@code num_partitions}, {@code schema}) are preserved.
     *
     * <p>Accepted shapes: {@code FFIReader}, {@code Filter[FFIReader]}, {@code Project[FFIReader]},
     * {@code Project[Filter[FFIReader]]}. Throws {@link IllegalArgumentException} on anything
     * else so misconfigurations fail fast at operator startup.
     *
     * @param node the plan node to walk
     * @param resourceId the resource ID to inject into the FFI Reader leaf
     * @return a new plan tree with the resource ID bound on the leaf
     */
    @VisibleForTesting
    static PhysicalPlanNode injectFfiReaderLeaf(PhysicalPlanNode node, String resourceId) {
        return AuronPlanTreeRewriter.rewriteFfiReaderLeaf(
                node,
                leaf -> leaf.toBuilder()
                        .setFfiReader(leaf.getFfiReader().toBuilder()
                                .setExportIterProviderResourceId(resourceId)
                                .build())
                        .build(),
                UNEXPECTED_SHAPE);
    }

    /**
     * Recursively constructs a {@link FlinkMetricNode} whose shape mirrors {@code node}'s plan
     * tree. Native code walks the plan tree at finalization time and indexes into the parallel
     * metric tree via {@link org.apache.auron.metric.MetricNode#getChild(int)}; an empty children
     * list would throw {@link IndexOutOfBoundsException} on the first {@code getChild(0)} call.
     * All levels share the same Flink {@link org.apache.flink.metrics.MetricGroup} so named
     * counters aggregate at the operator scope.
     */
    private static FlinkMetricNode buildMetricTree(PhysicalPlanNode node, org.apache.flink.metrics.MetricGroup mg) {
        final List<org.apache.auron.metric.MetricNode> children;
        if (node.hasFfiReader()) {
            children = Collections.emptyList();
        } else if (node.hasProjection()) {
            children = Collections.singletonList(
                    buildMetricTree(node.getProjection().getInput(), mg));
        } else if (node.hasFilter()) {
            children =
                    Collections.singletonList(buildMetricTree(node.getFilter().getInput(), mg));
        } else {
            throw new IllegalArgumentException(
                    "Unexpected plan node type for metric tree: " + node.getPhysicalPlanTypeCase());
        }
        return new FlinkMetricNode(mg, children);
    }

    // ====================================================================
    // SupportsAuronNative
    // ====================================================================

    @Override
    public List<PhysicalPlanNode> getPhysicalPlanNodes() {
        return Collections.singletonList(plan);
    }

    @Override
    public RowType getOutputType() {
        return outputRowType;
    }

    @Override
    public String getAuronOperatorId() {
        return auronOperatorId;
    }

    @Override
    public MetricNode getMetricNode() {
        return metricNode;
    }

    // ====================================================================
    // Mock seam
    // ====================================================================

    /**
     * Test seam abstracting the native runtime so unit tests can drive the operator without
     * loading {@code libauron} or invoking real JNI.
     */
    @VisibleForTesting
    interface NativeRuntime extends AutoCloseable {
        /**
         * Pulls the next batch from the native engine and passes it to {@code consumer}.
         *
         * @param consumer callback that receives the next batch's {@link VectorSchemaRoot}
         * @return {@code true} if a batch was produced (consumer was called), {@code false} if
         *     the stream is exhausted
         */
        boolean loadNextBatch(Consumer<VectorSchemaRoot> consumer);

        @Override
        void close();
    }

    /**
     * Factory for {@link NativeRuntime} instances, swappable in tests. Extends {@link
     * java.io.Serializable} because the field that holds an instance is part of the operator and
     * Flink serializes operators to dispatch them to TaskManagers.
     */
    @VisibleForTesting
    interface NativeRuntimeFactory extends java.io.Serializable {
        /**
         * Creates a native runtime for the given plan.
         *
         * @param allocator the Arrow root allocator
         * @param plan the runtime-bound plan (with resource IDs injected)
         * @param metric the metric node to forward native engine metrics to
         * @param nativeMemory the native memory budget for the runtime in bytes
         * @return a new {@link NativeRuntime}
         */
        NativeRuntime create(BufferAllocator allocator, PhysicalPlanNode plan, MetricNode metric, long nativeMemory);
    }

    private static NativeRuntimeFactory defaultNativeRuntimeFactory() {
        return (allocator, plan, metric, mem) -> {
            AuronCallNativeWrapper wrapper = new AuronCallNativeWrapper(allocator, plan, metric, 0, 0, 0, mem);
            return new NativeRuntime() {
                @Override
                public boolean loadNextBatch(Consumer<VectorSchemaRoot> consumer) {
                    return wrapper.loadNextBatch(consumer);
                }

                @Override
                public void close() {
                    wrapper.close();
                }
            };
        };
    }
}
