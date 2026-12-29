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
package org.apache.spark.sql.auron.iceberg

import java.lang.reflect.InvocationTargetException
import java.math.RoundingMode

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.commons.lang3.reflect.MethodUtils
import org.apache.iceberg.{AddedRowsScanTask, ChangelogOperation, ChangelogScanTask, ContentScanTask, DataFile, DeletedDataFileScanTask, FileFormat, FileScanTask, MetadataColumns, ScanTask}
import org.apache.iceberg.expressions.{And => IcebergAnd, BoundPredicate, Expression => IcebergExpression, Not => IcebergNot, Or => IcebergOr, UnboundPredicate}
import org.apache.iceberg.spark.SparkUtil
import org.apache.iceberg.spark.source.AuronIcebergSourceUtil
import org.apache.iceberg.types.Types
import org.apache.iceberg.util.PartitionUtil
import org.apache.spark.internal.Logging
import org.apache.spark.sql.auron.{NativeConverters, Shims}
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.expressions.{And => SparkAnd, AttributeReference, EqualTo, Expression => SparkExpression, GreaterThan, GreaterThanOrEqual, In, InSet, IsNaN, IsNotNull, IsNull, LessThan, LessThanOrEqual, Literal, Not => SparkNot, Or => SparkOr, StartsWith}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.connector.read.{InputPartition, Scan}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{AtomicType, BinaryType, DataType, Decimal, DecimalType, IntegerType, StringType, StructField, StructType}

import org.apache.auron.{protobuf => pb}

// fileSchema is read from the data files. partitionSchema carries identity partition columns
// and supported metadata columns (for example _file and _spec_id) as per-file constants.
final case class IcebergNativeScanTask(
    location: String,
    start: Long,
    length: Long,
    fileSizeInBytes: Long,
    partitionValues: Seq[Any])

final case class IcebergScanPlan(
    scanTasks: Seq[IcebergNativeScanTask],
    fileFormat: FileFormat,
    readSchema: StructType,
    fileSchema: StructType,
    partitionSchema: StructType,
    pruningPredicates: Seq[pb.PhysicalExprNode],
    fieldIdsByName: Map[String, Int])

object IcebergScanSupport extends Logging {
  private val scanPlanTag: TreeNodeTag[Option[IcebergScanPlan]] = TreeNodeTag(
    "auron.iceberg.scan.plan")
  private val scanFallbackReasonTag: TreeNodeTag[String] = TreeNodeTag(
    "auron.iceberg.scan.fallback.reason")
  private val runtimeFilteredScanPlanTag: TreeNodeTag[Option[IcebergScanPlan]] = TreeNodeTag(
    "auron.iceberg.runtime.filtered.scan.plan")
  private val changelogTaskFilterTag: TreeNodeTag[SparkExpression] = TreeNodeTag(
    "auron.iceberg.changelog.task.filter")

  private val SparkChangelogScanClassName =
    "org.apache.iceberg.spark.source.SparkChangelogScan"

  private val ChangelogMetadataColumnNames = Set(
    MetadataColumns.CHANGE_TYPE.name(),
    MetadataColumns.CHANGE_ORDINAL.name(),
    MetadataColumns.COMMIT_SNAPSHOT_ID.name(),
    MetadataColumns.FILE_PATH.name(),
    MetadataColumns.SPEC_ID.name())

  def isIcebergScan(scan: Scan): Boolean =
    scan.getClass.getName == SparkChangelogScanClassName ||
      AuronIcebergSourceUtil.getClassOfSparkBatchQueryScan.isInstance(scan)

  def addChangelogTaskFilter(exec: BatchScanExec, condition: SparkExpression): Unit = {
    val combined = exec.getTagValue(changelogTaskFilterTag) match {
      case Some(existing) => SparkAnd(existing, condition)
      case None => condition
    }
    exec.setTagValue(changelogTaskFilterTag, combined)
  }

  def isSupportedChangelogTaskFilter(expression: SparkExpression): Boolean = {
    expression match {
      case SparkAnd(left, right) =>
        isSupportedChangelogTaskFilter(left) && isSupportedChangelogTaskFilter(right)
      case EqualTo(attribute: AttributeReference, _: Literal) =>
        ChangelogMetadataColumnNames.contains(attribute.name)
      case EqualTo(_: Literal, attribute: AttributeReference) =>
        ChangelogMetadataColumnNames.contains(attribute.name)
      case In(attribute: AttributeReference, values) =>
        ChangelogMetadataColumnNames.contains(attribute.name) &&
        values.forall(_.isInstanceOf[Literal])
      case InSet(attribute: AttributeReference, _) =>
        ChangelogMetadataColumnNames.contains(attribute.name)
      case IsNotNull(attribute: AttributeReference) =>
        ChangelogMetadataColumnNames.contains(attribute.name)
      case _ =>
        changeOrdinalRange(expression).isDefined
    }
  }

  private def changeOrdinalRange(expression: SparkExpression): Option[Int => Boolean] = {
    def isOrdinal(attribute: AttributeReference): Boolean =
      attribute.name == MetadataColumns.CHANGE_ORDINAL.name() && attribute.dataType == IntegerType

    def compare(left: SparkExpression, right: SparkExpression)(
        op: (Int, Int) => Boolean): Option[Int => Boolean] = (left, right) match {
      case (attribute: AttributeReference, Literal(bound: Int, IntegerType))
          if isOrdinal(attribute) =>
        Some(ordinal => op(ordinal, bound))
      case (Literal(bound: Int, IntegerType), attribute: AttributeReference)
          if isOrdinal(attribute) =>
        Some(ordinal => op(bound, ordinal))
      case _ => None
    }

    expression match {
      case LessThan(left, right) => compare(left, right)(_ < _)
      case LessThanOrEqual(left, right) => compare(left, right)(_ <= _)
      case GreaterThan(left, right) => compare(left, right)(_ > _)
      case GreaterThanOrEqual(left, right) => compare(left, right)(_ >= _)
      case _ => None
    }
  }

  def fallbackReason(exec: BatchScanExec): Option[String] = {
    if (isIcebergScan(exec.scan)) {
      prePlanningFallbackReason(exec.scan).orElse(exec.getTagValue(scanFallbackReasonTag))
    } else {
      None
    }
  }

  private def prePlanningFallbackReason(scan: Scan): Option[String] = {
    val isChangelogScan = scan.getClass.getName == SparkChangelogScanClassName
    // shortcut: also exclude files with IDs until native scans can honor name mapping.
    if (AuronIcebergSourceUtil.hasNameMapping(scan.asInstanceOf[AnyRef])) {
      Some("Iceberg name mapping (schema.name-mapping.default) is not supported by native scans.")
    } else if (collectUnsupportedMetadataColumns(scan.readSchema, isChangelogScan).nonEmpty) {
      Some("Has per-row materialization (for example _pos).")
    } else {
      val unsupportedFields = collectUnsupportedDataTypeFields(scan.readSchema, isChangelogScan)
      if (unsupportedFields.nonEmpty) {
        Some(
          s"Unsupported Iceberg scan schema. Unsupported fields/types: " +
            s"${unsupportedFields.mkString(", ")}.")
      } else {
        None
      }
    }
  }

  def plan(exec: BatchScanExec, useRuntimeFilters: Boolean = false): Option[IcebergScanPlan] = {
    val runtimeFiltered = useRuntimeFilters && exec.runtimeFilters.nonEmpty
    val tag = if (runtimeFiltered) runtimeFilteredScanPlanTag else scanPlanTag
    exec.getTagValue(tag) match {
      case Some(cached) => cached
      case None =>
        if (!runtimeFiltered) {
          exec.unsetTagValue(scanFallbackReasonTag)
        }
        val planned = planUncached(exec, runtimeFiltered)
        exec.setTagValue(tag, planned)
        planned
    }
  }

  private def rejectScan(
      exec: BatchScanExec,
      useRuntimeFilters: Boolean,
      reason: String): Option[IcebergScanPlan] = {
    // A failed runtime replan uses the original native plan, not Spark's reader.
    if (!useRuntimeFilters) {
      exec.setTagValue(scanFallbackReasonTag, reason)
    }
    None
  }

  private def mixedFormatsReason(formats: Seq[FileFormat]): String = {
    val names = formats.map(_.name()).sorted.mkString(", ")
    s"Mixed Iceberg data file formats are not supported by native scans: $names."
  }

  // Native scans carry runtime filters explicitly, independent from the underlying BatchScanExec.
  // If they differ, rebuild the BatchScanExec before asking Spark for filtered partitions.
  def withRuntimeFilters(
      exec: BatchScanExec,
      runtimeFilters: Seq[SparkExpression]): BatchScanExec = {
    if (exec.runtimeFilters == runtimeFilters) {
      exec
    } else {
      val copied = Shims.get.copyBatchScanExecWithRuntimeFilters(exec, runtimeFilters)
      exec
        .getTagValue(changelogTaskFilterTag)
        .foreach(copied.setTagValue(changelogTaskFilterTag, _))
      copied
    }
  }

  private def planUncached(
      exec: BatchScanExec,
      useRuntimeFilters: Boolean): Option[IcebergScanPlan] = {
    val scan = exec.scan
    val scanClassName = scan.getClass.getName
    // Only handle Iceberg scans; other sources must stay on Spark's path.
    if (!isIcebergScan(scan) || prePlanningFallbackReason(scan).nonEmpty) {
      return None
    }

    if (scanClassName == SparkChangelogScanClassName) {
      return planChangelogScan(exec, scan, useRuntimeFilters)
    }

    planFileScan(exec, scan, scanClassName, useRuntimeFilters)
  }

  private def planFileScan(
      exec: BatchScanExec,
      scan: Scan,
      scanClassName: String,
      useRuntimeFilters: Boolean): Option[IcebergScanPlan] = {
    val readSchema = scan.readSchema
    val schemas = supportedSchemas(readSchema, isChangelogScan = false)
    if (schemas.isEmpty) {
      return None
    }
    val (fileSchema, partitionSchema) = schemas.get

    val (fieldIdsByName, renameOrDrop) =
      inspectFieldIdSupport(
        fileSchema,
        scan.asInstanceOf[AnyRef],
        AuronIcebergSourceUtil.expectedFieldIds,
        AuronIcebergSourceUtil.detectRenameOrDrop) match {
        case Some(fieldIdSupport) => fieldIdSupport
        case None => return None
      }

    val partitions = inputPartitions(exec, useRuntimeFilters)
    // Empty scan (e.g. empty table) should still build a plan to return no rows.
    if (partitions.isEmpty) {
      logWarning(s"Native Iceberg scan planned with empty partitions for $scanClassName.")
      return Some(
        IcebergScanPlan(
          Seq.empty,
          FileFormat.PARQUET,
          readSchema,
          fileSchema,
          partitionSchema,
          Seq.empty,
          fieldIdsByName))
    }

    val icebergPartitions = partitions.flatMap(icebergPartition)
    // All partitions must be Iceberg SparkInputPartition with file scan tasks; otherwise fallback.
    if (icebergPartitions.size != partitions.size) {
      return None
    }

    val rawTasks = icebergPartitions.flatMap(_.tasks)
    val fileTasks = rawTasks.collect { case task: FileScanTask => task }
    if (fileTasks.size != rawTasks.size) {
      return None
    }

    // Native scan does not apply delete files; only allow pure data files (COW).
    if (!fileTasks.forall(task => deletesEmpty(task.deletes()))) {
      return rejectScan(
        exec,
        useRuntimeFilters,
        "Iceberg delete files are not supported by native scans.")
    }

    // Native scan handles a single file format; mixed formats must fallback.
    val formats = fileTasks.map(_.file().format()).distinct
    if (formats.size > 1) {
      return rejectScan(exec, useRuntimeFilters, mixedFormatsReason(formats))
    }

    val format = formats.headOption.getOrElse(FileFormat.PARQUET)
    // ORC cannot match Iceberg columns by field-id yet, so any historical top-level
    // rename/drop may make older ORC files unsafe for native name/position matching.
    val supportedFormat =
      format == FileFormat.PARQUET ||
        (format == FileFormat.ORC && !renameOrDrop.topLevel)
    if (!supportedFormat) {
      return None
    }

    val pruningPredicates =
      collectPruningPredicates(scan.asInstanceOf[AnyRef], readSchema, format)
    val partitionType = AuronIcebergSourceUtil.expectedPartitionType(scan.asInstanceOf[AnyRef])
    val nativeTasks = fileTasks.map(task =>
      toNativeScanTask(task, partitionSchema, fieldIdsByName, partitionType.orNull))
    withIdentityPartitions(
      IcebergScanPlan(
        nativeTasks,
        format,
        readSchema,
        fileSchema,
        partitionSchema,
        pruningPredicates,
        fieldIdsByName),
      fileTasks)
  }

  private def planChangelogScan(
      exec: BatchScanExec,
      scan: Scan,
      useRuntimeFilters: Boolean): Option[IcebergScanPlan] = {
    val readSchema = scan.readSchema
    val schemas = supportedSchemas(readSchema, isChangelogScan = true)
    if (schemas.isEmpty) {
      return None
    }
    val (fileSchema, partitionSchema) = schemas.get

    val (fieldIdsByName, renameOrDrop) =
      inspectFieldIdSupport(
        fileSchema,
        scan.asInstanceOf[AnyRef],
        AuronIcebergSourceUtil.expectedFieldIdsForChangelogScan,
        AuronIcebergSourceUtil.detectRenameOrDropForChangelogScan) match {
        case Some(fieldIdSupport) => fieldIdSupport
        case None => return None
      }

    val partitions = inputPartitions(exec, useRuntimeFilters)
    if (partitions.isEmpty) {
      return Some(
        IcebergScanPlan(
          Seq.empty,
          FileFormat.PARQUET,
          readSchema,
          fileSchema,
          partitionSchema,
          Seq.empty,
          fieldIdsByName))
    }

    val icebergPartitions = partitions.flatMap(icebergPartition)
    if (icebergPartitions.size != partitions.size) {
      return None
    }

    val rawTasks = icebergPartitions.flatMap(_.tasks)
    val changelogTasks = rawTasks.collect { case task: ChangelogScanTask => task }
    if (changelogTasks.size != rawTasks.size) {
      return None
    }

    // Native changelog scan can read data-file rows directly for insert tasks and
    // full-data-file delete tasks. Row-level deletes still need Iceberg delete-file handling.
    val nativeChangelogTasks = changelogTasks.flatMap(toNativeChangelogDataFileTask)
    if (nativeChangelogTasks.size != changelogTasks.size) {
      return None
    }

    val filteredTasks = exec
      .getTagValue(changelogTaskFilterTag)
      .fold(nativeChangelogTasks)(filterChangelogTasks(nativeChangelogTasks, _, partitionSchema))

    val formats = filteredTasks.map(_.file.format()).distinct
    if (formats.size > 1) {
      return rejectScan(exec, useRuntimeFilters, mixedFormatsReason(formats))
    }

    val format = formats.headOption.getOrElse(FileFormat.PARQUET)
    // ORC cannot match Iceberg columns by field-id yet, so any historical top-level
    // rename/drop may make older ORC files unsafe for native name/position matching.
    val supportedFormat =
      format == FileFormat.PARQUET ||
        (format == FileFormat.ORC && !renameOrDrop.topLevel)
    if (!supportedFormat) {
      return None
    }

    val pruningPredicates =
      collectPruningPredicates(scan.asInstanceOf[AnyRef], readSchema, format)
    val nativeTasks = filteredTasks.map(task => toNativeScanTask(task, partitionSchema))
    withIdentityPartitions(
      IcebergScanPlan(
        nativeTasks,
        format,
        readSchema,
        fileSchema,
        partitionSchema,
        pruningPredicates,
        fieldIdsByName),
      filteredTasks.map(_.changelogTask))
  }

  private def inspectFieldIdSupport(
      fileSchema: StructType,
      scan: AnyRef,
      expectedFieldIds: AnyRef => Map[String, Int],
      detectRenameOrDrop: AnyRef => AuronIcebergSourceUtil.RenameOrDrop)
      : Option[(Map[String, Int], AuronIcebergSourceUtil.RenameOrDrop)] = {
    val scanClassName = scan.getClass.getName
    val fieldIdsByName =
      try {
        expectedFieldIds(scan)
      } catch {
        case NonFatal(t) =>
          logWarning(s"Failed to inspect Iceberg field ids for $scanClassName.", t)
          return None
      }

    val renameOrDrop =
      try {
        detectRenameOrDrop(scan)
      } catch {
        case NonFatal(t) =>
          logWarning(s"Failed to inspect Iceberg schema history for $scanClassName.", t)
          return None
      }
    // Iceberg's required schema includes columns used only by filters.
    // shortcut: keep complex projections on Spark until nested field-ID resolution is supported.
    assert(
      !renameOrDrop.nested || fileSchema.fields.forall(_.dataType.isInstanceOf[AtomicType]),
      "Nested Iceberg rename or drop is not supported for complex projections.")

    val missingFieldIds =
      fileSchema.fields.filterNot(field => fieldIdsByName.contains(field.name)).map(_.name)
    assert(
      missingFieldIds.isEmpty,
      s"Missing Iceberg field ids for columns: ${missingFieldIds.mkString(", ")}")

    Some((fieldIdsByName, renameOrDrop))
  }

  private def supportedSchemas(
      readSchema: StructType,
      isChangelogScan: Boolean): Option[(StructType, StructType)] = {
    val unsupportedMetadataColumns =
      collectUnsupportedMetadataColumns(readSchema, isChangelogScan)
    // Supported metadata columns are materialized via per-file/per-task constant values rather
    // than read from the Iceberg data file payload. Metadata columns that require per-row
    // materialization (for example _pos) still fallback.
    if (unsupportedMetadataColumns.nonEmpty) {
      return None
    }

    val fileSchema =
      StructType(readSchema.fields.filterNot(isSupportedMetadataColumn(_, isChangelogScan)))
    val partitionSchema =
      StructType(readSchema.fields.filter(isSupportedMetadataColumn(_, isChangelogScan)))

    if (!fileSchema.fields.forall(field => NativeConverters.isTypeSupported(field.dataType))) {
      return None
    }

    if (!partitionSchema.fields.forall(field =>
        NativeConverters.isTypeSupported(field.dataType))) {
      return None
    }

    Some(fileSchema -> partitionSchema)
  }

  private def collectUnsupportedMetadataColumns(
      schema: StructType,
      isChangelogScan: Boolean): Seq[String] =
    schema.fields.collect {
      case field
          if isIcebergMetadataColumn(field.name, isChangelogScan) &&
            !isSupportedMetadataColumn(field, isChangelogScan) =>
        field.name
    }

  private def collectUnsupportedDataTypeFields(
      schema: StructType,
      isChangelogScan: Boolean): Seq[String] =
    schema.fields
      .filterNot(field =>
        isIcebergMetadataColumn(field.name, isChangelogScan) &&
          !isSupportedMetadataColumn(field, isChangelogScan))
      .filterNot(field => NativeConverters.isTypeSupported(field.dataType))
      .map(field => s"${field.name}: ${field.dataType.catalogString}")

  private def isIcebergMetadataColumn(name: String, isChangelogScan: Boolean): Boolean =
    MetadataColumns.isMetadataColumn(name) ||
      (isChangelogScan && ChangelogMetadataColumnNames.contains(name))

  private def isSupportedMetadataColumn(
      field: org.apache.spark.sql.types.StructField,
      isChangelogScan: Boolean): Boolean =
    field.name == MetadataColumns.FILE_PATH.name() ||
      field.name == MetadataColumns.SPEC_ID.name() ||
      (!isChangelogScan && field.name == MetadataColumns.PARTITION_COLUMN_NAME) ||
      (isChangelogScan && ChangelogMetadataColumnNames.contains(field.name))

  private def deletesEmpty(deletes: java.util.List[_]): Boolean =
    deletes == null || deletes.isEmpty

  private def inputPartitions(
      exec: BatchScanExec,
      useRuntimeFilters: Boolean): Seq[InputPartition] = {
    if (useRuntimeFilters) {
      runtimeFilteredPartitions(exec) match {
        case Some(partitions) => return partitions
        case None =>
      }
    }

    // Prefer DataSource V2 batch API; if not available, fallback to exec methods via reflection.
    val fromBatch =
      try {
        val batch = exec.scan.toBatch
        if (batch != null) {
          batch.planInputPartitions().toSeq
        } else {
          Seq.empty
        }
      } catch {
        case t: Throwable =>
          logWarning(
            s"Failed to plan input partitions via DataSource V2 batch API for " +
              s"${exec.getClass.getName}; falling back to reflective methods.",
            t)
          Seq.empty
      }
    if (fromBatch.nonEmpty) {
      return fromBatch
    }

    // Some Spark versions expose partitions through inputPartitions/partitions methods on BatchScanExec.
    val methods = exec.getClass.getMethods
    val inputPartitionsMethod = methods.find(_.getName == "inputPartitions")
    val partitionsMethod = methods.find(_.getName == "partitions")

    try {
      val raw = inputPartitionsMethod
        .orElse(partitionsMethod)
        .map(_.invoke(exec))
        .getOrElse(Seq.empty)

      // Normalize to Seq[InputPartition], flattening nested Seq if needed.
      raw match {
        case seq: scala.collection.Seq[_]
            if seq.nonEmpty &&
              seq.head.isInstanceOf[scala.collection.Seq[_]] =>
          seq
            .asInstanceOf[scala.collection.Seq[scala.collection.Seq[InputPartition]]]
            .flatten
            .toSeq
        case seq: scala.collection.Seq[_] =>
          seq.asInstanceOf[scala.collection.Seq[InputPartition]].toSeq
        case _ =>
          Seq.empty
      }
    } catch {
      case NonFatal(t) =>
        logWarning(
          s"Failed to obtain input partitions via reflection for ${exec.getClass.getName}.",
          t)
        Seq.empty
    }
  }

  private def runtimeFilteredPartitions(exec: BatchScanExec): Option[Seq[InputPartition]] = {
    if (exec.runtimeFilters.isEmpty) {
      return None
    }

    exec.prepare()
    try {
      MethodUtils.invokeMethod(exec, true, "waitForSubqueries")
    } catch {
      case e: InvocationTargetException if e.getCause != null =>
        throw e.getCause
      case e: InvocationTargetException =>
        throw e
      case NonFatal(t) =>
        logDebug(
          s"Runtime-filter hook waitForSubqueries is unavailable on ${exec.getClass.getName}.",
          t)
        return None
    }

    val partitions =
      try {
        MethodUtils.invokeMethod(exec, true, "filteredPartitions")
      } catch {
        case e: InvocationTargetException if e.getCause != null =>
          throw e.getCause
        case e: InvocationTargetException =>
          throw e
        case NonFatal(t) =>
          logDebug(
            s"Runtime-filter hook filteredPartitions is unavailable on ${exec.getClass.getName}.",
            t)
          return None
      }
    partitions match {
      case seq: scala.collection.Seq[_] =>
        Some(flattenPartitions(seq))
      case _ =>
        None
    }
  }

  private def flattenPartitions(seq: scala.collection.Seq[_]): Seq[InputPartition] = {
    seq.flatMap {
      case partition: InputPartition =>
        Seq(partition)
      case nested: scala.collection.Seq[_] =>
        flattenPartitions(nested)
      case _ =>
        Seq.empty
    }.toSeq
  }

  private case class IcebergPartitionView(tasks: Seq[ScanTask])

  private case class NativeChangelogDataFileTask(
      file: DataFile,
      start: Long,
      length: Long,
      changelogTask: ChangelogScanTask with ContentScanTask[DataFile])

  private def icebergPartition(partition: InputPartition): Option[IcebergPartitionView] = {
    val className = partition.getClass.getName
    // Only accept Iceberg SparkInputPartition to access task groups.
    if (!AuronIcebergSourceUtil.getClassOfSparkInputPartition().isInstance(partition)) {
      return None
    }

    try {
      // SparkInputPartition is package-private; use reflection to read its task group.
      val taskGroupField = partition.getClass.getDeclaredField("taskGroup")
      taskGroupField.setAccessible(true)
      val taskGroup = taskGroupField.get(partition)

      // Extract the Iceberg scan tasks. The caller decides which concrete task type is supported.
      val tasksMethod = taskGroup.getClass.getDeclaredMethod("tasks")
      tasksMethod.setAccessible(true)
      val tasks = tasksMethod.invoke(taskGroup).asInstanceOf[java.util.Collection[_]].asScala
      val icebergTasks = tasks.collect { case task: ScanTask => task }.toSeq

      if (icebergTasks.size != tasks.size) {
        return None
      }

      Some(IcebergPartitionView(icebergTasks))
    } catch {
      case NonFatal(t) =>
        logDebug(s"Failed to read Iceberg SparkInputPartition via reflection for $className.", t)
        None
    }
  }

  private def toNativeChangelogDataFileTask(
      task: ChangelogScanTask): Option[NativeChangelogDataFileTask] = {
    task match {
      case added: AddedRowsScanTask
          if added.operation() == ChangelogOperation.INSERT &&
            deletesEmpty(added.deletes()) =>
        Some(NativeChangelogDataFileTask(added.file(), added.start(), added.length(), added))
      case deleted: DeletedDataFileScanTask if deletesEmpty(deleted.existingDeletes()) =>
        Some(
          NativeChangelogDataFileTask(deleted.file(), deleted.start(), deleted.length(), deleted))
      case _ =>
        None
    }
  }

  private type ChangelogMetadataPredicate = Seq[Any] => Boolean

  private def filterChangelogTasks(
      tasks: Seq[NativeChangelogDataFileTask],
      condition: SparkExpression,
      partitionSchema: StructType): Seq[NativeChangelogDataFileTask] = {
    changelogTaskPredicate(condition, partitionSchema)
      .map(predicate =>
        tasks.filter { task =>
          val values = metadataPartitionValues(
            task.file.location(),
            task.file.specId(),
            Some(task.changelogTask),
            partitionSchema)
          predicate(values)
        })
      .getOrElse(tasks)
  }

  private def changelogTaskPredicate(
      expression: SparkExpression,
      partitionSchema: StructType): Option[ChangelogMetadataPredicate] = {
    expression match {
      case SparkAnd(left, right) =>
        for {
          leftPredicate <- changelogTaskPredicate(left, partitionSchema)
          rightPredicate <- changelogTaskPredicate(right, partitionSchema)
        } yield task => leftPredicate(task) && rightPredicate(task)
      case EqualTo(attribute: AttributeReference, literal: Literal) =>
        changelogMetadataPredicate(attribute.name, Seq(literal.value), partitionSchema)
      case EqualTo(literal: Literal, attribute: AttributeReference) =>
        changelogMetadataPredicate(attribute.name, Seq(literal.value), partitionSchema)
      case In(attribute: AttributeReference, values) if values.forall(_.isInstanceOf[Literal]) =>
        changelogMetadataPredicate(
          attribute.name,
          values.map(_.asInstanceOf[Literal].value),
          partitionSchema)
      case InSet(attribute: AttributeReference, values) =>
        changelogMetadataPredicate(attribute.name, values.toSeq, partitionSchema)
      case IsNotNull(attribute: AttributeReference)
          if ChangelogMetadataColumnNames.contains(attribute.name) &&
            partitionSchema.fieldNames.contains(attribute.name) =>
        Some(_ => true)
      case _ =>
        changeOrdinalRange(expression).flatMap { matches =>
          val index = partitionSchema.fieldNames.indexOf(MetadataColumns.CHANGE_ORDINAL.name())
          if (index < 0) None else Some(values => matches(values(index).asInstanceOf[Int]))
        }
    }
  }

  private def changelogMetadataPredicate(
      columnName: String,
      values: Seq[Any],
      partitionSchema: StructType): Option[ChangelogMetadataPredicate] = {
    if (!ChangelogMetadataColumnNames.contains(columnName)) {
      return None
    }

    val index = partitionSchema.fieldNames.indexOf(columnName)
    if (index < 0) {
      None
    } else {
      val normalizedValues = values.map(normalizeChangelogMetadataValue).toSet
      Some(taskValues => normalizedValues.contains(taskValues(index)))
    }
  }

  private def normalizeChangelogMetadataValue(value: Any): Any = value match {
    case text: org.apache.spark.unsafe.types.UTF8String => text.toString
    case other => other
  }

  private def withIdentityPartitions(
      plan: IcebergScanPlan,
      tasks: Seq[ContentScanTask[DataFile]]): Option[IcebergScanPlan] = {
    val identityIds = tasks.map(_.spec().identitySourceIds().asScala.map(_.toInt).toSet)
    val requestedIds = plan.fileSchema.fields.map(field => plan.fieldIdsByName(field.name)).toSet
    val allIdentityIds = identityIds.flatten.toSet.intersect(requestedIds)
    if (allIdentityIds.isEmpty) {
      return Some(plan)
    }
    // A single native scan schema cannot mix per-file constants and data columns.
    // Fall back when partition evolution leaves a requested column non-identity in some tasks.
    if (identityIds.exists(ids => !allIdentityIds.subsetOf(ids))) {
      return None
    }
    val (identityFields, dataFields) = plan.fileSchema.fields.partition(field =>
      allIdentityIds.contains(plan.fieldIdsByName(field.name)))
    val fileSchema = StructType(dataFields)
    val nativeTasks = plan.scanTasks.zip(tasks).map { case (nativeTask, task) =>
      val constants = PartitionUtil.constantsMap(task, SparkUtil.internalToSpark(_, _))
      val values = identityFields.map { field =>
        // Literal.create expects external Spark values, including dates and decimals.
        CatalystTypeConverters.convertToScala(
          constants.get(plan.fieldIdsByName(field.name)),
          field.dataType)
      }
      nativeTask.copy(partitionValues = values.toSeq ++ nativeTask.partitionValues)
    }
    Some(
      plan.copy(
        scanTasks = nativeTasks,
        fileSchema = fileSchema,
        partitionSchema = StructType(identityFields ++ plan.partitionSchema.fields)))
  }

  private def toNativeScanTask(
      task: FileScanTask,
      partitionSchema: StructType,
      fieldIdsByName: Map[String, Int],
      partitionType: Types.StructType): IcebergNativeScanTask = {
    val file = task.file()
    lazy val constants =
      PartitionUtil.constantsMap(task, partitionType, SparkUtil.internalToSpark(_, _))
    val values = partitionSchema.fields.map { field =>
      CatalystTypeConverters.convertToScala(
        constants.get(fieldIdsByName(field.name)),
        field.dataType)
    }
    IcebergNativeScanTask(
      file.location(),
      task.start(),
      task.length(),
      file.fileSizeInBytes(),
      values.toSeq)
  }

  private def toNativeScanTask(
      task: NativeChangelogDataFileTask,
      partitionSchema: StructType): IcebergNativeScanTask = {
    IcebergNativeScanTask(
      task.file.location(),
      task.start,
      task.length,
      task.file.fileSizeInBytes(),
      metadataPartitionValues(
        task.file.location(),
        task.file.specId(),
        Some(task.changelogTask),
        partitionSchema))
  }

  private def metadataPartitionValues(
      filePath: String,
      specId: Int,
      changelogTask: Option[ChangelogScanTask],
      partitionSchema: StructType): Seq[Any] = {
    def requiredChangelogTask(columnName: String): ChangelogScanTask =
      changelogTask.getOrElse {
        throw new IllegalStateException(
          s"Iceberg changelog metadata column requires a changelog scan task: $columnName")
      }

    partitionSchema.fields.map { field =>
      field.name match {
        case name if name == MetadataColumns.FILE_PATH.name() =>
          filePath
        case name if name == MetadataColumns.SPEC_ID.name() =>
          specId
        case name if name == MetadataColumns.CHANGE_TYPE.name() =>
          requiredChangelogTask(name).operation().name()
        case name if name == MetadataColumns.CHANGE_ORDINAL.name() =>
          requiredChangelogTask(name).changeOrdinal()
        case name if name == MetadataColumns.COMMIT_SNAPSHOT_ID.name() =>
          requiredChangelogTask(name).commitSnapshotId()
        case name =>
          throw new IllegalStateException(
            s"unsupported Iceberg metadata column in native scan: $name")
      }
    }
  }

  private def collectPruningPredicates(
      scan: AnyRef,
      readSchema: StructType,
      format: FileFormat): Seq[pb.PhysicalExprNode] = {
    scanFilterExpressions(scan).flatMap { expr =>
      convertIcebergFilterExpression(expr, readSchema, format) match {
        case Some(converted) =>
          Some(NativeConverters.convertScanPruningExpr(converted))
        case None =>
          logDebug(s"Skip unsupported Iceberg pruning expression: $expr")
          None
      }
    }
  }

  private def scanFilterExpressions(scan: AnyRef): Seq[IcebergExpression] = {
    invokeDeclaredMethod(scan, "filterExpressions") match {
      case Some(values: java.util.Collection[_]) =>
        values.asScala.collect { case expr: IcebergExpression => expr }.toSeq
      case Some(values: Seq[_]) =>
        values.collect { case expr: IcebergExpression => expr }
      case _ =>
        Seq.empty
    }
  }

  private def invokeDeclaredMethod(target: AnyRef, methodName: String): Option[Any] = {
    try {
      var cls: Class[_] = target.getClass
      while (cls != null) {
        cls.getDeclaredMethods.find(_.getName == methodName) match {
          case Some(method) =>
            method.setAccessible(true)
            return Some(method.invoke(target))
          case None =>
            cls = cls.getSuperclass
        }
      }
      None
    } catch {
      case NonFatal(t) =>
        logDebug(s"Failed to invoke $methodName on ${target.getClass.getName}.", t)
        None
    }
  }

  private[iceberg] def convertIcebergFilterExpression(
      expr: IcebergExpression,
      readSchema: StructType,
      format: FileFormat): Option[SparkExpression] = {
    val converted = expr match {
      case and: IcebergAnd =>
        for {
          left <- convertIcebergFilterExpression(and.left(), readSchema, format)
          right <- convertIcebergFilterExpression(and.right(), readSchema, format)
        } yield SparkAnd(left, right)
      case or: IcebergOr =>
        for {
          left <- convertIcebergFilterExpression(or.left(), readSchema, format)
          right <- convertIcebergFilterExpression(or.right(), readSchema, format)
        } yield SparkOr(left, right)
      case not: IcebergNot =>
        convertIcebergFilterExpression(not.child(), readSchema, format)
          .filterNot(containsDecimalLiteral)
          .map(SparkNot)
      case predicate: UnboundPredicate[_] =>
        convertUnboundPredicate(predicate, readSchema)
      case predicate: BoundPredicate[_] =>
        convertBoundPredicate(predicate, readSchema)
      case _ =>
        expr.op() match {
          case org.apache.iceberg.expressions.Expression.Operation.TRUE =>
            Some(Literal(true))
          case org.apache.iceberg.expressions.Expression.Operation.FALSE =>
            Some(Literal(false))
          case _ =>
            None
        }
    }
    converted.filter(expr => format == FileFormat.PARQUET || !containsDecimalLiteral(expr))
  }

  private def containsDecimalLiteral(expr: SparkExpression): Boolean =
    expr.exists {
      case literal: Literal => literal.dataType.isInstanceOf[DecimalType]
      case _ => false
    }

  private def convertUnboundPredicate(
      predicate: UnboundPredicate[_],
      readSchema: StructType): Option[SparkExpression] = {
    findField(predicate.ref().name(), readSchema).flatMap { field =>
      val attr = toAttribute(field)
      val op = predicate.op()

      op match {
        case org.apache.iceberg.expressions.Expression.Operation.IS_NULL =>
          Some(IsNull(attr))
        case org.apache.iceberg.expressions.Expression.Operation.NOT_NULL =>
          Some(IsNotNull(attr))
        case org.apache.iceberg.expressions.Expression.Operation.IS_NAN =>
          Some(IsNaN(attr))
        case org.apache.iceberg.expressions.Expression.Operation.NOT_NAN =>
          Some(SparkNot(IsNaN(attr)))
        case org.apache.iceberg.expressions.Expression.Operation.IN =>
          convertInPredicate(
            attr,
            field.dataType,
            predicate.literals().asScala.map(_.value()).toSeq)
        case org.apache.iceberg.expressions.Expression.Operation.NOT_IN =>
          convertInPredicate(
            attr,
            field.dataType,
            predicate.literals().asScala.map(_.value()).toSeq).map(SparkNot)
        case _ =>
          convertBinaryPredicate(attr, field.dataType, op, predicate.literal().value())
      }
    }
  }

  private def convertBoundPredicate(
      predicate: BoundPredicate[_],
      readSchema: StructType): Option[SparkExpression] = {
    findField(predicate.ref().name(), readSchema).flatMap { field =>
      val attr = toAttribute(field)
      val op = predicate.op()

      if (predicate.isUnaryPredicate()) {
        op match {
          case org.apache.iceberg.expressions.Expression.Operation.IS_NULL =>
            Some(IsNull(attr))
          case org.apache.iceberg.expressions.Expression.Operation.NOT_NULL =>
            Some(IsNotNull(attr))
          case org.apache.iceberg.expressions.Expression.Operation.IS_NAN =>
            Some(IsNaN(attr))
          case org.apache.iceberg.expressions.Expression.Operation.NOT_NAN =>
            Some(SparkNot(IsNaN(attr)))
          case _ =>
            None
        }
      } else if (predicate.isLiteralPredicate()) {
        val literalValue = predicate.asLiteralPredicate().literal().value()
        op match {
          case _ =>
            convertBinaryPredicate(attr, field.dataType, op, literalValue)
        }
      } else if (predicate.isSetPredicate()) {
        val values = predicate.asSetPredicate().literalSet().asScala.toSeq
        op match {
          case org.apache.iceberg.expressions.Expression.Operation.IN =>
            convertInPredicate(attr, field.dataType, values)
          case org.apache.iceberg.expressions.Expression.Operation.NOT_IN =>
            convertInPredicate(attr, field.dataType, values).map(SparkNot)
          case _ =>
            None
        }
      } else {
        None
      }
    }
  }

  private def convertBinaryPredicate(
      attr: AttributeReference,
      dataType: DataType,
      op: org.apache.iceberg.expressions.Expression.Operation,
      literalValue: Any): Option[SparkExpression] = {
    if (op == org.apache.iceberg.expressions.Expression.Operation.STARTS_WITH) {
      if (dataType == StringType) {
        return toLiteral(literalValue, StringType)
          .filter(_.value != null)
          .map(StartsWith(attr, _))
      }
      return None
    }

    val supported = dataType match {
      case decimal: DecimalType =>
        DecimalType.is64BitDecimalType(decimal) &&
        op != org.apache.iceberg.expressions.Expression.Operation.NOT_EQ
      case _ => supportsScanPruningLiteralType(dataType)
    }
    if (!supported) {
      return None
    }
    toLiteral(literalValue, dataType).flatMap { literal =>
      op match {
        case org.apache.iceberg.expressions.Expression.Operation.EQ
            if dataType.isInstanceOf[DecimalType] =>
          // shortcut: use min/max equality until decimal dictionary/Bloom pruning is safe (#2591/#2595).
          Some(SparkAnd(GreaterThanOrEqual(attr, literal), LessThanOrEqual(attr, literal)))
        case org.apache.iceberg.expressions.Expression.Operation.EQ =>
          Some(EqualTo(attr, literal))
        case org.apache.iceberg.expressions.Expression.Operation.NOT_EQ =>
          Some(SparkNot(EqualTo(attr, literal)))
        case org.apache.iceberg.expressions.Expression.Operation.LT =>
          Some(LessThan(attr, literal))
        case org.apache.iceberg.expressions.Expression.Operation.LT_EQ =>
          Some(LessThanOrEqual(attr, literal))
        case org.apache.iceberg.expressions.Expression.Operation.GT =>
          Some(GreaterThan(attr, literal))
        case org.apache.iceberg.expressions.Expression.Operation.GT_EQ =>
          Some(GreaterThanOrEqual(attr, literal))
        case _ =>
          None
      }
    }
  }

  private def convertInPredicate(
      attr: AttributeReference,
      dataType: DataType,
      values: Seq[Any]): Option[SparkExpression] = {
    if (!supportsScanPruningLiteralType(dataType)) {
      return None
    }
    val literals = values.map(toLiteral(_, dataType))
    if (literals.forall(_.nonEmpty)) {
      Some(In(attr, literals.flatten))
    } else {
      None
    }
  }

  private def supportsScanPruningLiteralType(dataType: DataType): Boolean = {
    dataType match {
      case StringType | BinaryType => false
      case _: DecimalType => false
      case _ => true
    }
  }

  private def toLiteral(value: Any, dataType: DataType): Option[Literal] = {
    if (value == null) {
      return Some(Literal.create(null, dataType))
    }
    dataType match {
      case decimal: DecimalType if DecimalType.is64BitDecimalType(decimal) =>
        value match {
          case number: java.math.BigDecimal =>
            try {
              val exact = number.setScale(decimal.scale, RoundingMode.UNNECESSARY)
              if (exact.precision() <= decimal.precision) {
                Some(Literal(Decimal(exact, decimal.precision, decimal.scale), decimal))
              } else {
                None
              }
            } catch {
              case _: ArithmeticException => None
            }
          case _ => None
        }
      case _: DecimalType =>
        None
      case BinaryType =>
        value match {
          case bytes: Array[Byte] =>
            Some(Literal(bytes, BinaryType))
          case byteBuffer: java.nio.ByteBuffer =>
            val duplicated = byteBuffer.duplicate()
            val bytes = new Array[Byte](duplicated.remaining())
            duplicated.get(bytes)
            Some(Literal(bytes, BinaryType))
          case _ =>
            None
        }
      case StringType =>
        Some(Literal.create(value.toString, StringType))
      case _ =>
        Some(Literal.create(value, dataType))
    }
  }

  private def toAttribute(field: StructField): AttributeReference =
    AttributeReference(field.name, field.dataType, nullable = true)()

  private def findField(name: String, readSchema: StructType): Option[StructField] = {
    val resolver = SQLConf.get.resolver
    readSchema.fields.find(field => resolver(field.name, name))
  }
}
