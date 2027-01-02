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
package org.apache.spark.sql.execution.auron.plan

import java.net.URI
import java.security.PrivilegedExceptionAction
import java.util.Locale
import java.util.UUID

import scala.collection.JavaConverters._

import org.apache.hadoop.fs.FileSystem
import org.apache.iceberg.FileFormat
import org.apache.iceberg.spark.source.AuronIcebergSourceUtil
import org.apache.spark.Partition
import org.apache.spark.TaskContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.auron.{EmptyNativeRDD, NativeConverters, NativeHelper, NativeRDD, NativeSupports, Shims}
import org.apache.spark.sql.auron.iceberg.{IcebergNativeScanTask, IcebergScanPlan, IcebergScanSupport}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, GenericInternalRow, Literal}
import org.apache.spark.sql.catalyst.plans.physical.SinglePartition
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.datasources.{FilePartition, PartitionedFile}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.SerializableConfiguration

import org.apache.auron.{protobuf => pb}
import org.apache.auron.jni.JniBridge
import org.apache.auron.metric.SparkMetricNode

case class NativeIcebergTableScanExec(
    basedScan: BatchScanExec,
    staticPlan: IcebergScanPlan,
    runtimeFilters: Seq[Expression])
    extends LeafExecNode
    with NativeSupports
    with Logging {

  // Spark 4 AQE needs this link when recreating result stages for repeated actions.
  Shims.get.setLogicalLink(this, basedScan)

  override lazy val metrics: Map[String, SQLMetric] =
    NativeHelper.getNativeFileScanMetrics(sparkContext) ++ Seq(
      "numPartitions" -> SQLMetrics.createMetric(sparkContext, "Native.partitions_read"),
      "numFiles" -> SQLMetrics.createMetric(sparkContext, "Native.files_read"),
      "plannedScanRangeBytes" -> SQLMetrics.createSizeMetric(
        sparkContext,
        "Native.planned_scan_range_bytes"))

  override val output = basedScan.output
  override val outputPartitioning = basedScan.outputPartitioning

  private lazy val plan: IcebergScanPlan = {
    if (runtimeFilters.nonEmpty) {
      val runtimeFilteredScan = IcebergScanSupport.withRuntimeFilters(basedScan, runtimeFilters)
      IcebergScanSupport.plan(runtimeFilteredScan, useRuntimeFilters = true) match {
        case Some(runtimeFilteredPlan) =>
          runtimeFilteredPlan
        case None =>
          logWarning(
            "Runtime-filtered Iceberg scan planning was unavailable; " +
              "falling back to the unfiltered Iceberg scan plan.")
          staticPlan
      }
    } else {
      staticPlan
    }
  }

  private lazy val fileSchema: StructType = plan.fileSchema
  private lazy val partitionSchema: StructType = plan.partitionSchema
  private lazy val projectableSchema: StructType =
    StructType(fileSchema.fields ++ partitionSchema.fields)
  private lazy val scanTasks: Seq[IcebergNativeScanTask] = plan.scanTasks
  private lazy val pruningPredicates: Seq[pb.PhysicalExprNode] = plan.pruningPredicates

  @transient private var plannedMetrics = Seq.empty[(SQLMetric, Long)]

  private lazy val partitions: Array[FilePartition] = {
    val filePartitions = buildFilePartitions()
    plannedMetrics = scanMetrics(filePartitions)
    postDriverMetrics()
    filePartitions
  }
  private lazy val fileSizes: Map[String, Long] = buildFileSizes()

  private lazy val nativeFileSchema: pb.Schema =
    NativeConverters.convertSchema(fileSchema, plan.fieldIdsByName)
  private lazy val nativePartitionSchema: pb.Schema =
    NativeConverters.convertSchema(partitionSchema)

  private lazy val caseSensitive: Boolean = SQLConf.get.caseSensitiveAnalysis

  private lazy val fieldIndexByName: Map[String, Int] = {
    if (caseSensitive) {
      projectableSchema.fieldNames.zipWithIndex.toMap
    } else {
      projectableSchema.fieldNames.map(_.toLowerCase(Locale.ROOT)).zipWithIndex.toMap
    }
  }

  private def fieldIndexFor(name: String): Int = {
    if (caseSensitive) {
      fieldIndexByName.getOrElse(name, projectableSchema.fieldIndex(name))
    } else {
      fieldIndexByName.getOrElse(
        name.toLowerCase(Locale.ROOT),
        projectableSchema.fieldIndex(name))
    }
  }

  private lazy val projection: Seq[Integer] =
    output.map(attr => Integer.valueOf(fieldIndexFor(attr.name)))

  private lazy val nativeFileGroups: FilePartition => pb.FileGroup = (partition: FilePartition) =>
    {
      val nativePartitionedFile = (file: PartitionedFile) => {
        val filePath = file.filePath.toString
        val size = fileSizes.getOrElse(filePath, file.length)
        pb.PartitionedFile
          .newBuilder()
          .setPath(filePath)
          .setSize(size)
          .setLastModifiedNs(0)
          .addAllPartitionValues(metadataPartitionValues(file).asJava)
          .setRange(
            pb.FileRange
              .newBuilder()
              .setStart(file.start)
              .setEnd(file.start + file.length)
              .build())
          .build()
      }
      pb.FileGroup
        .newBuilder()
        .addAllFiles(partition.files.map(nativePartitionedFile).toList.asJava)
        .build()
    }

  private def metadataPartitionValues(file: PartitionedFile): Seq[pb.ScalarValue] =
    partitionSchema.fields.zipWithIndex.map { case (field, index) =>
      NativeConverters
        .convertExpr(Literal(file.partitionValues.get(index, field.dataType), field.dataType))
        .getLiteral
    }

  override def doExecuteNative(): NativeRDD = {
    if (partitions.isEmpty) {
      return new EmptyNativeRDD(sparkContext)
    }

    val nativeMetrics = SparkMetricNode(
      metrics,
      Nil,
      Some({
        case ("bytes_scanned", v) =>
          val inputMetric = TaskContext.get.taskMetrics().inputMetrics
          inputMetric.incBytesRead(v)
        case ("output_rows", v) =>
          val inputMetric = TaskContext.get.taskMetrics().inputMetrics
          inputMetric.incRecordsRead(v)
        case _ =>
      }))

    val fileFormat = plan.fileFormat
    val broadcastedHadoopConf = this.broadcastedHadoopConf
    val numPartitions = partitions.length

    // Build per-partition native scan plans and execute them via NativeRDD.
    new NativeRDD(
      sparkContext,
      nativeMetrics,
      partitions.asInstanceOf[Array[Partition]],
      None,
      Nil,
      rddShuffleReadFull = true,
      (partition, _) => {
        // Register the Hadoop conf for native readers via a per-task resource id.
        val resourceId = s"NativeIcebergTableScan:${UUID.randomUUID().toString}"
        putJniBridgeResource(resourceId, broadcastedHadoopConf)

        // Convert Spark FilePartition to native FileGroup.
        val nativeFileGroup = nativeFileGroups(partition.asInstanceOf[FilePartition])
        val nativeFileScanConf = pb.FileScanExecConf
          .newBuilder()
          .setNumPartitions(numPartitions)
          .setPartitionIndex(partition.index)
          .setStatistics(pb.Statistics.getDefaultInstance)
          .setSchema(nativeFileSchema)
          .setFileGroup(nativeFileGroup)
          .addAllProjection(projection.asJava)
          .setPartitionSchema(nativePartitionSchema)
          .build()

        // Choose a native scan node based on file format.
        if (fileFormat == FileFormat.ORC) {
          val nativeOrcScanExecBuilder = pb.OrcScanExecNode
            .newBuilder()
            .setBaseConf(nativeFileScanConf)
            .setFsResourceId(resourceId)
            .addAllPruningPredicates(pruningPredicates.asJava)

          pb.PhysicalPlanNode
            .newBuilder()
            .setOrcScan(nativeOrcScanExecBuilder.build())
            .build()
        } else {
          val nativeParquetScanExecBuilder = pb.ParquetScanExecNode
            .newBuilder()
            .setBaseConf(nativeFileScanConf)
            .setFsResourceId(resourceId)
            .addAllPruningPredicates(pruningPredicates.asJava)

          pb.PhysicalPlanNode
            .newBuilder()
            .setParquetScan(nativeParquetScanExecBuilder.build())
            .build()
        }
      },
      friendlyName = "NativeRDD.IcebergScan")
  }

  override val nodeName: String = "NativeIcebergTableScan"

  override def simpleString(maxFields: Int): String = {
    val runtimeFiltersString =
      if (runtimeFilters.nonEmpty) {
        s", runtimeFilters=${runtimeFilters.mkString("[", ", ", "]")}"
      } else {
        ""
      }
    s"$nodeName (${basedScan.simpleString(maxFields)}$runtimeFiltersString)"
  }

  override def verboseStringWithOperatorId(): String = {
    s"""
       |$formattedNodeName
       |Output: ${output.mkString("[", ", ", "]")}
       |${basedScan.scan.description()}
       |RuntimeFilters: ${runtimeFilters.mkString("[", ", ", "]")}
       |""".stripMargin
  }

  // Canonicalize with the native scan's runtime filters.
  override protected def doCanonicalize(): SparkPlan =
    IcebergScanSupport.withRuntimeFilters(basedScan, runtimeFilters).canonicalized

  private def buildFileSizes(): Map[String, Long] = {
    // Map file path to full file size; tasks may split a file into multiple ranges.
    scanTasks
      .map(task => task.location -> task.fileSizeInBytes)
      .groupBy(_._1)
      .map { case (location, files) => location -> files.head._2 }
  }

  private def scanMetrics(filePartitions: Array[FilePartition]): Seq[(SQLMetric, Long)] = {
    // Count planned snapshot files, while preserving changelog event/range counting.
    val numFiles =
      if (AuronIcebergSourceUtil.getClassOfSparkBatchQueryScan.isInstance(basedScan.scan)) {
        fileSizes.size.toLong
      } else {
        filePartitions.foldLeft(0L)(_ + _.files.length)
      }
    // Count each retained range before reader pruning, excluding the scheduling open cost.
    val plannedBytes = scanTasks.foldLeft(0L)(_ + _.length)
    Seq(
      metrics("numPartitions") -> filePartitions.length.toLong,
      metrics("numFiles") -> numFiles,
      metrics("plannedScanRangeBytes") -> plannedBytes)
  }

  override def resetMetrics(): Unit = {
    super.resetMetrics()
    // Spark resets metrics between actions but can reuse the already planned scan RDD.
    if (plannedMetrics.nonEmpty) {
      postDriverMetrics()
    }
  }

  private def postDriverMetrics(): Unit = {
    plannedMetrics.foreach { case (metric, value) => metric.set(value) }
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    SQLMetrics.postDriverMetricUpdates(sparkContext, executionId, plannedMetrics.map(_._1))
  }

  private def buildFilePartitions(): Array[FilePartition] = {
    // Convert Iceberg scan tasks into Spark FilePartition groups for execution.
    if (scanTasks.isEmpty) {
      return Array.empty
    }

    val sparkSession = Shims.get.getSqlContext(basedScan).sparkSession
    val maxSplitBytes = getMaxSplitBytes(sparkSession, scanTasks)
    val partitionedFiles = scanTasks
      .map { task =>
        Shims.get.getPartitionedFile(
          partitionValuesRow(task),
          task.location,
          task.start,
          task.length)
      }
      .sortBy(_.length)(Ordering[Long].reverse)
      .toSeq

    // Keep the physical scan partition count aligned with the declared single-partition output.
    if (basedScan.outputPartitioning == SinglePartition) {
      Array(FilePartition(0, partitionedFiles.toArray))
    } else {
      FilePartition.getFilePartitions(sparkSession, partitionedFiles, maxSplitBytes).toArray
    }
  }

  private def partitionValuesRow(task: IcebergNativeScanTask): InternalRow = {
    val values = partitionSchema.fields.zip(task.partitionValues).map { case (field, value) =>
      Literal.create(value, field.dataType).eval()
    }
    new GenericInternalRow(values.toArray)
  }

  private def getMaxSplitBytes(
      sparkSession: SparkSession,
      tasks: Seq[IcebergNativeScanTask]): Long = {
    val defaultMaxSplitBytes = sparkSession.sessionState.conf.filesMaxPartitionBytes
    val openCostInBytes = sparkSession.sessionState.conf.filesOpenCostInBytes
    val minPartitionNum = Shims.get.getMinPartitionNum(sparkSession)
    // Match FilePartition packing: account for each scan range and its open cost.
    val totalBytes = tasks
      .map(task => task.length + openCostInBytes)
      .sum
    val bytesPerCore = if (minPartitionNum > 0) totalBytes / minPartitionNum else totalBytes

    Math.min(defaultMaxSplitBytes, Math.max(openCostInBytes, bytesPerCore))
  }

  private def putJniBridgeResource(
      resourceId: String,
      broadcastedHadoopConf: Broadcast[SerializableConfiguration]): Unit = {
    val sharedConf = broadcastedHadoopConf.value.value
    JniBridge.putResource(
      resourceId,
      (location: String) => {
        val getFsTimeMetric = metrics("io_time_getfs")
        val currentTimeMillis = System.currentTimeMillis()
        val fs = NativeHelper.currentUser.doAs(new PrivilegedExceptionAction[FileSystem] {
          override def run(): FileSystem = FileSystem.get(new URI(location), sharedConf)
        })
        getFsTimeMetric.add((System.currentTimeMillis() - currentTimeMillis) * 1000000)
        fs
      })
  }

  private def broadcastedHadoopConf: Broadcast[SerializableConfiguration] = {
    val sparkSession = Shims.get.getSqlContext(basedScan).sparkSession
    val hadoopConf = sparkSession.sessionState.newHadoopConfWithOptions(Map.empty)
    sparkSession.sparkContext.broadcast(new SerializableConfiguration(hadoopConf))
  }
}
