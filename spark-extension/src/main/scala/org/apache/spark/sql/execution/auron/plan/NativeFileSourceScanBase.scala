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

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.commons.lang3.reflect.MethodUtils
import org.apache.hadoop.fs.FileSystem
import org.apache.spark.{Partition, SparkContext, TaskContext}
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.MapPartitionsRDD
import org.apache.spark.sql.auron.{NativeConverters, NativeHelper, NativeRDD, NativeSupports, Shims}
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.{FileSourceScanExec, LeafExecNode, SparkPlan, SQLExecution}
import org.apache.spark.sql.execution.datasources.FilePartition
import org.apache.spark.sql.execution.datasources.FileScanRDD
import org.apache.spark.sql.execution.datasources.PartitionedFile
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{DecimalType, NullType, StructField, StructType}
import org.apache.spark.util.SerializableConfiguration

import org.apache.auron.{protobuf => pb}
import org.apache.auron.jni.JniBridge
import org.apache.auron.metric.SparkMetricNode
import org.apache.auron.protobuf.PhysicalPlanNode

abstract class NativeFileSourceScanBase(basedFileScan: FileSourceScanExec)
    extends LeafExecNode
    with NativeSupports {

  override lazy val metrics: Map[String, SQLMetric] =
    NativeHelper.getNativeFileScanMetrics(sparkContext) ++ Seq(
      "numPartitions" -> SQLMetrics.createMetric(sparkContext, "Native.partitions_read"),
      "numFiles" -> SQLMetrics.createMetric(sparkContext, "Native.files_read"))

  override val output: Seq[Attribute] = basedFileScan.output
  override val outputPartitioning: Partitioning = basedFileScan.outputPartitioning

  @transient
  protected val inputFileScanRDD: FileScanRDD = {
    MethodUtils.invokeMethod(basedFileScan, true, "prepare")
    MethodUtils.invokeMethod(basedFileScan, true, "waitForSubqueries")
    val fileScanRDD = basedFileScan.inputRDDs().head match {
      case rdd: FileScanRDD => rdd
      case rdd: MapPartitionsRDD[_, _] => rdd.prev.asInstanceOf[FileScanRDD]
    }
    val numPartitions = fileScanRDD.filePartitions.length
    metrics("numPartitions").add(numPartitions)
    val numFiles = fileScanRDD.filePartitions.foldLeft(0L)(_ + _.files.length)
    metrics("numFiles").add(numFiles)
    val executionId = sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
    SQLMetrics.postDriverMetricUpdates(
      sparkContext,
      executionId,
      Seq(metrics("numPartitions"), metrics("numFiles")))

    fileScanRDD
  }

  private val partitionSchema = basedFileScan.relation.partitionSchema

  // predicate pruning is buggy for decimal type, so we need to
  // temporarily disable predicate pruning for decimal type
  // see https://github.com/apache/auron/issues/1032
  protected def nativePruningPredicateFilters: Seq[pb.PhysicalExprNode] =
    basedFileScan.dataFilters
      .filter(expr => expr.find(_.dataType.isInstanceOf[DecimalType]).isEmpty)
      .map(expr => NativeConverters.convertScanPruningExpr(expr))

  protected def nativeFileSchema: pb.Schema =
    NativeConverters.convertSchema(StructType(basedFileScan.relation.dataSchema.map {
      case field if basedFileScan.requiredSchema.exists(_.name == field.name) =>
        field.copy(nullable = true)
      case field =>
        // avoid converting unsupported type in non-used fields
        StructField(field.name, NullType, nullable = true)
    }))

  protected def nativePartitionSchema: pb.Schema =
    NativeConverters.convertSchema(partitionSchema)

  // check whether native converting is supported
  nativePruningPredicateFilters
  nativeFileSchema
  nativePartitionSchema

  protected def broadcastedHadoopConf: Broadcast[SerializableConfiguration] = {
    val sparkSession = Shims.get.getSqlContext(basedFileScan).sparkSession
    val hadoopConf =
      sparkSession.sessionState.newHadoopConfWithOptions(basedFileScan.relation.options)
    sparkSession.sparkContext.broadcast(new SerializableConfiguration(hadoopConf))
  }

  override protected def doCanonicalize(): SparkPlan = basedFileScan.canonicalized

  override def verboseStringWithOperatorId(): String = {
    basedFileScan.verboseStringWithOperatorId()
  }
}

final private[sql] case class NativeFilePartition(
    override val index: Int,
    filePartition: FilePartition,
    fileSizes: Array[Long])
    extends Partition

final private[sql] class NativeFileScanRDD(
    sparkContext: SparkContext,
    metrics: SparkMetricNode,
    partitions: Array[Partition],
    nativePlan: (Partition, TaskContext) => PhysicalPlanNode,
    friendlyName: String)
    extends NativeRDD(
      sparkContext,
      metrics,
      partitions,
      None,
      Nil,
      rddShuffleReadFull = true,
      nativePlan = nativePlan,
      friendlyName = friendlyName) {

  override protected def getPreferredLocations(split: Partition): Seq[String] =
    split
      .asInstanceOf[NativeFilePartition]
      .filePartition
      .preferredLocations()
      .toSeq
}

object NativeFileSourceScanBase {

  private[sql] def attachFileSizes[K](
      partitions: Array[FilePartition],
      pathOf: PartitionedFile => K): Array[NativeFilePartition] = {
    val totalSizesByPath = mutable.HashMap.empty[K, Long]
    partitions.foreach { partition =>
      partition.files.foreach { file =>
        val path = pathOf(file)
        totalSizesByPath.update(path, totalSizesByPath.getOrElse(path, 0L) + file.length)
      }
    }

    partitions.map { partition =>
      NativeFilePartition(
        partition.index,
        partition,
        partition.files.map(file => totalSizesByPath(pathOf(file))))
    }
  }

  private[sql] def buildFileGroup(
      partition: NativeFilePartition,
      partitionSchema: StructType): pb.FileGroup = {
    val files = partition.filePartition.files
    require(
      files.length == partition.fileSizes.length,
      "file count must match the number of file sizes")

    val nativeFiles = files.indices.map { fileIndex =>
      val file = files(fileIndex)
      val nativePartitionValues = partitionSchema.zipWithIndex.map { case (field, index) =>
        NativeConverters
          .convertExpr(Literal(file.partitionValues.get(index, field.dataType), field.dataType))
          .getLiteral
      }
      pb.PartitionedFile
        .newBuilder()
        .setPath(s"${file.filePath}")
        .setSize(partition.fileSizes(fileIndex))
        .addAllPartitionValues(nativePartitionValues.asJava)
        .setLastModifiedNs(0)
        .setRange(
          pb.FileRange
            .newBuilder()
            .setStart(file.start)
            .setEnd(file.start + file.length)
            .build())
        .build()
    }
    pb.FileGroup.newBuilder().addAllFiles(nativeFiles.asJava).build()
  }

  private[sql] def registerJniFsResource(
      resourceId: String,
      broadcastedHadoopConf: Broadcast[SerializableConfiguration],
      getFsTimeMetric: SQLMetric): Unit = {
    val sharedConf = broadcastedHadoopConf.value.value
    JniBridge.putResource(
      resourceId,
      (location: String) => {
        val currentTimeMillis = System.currentTimeMillis()
        val fs = NativeHelper.currentUser.doAs(new PrivilegedExceptionAction[FileSystem] {
          override def run(): FileSystem = {
            FileSystem.get(new URI(location), sharedConf)
          }
        })
        getFsTimeMetric.add((System.currentTimeMillis() - currentTimeMillis) * 1000000)
        fs
      })
  }
}
