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
package org.apache.spark.sql.execution

import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.Partition
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.auron.{NativePartition, NativeRDD, Shims}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.physical.RoundRobinPartitioning
import org.apache.spark.sql.execution.auron.plan.{NativeFilePartition, NativeFileSourceScanBase}
import org.apache.spark.sql.execution.datasources.{FilePartition, FileStatusCache, InMemoryFileIndex, PartitionedFile}
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType

import org.apache.auron.{protobuf => pb}
import org.apache.auron.metric.SparkMetricNode
import org.apache.auron.util.SparkVersionUtil

class NativeFileScanLocalitySuite extends QueryTest with SharedSparkSession {

  private def newNativeFilePartition(index: Int): NativePartition[Partition] = {
    val file = Shims.get.getPartitionedFile(
      InternalRow.empty,
      s"file:/synthetic-$index.parquet",
      0L,
      1L)
    NativePartition[Partition](index, FilePartition(index, Array(file)))
  }

  private def createNativeScan(
      format: String,
      basedFileScan: FileSourceScanExec): NativeFileSourceScanBase = format match {
    case "orc" => Shims.get.createNativeOrcScanExec(basedFileScan)
    case "parquet" => Shims.get.createNativeParquetScanExec(basedFileScan)
  }

  private def withFileSourceScan[T](format: String)(f: FileSourceScanExec => T): T = {
    withSQLConf("spark.sql.sources.useV1SourceList" -> "orc,parquet") {
      withTempPath { path =>
        spark.range(1).coalesce(1).write.format(format).save(path.getCanonicalPath)
        val scan = spark.read
          .format(format)
          .load(path.getCanonicalPath)
          .queryExecution
          .executedPlan
          .collectFirst { case scan: FileSourceScanExec => scan }
          .get
        f(scan)
      }
    }
  }

  private def withSyntheticFileScan[T](
      basedFileScan: FileSourceScanExec,
      numFiles: Int)(f: FileSourceScanExec => T): T = {
    val rootPath = new Path(s"file:/synthetic-$numFiles")
    val files = Array.tabulate(numFiles) { index =>
      new FileStatus(
        1L,
        false,
        1,
        1L,
        0L,
        new Path(rootPath, s"part-$index.parquet"))
    }
    val fileStatusCache = new FileStatusCache {
      override def getLeafFiles(path: Path): Option[Array[FileStatus]] =
        if (path == rootPath) Some(files) else None

      override def putLeafFiles(path: Path, leafFiles: Array[FileStatus]): Unit = {}

      override def invalidateAll(): Unit = {}
    }
    val fileIndex = new InMemoryFileIndex(
      spark,
      Seq(rootPath),
      Map.empty,
      userSpecifiedSchema = None,
      fileStatusCache = fileStatusCache)
    val relation = basedFileScan.relation.copy(location = fileIndex)
    f(basedFileScan.copy(relation = relation))
  }

  private def newNativeRDD(
      partitions: Array[Partition],
      plan: pb.PhysicalPlanNode): NativeRDD = {
    new NativeRDD(
      spark.sparkContext,
      SparkMetricNode(Map.empty, Nil),
      rddPartitions = partitions,
      rddPartitioner = None,
      rddDependencies = Nil,
      rddShuffleReadFull = false,
      nativePlan = (_, _) => plan,
      friendlyName = "NativeRDD.ShuffleWrite")
  }

  private def newNativeShuffleRDD(partitions: Array[Partition]): NativeRDD = {
    val shuffleWriterPlan = pb.PhysicalPlanNode
      .newBuilder()
      .setShuffleWriter(pb.ShuffleWriterExecNode.getDefaultInstance)
      .build()
    newNativeRDD(partitions, shuffleWriterPlan)
  }

  test("native file partitions preserve complete file sizes across Spark partitions") {
    val firstSplit =
      Shims.get.getPartitionedFile(InternalRow.empty, "file:/shared.parquet", 0L, 100L)
    val secondSplit =
      Shims.get.getPartitionedFile(InternalRow.empty, "file:/shared.parquet", 100L, 120L)
    val otherFile =
      Shims.get.getPartitionedFile(InternalRow.empty, "file:/other.parquet", 0L, 80L)
    val partitions =
      Array(FilePartition(0, Array(firstSplit, otherFile)), FilePartition(1, Array(secondSplit)))

    val nativePartitions = NativeFileSourceScanBase.attachFileSizes(
      partitions,
      (file: PartitionedFile) => file.filePath)

    assert(nativePartitions(0).fileSizes.toSeq == Seq(220L, 80L))
    assert(nativePartitions(1).fileSizes.toSeq == Seq(220L))

    val firstGroup = NativeFileSourceScanBase.buildFileGroup(nativePartitions(0), StructType(Nil))
    val secondGroup =
      NativeFileSourceScanBase.buildFileGroup(nativePartitions(1), StructType(Nil))

    assert(firstGroup.getFiles(0).getSize == 220L)
    assert(firstGroup.getFiles(0).getRange.getStart == 0L)
    assert(firstGroup.getFiles(0).getRange.getEnd == 100L)
    assert(firstGroup.getFiles(1).getSize == 80L)
    assert(secondGroup.getFiles(0).getSize == 220L)
    assert(secondGroup.getFiles(0).getRange.getStart == 100L)
    assert(secondGroup.getFiles(0).getRange.getEnd == 220L)
  }

  test("shuffle dependency serialization excludes all input partitions") {
    withFileSourceScan("parquet") { basedFileScan =>
      val nativeScan = createNativeScan("parquet", basedFileScan)
      val outputPartitioning = RoundRobinPartitioning(1)
      val exchange = Shims.get.createNativeShuffleExchangeExec(outputPartitioning, nativeScan)
      val serializer = spark.sparkContext.env.closureSerializer.newInstance()

      def serializedSize(numPartitions: Int): Int = {
        val partitions =
          Array.tabulate[Partition](numPartitions)(index => newNativeFilePartition(index))
        val inputRDD = newNativeRDD(partitions, pb.PhysicalPlanNode.getDefaultInstance)
        val metrics = Map(
          "numPartitions" -> SQLMetrics.createMetric(spark.sparkContext, "numPartitions"))
        val dependency = exchange.prepareNativeShuffleDependency(
          inputRDD,
          nativeScan.output,
          outputPartitioning,
          new UnsafeRowSerializer(nativeScan.output.size),
          metrics)
        serializer.serialize((dependency.rdd, dependency)).remaining()
      }

      val smallSize = serializedSize(100)
      val largeSize = serializedSize(50000)
      withClue(s"small=$smallSize bytes, large=$largeSize bytes") {
        assert(largeSize <= smallSize + 64 * 1024)
      }
    }
  }

  if (SparkVersionUtil.isSparkV40OrGreater) {
    test("Spark 4 shuffle write retains the current task partition after serialization") {
      val partition = newNativeFilePartition(0)
      val nativeRDD = newNativeShuffleRDD(Array[Partition](partition))
      val serializer = spark.sparkContext.env.closureSerializer.newInstance()
      val deserializedRDD = serializer.deserialize[NativeRDD](serializer.serialize(nativeRDD))
      val deserializedPartition =
        serializer.deserialize[Partition](serializer.serialize(partition))

      assert(deserializedRDD.compute(deserializedPartition, null).isEmpty)
      assert(deserializedRDD.getCurrentTaskPartition eq deserializedPartition)
    }
  }

  for (format <- Seq("orc", "parquet")) {
    test(s"native $format scan plan serialization is independent of file count") {
      withFileSourceScan(format) { basedFileScan =>
        val serializer = spark.sparkContext.env.closureSerializer.newInstance()

        def serializedSize(numFiles: Int): Int = {
          withSyntheticFileScan(basedFileScan, numFiles) { syntheticScan =>
            val nativeRDD = createNativeScan(format, syntheticScan).executeNative()
            serializer.serialize(nativeRDD.nativePlanWrapper).remaining()
          }
        }

        val smallSize = serializedSize(100)
        val largeSize = serializedSize(50000)
        withClue(s"small=$smallSize bytes, large=$largeSize bytes") {
          assert(largeSize <= smallSize + 64 * 1024)
        }
      }
    }

    test(s"native $format scan preserves file locality through narrow dependencies") {
      withSQLConf("spark.sql.sources.useV1SourceList" -> "orc,parquet") {
        withTempPath { path =>
          spark.range(1).coalesce(1).write.format(format).save(path.getCanonicalPath)
          val scan = spark.read
            .format(format)
            .load(path.getCanonicalPath)
            .queryExecution
            .executedPlan
            .collectFirst { case scan: FileSourceScanExec => scan }
            .get
          val nativeScan = format match {
            case "orc" => Shims.get.createNativeOrcScanExec(scan)
            case "parquet" => Shims.get.createNativeParquetScanExec(scan)
          }
          val nativeRDD = nativeScan.executeNative()
          assert(nativeRDD.partitions.nonEmpty)
          assert(nativeRDD.dependencies.isEmpty)
          val downstream = nativeRDD.mapPartitions(rows => rows)
          val renamed =
            Shims.get.createNativeRenameColumnsExec(nativeScan, nativeScan.output.map(_.name))
          val nativeDownstream = Shims.get
            .createNativeProjectExec(renamed.output, renamed)
            .executeNative()
          assert(nativeDownstream.partitions.forall(_.isInstanceOf[NativePartition[_]]))

          val capturedFieldTypes =
            nativeRDD.nativePlanWrapper.p.getClass.getDeclaredFields.map(_.getType)
          assert(!capturedFieldTypes.exists(classOf[NativeFileSourceScanBase].isAssignableFrom))

          // The scan RDD and its downstream RDD must remain small and serializable for task
          // submission. In particular, they must not retain the scan SparkPlan or its global file
          // metadata through the native plan closure.
          val serializer = spark.sparkContext.env.closureSerializer.newInstance()
          val serializedScanPlan = serializer.serialize(nativeRDD.nativePlanWrapper)
          assert(serializedScanPlan.remaining() < 256 * 1024)
          assert(serializer.serialize(nativeDownstream).hasRemaining)

          // Local files do not provide DataNode hosts. Supply deterministic location hints
          // on the driver without requiring an HDFS cluster or executing the native reader.
          for (hosts <- Seq(Array("worker-a", "localhost"), Array.empty[String])) {
            val expected = hosts.filterNot(_ == "localhost").toSeq
            nativeRDD.partitions.foreach { partition =>
              val filePartition = partition.asInstanceOf[NativeFilePartition].filePartition
              assert(filePartition.files.nonEmpty)
              filePartition.files.indices.foreach { index =>
                filePartition.files(index) = filePartition.files(index).copy(locations = hosts)
              }
              assert(nativeRDD.preferredLocations(partition) == expected)
              for (rdd <- Seq(downstream, nativeDownstream)) {
                val locations = spark.sparkContext.dagScheduler
                  .getPreferredLocs(rdd, partition.index)
                assert(locations.map(_.host) == expected)
              }
            }
          }
        }
      }
    }
  }
}
