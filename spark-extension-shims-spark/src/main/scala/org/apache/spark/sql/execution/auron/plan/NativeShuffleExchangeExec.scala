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

import scala.collection.mutable
import scala.concurrent.Future

import org.apache.spark._
import org.apache.spark.rdd.{MapPartitionsRDD, RDD}
import org.apache.spark.shuffle.ShuffleWriteMetricsReporter
import org.apache.spark.shuffle.ShuffleWriteProcessor
import org.apache.spark.sql.auron.{NativeHelper, NativeRDD, Shims}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.Statistics
import org.apache.spark.sql.catalyst.plans.physical._
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.execution.metric.SQLShuffleReadMetricsReporter
import org.apache.spark.sql.execution.metric.SQLShuffleWriteMetricsReporter

import org.apache.auron.sparkver

case class NativeShuffleExchangeExec(
    override val outputPartitioning: Partitioning,
    override val child: SparkPlan,
    _shuffleOrigin: Option[Any] = None)
    extends NativeShuffleExchangeBase(outputPartitioning, child) {

  // NOTE: coordinator can be null after serialization/deserialization,
  //       e.g. it can be null on the Executor side
  lazy val writeMetrics: Map[String, SQLMetric] = (mutable.LinkedHashMap[String, SQLMetric]() ++
    SQLShuffleWriteMetricsReporter.createShuffleWriteMetrics(sparkContext) ++
    mutable.LinkedHashMap(
      NativeHelper
        .getDefaultNativeMetrics(
          sparkContext,
          Set(
            "stage_id",
            "mem_spill_count",
            "mem_spill_size",
            "mem_spill_iotime",
            "disk_spill_size",
            "disk_spill_iotime",
            "shuffle_write_total_time",
            "shuffle_read_total_time",
            "sort_time",
            "serialize_time",
            "compress_time",
            "output_io_time"))
        .toSeq: _*)).toMap

  lazy val readMetrics: Map[String, SQLMetric] =
    SQLShuffleReadMetricsReporter.createShuffleReadMetrics(sparkContext)

  override lazy val metrics: Map[String, SQLMetric] =
    (mutable.LinkedHashMap[String, SQLMetric]() ++
      readMetrics ++
      writeMetrics ++
      Map(
        "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
        "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions"))).toMap

  // 'mapOutputStatisticsFuture' is only needed when enable AQE.
  @transient override lazy val mapOutputStatisticsFuture: Future[MapOutputStatistics] = {
    // scalastyle:off executioncontextglobal
    import scala.concurrent.ExecutionContext.Implicits.global
    // scalastyle:on executioncontextglobal
    if (inputRDD.getNumPartitions == 0) {
      Future.successful(null)
    } else {
      sparkContext
        .submitMapStage(shuffleDependency)
        .map(stat => new MapOutputStatistics(stat.shuffleId, stat.bytesByPartitionId))
    }
  }

  override def numMappers: Int = shuffleDependency.rdd.getNumPartitions

  override def numPartitions: Int = shuffleDependency.partitioner.numPartitions

  override def getShuffleRDD(partitionSpecs: Array[ShufflePartitionSpec]): RDD[InternalRow] = {
    new ShuffledRowRDD(shuffleDependency, readMetrics, partitionSpecs)
  }

  override def runtimeStatistics: Statistics = {
    val dataSize = metrics("dataSize").value
    val rowCount = metrics(SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN).value
    Statistics(dataSize, Some(rowCount))
  }

  /**
   * Caches the created ShuffleRowRDD so we can reuse that.
   */
  private var cachedShuffleRDD: ShuffledRowRDD = _

  override protected def doExecuteNonNative(): RDD[InternalRow] = {
    // Returns the same ShuffleRowRDD if this plan is used by multiple plans.
    if (cachedShuffleRDD == null) {
      cachedShuffleRDD = new ShuffledRowRDD(shuffleDependency, readMetrics)
    }
    cachedShuffleRDD
  }

  override def createNativeShuffleWriteProcessor(
      metrics: Map[String, SQLMetric],
      numPartitions: Int): ShuffleWriteProcessor = {

    new ShuffleWriteProcessor {
      override protected def createMetricsReporter(
          context: TaskContext): ShuffleWriteMetricsReporter = {
        new SQLShuffleWriteMetricsReporter(context.taskMetrics().shuffleWriteMetrics, metrics)
      }

      @sparkver("3.0 / 3.1 / 3.2 / 3.3 / 3.4 / 3.5")
      override def write(
          rdd: RDD[_],
          dep: ShuffleDependency[_, _, _],
          mapId: Long,
          context: TaskContext,
          partition: Partition): org.apache.spark.scheduler.MapStatus = {
        internalWrite(rdd, dep, mapId, context, partition)
      }

      @sparkver("4.0 / 4.1 / 4.2 / 4.3")
      override def write(
          inputs: Iterator[_],
          dep: ShuffleDependency[_, _, _],
          mapId: Long,
          mapIndex: Int,
          context: TaskContext): org.apache.spark.scheduler.MapStatus = {
        import org.apache.spark.sql.execution.auron.shuffle.AuronShuffleDependency

        // SPARK-44605: Spark 4+ refines ShuffleWriteProcessor API, leading to early execution of NativeRDD.ShuffleWrite iterator
        // Adaptation: Return empty iterator in NativeRDD.compute() to defer execution to ShuffleWriteProcessor.write() (align with Spark 3.x logic)
        assert(
          inputs.isEmpty,
          "Input iterator must be empty (SPARK-44605: adapt to Spark 4+ ShuffleWriteProcessor API changes)")

        val rdd = dep.asInstanceOf[AuronShuffleDependency[_, _, _]].inputRdd
        val nativeShuffleRDD =
          rdd.asInstanceOf[MapPartitionsRDD[_, _]].prev.asInstanceOf[NativeRDD]
        val partition = nativeShuffleRDD.getCurrentTaskPartition
        assert(
          partition != null && partition.index == mapIndex,
          s"Native shuffle partition mismatch: mapIndex=$mapIndex, partition=$partition")
        internalWrite(rdd, dep, mapId, context, partition)
      }

      private def internalWrite(
          rdd: RDD[_],
          dep: ShuffleDependency[_, _, _],
          mapId: Long,
          context: TaskContext,
          partition: Partition): org.apache.spark.scheduler.MapStatus = {
        import org.apache.spark.sql.execution.auron.shuffle.AuronRssShuffleWriterBase
        import org.apache.spark.sql.execution.auron.shuffle.AuronShuffleWriterBase

        val writer = Shims.get
          .shuffleManagerFor(dep)
          .getWriter(dep.shuffleHandle, mapId, context, createMetricsReporter(context))

        writer match {
          case writer: AuronRssShuffleWriterBase[_, _] =>
            writer.nativeRssShuffleWrite(
              rdd.asInstanceOf[MapPartitionsRDD[_, _]].prev.asInstanceOf[NativeRDD],
              dep,
              mapId.toInt,
              context,
              partition,
              numPartitions)

          case writer: AuronShuffleWriterBase[_, _] =>
            writer.nativeShuffleWrite(
              rdd.asInstanceOf[MapPartitionsRDD[_, _]].prev.asInstanceOf[NativeRDD],
              dep,
              mapId.toInt,
              context,
              partition)
        }
        val mapStatus = writer.stop(true).get
        maybeInitiateShufflePush(dep, mapId, partition, writer)
        mapStatus
      }

      // Push-based shuffle (SPARK-32923) is only wired up for map-side pushing on Spark
      // versions whose AuronShuffleManager#getReader also understands merged shuffle blocks
      // (see AuronShuffleManager.getReader's push-based branch, 3.2+). Native shuffle bypasses
      // Spark's built-in ShuffleWriteProcessor#write entirely (see internalWrite above), so
      // without this, ShuffleBlockPusher.initiateBlockPush is never triggered and push-based
      // shuffle silently falls back to plain fetch, even when enabled and otherwise eligible.
      @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
      private def maybeInitiateShufflePush(
          dep: ShuffleDependency[_, _, _],
          mapId: Long,
          partition: Partition,
          writer: org.apache.spark.shuffle.ShuffleWriter[_, _]): Unit = {
        import org.apache.spark.shuffle.{AuronShuffleBlockPusherBridge, IndexShuffleBlockResolver}

        maybeBackfillMergerLocs(dep)

        // Initiate shuffle push process if push based shuffle is enabled. The map task only
        // converts the shuffle data file into multiple block push requests and delegates the
        // actual pushing to ShuffleBlockPusher.BLOCK_PUSHER_POOL.
        if (!dep.shuffleMergeFinalized) {
          Shims.get.shuffleBlockResolver(dep) match {
            case Some(resolver: IndexShuffleBlockResolver) =>
              val dataFile = resolver.getDataFile(dep.shuffleId, mapId)
              AuronShuffleBlockPusherBridge.initiateBlockPush(
                SparkEnv.get.conf,
                dataFile,
                writer.getPartitionLengths(),
                dep,
                partition.index)
            case _ =>
          }
        }
      }

      @sparkver("3.2")
      @scala.annotation.nowarn("cat=unused")
      private def maybeBackfillMergerLocs(dep: ShuffleDependency[_, _, _]): Unit = ()

      @sparkver("3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
      private def maybeBackfillMergerLocs(dep: ShuffleDependency[_, _, _]): Unit = {
        if (dep.shuffleMergeAllowed && dep.getMergerLocs.isEmpty) {
          val mergerLocs =
            SparkEnv.get.mapOutputTracker.getShufflePushMergerLocations(dep.shuffleId)
          if (mergerLocs.nonEmpty) {
            dep.setMergerLocs(mergerLocs)
          }
        }
      }

      @sparkver("3.0 / 3.1")
      // all params unused: this variant is a no-op. fully-qualified @nowarn
      // because the import would itself become unused when this variant is
      // macro-expanded away on Spark 3.2+
      @scala.annotation.nowarn("cat=unused")
      private def maybeInitiateShufflePush(
          dep: ShuffleDependency[_, _, _],
          mapId: Long,
          partition: Partition,
          writer: org.apache.spark.shuffle.ShuffleWriter[_, _]): Unit = {
        // Push-based shuffle is not wired up for these Spark versions in AuronShuffleManager's
        // getReader, so there is nothing to push here either.
      }
    }
  }

  // for databricks testing
  val causedBroadcastJoinBuildOOM = false

  @sparkver("3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override def advisoryPartitionSize: Option[Long] = None

  // If users specify the num partitions via APIs like `repartition`, we shouldn't change it.
  // For `SinglePartition`, it requires exactly one partition and we can't change it either.
  @sparkver("3.0")
  override def canChangeNumPartitions: Boolean =
    outputPartitioning != SinglePartition

  @sparkver("3.1 / 3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override def shuffleOrigin: org.apache.spark.sql.execution.exchange.ShuffleOrigin = {
    import org.apache.spark.sql.execution.exchange.ShuffleOrigin;
    _shuffleOrigin.get.asInstanceOf[ShuffleOrigin]
  }

  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override protected def withNewChildInternal(newChild: SparkPlan): SparkPlan =
    copy(child = newChild)

  @sparkver("3.0 / 3.1")
  override def withNewChildren(newChildren: Seq[SparkPlan]): SparkPlan =
    copy(child = newChildren.head)

  @sparkver("4.0 / 4.1 / 4.2 / 4.3")
  override def shuffleId: Int = {
    shuffleDependency.shuffleId
  }
}
