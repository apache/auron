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
package org.apache.spark.sql.execution.auron.shuffle

import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.{ShuffleDependency, SparkConf, SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.shuffle._
import org.apache.spark.shuffle.sort.SortShuffleManager
import org.apache.spark.shuffle.sort.SortShuffleManager.canUseBatchFetch
import org.apache.spark.sql.execution.auron.shuffle.AuronShuffleDependency.isArrowShuffle
import org.apache.spark.util.collection.OpenHashSet

import org.apache.auron.{sparkver, sparkverExcludeParents}

@sparkverExcludeParents(
  "3.0 / 3.1 / 3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2",
  "BlockingShuffleManager")
class AuronShuffleManager(conf: SparkConf)
    extends ShuffleManager
    with BlockingShuffleManager
    with Logging {
  val sortShuffleManager = new SortShuffleManager(conf)

  // disable other off-heap memory usages
  System.setProperty("spark.memory.offHeap.enabled", "false")
  System.setProperty("io.netty.maxDirectMemory", "0")
  System.setProperty("io.netty.noPreferDirect", "true")
  System.setProperty("io.netty.noUnsafe", "true")

  if (!conf.getBoolean("spark.shuffle.spill", defaultValue = true)) {
    logWarning(
      "spark.shuffle.spill was set to false, but this configuration is ignored as of Spark 1.6+." +
        " Shuffle will continue to spill to disk when necessary.")
  }

  override val shuffleBlockResolver: ShuffleBlockResolver =
    sortShuffleManager.shuffleBlockResolver

  private val arrowShuffleMapTaskIds = new ConcurrentHashMap[Int, OpenHashSet[Long]]()

  /**
   * (override) Obtains a [[ShuffleHandle]] to pass to tasks.
   */
  override def registerShuffle[K, V, C](
      shuffleId: Int,
      dependency: ShuffleDependency[K, V, C]): ShuffleHandle = {
    sortShuffleManager.registerShuffle(shuffleId, dependency)
  }

  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {

    if (isArrowShuffle(handle)) {
      val baseShuffleHandle = handle.asInstanceOf[BaseShuffleHandle[K, _, C]]

      // NOTE: Auron's native shuffle read path (NativeShuffleExchangeBase.doExecuteNative())
      // bypasses Spark's standard ShuffledRowRDD.compute() and instead builds the reader from a
      // `shuffleHandle` reference captured inside a long-lived native-plan closure. By the time
      // that closure is actually (re-)serialized/executed on the reduce side, the mutable
      // `_shuffleMergeFinalized` flag on the captured ShuffleDependency object can still reflect
      // a pre-finalize snapshot even though the driver already finished finalizing the merge
      // (DAGScheduler.finalizeShuffleMerge/markShuffleMergeFinalized runs asynchronously and
      // well after the stage-100-style "finalizing the shuffle merge" log line). Relying on
      // `isShuffleMergeFinalizedMarked`/`shuffleMergeFinalized` here as the gatekeeper therefore
      // silently and permanently falls back to plain fetch for the whole task, even when the
      // merge has long completed (observed: shuffleMergedFetchFallbackCount stays 0 along with
      // all other merged-* metrics, i.e. the merge-aware path is never even attempted).
      //
      // `shuffleMergeAllowed` is decided once when the ShuffleDependency is constructed (purely
      // from static config via canShuffleMergeBeEnabled()) and does not suffer from this
      // staleness. Gate on it instead, and let MapOutputTracker.getPushBasedShuffleMapSizesByExecutorId
      // do the real, live (RPC-backed) check of whatever merge state currently exists on the
      // driver: MapOutputTracker.convertMapStatuses() already gracefully falls back to unmerged
      // blocks per-partition whenever merge results are absent or incomplete, so always
      // attempting the merge-aware path whenever push-based shuffle was allowed is safe.
      @sparkver("3.2")
      def shuffleMergeAllowed: Boolean = baseShuffleHandle.dependency.shuffleMergeEnabled

      @sparkver("3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
      def shuffleMergeAllowed: Boolean = baseShuffleHandle.dependency.shuffleMergeAllowed

      val (blocksByAddress, canEnableBatchFetch) =
        if (shuffleMergeAllowed) {
          val res = SparkEnv.get.mapOutputTracker.getPushBasedShuffleMapSizesByExecutorId(
            handle.shuffleId,
            startMapIndex,
            endMapIndex,
            startPartition,
            endPartition)
          (res.iter, res.enableBatchFetch)
        } else {
          val address = SparkEnv.get.mapOutputTracker.getMapSizesByExecutorId(
            handle.shuffleId,
            startMapIndex,
            endMapIndex,
            startPartition,
            endPartition)
          (address, true)
        }

      new AuronBlockStoreShuffleReader(
        handle.asInstanceOf[BaseShuffleHandle[K, _, C]],
        blocksByAddress.map(tup => (tup._1, tup._2.toSeq)),
        context,
        metrics,
        SparkEnv.get.blockManager,
        SparkEnv.get.mapOutputTracker,
        shouldBatchFetch =
          canEnableBatchFetch && canUseBatchFetch(startPartition, endPartition, context))
    } else {
      sortShuffleManager.getReader(
        handle,
        startMapIndex,
        endMapIndex,
        startPartition,
        endPartition,
        context,
        metrics)
    }
  }

  @sparkver("3.1")
  override def getReader[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {

    if (isArrowShuffle(handle)) {
      val address = SparkEnv.get.mapOutputTracker.getMapSizesByExecutorId(
        handle.shuffleId,
        startMapIndex,
        endMapIndex,
        startPartition,
        endPartition)
      new AuronBlockStoreShuffleReader(
        handle.asInstanceOf[BaseShuffleHandle[K, _, C]],
        address,
        context,
        metrics,
        SparkEnv.get.blockManager,
        SparkEnv.get.mapOutputTracker,
        shouldBatchFetch = canUseBatchFetch(startPartition, endPartition, context))
    } else {
      sortShuffleManager.getReader(
        handle,
        startMapIndex,
        endMapIndex,
        startPartition,
        endPartition,
        context,
        metrics)
    }
  }

  @sparkver("3.0")
  override def getReader[K, C](
      handle: ShuffleHandle,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {

    val blocksByAddress = SparkEnv.get.mapOutputTracker.getMapSizesByExecutorId(
      handle.shuffleId,
      startPartition,
      endPartition)

    if (isArrowShuffle(handle)) {
      new AuronBlockStoreShuffleReader(
        handle.asInstanceOf[BaseShuffleHandle[K, _, C]],
        blocksByAddress,
        context,
        metrics,
        SparkEnv.get.blockManager,
        SparkEnv.get.mapOutputTracker,
        shouldBatchFetch = canUseBatchFetch(startPartition, endPartition, context))
    } else {
      sortShuffleManager.getReader(handle, startPartition, endPartition, context, metrics)
    }
  }

  @sparkver("3.0")
  override def getReaderForRange[K, C](
      handle: ShuffleHandle,
      startMapIndex: Int,
      endMapIndex: Int,
      startPartition: Int,
      endPartition: Int,
      context: TaskContext,
      metrics: ShuffleReadMetricsReporter): ShuffleReader[K, C] = {
    val blocksByAddress = SparkEnv.get.mapOutputTracker.getMapSizesByRange(
      handle.shuffleId,
      startMapIndex,
      endMapIndex,
      startPartition,
      endPartition)

    if (isArrowShuffle(handle)) {
      new AuronBlockStoreShuffleReader(
        handle.asInstanceOf[BaseShuffleHandle[K, _, C]],
        blocksByAddress,
        context,
        metrics,
        SparkEnv.get.blockManager,
        SparkEnv.get.mapOutputTracker,
        shouldBatchFetch = canUseBatchFetch(startPartition, endPartition, context))
    } else {
      new BlockStoreShuffleReader(
        handle.asInstanceOf[BaseShuffleHandle[K, _, C]],
        blocksByAddress,
        context,
        metrics,
        shouldBatchFetch = canUseBatchFetch(startPartition, endPartition, context))
    }
  }

  /** Get a writer for a given partition. Called on executors by map tasks. */
  override def getWriter[K, V](
      handle: ShuffleHandle,
      mapId: Long,
      context: TaskContext,
      metrics: ShuffleWriteMetricsReporter): ShuffleWriter[K, V] = {

    if (isArrowShuffle(handle)) {
      val mapTaskIds = arrowShuffleMapTaskIds
        .computeIfAbsent(handle.shuffleId, _ => new OpenHashSet[Long](16))
      mapTaskIds.synchronized {
        // AuronShuffleWriter truncates mapId to Int when resolving the output file name,
        // record the same value so that the file can be located on cleanup.
        mapTaskIds.add(mapId.toInt.toLong)
      }
      new AuronShuffleWriter(metrics)
    } else {
      sortShuffleManager.getWriter(handle, mapId, context, metrics)
    }
  }

  /** Remove a shuffle's metadata from the ShuffleManager. */
  override def unregisterShuffle(shuffleId: Int): Boolean = {
    Option(arrowShuffleMapTaskIds.remove(shuffleId)).foreach { mapTaskIds =>
      val resolver = shuffleBlockResolver.asInstanceOf[IndexShuffleBlockResolver]
      mapTaskIds.synchronized {
        mapTaskIds.iterator.foreach { mapTaskId =>
          resolver.removeDataByMap(shuffleId, mapTaskId.toInt)
        }
      }
    }
    sortShuffleManager.unregisterShuffle(shuffleId)
  }

  /** Shut down this ShuffleManager. */
  override def stop(): Unit = {
    shuffleBlockResolver.stop()
  }
}
