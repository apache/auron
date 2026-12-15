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

import scala.collection.immutable.SortedMap
import scala.jdk.CollectionConverters._

import com.google.protobuf.ByteString
import org.apache.spark.OneToOneDependency
import org.apache.spark.Partition
import org.apache.spark.RangeDependency
import org.apache.spark.TaskContext
import org.apache.spark.sql.auron.NativeConverters
import org.apache.spark.sql.auron.NativeHelper
import org.apache.spark.sql.auron.NativePartition
import org.apache.spark.sql.auron.NativeRDD
import org.apache.spark.sql.auron.NativeSupports
import org.apache.spark.sql.auron.Shims
import org.apache.spark.sql.auron.join.JoinBuildSides
import org.apache.spark.sql.auron.join.JoinBuildSides.{JoinBuildLeft, JoinBuildRight, JoinBuildSide}
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.RightOuter
import org.apache.spark.sql.catalyst.plans.physical.IdentityBroadcastMode
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.BinaryExecNode
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.BinaryType

import org.apache.auron.{protobuf => pb}
import org.apache.auron.metric.SparkMetricNode
import org.apache.auron.protobuf.JoinOn

abstract class NativeBroadcastJoinBase(
    override val left: SparkPlan,
    override val right: SparkPlan,
    override val outputPartitioning: Partitioning,
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    broadcastSide: JoinBuildSide,
    isNullAwareAntiJoin: Boolean,
    requiredReservedOrder: Boolean)
    extends BinaryExecNode
    with NativeSupports {

  override lazy val metrics: Map[String, SQLMetric] = SortedMap[String, SQLMetric]() ++ Map(
    NativeHelper
      .getDefaultNativeMetrics(
        sparkContext,
        Set(
          "stage_id",
          "output_rows",
          "elapsed_compute",
          "probed_side_hash_time",
          "probed_side_search_time",
          "probed_side_compare_time",
          "build_output_time",
          "hybrid_join_time",
          "reserve_order_sort_time",
          "input_batch_count",
          "input_batch_mem_size",
          "input_row_count"))
      .toSeq: _*)

  private val broadcastRows = {
    val baseBroadcast = broadcastSide match {
      case JoinBuildLeft => Shims.get.getUnderlyingBroadcast(left)
      case JoinBuildRight => Shims.get.getUnderlyingBroadcast(right)
    }
    baseBroadcast match {
      case exchange: NativeBroadcastExchangeBase =>
        exchange.broadcastMode == IdentityBroadcastMode
      case _ => false
    }
  }

  private def nativeSchema = Util.getNativeSchema(output)

  private def nativeJoinOn = {
    if (leftKeys.nonEmpty && rightKeys.nonEmpty) {
      val rewrittenLeftKeys = rewriteKeyExprToLong(leftKeys)
      val rewrittenRightKeys = rewriteKeyExprToLong(rightKeys)
      rewrittenLeftKeys.zip(rewrittenRightKeys).map { case (leftKey, rightKey) =>
        JoinOn
          .newBuilder()
          .setLeft(NativeConverters.convertExpr(leftKey))
          .setRight(NativeConverters.convertExpr(rightKey))
          .build()
      }
    } else {
      Nil
    }
  }

  private def nativeJoinType = NativeConverters.convertJoinType(joinType)

  private def nativeJoinFilter =
    condition.map(NativeConverters.convertJoinFilter(_, left.output, right.output))

  private def nativeBroadcastSide = broadcastSide match {
    case JoinBuildLeft => pb.JoinSide.LEFT_SIDE
    case JoinBuildRight => pb.JoinSide.RIGHT_SIDE
  }

  protected def rewriteKeyExprToLong(exprs: Seq[Expression]): Seq[Expression]

  // check whether native converting is supported
  nativeSchema
  nativeJoinType
  nativeJoinOn
  nativeBroadcastSide

  // Keyless joins that return broadcast-side rows (e.g. LEFT ANTI building the left side) need
  // to know which broadcast rows matched in *any* probe partition, see executeWithBuildMatches.
  private def needsGlobalBuildMatches: Boolean =
    leftKeys.isEmpty && rightKeys.isEmpty &&
      !JoinBuildSides.supportsBroadcastJoin(joinType, broadcastSide)

  override def doExecuteNative(): NativeRDD = {
    val leftRDD = NativeHelper.executeNative(left)
    val rightRDD = NativeHelper.executeNative(right)
    if (needsGlobalBuildMatches) {
      return executeWithBuildMatches(leftRDD, rightRDD)
    }
    val nativeMetrics = SparkMetricNode(metrics, leftRDD.metrics :: rightRDD.metrics :: Nil)
    val nativeSchema = this.nativeSchema
    val nativeJoinType = this.nativeJoinType
    val nativeJoinOn = this.nativeJoinOn
    val nativeJoinFilter = this.nativeJoinFilter

    val (probedRDD, builtRDD) = broadcastSide match {
      case JoinBuildLeft => (rightRDD, leftRDD)
      case JoinBuildRight => (leftRDD, rightRDD)
    }

    val probedShuffleReadFull = probedRDD.isShuffleReadFull && (broadcastSide match {
      case JoinBuildLeft =>
        Seq(FullOuter, RightOuter).contains(joinType)
      case JoinBuildRight =>
        Seq(FullOuter, LeftOuter, LeftSemi, LeftAnti).contains(joinType)
    })

    val nativePartitions = probedRDD.partitions.map { p =>
      NativePartition[Partition](p.index, p)
    }

    new NativeRDD(
      sparkContext,
      nativeMetrics,
      rddPartitions = nativePartitions.toArray,
      rddPartitioner = probedRDD.partitioner,
      rddDependencies = new OneToOneDependency(probedRDD) :: Nil,
      probedShuffleReadFull,
      (partition, context) => {
        val partition0 = new Partition() {
          override def index: Int = 0
        }
        val probedPartition = NativePartition.unwrap(partition)
        val (leftChild, rightChild) = broadcastSide match {
          case JoinBuildLeft =>
            (
              leftRDD.nativePlan(partition0, context),
              rightRDD.nativePlan(probedPartition, context))
          case JoinBuildRight =>
            (
              leftRDD.nativePlan(probedPartition, context),
              rightRDD.nativePlan(partition0, context))
        }
        val broadcastJoinExec =
          newJoinNode(leftChild, rightChild, builtRDD, context, nativeSchema, nativeJoinType)
            .addAllOn(nativeJoinOn.asJava)
        nativeJoinFilter.foreach(broadcastJoinExec.setFilter)

        pb.PhysicalPlanNode.newBuilder().setBroadcastJoin(broadcastJoinExec).build()
      },
      friendlyName = "NativeRDD.BroadcastJoin")
  }

  private def newJoinNode(
      leftChild: pb.PhysicalPlanNode,
      rightChild: pb.PhysicalPlanNode,
      builtRDD: NativeRDD,
      context: TaskContext,
      schema: pb.Schema,
      joinType: pb.JoinType): pb.BroadcastJoinExecNode.Builder = {
    pb.BroadcastJoinExecNode
      .newBuilder()
      .setSchema(schema)
      .setLeft(leftChild)
      .setRight(rightChild)
      .setJoinType(joinType)
      .setBroadcastSide(nativeBroadcastSide)
      .setBroadcastRows(broadcastRows)
      .setCachedBuildHashMapId(s"bhm_stage${context.stageId}_rdd${builtRDD.id}")
      .setIsNullAwareAntiJoin(isNullAwareAntiJoin)
      .setRequiredReservedOrder(requiredReservedOrder)
  }

  // The probe-side part of a join that also returns broadcast-side rows: matched pairs, plus
  // unmatched probe rows for full outer joins. None if the join returns broadcast rows only.
  private def probeSideJoinType: Option[JoinType] = (joinType, broadcastSide) match {
    case (LeftOuter, JoinBuildLeft) | (RightOuter, JoinBuildRight) => Some(Inner)
    case (FullOuter, JoinBuildLeft) => Some(RightOuter)
    case (FullOuter, JoinBuildRight) => Some(LeftOuter)
    case _ => None
  }

  /**
   * Runs a keyless join that returns broadcast-side rows. Each probe partition only sees its own
   * matches, so like Spark's BroadcastNestedLoopJoinExec this takes two passes:
   *
   *   1. A job over the probe partitions exports each partition's build-side match bitmap, and
   *      the driver ORs them into one global bitmap.
   *   2. The output has one partition per probe partition with the probe-side part of the result
   *      (see probeSideJoinType), plus one partition that imports the global bitmap, reads an
   *      empty probe side and emits the broadcast-side rows: matched rows for semi joins,
   *      unmatched rows for anti joins, every row with its flag for existence joins, and
   *      unmatched rows padded with nulls for outer joins.
   */
  private def executeWithBuildMatches(leftRDD: NativeRDD, rightRDD: NativeRDD): NativeRDD = {
    val nativeMetrics = SparkMetricNode(metrics, leftRDD.metrics :: rightRDD.metrics :: Nil)
    val nativeSchema = this.nativeSchema
    val nativeJoinType = this.nativeJoinType
    val nativeJoinFilter = this.nativeJoinFilter
    val (probedRDD, builtRDD, probedOutput) = broadcastSide match {
      case JoinBuildLeft => (rightRDD, leftRDD, right.output)
      case JoinBuildRight => (leftRDD, rightRDD, left.output)
    }
    def children(
        probedPlan: pb.PhysicalPlanNode,
        context: TaskContext): (pb.PhysicalPlanNode, pb.PhysicalPlanNode) = {
      val builtPlan = builtRDD.nativePlan(
        new Partition() {
          override def index: Int = 0
        },
        context)
      broadcastSide match {
        case JoinBuildLeft => (builtPlan, probedPlan)
        case JoinBuildRight => (probedPlan, builtPlan)
      }
    }

    val buildMatched =
      ByteString.copyFrom(collectBuildMatched(probedRDD, builtRDD, children, nativeJoinFilter))

    val numProbed = probedRDD.partitions.length
    val probeSideJoinType = this.probeSideJoinType.map(NativeConverters.convertJoinType)
    val probeSidePartitions = probeSideJoinType match {
      case Some(_) => probedRDD.partitions.map(p => NativePartition[Partition](p.index, p))
      case None => Array.empty[Partition]
    }
    val numProbeSide = probeSidePartitions.length
    val buildSidePartition = NativePartition[Partition](numProbeSide, null)
    val emptyProbed = pb.PhysicalPlanNode
      .newBuilder()
      .setEmptyPartitions(
        pb.EmptyPartitionsExecNode
          .newBuilder()
          .setSchema(Util.getNativeSchema(probedOutput))
          .setNumPartitions(1))
      .build()

    new NativeRDD(
      sparkContext,
      nativeMetrics,
      rddPartitions = probeSidePartitions :+ buildSidePartition,
      rddPartitioner = None,
      rddDependencies =
        if (probeSidePartitions.isEmpty) Nil
        else new RangeDependency(probedRDD, 0, 0, numProbed) :: Nil,
      rddShuffleReadFull = false,
      (partition, context) => {
        val node = if (partition.index < numProbeSide) {
          val probedPlan = probedRDD.nativePlan(NativePartition.unwrap(partition), context)
          val (leftChild, rightChild) = children(probedPlan, context)
          newJoinNode(
            leftChild,
            rightChild,
            builtRDD,
            context,
            nativeSchema,
            probeSideJoinType.get)
        } else {
          val (leftChild, rightChild) = children(emptyProbed, context)
          newJoinNode(leftChild, rightChild, builtRDD, context, nativeSchema, nativeJoinType)
            .setBuildMatchedMode(pb.BuildMatchedMode.BUILD_MATCHED_IMPORT)
            .setBuildMatched(buildMatched)
        }
        nativeJoinFilter.foreach(node.setFilter)
        pb.PhysicalPlanNode.newBuilder().setBroadcastJoin(node).build()
      },
      friendlyName = "NativeRDD.BroadcastJoin")
  }

  // Pass 1 of executeWithBuildMatches: ORs the build-side match bitmaps of all probe partitions.
  private def collectBuildMatched(
      probedRDD: NativeRDD,
      builtRDD: NativeRDD,
      children: (pb.PhysicalPlanNode, TaskContext) => (pb.PhysicalPlanNode, pb.PhysicalPlanNode),
      nativeJoinFilter: Option[pb.JoinFilter]): Array[Byte] = {
    if (probedRDD.partitions.isEmpty) {
      return Array.empty // nothing matched
    }
    val bitmapSchema = Util.getNativeSchema(
      AttributeReference("build_matched", BinaryType, nullable = false)() :: Nil)
    val exportRDD = new NativeRDD(
      sparkContext,
      SparkMetricNode(Map.empty, Nil),
      rddPartitions = probedRDD.partitions.map(p => NativePartition[Partition](p.index, p)),
      rddPartitioner = None,
      rddDependencies = new OneToOneDependency(probedRDD) :: Nil,
      rddShuffleReadFull = false,
      (partition, context) => {
        val probedPlan = probedRDD.nativePlan(NativePartition.unwrap(partition), context)
        val (leftChild, rightChild) = children(probedPlan, context)
        // the native side runs a build-side semi join whatever the join type
        val node =
          newJoinNode(leftChild, rightChild, builtRDD, context, bitmapSchema, nativeJoinType)
            .setBuildMatchedMode(pb.BuildMatchedMode.BUILD_MATCHED_EXPORT)
        nativeJoinFilter.foreach(node.setFilter)
        pb.PhysicalPlanNode.newBuilder().setBroadcastJoin(node).build()
      },
      friendlyName = "NativeRDD.BroadcastJoinBuildMatched")

    val orBitmaps: (Array[Byte], Array[Byte]) => Array[Byte] = { (a, b) =>
      if (a.isEmpty) {
        b
      } else if (b.isEmpty) {
        a
      } else {
        assert(a.length == b.length, s"build matched bitmaps differ: ${a.length} vs ${b.length}")
        val out = new Array[Byte](a.length)
        var i = 0
        while (i < a.length) {
          out(i) = (a(i) | b(i)).toByte
          i += 1
        }
        out
      }
    }
    exportRDD.map(_.getBinary(0)).treeAggregate(Array.emptyByteArray)(orBitmaps, orBitmaps)
  }
}
