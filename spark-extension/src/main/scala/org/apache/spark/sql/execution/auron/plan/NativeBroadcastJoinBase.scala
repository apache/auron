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

import org.apache.spark.OneToOneDependency
import org.apache.spark.Partition
import org.apache.spark.sql.auron.NativeConverters
import org.apache.spark.sql.auron.NativeHelper
import org.apache.spark.sql.auron.NativePartition
import org.apache.spark.sql.auron.NativeRDD
import org.apache.spark.sql.auron.NativeSupports
import org.apache.spark.sql.auron.Shims
import org.apache.spark.sql.auron.join.JoinBuildSides.{JoinBuildLeft, JoinBuildRight, JoinBuildSide}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.RightOuter
import org.apache.spark.sql.catalyst.plans.physical.IdentityBroadcastMode
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.execution.BinaryExecNode
import org.apache.spark.sql.execution.ExecSubqueryExpression
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.SQLMetric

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

  // Skip residual conditions with subqueries, which haven't run yet when EXPLAIN converts them.
  override protected def nativeExprs = nativeJoinOn ++ condition
    .filterNot(_.find(_.isInstanceOf[ExecSubqueryExpression]).isDefined)
    .map(NativeConverters.convertJoinFilter(_, left.output, right.output))

  // check whether native converting is supported
  nativeSchema
  nativeJoinType
  nativeJoinOn
  nativeBroadcastSide

  override def doExecuteNative(): NativeRDD = {
    val leftRDD = NativeHelper.executeNative(left)
    val rightRDD = NativeHelper.executeNative(right)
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
        val cachedBuildHashMapId = s"bhm_stage${context.stageId}_rdd${builtRDD.id}"

        val broadcastJoinExec = pb.BroadcastJoinExecNode
          .newBuilder()
          .setSchema(nativeSchema)
          .setLeft(leftChild)
          .setRight(rightChild)
          .setJoinType(nativeJoinType)
          .setBroadcastSide(nativeBroadcastSide)
          .setBroadcastRows(broadcastRows)
          .setCachedBuildHashMapId(cachedBuildHashMapId)
          .setIsNullAwareAntiJoin(isNullAwareAntiJoin)
          .setRequiredReservedOrder(requiredReservedOrder)
          .addAllOn(nativeJoinOn.asJava)
        nativeJoinFilter.foreach(broadcastJoinExec.setFilter)

        pb.PhysicalPlanNode.newBuilder().setBroadcastJoin(broadcastJoinExec).build()
      },
      friendlyName = "NativeRDD.BroadcastJoin")
  }
}
