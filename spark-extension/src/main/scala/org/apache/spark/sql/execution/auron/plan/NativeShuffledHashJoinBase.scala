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
import org.apache.spark.sql.auron.join.JoinBuildSides.{JoinBuildLeft, JoinBuildRight, JoinBuildSide}
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.RightOuter
import org.apache.spark.sql.execution.BinaryExecNode
import org.apache.spark.sql.execution.ExecSubqueryExpression
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.SQLMetric

import org.apache.auron.{protobuf => pb}
import org.apache.auron.metric.SparkMetricNode
import org.apache.auron.spark.configuration.SparkAuronConfiguration

abstract class NativeShuffledHashJoinBase(
    override val left: SparkPlan,
    override val right: SparkPlan,
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    buildSide: JoinBuildSide,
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
          "build_hash_map_time",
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

  private def nativeSchema = Util.getNativeSchema(output)

  private def nativeJoinOn = {
    val rewrittenLeftKeys = rewriteKeyExprToLong(leftKeys)
    val rewrittenRightKeys = rewriteKeyExprToLong(rightKeys)
    rewrittenLeftKeys.zip(rewrittenRightKeys).map { case (leftKey, rightKey) =>
      pb.JoinOn
        .newBuilder()
        .setLeft(NativeConverters.convertExpr(leftKey))
        .setRight(NativeConverters.convertExpr(rightKey))
        .build()
    }
  }

  private def nativeJoinType = NativeConverters.convertJoinType(joinType)

  private def nativeJoinFilter =
    condition.map(NativeConverters.convertJoinFilter(_, left.output, right.output))

  private def nativeBuildSide = buildSide match {
    case JoinBuildLeft => pb.JoinSide.LEFT_SIDE
    case JoinBuildRight => pb.JoinSide.RIGHT_SIDE
    case other =>
      throw new IllegalArgumentException(s"Unknown Join buildSide: $other")
  }

  protected def rewriteKeyExprToLong(exprs: Seq[Expression]): Seq[Expression]

  // Keyless joins cannot guarantee the original probe ordering. Hybrid join fallback no
  // longer breaks probe ordering when requiredReservedOrder is set, since the native
  // operator reserves it internally in that case (see auron.proto's
  // HashJoinExecNode.required_reserved_order), so only fall back to Nil otherwise.
  protected def reservedOutputOrdering(computeOrdering: => Seq[SortOrder]): Seq[SortOrder] = {
    if ((leftKeys.isEmpty && rightKeys.isEmpty) ||
      (!requiredReservedOrder && SparkAuronConfiguration.HYBRID_JOIN_ENABLE.get())) {
      Nil
    } else {
      computeOrdering
    }
  }

  // Skip residual conditions with subqueries, which haven't run yet when EXPLAIN converts them.
  override protected def nativeExprs = nativeJoinOn ++ condition
    .filterNot(_.find(_.isInstanceOf[ExecSubqueryExpression]).isDefined)
    .map(NativeConverters.convertJoinFilter(_, left.output, right.output))

  // check whether native converting is supported
  nativeSchema
  nativeJoinOn
  nativeJoinType
  nativeBuildSide

  override def doExecuteNative(): NativeRDD = {
    val leftRDD = NativeHelper.executeNative(left)
    val rightRDD = NativeHelper.executeNative(right)
    val nativeMetrics = SparkMetricNode(metrics, leftRDD.metrics :: rightRDD.metrics :: Nil)
    val nativeJoinOn = this.nativeJoinOn
    val nativeJoinType = this.nativeJoinType
    val nativeJoinFilter = this.nativeJoinFilter
    val nativeBuildSide = this.nativeBuildSide
    val nativeSchema = this.nativeSchema

    val (partitions, partitioner) = if (joinType != RightOuter) {
      (leftRDD.partitions, leftRDD.partitioner)
    } else {
      (rightRDD.partitions, rightRDD.partitioner)
    }
    val dependencies = Seq(new OneToOneDependency(leftRDD), new OneToOneDependency(rightRDD))
    val nativePartitions = partitions.map { p =>
      NativePartition[(Partition, Partition)](
        p.index,
        (leftRDD.partitions(p.index), rightRDD.partitions(p.index)))
    }

    new NativeRDD(
      sparkContext,
      nativeMetrics,
      rddPartitions = nativePartitions.toArray,
      partitioner,
      dependencies,
      leftRDD.isShuffleReadFull && rightRDD.isShuffleReadFull,
      (partition, taskContext) => {
        val (leftPartition, rightPartition) =
          partition.asInstanceOf[NativePartition[(Partition, Partition)]].payload
        val leftChild = leftRDD.nativePlan(leftPartition, taskContext)

        val rightChild = rightRDD.nativePlan(rightPartition, taskContext)

        val hashJoinExec = pb.HashJoinExecNode
          .newBuilder()
          .setSchema(nativeSchema)
          .setLeft(leftChild)
          .setRight(rightChild)
          .setJoinType(nativeJoinType)
          .addAllOn(nativeJoinOn.asJava)
          .setBuildSide(nativeBuildSide)
          .setRequiredReservedOrder(requiredReservedOrder)
        nativeJoinFilter.foreach(hashJoinExec.setFilter)
        pb.PhysicalPlanNode.newBuilder().setHashJoin(hashJoinExec).build()
      },
      friendlyName = "NativeRDD.ShuffledHashJoin")
  }
}
