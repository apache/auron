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
package org.apache.spark.sql.auron

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.ExistenceJoin
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.RightOuter
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.QueryStageExec

trait NativeSupports extends SparkPlan {
  protected def doExecuteNative(): NativeRDD

  override protected def doExecute(): RDD[InternalRow] = doExecuteNative()

  def executeNative(): NativeRDD = executeQuery {
    doExecuteNative()
  }

  def shuffleReadFull: Boolean = Shims.get.getRDDShuffleReadFull(this.doExecuteNative())

  /**
   * Estimated output size in bytes, used by forced shuffled hash join build-side selection so the
   * size walk can see through converted (native) operators down to runtime query stage
   * statistics.
   *
   * The default mirrors vanilla size accounting in
   * [[org.apache.spark.sql.catalyst.plans.logical.statsEstimation.SizeInBytesOnlyStatsPlanVisitor]]:
   * a unary operator keeps its child's size (visitUnaryNode) and multi-child operators sum their
   * children (visitUnion, and the distinct-keys branch of visitJoin). Operators that change
   * cardinality (joins) override this with the matching vanilla estimation rule.
   */
  def runtimeSize: Option[BigInt] = NativeSupports.sumRuntimeSizes(children)
}

object NativeSupports {

  /**
   * Output size of `plan`: the runtime statistics of a materialized query stage when available,
   * otherwise each operator's own `runtimeSize` estimate. Vanilla pass-through nodes (sorts,
   * adapters, shuffle readers, ...) resolve to their child.
   */
  def runtimeSizeOf(plan: SparkPlan): Option[BigInt] = plan match {
    case stage: QueryStageExec =>
      stage.computeStats().map(_.sizeInBytes).orElse(runtimeSizeOf(stage.plan))
    case native: NativeSupports => native.runtimeSize
    case unary if unary.children.size == 1 => runtimeSizeOf(unary.children.head)
    case _ => None
  }

  /**
   * Join output size, mirroring vanilla
   * [[org.apache.spark.sql.catalyst.plans.logical.statsEstimation.JoinEstimation]] cardinality
   * rules with both join keys assumed unique: the equi-join output is bounded by the smaller
   * input. Semi/anti/existence joins output left rows only, and outer joins keep at least their
   * preserved side.
   */
  def joinRuntimeSizeOf(
      joinType: JoinType,
      left: SparkPlan,
      right: SparkPlan,
      hasEquiKeys: Boolean): Option[BigInt] = {
    val leftSize = runtimeSizeOf(left)
    val rightSize = runtimeSizeOf(right)
    joinType match {
      case LeftSemi | LeftAnti | _: ExistenceJoin => leftSize
      case _ =>
        for (l <- leftSize; r <- rightSize) yield {
          val innerJoined = if (hasEquiKeys) l.min(r) else l * r
          joinType match {
            case LeftOuter => l.max(innerJoined)
            case RightOuter => r.max(innerJoined)
            case FullOuter => l.max(innerJoined) + r.max(innerJoined) - innerJoined
            case _ => innerJoined // Inner, Cross
          }
        }
    }
  }

  def sumRuntimeSizes(plans: Seq[SparkPlan]): Option[BigInt] = {
    if (plans.isEmpty) {
      None
    } else {
      val sizes = plans.map(runtimeSizeOf)
      if (sizes.exists(_.isEmpty)) None else Some(sizes.flatten.sum)
    }
  }
}
