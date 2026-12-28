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
import org.apache.spark.sql.catalyst.expressions.And
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.EqualNullSafe
import org.apache.spark.sql.catalyst.expressions.EqualTo
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.GreaterThan
import org.apache.spark.sql.catalyst.expressions.GreaterThanOrEqual
import org.apache.spark.sql.catalyst.expressions.In
import org.apache.spark.sql.catalyst.expressions.InSet
import org.apache.spark.sql.catalyst.expressions.IsNotNull
import org.apache.spark.sql.catalyst.expressions.IsNull
import org.apache.spark.sql.catalyst.expressions.LessThan
import org.apache.spark.sql.catalyst.expressions.LessThanOrEqual
import org.apache.spark.sql.catalyst.expressions.Not
import org.apache.spark.sql.catalyst.expressions.Or
import org.apache.spark.sql.catalyst.plans.ExistenceJoin
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.RightOuter
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.execution.CollectLimitExec
import org.apache.spark.sql.execution.ExpandExec
import org.apache.spark.sql.execution.FilterExec
import org.apache.spark.sql.execution.GenerateExec
import org.apache.spark.sql.execution.GlobalLimitExec
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.TakeOrderedAndProjectExec
import org.apache.spark.sql.execution.adaptive.QueryStageExec
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec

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
   * a unary operator keeps its child's size scaled by the output row width (visitUnaryNode) and
   * multi-child operators sum their children (visitUnion). Operators that change cardinality
   * (joins, aggregates, limits, expands, generates) override this with the matching vanilla
   * estimation rule.
   */
  def runtimeSize: Option[BigInt] = NativeSupports.defaultRuntimeSize(this)
}

object NativeSupports {

  /**
   * Output size of `plan`: the runtime statistics of a materialized query stage when available,
   * otherwise each operator's own `runtimeSize` estimate. Vanilla nodes follow the matching
   * [[org.apache.spark.sql.catalyst.plans.logical.statsEstimation.SizeInBytesOnlyStatsPlanVisitor]]
   * rule, so a size seen through an operator chain stays comparable with Spark's own accounting.
   */
  def runtimeSizeOf(plan: SparkPlan): Option[BigInt] = plan match {
    case stage: QueryStageExec =>
      stage.computeStats().map(_.sizeInBytes).orElse(runtimeSizeOf(stage.plan))
    case native: NativeSupports => native.runtimeSize
    case plan: GlobalLimitExec =>
      val (limit, offset) = Shims.get.getLimitAndOffset(plan)
      limitRuntimeSize(limit, offset, plan.output, plan.child)
    case plan: CollectLimitExec =>
      val (limit, offset) = Shims.get.getLimitAndOffset(plan)
      limitRuntimeSize(limit, offset, plan.output, plan.child)
    case plan: TakeOrderedAndProjectExec =>
      val (limit, offset) = Shims.get.getLimitAndOffset(plan)
      limitRuntimeSize(limit, offset, plan.output, plan.child)
    // visitExpand: one output row per input row per projection.
    case expand: ExpandExec =>
      visitUnaryNode(expand, runtimeSizeOf(expand.child)).map(_ * expand.projections.length)
    // visitGenerate: default(p) keeps the child's size.
    case generate: GenerateExec => runtimeSizeOf(generate.child)
    // visitUnaryNode, then the condition's selectivity.
    case filter: FilterExec => filterRuntimeSize(filter.condition, filter)
    // visitAggregate: an aggregate without grouping always outputs exactly one row.
    case agg: BaseAggregateExec if agg.groupingExpressions.isEmpty =>
      Some(oneRowRuntimeSize(agg.output))
    case unary if unary.children.size == 1 =>
      visitUnaryNode(unary, runtimeSizeOf(unary.children.head))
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

  /** Estimate of a node that is not one of the cardinality-changing operators above. */
  def defaultRuntimeSize(plan: SparkPlan): Option[BigInt] = plan.children match {
    case Seq() => None
    case Seq(child) => visitUnaryNode(plan, runtimeSizeOf(child))
    case children => sumRuntimeSizes(children) // visitUnion
  }

  /**
   * Filter output size: the child's size scaled by the output row width (visitUnaryNode), then by
   * the condition's selectivity (see [[filterSelectivity]]).
   */
  def filterRuntimeSize(condition: Expression, plan: SparkPlan): Option[BigInt] = {
    defaultRuntimeSize(plan).map(size => applySelectivity(size, filterSelectivity(condition)))
  }

  // PostgreSQL selectivity defaults for a condition without column statistics
  // (src/include/utils/selfuncs.h, src/backend/utils/adt/selfuncs.c).
  private val PgDefaultEqSel = 0.005 // DEFAULT_EQ_SEL = 1 / DEFAULT_NUM_DISTINCT
  private val PgDefaultInequalitySel = 1.0 / 3.0 // DEFAULT_INEQUALITY_SEL
  private val PgNullFreq = 0.01 // NULL_FREQ

  /**
   * Selectivity of `condition`, mirroring PostgreSQL's clause selectivity estimates for a
   * predicate that has no column statistics: an inequality keeps 1/3 of the rows, an equality
   * 1/DEFAULT_NUM_DISTINCT, a null test NULL_FREQ, and an IN list is an OR of equalities.
   * Conjunctions multiply and disjunctions combine like PostgreSQL's clauselist_selectivity. A
   * condition PostgreSQL would not estimate keeps the whole input.
   */
  def filterSelectivity(condition: Expression): Double =
    filterSelectivity(condition, negated = false)

  private def filterSelectivity(condition: Expression, negated: Boolean): Double =
    condition match {
      case Not(child) => filterSelectivity(child, !negated)
      case And(lhs, rhs) =>
        val left = filterSelectivity(lhs, negated)
        val right = filterSelectivity(rhs, negated)
        if (negated) orSelectivity(left, right) else left * right
      case Or(lhs, rhs) =>
        val left = filterSelectivity(lhs, negated)
        val right = filterSelectivity(rhs, negated)
        if (negated) left * right else orSelectivity(left, right)
      case predicate =>
        val selectivity = predicate match {
          case _: EqualTo | _: EqualNullSafe => Some(PgDefaultEqSel)
          case _: LessThan | _: LessThanOrEqual | _: GreaterThan | _: GreaterThanOrEqual =>
            Some(PgDefaultInequalitySel)
          case In(_, list) => Some(orOfEqualities(list.length))
          case InSet(_, set) => Some(orOfEqualities(set.size))
          case IsNull(_) => Some(PgNullFreq)
          case IsNotNull(_) => Some(1 - PgNullFreq)
          case _ => None
        }
        selectivity.map(value => if (negated) 1 - value else value).getOrElse(1.0)
    }

  private def orSelectivity(left: Double, right: Double): Double =
    1 - (1 - left) * (1 - right)

  /** Selectivity of `count` equality tests OR-ed together, each keeping [[PgDefaultEqSel]]. */
  private def orOfEqualities(count: Int): Double = {
    1 - math.pow(1 - PgDefaultEqSel, count.toDouble)
  }

  private def applySelectivity(size: BigInt, selectivity: Double): BigInt = {
    val scaled = BigDecimal(size) * selectivity
    if (scaled < 1) BigInt(1) else scaled.toBigInt
  }

  def limitRuntimeSize(
      limit: Int,
      offset: Int,
      output: Seq[Attribute],
      child: SparkPlan): Option[BigInt] = {
    val childSize = runtimeSizeOf(child)
    if (limit >= 0) {
      val limitSize =
        EstimationUtils.getOutputSize(output, outputRowCount = (limit - offset).max(0))
      childSize.map(_.min(limitSize))
    } else {
      visitUnaryNode(output, child.output, childSize)
    }
  }

  /** Size of one output row, i.e. [[EstimationUtils.getOutputSize]] for a single row. */
  def oneRowRuntimeSize(output: Seq[Attribute]): BigInt = {
    EstimationUtils.getOutputSize(output, outputRowCount = 1)
  }

  /**
   * Size of an operator that keeps its child's rows, scaled by the output row width. Mirrors
   * visitUnaryNode.
   */
  private def visitUnaryNode(plan: SparkPlan, childSize: Option[BigInt]): Option[BigInt] = {
    visitUnaryNode(plan.output, plan.children.head.output, childSize)
  }

  private def visitUnaryNode(
      output: Seq[Attribute],
      childOutput: Seq[Attribute],
      childSize: Option[BigInt]): Option[BigInt] = {
    val childRowSize = EstimationUtils.getSizePerRow(childOutput)
    val outputRowSize = EstimationUtils.getSizePerRow(output)
    childSize.map { size =>
      val sizeInBytes = (size * outputRowSize) / childRowSize
      // sizeInBytes can't be zero, or sizeInBytes of a binary node will also be zero.
      if (sizeInBytes == 0) BigInt(1) else sizeInBytes
    }
  }
}
