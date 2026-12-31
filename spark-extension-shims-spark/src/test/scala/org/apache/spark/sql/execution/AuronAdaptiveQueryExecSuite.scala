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

import org.apache.spark.sql.AuronQueryTest

import org.apache.auron.{sparkverEnableMembers, AuronSQLTestHelper, BaseAuronSQLSuite}

@sparkverEnableMembers("3.5 / 4.0 / 4.1")
class AuronAdaptiveQueryExecSuite
    extends AuronQueryTest
    with BaseAuronSQLSuite
    with AuronSQLTestHelper {

  import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
  import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec}
  import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
  import org.apache.spark.sql.execution.exchange.Exchange
  import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLAdaptiveSQLMetricUpdates}
  import org.apache.spark.sql.internal.SQLConf
  import org.apache.spark.sql.test.SQLTestData.TestData
  import testImplicits._

  test("SPARK-35725: Support optimize skewed partitions in RebalancePartitions") {
    withTempView("v") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_OPTIMIZE_SKEWS_IN_REBALANCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {

        spark.sparkContext
          .parallelize((1 to 10).map(i => TestData(if (i > 4) 5 else i, i.toString)), 3)
          .toDF("c1", "c2")
          .createOrReplaceTempView("v")

        def checkPartitionNumber(
            query: String,
            skewedPartitionNumber: Int,
            totalNumber: Int): Unit = {
          val (_, adaptive) = runAdaptiveAndVerifyResult(query)
          val read = collect(adaptive) { case read: AQEShuffleReadExec =>
            read
          }
          assert(read.size == 1)
          assert(
            read.head.partitionSpecs.count(_.isInstanceOf[PartialReducerPartitionSpec]) ==
              skewedPartitionNumber)
          assert(read.head.partitionSpecs.size == totalNumber)
        }

        withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "100") {
          // partition size [0, 75, 45, 68, 34]
          checkPartitionNumber("SELECT /*+ REBALANCE(c1) */ * FROM v", 2, 4)
          checkPartitionNumber("SELECT /*+ REBALANCE */ * FROM v", 0, 3)
        }

        // no skewed partition should be optimized
        withSQLConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES.key -> "10000") {
          checkPartitionNumber("SELECT /*+ REBALANCE(c1) */ * FROM v", 0, 1)
        }
      }
    }
  }

  test("runtime filter estimates keep unknown predicates under negation") {
    import org.apache.spark.sql.auron.NativeSupports.filterSelectivity
    import org.apache.spark.sql.catalyst.expressions.{And, AttributeReference, EqualTo, Literal, Not, Or, StartsWith}
    import org.apache.spark.sql.types.StringType

    val name = AttributeReference("name", StringType)()
    val unknown = StartsWith(name, Literal("rare"))
    val known = EqualTo(name, Literal("common"))
    assert(filterSelectivity(Not(unknown)) == 1.0)
    assert(filterSelectivity(Not(And(known, unknown))) == 1.0)
    assert(filterSelectivity(Not(Or(known, unknown))) == filterSelectivity(Not(known)))
    assert(filterSelectivity(Not(known)) == 1 - filterSelectivity(known))
  }

  test("runtime limit estimates use output rows after the offset") {
    import org.apache.spark.sql.auron.{NativeRDD, NativeSupports}
    import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeReference, SortOrder}
    import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
    import org.apache.spark.sql.execution.auron.plan.{NativeCollectLimitExec, NativeGlobalLimitExec, NativeTakeOrderedExec}
    import org.apache.spark.sql.types.LongType

    val output = Seq(AttributeReference("id", LongType)())
    val childSize = EstimationUtils.getOutputSize(output, BigInt(Int.MaxValue) + 1)
    case class SizedInput(override val output: Seq[Attribute])
        extends LeafExecNode
        with NativeSupports {
      override def runtimeSize: Option[BigInt] = Some(childSize)
      override protected def doExecuteNative(): NativeRDD =
        throw new UnsupportedOperationException
    }
    val child = SizedInput(output)
    val ordering = Seq(SortOrder(output.head, Ascending))
    val offset = 100000
    val expectedSize = EstimationUtils.getOutputSize(output, 10)
    val plans = Seq(
      GlobalLimitExec(offset + 10, child, offset),
      CollectLimitExec(offset + 10, child, offset),
      TakeOrderedAndProjectExec(offset + 10, ordering, output, child, offset),
      NativeGlobalLimitExec(offset + 10, offset, child),
      NativeCollectLimitExec(offset + 10, offset, child),
      NativeTakeOrderedExec(offset + 10, offset, ordering, child))
    plans.foreach(plan => assert(NativeSupports.runtimeSizeOf(plan).contains(expectedSize)))
    assert(NativeSupports.runtimeSizeOf(GlobalLimitExec(-1, child, offset)).contains(childSize))
    assert(NativeGlobalLimitExec(-1, offset, child).runtimeSize.contains(childSize))
  }

  test("forced shuffled hash join reads runtime sizes through native shuffle wrappers") {
    import org.apache.spark.sql.Row
    import org.apache.spark.sql.auron.AuronConverters.ForceNativeExecutionWrapperBase
    import org.apache.spark.sql.auron.join.JoinBuildSides.JoinBuildRight
    import org.apache.spark.sql.execution.auron.plan.NativeShuffledHashJoinBase

    withSparkConf("spark.auron.forceShuffledHashJoin" -> "true") {
      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.COALESCE_PARTITIONS_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "5",
        SQLConf.COALESCE_PARTITIONS_MIN_PARTITION_NUM.key -> "1") {
        withTable("runtime_build_left", "runtime_build_right") {
          sql("CREATE TABLE runtime_build_left USING parquet AS SELECT id FROM range(1000)")
          sql("""
              |CREATE TABLE runtime_build_right USING parquet AS
              |SELECT id, id % 100000 AS marker FROM range(100000)
              |""".stripMargin)
          val df = sql("""
              |SELECT /*+ MERGE(l, r) */ l.id
              |FROM runtime_build_left l JOIN runtime_build_right r ON l.id = r.id
              |WHERE r.marker = 0
              |""".stripMargin)
          checkAnswer(df, Seq(Row(0L)))
          val plan = df.queryExecution.executedPlan
            .asInstanceOf[AdaptiveSparkPlanExec]
            .executedPlan
          val joins = collect(plan) { case join: NativeShuffledHashJoinBase => join }
          assert(joins.size == 1, s"expected one native shuffled hash join:\n$plan")
          assert(joins.head.productIterator.contains(JoinBuildRight), s"wrong build side:\n$plan")
          assert(collect(plan) { case read: AQEShuffleReadExec => read }.nonEmpty)
          assert(collect(plan) { case wrapper: ForceNativeExecutionWrapperBase =>
            wrapper
          }.nonEmpty)
        }
      }
    }
  }

  private def runAdaptiveAndVerifyResult(query: String): (SparkPlan, SparkPlan) = {
    var finalPlanCnt = 0
    var hasMetricsEvent = false
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = {
        event match {
          case SparkListenerSQLAdaptiveExecutionUpdate(_, _, sparkPlanInfo) =>
            if (sparkPlanInfo.simpleString.startsWith("AdaptiveSparkPlan isFinalPlan=true")) {
              finalPlanCnt += 1
            }
          case _: SparkListenerSQLAdaptiveSQLMetricUpdates =>
            hasMetricsEvent = true
          case _ => // ignore other events
        }
      }
    }
    spark.sparkContext.addSparkListener(listener)

    val dfAdaptive = sql(query)
    val planBefore = dfAdaptive.queryExecution.executedPlan
    assert(planBefore.toString.startsWith("AdaptiveSparkPlan isFinalPlan=false"))
    val result = dfAdaptive.collect()
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(query)
      checkAnswer(df, result)
    }
    val planAfter = dfAdaptive.queryExecution.executedPlan
    assert(planAfter.toString.startsWith("AdaptiveSparkPlan isFinalPlan=true"))
    val adaptivePlan = planAfter.asInstanceOf[AdaptiveSparkPlanExec].executedPlan

    spark.sparkContext.listenerBus.waitUntilEmpty()
    // AQE will post `SparkListenerSQLAdaptiveExecutionUpdate` twice in case of subqueries that
    // exist out of query stages.
    val expectedFinalPlanCnt = adaptivePlan.find(_.subqueries.nonEmpty).map(_ => 2).getOrElse(1)
    assert(finalPlanCnt == expectedFinalPlanCnt)
    spark.sparkContext.removeSparkListener(listener)

    val expectedMetrics = findInMemoryTable(planAfter).nonEmpty ||
      subqueriesAll(planAfter).nonEmpty
    assert(hasMetricsEvent == expectedMetrics)

    val exchanges = adaptivePlan.collect { case e: Exchange =>
      e
    }
    assert(exchanges.isEmpty, "The final plan should not contain any Exchange node.")
    (dfAdaptive.queryExecution.sparkPlan, adaptivePlan)
  }

  private def findInMemoryTable(plan: SparkPlan): Seq[InMemoryTableScanExec] = {
    collect(plan) {
      case c: InMemoryTableScanExec
          if c.relation.cachedPlan.isInstanceOf[AdaptiveSparkPlanExec] =>
        c
    }
  }
}
