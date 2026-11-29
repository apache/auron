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
package org.apache.auron

import java.nio.ByteBuffer
import java.nio.ByteOrder

import org.apache.spark.SparkEnv
import org.apache.spark.TaskContext
import org.apache.spark.sql.Row
import org.apache.spark.sql.auron.NativeHelper
import org.apache.spark.sql.auron.Shims
import org.apache.spark.sql.auron.join.JoinBuildSides
import org.apache.spark.sql.auron.join.JoinBuildSides.{JoinBuildLeft, JoinBuildRight}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, SortOrder}
import org.apache.spark.sql.execution.SortExec
import org.apache.spark.sql.execution.auron.plan.NativeBroadcastExchangeExec
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins.BroadcastNestedLoopJoinExec
import org.apache.spark.sql.execution.joins.auron.plan.NativeBroadcastJoinExec

import org.apache.auron.jni.JniBridge
import org.apache.auron.util.AuronTestUtils

class AuronBroadcastNestedLoopJoinSuite extends AuronJoinConditionTestBase {
  import testImplicits._

  for ((joinType, buildAlias, native) <- Seq(
      ("inner", "l", true),
      ("inner", "r", true),
      ("left outer", "r", true),
      ("right outer", "l", true),
      ("left semi", "r", true),
      ("left anti", "r", true),
      // These return broadcast-side rows, so they need matches from every probe partition.
      ("left outer", "l", true),
      ("right outer", "r", true),
      ("left semi", "l", true),
      ("left anti", "l", true),
      ("full outer", "l", true),
      ("full outer", "r", true))) {
    test(s"conditional BNLJ $joinType building $buildAlias with multiple probe partitions") {
      withSQLConf(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.shuffle.partitions" -> "2",
        // Keep the explicit probe repartition below semi/anti joins.
        "spark.sql.optimizer.excludedRules" ->
          "org.apache.spark.sql.catalyst.optimizer.PushDownLeftSemiAntiJoin",
        "spark.auron.enable.bnlj" -> "true",
        "spark.auron.enable.broadcastExchange" -> "true") {
        withTempView("bnlj_left", "bnlj_right") {
          spark.sparkContext
            .parallelize(Seq[Integer](null, 0, 1, 3), 2)
            .toDF("k")
            .repartition(2)
            .createOrReplaceTempView("bnlj_left")
          spark.sparkContext
            .parallelize(Seq[Integer](null, 1, 2), 2)
            .toDF("k")
            .repartition(2)
            .createOrReplaceTempView("bnlj_right")

          val query = s"""
              |SELECT /*+ BROADCAST($buildAlias) */ *
              |FROM bnlj_left l $joinType JOIN bnlj_right r ON l.k < r.k
              |""".stripMargin
          val df = checkSparkAnswer(query)
          val plan = df.queryExecution.executedPlan
          val nativeJoin = collectFirst(plan) { case join: NativeBroadcastJoinExec => join }
          val sparkJoin = collectFirst(plan) { case join: BroadcastNestedLoopJoinExec => join }
          val expectedBuildSide = if (buildAlias == "l") JoinBuildLeft else JoinBuildRight
          if (native) {
            assert(nativeJoin.isDefined, plan.toString)
            assert(nativeJoin.get.leftKeys.isEmpty && nativeJoin.get.rightKeys.isEmpty)
            assert(nativeJoin.get.condition.isDefined)
            assert(nativeJoin.get.broadcastSide == expectedBuildSide)
            val probe = if (buildAlias == "l") nativeJoin.get.right else nativeJoin.get.left
            assert(NativeHelper.executeNative(probe).getNumPartitions == 2)
            val orderedProbe =
              SortExec(Seq(SortOrder(probe.output.head, Ascending)), global = false, probe)
            val orderedJoin = if (buildAlias == "l") {
              nativeJoin.get.copy(right = orderedProbe)
            } else {
              nativeJoin.get.copy(left = orderedProbe)
            }
            assert(orderedProbe.outputOrdering.nonEmpty)
            assert(orderedJoin.outputOrdering.isEmpty)
            assert(sparkJoin.isEmpty, plan.toString)
            // with the feature disabled, joins returning broadcast-side rows fall back
            withSQLConf("spark.auron.enable.bnlj.broadcastSideOutput" -> "false") {
              val fallbackPlan = checkSparkAnswer(query).queryExecution.executedPlan
              val returnsBroadcastRows =
                !JoinBuildSides.supportsBroadcastJoin(nativeJoin.get.joinType, expectedBuildSide)
              val fallbackJoin = collectFirst(fallbackPlan) {
                case join: NativeBroadcastJoinExec =>
                  join
              }
              assert(fallbackJoin.isEmpty == returnsBroadcastRows, fallbackPlan.toString)
            }
          } else {
            assert(nativeJoin.isEmpty, plan.toString)
            assert(sparkJoin.isDefined, plan.toString)
            assert(Shims.get.getJoinBuildSide(sparkJoin.get) == expectedBuildSide)
          }
        }
      }
    }
  }

  // Parquet tables, so that both sides are native scans. The right table is written as two
  // files, read as two partitions; an empty table is read as no partitions.
  private def withBnljTables(
      leftRows: Seq[Integer],
      rightRows: Seq[Integer])(f: => Unit): Unit = {
    withSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.sql.files.openCostInBytes" -> (128L * 1024 * 1024).toString,
      "spark.auron.enable.bnlj" -> "true",
      "spark.auron.enable.broadcastExchange" -> "true") {
      withTable("bnlj_left", "bnlj_right") {
        sql("CREATE TABLE bnlj_left (k INT) USING parquet")
        sql("CREATE TABLE bnlj_right (k INT) USING parquet")
        leftRows.toDF("k").coalesce(1).write.insertInto("bnlj_left")
        if (rightRows.nonEmpty) {
          rightRows.toDF("k").repartition(2).write.insertInto("bnlj_right")
        }
        f
      }
    }
  }

  private def nativeJoinBuildingLeft(
      df: org.apache.spark.sql.DataFrame): NativeBroadcastJoinExec = {
    val plan = df.queryExecution.executedPlan
    val join = collectFirst(plan) { case join: NativeBroadcastJoinExec => join }
    assert(join.exists(_.broadcastSide == JoinBuildLeft), plan.toString)
    join.get
  }

  // apache/auron#1807: a join returning broadcast-side rows must still return them when the
  // probe side has no partitions or no rows, or when the join has no condition.
  for ((probeName, rightRows, rightFilter, condition) <- Seq(
      ("no partitions", Seq.empty[Integer], "true", "l.k < r.k"),
      ("no rows", Seq[Integer](5, 6), "r.k < 0", "l.k < r.k"),
      ("no partitions", Seq.empty[Integer], "true", "true"),
      ("rows", Seq[Integer](2, null, 4), "true", "true"))) {
    test(s"BNLJ returning broadcast-side rows with a probe side with $probeName, ON $condition") {
      withBnljTables(Seq[Integer](null, 0, 1, 1, 3), rightRows) {
        val probe = s"(SELECT * FROM bnlj_right r WHERE $rightFilter)"
        for (joinType <- Seq("left anti", "left semi", "left outer", "full outer")) {
          val join = nativeJoinBuildingLeft(checkSparkAnswer(s"""
              |SELECT /*+ BROADCAST(l) */ *
              |FROM bnlj_left l $joinType JOIN $probe r ON $condition
              |""".stripMargin))
          val probePartitions = NativeHelper.executeNative(join.right).getNumPartitions
          assert((probePartitions == 0) == rightRows.isEmpty, join.toString)
        }
      }
    }
  }

  test("BNLJ shares its projected row broadcast with a Spark consumer") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      withJoinInputs {
        val df = checkSparkAnswer("""
            |SELECT /*+ BROADCAST(r) */ COUNT(*)
            |FROM condition_left l LEFT OUTER JOIN condition_right r
            |ON COALESCE(l.v, 0) < COALESCE(r.v, 0)
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan
        assert(
          collectFirst(plan) { case j: NativeBroadcastJoinExec => j }.isDefined,
          plan.toString)
        val exchange = collectFirst(plan) { case x: NativeBroadcastExchangeExec => x }.get
        val reused = ReusedExchangeExec(exchange.output, exchange)
        assert(exchange.output.length == 1)
        assert(NativeHelper.executeNative(reused).map(_.numFields).collect().toSet == Set(1))
        // On a native cache hit the task registers the reader but never opens it.
        val reader = exchange.doExecuteNative().nativePlanWrapper
        val unopenedReader = spark.sparkContext
          .parallelize(Seq(0), 1)
          .map(_ => reader.plan(null, TaskContext.get()).getIpcReader.getIpcProviderResourceId)
          .collect()
          .head
        assert(JniBridge.getResource(unopenedReader) == null)
        val rows = reused.executeBroadcast[Array[InternalRow]]().value
        assert(
          rows.map(r => if (r.isNullAt(0)) -1 else r.getInt(0)).sorted.toSeq ==
            Seq(-1, 2, 2, 4, 9, 10))
      }
    }
  }

  test("BNLJ residual condition respects the configuration switch") {
    withSQLConf(
      "spark.sql.adaptive.enabled" -> "false",
      "spark.auron.enable.native.join.condition" -> "false") {
      withJoinInputs {
        checkJoinPlan(
          """
            |SELECT /*+ BROADCAST(r) */ *
            |FROM condition_left l LEFT OUTER JOIN condition_right r ON l.v < r.v
            |""".stripMargin,
          _.isInstanceOf[NativeBroadcastJoinExec],
          native = false)
      }
    }
  }

  test("BNLJ coalesces tiny broadcast partitions while preserving a wide partition") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      withTempView("bnlj_tiny_build") {
        val wide = new scala.util.Random(0).alphanumeric.take(16384).mkString
        val build = (0 until 128).map(k => (k, "")) :+ (128 -> wide)
        spark.sparkContext
          .parallelize(build, 133)
          .toDF("k", "payload")
          .createOrReplaceTempView("bnlj_tiny_build")
        val df = sql("""
            |SELECT /*+ BROADCAST(r) */ l.k, r.k, r.payload
            |FROM VALUES (63), (126) AS l(k) LEFT JOIN bnlj_tiny_build r ON l.k < r.k
            |""".stripMargin)
        checkAnswer(
          df,
          for (l <- Seq(63, 126); (k, payload) <- build if l < k)
            yield Row(l, k, payload))
        val join = collectFirst(df.queryExecution.executedPlan) {
          case j: NativeBroadcastJoinExec =>
            j
        }.get
        val exchange = Shims.get
          .getUnderlyingBroadcast(join.right)
          .asInstanceOf[NativeBroadcastExchangeExec]
        val blocks = exchange.doExecuteBroadcastNative[Array[Array[Byte]]]().value
        assert(blocks.length == 2)
        assert(blocks.last.length > 4096)
        blocks.foreach { bytes =>
          assert(ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt == bytes.length - 4)
        }
      }
    }
  }

  for ((joinType, buildAlias) <- Seq(("inner", "l"), ("left outer", "r"))) {
    test(s"BNLJ $joinType building $buildAlias skips hash partitioning at the hybrid threshold") {
      withSparkConf(
        "spark.auron.hybrid.join.enable" -> "true",
        "spark.auron.hybrid.join.rows.threshold" -> "0") {
        withSQLConf(
          "spark.sql.adaptive.enabled" -> "false",
          "spark.sql.shuffle.partitions" -> "2") {
          withJoinInputs {
            val df = checkSparkAnswer(s"""
                |SELECT /*+ BROADCAST($buildAlias) */ *
                |FROM condition_left l $joinType JOIN condition_right r ON l.v < r.v
                |""".stripMargin)
            val plan = df.queryExecution.executedPlan
            val join = collectFirst(plan) { case native: NativeBroadcastJoinExec => native }
            assert(join.isDefined, plan.toString)
            assert(join.get.leftKeys.isEmpty && join.get.rightKeys.isEmpty)
            assert(join.get.metrics("hybrid_join_time").value == 0)
            assert(join.get.outputOrdering.isEmpty)
          }
        }
      }
    }
  }

  test("broadcast hash join ordering accounts for enabled hybrid join fallback") {
    withSQLConf("spark.sql.adaptive.enabled" -> "false") {
      withTempView("ordering_left", "ordering_right") {
        Seq((1, 0), (1, 1))
          .toDF("k", "v")
          .repartition(2)
          .createOrReplaceTempView("ordering_left")
        Seq((1, 0))
          .toDF("k", "v")
          .repartition(2)
          .createOrReplaceTempView("ordering_right")
        val df = sql("""
            |SELECT /*+ BROADCAST(r) */ *
            |FROM ordering_left l LEFT OUTER JOIN ordering_right r
            |ON l.k = r.k AND l.v > r.v
            |""".stripMargin)
        val plan = df.queryExecution.executedPlan
        val join = collectFirst(plan) { case native: NativeBroadcastJoinExec => native }
        assert(join.isDefined, plan.toString)
        assert(join.get.leftKeys.nonEmpty)
        val orderedProbe = SortExec(
          Seq(SortOrder(join.get.left.output.last, Ascending)),
          global = false,
          join.get.left)
        val orderedJoin = join.get.copy(left = orderedProbe)
        val conf = SparkEnv.get.conf
        val key = "spark.auron.hybrid.join.enable"
        val previous = conf.getOption(key)
        try {
          conf.set(key, "false")
          // Spark 3.0 HashJoin does not expose probe-side ordering.
          val expectedOrdering =
            if (AuronTestUtils.isSparkV31OrGreater) orderedProbe.outputOrdering else Nil
          assert(orderedJoin.outputOrdering == expectedOrdering)
          conf.set(key, "true")
          assert(orderedJoin.outputOrdering.isEmpty)
        } finally {
          previous match {
            case Some(value) => conf.set(key, value)
            case None => conf.remove(key)
          }
        }
      }
    }
  }
}
