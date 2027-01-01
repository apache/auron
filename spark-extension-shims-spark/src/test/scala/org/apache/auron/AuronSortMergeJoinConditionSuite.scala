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

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.LessThan
import org.apache.spark.sql.catalyst.plans.ExistenceJoin
import org.apache.spark.sql.execution.auron.plan.NativeSortMergeJoinBase
import org.apache.spark.sql.execution.joins.SortMergeJoinExec

import org.apache.auron.util.AuronTestUtils

class AuronSortMergeJoinConditionSuite extends AuronJoinConditionTestBase {
  private def withSortMergeJoin(f: => Unit): Unit = withSortMergeJoinConf(withJoinInputs(f))

  private def withSortMergeJoinConf(f: => Unit): Unit = {
    withSparkConf("spark.auron.forceShuffledHashJoin" -> "false") {
      withSQLConf(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.autoBroadcastJoinThreshold" -> "-1",
        "spark.sql.shuffle.partitions" -> "2") {
        f
      }
    }
  }

  for (joinType <- Seq(
      "inner",
      "left outer",
      "right outer",
      "full outer",
      "left semi",
      "left anti")) {
    test(s"SMJ $joinType evaluates residual conditions before marking matches") {
      withSortMergeJoin {
        checkJoinPlan(
          s"""
            |SELECT /*+ MERGE(l, r) */ *
            |FROM condition_left l $joinType JOIN condition_right r
            |ON l.k = r.k AND l.v < r.v
            |""".stripMargin,
          _.isInstanceOf[NativeSortMergeJoinBase])
      }
    }
  }

  test("SMJ existence condition and condition-only columns") {
    withSortMergeJoin {
      // OR preserves an ExistenceJoin without projecting EXISTS, unsupported by Spark 3.0.
      for (predicate <- Seq("EXISTS", "NOT EXISTS")) {
        checkJoinPlan(
          s"""
            |SELECT l.k FROM condition_left l
            |WHERE l.k = 3 OR $predicate (
            |  SELECT 1 FROM condition_right r WHERE l.k = r.k AND l.v < r.v)
            |""".stripMargin,
          {
            case join: NativeSortMergeJoinBase =>
              join.productIterator.exists(_.isInstanceOf[ExistenceJoin]) &&
              join.expressions.exists(_.isInstanceOf[LessThan])
            case _ => false
          })
      }
    }
  }

  test("SMJ falls back for timestamp bounds with day-time intervals") {
    if (AuronTestUtils.isSparkV32OrGreater) {
      withSortMergeJoinConf {
        withSQLConf("spark.sql.session.timeZone" -> "UTC", "spark.sql.ansi.enabled" -> "true") {
          val inputs = """
            |SELECT /*+ MERGE(l, r) */ l.id
            |FROM VALUES (0, 1, TIMESTAMP '2026-01-02'),
            |            (1, 1, TIMESTAMP '2026-01-02 00:02:00'),
            |            (2, 1, TIMESTAMP '2026-01-02 00:02:00.000001'),
            |            (3, 1, TIMESTAMP '2026-01-01'),
            |            (4, 1, TIMESTAMP '2025-12-31 23:59:59.999999'),
            |            (5, 1, CAST(NULL AS TIMESTAMP)),
            |            (6, 2, TIMESTAMP '2026-01-02'),
            |            (7, 3, TIMESTAMP '2026-01-02') AS l(id, k, ts)
            |JOIN VALUES (1, TIMESTAMP '2026-01-02', '2026-01-01'),
            |            (2, CAST(NULL AS TIMESTAMP), '2026-01-01'),
            |            (3, TIMESTAMP '2026-01-02', 'invalid') AS r(k, ts, s)
            |ON l.k = r.k AND
            |""".stripMargin

          def checkFallback(predicate: String, expected: Seq[Int]): Unit = {
            for ((enabled, singleChild) <- Seq((false, false), (true, false), (true, true))) {
              withSQLConf(
                "spark.auron.enable" -> enabled.toString,
                "spark.auron.udf.singleChildFallback.enabled" -> singleChild.toString) {
                val df = sql(inputs + predicate)
                checkAnswer(df, expected.map(Row(_)))
                val plan = df.queryExecution.executedPlan
                val join = plan.collectFirst { case j: SortMergeJoinExec => j }
                assert(join.exists(_.condition.isDefined), plan)
              }
            }
          }

          checkJoinPlan(inputs + "l.ts >= r.ts", _.isInstanceOf[NativeSortMergeJoinBase])
          checkFallback("l.ts >= r.ts AND l.ts <= r.ts + INTERVAL '2' MINUTE", Seq(0, 1, 7))
          checkFallback("l.ts <= r.ts AND l.ts >= r.ts - INTERVAL '1' DAY", Seq(0, 3, 7))
          if (AuronTestUtils.isSparkV35OrGreater) {
            // The first bound accepts row 7. Its invalid cast must stay inside TRY.
            checkFallback(
              "l.ts <= r.ts + INTERVAL '2' MINUTE AND " +
                "l.ts <= try_add(CAST(r.s AS TIMESTAMP), INTERVAL '1' DAY)",
              Seq(0, 3, 4))
          }
        }
      }
    }
  }

  test("SMJ outer residual condition respects the configuration switch") {
    withSortMergeJoin {
      withSQLConf("spark.auron.enable.native.join.condition" -> "false") {
        checkJoinPlan(
          """
            |SELECT /*+ MERGE(l, r) */ *
            |FROM condition_left l LEFT OUTER JOIN condition_right r
            |ON l.k = r.k AND l.v < r.v
            |""".stripMargin,
          _.isInstanceOf[NativeSortMergeJoinBase],
          native = false)
      }
    }
  }
}
