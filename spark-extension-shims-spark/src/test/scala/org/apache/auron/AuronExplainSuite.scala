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

import org.apache.spark.sql.{AuronQueryTest, DataFrame}
import org.apache.spark.sql.auron.NativeSupports
import org.apache.spark.sql.execution.{FormattedMode, SparkPlan}
import org.apache.spark.sql.execution.auron.plan._

import org.apache.auron.util.SparkVersionUtil

class AuronExplainSuite extends AuronQueryTest with BaseAuronSQLSuite with AuronSQLTestHelper {

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.udf.register("jvm_udf", (s: String) => s + "!")
    sql("CREATE TABLE t_explain USING parquet AS SELECT 'x' AS a, 'y' AS b, 1 AS k")
  }

  override def afterAll(): Unit = {
    sql("DROP TABLE IF EXISTS t_explain")
    super.afterAll()
  }

  /** Returns the JVM expressions lines of the native operators matching `isOperator`. */
  private def jvmExpressionsLines(
      df: DataFrame)(isOperator: SparkPlan => Boolean): Seq[String] = {
    val plan = df.queryExecution.executedPlan
    val operators = collect(plan) { case op: NativeSupports if isOperator(op) => op }
    assert(operators.nonEmpty, s"operator not found in:\n$plan")
    operators.flatMap(
      _.verboseStringWithOperatorId().linesIterator.filter(_.startsWith("JVM expressions")))
  }

  private def withJvmFallback(f: => Unit): Unit =
    withSQLConf("spark.auron.udf.singleChildFallback.enabled" -> "true")(f)

  test("lists JVM expressions in a project") {
    withJvmFallback {
      val single = checkSparkAnswerAndOperator("SELECT upper(jvm_udf(a)) FROM t_explain")
      assert(
        jvmExpressionsLines(single)(_.isInstanceOf[NativeProjectBase])
          .exists(_.startsWith("JVM expressions [1]: [jvm_udf(a#")))
      assert(
        single.queryExecution
          .explainString(FormattedMode)
          .contains("JVM expressions [1]: [jvm_udf(a#"))

      val two = checkSparkAnswerAndOperator("SELECT jvm_udf(a), jvm_udf(b) FROM t_explain")
      assert(
        jvmExpressionsLines(two)(_.isInstanceOf[NativeProjectBase])
          .exists(_.startsWith("JVM expressions [2]: ")))
    }
  }

  test("omits the line when all expressions are native") {
    withJvmFallback {
      val df = checkSparkAnswerAndOperator("SELECT upper(a) FROM t_explain")
      assert(jvmExpressionsLines(df)(_.isInstanceOf[NativeProjectBase]).isEmpty)
      assert(!df.queryExecution.explainString(FormattedMode).contains("JVM expressions"))
    }
  }

  test("reports when JVM expressions can't be rendered") {
    var df: DataFrame = null
    withJvmFallback {
      df = checkSparkAnswerAndOperator("SELECT jvm_udf(a) FROM t_explain")
    }
    // Converting again without fallback fails, which EXPLAIN reports instead of throwing.
    withSQLConf("spark.auron.udf.singleChildFallback.enabled" -> "false") {
      assert(
        jvmExpressionsLines(df)(_.isInstanceOf[NativeProjectBase])
          .contains("JVM expressions: could not render"))
    }
  }

  test("lists JVM expressions in a filter") {
    withJvmFallback {
      val df = checkSparkAnswerAndOperator("SELECT a FROM t_explain WHERE jvm_udf(a) = 'x!'")
      assert(
        jvmExpressionsLines(df)(_.isInstanceOf[NativeFilterBase])
          .exists(_.startsWith("JVM expressions [1]: [jvm_udf(")))
    }
  }

  test("lists JVM expressions in a sort and a shuffle exchange") {
    withJvmFallback {
      withSQLConf("spark.sql.adaptive.enabled" -> "false") {
        val df = checkSparkAnswerAndOperator("SELECT a FROM t_explain ORDER BY jvm_udf(a)")
        assert(
          jvmExpressionsLines(df)(_.isInstanceOf[NativeSortBase])
            .exists(_.startsWith("JVM expressions [1]: [jvm_udf(")))
        assert(
          jvmExpressionsLines(df)(_.isInstanceOf[NativeShuffleExchangeBase])
            .exists(_.startsWith("JVM expressions [1]: [jvm_udf(")))
      }
    }
  }

  test("lists JVM expressions in a take ordered") {
    withJvmFallback {
      val df = checkSparkAnswerAndOperator("SELECT a FROM t_explain ORDER BY jvm_udf(a) LIMIT 1")
      assert(
        jvmExpressionsLines(df)(_.isInstanceOf[NativeTakeOrderedBase])
          .exists(_.startsWith("JVM expressions [1]: [jvm_udf(")))
    }
  }

  test("lists JVM expressions in a generate") {
    withJvmFallback {
      val df = checkSparkAnswer("SELECT explode(array(jvm_udf(a), b)) FROM t_explain")
      assert(
        jvmExpressionsLines(df)(_.isInstanceOf[NativeGenerateBase])
          .exists(_.startsWith("JVM expressions [1]: [")))
    }
  }

  test("lists an aggregate function evaluated in the JVM") {
    val df = checkSparkAnswer("SELECT stddev_pop(k) FROM t_explain")
    // Both the partial and final aggregates show their arguments.
    val lines = jvmExpressionsLines(df)(_.isInstanceOf[NativeAggBase])
    assert(
      lines.map(_.replaceAll("#\\d+", "#N")).sorted == Seq(
        "JVM expressions [1]: [stddev_pop(_c0#N)]",
        "JVM expressions [1]: [stddev_pop(cast(k#N as double))]"),
      lines)
  }

  test("lists a generator evaluated in the JVM") {
    val df = checkSparkAnswer("SELECT stack(2, a, b) FROM t_explain")
    assert(
      jvmExpressionsLines(df)(_.isInstanceOf[NativeGenerateBase])
        .exists(_.startsWith("JVM expressions [1]: [stack(")))
  }

  // NativeAggExec mixes in BaseAggregateExec, which overrides the EXPLAIN details.
  test("lists JVM expressions in an aggregate") {
    withJvmFallback {
      val df = checkSparkAnswer("SELECT sum(k) FILTER (WHERE jvm_udf(a) = 'x!') FROM t_explain")
      assert(
        jvmExpressionsLines(df)(_.isInstanceOf[NativeAggBase])
          .exists(_.startsWith("JVM expressions [1]: [jvm_udf(")))
    }
  }

  // The native join operators mix in Spark join traits that override the EXPLAIN details.
  private val joinQuery =
    "SELECT l.k FROM t_explain l JOIN t_explain r ON jvm_udf(l.a) = jvm_udf(r.a)"

  // By default, one JVM expression from each side's join key.
  private def assertJoinLine(
      df: DataFrame,
      count: Int = 2)(isJoin: SparkPlan => Boolean): Unit = {
    val lines = jvmExpressionsLines(df)(isJoin)
    assert(lines.exists(_.startsWith(s"JVM expressions [$count]: [jvm_udf(")), lines)
  }

  test("lists JVM expressions in a sort merge join") {
    withJvmFallback {
      withSparkConf("spark.auron.forceShuffledHashJoin" -> "false") {
        withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
          val df = checkSparkAnswerAndOperator(joinQuery)
          assertJoinLine(df)(_.isInstanceOf[NativeSortMergeJoinBase])
          // Each side's hash-partitioned exchange evaluates its join key.
          val exchangeLines = jvmExpressionsLines(df)(_.isInstanceOf[NativeShuffleExchangeBase])
          assert(
            exchangeLines.size == 2 &&
              exchangeLines.forall(_.startsWith("JVM expressions [1]: [jvm_udf(")),
            exchangeLines)
        }
      }
    }
  }

  test("lists JVM expressions in a join condition") {
    // Spark 3.0/3.1 keep joins with a JVM condition in Spark.
    assume(SparkVersionUtil.SPARK_RUNTIME_VERSION >= "3.2")
    withJvmFallback {
      withSparkConf("spark.auron.forceShuffledHashJoin" -> "false") {
        withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
          val df = checkSparkAnswerAndOperator(
            "SELECT l.k FROM t_explain l JOIN t_explain r ON l.k = r.k AND jvm_udf(l.a) <> r.b")
          assertJoinLine(df, count = 1)(_.isInstanceOf[NativeSortMergeJoinBase])
        }
      }
    }
  }

  test("lists JVM expressions in a shuffled hash join") {
    withJvmFallback {
      withSparkConf("spark.auron.forceShuffledHashJoin" -> "true") {
        withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
          assertJoinLine(checkSparkAnswerAndOperator(joinQuery))(
            _.isInstanceOf[NativeShuffledHashJoinBase])
        }
      }
    }
  }

  test("lists JVM expressions in a broadcast hash join") {
    withJvmFallback {
      val df =
        checkSparkAnswer("""SELECT /*+ BROADCAST(r) */ l.k FROM t_explain l JOIN t_explain r
          |ON jvm_udf(l.a) = jvm_udf(r.a)""".stripMargin)
      assertJoinLine(df)(_.isInstanceOf[NativeBroadcastJoinBase])
    }
  }
}
