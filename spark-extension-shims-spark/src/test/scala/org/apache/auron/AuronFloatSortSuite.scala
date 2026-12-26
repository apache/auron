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

import org.apache.spark.sql.AuronQueryTest
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning
import org.apache.spark.sql.execution.auron.plan.{NativeShuffleExchangeExec, NativeSortBase, NativeSortMergeJoinBase, NativeTakeOrderedBase, NativeWindowBase}

class AuronFloatSortSuite extends AuronQueryTest with BaseAuronSQLSuite with AuronSQLTestHelper {
  import testImplicits._

  // Rows are (id, k, d, neg). Negating NaN at query time produces a sign-bit NaN, as runtime
  // arithmetic such as sqrt(-1) does on x86. Parquet stores NaN in canonical form.
  private val fileA = Seq(
    (0, 0, Some(Double.NaN), true),
    (1, 1, Some(Double.NegativeInfinity), false),
    (2, 0, Some(-1.0), false),
    (3, 1, Some(Double.NaN), false),
    (4, 0, Some(0.0), false),
    (5, 0, Some(0.0), true))
  private val fileB = Seq(
    (6, 1, Some(1.0), false),
    (7, 0, Some(Double.PositiveInfinity), false),
    (8, 1, None, false),
    (9, 1, Some(0.0), true))

  private def withFloatView(
      files: Seq[(Int, Int, Option[Double], Boolean)]*)(f: => Unit): Unit = {
    withTable("t1") {
      files.foreach { rows =>
        rows.toDF("id", "k", "d", "neg").coalesce(1).write.mode("append").saveAsTable("t1")
      }
      sql(
        "create or replace temp view v1 as " +
          "select id, k, if(neg, -d, d) as d, cast(if(neg, -d, d) as float) as f from t1")
      f
    }
  }

  private def withLocalSort(f: => Unit): Unit = {
    withSQLConf("spark.sql.shuffle.partitions" -> "1") {
      withFloatView(fileA, fileB)(f)
    }
  }

  test("sort NaN and signed zero like Spark for double and float") {
    withLocalSort {
      withSQLConf("spark.auron.enable" -> "false") {
        val d = sql("select d from v1 where id = 0").head().getDouble(0)
        assert(java.lang.Double.doubleToRawLongBits(d) == 0xfff8000000000000L)
      }
      for {
        col <- Seq("d", "f")
        direction <- Seq("asc", "desc")
        nulls <- Seq("first", "last")
      } {
        val query = s"select id, $col from v1 order by $col $direction nulls $nulls, id"
        var expected = Seq.empty[Int]
        withSQLConf("spark.auron.enable" -> "false") {
          expected = sql(query).collect().map(_.getInt(0)).toSeq
        }
        val df = checkSparkAnswerAndOperator(query)
        assert(df.collect().map(_.getInt(0)).toSeq == expected)
        assert(collect(df.queryExecution.executedPlan) { case e: NativeSortBase => e }.nonEmpty)
      }
    }
  }

  test("sort preserves raw -0.0 bit pattern for multi-column and single-column float sorts") {
    withLocalSort {
      val multi = sql("select id, d, f from v1 order by d asc nulls first, id").collect()
      val zeroRows = multi.filter(r => !r.isNullAt(1) && r.getDouble(1) == 0.0)
      assert(zeroRows.map(_.getInt(0)).toSeq == Seq(4, 5, 9))
      assert(java.lang.Double.doubleToRawLongBits(zeroRows(0).getDouble(1)) == 0L)
      assert(
        java.lang.Double.doubleToRawLongBits(zeroRows(1).getDouble(1)) ==
          java.lang.Double.doubleToRawLongBits(-0.0d))
      assert(
        java.lang.Float.floatToRawIntBits(zeroRows(1).getFloat(2)) ==
          java.lang.Float.floatToRawIntBits(-0.0f))

      val singleDouble = sql("select d from v1 where id = 5 order by d").collect()
      assert(
        java.lang.Double.doubleToRawLongBits(singleDouble.head.getDouble(0)) ==
          java.lang.Double.doubleToRawLongBits(-0.0d))

      val singleFloat = sql("select f from v1 where id = 5 order by f").collect()
      assert(
        java.lang.Float.floatToRawIntBits(singleFloat.head.getFloat(0)) ==
          java.lang.Float.floatToRawIntBits(-0.0f))
    }
  }

  test("range-partitioned sort of NaN and signed zero like Spark") {
    val values = (10 until 210).map(i => (i, i % 2, Some(i - 110.0), false))
    withSQLConf("spark.sql.shuffle.partitions" -> "4", "spark.sql.adaptive.enabled" -> "false") {
      withFloatView(fileA ++ fileB ++ values) {
        for {
          col <- Seq("d", "f")
          direction <- Seq("asc", "desc")
          nulls <- Seq("first", "last")
        } {
          val query = s"select id, d, f from v1 order by $col $direction nulls $nulls, id"
          var expectedIds = Seq.empty[Int]
          withSQLConf("spark.auron.enable" -> "false") {
            expectedIds = sql(query).collect().map(_.getInt(0)).toSeq
          }
          val df = checkSparkAnswerAndOperator(query)
          assert(df.collect().map(_.getInt(0)).toSeq == expectedIds)
          val exchanges = collect(df.queryExecution.executedPlan) {
            case e: NativeShuffleExchangeExec
                if e.outputPartitioning.isInstanceOf[RangePartitioning] =>
              e
          }
          assert(exchanges.nonEmpty)
          assert(exchanges.exists(_.numPartitions > 1))
          val populatedPartitions = df.rdd
            .mapPartitionsWithIndex { (index, rows) =>
              if (rows.hasNext) Iterator(index) else Iterator.empty
            }
            .collect()
          assert(populatedPartitions.length > 1)
        }
      }
    }
  }

  test("top-k of NaN and signed zero across partitions like Spark") {
    withFloatView(fileA, fileB) {
      withSQLConf("spark.auron.enable" -> "false") {
        assert(spark.table("t1").rdd.getNumPartitions == 2)
      }
      // A root limit merges partial results on the driver, and a nested limit merges natively.
      val top = checkSparkAnswerAndOperator("select id, d from v1 order by d, id limit 4")
      assert(collect(top.queryExecution.executedPlan) { case e: NativeTakeOrderedBase =>
        e
      }.nonEmpty)
      checkSparkAnswerAndOperator("select id, d from v1 order by d desc nulls last, id limit 4")
      checkSparkAnswerAndOperator("select id, f from v1 order by f, id limit 4")
      checkSparkAnswerAndOperator(
        "select * from (select id, d from v1 order by d, id limit 4) where id >= 0")
      checkSparkAnswerAndOperator(
        "select * from (select id, d from v1 order by d desc nulls last, id limit 4) " +
          "where id >= 0")
    }
  }

  test("sort-merge join on NaN and signed zero keys like Spark") {
    withSparkConf("spark.auron.forceShuffledHashJoin" -> "false") {
      withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
        withFloatView(fileA, fileB) {
          val df = checkSparkAnswerAndOperator(
            "select a.id, b.id from v1 a join v1 b on a.d = b.d where a.d is not null")
          assert(collect(df.queryExecution.executedPlan) { case e: NativeSortMergeJoinBase =>
            e
          }.nonEmpty)
        }
      }
    }
  }

  test("floating-point window keys fall back after native sort") {
    for (adaptive <- Seq("false", "true")) {
      withSQLConf(
        "spark.auron.enable.window" -> "true",
        "spark.sql.adaptive.enabled" -> adaptive,
        "spark.sql.shuffle.partitions" -> "2") {
        withFloatView(fileA, fileB) {
          val queries = Seq(
            "select id, rank() over (order by d) as r from v1",
            "select id, rank() over (partition by f order by id) as r from v1",
            "select id, rank() over (order by named_struct('d', d)) as r from v1",
            "select * from (select id, k, row_number() over " +
              "(partition by k order by d, id) as r from v1) where r <= 2")
          queries.foreach { query =>
            val df = checkSparkAnswer(query)
            val plan = stripAQEPlan(df.queryExecution.executedPlan)
            assert(plan.collectFirst { case _: NativeWindowBase => true }.isEmpty, plan.toString)
            assert(plan.collectFirst { case _: NativeSortBase => true }.nonEmpty, plan.toString)
            assert(plan.collectFirst { case p if p.nodeName == "Window" => true }.nonEmpty)
            if (query.contains("row_number()")) {
              val limits = plan.collect { case p if p.nodeName == "WindowGroupLimit" => p }
              assert(limits.exists(_.toString.contains("Partial")), plan.toString)
              assert(limits.exists(_.toString.contains("Final")), plan.toString)
            }
          }
        }
      }
    }
  }

  test("sort nested struct and array keys containing NaN and signed zero like Spark") {
    withLocalSort {
      checkSparkAnswerAndOperator(
        "select id, named_struct('d', d) as s from v1 order by s asc nulls first, id")
      checkSparkAnswerAndOperator(
        "select id, named_struct('d', d) as s from v1 order by s desc nulls last, id")
      checkSparkAnswerAndOperator(
        "select id, array(d) as a from v1 order by a asc nulls first, id")
      checkSparkAnswerAndOperator(
        "select id, array(d) as a from v1 order by a desc nulls last, id")
    }
  }
}
