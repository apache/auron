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
      for (col <- Seq("d", "f")) {
        checkSparkAnswerAndOperator(s"select id, $col from v1 order by $col asc nulls first, id")
        checkSparkAnswerAndOperator(s"select id, $col from v1 order by $col asc nulls last, id")
        checkSparkAnswerAndOperator(s"select id, $col from v1 order by $col desc nulls first, id")
        checkSparkAnswerAndOperator(s"select id, $col from v1 order by $col desc nulls last, id")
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

  test("top-k of NaN and signed zero across partitions like Spark") {
    withFloatView(fileA, fileB) {
      withSQLConf("spark.auron.enable" -> "false") {
        assert(spark.table("t1").rdd.getNumPartitions == 2)
      }
      // A root limit merges partial results on the driver, and a nested limit merges natively.
      checkSparkAnswerAndOperator("select id, d from v1 order by d, id limit 4")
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
    withSQLConf("spark.sql.autoBroadcastJoinThreshold" -> "-1") {
      withFloatView(fileA, fileB) {
        checkSparkAnswerAndOperator(
          "select a.id, b.id from v1 a join v1 b on a.d = b.d where a.d is not null")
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
