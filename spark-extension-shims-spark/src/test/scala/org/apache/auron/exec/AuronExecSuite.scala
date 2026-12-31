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
package org.apache.auron.exec

import org.apache.spark.sql.AuronQueryTest
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference}
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.expressions.PercentRank
import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.catalyst.expressions.WindowExpression
import org.apache.spark.sql.catalyst.expressions.WindowSpecDefinition
import org.apache.spark.sql.execution.auron.plan.{NativeCollectLimitExec, NativeGlobalLimitExec, NativeLocalLimitExec, NativeTakeOrderedExec}
import org.apache.spark.sql.execution.auron.plan.NativeWindowExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, DoubleType, FloatType, IntegerType, MapType, StringType, StructField, StructType}

import org.apache.auron.BaseAuronSQLSuite
import org.apache.auron.util.AuronTestUtils

class AuronExecSuite extends AuronQueryTest with BaseAuronSQLSuite {

  test("native windows reject floating-point partition and ordering keys") {
    val child = spark.range(1).queryExecution.executedPlan
    val types = Seq(
      FloatType,
      DoubleType,
      ArrayType(DoubleType),
      StructType(Seq(StructField("nested", FloatType))),
      MapType(StringType, DoubleType))
    types.foreach { dataType =>
      val key = AttributeReference("key", dataType)()
      val partitionError = intercept[IllegalArgumentException] {
        NativeWindowExec(Seq.empty, Seq(key), Seq.empty, None, child)
      }
      assert(partitionError.getMessage.contains("floating-point partition or ordering keys"))
      val orderError = intercept[IllegalArgumentException] {
        NativeWindowExec(Seq.empty, Seq.empty, Seq(SortOrder(key, Ascending)), Some(2), child)
      }
      assert(orderError.getMessage.contains("floating-point partition or ordering keys"))
    }
    val intKey = AttributeReference("key", IntegerType)()
    NativeWindowExec(Seq.empty, Seq(intKey), Seq.empty, None, child)
  }

  test("CollectLimit") {
    withTable("t1") {
      sql("create table t1(id INT) using parquet")
      sql("insert into t1 values(1),(2),(3),(3),(3),(4),(5),(6),(7),(8),(9),(10)")
      Seq(1, 3, 8, 12, 20).foreach { limit =>
        val df = checkSparkAnswerAndOperator(s"SELECT id FROM t1 limit $limit")
        assert(collectFirst(df.queryExecution.executedPlan) { case e: NativeCollectLimitExec =>
          e
        }.isDefined)
      }
    }
  }

  test("CollectLimit batches partition scans") {
    withTempPath { path =>
      spark.range(0, 80, 1, 8).write.parquet(path.getCanonicalPath)

      withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        "spark.sql.files.maxPartitionBytes" -> "4096",
        "spark.sql.limit.initialNumPartitions" -> "1") {
        val df = spark.read.parquet(path.getCanonicalPath).where("id < 0").limit(1)
        val collectLimit = collectFirst(df.queryExecution.executedPlan) {
          case exec: NativeCollectLimitExec => exec
        }.get
        val numPartitions = collectLimit.child.execute().getNumPartitions
        assert(numPartitions > 1)

        val jobGroup = s"collect-limit-${System.nanoTime()}"
        spark.sparkContext.setJobGroup(jobGroup, "test CollectLimit job count")
        try {
          assert(collectLimit.executeCollect().isEmpty)
          waitUntilListenerBusEmpty()
          val jobCount = spark.sparkContext.statusTracker.getJobIdsForGroup(jobGroup).length
          assert(jobCount > 0 && jobCount < numPartitions)
        } finally {
          spark.sparkContext.clearJobGroup()
        }
      }
    }
  }

  test("CollectLimit with offset") {
    if (AuronTestUtils.isSparkV34OrGreater) {
      withTempView("t1") {
        sql("create table if not exists t1(id INT) using parquet")
        sql("insert into t1 values(1),(2),(3),(3),(3),(4),(5),(6),(7),(8),(9),(10)")
        Seq((5, 0), (10, 0), (5, 2), (10, 2), (1, 5), (3, 8)).foreach {
          case (limit, offset) => {
            val query = s"select * from t1 limit $limit offset $offset"
            val df = checkSparkAnswerAndOperator(() => spark.sql(query))
            assert(collect(df.queryExecution.executedPlan) { case e: NativeCollectLimitExec =>
              e
            }.size == 1)
          }
        }
      }
    }
  }

  test("CollectLimit with offset on a single partition RDD") {
    if (AuronTestUtils.isSparkV34OrGreater) {
      withTempView("t1") {
        spark.range(0, 10, 1, 1).repartition(1).createOrReplaceTempView("t1")
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val df = sql("SELECT id FROM t1 LIMIT 3 OFFSET 2")
          val limit = collectFirst(df.queryExecution.executedPlan) {
            case e: NativeCollectLimitExec => e
          }.get
          assert(limit.child.outputPartitioning.numPartitions == 1)
          assert(df.queryExecution.toRdd.map(_.getLong(0)).collect().toSeq == Seq(2L, 3L, 4L))
        }
      }
    }
  }

  test("GlobalLimit and LocalLimit") {
    withTempView("t1") {
      sql("create table if not exists t1(id INT) using parquet")
      sql("insert into t1 values(1),(2),(3),(3),(3),(4),(5),(6),(7),(8),(9),(10)")
      val df = checkSparkAnswerAndOperator(() =>
        spark
          .sql(s"""
               |select id from (
               |  select * from t1 limit 5
               |) where id > 0 limit 10;
               |""".stripMargin)
          .groupBy("id")
          .count())
      assert(collect(df.queryExecution.executedPlan) {
        case e: NativeGlobalLimitExec => e
        case e: NativeLocalLimitExec => e
      }.size >= 2)
    }
  }

  test("GlobalLimit with offset") {
    if (AuronTestUtils.isSparkV34OrGreater) {
      withTempView("t1") {
        sql("create table if not exists t1(id INT) using parquet")
        sql("insert into t1 values(1),(2),(3),(3),(3),(4),(5),(6),(7),(8),(9),(10)")
        Seq((5, 0), (10, 0), (5, 2), (10, 2), (1, 5), (3, 8)).foreach {
          case (limit, offset) => {
            val query = s"select * from t1 limit $limit offset $offset"
            val df = checkSparkAnswerAndOperator(() => spark.sql(query).groupBy("id").count())
            assert(collect(df.queryExecution.executedPlan) { case e: NativeGlobalLimitExec =>
              e
            }.size == 1)
          }
        }
      }
    }
  }

  test("TakeOrderedAndProject") {
    withTempView("t1") {
      sql("create table if not exists t1(id INT) using parquet")
      sql("insert into t1 values(1),(2),(3),(3),(3),(4),(5),(6),(7),(8),(9),(10)")
      val df = checkSparkAnswerAndOperator(() =>
        spark
          .sql(s"""
               | select id from t1 order by id limit 5
               |""".stripMargin)
          .groupBy("id")
          .count())
      assert(collect(df.queryExecution.executedPlan) { case e: NativeTakeOrderedExec =>
        e
      }.size == 1)
    }
  }

  test("TakeOrderedAndProject with only the sort column") {
    withTempView("t1") {
      spark.range(10).repartition(1).createOrReplaceTempView("t1")
      val df = checkSparkAnswerAndOperator("SELECT id FROM t1 ORDER BY id LIMIT 6")
      assert(collect(df.queryExecution.executedPlan) { case e: NativeTakeOrderedExec =>
        e
      }.size == 1)
    }
  }

  test("TakeOrderedAndProject with offset") {
    if (AuronTestUtils.isSparkV34OrGreater) {
      withTempView("t1") {
        sql("create table if not exists t1(id INT) using parquet")
        sql("insert into t1 values(1),(2),(3),(3),(3),(4),(5),(6),(7),(8),(9),(10)")
        Seq((5, 0), (10, 0), (5, 2), (10, 2), (1, 5), (3, 8)).foreach {
          case (limit, offset) => {
            val query = s"select * from t1 order by id limit $limit offset $offset"
            val df = checkSparkAnswerAndOperator(() => spark.sql(query).groupBy("id").count())
            assert(collect(df.queryExecution.executedPlan) { case e: NativeTakeOrderedExec =>
              e
            }.size == 1)
          }
        }
      }
    }
  }

  test("TakeOrderedAndProject with offset on a single partition RDD") {
    if (AuronTestUtils.isSparkV34OrGreater) {
      withTempView("t1") {
        spark.range(0, 10, 1, 1).repartition(1).createOrReplaceTempView("t1")
        withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          val df = sql("SELECT id FROM t1 ORDER BY id DESC LIMIT 3 OFFSET 2")
          val topN = collectFirst(df.queryExecution.executedPlan) {
            case e: NativeTakeOrderedExec => e
          }.get
          assert(topN.child.outputPartitioning.numPartitions == 1)
          assert(df.queryExecution.toRdd.map(_.getLong(0)).collect().toSeq == Seq(7L, 6L, 5L))
        }
      }
    }
  }

  test("NativeWindowExec percent_rank requires ORDER BY") {
    val child = spark.range(1).queryExecution.executedPlan
    val percentRank = PercentRank(Seq.empty)
    val windowExpr = Alias(
      WindowExpression(
        percentRank,
        WindowSpecDefinition(Seq.empty, Seq.empty[SortOrder], percentRank.frame)),
      "percent_rank_without_order")()

    val err = intercept[AssertionError] {
      NativeWindowExec(Seq(windowExpr), Seq.empty, Seq.empty, None, child)
    }

    assert(err.getMessage.contains("percent_rank requires ORDER BY"))
  }
}
