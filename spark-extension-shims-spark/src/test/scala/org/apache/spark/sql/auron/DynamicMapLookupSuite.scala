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

import org.apache.spark.sql.{AuronQueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, BoundReference, Expression, GetMapValue, Literal, MonotonicallyIncreasingID, NamedExpression, Rand}
import org.apache.spark.sql.execution.auron.plan.NativeProjectBase
import org.apache.spark.sql.types.{ByteType, FloatType, IntegerType, LongType, MapType, ShortType, StringType}
import org.apache.spark.unsafe.types.UTF8String

import org.apache.auron.BaseAuronSQLSuite

class DynamicMapLookupSuite extends AuronQueryTest with BaseAuronSQLSuite {
  private def lookup(key: Expression): GetMapValue =
    GetMapValue(BoundReference(0, MapType(key.dataType, StringType), nullable = true), key)

  test("native map lookup converts literal, column and computed key expressions") {
    withSQLConf(
      "spark.sql.ansi.enabled" -> "false",
      "spark.auron.udf.singleChildFallback.enabled" -> "true") {
      for (literal <- Seq(Literal("day"), Literal(1.5f))) {
        assert(
          NativeConverters.convertExpr(lookup(literal)).getGetMapValueExpr.getKeyExpr.hasLiteral)
      }
      val attr = AttributeReference("day_key", StringType)()
      assert(NativeConverters.convertExpr(lookup(attr)).getGetMapValueExpr.getKeyExpr.hasColumn)
      for (keyType <- Seq(StringType, ByteType, ShortType, IntegerType, LongType, FloatType)) {
        val expr = lookup(BoundReference(1, keyType, nullable = true))
        assert(NativeConverters.convertExpr(expr).getGetMapValueExpr.getKeyExpr.hasBoundReference)
      }
      assert(NativeConverters.convertExpr(lookup(MonotonicallyIncreasingID())).hasGetMapValueExpr)
      val fallbackKey = NativeConverters.convertExpr(lookup(new Rand(Literal(42L))))
      assert(fallbackKey.getGetMapValueExpr.getKeyExpr.hasSparkUdfWrapperExpr)
    }
  }

  test("a missing column key uses native lookup and matches Spark with ANSI disabled") {
    withSQLConf("spark.sql.ansi.enabled" -> "false") {
      val map = Literal.create(Map("d1" -> "value"), MapType(StringType, StringType))
      val expr = GetMapValue(map, BoundReference(0, StringType, nullable = true))
      assert(NativeConverters.convertExpr(expr).getGetMapValueExpr.getKeyExpr.hasBoundReference)
      assert(expr.eval(InternalRow(UTF8String.fromString("d7"))) == null)
    }
  }

  private def checkLookups(query: String, expected: Seq[Row]): Unit = {
    // Spark 3.5 whole-stage CSE can hoist a shared throwing UDF out of both map lookups.
    withSQLConf(
      "spark.auron.enabled" -> "false",
      "spark.sql.subexpressionElimination.enabled" -> "false") {
      checkAnswer(sql(query), expected)
    }
    val df = sql(query)
    checkAnswer(df, expected)
    val plan = df.queryExecution.executedPlan
    val project = collectFirst(plan) { case p: NativeProjectBase => p }
      .getOrElse(fail(s"Missing native map projection: $plan"))
    val projection = NativeProjectBase.getNativeProjectBuilder(project.expressions.collect {
      case e: NamedExpression => e
    })
    assert(projection.getExprCount == df.schema.length)
    assert(
      (0 until projection.getExprCount).forall(i => projection.getExpr(i).hasGetMapValueExpr))
  }

  test("float and double maps match signed zero and NaN for column and literal keys") {
    withTable("map_lookup_floats") {
      withSQLConf("spark.auron.enabled" -> "false") {
        sql("""CREATE TABLE map_lookup_floats USING parquet AS SELECT
            |  map(CAST(0 AS FLOAT), 'zero', CAST('NaN' AS FLOAT), 'nan') AS mf,
            |  map(CAST(0 AS DOUBLE), 'zero', CAST('NaN' AS DOUBLE), 'nan') AS md,
            |  CAST(IF(id = 0, '-0.0', 'NaN') AS FLOAT) AS kf,
            |  CAST(IF(id = 0, '-0.0', 'NaN') AS DOUBLE) AS kd
            |FROM range(0, 2, 1, 1)""".stripMargin)
      }
      checkLookups(
        """SELECT mf[kf], md[kd], mf[CAST('-0.0' AS FLOAT)], md[CAST('-0.0' AS DOUBLE)]
          |FROM map_lookup_floats""".stripMargin,
        Seq(Row("zero", "zero", "zero", "zero"), Row("nan", "nan", "zero", "zero")))
    }
  }

  test("computed keys only run for rows where their map is present") {
    withSQLConf(
      "spark.sql.ansi.enabled" -> "false",
      "spark.auron.udf.singleChildFallback.enabled" -> "true") {
      withTable("map_lookup_nullable") {
        spark.udf.register(
          "map_lookup_checked_key",
          (k: Long) => {
            require(k > 0, "map lookup evaluated invalid key")
            k
          })
        withSQLConf("spark.auron.enabled" -> "false") {
          sql("""CREATE TABLE map_lookup_nullable USING parquet AS SELECT id,
              |  IF(id IN (1, 3), map(id, 'a'), NULL) AS a,
              |  IF(id IN (2, 3), map(id, 'b'), NULL) AS b
              |FROM range(0, 4, 1, 1)""".stripMargin)
        }
        val key = "map_lookup_checked_key(id)"
        checkLookups(
          s"SELECT a[$key], b[$key] FROM map_lookup_nullable",
          Seq(Row(null, null), Row("a", null), Row(null, "b"), Row("a", "b")))

        for (enabled <- Seq("false", "true")) {
          withSQLConf("spark.auron.enabled" -> enabled) {
            val failure = intercept[Exception] {
              sql("SELECT a[map_lookup_checked_key(id - 1)] FROM map_lookup_nullable")
                .collect()
            }
            val causes = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
            assert(
              causes.exists { cause =>
                val message = cause.toString
                message.contains("[FAILED_EXECUTE_UDF]") ||
                message.contains("Failed to execute user defined function")
              },
              failure)
          }
        }
      }
    }
  }
}
