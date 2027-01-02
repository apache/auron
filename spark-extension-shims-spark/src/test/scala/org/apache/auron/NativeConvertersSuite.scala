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
import org.apache.spark.sql.auron.NativeConverters
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, Cast, Expression, FromUnixTime, GreaterThan, Literal, Upper}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BooleanType, DataType, DoubleType, FloatType, IntegerType, MapType, StringType, StructField, StructType}

import org.apache.auron.protobuf.ScalarFunction
import org.apache.auron.spark.configuration.SparkAuronConfiguration
import org.apache.auron.util.AuronTestUtils

class NativeConvertersSuite
    extends AuronQueryTest
    with BaseAuronSQLSuite
    with AuronSQLTestHelper {

  @sparkver("3.0 / 3.1 / 3.2 / 3.3 / 3.4 / 3.5")
  private def checkCollationAwareHashConversion(): Unit = {}

  @sparkver("4.0 / 4.1 / 4.2 / 4.3")
  private def checkCollationAwareHashConversion(): Unit = {
    import org.apache.spark.sql.catalyst.expressions.CollationAwareMurmur3Hash
    import org.apache.spark.sql.types.{ArrayType, MapType, StructField, StructType}

    for (collation <- Seq("UTF8_BINARY", "UTF8_LCASE", "UTF8_BINARY_RTRIM", "UNICODE")) {
      val stringType = StringType(collation)
      val dataTypes = Seq(
        stringType,
        ArrayType(stringType),
        StructType(Seq(StructField("s", stringType))),
        MapType(StringType, stringType),
        MapType(stringType, IntegerType),
        ArrayType(StructType(Seq(StructField("s", stringType)))))
      for (dataType <- dataTypes; seed <- Seq(42, 7); isPruningExpr <- Seq(false, true)) {
        val expr = CollationAwareMurmur3Hash(Seq(AttributeReference("key", dataType)()), seed)
        var fallbackCalled = false
        val converted = NativeConverters.convertExprWithFallback(
          expr,
          isPruningExpr,
          e => {
            assert(e == expr)
            fallbackCalled = true
            org.apache.auron.protobuf.PhysicalExprNode.getDefaultInstance
          })
        if (collation == "UTF8_BINARY" && seed == 42) {
          assert(!fallbackCalled)
          assert(converted.getScalarFunction.getName == "Spark_Murmur3Hash")
        } else {
          assert(fallbackCalled)
        }
      }
    }
  }

  test("collation-aware hash conversion preserves binary equality and fallback") {
    checkCollationAwareHashConversion()
  }

  @sparkver("4.3")
  private def testNanosecondTimestampFallback(): Unit = {
    import org.apache.spark.sql.Row
    import org.apache.spark.sql.execution.ProjectExec
    import org.apache.spark.sql.types.{TimestampLTZNanosType, TimestampNTZNanosType}

    test("nanosecond timestamps stay on Spark without losing precision") {
      withSQLConf(
        "spark.sql.timestampNanosTypes.enabled" -> "true",
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        val timestamp = "2026-01-02 03:04:05.123456789"
        for ((sqlType, dataType) <- Seq(
            "TIMESTAMP_NTZ(9)" -> TimestampNTZNanosType(9),
            "TIMESTAMP_LTZ(9)" -> TimestampLTZNanosType(9))) {
          assert(!NativeConverters.isTypeSupported(dataType))
          val query =
            s"SELECT IF(id = 0, NULL, CAST('$timestamp' AS $sqlType)) AS ts FROM range(2)"
          val df = checkSparkAnswer(query)
          assert(df.schema("ts").dataType == dataType)
          val plan = stripAQEPlan(df.queryExecution.executedPlan)
          assert(
            plan.exists {
              case project: ProjectExec => project.output.exists(_.dataType == dataType)
              case _ => false
            },
            plan.toString())
          checkAnswer(df.selectExpr("CAST(ts AS STRING)"), Seq(Row(null), Row(timestamp)))
        }
      }
    }
  }

  @sparkver("3.0 / 3.1 / 3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2")
  private def testNanosecondTimestampFallback(): Unit = ()

  testNanosecondTimestampFallback()

  private def dateTimeExpressions: Seq[Expression] = {
    val functions = Seq(
      "year(date'2024-03-15')",
      "month(date'2024-03-15')",
      "dayofmonth(date'2024-03-15')",
      "dayofyear(date'2024-03-15')",
      "dayofweek(date'2024-03-15')",
      "weekofyear(date'2024-03-15')",
      "quarter(date'2024-03-15')",
      "hour(timestamp'2024-03-15 14:30:45')",
      "minute(timestamp'2024-03-15 14:30:45')",
      "second(timestamp'2024-03-15 14:30:45')",
      "last_day(date'2024-03-15')",
      "next_day(date'2024-03-15', 'MON')",
      "datediff(date'2024-03-15', date'2024-03-01')",
      "date_add(date'2024-03-15', 1)",
      "date_sub(date'2024-03-15', 1)",
      "add_months(date'2024-03-15', 1)",
      "months_between(timestamp'2024-03-15 14:30:45', timestamp'2024-02-15 14:30:45')",
      "from_unixtime(0)",
      "date_trunc('day', timestamp'2024-03-15 14:30:45')") ++
      (if (AuronTestUtils.isSparkV30OrGreater) Seq("make_date(2024, 3, 15)") else Nil) ++
      (if (AuronTestUtils.isSparkV31OrGreater) {
         Seq("unix_date(date'2024-03-15')", "date_from_unix_date(1)")
       } else Nil)
    functions.map { function =>
      sql(s"select $function").queryExecution.analyzed.expressions.head.children.head
    }
  }

  test("datetime native conversion is disabled by default") {
    assert(!SparkAuronConfiguration.ENABLE_NATIVE_DATETIME_FUNCTIONS.defaultValue())
    assert(!NativeConverters.nativeDateTimeFunctionsEnabled)
    withSQLConf(
      "spark.auron.udf.singleChildFallback.enabled" -> "true",
      "spark.auron.datetime.extract.enabled" -> "true") {
      dateTimeExpressions.foreach { expr =>
        assert(NativeConverters.convertExpr(expr).hasSparkUdfWrapperExpr)
      }
    }
  }

  test("datetime expressions fall back for regular and pruning conversion when disabled") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "false",
      "spark.auron.datetime.extract.enabled" -> "true") {
      for (expr <- dateTimeExpressions; isPruningExpr <- Seq(false, true)) {
        var fallbackCalled = false
        NativeConverters.convertExprWithFallback(
          expr,
          isPruningExpr,
          e => {
            assert(e == expr)
            fallbackCalled = true
            org.apache.auron.protobuf.PhysicalExprNode.getDefaultInstance
          })
        assert(fallbackCalled)
      }
      assert(NativeConverters.convertExpr(Literal(1)).hasLiteral)
    }
  }

  test("datetime expressions keep their native conversion when enabled") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.datetime.extract.enabled" -> "true",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      dateTimeExpressions.foreach { expr =>
        val converted = NativeConverters.convertExpr(expr)
        assert(converted.hasScalarFunction || converted.hasTryCast)
      }
    }
  }

  test("datetime master switch does not override the time-part extract switch") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.datetime.extract.enabled" -> "false",
      "spark.auron.udf.singleChildFallback.enabled" -> "true") {
      dateTimeExpressions
        .filter(e => Seq("Hour", "Minute", "Second").contains(e.getClass.getSimpleName))
        .foreach { expr =>
          assert(NativeConverters.convertExpr(expr).hasSparkUdfWrapperExpr)
        }
    }
  }

  private def assertTrimmedCast(rawValue: String, targetType: DataType): Unit = {
    val expr = Cast(Literal.create(rawValue, StringType), targetType)
    val nativeExpr = NativeConverters.convertExpr(expr)

    assert(nativeExpr.hasTryCast)
    val childExpr = nativeExpr.getTryCast.getExpr
    assert(childExpr.hasScalarFunction)
    val scalarFn = childExpr.getScalarFunction
    assert(scalarFn.getFun == ScalarFunction.Trim)
    assert(scalarFn.getArgsCount == 1 && scalarFn.getArgs(0).hasLiteral)
  }

  private def fromUnixTimeExpression(call: String): Expression =
    sql(s"select $call from range(1)").queryExecution.analyzed.expressions.head.children.head

  test("from_unixtime guards column values and directly converts safe constants") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true",
      "spark.sql.legacy.timeParserPolicy" -> "CORRECTED") {
      for (zone <- Seq("UTC", "+08:00", "UTC-07:00", "GMT+8");
        format <- Seq("yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd", "yyyyMMdd")) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
          val guarded =
            NativeConverters.convertExpr(fromUnixTimeExpression(s"from_unixtime(id, '$format')"))
          assert(guarded.hasCase)
          val native = guarded.getCase.getWhenThenExpr(1).getThenExpr
          assert(native.getScalarFunction.getName == "Spark_FromUnixTime")
          assert(guarded.getCase.getElseExpr.hasSparkUdfWrapperExpr)
          val constant =
            NativeConverters.convertExpr(fromUnixTimeExpression(s"from_unixtime(-1L, '$format')"))
          assert(constant.getScalarFunction.getName == "Spark_FromUnixTime")
        }
      }
    }
  }

  test("from_unixtime falls back outside the supported format policy timezone and inputs") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true",
      "spark.sql.legacy.timeParserPolicy" -> "EXCEPTION",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val calls = Seq(
        "from_unixtime(id, cast(id as string))",
        "from_unixtime(id, 'yyyy')",
        "from_unixtime(id, '')",
        "from_unixtime(cast(id as double))",
        "from_unixtime(cast(cast(id as string) as bigint))",
        "from_unixtime(id + 1)",
        "from_unixtime(9223372036854775807L)",
        "from_unixtime(-9223372036854775808L)")
      calls.foreach { call =>
        assert(NativeConverters.convertExpr(fromUnixTimeExpression(call)).hasSparkUdfWrapperExpr)
      }
      for (zone <- Seq("Asia/Shanghai", "America/Los_Angeles", "PST")) {
        withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> zone) {
          assert(
            NativeConverters
              .convertExpr(fromUnixTimeExpression("from_unixtime(id)"))
              .hasSparkUdfWrapperExpr)
        }
      }
      for (policy <- Seq("LEGACY", "legacy")) {
        withSQLConf("spark.sql.legacy.timeParserPolicy" -> policy) {
          assert(
            NativeConverters
              .convertExpr(fromUnixTimeExpression("from_unixtime(id)"))
              .hasSparkUdfWrapperExpr)
        }
      }
    }
  }

  test("from_unixtime keeps unsafe casts inside Spark fallback") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true",
      SQLConf.ANSI_ENABLED.key -> "true") {
      for (call <- Seq(
          "from_unixtime(cast(cast(id as string) as bigint))",
          "concat(from_unixtime(cast(cast(id as string) as bigint)), 'suffix')")) {
        val converted = NativeConverters.convertExpr(fromUnixTimeExpression(call))
        val fallback = if (converted.hasSparkUdfWrapperExpr) {
          converted
        } else {
          converted.getScalarFunction.getArgs(0)
        }
        assert(fallback.hasSparkUdfWrapperExpr)
        val wrapper = fallback.getSparkUdfWrapperExpr
        val (bound, _) = NativeConverters.deserializeExpression[Expression, StructType](
          wrapper.getSerialized.toByteArray)
        assert(bound.find(_.isInstanceOf[Cast]).isDefined)
        assert(wrapper.getParamsCount == 1)
        assert(wrapper.getParams(0).hasColumn)
      }
    }
  }

  test("from_unixtime fallback keeps sibling expressions native") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true",
      "spark.sql.legacy.timeParserPolicy" -> "CORRECTED",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val expr = sql("""select
          |  format_string('%s %s', from_unixtime(id + 1L, upper(payload)), sha2(payload, 256))
          |from (select id, cast(id as string) as payload from range(1)) t""".stripMargin).queryExecution.analyzed.expressions.head.children.head
      val converted = NativeConverters.convertExpr(expr)
      assert(converted.hasSparkUdfWrapperExpr)
      val wrapper = converted.getSparkUdfWrapperExpr
      val (bound, _) = NativeConverters.deserializeExpression[Expression, StructType](
        wrapper.getSerialized.toByteArray)
      assert(bound.collect { case e: FromUnixTime => e }.exists { e =>
        e.sec.isInstanceOf[Add] && e.format.isInstanceOf[Upper]
      })
      assert(wrapper.getParamsCount == 3)
      assert(wrapper.getParams(2).getScalarFunction.getName == "Spark_Sha256")
    }
  }

  test("from_unixtime invalid or null constant formats require Spark operator fallback") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true",
      "spark.sql.legacy.timeParserPolicy" -> "CORRECTED",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      for (call <- Seq(
          "from_unixtime(id, 'invalid')",
          "concat(from_unixtime(id, 'invalid'), 'suffix')",
          "from_unixtime(id, cast(null as string))",
          "concat(from_unixtime(id, cast(null as string)), 'suffix')")) {
        val error = intercept[UnsupportedOperationException] {
          NativeConverters.convertExpr(fromUnixTimeExpression(call))
        }
        assert(error.getMessage.contains("constant format requires Spark execution"))
      }
    }
  }

  test("from_unixtime column guards require expression fallback and skip pruning conversion") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "false",
      "spark.sql.legacy.timeParserPolicy" -> "CORRECTED",
      SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      val expr = fromUnixTimeExpression("from_unixtime(id)")
      intercept[NotImplementedError](NativeConverters.convertExpr(expr))
      assert(
        NativeConverters
          .convertExpr(fromUnixTimeExpression("from_unixtime(0)"))
          .hasScalarFunction)
      withSQLConf("spark.auron.udf.singleChildFallback.enabled" -> "true") {
        var fallbackCalled = false
        NativeConverters.convertExprWithFallback(
          expr,
          isPruningExpr = true,
          _ => {
            fallbackCalled = true
            org.apache.auron.protobuf.PhysicalExprNode.getDefaultInstance
          })
        assert(fallbackCalled)
      }
    }
  }

  private def assertNonTrimmedCast(rawValue: String, targetType: DataType): Unit = {
    val expr = Cast(Literal.create(rawValue, StringType), targetType)
    val nativeExpr = NativeConverters.convertExpr(expr)

    assert(nativeExpr.hasTryCast)
    val childExpr = nativeExpr.getTryCast.getExpr
    assert(!childExpr.hasScalarFunction)
    assert(childExpr.hasLiteral)
  }

  test("cast from string to numeric adds trim wrapper before native cast when enabled") {
    withSQLConf("spark.auron.cast.trimString" -> "true") {
      assertTrimmedCast(" 42 ", IntegerType)
    }
  }

  test("cast from string to boolean adds trim wrapper before native cast when enabled") {
    withSQLConf("spark.auron.cast.trimString" -> "true") {
      assertTrimmedCast(" true ", BooleanType)
    }
  }

  test("cast trim disabled via auron conf") {
    withSQLConf("spark.auron.cast.trimString" -> "false") {
      assertNonTrimmedCast(" 42 ", IntegerType)
    }
  }

  test("cast trim disabled via auron conf for boolean cast") {
    withSQLConf("spark.auron.cast.trimString" -> "false") {
      assertNonTrimmedCast(" true ", BooleanType)
    }
  }

  test("cast with non-string child remains unchanged") {
    val expr = Cast(Literal(1.5), IntegerType)
    val nativeExpr = NativeConverters.convertExpr(expr)

    assert(nativeExpr.hasTryCast)
    val childExpr = nativeExpr.getTryCast.getExpr
    assert(!childExpr.hasScalarFunction)
    assert(childExpr.hasLiteral)
  }

  test("float scan pruning keeps column and literal comparisons") {
    val comparisons = Seq(
      GreaterThan(AttributeReference("d", DoubleType)(), Literal(100.0)),
      GreaterThan(AttributeReference("f", FloatType)(), Literal(100.0f)))

    comparisons.foreach { expr =>
      val pruning = NativeConverters.convertScanPruningExpr(expr).getBinaryExpr
      assert(pruning.getL.hasColumn)
      assert(pruning.getR.hasLiteral)

      val rowFilter = NativeConverters.convertExpr(expr).getBinaryExpr
      assert(rowFilter.getL.getScalarFunction.getName == "Spark_NormalizeNanAndZero")
      assert(rowFilter.getR.getScalarFunction.getName == "Spark_NormalizeNanAndZero")
    }
  }

  test("float and double casts to string follow runtime JDK formatting compatibility") {
    val expectsNative = java.lang.Double.toString(1e23) == "1.0E23"
    val floatToStringCasts = Seq(
      Cast(AttributeReference("f", FloatType)(), StringType),
      Cast(AttributeReference("d", DoubleType)(), StringType),
      Cast(
        AttributeReference(
          "s",
          StructType(Seq(StructField("f", FloatType), StructField("d", DoubleType))))(),
        StringType),
      Cast(AttributeReference("m", MapType(DoubleType, FloatType))(), StringType),
      Cast(AttributeReference("a", ArrayType(DoubleType))(), StringType),
      Cast(AttributeReference("a", ArrayType(DoubleType))(), ArrayType(StringType)),
      Cast(
        AttributeReference("s", StructType(Seq(StructField("d", DoubleType))))(),
        StructType(Seq(StructField("d", StringType)))),
      Cast(
        AttributeReference("m", MapType(IntegerType, DoubleType))(),
        MapType(IntegerType, StringType)),
      Cast(
        AttributeReference("m", MapType(DoubleType, IntegerType))(),
        MapType(StringType, IntegerType)))

    withSQLConf("spark.auron.udf.singleChildFallback.enabled" -> "true") {
      for (expr <- floatToStringCasts) {
        val converted = NativeConverters.convertExpr(expr)
        if (expectsNative) {
          assert(converted.hasTryCast)
        } else {
          assert(converted.hasSparkUdfWrapperExpr)
        }

        for (isPruningExpr <- Seq(false, true)) {
          var fallbackCalled = false
          val direct = NativeConverters.convertExprWithFallback(
            expr,
            isPruningExpr,
            e => {
              assert(e == expr)
              fallbackCalled = true
              org.apache.auron.protobuf.PhysicalExprNode.getDefaultInstance
            })
          if (expectsNative) {
            assert(!fallbackCalled)
            assert(direct.hasTryCast)
          } else {
            assert(fallbackCalled)
          }
        }
      }
    }

    withSQLConf("spark.auron.udf.singleChildFallback.enabled" -> "false") {
      val doubleToString = Cast(AttributeReference("d", DoubleType)(), StringType)
      if (expectsNative) {
        assert(NativeConverters.convertExpr(doubleToString).hasTryCast)
      } else {
        intercept[NotImplementedError](NativeConverters.convertExpr(doubleToString))
      }
    }

    val unaffectedCasts = Seq(
      Cast(AttributeReference("i", IntegerType)(), StringType),
      Cast(
        AttributeReference(
          "s",
          StructType(Seq(StructField("i", IntegerType), StructField("t", StringType))))(),
        StringType),
      Cast(AttributeReference("d", DoubleType)(), IntegerType),
      Cast(AttributeReference("t", StringType)(), DoubleType),
      Cast(
        AttributeReference("s", StructType(Seq(StructField("d", DoubleType))))(),
        StructType(Seq(StructField("d", DoubleType)))))
    unaffectedCasts.foreach { expr =>
      assert(NativeConverters.convertExpr(expr).hasTryCast)
    }
  }
}
