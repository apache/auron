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
import org.apache.spark.sql.auron.codegen.FallbackExpressionPayload
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, Cast, Expression, FromUnixTime, GreaterThan, Literal, Upper}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DataType, DoubleType, FloatType, IntegerType, StringType, StructType}

import org.apache.auron.protobuf.ScalarFunction
import org.apache.auron.spark.configuration.SparkAuronConfiguration
import org.apache.auron.util.{AuronTestUtils, SparkVersionUtil}

class NativeConvertersSuite
    extends AuronQueryTest
    with BaseAuronSQLSuite
    with AuronSQLTestHelper {

  @sparkver("3.0 / 3.1 / 3.2 / 3.3 / 3.4 / 3.5")
  private def checkCollationAwareHashConversion(): Unit = {}

  @sparkver("4.0 / 4.1 / 4.2")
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
      (if (AuronTestUtils.isSparkV30OrGreater) {
         Seq("make_date(2024, 3, 15)", "make_timestamp(2024, 3, 15, 12, 30, 45.123456)")
       } else Nil) ++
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

  test("make_timestamp converts fixed session and explicit time zones natively") {
    for (ansi <- Seq("false", "true")) {
      withSQLConf(
        "spark.auron.enableNativeDateTimeFunctions" -> "true",
        "spark.sql.ansi.enabled" -> ansi,
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        for (timezone <- Seq("", ", '+05:30'", ", 'GMT+05:30:15'", ", cast(null as string)")) {
          val expr = sql(
            s"select make_timestamp(2024, 3, 15, 12, 30, 45.123456$timezone)").queryExecution.analyzed.expressions.head.children.head
          val converted = NativeConverters.convertExpr(expr)
          assert(converted.hasScalarFunction)
          assert(converted.getScalarFunction.getName == "Spark_MakeTimestamp")
          assert(converted.getScalarFunction.getArgsCount == 8)
        }
      }
    }
  }

  test("make_timestamp keeps unsupported time zones on the fallback path") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true") {
      for (timezone <- Seq(
          "cast(id as string)",
          "'PST'",
          "'SystemV/PST8PDT'",
          "'invalid/zone'")) {
        val expr = sql(
          s"select make_timestamp(2024, 3, 15, 12, 30, 0, $timezone) from range(1)").queryExecution.analyzed.expressions.head.children.head
        assert(NativeConverters.convertExpr(expr).hasSparkUdfWrapperExpr)
      }
    }
  }

  test("make_timestamp guards years and seconds outside the native range") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true") {
      val expr = sql(
        "select make_timestamp(y, 7, 1, 12, 0, 0, '+05:30') from (select 2024 as y)").queryExecution.analyzed.expressions.head.children.head
      val converted = NativeConverters.convertExpr(expr)
      assert(converted.hasCase)
      assert(
        converted.getCase
          .getWhenThenExpr(0)
          .getThenExpr
          .getScalarFunction
          .getName == "Spark_MakeTimestamp")
      assert(converted.getCase.getElseExpr.hasSparkUdfWrapperExpr)
      val future = sql(
        "select make_timestamp(10000, 7, 1, 12, 0, 0, '+05:30')").queryExecution.analyzed.expressions.head.children.head
      assert(NativeConverters.convertExpr(future).hasSparkUdfWrapperExpr)
      val invalidSeconds = sql(
        "select make_timestamp(y, 7, 1, 12, 0, 60.000001, '+05:30') from (select 2024 as y)").queryExecution.analyzed.expressions.head.children.head
      assert(NativeConverters.convertExpr(invalidSeconds).hasSparkUdfWrapperExpr)
    }
  }

  test("make_timestamp leaves narrowing casts inside its Spark fallback") {
    withSQLConf(
      "spark.auron.enableNativeDateTimeFunctions" -> "true",
      "spark.auron.udf.singleChildFallback.enabled" -> "true",
      "spark.auron.udf.fallback.evalMode" -> "grouped_fused") {
      for (month <- Seq("7", "java_method('java.lang.String', 'valueOf', 1)")) {
        val expr = sql(
          s"select make_timestamp(cast(id as int), $month, 1, 12, 0, 0, 'UTC') from range(1)").queryExecution.analyzed.expressions.head.children.head
        val converted = NativeConverters.convertExpr(expr)
        assert(converted.hasSparkUdfWrapperExpr)
        val wrapper = converted.getSparkUdfWrapperExpr
        val (bound, payload) =
          NativeConverters.deserializeExpression[Expression, FallbackExpressionPayload](
            wrapper.getSerialized.toByteArray)
        assert(payload.mode == "projection")
        assert(wrapper.getFusionMaxFields == 0)
        assert(Seq("Cast", "AnsiCast").contains(bound.children.head.getClass.getSimpleName))
        assert(wrapper.getParamsList.toArray.forall { param =>
          !param.asInstanceOf[org.apache.auron.protobuf.PhysicalExprNode].hasTryCast
        })
      }
    }
  }

  test("make_timestamp keeps narrowing seconds casts inside Spark") {
    val nativePrecision = if (AuronTestUtils.isSparkV32OrGreater) 16 else 8
    for (ansi <- Seq("false", "true")) {
      withSQLConf(
        "spark.auron.enableNativeDateTimeFunctions" -> "true",
        "spark.auron.udf.singleChildFallback.enabled" -> "true",
        "spark.sql.ansi.enabled" -> ansi) {
        for (precision <- Seq(nativePrecision, 18)) {
          val expr = sql(s"select make_timestamp(y, 1, 1, 0, 0, " +
            s"cast(s as decimal($nativePrecision,6)), 'UTC') " +
            s"from (select 2024 as y, cast(0 as decimal($precision,6)) as s)").queryExecution.analyzed.expressions.head.children.head
          val converted = NativeConverters.convertExpr(expr)
          if (precision == nativePrecision) {
            assert(converted.hasCase)
            assert(
              converted.getCase.getWhenThenExpr(0).getThenExpr.getScalarFunction.getName ==
                "Spark_MakeTimestamp")
          } else {
            assert(converted.hasSparkUdfWrapperExpr)
            val (bound, _) =
              NativeConverters.deserializeExpression[Expression, FallbackExpressionPayload](
                converted.getSparkUdfWrapperExpr.getSerialized.toByteArray)
            assert(Seq("Cast", "AnsiCast").contains(bound.children(5).getClass.getSimpleName))
          }
        }
      }
    }
  }

  test("make_timestamp with NTZ result keeps its existing fallback") {
    if (SparkVersionUtil.SPARK_RUNTIME_VERSION >= "3.4") {
      withSQLConf(
        "spark.auron.enableNativeDateTimeFunctions" -> "true",
        "spark.sql.timestampType" -> "TIMESTAMP_NTZ") {
        val expr = sql(
          "select make_timestamp(2024, 3, 15, 12, 30, 0)").queryExecution.analyzed.expressions.head.children.head
        var fallbackCalled = false
        NativeConverters.convertExprWithFallback(
          expr,
          isPruningExpr = false,
          _ => {
            fallbackCalled = true
            org.apache.auron.protobuf.PhysicalExprNode.getDefaultInstance
          })
        assert(fallbackCalled)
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
}
