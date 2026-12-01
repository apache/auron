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

import scala.util.Try

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Cast, Expression, GetMapValue, Literal, MonotonicallyIncreasingID, Rand}
import org.apache.spark.sql.execution.auron.plan.NativeProjectBase
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ByteType, FloatType, IntegerType, LongType, MapType, ShortType, StringType}
import org.apache.spark.unsafe.types.UTF8String

class DynamicMapLookupSuite extends SparkFunSuite with SharedSparkSession {
  private val enabled = "spark.auron.expression.dynamicMapLookup.enabled"
  private val reuse = "spark.auron.expression.dynamicMapLookup.reuse"

  private def lookup(key: Expression): GetMapValue =
    GetMapValue(BoundReference(0, MapType(key.dataType, StringType), nullable = true), key)

  test("native dynamic lookup is opt-in and preserves literal keys") {
    withSQLConf("spark.sql.ansi.enabled" -> "false") {
      val key = BoundReference(1, StringType, nullable = true)
      assert(NativeConverters.convertExpr(lookup(key)).hasSparkUdfWrapperExpr)
      for (setting <- Seq("false", "true")) {
        withSQLConf(enabled -> setting) {
          assert(NativeConverters.convertExpr(lookup(Literal("day"))).getGetMapValueExpr.hasKey)
        }
      }
      withSQLConf(enabled -> "true") {
        for (keyType <- Seq(StringType, ByteType, ShortType, IntegerType, LongType)) {
          val expr = lookup(BoundReference(1, keyType, nullable = true))
          assert(
            NativeConverters.convertExpr(expr).getGetMapValueExpr.getKeyExpr.hasBoundReference)
        }
        assert(
          NativeConverters
            .convertExpr(lookup(BoundReference(1, FloatType, true)))
            .hasSparkUdfWrapperExpr)
        assert(
          NativeConverters
            .convertExpr(lookup(MonotonicallyIncreasingID()))
            .hasSparkUdfWrapperExpr)
        val fallbackKey = Cast(new Rand(Literal(42L)), LongType)
        assert(NativeConverters.convertExpr(lookup(fallbackKey)).hasSparkUdfWrapperExpr)
      }
    }
  }

  test("a missing key is evaluated natively only when Spark returns null") {
    for (ansi <- Seq("true", "false")) {
      withSQLConf(enabled -> "true", "spark.sql.ansi.enabled" -> ansi) {
        val map = Literal.create(Map("d1" -> "value"), MapType(StringType, StringType))
        val expr = GetMapValue(map, BoundReference(0, StringType, nullable = true))
        val result = Try(expr.eval(InternalRow(UTF8String.fromString("missing"))))
        val converted = NativeConverters.convertExpr(expr)
        if (result.isSuccess) {
          assert(result.get == null)
          assert(converted.getGetMapValueExpr.hasKeyExpr)
        } else {
          assert(converted.hasSparkUdfWrapperExpr)
        }
      }
    }
  }

  test("native projects capture the configured lookup reuse policy") {
    assert(!NativeProjectBase.getNativeProjectBuilder(Nil).getDisableDynamicMapLookupReuse)
    withSQLConf(reuse -> "false") {
      assert(NativeProjectBase.getNativeProjectBuilder(Nil).getDisableDynamicMapLookupReuse)
    }
  }
}
