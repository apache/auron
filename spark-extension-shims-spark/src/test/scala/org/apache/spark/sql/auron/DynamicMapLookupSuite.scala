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
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, BoundReference, Cast, Expression, GetMapValue, Literal, MonotonicallyIncreasingID, Rand}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ByteType, FloatType, IntegerType, LongType, MapType, ShortType, StringType}
import org.apache.spark.unsafe.types.UTF8String

class DynamicMapLookupSuite extends SparkFunSuite with SharedSparkSession {
  private def lookup(key: Expression): GetMapValue =
    GetMapValue(BoundReference(0, MapType(key.dataType, StringType), nullable = true), key)

  test("native dynamic lookup handles supported keys by default and preserves literal keys") {
    withSQLConf("spark.sql.ansi.enabled" -> "false") {
      for (literal <- Seq(Literal("day"), Literal(1.5f))) {
        assert(
          NativeConverters.convertExpr(lookup(literal)).getGetMapValueExpr.getKeyExpr.hasLiteral)
      }
      val attr = AttributeReference("day_key", StringType)()
      assert(NativeConverters.convertExpr(lookup(attr)).getGetMapValueExpr.getKeyExpr.hasColumn)
      for (keyType <- Seq(StringType, ByteType, ShortType, IntegerType, LongType)) {
        val expr = lookup(BoundReference(1, keyType, nullable = true))
        assert(NativeConverters.convertExpr(expr).getGetMapValueExpr.getKeyExpr.hasBoundReference)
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

  test("computed map keys stay inside Spark fallback and respect null maps") {
    withSQLConf("spark.sql.ansi.enabled" -> "true") {
      val expr = lookup(Cast(BoundReference(1, StringType, nullable = true), IntegerType))
      val node = NativeConverters.convertExpr(expr)
      assert(node.hasSparkUdfWrapperExpr)
      val wrapper = node.getSparkUdfWrapperExpr
      assert(wrapper.getParamsCount == 2)
      assert(wrapper.getParams(0).hasBoundReference && wrapper.getParams(1).hasBoundReference)
      val (bound, _) = NativeConverters.deserializeExpression[Expression, Serializable](
        wrapper.getSerialized.toByteArray)
      assert(bound.asInstanceOf[GetMapValue].key.isInstanceOf[Cast])

      val bad = UTF8String.fromString("bad")
      assert(bound.eval(InternalRow(null, bad)) == null)
      val map = Literal.create(Map(7 -> "found"), MapType(IntegerType, StringType)).value
      assert(
        bound.eval(InternalRow(map, UTF8String.fromString("7"))) == UTF8String.fromString(
          "found"))
      val invalid = InternalRow(map, bad)
      assert(Try(bound.eval(invalid)).isFailure == Try(expr.eval(invalid)).isFailure)
    }
  }

  test("a missing key is evaluated natively only when Spark returns null") {
    for (ansi <- Seq("true", "false")) {
      withSQLConf("spark.sql.ansi.enabled" -> ansi) {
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
}
