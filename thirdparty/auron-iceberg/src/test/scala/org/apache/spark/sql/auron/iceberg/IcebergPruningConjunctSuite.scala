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
package org.apache.spark.sql.auron.iceberg

import java.math.BigDecimal

import org.apache.iceberg.{FileFormat, Schema}
import org.apache.iceberg.expressions.{Binder, Expression, Expressions}
import org.apache.iceberg.types.Types
import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions.{GreaterThan, IsNotNull, LessThan, Not, Or}
import org.apache.spark.sql.types.{DecimalType, IntegerType, StringType, StructField, StructType}

class IcebergPruningConjunctSuite extends SparkFunSuite {
  private val schema = StructType(
    Seq(
      StructField("id", IntegerType),
      StructField("v", StringType),
      StructField("d", DecimalType(18, 2))))
  private val lower = Expressions.greaterThan("id", Int.box(10))
  private val upper = Expressions.lessThan("id", Int.box(20))
  private val unsupported = Expressions.equal("v", "x")

  private def pruning(expr: Expression, format: FileFormat = FileFormat.PARQUET) =
    IcebergScanSupport.convertPruningConjuncts(expr, schema, format)._1

  test("keep supported conjuncts on either side of nested ANDs") {
    val mixed =
      Expressions.and(Expressions.and(lower, unsupported), Expressions.and(unsupported, upper))
    val icebergSchema = new Schema(
      Types.NestedField.optional(1, "id", Types.IntegerType.get()),
      Types.NestedField.optional(2, "v", Types.StringType.get()))
    Seq(
      mixed -> false,
      Binder.bind(icebergSchema.asStruct(), mixed, true) -> false,
      Expressions.and(lower, upper) -> true).foreach { case (expr, expectedComplete) =>
      val (predicates, complete) =
        IcebergScanSupport.convertPruningConjuncts(expr, schema, FileFormat.PARQUET)
      assert(complete == expectedComplete)
      assert(predicates.map(_.getClass) == Seq(classOf[GreaterThan], classOf[LessThan]))
    }
    assert(pruning(Expressions.and(unsupported, Expressions.notNull("missing"))).isEmpty)
  }

  test("never extract individual conjuncts through OR or NOT") {
    val mixed = Expressions.and(lower, unsupported)
    Seq(Expressions.or(lower, unsupported), Expressions.or(mixed, upper), Expressions.not(mixed))
      .foreach { expr =>
        assert(pruning(expr).isEmpty)
        assert(pruning(Expressions.and(upper, expr)).map(_.getClass) == Seq(classOf[LessThan]))
      }
    val supported = Expressions.and(Expressions.or(lower, upper), Expressions.not(lower))
    assert(pruning(supported).map(_.getClass) == Seq(classOf[Or], classOf[Not]))
  }

  test("decimal NOT IN retains only its null check and ORC still skips decimal comparisons") {
    val one = new BigDecimal("1.00")
    val notIn = Expressions.and(
      Expressions.notNull("d"),
      Expressions.notIn("d", one, new BigDecimal("2.00")))
    Seq(FileFormat.PARQUET, FileFormat.ORC).foreach { format =>
      assert(pruning(notIn, format).map(_.getClass) == Seq(classOf[IsNotNull]))
    }
    val mixed = Expressions.and(lower, Expressions.lessThan("d", one))
    assert(pruning(mixed).map(_.getClass) == Seq(classOf[GreaterThan], classOf[LessThan]))
    assert(pruning(mixed, FileFormat.ORC).map(_.getClass) == Seq(classOf[GreaterThan]))
  }
}
