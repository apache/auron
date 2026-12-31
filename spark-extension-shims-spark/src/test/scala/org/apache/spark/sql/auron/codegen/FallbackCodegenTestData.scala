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
package org.apache.spark.sql.auron.codegen

import java.util.concurrent.atomic.AtomicInteger

import scala.util.Random

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodegenFallback, ExprCode}
import org.apache.spark.sql.execution.auron.arrowio.util.{ArrowUtils, ArrowWriter}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import org.apache.auron.sparkver

private[codegen] object FallbackCodegenTestData {
  val modes: Seq[String] = Seq("interpreted", "projection", "direct")
  val writerModes: Seq[String] =
    Seq("interpreted", "preallocated", "projection", "projection_preallocated")
  val scalarModes: Seq[String] = writerModes :+ "direct"
  val schema: StructType = StructType(
    Seq(
      StructField("x", LongType, nullable = true),
      StructField("y", LongType, nullable = true),
      StructField("text", StringType, nullable = true)))

  case class ExpressionCase(name: String, expression: () => Expression)
  val cpuHeavyRounds: Int = 256

  val cases: Seq[ExpressionCase] = Seq(
    ExpressionCase("add", () => Add(BoundReference(0, LongType, true), Literal(7L))),
    ExpressionCase(
      "compound",
      () =>
        Multiply(
          Add(BoundReference(0, LongType, true), BoundReference(1, LongType, true)),
          Subtract(BoundReference(0, LongType, true), Literal(3L)))),
    ExpressionCase(
      "upper_concat",
      () => Upper(Concat(Seq(BoundReference(2, StringType, true), Literal("tail"))))),
    ExpressionCase(
      "codegen_fallback",
      () => InterpretedAddOne(BoundReference(0, LongType, true))),
    ExpressionCase(
      "cpu_heavy",
      () =>
        CpuHeavy(
          BoundReference(0, LongType, nullable = true),
          BoundReference(1, LongType, nullable = true),
          cpuHeavyRounds)))

  def input(
      allocator: BufferAllocator,
      rows: Int,
      nullPercent: Int,
      seed: Long = 42L): VectorSchemaRoot = {
    val root = VectorSchemaRoot.create(ArrowUtils.toArrowSchema(schema), allocator)
    try {
      val writer = ArrowWriter.create(root)
      val random = new Random(seed)
      val row = new GenericInternalRow(3)
      var i = 0
      while (i < rows) {
        if (random.nextInt(100) < nullPercent) row.setNullAt(0)
        else row.setLong(0, random.nextInt(1000).toLong)
        if (random.nextInt(100) < nullPercent) row.setNullAt(1)
        else row.setLong(1, random.nextInt(17).toLong + 1L)
        if (random.nextInt(100) < nullPercent) row.setNullAt(2)
        else row.update(2, UTF8String.fromString("value_" + random.nextInt(100)))
        writer.write(row)
        i += 1
      }
      writer.finish()
      root
    } catch {
      case t: Throwable =>
        root.close()
        throw t
    }
  }

  def inputFromRows(
      allocator: BufferAllocator,
      inputSchema: StructType,
      rows: Seq[InternalRow]): VectorSchemaRoot = {
    val root = VectorSchemaRoot.create(ArrowUtils.toArrowSchema(inputSchema), allocator)
    try {
      val writer = ArrowWriter.create(root)
      rows.foreach(writer.write)
      writer.finish()
      root
    } catch {
      case t: Throwable =>
        root.close()
        throw t
    }
  }

  def output(allocator: BufferAllocator, expr: Expression): VectorSchemaRoot =
    VectorSchemaRoot.create(
      ArrowUtils.toArrowSchema(
        StructType(Seq(StructField("result", expr.dataType, expr.nullable)))),
      allocator)

  def values(root: VectorSchemaRoot): Vector[Any] = {
    val vector = root.getVector(0)
    (0 until root.getRowCount).map { i =>
      if (vector.isNull(i)) null else stableValue(vector.getObject(i))
    }.toVector
  }

  def stableValue(value: Any): Any = value match {
    case v: Float => ("float", java.lang.Float.floatToRawIntBits(v))
    case v: Double => ("double", java.lang.Double.doubleToRawLongBits(v))
    case other => other
  }
}

case class InterpretedAddOne(child: Expression) extends UnaryExpression with CodegenFallback {
  override def dataType: DataType = LongType
  override protected def nullSafeEval(value: Any): Any = value.asInstanceOf[Long] + 1L
  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

case class RejectCodegen(child: Expression) extends UnaryExpression {
  override def dataType: DataType = LongType
  override protected def nullSafeEval(value: Any): Any = value.asInstanceOf[Long] + 1L
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw new UnsupportedOperationException("intentional test codegen rejection")
  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

case class ThrowOnFirstEvaluation(child: Expression, calls: AtomicInteger)
    extends UnaryExpression
    with CodegenFallback {
  override def dataType: DataType = LongType
  override lazy val deterministic: Boolean = false
  override protected def nullSafeEval(value: Any): Any = {
    if (calls.incrementAndGet() == 1)
      throw new IllegalStateException("intentional evaluation failure")
    value
  }
  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

case class CopyInputString(child: Expression) extends UnaryExpression with CodegenFallback {
  override def dataType: DataType = StringType
  override def eval(input: InternalRow): Any = child.eval(input.copy())
  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

case class CpuHeavy(left: Expression, right: Expression, rounds: Int = 256)
    extends BinaryExpression {
  require(rounds > 0 && rounds <= 4096, "rounds must be between 1 and 4096")
  override def dataType: DataType = LongType
  override protected def nullSafeEval(leftValue: Any, rightValue: Any): Any = {
    var mixed = leftValue.asInstanceOf[Long]
    val salt = rightValue.asInstanceOf[Long]
    var round = 0
    while (round < rounds) {
      mixed = (mixed ^ (mixed >>> 33)) * -49064778989728563L
      mixed = (mixed ^ (mixed >>> 29)) + salt + round.toLong
      round += 1
    }
    mixed ^ (mixed >>> 32)
  }
  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val mixed = ctx.freshName("mixed")
    val round = ctx.freshName("round")
    nullSafeCodeGen(
      ctx,
      ev,
      (leftValue, rightValue) => s"""
      long $mixed = $leftValue;
      for (int $round = 0; $round < $rounds; $round++) {
        $mixed = ($mixed ^ ($mixed >>> 33)) * -49064778989728563L;
        $mixed = ($mixed ^ ($mixed >>> 29)) + $rightValue + (long)$round;
      }
      ${ev.value} = $mixed ^ ($mixed >>> 32);
    """)
  }
  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): Expression = copy(left = newLeft, right = newRight)
}
