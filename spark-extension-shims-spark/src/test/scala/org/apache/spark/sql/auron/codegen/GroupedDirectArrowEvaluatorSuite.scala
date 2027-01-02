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

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.execution.auron.arrowio.util.ArrowUtils
import org.apache.spark.sql.execution.auron.columnar.ColumnarHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import org.apache.auron.sparkver

class GroupedDirectArrowEvaluatorSuite extends SparkFunSuite {
  import FallbackCodegenTestData._

  private val x = BoundReference(0, LongType, nullable = true)
  private val y = BoundReference(1, LongType, nullable = true)
  private val text = BoundReference(2, StringType, nullable = true)

  private def withOutput(expressions: Seq[Expression], allocator: RootAllocator)(
      f: VectorSchemaRoot => Unit): Unit = {
    val fields = expressions.zipWithIndex.map { case (expr, i) =>
      StructField(s"out$i", expr.dataType, expr.nullable)
    }
    val output = VectorSchemaRoot.create(ArrowUtils.toArrowSchema(StructType(fields)), allocator)
    try f(output)
    finally output.close()
  }

  for (fused <- Seq(false, true)) {
    test(
      s"grouped direct output order, independent nulls and variable-width results, fused=$fused") {
      val expressions = Seq(Add(x, Literal(7L)), Upper(text), Add(y, Literal(9L)), Lower(text))
      val evaluator = DirectArrowEvaluator.createGroup(expressions, schema, 0, fused)
      assert(evaluator.actualMode == (if (fused) "grouped_fused" else "grouped_separate"))
      val allocator = new RootAllocator(Long.MaxValue)
      try {
        Seq(0, 53, 3).foreach { rows =>
          val batch = input(allocator, rows, 30)
          try {
            withOutput(expressions, allocator) { output =>
              evaluator.eval(batch, output)
              assert(output.getRowCount == rows)
              ColumnarHelper.rootRowsIter(batch).zipWithIndex.foreach { case (row, i) =>
                expressions.zipWithIndex.foreach { case (expr, j) =>
                  val expected = Option(expr.eval(row)).map(_.toString)
                  assert(Option(output.getVector(j).getObject(i)).map(_.toString) == expected)
                }
              }
            }
          } finally batch.close()
        }
      } finally allocator.close()
    }
  }

  test("fused codegen evaluates a shared expensive deterministic subtree once per row with CSE") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 41, 0)
      try {
        for (fused <- Seq(false, true); useCse <- Seq(false, true)) {
          val counter = new AtomicInteger
          val shared = CountSharedEvaluation(CpuHeavy(x, y, 64), counter)
          val exprs = Seq(Add(shared, Literal(7L)), Subtract(shared, Literal(9L)))
          val evaluator = DirectArrowEvaluator.createGroup(exprs, schema, 0, fused, useCse)
          withOutput(exprs, allocator) { result =>
            evaluator.eval(batch, result)
            val expectedCalls = batch.getRowCount * (if (fused && useCse) 1 else 2)
            assert(counter.get() == expectedCalls)
            ColumnarHelper.rootRowsIter(batch).zipWithIndex.foreach { case (row, i) =>
              val value = shared.child.eval(row).asInstanceOf[Long]
              assert(result.getVector(0).getObject(i) == value + 7L)
              assert(result.getVector(1).getObject(i) == value - 9L)
            }
          }
        }
      } finally batch.close()
    } finally allocator.close()
  }

  test("shared right operands remain unevaluated when both left operands are null") {
    val allocator = new RootAllocator(Long.MaxValue)
    val rows = Seq(new GenericInternalRow(Array[Any](null, 1L, null)))
    try {
      val batch = inputFromRows(allocator, schema, rows)
      try {
        val counter = new AtomicInteger
        val shared = CountSharedEvaluation(y, counter)
        val exprs = Seq(Add(x, shared), Subtract(x, shared))
        val evaluator = DirectArrowEvaluator.createGroup(exprs, schema, 0, fused = true)
        withOutput(exprs, allocator) { result =>
          evaluator.eval(batch, result)
          assert(result.getVector(0).isNull(0) && result.getVector(1).isNull(0))
          assert(counter.get() == 0)
        }
      } finally batch.close()
    } finally allocator.close()
  }

  test("fused kernels release cached strings at batch exit including a failed batch") {
    val shared = Upper(text)
    val fail = ThrowOnFirstEvaluation(y, new AtomicInteger)
    val exprs = Seq(Length(shared), OctetLength(shared), If(IsNotNull(x), fail, Literal(0L)))
    val evaluator = DirectArrowEvaluator.createGroup(
      exprs,
      schema,
      0,
      fused = true,
      useSubexpressionElimination = true)

    def fields(obj: AnyRef): Iterator[AnyRef] = obj.getClass.getDeclaredFields.iterator.map { f =>
      f.setAccessible(true)
      f.get(obj)
    }
    val kernel = fields(evaluator).collectFirst { case kernels: Array[DirectArrowKernel] =>
      kernels.head
    }.get
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val textValue = UTF8String.fromString("a" * 4096)
      for (xValue <- Seq(null, Long.box(1L))) {
        val row = new GenericInternalRow(Array[Any](xValue, 1L, textValue))
        val batch = inputFromRows(allocator, schema, Seq(row))
        try {
          withOutput(exprs, allocator) { output =>
            if (xValue == null) {
              evaluator.eval(batch, output)
              assert(output.getVector(0).getObject(0) == textValue.numBytes())
            } else {
              intercept[IllegalStateException](evaluator.eval(batch, output))
            }
          }
        } finally batch.close()
        // Spark emits mutable states as individual fields or as arrays of fields.
        val retained = fields(kernel)
          .flatMap {
            case values: Array[AnyRef] => values.iterator
            case value => Iterator.single(value)
          }
          .collect { case s: UTF8String => s }
        assert(!retained.exists(_.numBytes() == textValue.numBytes()))
      }
    } finally allocator.close()
  }

  test("an accepted group can run with a smaller callback thread field limit") {
    val conf = new SQLConf
    conf.setConfString("spark.sql.codegen.maxFields", "2")
    val exprs = Seq(Add(x, Literal(1L)), Add(y, Literal(1L)))
    SQLConf.withExistingConf(conf) {
      val evaluator = DirectArrowEvaluator.createGroup(exprs, schema, 0, fused = true)
      assert(evaluator.actualMode == "grouped_fused")
    }
  }

  test("group codegen rejects invalid output counts, ordinals and types") {
    val invalid =
      Seq(Seq(x), Seq(x, BoundReference(9, LongType, true)), Seq(x, CreateArray(Seq(x))))
    invalid.foreach { expressions =>
      intercept[IllegalArgumentException] {
        DirectArrowEvaluator.createGroup(expressions, schema, 0, fused = true)
      }
    }
  }
}

private case class CountSharedEvaluation(child: Expression, counter: AtomicInteger)
    extends UnaryExpression
    with CodegenFallback {
  override def dataType: DataType = LongType
  override protected def nullSafeEval(input: Any): Any = {
    counter.incrementAndGet()
    input
  }
  @sparkver("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}
