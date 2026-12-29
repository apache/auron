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

import java.nio.ByteBuffer
import java.nio.file.{Files, Paths}
import java.util.concurrent.atomic.AtomicInteger

import org.apache.arrow.c.{ArrowArray, Data}
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider
import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.auron.NativeConverters
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.util.GenericArrayData
import org.apache.spark.sql.execution.auron.arrowio.util.{ArrowUtils, ArrowWriter}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

import org.apache.auron.jni.JniBridge
import org.apache.auron.spark.configuration.SparkAuronConfiguration
import org.apache.auron.spark.sql.SparkAuronUDFWrapperContext

class FallbackEvaluatorSuite extends SparkFunSuite with SharedSparkSession {
  import FallbackCodegenTestData._

  private def evaluate(
      evaluator: FallbackEvaluator,
      expr: Expression,
      inputRoot: VectorSchemaRoot,
      allocator: RootAllocator): Vector[Any] = {
    val result = output(allocator, expr)
    try {
      evaluator.eval(inputRoot, result)
      assert(result.getRowCount == inputRoot.getRowCount)
      values(result)
    } finally {
      result.close()
    }
  }

  for (testCase <- cases; nullPercent <- Seq(0, 20, 100)) {
    test(s"${testCase.name}: all evaluators agree with $nullPercent percent nulls") {
      val allocator = new RootAllocator(Long.MaxValue)
      try {
        val batch = input(allocator, 127, nullPercent)
        try {
          val results = scalarModes.map { mode =>
            val expr = testCase.expression()
            val evaluator = FallbackEvaluator.create(expr, schema, mode, 0)
            assert(evaluator.actualMode == mode)
            evaluate(evaluator, expr, batch, allocator)
          }
          results.tail.foreach(result => assert(result == results.head))
        } finally {
          batch.close()
        }
      } finally {
        allocator.close()
      }
    }
  }

  test("empty batches and repeated differently sized batches preserve results") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val testCase = cases.find(_.name == "compound").get
      val evaluators = scalarModes.map { mode =>
        val expr = testCase.expression()
        (expr, FallbackEvaluator.create(expr, schema, mode, 2))
      }
      Seq(0, 1, 2048, 7, 0).foreach { rows =>
        val batch = input(allocator, rows, 20)
        try {
          val results = evaluators.map { case (expr, evaluator) =>
            evaluate(evaluator, expr, batch, allocator)
          }
          results.tail.foreach(result => assert(result == results.head))
        } finally {
          batch.close()
        }
      }
    } finally {
      allocator.close()
    }
  }

  test("nondeterministic expressions initialize by partition and retain state across batches") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 16, 0)
      try {
        val results = scalarModes.map { mode =>
          val expr = Rand(Literal(37L))
          val evaluator = FallbackEvaluator.create(expr, schema, mode, 5)
          val first = evaluate(evaluator, expr, batch, allocator)
          val second = evaluate(evaluator, expr, batch, allocator)
          assert(first != second, s"$mode reset state between batches")
          (first, second)
        }
        results.tail.foreach(result => assert(result == results.head))
        val otherExpr = Rand(Literal(37L))
        val other = FallbackEvaluator.create(otherExpr, schema, "interpreted", 6)
        assert(evaluate(other, otherExpr, batch, allocator) != results.head._1)
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

  test("unsupported direct output types fall back to preallocated generated projection") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 32, 20)
      try {
        def expression: Expression = CreateArray(
          Seq(
            BoundReference(0, LongType, nullable = true),
            BoundReference(1, LongType, nullable = true)))
        val directExpr = expression
        val direct = FallbackEvaluator.create(directExpr, schema, "direct", 0)
        assert(direct.actualMode == "projection_preallocated")
        val interpretedExpr = expression
        val interpreted = FallbackEvaluator.create(interpretedExpr, schema, "interpreted", 0)
        assert(
          evaluate(direct, directExpr, batch, allocator) ==
            evaluate(interpreted, interpretedExpr, batch, allocator))
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

  test("code generation failures select the interpreted evaluator before processing rows") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 32, 20)
      try {
        val results = modes.map { mode =>
          val expr = RejectCodegen(BoundReference(0, LongType, nullable = true))
          val evaluator = FallbackEvaluator.create(expr, schema, mode, 0)
          // direct keeps its batch-sized output allocation when it degrades.
          val expectedMode = if (mode == "direct") "preallocated" else "interpreted"
          assert(evaluator.actualMode == expectedMode)
          evaluate(evaluator, expr, batch, allocator)
        }
        results.tail.foreach(result => assert(result == results.head))
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }
  test("runtime errors propagate without interpreting or replaying a partially evaluated batch") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 4, 0)
      try {
        modes.foreach { mode =>
          val calls = new AtomicInteger()
          val expr = ThrowOnFirstEvaluation(BoundReference(0, LongType, true), calls)
          val evaluator = FallbackEvaluator.create(expr, schema, mode, 0)
          assert(evaluator.actualMode == mode)
          val error = intercept[IllegalStateException] {
            evaluate(evaluator, expr, batch, allocator)
          }
          assert(error.getMessage == "intentional evaluation failure")
          assert(calls.get() == 1, s"$mode replayed the expression after a runtime exception")
        }
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

  test("generated scalar projections respect null guards around repeated fallible operands") {
    val inputSchema = schema.add("unused", ArrayType(LongType))
    val rows = Seq(
      new GenericInternalRow(Array[Any](null, 1L, UTF8String.fromString("invalid"), null)),
      new GenericInternalRow(Array[Any](1L, 1L, UTF8String.fromString("3"), null)))
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = inputFromRows(allocator, inputSchema, rows)
      try {
        for (cse <- Seq(false, true)) {
          val conf = new SQLConf
          conf.setConfString("spark.sql.ansi.enabled", "true")
          conf.setConfString("spark.sql.subexpressionElimination.enabled", cse.toString)
          SQLConf.withExistingConf(conf) {
            val operand = Cast(BoundReference(2, StringType, nullable = true), LongType)
            val expr = Add(BoundReference(0, LongType, nullable = true), Add(operand, operand))
            for (mode <- Seq("projection", "projection_preallocated", "direct")) {
              val evaluator = FallbackEvaluator.create(expr, inputSchema, mode, 0)
              val expectedMode = if (mode == "direct") "projection_preallocated" else mode
              assert(evaluator.actualMode == expectedMode)
              assert(evaluate(evaluator, expr, batch, allocator) == Vector[Any](null, 7L))
            }
          }
        }
      } finally batch.close()
    } finally allocator.close()
  }

  test("flat primitive input and output types retain values and nulls") {
    val types = Seq(
      BooleanType,
      ByteType,
      ShortType,
      IntegerType,
      LongType,
      FloatType,
      DoubleType,
      DateType,
      TimestampType,
      StringType)
    val inputSchema = StructType(types.zipWithIndex.map { case (dataType, i) =>
      StructField(s"c$i", dataType, nullable = true)
    })
    val inputRows = Seq(
      Array[Any](
        true,
        Byte.MinValue,
        Short.MinValue,
        Int.MinValue,
        Long.MinValue,
        -0.0f,
        Double.NaN,
        -1,
        -1234567890123L,
        UTF8String.fromString("héllo 世界")),
      Array.fill[Any](types.size)(null),
      Array[Any](
        false,
        Byte.MaxValue,
        Short.MaxValue,
        Int.MaxValue,
        Long.MaxValue,
        Float.PositiveInfinity,
        Double.NegativeInfinity,
        20000,
        1234567890123L,
        UTF8String.fromString("")))
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = VectorSchemaRoot.create(ArrowUtils.toArrowSchema(inputSchema), allocator)
      try {
        val writer = ArrowWriter.create(batch)
        inputRows.foreach(row => writer.write(new GenericInternalRow(row)))
        writer.finish()
        types.zipWithIndex.foreach { case (dataType, ordinal) =>
          val expected = (0 until batch.getRowCount).map { row =>
            val vector = batch.getVector(ordinal)
            if (vector.isNull(row)) null else stableValue(vector.getObject(row))
          }.toVector
          scalarModes.foreach { mode =>
            val expr = BoundReference(ordinal, dataType, nullable = true)
            val evaluator = FallbackEvaluator.create(expr, inputSchema, mode, 0)
            assert(evaluator.actualMode == mode, s"$mode did not handle $dataType")
            assert(evaluate(evaluator, expr, batch, allocator) == expected, s"$mode: $dataType")
          }
        }
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

  test("fallback configuration accepts only interpreted and grouped_fused") {
    val option = SparkAuronConfiguration.UDF_FALLBACK_EVALUATION_MODE
    val key = "spark.auron.udf.fallback.evalMode"
    val conf = new SQLConf
    SQLConf.withExistingConf(conf) {
      assert(option.defaultValue() == "interpreted")
      assert(NativeConverters.fallbackEvaluationMode == "interpreted")
      Seq("interpreted", "grouped_fused").foreach { mode =>
        conf.setConfString(key, mode)
        assert(!option.validate(mode).isPresent)
        assert(NativeConverters.fallbackEvaluationMode == mode)
      }
      val invalidModes = Seq(
        "preallocated",
        "projection",
        "projection_preallocated",
        "direct",
        "grouped_separate",
        "",
        "GROUPED_FUSED",
        "unknown")
      invalidModes.foreach { mode =>
        conf.setConfString(key, mode)
        assert(option.validate(mode).isPresent)
        assert(NativeConverters.fallbackEvaluationMode == "interpreted", mode)
      }
    }
  }

  test("fusion eligibility uses the original expression and the driver's field limit") {
    val conf = new SQLConf
    SQLConf.withExistingConf(conf) {
      val x = AttributeReference("x", LongType, nullable = true)()
      def wrapper(child: Expression) =
        NativeConverters.convertExpr(InterpretedAddOne(child)).getSparkUdfWrapperExpr

      assert(wrapper(x).getFusionMaxFields == 0)
      conf.setConfString("spark.auron.udf.fallback.evalMode", "grouped_fused")
      conf.setConfString("spark.sql.codegen.maxFields", "4")
      conf.setConfString("spark.sql.subexpressionElimination.enabled", "false")
      val eligible = wrapper(x)
      assert(eligible.getFusionMaxFields == 4)
      assert(!eligible.getFusionSubexpressionElimination)

      val random = Cast(new Randn(Literal(42L)), LongType)
      val randomInput = wrapper(random)
      val (bound, _) =
        NativeConverters.deserializeExpression[Expression, FallbackExpressionPayload](
          randomInput.getSerialized.toByteArray)
      assert(bound.deterministic && randomInput.getParamsCount == 1)
      assert(randomInput.getFusionMaxFields == 0)
      val dateCast = Cast(InterpretedAddOne(random), TimestampType, Some("UTC"))
      val nested = NativeConverters.convertExpr(dateCast).getSparkUdfWrapperExpr
      assert(nested.getParams(0).hasSparkUdfWrapperExpr && nested.getFusionMaxFields == 0)

      conf.setConfString("spark.sql.codegen.maxFields", "1")
      assert(wrapper(x).getFusionMaxFields == 0)
    }
  }

  test("the scalar evaluator rejects unknown modes") {
    Seq("", "DIRECT", "unknown").foreach { invalid =>
      intercept[IllegalArgumentException] {
        FallbackEvaluator.create(cases.head.expression(), schema, invalid, 0)
      }
    }
  }

  test("a grouped callback recovers only from generation failure and keeps all outputs") {
    val valid = cases.head.expression()
    val invalidCode = RejectCodegen(BoundReference(1, LongType, nullable = true))
    val expressions = Seq(valid, invalidCode)
    val evaluator =
      FallbackEvaluator.createGroup(expressions, schema, 0, useSubexpressionElimination = true)
    assert(evaluator.actualMode == "grouped_scalar_fallback")
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 63, 20)
      val struct = CreateStruct(expressions)
      val result = VectorSchemaRoot.create(ArrowUtils.toArrowSchema(struct.dataType), allocator)
      try {
        evaluator.eval(batch, result)
        assert(result.getRowCount == batch.getRowCount)
        expressions.zipWithIndex.foreach { case (expression, i) =>
          val expected = evaluate(
            FallbackEvaluator.create(expression, schema, "interpreted", 0),
            expression,
            batch,
            allocator)
          val vector = result.getVector(i)
          assert((0 until result.getRowCount).map(row => vector.getObject(row)) == expected)
        }
      } finally {
        result.close()
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

  test("expression serialization retains the captured mode and input schema") {
    scalarModes.foreach { mode =>
      val expr = cases.head.expression()
      val payload = FallbackExpressionPayload(schema, mode)
      val bytes = NativeConverters.serializeExpression(
        expr.asInstanceOf[Expression with Serializable],
        payload)
      val (restored, restoredPayload) =
        NativeConverters.deserializeExpression[Expression, FallbackExpressionPayload](bytes)
      assert(restored.semanticEquals(expr))
      assert(restoredPayload == payload)
    }
  }

  test("serialized payload modes execute through the scalar fallback Arrow FFI wrapper") {
    Files.createDirectories(Paths.get(System.getProperty("java.io.tmpdir")))
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 63, 20)
      try {
        val expr = cases.find(_.name == "compound").get.expression()
        val expected = evaluate(
          FallbackEvaluator.create(expr, schema, "interpreted", 0),
          expr,
          batch,
          allocator)
        val payloads: Seq[(String, Serializable)] = scalarModes.map { mode =>
          mode -> FallbackExpressionPayload(schema, mode)
        } :+ ("legacy interpreted" -> schema)
        payloads.foreach { case (mode, payload) =>
          val bytes = NativeConverters.serializeExpression(
            expr.asInstanceOf[Expression with Serializable],
            payload)
          val context = SparkAuronUDFWrapperContext(ByteBuffer.wrap(bytes))
          val dictionaries = new MapDictionaryProvider()
          val inputArray = ArrowArray.allocateNew(allocator)
          val outputArray = ArrowArray.allocateNew(allocator)
          val result = output(allocator, expr)
          try {
            Data.exportVectorSchemaRoot(allocator, batch, dictionaries, inputArray)
            context.eval(inputArray.memoryAddress(), outputArray.memoryAddress())
            Data.importIntoVectorSchemaRoot(allocator, outputArray, result, dictionaries)
            assert(result.getRowCount == batch.getRowCount)
            assert(values(result) == expected, s"FFI $mode output mismatch")
          } finally {
            result.close()
            outputArray.close()
            inputArray.close()
            dictionaries.close()
          }
        }
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

  test("the grouped JNI entry rebinds shared and reordered scalar inputs once across batches") {
    def serialized(expr: Expression, input: StructType): ByteBuffer =
      ByteBuffer.wrap(
        NativeConverters.serializeExpression(
          expr.asInstanceOf[Expression with Serializable],
          FallbackExpressionPayload(input, "direct")))

    val first = Subtract(BoundReference(0, LongType, true), BoundReference(1, LongType, true))
    val second = Concat(
      Seq(
        BoundReference(0, StringType, true),
        Cast(BoundReference(1, LongType, true), StringType)))
    val context = JniBridge.getGroupedAuronUDFWrapperContext(
      Array(
        serialized(first, StructType(Seq(schema(1), schema(0)))),
        serialized(second, StructType(Seq(schema(2), schema(0))))),
      Array(Array(1, 0), Array(2, 0)),
      true)
    val outputSchema = ArrowUtils.toArrowSchema(CreateStruct(Seq(first, second)).dataType)
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      for (rows <- Seq(0, 27, 5)) {
        val batch = input(allocator, rows, 20)
        val result = VectorSchemaRoot.create(outputSchema, allocator)
        val inputArray = ArrowArray.allocateNew(allocator)
        val outputArray = ArrowArray.allocateNew(allocator)
        val dictionaries = new MapDictionaryProvider()
        try {
          Data.exportVectorSchemaRoot(allocator, batch, dictionaries, inputArray)
          context.eval(inputArray.memoryAddress(), outputArray.memoryAddress())
          Data.importIntoVectorSchemaRoot(allocator, outputArray, result, dictionaries)
          assert(result.getRowCount == rows)
          (0 until rows).foreach { i =>
            val x = Option(batch.getVector(0).getObject(i)).map(_.asInstanceOf[Long])
            val y = Option(batch.getVector(1).getObject(i)).map(_.asInstanceOf[Long])
            val s = Option(batch.getVector(2).getObject(i)).map(_.toString)
            assert(Option(result.getVector(0).getObject(i)) == (for (a <- x; b <- y) yield b - a))
            assert(
              Option(result.getVector(1).getObject(i)).map(_.toString) ==
                (for (a <- x; b <- s) yield b + a.toString))
          }
        } finally {
          dictionaries.close()
          outputArray.close()
          inputArray.close()
          result.close()
          batch.close()
        }
      }
    } finally allocator.close()
  }

  test("typed string null and CodegenFallback row copies work in direct kernels") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val batch = input(allocator, 32, 20)
      try {
        Seq[() => Expression](
          () => Literal.create(null, StringType),
          () => CopyInputString(BoundReference(2, StringType, nullable = true))).foreach {
          makeExpr =>
            val results = modes.map { mode =>
              val expr = makeExpr()
              val evaluator = FallbackEvaluator.create(expr, schema, mode, 0)
              assert(evaluator.actualMode == mode)
              evaluate(evaluator, expr, batch, allocator)
            }
            results.tail.foreach(result => assert(result == results.head))
        }
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

  test("preallocated controls preserve variable strings and nested output across batch sizes") {
    def expanded: Expression = Upper(
      Concat(
        Seq(
          BoundReference(2, StringType, nullable = true),
          BoundReference(2, StringType, nullable = true),
          Literal("tail"))))
    val expressions: Seq[() => Expression] = Seq(
      () => expanded,
      () =>
        CreateNamedStruct(
          Seq(
            Literal("text"),
            expanded,
            Literal("items"),
            CreateArray(
              Seq(
                BoundReference(2, StringType, nullable = true),
                expanded,
                Literal.create(null, StringType))))))
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      expressions.foreach { makeExpr =>
        val evaluators = writerModes.map { mode =>
          val expr = makeExpr()
          val evaluator = FallbackEvaluator.create(expr, schema, mode, 0)
          assert(evaluator.actualMode == mode)
          (expr, evaluator)
        }
        Seq(0, 1, 257, 3, 0).foreach { count =>
          val rows = (0 until count).map { i =>
            val text =
              if (i % 7 == 0) null
              else UTF8String.fromString("héllo世界" * ((i * 37) % 1024))
            new GenericInternalRow(Array[Any](i.toLong, 1L, text))
          }
          val batch = inputFromRows(allocator, schema, rows)
          try {
            val results = evaluators.map { case (expr, evaluator) =>
              evaluate(evaluator, expr, batch, allocator)
            }
            results.tail.foreach(result => assert(result == results.head))
          } finally {
            batch.close()
          }
        }
      }
    } finally {
      allocator.close()
    }
  }

  test("preallocated controls retain nested input values and nulls including empty batches") {
    val nestedType = StructType(
      Seq(
        StructField("text", StringType, nullable = true),
        StructField("items", ArrayType(StringType, containsNull = true), nullable = true)))
    val inputSchema = StructType(Seq(StructField("nested", nestedType, nullable = true)))
    val populated = new GenericInternalRow(
      Array[Any](
        new GenericInternalRow(
          Array[Any](
            UTF8String.fromString("世界" * 1000),
            new GenericArrayData(Array[Any](UTF8String.fromString("hello"), null))))))
    val nullFields =
      new GenericInternalRow(Array[Any](new GenericInternalRow(Array[Any](null, null))))
    val nullStruct = new GenericInternalRow(Array[Any](null))
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val evaluators = writerModes.map { mode =>
        val expr = BoundReference(0, nestedType, nullable = true)
        val evaluator = FallbackEvaluator.create(expr, inputSchema, mode, 0)
        assert(evaluator.actualMode == mode)
        (expr, evaluator)
      }
      Seq(0, 97, 1, 0).foreach { count =>
        val sourceRows = (0 until count).map(i => Seq(populated, nullFields, nullStruct)(i % 3))
        val batch = inputFromRows(allocator, inputSchema, sourceRows)
        try {
          val results = evaluators.map { case (expr, evaluator) =>
            evaluate(evaluator, expr, batch, allocator)
          }
          results.tail.foreach(result => assert(result == results.head))
        } finally {
          batch.close()
        }
      }
    } finally {
      allocator.close()
    }
  }

  test("CPU-heavy generated loops retain wrapping arithmetic and nullable input semantics") {
    val allocator = new RootAllocator(Long.MaxValue)
    try {
      val sourceRows = Seq(
        new GenericInternalRow(Array[Any](Long.MinValue, Long.MaxValue, null)),
        new GenericInternalRow(Array[Any](Long.MaxValue, Long.MinValue, null)),
        new GenericInternalRow(Array[Any](null, 1L, null)),
        new GenericInternalRow(Array[Any](1L, null, null)),
        new GenericInternalRow(Array[Any](0L, 0L, null)))
      val batch = inputFromRows(allocator, schema, sourceRows)
      try {
        Seq(1, cpuHeavyRounds).foreach { rounds =>
          val results = scalarModes.map { mode =>
            val expr = CpuHeavy(
              BoundReference(0, LongType, nullable = true),
              BoundReference(1, LongType, nullable = true),
              rounds)
            val evaluator = FallbackEvaluator.create(expr, schema, mode, 0)
            assert(evaluator.actualMode == mode)
            evaluate(evaluator, expr, batch, allocator)
          }
          results.tail.foreach(result => assert(result == results.head))
          assert(results.head(2) == null && results.head(3) == null)
        }
      } finally {
        batch.close()
      }
    } finally {
      allocator.close()
    }
  }

}
