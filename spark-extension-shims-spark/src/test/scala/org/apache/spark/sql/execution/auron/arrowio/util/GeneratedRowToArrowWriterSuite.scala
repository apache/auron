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
package org.apache.spark.sql.execution.auron.arrowio.util

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{Float4Vector, Float8Vector, VarCharVector, VectorSchemaRoot}
import org.apache.arrow.vector.complex.{MapVector, StructVector}
import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.auron.util.Using
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

class GeneratedRowToArrowWriterSuite extends SparkFunSuite {
  private val schema = new StructType()
    .add("flag", BooleanType, nullable = false)
    .add("byte", ByteType)
    .add("short", ShortType)
    .add("int", IntegerType)
    .add("long", LongType)
    .add("float", FloatType)
    .add("double", DoubleType)
    .add("date", DateType)
    .add("timestamp", TimestampType)

  private def input(index: Int): GenericInternalRow = {
    val floats = Array(-0.0f, Float.NaN, Float.PositiveInfinity, Float.NegativeInfinity, 1.5f)
    val doubles =
      Array(-0.0d, Double.NaN, Double.NegativeInfinity, Double.PositiveInfinity, 3.25d)
    val values = Array[Any](
      index % 2 == 0,
      (index - 128).toByte,
      (-3 * index).toShort,
      Int.MinValue + index,
      Long.MaxValue - index,
      floats(index % floats.length),
      doubles(index % doubles.length),
      index - 160,
      index.toLong * 123456L - 10000000L)
    for (column <- 1 until values.length if (index + column) % 7 == 0) {
      values(column) = null
    }
    new GenericInternalRow(values)
  }

  private def assertSameBatch(expected: VectorSchemaRoot, actual: VectorSchemaRoot): Unit = {
    assert(actual.getRowCount == expected.getRowCount)
    for (column <- schema.indices) {
      val left = expected.getVector(column)
      val right = actual.getVector(column)
      assert(right.getValueCount == left.getValueCount)
      for (row <- 0 until expected.getRowCount) {
        withClue(s"row=$row column=$column ") {
          assert(right.isNull(row) == left.isNull(row))
          if (!left.isNull(row)) {
            (left, right) match {
              case (a: Float4Vector, b: Float4Vector) =>
                assert(
                  java.lang.Float.floatToRawIntBits(a.get(row)) ==
                    java.lang.Float.floatToRawIntBits(b.get(row)))
              case (a: Float8Vector, b: Float8Vector) =>
                assert(
                  java.lang.Double.doubleToRawLongBits(a.get(row)) ==
                    java.lang.Double.doubleToRawLongBits(b.get(row)))
              case _ => assert(right.getObject(row) == left.getObject(row))
            }
          }
        }
      }
    }
  }

  test("generated fixed-width writes match the generic writer across rows and fresh batches") {
    val makeWriter = GeneratedRowToArrowWriter.factory(schema).get
    val arrowSchema = ArrowUtils.toArrowSchema(schema)
    val toUnsafe = UnsafeProjection.create(schema)
    Using.resource(new RootAllocator(Long.MaxValue)) { allocator =>
      Seq(0, 1, 257, 3).foreach { count =>
        Using.resources(
          VectorSchemaRoot.create(arrowSchema, allocator),
          VectorSchemaRoot.create(arrowSchema, allocator)) { (expected, actual) =>
          val generic = ArrowWriter.create(expected)
          val generated = makeWriter(actual)
          for (index <- 0 until count) {
            val row = input(index)
            val source = if (index % 2 == 0) toUnsafe(row) else row
            generic.write(source)
            generated.write(source)
            assert(generated.currentCount == index + 1)
          }
          generic.finish()
          generated.finish()
          assert(actual.getRowCount == count)
          assertSameBatch(expected, actual)
        }
      }
    }
  }

  test("row writers share the small default capacity and fallback can preallocate the batch") {
    val ints = new StructType().add("value", IntegerType)
    val arrowSchema = ArrowUtils.toArrowSchema(ints)
    Using.resource(new RootAllocator(Long.MaxValue)) { allocator =>
      Using.resources(
        VectorSchemaRoot.create(arrowSchema, allocator),
        VectorSchemaRoot.create(arrowSchema, allocator),
        VectorSchemaRoot.create(arrowSchema, allocator)) { (generic, generated, preallocated) =>
        ArrowWriter.create(generic)
        GeneratedRowToArrowWriter.factory(ints).get(generated)
        ArrowWriter.create(preallocated, 1024)
        val capacity = generic.getVector(0).getValueCapacity
        assert(capacity >= 16 && capacity < 1024)
        assert(generated.getVector(0).getValueCapacity == capacity)
        assert(preallocated.getVector(0).getValueCapacity >= 1024)
      }
    }
  }

  test("partitions reuse factories by ordered types while honoring the current field limit") {
    val first = new StructType().add("a", StringType, nullable = false).add("b", IntegerType)
    val renamed = new StructType().add("x", StringType).add("y", IntegerType, nullable = false)
    val reordered = new StructType().add("y", IntegerType).add("x", StringType)
    val bind = GeneratedRowToArrowWriter.factory(first).get
    assert(GeneratedRowToArrowWriter.factory(renamed).get eq bind)
    assert(GeneratedRowToArrowWriter.factory(reordered).get ne bind)

    val restricted = new SQLConf()
    restricted.setConfString("spark.sql.codegen.maxFields", "1")
    SQLConf.withExistingConf(restricted) {
      assert(GeneratedRowToArrowWriter.factory(renamed).isEmpty)
    }
  }

  test("factories are isolated across Spark compiler class loaders") {
    val thread = Thread.currentThread()
    val previous = thread.getContextClassLoader
    val original = GeneratedRowToArrowWriter.factory(schema).get
    try {
      thread.setContextClassLoader(new ClassLoader(previous) {})
      val isolated = GeneratedRowToArrowWriter.factory(schema).get
      assert(isolated ne original)
      assert(GeneratedRowToArrowWriter.factory(schema).get eq isolated)
    } finally {
      thread.setContextClassLoader(previous)
    }
    assert(GeneratedRowToArrowWriter.factory(schema).get eq original)
  }

  test("a trailing run of nulls spans multiple vector allocations") {
    val nullable = new StructType().add("value", IntegerType)
    Using.resource(new RootAllocator(Long.MaxValue)) { allocator =>
      Using.resource(VectorSchemaRoot.create(ArrowUtils.toArrowSchema(nullable), allocator)) {
        root =>
          val writer = GeneratedRowToArrowWriter.factory(nullable).get(root)
          writer.write(new GenericInternalRow(Array[Any](17)))
          val missing = new GenericInternalRow(1)
          (1 until 4097).foreach(_ => writer.write(missing))
          writer.finish()
          val values = root.getVector(0)
          assert(root.getRowCount == 4097)
          assert(values.getValueCount == 4097)
          assert(values.getObject(0) == 17)
          assert((1 until 4097).forall(values.isNull))
      }
    }
  }

  private def mapData(keys: Array[UTF8String], values: Array[UTF8String]): ArrayBasedMapData =
    new ArrayBasedMapData(new GenericArrayData(keys), new GenericArrayData(values))

  private def assertStringVector(expected: VarCharVector, actual: VarCharVector): Unit = {
    assert(actual.getValueCount == expected.getValueCount)
    for (i <- 0 until expected.getValueCount) {
      assert(actual.isNull(i) == expected.isNull(i))
      assert(actual.getStartOffset(i) == expected.getStartOffset(i))
      assert(actual.getEndOffset(i) == expected.getEndOffset(i))
      if (!expected.isNull(i)) assert(java.util.Arrays.equals(actual.get(i), expected.get(i)))
    }
  }

  private def assertMapVector(expected: MapVector, actual: MapVector): Unit = {
    assert(actual.getValueCount == expected.getValueCount)
    for (i <- 0 until expected.getValueCount) {
      assert(actual.isNull(i) == expected.isNull(i))
      assert(actual.getElementStartIndex(i) == expected.getElementStartIndex(i))
      assert(actual.getElementEndIndex(i) == expected.getElementEndIndex(i))
    }
    val left = expected.getDataVector.asInstanceOf[StructVector]
    val right = actual.getDataVector.asInstanceOf[StructVector]
    assert(right.getValueCount == left.getValueCount)
    assert((0 until right.getValueCount).forall(i => !right.isNull(i)))
    Seq(MapVector.KEY_NAME, MapVector.VALUE_NAME).foreach { name =>
      assertStringVector(
        left.getChild(name, classOf[VarCharVector]),
        right.getChild(name, classOf[VarCharVector]))
    }
  }

  test("string and map writers preserve offsets, validity and bytes across batch growth") {
    val testSchema = new StructType()
      .add("date", StringType)
      .add("retain", MapType(StringType, StringType, valueContainsNull = true))
      .add("other", MapType(StringType, StringType, valueContainsNull = false))
    val bind = GeneratedRowToArrowWriter.factory(testSchema).get
    val toUnsafe = UnsafeProjection.create(testSchema)
    val arrowSchema = ArrowUtils.toArrowSchema(testSchema)
    val texts = Array(
      UTF8String.fromString(""),
      UTF8String.fromString("测试🦊"),
      UTF8String.fromString("é" * 32000),
      UTF8String.fromBytes(Array[Byte](0, -1, -128, 42)))
    val keys = Array.tabulate(71)(i => UTF8String.fromString(s"键-${71 - i}"))
    val empty = mapData(Array.empty[UTF8String], Array.empty[UTF8String])
    val large = mapData(
      keys,
      Array.tabulate[UTF8String](keys.length) { i =>
        if (i % 7 == 0) null else texts(i % 2)
      })
    val short = mapData(Array(texts(1), texts(0)), Array(null, texts(3)))
    val required = mapData(Array(texts(0)), Array(texts(1)))

    Using.resource(new RootAllocator(Long.MaxValue)) { allocator =>
      Seq(0, 130, 5, 0).foreach { count =>
        Using.resources(
          VectorSchemaRoot.create(arrowSchema, allocator),
          VectorSchemaRoot.create(arrowSchema, allocator)) { (expected, actual) =>
          val generic = ArrowWriter.create(expected)
          val generated = bind(actual)
          for (i <- 0 until count) {
            val retain = i % 6 match {
              case 0 => empty
              case 1 => short
              case 2 => large
              case _ => null
            }
            val row = new GenericInternalRow(
              Array[Any](
                if (i % 5 == 4) null else texts(i % texts.length),
                retain,
                if (i % 4 == 0) null else if (i % 4 == 1) empty else required))
            val source = if (i % 2 == 0) toUnsafe(row) else row
            generic.write(source)
            generated.write(source)
          }
          generic.finish()
          generated.finish()
          assert(actual.getRowCount == count)
          assert(generated.currentCount == count)
          assertStringVector(
            expected.getVector(0).asInstanceOf[VarCharVector],
            actual.getVector(0).asInstanceOf[VarCharVector])
          Seq(1, 2).foreach { i =>
            assertMapVector(
              expected.getVector(i).asInstanceOf[MapVector],
              actual.getVector(i).asInstanceOf[MapVector])
          }
        }
      }
    }
  }

  test("off-heap strings are copied out of a reusable source, including map keys and values") {
    val testSchema =
      new StructType().add("s", StringType).add("m", MapType(StringType, StringType))
    val arrowSchema = ArrowUtils.toArrowSchema(testSchema)
    val bytes = UTF8String.fromString("设备-🦊").getBytes
    Using.resource(new RootAllocator(Long.MaxValue)) { allocator =>
      Using.resources(
        allocator.buffer(bytes.length + 5),
        VectorSchemaRoot.create(arrowSchema, allocator)) { (buffer, output) =>
        buffer.setBytes(5, bytes)
        val slice = UTF8String.fromAddress(null, buffer.memoryAddress() + 5L, bytes.length)
        val row = new GenericInternalRow(Array[Any](slice, mapData(Array(slice), Array(slice))))
        val writer = GeneratedRowToArrowWriter.factory(testSchema).get(output)
        writer.write(row)
        buffer.setZero(5, bytes.length)
        writer.finish()
        val strings = output.getVector(0).asInstanceOf[VarCharVector]
        assert(java.util.Arrays.equals(strings.get(0), bytes))
        val entries =
          output.getVector(1).asInstanceOf[MapVector].getDataVector.asInstanceOf[StructVector]
        Seq(MapVector.KEY_NAME, MapVector.VALUE_NAME).foreach { name =>
          assert(
            java.util.Arrays.equals(entries.getChild(name, classOf[VarCharVector]).get(0), bytes))
        }
      }
    }
  }

  test("empty, wide and unsupported nested schemas keep the generic writer") {
    assert(GeneratedRowToArrowWriter.factory(new StructType()).isEmpty)
    val wide = StructType((0 to SQLConf.get.wholeStageMaxNumFields).map { i =>
      StructField(s"c$i", IntegerType)
    })
    assert(GeneratedRowToArrowWriter.factory(wide).isEmpty)
    Seq(
      MapType(IntegerType, StringType),
      MapType(StringType, IntegerType),
      MapType(StringType, MapType(StringType, StringType)),
      ArrayType(StringType)).foreach { unsupported =>
      assert(GeneratedRowToArrowWriter.factory(schema.add("unsupported", unsupported)).isEmpty)
    }
  }
}
