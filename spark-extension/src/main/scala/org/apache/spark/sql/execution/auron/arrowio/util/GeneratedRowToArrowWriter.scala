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

import java.util.{Collections, LinkedHashMap}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.arrow.vector._
import org.apache.arrow.vector.complex.{MapVector, StructVector}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeAndComment, CodeGenerator}
import org.apache.spark.sql.catalyst.util.MapData
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

trait RowToArrowBatchWriter {
  def write(row: InternalRow): Unit
  def currentCount: Int
  def finish(): Unit
}

/** Bound once per batch. Arrow stores one entry struct for every key/value pair. */
final private[sql] class StringMapColumnWriter(vector: MapVector) {
  private val entries = vector.getDataVector.asInstanceOf[StructVector]
  private val keys = entries.getChild(MapVector.KEY_NAME).asInstanceOf[VarCharVector]
  private val values = entries.getChild(MapVector.VALUE_NAME).asInstanceOf[VarCharVector]

  def write(rowIndex: Int, map: MapData): Unit = {
    val start = vector.startNewValue(rowIndex)
    val size = map.numElements()
    val keyArray = map.keyArray()
    val valueArray = map.valueArray()
    var i = 0
    while (i < size) {
      val entry = start + i
      entries.setIndexDefined(entry)
      if (keyArray.isNullAt(i)) keys.setNull(entry)
      else GeneratedRowToArrowWriter.writeString(keys, entry, keyArray.getUTF8String(i))
      if (valueArray.isNullAt(i)) values.setNull(entry)
      else GeneratedRowToArrowWriter.writeString(values, entry, valueArray.getUTF8String(i))
      i += 1
    }
    vector.endValue(rowIndex, size)
  }
}

object GeneratedRowToArrowWriter extends Logging {
  private type BindWriter = VectorSchemaRoot => RowToArrowBatchWriter
  private type FactoryKey = (ClassLoader, Vector[DataType])

  private lazy val factories = {
    val limit = SQLConf.get.codegenCacheMaxEntries
    Collections.synchronizedMap(new LinkedHashMap[FactoryKey, BindWriter](16, 0.75f, true) {
      override def removeEldestEntry(
          eldest: java.util.Map.Entry[FactoryKey, BindWriter]): Boolean =
        size() > limit
    })
  }

  private val fixedWidthTypes: Map[DataType, (String, String)] = Map(
    (BooleanType, (classOf[BitVector].getName, "getBoolean")),
    (ByteType, (classOf[TinyIntVector].getName, "getByte")),
    (ShortType, (classOf[SmallIntVector].getName, "getShort")),
    (IntegerType, (classOf[IntVector].getName, "getInt")),
    (LongType, (classOf[BigIntVector].getName, "getLong")),
    (FloatType, (classOf[Float4Vector].getName, "getFloat")),
    (DoubleType, (classOf[Float8Vector].getName, "getDouble")),
    (DateType, (classOf[DateDayVector].getName, "getInt")),
    (TimestampType, (classOf[TimeStampMicroVector].getName, "getLong")))

  private def supported(dataType: DataType): Boolean = dataType match {
    case StringType | MapType(StringType, StringType, _) => true
    case other => fixedWidthTypes.contains(other)
  }

  def writeString(vector: VarCharVector, index: Int, value: UTF8String): Unit = {
    value.getBaseObject match {
      case bytes: Array[Byte] =>
        val offset = (value.getBaseOffset - Platform.BYTE_ARRAY_OFFSET).toInt
        vector.setSafe(index, bytes, offset, value.numBytes())
      case _ =>
        val bytes = value.getBytes
        vector.setSafe(index, bytes, 0, bytes.length)
    }
  }

  def factory(schema: StructType): Option[VectorSchemaRoot => RowToArrowBatchWriter] = {
    if (schema.isEmpty || schema.length > SQLConf.get.wholeStageMaxNumFields ||
      !schema.forall(field => supported(field.dataType))) {
      return None
    }

    val types = schema.fields.iterator.map(_.dataType).toVector
    val key = (Utils.getContextOrSparkClassLoader, types)
    Option(factories.get(key)).orElse {
      // Compile outside the LRU lock. Spark's compiler cache coordinates concurrent misses.
      try {
        val compiled =
          CodeGenerator.compile(new CodeAndComment(generateCode(types), Map.empty))._1
        val bind: BindWriter = root => {
          root.getFieldVectors.asScala.foreach(ArrowWriter.allocateVector(_))
          compiled.generate(Array[Any](root)).asInstanceOf[RowToArrowBatchWriter]
        }
        Some(Option(factories.putIfAbsent(key, bind)).getOrElse(bind))
      } catch {
        case NonFatal(e) =>
          logWarning("Could not compile row-to-Arrow writer. Using the generic writer.", e)
          None
      }
    }
  }

  private def generateCode(types: Vector[DataType]): String = {
    val declarations = new StringBuilder
    val bindings = new StringBuilder
    val writes = new StringBuilder
    val stringWriter = getClass.getName.stripSuffix("$")
    types.zipWithIndex.foreach { case (fieldType, i) =>
      val col = s"col$i"
      val vector = s"root.getVector($i)"
      fieldType match {
        case MapType(StringType, StringType, _) =>
          val mapWriter = classOf[StringMapColumnWriter].getName
          val mapVector = classOf[MapVector].getName
          declarations.append(s"private final $mapWriter $col;\n")
          bindings.append(s"this.$col = new $mapWriter(($mapVector) $vector);\n")
          // New map vectors start null. startNewValue and setValueCount fill the skipped offsets.
          writes.append(s"if (!row.isNullAt($i)) { $col.write(count, row.getMap($i)); }\n")
        case dataType =>
          val (vectorType, write) = dataType match {
            case StringType =>
              (
                classOf[VarCharVector].getName,
                s"$stringWriter.writeString($col, count, row.getUTF8String($i));")
            case fixed =>
              val (cls, getter) = fixedWidthTypes(fixed)
              val read = s"row.$getter($i)"
              val value = if (fixed == BooleanType) s"($read ? 1 : 0)" else read
              (cls, s"$col.setSafe(count, $value);")
          }
          declarations.append(s"private final $vectorType $col;\n")
          bindings.append(s"this.$col = ($vectorType) $vector;\n")
          writes.append(s"""if (row.isNullAt($i)) {
              |  $col.setNull(count);
              |} else {
              |  $write
              |}
              |""".stripMargin)
      }
    }

    val rootType = classOf[VectorSchemaRoot].getName
    s"""
       |public Object generate(Object[] references) {
       |  return new SchemaWriter(($rootType) references[0]);
       |}
       |final class SchemaWriter implements ${classOf[RowToArrowBatchWriter].getName} {
       |  private final $rootType root;
       |  private int count;
       |  $declarations
       |  SchemaWriter($rootType root) {
       |    this.root = root;
       |    $bindings
       |  }
       |  public void write(${classOf[InternalRow].getName} row) {
       |    $writes
       |    count++;
       |  }
       |  public int currentCount() { return count; }
       |  public void finish() { root.setRowCount(count); }
       |}
       |""".stripMargin
  }
}
