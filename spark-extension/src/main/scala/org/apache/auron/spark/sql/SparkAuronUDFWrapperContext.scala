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
package org.apache.auron.spark.sql

import java.nio.ByteBuffer

import org.apache.arrow.c.{ArrowArray, Data}
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.dictionary.DictionaryProvider
import org.apache.arrow.vector.dictionary.DictionaryProvider.MapDictionaryProvider
import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.auron.NativeConverters
import org.apache.spark.sql.auron.codegen.{FallbackEvaluator, FallbackExpressionPayload}
import org.apache.spark.sql.auron.util.Using
import org.apache.spark.sql.catalyst.expressions.{BoundReference, Expression}
import org.apache.spark.sql.execution.auron.arrowio.util.ArrowUtils
import org.apache.spark.sql.execution.auron.arrowio.util.ArrowUtils.ROOT_ALLOCATOR
import org.apache.spark.sql.types.{StructField, StructType}

import org.apache.auron.functions.AuronUDFWrapperContext

case class SparkAuronUDFWrapperContext(serialized: ByteBuffer)
    extends AuronUDFWrapperContext
    with Logging {
  private val context = SparkAuronUDFWrapperContext.scalar(serialized)

  override def eval(importFFIArrayPtr: Long, exportFFIArrayPtr: Long): Unit =
    context.eval(importFFIArrayPtr, exportFFIArrayPtr)
}

object SparkAuronUDFWrapperContext {
  private def deserialize(serialized: ByteBuffer): (Expression, Serializable) = {
    val bytes = new Array[Byte](serialized.remaining())
    serialized.get(bytes)
    NativeConverters.deserializeExpression[Expression, Serializable](bytes)
  }

  private def partitionId: Int = Option(TaskContext.get()).map(_.partitionId()).getOrElse(0)

  private def scalar(serialized: ByteBuffer): AuronUDFWrapperContext = {
    val (expr, payload) = deserialize(serialized)
    val (schema, mode) = payload match {
      case FallbackExpressionPayload(inputSchema, selectedMode) => (inputSchema, selectedMode)
      case original: StructType => (original, "interpreted")
    }
    new ArrowContext(
      schema,
      StructType(Seq(StructField("", expr.dataType, expr.nullable))),
      FallbackEvaluator.create(expr, schema, mode, partitionId))
  }

  def grouped(
      serialized: Array[ByteBuffer],
      inputOrdinals: Array[Array[Int]],
      useSubexpressionElimination: Boolean): AuronUDFWrapperContext = {
    require(serialized.length >= 2 && serialized.length == inputOrdinals.length)
    val fields = new Array[StructField](inputOrdinals.iterator.flatMap(_.iterator).toSet.size)
    val expressions = serialized.indices.map { index =>
      val (expr, payload) = deserialize(serialized(index))
      val inputSchema = payload match {
        case FallbackExpressionPayload(schema, "direct") => schema
        case _ => throw new IllegalArgumentException("Expected a direct scalar fallback")
      }
      val mapping = inputOrdinals(index)
      require(mapping.length == inputSchema.length, "Wrong number of fallback input ordinals")
      inputSchema.fields.indices.foreach { local =>
        val ordinal = mapping(local)
        require(ordinal >= 0 && ordinal < fields.length, "Noncontiguous fallback input mapping")
        val field = inputSchema(local)
        val previous = fields(ordinal)
        if (previous == null) fields(ordinal) = field
        else {
          require(previous.dataType == field.dataType, "Conflicting fallback input types")
          if (field.nullable && !previous.nullable) {
            fields(ordinal) = previous.copy(nullable = true)
          }
        }
      }
      expr.transform { case ref: BoundReference => ref.copy(ordinal = mapping(ref.ordinal)) }
    }
    val inputType = StructType(fields)
    val outputType = StructType(expressions.zipWithIndex.map { case (expr, i) =>
      StructField(s"col${i + 1}", expr.dataType, expr.nullable)
    })
    val evaluator =
      FallbackEvaluator.createGroup(
        expressions,
        inputType,
        partitionId,
        useSubexpressionElimination)
    new ArrowContext(inputType, outputType, evaluator)
  }

  final private class ArrowContext(
      inputType: StructType,
      outputType: StructType,
      evaluator: FallbackEvaluator)
      extends AuronUDFWrapperContext {
    private val dictionaryProvider: DictionaryProvider = new MapDictionaryProvider()
    private val outputSchema = ArrowUtils.toArrowSchema(outputType)
    private val paramsSchema = ArrowUtils.toArrowSchema(inputType)

    override def eval(importFFIArrayPtr: Long, exportFFIArrayPtr: Long): Unit = synchronized {
      Using.resources(
        VectorSchemaRoot.create(outputSchema, ROOT_ALLOCATOR),
        VectorSchemaRoot.create(paramsSchema, ROOT_ALLOCATOR),
        ArrowArray.wrap(importFFIArrayPtr),
        ArrowArray.wrap(exportFFIArrayPtr)) {
        (outputRoot, paramsRoot, importArray, exportArray) =>
          // import into params root
          Data.importIntoVectorSchemaRoot(
            ROOT_ALLOCATOR,
            importArray,
            paramsRoot,
            dictionaryProvider)

          // evaluate expression and write to output root
          evaluator.eval(paramsRoot, outputRoot)

          // export to output using root allocator
          Data.exportVectorSchemaRoot(ROOT_ALLOCATOR, outputRoot, dictionaryProvider, exportArray)
      }
    }
  }
}
