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

import java.util.Collections

import scala.util.control.NonFatal

import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.expressions.{Expression, GenericInternalRow, Nondeterministic}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateMutableProjection
import org.apache.spark.sql.execution.auron.arrowio.util.ArrowWriter
import org.apache.spark.sql.execution.auron.columnar.ColumnarHelper
import org.apache.spark.sql.types.StructType

/**
 * One task's scalar fallback evaluator. The caller owns both roots; output is initially empty.
 */
trait FallbackEvaluator {
  def eval(input: VectorSchemaRoot, output: VectorSchemaRoot): Unit
  def actualMode: String
}

/** Capture SQLConf on the driver: native callbacks need not run on the Spark task thread. */
case class FallbackExpressionPayload(inputSchema: StructType, mode: String) extends Serializable

/** Generation failures are recoverable; initialization and evaluation failures must propagate. */
final class FallbackCodegenException(cause: Throwable) extends RuntimeException(cause)

object FallbackEvaluator extends Logging {
  def createGroup(
      expressions: Seq[Expression],
      inputSchema: StructType,
      partitionIndex: Int,
      useSubexpressionElimination: Boolean): FallbackEvaluator = {
    try {
      return DirectArrowEvaluator.createGroup(
        expressions,
        inputSchema,
        partitionIndex,
        fused = true,
        useSubexpressionElimination = useSubexpressionElimination)
    } catch {
      case e: FallbackCodegenException =>
        logWarning("Grouped kernel generation failed; evaluating each output separately", e)
    }

    val evaluators = expressions.map(create(_, inputSchema, "direct", partitionIndex))
    new FallbackEvaluator {
      override val actualMode: String = "grouped_scalar_fallback"
      override def eval(input: VectorSchemaRoot, output: VectorSchemaRoot): Unit = {
        evaluators.zipWithIndex.foreach { case (evaluator, index) =>
          // A borrowed one-column view. The caller closes the owning output root.
          val vector = output.getVector(index)
          val view = new VectorSchemaRoot(
            Collections.singletonList(vector.getField),
            Collections.singletonList(vector),
            0)
          evaluator.eval(input, view)
        }
        output.setRowCount(input.getRowCount)
      }
    }
  }

  def create(
      expr: Expression,
      inputSchema: StructType,
      mode: String,
      partitionIndex: Int): FallbackEvaluator = {
    mode match {
      case "interpreted" => interpreted(expr, partitionIndex)
      case "preallocated" => interpreted(expr, partitionIndex, preallocate = true)
      case "projection_preallocated" => projection(expr, partitionIndex, preallocate = true)
      case "projection" => projection(expr, partitionIndex)
      case "direct" if DirectArrowEvaluator.supports(expr, inputSchema) =>
        val generated =
          try {
            Some(DirectArrowEvaluator.create(expr, inputSchema, partitionIndex))
          } catch {
            case e: FallbackCodegenException =>
              logWarning(
                "Direct Arrow fallback generation failed; trying a generated projection",
                e)
              None
          }
        // The direct kernel sizes its output for the batch, so its fallbacks keep doing that.
        generated.getOrElse(projection(expr, partitionIndex, preallocate = true))
      case "direct" => projection(expr, partitionIndex, preallocate = true)
      case other => throw new IllegalArgumentException(s"Unknown fallback mode: $other")
    }
  }

  private def interpreted(
      expr: Expression,
      partitionIndex: Int,
      preallocate: Boolean = false): FallbackEvaluator = {
    expr.foreach {
      case n: Nondeterministic => n.initialize(partitionIndex)
      case _ =>
    }
    new FallbackEvaluator {
      override val actualMode: String = if (preallocate) "preallocated" else "interpreted"
      override def eval(input: VectorSchemaRoot, output: VectorSchemaRoot): Unit = {
        val reusedOutputRow = new GenericInternalRow(Array[Any](null))
        val outputWriter =
          if (preallocate) ArrowWriter.create(output, input.getRowCount)
          else ArrowWriter.create(output)
        for (paramsRow <- ColumnarHelper.rootRowsIter(input)) {
          reusedOutputRow.update(0, expr.eval(paramsRow))
          outputWriter.write(reusedOutputRow)
        }
        outputWriter.finish()
      }
    }
  }

  private def projection(
      expr: Expression,
      partitionIndex: Int,
      preallocate: Boolean = false): FallbackEvaluator = {
    // Spark's projection CSE hoists repeated operands ahead of null checks in their parent.
    val generated =
      try {
        Some(GenerateMutableProjection.generate(Seq(expr), useSubexprElimination = false))
      } catch {
        case NonFatal(e) =>
          logWarning("Fallback projection generation failed; using interpreted evaluation", e)
          None
      }
    generated match {
      case None => interpreted(expr, partitionIndex, preallocate)
      case Some(project) =>
        project.initialize(partitionIndex)
        new FallbackEvaluator {
          override val actualMode: String =
            if (preallocate) "projection_preallocated" else "projection"
          override def eval(input: VectorSchemaRoot, output: VectorSchemaRoot): Unit = {
            val outputWriter =
              if (preallocate) ArrowWriter.create(output, input.getRowCount)
              else ArrowWriter.create(output)
            for (paramsRow <- ColumnarHelper.rootRowsIter(input)) {
              outputWriter.write(project(paramsRow))
            }
            outputWriter.finish()
          }
        }
    }
  }
}
