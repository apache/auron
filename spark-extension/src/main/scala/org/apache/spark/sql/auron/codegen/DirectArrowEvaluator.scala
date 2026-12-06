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

import scala.util.control.NonFatal

import org.apache.arrow.vector._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction
import org.apache.spark.sql.catalyst.expressions.codegen.{CodeAndComment, CodegenContext, CodeGenerator}
import org.apache.spark.sql.execution.ExecSubqueryExpression
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

object DirectArrowEvaluator {
  private def supportedType(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
        DateType | TimestampType | StringType =>
      true
    case _ => false
  }

  def supports(expr: Expression, inputSchema: StructType): Boolean =
    inputSchema.length + 1 <= SQLConf.get.wholeStageMaxNumFields &&
      supportsExpression(expr, inputSchema)

  private def supportsExpression(expr: Expression, inputSchema: StructType): Boolean =
    expr.resolved && supportedType(expr.dataType) && inputSchema.fields.forall(f =>
      supportedType(f.dataType)) &&
      // TreeNode.exists only exists from Spark 3.3 on; find is available in every version.
      expr.find {
        case _: AggregateFunction | _: Generator | _: ExecSubqueryExpression | _: Unevaluable =>
          true
        case b: BoundReference =>
          b.ordinal < 0 || b.ordinal >= inputSchema.length ||
          b.dataType != inputSchema(b.ordinal).dataType
        case _ => false
      }.isEmpty

  def create(
      expr: Expression,
      inputSchema: StructType,
      partitionIndex: Int): FallbackEvaluator = {
    require(supports(expr, inputSchema), "Unsupported direct Arrow expression or schema")
    createEvaluator(Seq(Seq(expr -> 0)), inputSchema, partitionIndex, "direct", false)
  }

  def createGroup(
      expressions: Seq[Expression],
      inputSchema: StructType,
      partitionIndex: Int,
      fused: Boolean,
      useSubexpressionElimination: Boolean = SQLConf.get.subexpressionEliminationEnabled)
      : FallbackEvaluator = {
    // The native evaluator checked the field budget captured on the driver.
    require(
      expressions.size >= 2 && expressions.forall(supportsExpression(_, inputSchema)),
      "Unsupported direct Arrow projection")
    val indexed = expressions.zipWithIndex
    val groups = if (fused) Seq(indexed) else indexed.map(Seq(_))
    val mode = if (fused) "grouped_fused" else "grouped_separate"
    createEvaluator(
      groups,
      inputSchema,
      partitionIndex,
      mode,
      fused && useSubexpressionElimination)
  }

  private def createEvaluator(
      groups: Seq[Seq[(Expression, Int)]],
      inputSchema: StructType,
      partitionIndex: Int,
      mode: String,
      useSubexpressionElimination: Boolean): FallbackEvaluator = {
    val kernels =
      try {
        groups.map(generateKernel(_, inputSchema, useSubexpressionElimination)).toArray
      } catch {
        case NonFatal(cause) => throw new FallbackCodegenException(cause)
      }
    kernels.foreach(_.initialize(partitionIndex))
    val numOutputs = groups.map(_.size).sum
    new FallbackEvaluator {
      override val actualMode: String = mode

      override def eval(input: VectorSchemaRoot, output: VectorSchemaRoot): Unit = {
        require(output.getFieldVectors.size == numOutputs, "Wrong number of Arrow output vectors")
        val rows = input.getRowCount
        var i = 0
        while (i < numOutputs) {
          val vector = output.getVector(i)
          vector.setInitialCapacity(rows)
          vector.allocateNew()
          i += 1
        }
        kernels.foreach(_.process(input, output, rows))
        output.setRowCount(rows)
      }
    }
  }

  private def generateKernel(
      outputs: Seq[(Expression, Int)],
      inputSchema: StructType,
      useSubexpressionElimination: Boolean): DirectArrowKernel = {
    val ctx = new CodegenContext
    ctx.INPUT_ROW = "row"
    val typesIndex = ctx.references.length
    ctx.references += inputSchema.fields.map(_.dataType)
    val expressions = outputs.map(_._1)
    val (rowExpressions, resetSharedValues) =
      if (useSubexpressionElimination) SharedArrowSubexpression.prepare(expressions, ctx)
      else (expressions, "")
    val generated = rowExpressions.map(_.genCode(ctx))
    val declarations = inputSchema.fields.zipWithIndex
      .map { case (field, i) =>
        s"private ${vectorClass(field.dataType)} col$i;"
      }
      .mkString("\n")
    val bindings = inputSchema.fields.zipWithIndex
      .map { case (field, i) =>
        s"this.col$i = (${vectorClass(field.dataType)}) input.getVector($i);"
      }
      .mkString("\n")
    val clearBindings = inputSchema.fields.indices.map(i => s"this.col$i = null;").mkString("\n")
    val isNullCases = inputSchema.fields.indices
      .map { i =>
        s"case $i: return col$i.isNull(rowIdx);"
      }
      .mkString("\n")
    val getters = Seq(
      ("boolean", "getBoolean", Set[DataType](BooleanType)),
      ("byte", "getByte", Set[DataType](ByteType)),
      ("short", "getShort", Set[DataType](ShortType)),
      ("int", "getInt", Set[DataType](IntegerType, DateType)),
      ("long", "getLong", Set[DataType](LongType, TimestampType)),
      ("float", "getFloat", Set[DataType](FloatType)),
      ("double", "getDouble", Set[DataType](DoubleType)))
      .map { case (javaType, name, types) =>
        val cases = inputSchema.fields.zipWithIndex
          .collect {
            case (field, i) if types.contains(field.dataType) =>
              val value =
                if (field.dataType == BooleanType) s"col$i.get(rowIdx) != 0"
                else s"col$i.get(rowIdx)"
              s"case $i: return $value;"
          }
          .mkString("\n")
        s"""public $javaType $name(int ordinal) {
           |  switch (ordinal) {
           |    $cases
           |    default: throw new IllegalArgumentException("Unexpected ordinal " + ordinal);
           |  }
           |}""".stripMargin
      }
      .mkString("\n")
    val stringCases = inputSchema.fields.zipWithIndex
      .collect {
        case (field, i) if field.dataType == StringType =>
          s"""case $i: {
           |  if (col$i.isNull(rowIdx)) return null;
           |  int start = col$i.getOffsetBuffer().getInt(((long) rowIdx) * 4);
           |  int end = col$i.getOffsetBuffer().getInt(((long) rowIdx + 1) * 4);
           |  return org.apache.spark.unsafe.types.UTF8String.fromAddress(
           |      null, col$i.getDataBuffer().memoryAddress() + start, end - start);
           |}""".stripMargin
      }
      .mkString("\n")
    val outputBindings = outputs
      .map { case (expr, ordinal) =>
        val outputClass = vectorClass(expr.dataType)
        s"$outputClass out$ordinal = ($outputClass) output.getVector($ordinal);"
      }
      .mkString("\n")
    val writeRows = outputs
      .zip(generated)
      .map { case ((expr, ordinal), ev) =>
        val write = outputWrite(expr.dataType, s"out$ordinal", ev.value.toString)
        s"""${ev.code}
         |if (${ev.isNull}) {
         |  out$ordinal.setNull(i);
         |} else {
         |  $write
         |}""".stripMargin
      }
      .mkString("\n")
    val code = s"""
       |public Object generate(Object[] references) {
       |  return new GeneratedDirectArrowKernel(references);
       |}
       |final class GeneratedDirectArrowKernel extends ${classOf[DirectArrowKernel].getName} {
       |  public final Object[] references;
       |  private int rowIdx;
       |  $declarations
       |  ${ctx.declareMutableStates()}
       |  public GeneratedDirectArrowKernel(Object[] references) {
       |    super((org.apache.spark.sql.types.DataType[]) references[$typesIndex]);
       |    this.references = references;
       |    ${ctx.initMutableStates()}
       |  }
       |  public void initialize(int partitionIndex) {
       |    ${ctx.initPartition()}
       |  }
       |  public boolean isNullAt(int ordinal) {
       |    switch (ordinal) {
       |      $isNullCases
       |      default: throw new IllegalArgumentException("Unexpected ordinal " + ordinal);
       |    }
       |  }
       |  $getters
       |  public org.apache.spark.unsafe.types.UTF8String getUTF8String(int ordinal) {
       |    switch (ordinal) {
       |      $stringCases
       |      default: throw new IllegalArgumentException("Unexpected ordinal " + ordinal);
       |    }
       |  }
       |  public void process(
       |      ${classOf[VectorSchemaRoot].getName} input,
       |      ${classOf[VectorSchemaRoot].getName} output, int numRows) {
       |    $outputBindings
       |    $bindings
       |    org.apache.spark.sql.catalyst.InternalRow row = this;
       |    try {
       |      for (int i = 0; i < numRows; i++) {
       |        this.rowIdx = i;
       |        $resetSharedValues
       |        $writeRows
       |      }
       |    } finally {
       |      $resetSharedValues
       |      $clearBindings
       |    }
       |  }
       |  ${ctx.declareAddedFunctions()}
       |}
       |""".stripMargin
    val (compiled, _) =
      CodeGenerator.compile(new CodeAndComment(code, ctx.getPlaceHolderToComments()))
    compiled.generate(ctx.references.toArray).asInstanceOf[DirectArrowKernel]
  }

  private def vectorClass(dataType: DataType): String = (dataType match {
    case BooleanType => classOf[BitVector]
    case ByteType => classOf[TinyIntVector]
    case ShortType => classOf[SmallIntVector]
    case IntegerType => classOf[IntVector]
    case LongType => classOf[BigIntVector]
    case FloatType => classOf[Float4Vector]
    case DoubleType => classOf[Float8Vector]
    case DateType => classOf[DateDayVector]
    case TimestampType => classOf[TimeStampMicroVector]
    case StringType => classOf[VarCharVector]
    case other => throw new IllegalArgumentException(s"Unsupported type $other")
  }).getName

  private def outputWrite(dataType: DataType, output: String, value: String): String =
    dataType match {
      case BooleanType => s"$output.set(i, $value ? 1 : 0);"
      case StringType =>
        s"""org.apache.spark.unsafe.types.UTF8String stringValue = $value;
         |Object base = stringValue.getBaseObject();
         |if (base instanceof byte[]) {
         |  $output.setSafe(i, (byte[]) base,
         |      (int) (stringValue.getBaseOffset() - org.apache.spark.unsafe.Platform.BYTE_ARRAY_OFFSET),
         |      stringValue.numBytes());
         |} else {
         |  byte[] bytes = stringValue.getBytes();
         |  $output.setSafe(i, bytes, 0, bytes.length);
         |}""".stripMargin
      case _ => s"$output.set(i, $value);"
    }
}
