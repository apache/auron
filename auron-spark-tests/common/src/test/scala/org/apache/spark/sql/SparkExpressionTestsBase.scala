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
package org.apache.spark.sql

import java.io.File

import scala.annotation.nowarn
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.util.control.NonFatal

import org.apache.commons.io.FileUtils
import org.apache.commons.math3.util.Precision
import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.auron.NativeConverters
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.analysis.ResolveTimeZone
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{ConstantFolding, ConvertToLocalRelation, NullPropagation}
import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData, MapData, TypeUtils}
import org.apache.spark.sql.execution.auron.plan.NativeProjectBase
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.scalactic.TripleEqualsSupport.Spread

import org.apache.auron.sparkver

/**
 * Base trait for all Spark expression tests.
 */
trait SparkExpressionTestsBase
    extends SparkFunSuite
    with ExpressionEvalHelper
    with SparkTestsBase {
  val SUPPORTED_DATA_TYPES = TypeCollection(
    BooleanType,
    ByteType,
    ShortType,
    IntegerType,
    LongType,
    FloatType,
    DoubleType,
    DecimalType,
    StringType,
    BinaryType,
    DateType,
    TimestampType,
    ArrayType,
    StructType,
    MapType)

  override def beforeAll(): Unit = {
    // Prepare working paths.
    val basePathDir = new File(basePath)
    if (basePathDir.exists()) {
      FileUtils.forceDelete(basePathDir)
    }
    FileUtils.forceMkdir(basePathDir)
    FileUtils.forceMkdir(new File(warehouse))
    FileUtils.forceMkdir(new File(metaStorePathAbsolute))

    super.beforeAll()
    initializeSession()
    _spark.sparkContext.setLogLevel("WARN")
  }

  override def afterAll(): Unit = {
    try {
      super.afterAll()
    } finally {
      try {
        if (_spark != null) {
          try {
            _spark.sessionState.catalog.reset()
          } finally {
            _spark.stop()
            _spark = null
          }
        }
      } finally {
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }

  protected def initializeSession(): Unit = {
    if (_spark == null) {
      val sparkBuilder = SparkSession
        .builder()
        .appName("Auron-UT")
        .master(s"local[2]")
        // Avoid static evaluation for literal input by spark catalyst.
        .config(
          SQLConf.OPTIMIZER_EXCLUDED_RULES.key,
          ConvertToLocalRelation.ruleName +
            "," + ConstantFolding.ruleName + "," + NullPropagation.ruleName)

      for ((key, value) <- sparkConfList) {
        sparkBuilder.config(key, value)
      }

      _spark = sparkBuilder
        .getOrCreate()
    }
  }

  protected var _spark: SparkSession = null

  override protected def checkEvaluation(
      expression: => Expression,
      expected: Any,
      inputRow: InternalRow = EmptyRow): Unit = {

    if (canConvertToDataFrame(inputRow)) {
      val resolver = ResolveTimeZone
      val expr = resolver.resolveTimeZones(expression)
      assert(expr.resolved)

      auronCheckExpression(expr, expected, inputRow)
    } else {
      logWarning(
        "Skipping evaluation - Nonempty inputRow cannot be converted to DataFrame " +
          "due to complex/unsupported types.\n")
    }
  }

  def auronCheckExpression(expression: Expression, expected: Any, inputRow: InternalRow): Unit = {
    val df = if (inputRow != EmptyRow && inputRow != InternalRow.empty) {
      convertInternalRowToDataFrame(inputRow)
    } else {
      val schema = StructType(StructField("a", IntegerType, nullable = true) :: Nil)
      val empData = Seq(Row(1))
      _spark.createDataFrame(_spark.sparkContext.parallelize(empData), schema)
    }
    val resultDF = df.select(columnFromExpression(expression))
    val result = resultDF.collect()

    if (checkDataTypeSupported(expression) &&
      expression.children.forall(checkDataTypeSupported)) {
      val projectExec = resultDF.queryExecution.executedPlan.collect {
        case p: NativeProjectBase => p
      }

      if (projectExec.size == 1) {
        logInfo("Offload to native backend in the test.\n")
      } else {
        logInfo("Not supported in Auron, fall back to vanilla spark in the test.\n")
        shouldNotFallback(
          expression,
          resultDF,
          "expression and children use Auron-supported data types")
      }
    } else {
      logInfo("Has unsupported data type, fall back to vanilla spark.\n")
      shouldNotFallback(expression, resultDF, "expression or child has unsupported data type")
    }

    if (!(checkResult(result.head.get(0), expected, expression.dataType, expression.nullable)
        || checkResult(
          CatalystTypeConverters.createToCatalystConverter(expression.dataType)(
            result.head.get(0)
          ), // decimal precision is wrong from value
          CatalystTypeConverters.convertToCatalyst(expected),
          expression.dataType,
          expression.nullable))) {
      val input = if (inputRow == EmptyRow) "" else s", input: $inputRow"
      fail(
        s"Incorrect evaluation: $expression, " +
          s"actual: ${result.head.get(0)}, " +
          s"expected: $expected$input")
    }
  }

  /**
   * Sort map data by key and return the sorted key array and value array.
   *
   * @param input
   *   input map data.
   * @param kt
   *   key type.
   * @param vt
   *   value type.
   * @return
   *   the sorted key array and value array.
   */
  private def getSortedArrays(
      input: MapData,
      kt: DataType,
      vt: DataType): (ArrayData, ArrayData) = {
    val keyArray = input.keyArray().toArray[Any](kt)
    val valueArray = input.valueArray().toArray[Any](vt)
    val newMap = (keyArray.zip(valueArray)).toMap
    val sortedMap = mutable.SortedMap(newMap.toSeq: _*)(TypeUtils.getInterpretedOrdering(kt))
    (new GenericArrayData(sortedMap.keys.toArray), new GenericArrayData(sortedMap.values.toArray))
  }

  def isNaNOrInf(num: Double): Boolean = {
    num.isNaN || num.isInfinite
  }

  override protected def checkResult(
      result: Any,
      expected: Any,
      exprDataType: DataType,
      exprNullable: Boolean): Boolean = {
    val dataType = UserDefinedType.sqlType(exprDataType)

    // The result is null for a non-nullable expression
    assert(result != null || exprNullable, "exprNullable should be true if result is null")
    (result, expected) match {
      case (result: Array[Byte], expected: Array[Byte]) =>
        java.util.Arrays.equals(result, expected)
      case (result: Double, expected: Spread[Double @unchecked]) =>
        expected.asInstanceOf[Spread[Double]].isWithin(result)
      case (result: InternalRow, expected: InternalRow) =>
        val st = dataType.asInstanceOf[StructType]
        assert(result.numFields == st.length && expected.numFields == st.length)
        st.zipWithIndex.forall { case (f, i) =>
          checkResult(
            result.get(i, f.dataType),
            expected.get(i, f.dataType),
            f.dataType,
            f.nullable)
        }
      case (result: ArrayData, expected: ArrayData) =>
        result.numElements == expected.numElements && {
          val ArrayType(et, cn) = dataType.asInstanceOf[ArrayType]
          var isSame = true
          var i = 0
          while (isSame && i < result.numElements) {
            isSame = checkResult(result.get(i, et), expected.get(i, et), et, cn)
            i += 1
          }
          isSame
        }
      case (result: MapData, expected: MapData) =>
        val MapType(kt, vt, vcn) = dataType.asInstanceOf[MapType]
        checkResult(
          getSortedArrays(result, kt, vt)._1,
          getSortedArrays(expected, kt, vt)._1,
          ArrayType(kt, containsNull = false),
          exprNullable = false) && checkResult(
          getSortedArrays(result, kt, vt)._2,
          getSortedArrays(expected, kt, vt)._2,
          ArrayType(vt, vcn),
          exprNullable = false)
      case (result: Double, expected: Double) =>
        if ((isNaNOrInf(result) || isNaNOrInf(expected))
          || (result == -0.0) || (expected == -0.0)) {
          java.lang.Double.doubleToRawLongBits(result) ==
            java.lang.Double.doubleToRawLongBits(expected)
        } else {
          Precision.equalsWithRelativeTolerance(result, expected, 0.00001d)
        }
      case (result: Float, expected: Float) =>
        if (expected.isNaN) result.isNaN else expected == result
      case (result: Row, expected: InternalRow) => result.toSeq == expected.toSeq(result.schema)
      case _ =>
        result == expected
    }
  }

  private def checkDataTypeSupported(expr: Expression): Boolean = {
    SUPPORTED_DATA_TYPES.acceptsType(expr.dataType) && NativeConverters.isTypeSupported(
      expr.dataType)
  }

  /**
   * Override this in a suite to keep result checks for known fallback cases.
   */
  @nowarn("cat=unused")
  protected def allowNativeExpressionFallback(expression: Expression): Boolean = false

  private def shouldNotFallback(
      expression: Expression,
      resultDF: DataFrame,
      fallbackReason: String): Unit = {
    if (!allowNativeExpressionFallback(expression) &&
      canConvertExpressionToNative(expression)) {
      fail(
        s"Expression unexpectedly fell back to Spark: $expression\n" +
          s"Fallback reason: $fallbackReason\n" +
          s"Executed plan:\n${resultDF.queryExecution.executedPlan}")
    }
  }

  private def canConvertExpressionToNative(expression: Expression): Boolean = {
    try {
      NativeConverters.convertExprWithFallback(
        expression,
        isPruningExpr = false,
        e => throw new NotImplementedError(s"unsupported expression: (${e.getClass}) $e"))
      true
    } catch {
      case _: NotImplementedError => false
      case _: AssertionError => false
      case NonFatal(_) => false
    }
  }

  /**
   * Whether the input row can be converted a to data frame.
   *
   * Currently only GenericInternalRow which contains atomic values are supported. Complex types
   * like Map, Array, nested InternalRows are not supported.
   *
   * @param inputRow
   *   the input row to be converted.
   * @return
   *   the converted data frame.
   */
  private def canConvertToDataFrame(inputRow: InternalRow): Boolean = {
    if (inputRow == EmptyRow || inputRow == InternalRow.empty) {
      true
    } else if (!inputRow.isInstanceOf[GenericInternalRow]) {
      false
    } else {
      val values = inputRow.asInstanceOf[GenericInternalRow].values
      values.forall {
        case _: MapData => false
        case _: ArrayData => false
        case _: InternalRow => false
        case _ => true
      }
    }
  }

  private def convertInternalRowToDataFrame(inputRow: InternalRow): DataFrame = {
    val structFieldSeq = new ArrayBuffer[StructField]()
    val values = inputRow match {
      case genericInternalRow: GenericInternalRow =>
        genericInternalRow.values
      case _ => throw new UnsupportedOperationException("Unsupported InternalRow.")
    }

    values.foreach {
      case boolean: java.lang.Boolean =>
        structFieldSeq.append(StructField("bool", BooleanType, boolean == null))
      case byte: java.lang.Byte =>
        structFieldSeq.append(StructField("i8", ByteType, byte == null))
      case short: java.lang.Short =>
        structFieldSeq.append(StructField("i16", ShortType, short == null))
      case integer: java.lang.Integer =>
        structFieldSeq.append(StructField("i32", IntegerType, integer == null))
      case long: java.lang.Long =>
        structFieldSeq.append(StructField("i64", LongType, long == null))
      case float: java.lang.Float =>
        structFieldSeq.append(StructField("fp32", FloatType, float == null))
      case double: java.lang.Double =>
        structFieldSeq.append(StructField("fp64", DoubleType, double == null))
      case utf8String: UTF8String =>
        structFieldSeq.append(StructField("str", StringType, utf8String == null))
      case byteArr: Array[Byte] =>
        structFieldSeq.append(StructField("vbin", BinaryType, byteArr == null))
      case decimal: Decimal =>
        structFieldSeq.append(
          StructField("dec", DecimalType(decimal.precision, decimal.scale), decimal == null))
      case _ =>
        // for null
        structFieldSeq.append(StructField("n", IntegerType, nullable = true))
    }

    internalCreateDataFrame(
      _spark.sparkContext.parallelize(Seq(inputRow)),
      StructType(structFieldSeq.toSeq))
  }

  @sparkver("3.0 / 3.1 / 3.2 / 3.3 / 3.4 / 3.5")
  private def columnFromExpression(expression: Expression): Column = {
    Column(expression)
  }

  @sparkver("4.0 / 4.1 / 4.2 / 4.3")
  private def columnFromExpression(expression: Expression): Column = {
    new Column(org.apache.spark.sql.classic.ExpressionColumnNode(expression))
  }

  @sparkver("3.0 / 3.1 / 3.2 / 3.3 / 3.4 / 3.5")
  private def internalCreateDataFrame(
      rows: org.apache.spark.rdd.RDD[InternalRow],
      schema: StructType): DataFrame = {
    _spark.internalCreateDataFrame(rows, schema)
  }

  @sparkver("4.0 / 4.1 / 4.2 / 4.3")
  private def internalCreateDataFrame(
      rows: org.apache.spark.rdd.RDD[InternalRow],
      schema: StructType): org.apache.spark.sql.classic.DataFrame = {
    _spark
      .asInstanceOf[org.apache.spark.sql.classic.SparkSession]
      .internalCreateDataFrame(rows, schema)
  }
}
