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
package org.apache.spark.sql.auron

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.ObjectOutputStream
import java.time.ZoneOffset

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.math.max
import scala.math.min
import scala.util.control.NonFatal

import com.google.protobuf.ByteString
import org.apache.arrow.c.CDataDictionaryProvider
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.apache.commons.lang3.reflect.FieldUtils
import org.apache.commons.lang3.reflect.MethodUtils
import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.serializer.JavaDeserializationStream
import org.apache.spark.sql.auron.codegen.{DirectArrowEvaluator, FallbackExpressionPayload}
import org.apache.spark.sql.auron.util.Using
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, AggregateFunction, Average, CollectList, CollectSet, Count, DeclarativeAggregate, First, Max, Min, Sum, TypedImperativeAggregate}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenContext
import org.apache.spark.sql.catalyst.expressions.codegen.ExprCode
import org.apache.spark.sql.catalyst.optimizer.NormalizeNaNAndZero
import org.apache.spark.sql.catalyst.plans.ExistenceJoin
import org.apache.spark.sql.catalyst.plans.FullOuter
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.RightOuter
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.execution.ExecSubqueryExpression
import org.apache.spark.sql.execution.auron.arrowio.util.ArrowUtils
import org.apache.spark.sql.execution.auron.arrowio.util.ArrowUtils.ROOT_ALLOCATOR
import org.apache.spark.sql.execution.auron.arrowio.util.ArrowWriter
import org.apache.spark.sql.execution.auron.plan.Util
import org.apache.spark.sql.hive.auron.HiveUDFUtil
import org.apache.spark.sql.hive.auron.HiveUDFUtil.getFunctionClassName
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.ArrayType
import org.apache.spark.sql.types.AtomicType
import org.apache.spark.sql.types.BinaryType
import org.apache.spark.sql.types.BooleanType
import org.apache.spark.sql.types.ByteType
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.types.DateType
import org.apache.spark.sql.types.Decimal
import org.apache.spark.sql.types.DecimalType
import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.types.FloatType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.MapType
import org.apache.spark.sql.types.NullType
import org.apache.spark.sql.types.NumericType
import org.apache.spark.sql.types.ShortType
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.types.TimestampType
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

import org.apache.auron.{protobuf => pb}
import org.apache.auron.protobuf.PhysicalExprNode
import org.apache.auron.spark.configuration.SparkAuronConfiguration
import org.apache.auron.util.SparkVersionUtil

object NativeConverters extends Logging {
  def udfJsonEnabled: Boolean = SparkAuronConfiguration.UDF_JSON_ENABLED.get()
  def udfBrickHouseEnabled: Boolean = SparkAuronConfiguration.UDF_BRICKHOUSE_ENABLED.get()
  def decimalArithOpEnabled: Boolean = SparkAuronConfiguration.DECIMAL_ARITH_OP_ENABLED.get()
  def nativeDateTimeFunctionsEnabled: Boolean =
    SparkAuronConfiguration.ENABLE_NATIVE_DATETIME_FUNCTIONS.get()
  def datetimeExtractEnabled: Boolean = SparkAuronConfiguration.DATETIME_EXTRACT_ENABLED.get()
  def castTrimStringEnabled: Boolean = SparkAuronConfiguration.CAST_STRING_TRIM_ENABLE.get()
  def singleChildFallbackEnabled: Boolean =
    SparkAuronConfiguration.UDF_SINGLE_CHILD_FALLBACK_ENABLED.get()

  /**
   * Is the data type(scalar or complex) supported by Auron.
   */
  def isTypeSupported(dataType: DataType): Boolean = {
    dataType match {
      case NullType | BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType |
          DoubleType | StringType | DateType | TimestampType =>
        true
      case t: DecimalType if DecimalType.is64BitDecimalType(t) => true
      case _: DecimalType =>
        // auron only supports 64-bit decimal
        false
      case at: ArrayType => isTypeSupported(at.elementType)
      case m: MapType =>
        isTypeSupported(m.keyType) && isTypeSupported(m.valueType)
      case s: StructType =>
        s.fields.forall(e => isTypeSupported(e.dataType))
      case _ => false
    }
  }

  def existTimestampType(dataType: DataType): Boolean = {
    dataType match {
      case TimestampType =>
        true
      case at: ArrayType => existTimestampType(at.elementType)
      case m: MapType =>
        existTimestampType(m.keyType) || existTimestampType(m.valueType)
      case s: StructType =>
        s.fields.exists(e => existTimestampType(e.dataType))
      case _ => false
    }
  }

  def roundRobinTypeSupported(dataType: DataType): Boolean = dataType match {
    case MapType(_, _, _) => false
    case ArrayType(elementType, _) => roundRobinTypeSupported(elementType)
    case StructType(fields) => fields.forall(f => roundRobinTypeSupported(f.dataType))
    case _ => true
  }

  def convertDataType(sparkDataType: DataType): pb.ArrowType = {
    val arrowTypeBuilder = pb.ArrowType.newBuilder()
    sparkDataType match {
      case NullType => arrowTypeBuilder.setNONE(pb.EmptyMessage.getDefaultInstance)
      case BooleanType => arrowTypeBuilder.setBOOL(pb.EmptyMessage.getDefaultInstance)
      case ByteType => arrowTypeBuilder.setINT8(pb.EmptyMessage.getDefaultInstance)
      case ShortType => arrowTypeBuilder.setINT16(pb.EmptyMessage.getDefaultInstance)
      case IntegerType => arrowTypeBuilder.setINT32(pb.EmptyMessage.getDefaultInstance)
      case LongType => arrowTypeBuilder.setINT64(pb.EmptyMessage.getDefaultInstance)
      case FloatType => arrowTypeBuilder.setFLOAT32(pb.EmptyMessage.getDefaultInstance)
      case DoubleType => arrowTypeBuilder.setFLOAT64(pb.EmptyMessage.getDefaultInstance)
      case StringType => arrowTypeBuilder.setUTF8(pb.EmptyMessage.getDefaultInstance)
      case BinaryType => arrowTypeBuilder.setBINARY(pb.EmptyMessage.getDefaultInstance)
      case DateType => arrowTypeBuilder.setDATE32(pb.EmptyMessage.getDefaultInstance)

      // timezone is never used in native side
      case TimestampType =>
        arrowTypeBuilder.setTIMESTAMP(
          pb.Timestamp.newBuilder().setTimeUnit(pb.TimeUnit.Microsecond))

      // decimal
      case t: DecimalType =>
        arrowTypeBuilder.setDECIMAL(
          org.apache.auron.protobuf.Decimal
            .newBuilder()
            .setWhole(Math.max(t.precision, 1))
            .setFractional(t.scale)
            .build())

      // array/list
      case a: ArrayType =>
        arrowTypeBuilder.setLIST(
          org.apache.auron.protobuf.List
            .newBuilder()
            .setFieldType(
              pb.Field
                .newBuilder()
                .setName("item")
                .setArrowType(convertDataType(a.elementType))
                .setNullable(a.containsNull))
            .build())

      case m: MapType =>
        arrowTypeBuilder.setMAP(
          org.apache.auron.protobuf.Map
            .newBuilder()
            .setKeyType(
              pb.Field
                .newBuilder()
                .setName("key")
                .setArrowType(convertDataType(m.keyType))
                .setNullable(false))
            .setValueType(
              pb.Field
                .newBuilder()
                .setName("value")
                .setArrowType(convertDataType(m.valueType))
                .setNullable(m.valueContainsNull))
            .build())
      case s: StructType =>
        arrowTypeBuilder.setSTRUCT(
          org.apache.auron.protobuf.Struct
            .newBuilder()
            .addAllSubFieldTypes(
              s.fields
                .map(e =>
                  pb.Field
                    .newBuilder()
                    .setArrowType(convertDataType(e.dataType))
                    .setName(e.name)
                    .setNullable(e.nullable)
                    .build())
                .toList
                .asJava)
            .build())

      case _ =>
        throw new NotImplementedError(s"Data type conversion not implemented ${sparkDataType}")
    }
    arrowTypeBuilder.build()
  }

  def convertField(sparkField: StructField, fieldId: Option[Int] = None): pb.Field = {
    val fieldBuilder = pb.Field
      .newBuilder()
      .setName(sparkField.name)
      .setNullable(sparkField.nullable)
      .setArrowType(convertDataType(sparkField.dataType))
    fieldId.foreach(fieldBuilder.setFieldId)
    fieldBuilder.build()
  }

  def convertSchema(
      sparkSchema: StructType,
      fieldIdsByName: Map[String, Int] = Map.empty): pb.Schema = {
    val schemaBuilder = pb.Schema.newBuilder()
    sparkSchema.foreach(sparkField =>
      schemaBuilder.addColumns(convertField(sparkField, fieldIdsByName.get(sparkField.name))))
    schemaBuilder.build()
  }

  def convertJoinFilter(
      filterExpr: Expression,
      leftOutput: Seq[Attribute],
      rightOutput: Seq[Attribute]): pb.JoinFilter = {
    val schema = filterExpr.references.toSeq
    val columnIndices = mutable.ArrayBuffer[pb.ColumnIndex]()
    for (attr <- schema) {
      attr.exprId match {
        case exprId if leftOutput.exists(_.exprId == exprId) =>
          columnIndices += pb.ColumnIndex
            .newBuilder()
            .setSide(pb.JoinSide.LEFT_SIDE)
            .setIndex(leftOutput.indexWhere(_.exprId == attr.exprId))
            .build()
        case exprId if rightOutput.exists(_.exprId == exprId) =>
          columnIndices += pb.ColumnIndex
            .newBuilder()
            .setSide(pb.JoinSide.RIGHT_SIDE)
            .setIndex(rightOutput.indexWhere(_.exprId == attr.exprId))
            .build()
        case _ =>
          throw new IllegalArgumentException(s"cannot resolve join filter attribute: $attr")
      }
    }
    pb.JoinFilter
      .newBuilder()
      .setExpression(convertExpr(filterExpr))
      .setSchema(Util.getNativeSchema(schema))
      .addAllColumnIndices(columnIndices.asJava)
      .build()
  }

  abstract class NativeExprWrapperBase(
      _wrapped: pb.PhysicalExprNode,
      override val dataType: DataType = NullType,
      override val nullable: Boolean = true,
      override val children: Seq[Expression] = Nil)
      extends Unevaluable {
    val wrapped: PhysicalExprNode = _wrapped

    override def toString(): String = s"$getClass() dataType:$dataType)"
  }

  // Last invalid setting that was reported, so it is logged once rather than per expression.
  @volatile private var reportedInvalidFallbackMode: String = _

  /**
   * The configured scalar fallback evaluator. An invalid value must not throw from here: the
   * callers swallow conversion errors, which would silently run the operator in vanilla Spark.
   */
  private[auron] def fallbackEvaluationMode: String = {
    val option = SparkAuronConfiguration.UDF_FALLBACK_EVALUATION_MODE
    try {
      option.get()
    } catch {
      case e: IllegalArgumentException =>
        if (e.getMessage != reportedInvalidFallbackMode) {
          reportedInvalidFallbackMode = e.getMessage
          logWarning(s"${e.getMessage}; using '${option.defaultValue()}' instead")
        }
        option.defaultValue()
    }
  }

  private def buildSparkUdfWrapperExpr(
      sparkExpr: Expression,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode = {
    // update subquery result if needed
    sparkExpr.foreach {
      case subquery: ExecSubqueryExpression =>
        prepareExecSubquery(subquery)
      case _ =>
    }
    val exprString = sparkExpr.toString()
    val fromUnixTimes = sparkExpr.collect { case expr: FromUnixTime => expr }
    fromUnixTimes.filter(_.format.foldable).foreach { expr =>
      try {
        require(
          expr.copy(sec = Literal(0L)).eval(null) != null,
          "from_unixtime constant format evaluates to null")
      } catch {
        case NonFatal(error) =>
          // Constant format initialization can throw or skip input evaluation in codegen.
          // Keep these calls in Spark to preserve errors and null handling.
          throw new UnsupportedOperationException(
            "from_unixtime constant format requires Spark execution",
            error)
      }
    }
    // bind all convertible children
    val convertedChildren = mutable.LinkedHashMap[pb.PhysicalExprNode, BoundReference]()
    def bind(p: Expression, preserveInputs: Boolean): Expression = p match {
      case p: Literal => p
      // Keep casts and arithmetic inside Spark so null short-circuiting also guards ANSI errors.
      case p
          if preserveInputs && !p.isInstanceOf[AttributeReference] &&
            !p.isInstanceOf[BoundReference] && !p.isInstanceOf[NativeExprWrapperBase] =>
        p.mapChildren(bind(_, preserveInputs = true))
      case p =>
        try {
          val convertedChild = convertExprWithFallback(p, isPruningExpr = false, fallback)
          val nextBindIndex = convertedChildren.size
          convertedChildren.getOrElseUpdate(
            convertedChild,
            BoundReference(nextBindIndex, p.dataType, p.nullable))
        } catch {
          case _: Exception | _: NotImplementedError =>
            p.mapChildren(bind(_, preserveInputs || p.isInstanceOf[FromUnixTime]))
        }
    }
    val isMakeTimestamp = sparkExpr.isInstanceOf[MakeTimestamp]
    val bound =
      sparkExpr.mapChildren(bind(_, isMakeTimestamp || sparkExpr.isInstanceOf[FromUnixTime]))

    val paramsSchema = StructType(
      convertedChildren.values
        .map(ref => StructField("", ref.dataType, ref.nullable))
        .toSeq)

    // MakeTimestamp uses different decimal-seconds conversions in Spark's two execution modes.
    val scalarMode =
      if (isMakeTimestamp) {
        // Spark 4.1 changed the factory mode from a string to an enum.
        val factoryMode = SQLConf.get.getConf(SQLConf.CODEGEN_FACTORY_MODE).toString
        if (factoryMode == "NO_CODEGEN") "interpreted" else "projection"
      } else if (fallbackEvaluationMode == "grouped_fused") "direct"
      else "interpreted"
    val serialized = serializeExpression(
      bound.asInstanceOf[Expression with Serializable],
      FallbackExpressionPayload(paramsSchema, scalarMode))

    val wrapper = pb.PhysicalSparkUDFWrapperExprNode
      .newBuilder()
      .setSerialized(ByteString.copyFrom(serialized))
      .setReturnType(convertDataType(bound.dataType))
      .setReturnNullable(bound.nullable)
      .addAllParams(convertedChildren.keys.asJava)
      .setExprString(exprString)
    // Binding a native child can hide its nondeterminism behind a BoundReference.
    if (scalarMode == "direct" && sparkExpr.deterministic && DirectArrowEvaluator.supports(
        bound,
        paramsSchema)) {
      wrapper.setFusionMaxFields(SQLConf.get.wholeStageMaxNumFields)
      wrapper.setFusionSubexpressionElimination(SQLConf.get.subexpressionEliminationEnabled)
    }
    pb.PhysicalExprNode.newBuilder().setSparkUdfWrapperExpr(wrapper).build()
  }

  def convertExpr(sparkExpr: Expression): pb.PhysicalExprNode = {
    def fallbackToError: Expression => pb.PhysicalExprNode = { e =>
      throw new NotImplementedError(s"unsupported expression: (${e.getClass}) $e")
    }

    if (!singleChildFallbackEnabled) {
      return convertExprWithFallback(sparkExpr, isPruningExpr = false, fallbackToError)
    }

    try {
      if (sparkExpr.isInstanceOf[MakeTimestamp]) {
        return convertExprWithFallback(sparkExpr, isPruningExpr = false, fallbackToError)
      }
      // get number of inconvertible children
      var numInconvertibleChildren = 0
      sparkExpr.children.foreach { child =>
        try {
          convertExprWithFallback(child, isPruningExpr = false, fallbackToError)
        } catch {
          case _: NotImplementedError =>
            numInconvertibleChildren += 1
        }
      }

      // number of inconvertible children:
      //  0 - try convert the whole expression
      //  1 - fallback the only inconvertible children
      //  N - fallback the whole expression
      numInconvertibleChildren match {
        case 0 => convertExprWithFallback(sparkExpr, isPruningExpr = false, fallbackToError)
        case 1 =>
          val childrenConverted = sparkExpr.mapChildren { child =>
            try {
              val converted =
                convertExprWithFallback(child, isPruningExpr = false, fallbackToError)
              child match {
                // Preserve literal parameters only after successful conversion.
                case literal: Literal => literal
                case _ =>
                  Shims.get.createNativeExprWrapper(converted, child.dataType, child.nullable)
              }
            } catch {
              case _: NotImplementedError =>
                val fallbacked = convertExpr(child)
                Shims.get.createNativeExprWrapper(fallbacked, child.dataType, child.nullable)
            }
          }
          val converted =
            convertExprWithFallback(childrenConverted, isPruningExpr = false, fallbackToError)
          // The synthetic children above no longer expose the original child's determinism.
          if (converted.hasSparkUdfWrapperExpr &&
            converted.getSparkUdfWrapperExpr.getFusionMaxFields > 0 &&
            !sparkExpr.deterministic) {
            val scalar = converted.toBuilder
            scalar.getSparkUdfWrapperExprBuilder
              .clearFusionMaxFields()
              .clearFusionSubexpressionElimination()
            scalar.build()
          } else converted
        case _ =>
          fallbackToError(sparkExpr)
      }

    } catch {
      case e: NotImplementedError =>
        logWarning(s"Falling back expression: $e")
        buildSparkUdfWrapperExpr(sparkExpr, fallbackToError)
    }
  }

  def convertScanPruningExpr(sparkExpr: Expression): pb.PhysicalExprNode = {
    convertExprWithFallback(
      sparkExpr,
      isPruningExpr = true,
      { _ =>
        buildExprNode(
          _.setColumn(
            pb.PhysicalColumn
              .newBuilder()
              .setName("!__unsupported_pruning_expr__")
              .setIndex(Int.MaxValue)))
      })
  }

  def buildExprNode(buildFn: pb.PhysicalExprNode.Builder => pb.PhysicalExprNode.Builder)
      : pb.PhysicalExprNode = {
    buildFn(pb.PhysicalExprNode.newBuilder()).build()
  }

  def convertExprWithFallback(
      sparkExpr: Expression,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode = {

    val buildBinaryExprNode: (Expression, Expression, String) => PhysicalExprNode =
      this.buildBinaryExprNode(_, _, _, isPruningExpr, fallback)
    val buildScalarFunction: (pb.ScalarFunction, Seq[Expression], DataType) => PhysicalExprNode =
      this.buildScalarFunctionNode(_, _, _, isPruningExpr, fallback)
    val buildExtScalarFunction: (String, Seq[Expression], DataType) => PhysicalExprNode =
      this.buildExtScalarFunctionNode(_, _, _, isPruningExpr, fallback)

    def buildIndexedField(child: Expression, key: Literal): PhysicalExprNode =
      buildExprNode {
        _.setGetIndexedFieldExpr(
          pb.PhysicalGetIndexedFieldExprNode
            .newBuilder()
            .setExpr(convertExprWithFallback(child, isPruningExpr, fallback))
            .setKey(convertExpr(key).getLiteral))
      }

    sparkExpr match {
      case e @ (_: Year | _: Month | _: DayOfMonth | _: DayOfYear | _: DayOfWeek | _: WeekOfYear |
          _: Quarter | _: Hour | _: Minute | _: Second | _: LastDay | _: NextDay | _: DateDiff |
          _: DateAdd | _: DateSub | _: AddMonths | _: MonthsBetween | _: TruncTimestamp |
          _: FromUnixTime) if !nativeDateTimeFunctionsEnabled =>
        fallback(e)
      case e: NativeExprWrapperBase => e.wrapped
      case e: Literal =>
        val schema = StructType(Seq(StructField("", e.dataType, e.nullable)))
        val row = InternalRow(e.eval(null))
        Using.resource(
          VectorSchemaRoot.create(ArrowUtils.toArrowSchema(schema), ROOT_ALLOCATOR)) { root =>
          val arrowWriter = ArrowWriter.create(root)
          arrowWriter.write(row)
          arrowWriter.finish()

          val dictionaryProvider = new CDataDictionaryProvider()
          val bo = new ByteArrayOutputStream()
          Using(new ArrowStreamWriter(root, dictionaryProvider, bo)) { ipcWriter =>
            ipcWriter.start()
            ipcWriter.writeBatch()
            ipcWriter.end()
          }
          val ipcBytes = bo.toByteArray
          pb.PhysicalExprNode
            .newBuilder()
            .setLiteral(pb.ScalarValue.newBuilder().setIpcBytes(ByteString.copyFrom(ipcBytes)))
            .build()
        }

      case bound: BoundReference =>
        buildExprNode {
          _.setBoundReference(
            pb.BoundReference
              .newBuilder()
              .setIndex(bound.ordinal)
              .setDataType(convertDataType(bound.dataType))
              .setNullable(bound.nullable))
        }

      // use column name is pruning-expr mode and column expr id in normal mode
      case ar: AttributeReference if isPruningExpr =>
        buildExprNode(_.setColumn(pb.PhysicalColumn.newBuilder().setName(ar.name)))
      case ar: AttributeReference =>
        buildExprNode {
          _.setColumn(
            pb.PhysicalColumn
              .newBuilder()
              .setName(Util.getFieldNameByExprId(ar))
              .build())
        }

      case alias: Alias =>
        convertExprWithFallback(alias.child, isPruningExpr, fallback)

      // ScalarSubquery
      case subquery: ExecSubqueryExpression =>
        prepareExecSubquery(subquery)
        val serialized = serializeExpression(
          subquery.asInstanceOf[Expression with Serializable],
          StructType(Nil))
        buildExprNode {
          _.setSparkScalarSubqueryWrapperExpr(
            pb.PhysicalSparkScalarSubqueryWrapperExprNode
              .newBuilder()
              .setSerialized(ByteString.copyFrom(serialized))
              .setReturnType(convertDataType(subquery.dataType))
              .setReturnNullable(subquery.nullable))
        }

      case expr if isNoOpAnsiCast(expr) =>
        convertExprWithFallback(expr.children.head, isPruningExpr, fallback)

      // cast
      case cast: Cast =>
        val involvesDateOrTimestamp =
          Seq(cast.dataType, cast.child.dataType).exists {
            case DateType | TimestampType => true
            case _ => false
          }

        if (involvesDateOrTimestamp) {
          // Keep timestamp/date casts executable in native projects by wrapping
          // the Spark expression, since native cast does not support these types directly.
          buildSparkUdfWrapperExpr(cast, fallback)
        } else {
          val castChild =
            if (cast.child.dataType == StringType &&
              (cast.dataType.isInstanceOf[NumericType] || cast.dataType
                .isInstanceOf[BooleanType]) &&
              castTrimStringEnabled) {
              // converting Cast(str as num) to StringTrim(Cast(str as num)) if enabled
              StringTrim(cast.child)
            } else {
              cast.child
            }
          buildExprNode {
            _.setTryCast(
              pb.PhysicalTryCastNode
                .newBuilder()
                .setExpr(convertExprWithFallback(castChild, isPruningExpr, fallback))
                .setArrowType(convertDataType(cast.dataType))
                .build())
          }
        }

      // in
      case In(value, list) if list.forall(_.isInstanceOf[Literal]) =>
        buildExprNode {
          _.setInList(
            pb.PhysicalInListNode
              .newBuilder()
              .setExpr(convertExprWithFallback(value, isPruningExpr, fallback))
              .addAllList(
                list.map(expr => convertExprWithFallback(expr, isPruningExpr, fallback)).asJava))
        }

      // in
      case InSet(value, set) =>
        buildExprNode {
          _.setInList(
            pb.PhysicalInListNode
              .newBuilder()
              .setExpr(convertExprWithFallback(value, isPruningExpr, fallback))
              .addAllList(set.map {
                case utf8string: UTF8String =>
                  convertExprWithFallback(
                    Literal(utf8string, StringType),
                    isPruningExpr,
                    fallback)
                case v => convertExpr(Literal.apply(v))
              }.asJava))
        }

      // unary ops
      case IsNull(child) =>
        buildExprNode {
          _.setIsNullExpr(
            pb.PhysicalIsNull
              .newBuilder()
              .setExpr(convertExprWithFallback(child, isPruningExpr, fallback))
              .build())
        }
      case IsNotNull(child) =>
        buildExprNode {
          _.setIsNotNullExpr(
            pb.PhysicalIsNotNull
              .newBuilder()
              .setExpr(convertExprWithFallback(child, isPruningExpr, fallback))
              .build())
        }
      case Not(EqualTo(lhs, rhs)) => buildBinaryExprNode(lhs, rhs, "NotEq")
      case Not(child) =>
        buildExprNode {
          _.setNotExpr(
            pb.PhysicalNot
              .newBuilder()
              .setExpr(convertExprWithFallback(child, isPruningExpr, fallback))
              .build())
        }
      case unaryMinus: UnaryMinus =>
        buildExprNode {
          _.setNegative(
            pb.PhysicalNegativeNode
              .newBuilder()
              .setExpr(convertExprWithFallback(unaryMinus.child, isPruningExpr, fallback))
              .build())
        }

      // binary ops
      case EqualTo(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "Eq")
      case GreaterThan(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "Gt")
      case LessThan(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "Lt")
      case GreaterThanOrEqual(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "GtEq")
      case LessThanOrEqual(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "LtEq")
      case EqualNullSafe(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "IsNotDistinctFrom")

      case e: Add if !e.dataType.isInstanceOf[DecimalType] || decimalArithOpEnabled =>
        val lhs = e.left
        val rhs = e.right
        if (e.dataType.isInstanceOf[DecimalType]) {
          def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
            val resultScale = max(s1, s2)
            val resultPrecision = max(p1 - s1, p2 - s2) + resultScale + 1
            if (SQLConf.get.decimalOperationsAllowPrecisionLoss) {
              DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
            } else {
              DecimalType.bounded(resultPrecision, resultScale)
            }
          }
          val resultType = (lhs.dataType, rhs.dataType) match {
            case (lhsType: DecimalType, rhsType: DecimalType) =>
              resultDecimalType(
                lhsType.precision,
                lhsType.scale,
                rhsType.precision,
                rhsType.scale)
          }

          buildExprNode {
            _.setCast(pb.PhysicalCastNode
              .newBuilder()
              .setArrowType(convertDataType(resultType))
              .setExpr(buildExprNode {
                _.setBinaryExpr(
                  pb.PhysicalBinaryExprNode
                    .newBuilder()
                    .setL(convertExprWithFallback(Cast(lhs, resultType), isPruningExpr, fallback))
                    .setR(convertExprWithFallback(rhs, isPruningExpr, fallback))
                    .setOp("Plus"))
              }))
          }
        } else {
          buildBinaryExprNode(lhs, rhs, "Plus")
        }

      case e: Subtract if !e.dataType.isInstanceOf[DecimalType] || decimalArithOpEnabled =>
        val lhs = e.left
        val rhs = e.right
        if (e.dataType.isInstanceOf[DecimalType]) {
          // copied from spark3.5
          def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
            val resultScale = max(s1, s2)
            val resultPrecision = max(p1 - s1, p2 - s2) + resultScale + 1
            if (SQLConf.get.decimalOperationsAllowPrecisionLoss) {
              DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
            } else {
              DecimalType.bounded(resultPrecision, resultScale)
            }
          }
          val resultType = (lhs.dataType, rhs.dataType) match {
            case (lhsType: DecimalType, rhsType: DecimalType) =>
              resultDecimalType(
                lhsType.precision,
                lhsType.scale,
                rhsType.precision,
                rhsType.scale)
          }

          buildExprNode {
            _.setCast(pb.PhysicalCastNode
              .newBuilder()
              .setArrowType(convertDataType(resultType))
              .setExpr(buildExprNode {
                _.setBinaryExpr(
                  pb.PhysicalBinaryExprNode
                    .newBuilder()
                    .setL(convertExprWithFallback(Cast(lhs, resultType), isPruningExpr, fallback))
                    .setR(convertExprWithFallback(rhs, isPruningExpr, fallback))
                    .setOp("Minus"))
              }))
          }
        } else {
          buildBinaryExprNode(lhs, rhs, "Minus")
        }

      case e: Multiply if !e.dataType.isInstanceOf[DecimalType] || decimalArithOpEnabled =>
        val lhs = e.left
        val rhs = e.right
        if (e.dataType.isInstanceOf[DecimalType]) {
          // copied from spark3.5
          def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
            val resultScale = s1 + s2
            val resultPrecision = p1 + p2 + 1
            if (SQLConf.get.decimalOperationsAllowPrecisionLoss) {
              DecimalType.adjustPrecisionScale(resultPrecision, resultScale)
            } else {
              DecimalType.bounded(resultPrecision, resultScale)
            }
          }
          val resultType = (lhs.dataType, rhs.dataType) match {
            case (lhsType: DecimalType, rhsType: DecimalType) =>
              resultDecimalType(
                lhsType.precision,
                lhsType.scale,
                rhsType.precision,
                rhsType.scale)
          }

          buildExprNode {
            _.setCast(pb.PhysicalCastNode
              .newBuilder()
              .setArrowType(convertDataType(resultType))
              .setExpr(buildExprNode {
                _.setBinaryExpr(
                  pb.PhysicalBinaryExprNode
                    .newBuilder()
                    .setL(convertExprWithFallback(Cast(lhs, resultType), isPruningExpr, fallback))
                    .setR(convertExprWithFallback(rhs, isPruningExpr, fallback))
                    .setOp("Multiply"))
              }))
          }
        } else {
          buildBinaryExprNode(lhs, rhs, "Multiply")
        }

      case e: Divide if !e.dataType.isInstanceOf[DecimalType] || decimalArithOpEnabled =>
        val lhs = e.left
        val rhs = e.right
        if (e.dataType.isInstanceOf[DecimalType]) {
          // copied from spark3.5
          def resultDecimalType(p1: Int, s1: Int, p2: Int, s2: Int): DecimalType = {
            if (SQLConf.get.decimalOperationsAllowPrecisionLoss) {
              val intDig = p1 - s1 + s2
              val scale = max(DecimalType.MINIMUM_ADJUSTED_SCALE, s1 + p2 + 1)
              val prec = intDig + scale
              DecimalType.adjustPrecisionScale(prec, scale)
            } else {
              var intDig = min(DecimalType.MAX_SCALE, p1 - s1 + s2)
              var decDig = min(DecimalType.MAX_SCALE, max(6, s1 + p2 + 1))
              val diff = (intDig + decDig) - DecimalType.MAX_SCALE
              if (diff > 0) {
                decDig -= diff / 2 + 1
                intDig = DecimalType.MAX_SCALE - decDig
              }
              DecimalType.bounded(intDig + decDig, decDig)
            }
          }
          val resultType = (lhs.dataType, rhs.dataType) match {
            case (lhsType: DecimalType, rhsType: DecimalType) =>
              resultDecimalType(
                lhsType.precision,
                lhsType.scale,
                rhsType.precision,
                rhsType.scale)
          }

          buildExprNode {
            _.setCast(pb.PhysicalCastNode
              .newBuilder()
              .setArrowType(convertDataType(resultType))
              .setExpr(buildExprNode {
                _.setBinaryExpr(
                  pb.PhysicalBinaryExprNode
                    .newBuilder()
                    .setL(convertExprWithFallback(Cast(lhs, resultType), isPruningExpr, fallback))
                    .setR(buildExtScalarFunction("Spark_NullIfZero", rhs :: Nil, rhs.dataType))
                    .setOp("Divide"))
              }))
          }
        } else {
          val resultType = e.dataType
          val lhsCasted = castIfNecessary(lhs, resultType)
          val rhsCasted = castIfNecessary(rhs, resultType)
          buildExprNode {
            _.setBinaryExpr(
              pb.PhysicalBinaryExprNode
                .newBuilder()
                .setL(convertExprWithFallback(lhsCasted, isPruningExpr, fallback))
                .setR(buildExtScalarFunction("Spark_NullIfZero", rhsCasted :: Nil, rhs.dataType))
                .setOp("Divide"))
          }
        }

      case e: Pmod if e.dataType == IntegerType && (e.right match {
            case Literal(n: Int, IntegerType) => n > 0
            case _ => false
          }) =>
        buildExtScalarFunction("Spark_Pmod", e.children, e.dataType)

      case e: Remainder =>
        val lhs = e.left
        val rhs = e.right
        val resultType = e.dataType
        rhs match {
          case rhs: Literal if rhs == Literal.default(rhs.dataType) =>
            convertExpr(Literal(null, e.dataType))
          case rhs: Literal if rhs != Literal.default(rhs.dataType) =>
            buildBinaryExprNode(lhs, rhs, "Modulo")
          case rhs =>
            val lhsCasted = castIfNecessary(lhs, resultType)
            val rhsCasted = castIfNecessary(rhs, resultType)
            buildExprNode {
              _.setBinaryExpr(
                pb.PhysicalBinaryExprNode
                  .newBuilder()
                  .setL(convertExprWithFallback(lhsCasted, isPruningExpr, fallback))
                  .setR(
                    buildExtScalarFunction("Spark_NullIfZero", rhsCasted :: Nil, rhs.dataType))
                  .setOp("Modulo"))
            }
        }
      case e: Like =>
        assert(Shims.get.getLikeEscapeChar(e) == '\\')
        buildExprNode {
          _.setLikeExpr(
            pb.PhysicalLikeExprNode
              .newBuilder()
              .setNegated(false)
              .setCaseInsensitive(false)
              .setExpr(convertExprWithFallback(e.left, isPruningExpr, fallback))
              .setPattern(convertExprWithFallback(e.right, isPruningExpr, fallback)))
        }

      // if rhs is complex in and/or operators, use short-circuiting implementation
      // or if forceShortCircuitAndOr is enabled, always use short-circuiting
      case And(lhs, rhs)
          if SparkAuronConfiguration.FORCE_SHORT_CIRCUIT_AND_OR.get()
            || rhs.find(HiveUDFUtil.isHiveUDF).isDefined =>
        buildExprNode {
          _.setScAndExpr(
            pb.PhysicalSCAndExprNode
              .newBuilder()
              .setLeft(convertExprWithFallback(lhs, isPruningExpr, fallback))
              .setRight(convertExprWithFallback(rhs, isPruningExpr, fallback)))
        }
      case Or(lhs, rhs)
          if SparkAuronConfiguration.FORCE_SHORT_CIRCUIT_AND_OR.get()
            || rhs.find(HiveUDFUtil.isHiveUDF).isDefined =>
        buildExprNode {
          _.setScOrExpr(
            pb.PhysicalSCOrExprNode
              .newBuilder()
              .setLeft(convertExprWithFallback(lhs, isPruningExpr, fallback))
              .setRight(convertExprWithFallback(rhs, isPruningExpr, fallback)))
        }
      case And(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "And")
      case Or(lhs, rhs) => buildBinaryExprNode(lhs, rhs, "Or")

      // bitwise
      case BitwiseAnd(lhs, rhs) =>
        buildBinaryExprNode(lhs, castIfNecessary(rhs, lhs.dataType), "BitwiseAnd")
      case BitwiseOr(lhs, rhs) =>
        buildBinaryExprNode(lhs, castIfNecessary(rhs, lhs.dataType), "BitwiseOr")
      case ShiftLeft(lhs, rhs) =>
        buildBinaryExprNode(lhs, castIfNecessary(rhs, lhs.dataType), "BitwiseShiftLeft")
      case ShiftRight(lhs, rhs) =>
        buildBinaryExprNode(lhs, castIfNecessary(rhs, lhs.dataType), "BitwiseShiftRight")

      // builtin scalar functions
      case e: Sqrt => buildExtScalarFunction("Spark_Sqrt", e.children, e.dataType)
      case e: Sin => buildScalarFunction(pb.ScalarFunction.Sin, e.children, e.dataType)
      case e: Cos => buildScalarFunction(pb.ScalarFunction.Cos, e.children, e.dataType)
      case e: Tan => buildScalarFunction(pb.ScalarFunction.Tan, e.children, e.dataType)
      case e: Asin => buildScalarFunction(pb.ScalarFunction.Asin, e.children, e.dataType)
      case e: Acos => buildScalarFunction(pb.ScalarFunction.Acos, e.children, e.dataType)
      case e: Acosh => buildScalarFunction(pb.ScalarFunction.Acosh, e.children, e.dataType)
      case e: Atan => buildScalarFunction(pb.ScalarFunction.Atan, e.children, e.dataType)
      case e: Exp => buildScalarFunction(pb.ScalarFunction.Exp, e.children, e.dataType)
      case e: MakeDate if nativeDateTimeFunctionsEnabled =>
        buildExtScalarFunction(
          "Spark_MakeDate",
          e.children :+ Literal(Shims.get.getMakeDateFailOnError(e)),
          e.dataType)
      case e: MakeTimestamp if nativeDateTimeFunctionsEnabled && e.dataType == TimestampType =>
        buildMakeTimestampExt(e, isPruningExpr, fallback)
      case e: Log =>
        buildScalarFunction(pb.ScalarFunction.Ln, e.children.map(nullIfNegative), e.dataType)
      case e: Log2 =>
        buildScalarFunction(pb.ScalarFunction.Log2, e.children.map(nullIfNegative), e.dataType)
      case e: Log10 =>
        buildScalarFunction(pb.ScalarFunction.Log10, e.children.map(nullIfNegative), e.dataType)
      case e: Nvl2 =>
        buildScalarFunction(pb.ScalarFunction.Nvl2, e.children, e.dataType)
      case e: Floor if !e.dataType.isInstanceOf[DecimalType] =>
        if (e.child.dataType.isInstanceOf[LongType]) {
          convertExprWithFallback(e.child, isPruningExpr, fallback)
        } else {
          buildExprNode {
            _.setTryCast(
              pb.PhysicalTryCastNode
                .newBuilder()
                .setExpr(buildScalarFunction(pb.ScalarFunction.Floor, e.children, e.dataType))
                .setArrowType(convertDataType(e.dataType))
                .build())
          }
        }
      case e: Ceil if !e.dataType.isInstanceOf[DecimalType] =>
        if (e.child.dataType.isInstanceOf[LongType]) {
          convertExprWithFallback(e.child, isPruningExpr, fallback)
        } else {
          buildExprNode {
            _.setTryCast(
              pb.PhysicalTryCastNode
                .newBuilder()
                .setExpr(buildScalarFunction(pb.ScalarFunction.Ceil, e.children, e.dataType))
                .setArrowType(convertDataType(e.dataType))
                .build())
          }
        }
      case e: Expm1 => buildScalarFunction(pb.ScalarFunction.Expm1, e.children, e.dataType)
      case e: Least => buildScalarFunction(pb.ScalarFunction.Least, e.children, e.dataType)
      case e: Factorial =>
        buildScalarFunction(pb.ScalarFunction.Factorial, e.children, e.dataType)
      case e: Hex => buildScalarFunction(pb.ScalarFunction.Hex, e.children, e.dataType)
      case e: IsNaN =>
        buildExtScalarFunction("Spark_IsNaN", e.children, e.dataType)
      case e: Randn =>
        val seedOpt: Option[Long] = e.child match {
          case Literal(s: Long, _) => Some(s)
          case Literal(s: Int, _) => Some(s.toLong)
          case expr if expr.foldable =>
            Option(expr.eval(null)).collect { case n: Number => n.longValue() }
          case _ => None
        }
        seedOpt
          .map { seed =>
            buildExprNode {
              _.setSparkRandnExpr(pb.SparkRandnExprNode.newBuilder().setSeed(seed))
            }
          }
          .getOrElse(fallback(e))
      case e @ (_: Round | _: BRound) =>
        val scale = e.children(1).eval()
        if (scale == null) {
          convertExprWithFallback(Literal.create(null, e.dataType), isPruningExpr, fallback)
        } else {
          buildExtScalarFunction(
            if (e.isInstanceOf[BRound]) "Spark_BRound" else "Spark_Round",
            Seq(
              e.children.head,
              Literal.create(scale, IntegerType),
              Literal(Shims.get.getRoundFailOnError(e))),
            e.dataType)
        }

      case e: Signum => buildScalarFunction(pb.ScalarFunction.Signum, e.children, e.dataType)
      case e: FindInSet =>
        buildScalarFunction(pb.ScalarFunction.FindInSet, e.children, e.dataType)
      case e: Abs if e.dataType.isInstanceOf[FloatType] || e.dataType.isInstanceOf[DoubleType] =>
        buildScalarFunction(pb.ScalarFunction.Abs, e.children, e.dataType)
      case e: Ascii => buildScalarFunction(pb.ScalarFunction.Ascii, e.children, e.dataType)
      case e: BitLength =>
        buildScalarFunction(pb.ScalarFunction.BitLength, e.children, e.dataType)
      case e: Chr => buildExtScalarFunction("Spark_Chr", e.children, e.dataType)
      case e: StringTranslate =>
        buildScalarFunction(pb.ScalarFunction.Translate, e.children, e.dataType)
      case e: StringReplace =>
        buildScalarFunction(pb.ScalarFunction.Replace, e.children, e.dataType)
      case e: TruncTimestamp =>
        buildScalarFunction(pb.ScalarFunction.DateTrunc, e.children, e.dataType)
      case e: TruncDate =>
        buildExtScalarFunction("Spark_Trunc", e.children, e.dataType)

      case e: OctetLength =>
        buildScalarFunction(pb.ScalarFunction.OctetLength, e.children, e.dataType)
      case Length(arg) if arg.dataType == StringType =>
        buildScalarFunction(pb.ScalarFunction.CharacterLength, arg :: Nil, IntegerType)

      case e: Lower if SparkAuronConfiguration.CASE_CONVERT_FUNCTIONS_ENABLE.get() =>
        buildExtScalarFunction("Spark_StringLower", e.children, e.dataType)
      case e: Upper if SparkAuronConfiguration.CASE_CONVERT_FUNCTIONS_ENABLE.get() =>
        buildExtScalarFunction("Spark_StringUpper", e.children, e.dataType)

      case e: StringTrim =>
        buildScalarFunction(pb.ScalarFunction.Trim, e.srcStr +: e.trimStr.toSeq, e.dataType)
      case e: StringTrimLeft =>
        buildScalarFunction(pb.ScalarFunction.Ltrim, e.srcStr +: e.trimStr.toSeq, e.dataType)
      case e: StringTrimRight =>
        buildScalarFunction(pb.ScalarFunction.Rtrim, e.srcStr +: e.trimStr.toSeq, e.dataType)
      case e @ NullIf(left, right, _) =>
        buildExtScalarFunction("Spark_NullIf", left :: right :: Nil, e.dataType)
      case Md5(_1) =>
        buildExtScalarFunction("Spark_MD5", Seq(unpackBinaryTypeCast(_1)), StringType)
      case e @ Reverse(child) if child.dataType.isInstanceOf[ArrayType] =>
        buildExtScalarFunction("Spark_ArrayReverse", e.children, e.dataType)
      case Reverse(_1) =>
        buildScalarFunction(pb.ScalarFunction.Reverse, Seq(unpackBinaryTypeCast(_1)), StringType)
      case e: InitCap =>
        buildExtScalarFunction("Spark_InitCap", e.children, e.dataType)
      case Sha2(_1, Literal(224, _)) =>
        buildExtScalarFunction("Spark_Sha224", Seq(unpackBinaryTypeCast(_1)), StringType)
      case Sha2(_1, Literal(0, _)) =>
        buildExtScalarFunction("Spark_Sha256", Seq(unpackBinaryTypeCast(_1)), StringType)
      case Sha2(_1, Literal(256, _)) =>
        buildExtScalarFunction("Spark_Sha256", Seq(unpackBinaryTypeCast(_1)), StringType)
      case Sha2(_1, Literal(384, _)) =>
        buildExtScalarFunction("Spark_Sha384", Seq(unpackBinaryTypeCast(_1)), StringType)
      case Sha2(_1, Literal(512, _)) =>
        buildExtScalarFunction("Spark_Sha512", Seq(unpackBinaryTypeCast(_1)), StringType)
      case Murmur3Hash(children, 42) =>
        buildExtScalarFunction("Spark_Murmur3Hash", children, IntegerType)
      case XxHash64(children, 42L) =>
        buildExtScalarFunction("Spark_XxHash64", children, LongType)
      case e: MapFromArrays =>
        buildExtScalarFunction("Spark_MapFromArrays", e.children, e.dataType)
      case e: StringToMap =>
        buildExtScalarFunction(
          "Spark_StrToMap",
          e.text :: e.pairDelim :: e.keyValueDelim :: Literal
            .create(
              SQLConf.get.getConf(SQLConf.MAP_KEY_DEDUP_POLICY).toString,
              StringType) :: Nil,
          e.dataType)
      case e: Greatest =>
        buildScalarFunction(pb.ScalarFunction.Greatest, e.children, e.dataType)
      case e: Pow =>
        buildScalarFunction(pb.ScalarFunction.Power, e.children, e.dataType)
      case e: Nvl =>
        buildScalarFunction(pb.ScalarFunction.Nvl, e.children, e.dataType)

      case Year(child) =>
        buildTimePartExt("Spark_Year", child, isPruningExpr, fallback)
      case Month(child) =>
        buildTimePartExt("Spark_Month", child, isPruningExpr, fallback)
      case DayOfMonth(child) =>
        buildTimePartExt("Spark_Day", child, isPruningExpr, fallback)
      case DayOfYear(child) =>
        buildTimePartExt("Spark_DayOfYear", child, isPruningExpr, fallback)
      case DayOfWeek(child) =>
        buildTimePartExt("Spark_DayOfWeek", child, isPruningExpr, fallback)
      case WeekOfYear(child) =>
        buildTimePartExt("Spark_WeekOfYear", child, isPruningExpr, fallback)
      case Quarter(child) =>
        buildTimePartExt("Spark_Quarter", child, isPruningExpr, fallback)
      case e: LastDay =>
        buildExtScalarFunction("Spark_LastDay", e.children, e.dataType)
      case e: NextDay =>
        buildExtScalarFunction(
          "Spark_NextDay",
          e.children :+ Literal(Shims.get.getNextDayFailOnError(e)),
          e.dataType)
      case e: DateDiff =>
        buildExtScalarFunction("Spark_DateDiff", e.children, e.dataType)
      case e: DateAdd =>
        buildExtScalarFunction("Spark_DateAdd", e.children, e.dataType)
      case e: DateSub =>
        buildExtScalarFunction("Spark_DateSub", e.children, e.dataType)
      case e: AddMonths =>
        // Spark 3.0 wraps date overflow; Spark 3.1+ throws even with ANSI disabled.
        buildExtScalarFunction(
          "Spark_AddMonths",
          e.children :+ Literal(SparkVersionUtil.SPARK_RUNTIME_VERSION >= "3.1"),
          e.dataType)

      case e: Levenshtein =>
        buildScalarFunction(pb.ScalarFunction.Levenshtein, e.children, e.dataType)

      case e: Hour if datetimeExtractEnabled =>
        buildTimePartExt("Spark_Hour", e.children.head, isPruningExpr, fallback)
      case e: Minute if datetimeExtractEnabled =>
        buildTimePartExt("Spark_Minute", e.children.head, isPruningExpr, fallback)
      case e: Second if datetimeExtractEnabled =>
        buildTimePartExt("Spark_Second", e.children.head, isPruningExpr, fallback)
      case e: MonthsBetween =>
        buildMonthsBetweenExt("Spark_MonthsBetween", e, isPruningExpr, fallback)
      case e: FromUnixTime =>
        buildFromUnixTimeExt(e, isPruningExpr, fallback)

      // startswith is converted to scalar function in pruning-expr mode
      case StartsWith(expr, Literal(prefix, StringType)) if isPruningExpr =>
        buildExprNode(
          _.setScalarFunction(
            pb.PhysicalScalarFunctionNode
              .newBuilder()
              .setName("starts_with")
              .setFun(pb.ScalarFunction.StartsWith)
              .addArgs(convertExprWithFallback(expr, isPruningExpr, fallback))
              .addArgs(convertExpr(Literal(prefix, StringType)))
              .setReturnType(convertDataType(BooleanType))))
      case StartsWith(expr, Literal(prefix, StringType)) =>
        buildExprNode(
          _.setStringStartsWithExpr(
            pb.StringStartsWithExprNode
              .newBuilder()
              .setExpr(convertExprWithFallback(expr, isPruningExpr, fallback))
              .setPrefix(prefix.toString)))

      case EndsWith(expr, Literal(suffix, StringType)) =>
        buildExprNode(
          _.setStringEndsWithExpr(
            pb.StringEndsWithExprNode
              .newBuilder()
              .setExpr(convertExprWithFallback(expr, isPruningExpr, fallback))
              .setSuffix(suffix.toString)))

      case Contains(expr, Literal(infix, StringType)) =>
        buildExprNode(
          _.setStringContainsExpr(
            pb.StringContainsExprNode
              .newBuilder()
              .setExpr(convertExprWithFallback(expr, isPruningExpr, fallback))
              .setInfix(infix.toString)))

      case Substring(str, Literal(pos, IntegerType), Literal(len, IntegerType)) =>
        val longPos = pos.asInstanceOf[Int].toLong
        val longLen = len.asInstanceOf[Int].toLong
        buildExtScalarFunction(
          "Spark_Substring",
          str :: Literal(longPos) :: Literal(longLen) :: Nil,
          str.dataType)

      case StringSpace(n) =>
        buildExtScalarFunction("Spark_StringSpace", n :: Nil, StringType)

      case StringRepeat(str, n @ Literal(_, IntegerType)) =>
        buildExtScalarFunction("Spark_StringRepeat", str :: n :: Nil, StringType)

      case e: Concat if e.children.forall(_.dataType == StringType) =>
        buildExtScalarFunction("Spark_StringConcat", e.children, e.dataType)

      case e: ConcatWs
          if e.children.nonEmpty
            && e.children.head.isInstanceOf[Literal]
            && e.children.forall(c =>
              c.dataType == StringType || c.dataType == ArrayType(StringType)) =>
        buildExtScalarFunction("Spark_StringConcatWs", e.children, e.dataType)

      case e: Coalesce =>
        val children = e.children.map(Cast(_, e.dataType))
        buildScalarFunction(pb.ScalarFunction.Coalesce, children, e.dataType)

      case _ @StringLPad(str, len, pad) =>
        buildScalarFunction(
          pb.ScalarFunction.Lpad,
          Seq(str, castIfNecessary(len, LongType), pad),
          StringType)
      case _ @StringRPad(str, len, pad) =>
        buildScalarFunction(
          pb.ScalarFunction.Rpad,
          Seq(str, castIfNecessary(len, LongType), pad),
          StringType)

      case e @ If(predicate, trueValue, falseValue) =>
        val castedTrueValue = trueValue match {
          case t if t.dataType != e.dataType => Cast(t, e.dataType)
          case t => t
        }
        val castedFalseValue = falseValue match {
          case f if f.dataType != e.dataType => Cast(f, e.dataType)
          case f => f
        }
        val caseWhen = CaseWhen(Seq((predicate, castedTrueValue)), castedFalseValue)
        convertExprWithFallback(caseWhen, isPruningExpr, fallback)

      case e @ CaseWhen(branches, elseValue) =>
        val caseExpr = pb.PhysicalCaseNode.newBuilder()
        val whenThens = branches.map { case (w, t) =>
          val casted = t match {
            case t if t.dataType != e.dataType => Cast(t, e.dataType)
            case t => t
          }
          pb.PhysicalWhenThen
            .newBuilder()
            .setWhenExpr(convertExprWithFallback(w, isPruningExpr, fallback))
            .setThenExpr(convertExprWithFallback(casted, isPruningExpr, fallback))
            .build()
        }
        caseExpr.addAllWhenThenExpr(whenThens.asJava)
        elseValue.foreach { el =>
          val casted = el match {
            case el if el.dataType != e.dataType => Cast(el, e.dataType)
            case el => el
          }
          caseExpr.setElseExpr(convertExprWithFallback(casted, isPruningExpr, fallback))
        }
        pb.PhysicalExprNode.newBuilder().setCase(caseExpr).build()

      // expressions for DecimalPrecision rule
      case UnscaledValue(_1) if decimalArithOpEnabled =>
        val args = _1 :: Nil
        buildExtScalarFunction("Spark_UnscaledValue", args, LongType)

      case e: MakeDecimal if decimalArithOpEnabled =>
        val precision = e.precision
        val scale = e.scale
        val args =
          e.child :: Literal
            .apply(precision, IntegerType) :: Literal.apply(scale, IntegerType) :: Nil
        buildExtScalarFunction("Spark_MakeDecimal", args, DecimalType(precision, scale))

      case e: CheckOverflow if decimalArithOpEnabled =>
        val precision = e.dataType.precision
        val scale = e.dataType.scale
        val args =
          e.child :: Literal
            .apply(precision, IntegerType) :: Literal.apply(scale, IntegerType) :: Nil
        buildExtScalarFunction("Spark_CheckOverflow", args, DecimalType(precision, scale))

      case e: NormalizeNaNAndZero
          if e.dataType.isInstanceOf[FloatType] || e.dataType.isInstanceOf[DoubleType] =>
        buildExtScalarFunction("Spark_NormalizeNanAndZero", e.children, e.dataType)

      case e @ (_: ArrayDistinct | _: ArrayUnion) if (e.dataType match {
            // Spark 3.0 has different NaN deduplication behavior.
            case ArrayType(FloatType | DoubleType, _) =>
              SparkVersionUtil.SPARK_RUNTIME_VERSION >= "3.1"
            case ArrayType(elementType: AtomicType, _) =>
              isTypeSupported(elementType) || elementType == BinaryType
            case ArrayType(NullType, _) => true
            case _ => false
          }) =>
        buildExtScalarFunction(
          if (e.isInstanceOf[ArrayUnion]) "Spark_ArrayUnion" else "Spark_ArrayDistinct",
          e.children,
          e.dataType)
      case e: CreateArray => buildExtScalarFunction("Spark_MakeArray", e.children, e.dataType)
      case e: ArrayContains
          if e.right.dataType.isInstanceOf[AtomicType] && isTypeSupported(e.right.dataType) =>
        buildExtScalarFunction("Spark_ArrayContains", e.children, e.dataType)
      case e: ArrayPosition
          if e.right.dataType.isInstanceOf[AtomicType] && isTypeSupported(e.right.dataType) =>
        buildExtScalarFunction("Spark_ArrayPosition", e.children, e.dataType)
      case e: ArraysOverlap if isTypeSupported(e.left.dataType) && (e.left.dataType match {
            // Spark 3.0's interpreted and code-generated paths compare floats differently.
            case ArrayType(FloatType | DoubleType, _) =>
              SparkVersionUtil.SPARK_RUNTIME_VERSION >= "3.1"
            case ArrayType(_: AtomicType, _) => true
            case _ => false
          }) =>
        buildExtScalarFunction("Spark_ArraysOverlap", e.children, e.dataType)
      case e: Flatten => buildExtScalarFunction("Spark_ArrayFlatten", e.children, e.dataType)
      case e: Size =>
        buildExtScalarFunction(
          "Spark_Size",
          Seq(e.child, Literal(e.legacySizeOfNull)),
          e.dataType)
      case e: MapFromEntries =>
        buildExtScalarFunction(
          "Spark_MapFromEntries",
          e.child :: Literal
            .create(
              SQLConf.get.getConf(SQLConf.MAP_KEY_DEDUP_POLICY).toString,
              StringType) :: Nil,
          e.dataType)
      case e: MapConcat => buildExtScalarFunction("Spark_MapConcat", e.children, e.dataType)

      case e: CreateNamedStruct =>
        buildExprNode {
          _.setNamedStruct(
            pb.PhysicalNamedStructExprNode
              .newBuilder()
              .addAllValues(e.valExprs
                .map(value => convertExprWithFallback(value, isPruningExpr, fallback))
                .asJava)
              .setReturnType(convertDataType(e.dataType)))
        }

      case e: GetArrayItem
          if e.ordinal.isInstanceOf[Literal] && e.ordinal
            .asInstanceOf[Literal]
            .value
            .isInstanceOf[Number] =>
        // NOTE: data-fusion index starts from 1
        val ordinalValue = e.ordinal.asInstanceOf[Literal].value.asInstanceOf[Number]
        buildIndexedField(e.child, Literal(ordinalValue.longValue() + 1, LongType))

      case e: GetMapValue if e.key.isInstanceOf[Literal] =>
        val value = e.key.asInstanceOf[Literal].value
        val dataType = e.key.asInstanceOf[Literal].dataType
        buildExprNode {
          _.setGetMapValueExpr(
            pb.PhysicalGetMapValueExprNode
              .newBuilder()
              .setExpr(convertExprWithFallback(e.child, isPruningExpr, fallback))
              .setKey(convertExpr(Literal(value, dataType)).getLiteral))
        }

      case e: GetStructField =>
        buildIndexedField(e.child, Literal(e.ordinal, IntegerType))

      // The ordinal refers to the pruned schema, but scan filters may see the full file schema.
      case e: GetArrayStructFields if !isPruningExpr =>
        buildIndexedField(e.child, Literal(e.ordinal, IntegerType))

      case StubExpr("RowNum", _, _) =>
        buildExprNode {
          _.setRowNumExpr(pb.RowNumExprNode.newBuilder())
        }

      case StubExpr("SparkPartitionID", _, _) =>
        buildExprNode {
          _.setSparkPartitionIdExpr(pb.SparkPartitionIdExprNode.newBuilder())
        }

      // hive UDFJson
      case e
          if udfJsonEnabled && (
            e.isInstanceOf[GetJsonObject]
              || getFunctionClassName(e).contains("org.apache.hadoop.hive.ql.udf.UDFJson")
          )
            && e.children.map(_.dataType) == Seq(StringType, StringType)
            && e.children(1).isInstanceOf[Literal] =>
        // Auron will convert the call to get_json_object(json_str, '$.path') into two function calls:
        // the first step parse json_str into a JSON object,
        // the second step extracts the value of path from the JSON object.
        // The benefit of this approach is that if there are multiple calls,
        // the JSON object can be reused, which can significantly improve performance.
        val parsed = Shims.get.createNativeExprWrapper(
          buildExtScalarFunction("Spark_ParseJson", e.children(0) :: Nil, BinaryType),
          BinaryType,
          nullable = false)
        buildExtScalarFunction(
          "Spark_GetParsedJsonObject",
          parsed :: e.children(1) :: Nil,
          StringType)

      // hive UDF brickhouse.array_union
      case e
          if getFunctionClassName(e).contains("brickhouse.udf.collect.ArrayUnionUDF")
            && udfBrickHouseEnabled =>
        buildExtScalarFunction("Spark_BrickhouseArrayUnion", e.children, e.dataType)

      case e =>
        Shims.get.convertMoreExprWithFallback(e, isPruningExpr, fallback) match {
          case Some(converted) => return converted
          case _ =>
        }
        fallback(e)
    }
  }

  def convertAggregateExpr(e: AggregateExpression): pb.PhysicalExprNode = {
    val aggBuilder = pb.PhysicalAggExprNode.newBuilder()
    aggBuilder.setReturnType(convertDataType(e.dataType))

    e.aggregateFunction match {
      case e: Max =>
        aggBuilder.setAggFunction(pb.AggFunction.MAX)
        aggBuilder.addChildren(convertExpr(e.child))
      case e: Min =>
        aggBuilder.setAggFunction(pb.AggFunction.MIN)
        aggBuilder.addChildren(convertExpr(e.child))
      case e: Sum if e.dataType.isInstanceOf[AtomicType] =>
        aggBuilder.setAggFunction(pb.AggFunction.SUM)
        aggBuilder.addChildren(convertExpr(e.child))
      case e: Average if e.dataType.isInstanceOf[AtomicType] =>
        aggBuilder.setAggFunction(pb.AggFunction.AVG)
        aggBuilder.addChildren(convertExpr(e.child))
      case Count(children) if !children.exists(_.nullable) =>
        aggBuilder.setAggFunction(pb.AggFunction.COUNT)
        aggBuilder.addChildren(convertExpr(Literal.apply(1)))
      case Count(children) =>
        aggBuilder.setAggFunction(pb.AggFunction.COUNT)
        if (children.length == 1) {
          aggBuilder.addChildren(convertExpr(children.head))
        } else {
          aggBuilder.addChildren(
            convertExpr(
              If(
                children.filter(_.nullable).map(IsNull).reduce(Or),
                Literal(null, IntegerType),
                Literal(1))))
        }

      case First(child, ignoresNullExpr) =>
        val ignoresNull = ignoresNullExpr.asInstanceOf[Any] match {
          case Literal(v: Boolean, BooleanType) => v
          case v: Boolean => v
        }
        aggBuilder.setAggFunction(if (ignoresNull) {
          pb.AggFunction.FIRST_IGNORES_NULL
        } else {
          pb.AggFunction.FIRST
        })
        aggBuilder.addChildren(convertExpr(child))

      case c: CollectList =>
        aggBuilder.setAggFunction(pb.AggFunction.COLLECT_LIST)
        aggBuilder.addChildren(convertExpr(c.child))
      case c: CollectSet =>
        aggBuilder.setAggFunction(pb.AggFunction.COLLECT_SET)
        aggBuilder.addChildren(convertExpr(c.child))

      // brickhouse UDAFs
      case udaf
          if HiveUDFUtil
            .getFunctionClassName(udaf)
            .contains("brickhouse.udf.collect.CollectUDAF")
            && udfBrickHouseEnabled
            && udaf.children.size == 1
            && udaf.children.head.dataType.isInstanceOf[ArrayType] =>
        aggBuilder.setAggFunction(pb.AggFunction.BRICKHOUSE_COLLECT)
        aggBuilder.addChildren(convertExpr(udaf.children.head))
      case udaf
          if HiveUDFUtil
            .getFunctionClassName(udaf)
            .contains("brickhouse.udf.collect.CombineUniqueUDAF")
            && udfBrickHouseEnabled =>
        aggBuilder.setAggFunction(pb.AggFunction.BRICKHOUSE_COMBINE_UNIQUE)
        aggBuilder.addChildren(convertExpr(udaf.children.head))

      case udaf =>
        Shims.get.convertMoreAggregateExpr(e) match {
          case Some(converted) => return converted
          case _ =>
        }

        // fallback to UDAF
        if (SparkAuronConfiguration.UDAF_FALLBACK_ENABLE.get()) {
          udaf match {
            case _: DeclarativeAggregate =>
            case _: TypedImperativeAggregate[_] =>
            case u =>
              throw new NotImplementedError(
                s"Unsupported UDAF: ${u.getClass.getName}, expect" +
                  s" DeclarativeAggregate/TypeImperativeAggregate")
          }
          aggBuilder.setAggFunction(pb.AggFunction.UDAF)
          val convertedChildren = mutable.LinkedHashMap[pb.PhysicalExprNode, BoundReference]()
          val bound = udaf.mapChildren {
            case p: Literal => p
            case p =>
              val convertedChild = convertExpr(p)
              val nextBindIndex = convertedChildren.size
              convertedChildren.getOrElseUpdate(
                convertedChild,
                BoundReference(nextBindIndex, p.dataType, p.nullable))
          }

          val paramsSchema = StructType(
            convertedChildren.values
              .map(ref => StructField("", ref.dataType, ref.nullable))
              .toSeq)

          val serialized =
            serializeExpression(
              bound.asInstanceOf[AggregateFunction with Serializable],
              paramsSchema)

          aggBuilder.setUdaf(
            pb.AggUdaf
              .newBuilder()
              .setSerialized(ByteString.copyFrom(serialized))
              .setInputSchema(NativeConverters.convertSchema(paramsSchema)))
          aggBuilder.addAllChildren(convertedChildren.keys.asJava)
        } else {
          throw new NotImplementedError(s"Unsupported aggregate expression: (${e.getClass})," +
            s" set ${SparkAuronConfiguration.SPARK_PREFIX}${SparkAuronConfiguration.UDAF_FALLBACK_ENABLE.key}" +
            s" to true to enable UDAF fallbacking.")
        }

    }
    Shims.get.getAggregateExpressionFilter(e).foreach { filterExpr =>
      aggBuilder.setFilter(convertExpr(filterExpr))
    }
    pb.PhysicalExprNode
      .newBuilder()
      .setAggExpr(aggBuilder)
      .build()
  }

  def convertJoinType(joinType: JoinType): pb.JoinType = {
    joinType match {
      case Inner => pb.JoinType.INNER
      case LeftOuter => pb.JoinType.LEFT
      case RightOuter => pb.JoinType.RIGHT
      case FullOuter => pb.JoinType.FULL
      case LeftSemi => pb.JoinType.SEMI
      case LeftAnti => pb.JoinType.ANTI
      case _: ExistenceJoin => pb.JoinType.EXISTENCE
      case _ => throw new NotImplementedError(s"unsupported join type: ${joinType}")
    }
  }

  def buildBinaryExprNode(
      left: Expression,
      right: Expression,
      op: String,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode = {
    // Pruning needs a direct column/literal comparison; row filters still normalize floats.
    val normalizeFloatComparison = !isPruningExpr &&
      (left.dataType == FloatType || left.dataType == DoubleType) &&
      (op == "Eq" || op == "NotEq" || op == "Lt" || op == "LtEq" || op == "Gt" ||
        op == "GtEq" || op == "IsNotDistinctFrom")
    val lhs = if (normalizeFloatComparison) NormalizeNaNAndZero(left) else left
    val rhs = if (normalizeFloatComparison) NormalizeNaNAndZero(right) else right
    buildExprNode {
      _.setBinaryExpr(
        pb.PhysicalBinaryExprNode
          .newBuilder()
          .setL(convertExprWithFallback(lhs, isPruningExpr, fallback))
          .setR(convertExprWithFallback(rhs, isPruningExpr, fallback))
          .setOp(op))
    }
  }

  def buildScalarFunctionNode(
      fn: pb.ScalarFunction,
      args: Seq[Expression],
      dataType: DataType,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode =
    buildExprNode {
      _.setScalarFunction(
        pb.PhysicalScalarFunctionNode
          .newBuilder()
          .setName(fn.name())
          .setFun(fn)
          .addAllArgs(
            args.map(expr => convertExprWithFallback(expr, isPruningExpr, fallback)).asJava)
          .setReturnType(convertDataType(dataType)))
    }

  def buildExtScalarFunctionNode(
      name: String,
      args: Seq[Expression],
      dataType: DataType,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode =
    buildExprNode {
      _.setScalarFunction(
        pb.PhysicalScalarFunctionNode
          .newBuilder()
          .setName(name)
          .setFun(pb.ScalarFunction.AuronExtFunctions)
          .addAllArgs(
            args.map(expr => convertExprWithFallback(expr, isPruningExpr, fallback)).asJava)
          .setReturnType(convertDataType(dataType)))
    }

  private def buildMakeTimestampExt(
      expr: MakeTimestamp,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode = {
    // Fallible input expressions must keep Spark's errors and left-to-right null short circuit.
    def nativeInput(input: Expression): Boolean = input match {
      case _: Literal | _: AttributeReference | _: BoundReference => true
      case cast: Cast if Cast.canUpCast(cast.child.dataType, cast.dataType) =>
        nativeInput(cast.child)
      case cast if isNoOpAnsiCast(cast) => nativeInput(cast.children.head)
      case other => other.foldable
    }
    if (!expr.children.take(6).forall(nativeInput)) {
      return fallback(expr)
    }
    val timezone = expr.timezone.getOrElse(
      Literal(expr.timeZoneId.getOrElse(SQLConf.get.sessionLocalTimeZone)))
    // Resolve Java aliases once. Region rules can differ between the JDK and chrono-tz.
    if (!timezone.foldable) {
      return fallback(expr)
    }
    val tzArg =
      try {
        Option(timezone.eval()).map(_.toString) match {
          case None => Literal.create(null, IntegerType)
          case Some(value) =>
            DateTimeUtils.getZoneId(value).normalized() match {
              case offset: ZoneOffset => Literal(offset.getTotalSeconds)
              case _ => return fallback(expr)
            }
        }
      } catch {
        case NonFatal(_) => return fallback(expr)
      }
    val nativeExpr = buildExtScalarFunctionNode(
      "Spark_MakeTimestamp",
      expr.children.take(6) ++ Seq(tzArg, Literal(Shims.get.getMakeTimestampFailOnError(expr))),
      expr.dataType,
      isPruningExpr,
      fallback)
    if (tzArg.value == null) {
      return nativeExpr
    }
    // Preserve Spark's extended-year behavior outside the documented range.
    val (minYear, maxYear) = (1, 9999)
    val yearInRange = And(
      GreaterThanOrEqual(expr.year, Literal(minYear)),
      LessThanOrEqual(expr.year, Literal(maxYear)))
    // Spark can wrap out-of-range decimal seconds when converting them to Int.
    val secondsType = expr.sec.dataType.asInstanceOf[DecimalType]
    val maxSeconds =
      Literal(Decimal(BigDecimal(60), secondsType.precision, secondsType.scale), secondsType)
    val secondsInRange = And(
      GreaterThanOrEqual(expr.sec, Literal.default(secondsType)),
      LessThanOrEqual(expr.sec, maxSeconds))
    val (constantBounds, rowBounds) = Seq(yearInRange, secondsInRange).partition(_.foldable)
    val constantsSupported =
      try !constantBounds.exists(_.eval() == false)
      catch {
        case NonFatal(_) => false
      }
    if (!constantsSupported) {
      return fallback(expr)
    }
    if (rowBounds.isEmpty) {
      return nativeExpr
    }
    // Row group statistics cannot evaluate the Spark fallback branch.
    if (isPruningExpr) {
      return fallback(expr)
    }
    val inRange = rowBounds.reduceLeft(And(_, _))
    buildExprNode {
      _.setCase(
        pb.PhysicalCaseNode
          .newBuilder()
          .addWhenThenExpr(
            pb.PhysicalWhenThen
              .newBuilder()
              .setWhenExpr(convertExprWithFallback(inRange, isPruningExpr, fallback))
              .setThenExpr(nativeExpr))
          .setElseExpr(buildSparkUdfWrapperExpr(expr, fallback)))
    }
  }

  private def buildTimePartExt(
      name: String,
      child: Expression,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode = {
    val tzArg: Expression = child.dataType match {
      case TimestampType =>
        Literal.create(SQLConf.get.sessionLocalTimeZone, StringType)
      case _ =>
        Literal.create(null, StringType)
    }
    buildExtScalarFunctionNode(name, Seq(child, tzArg), IntegerType, isPruningExpr, fallback)
  }

  private def buildFromUnixTimeExt(
      expr: FromUnixTime,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode = {
    def nativeInput(input: Expression): Boolean = input match {
      case _: Literal | _: AttributeReference | _: BoundReference => true
      case cast: Cast
          if cast.dataType == LongType &&
            Seq(ByteType, ShortType, IntegerType, LongType).contains(cast.child.dataType) =>
        nativeInput(cast.child)
      case _ => false
    }

    if (expr.sec.dataType != LongType || !nativeInput(expr.sec) ||
      SQLConf.get.getConfString("spark.sql.legacy.timeParserPolicy").equalsIgnoreCase("LEGACY")) {
      return fallback(expr)
    }
    // shortcut: extend this format whitelist only with Spark comparison tests.
    val format = expr.format match {
      case Literal(value: UTF8String, StringType) =>
        value.toString match {
          case "yyyy-MM-dd HH:mm:ss" => "%Y-%m-%d %H:%M:%S"
          case "yyyy-MM-dd" => "%Y-%m-%d"
          case "yyyyMMdd" => "%Y%m%d"
          case _ => return fallback(expr)
        }
      case _ => return fallback(expr)
    }
    val offset = expr.timeZoneId.map(_ => expr.zoneId.normalized()) match {
      case Some(zone: ZoneOffset) => zone.getTotalSeconds
      case _ => return fallback(expr)
    }
    val lower = -62135596800L - offset
    val upper = 253402300800L - offset
    val native = buildExtScalarFunctionNode(
      "Spark_FromUnixTime",
      Seq(expr.sec, Literal(format), Literal(offset)),
      expr.dataType,
      isPruningExpr,
      fallback)

    if (expr.sec.foldable) {
      expr.sec.eval(null) match {
        case null =>
          return convertExprWithFallback(
            Literal.create(null, expr.dataType),
            isPruningExpr,
            fallback)
        case seconds: Long if seconds >= lower && seconds < upper => return native
        case _ => return fallback(expr)
      }
    }
    if (isPruningExpr || !singleChildFallbackEnabled) {
      return fallback(expr)
    }

    // Spark multiplies seconds by 1000000 with wrapping overflow. Let Spark handle
    // values outside local years 0001..9999 rather than changing their semantics.
    val inRange =
      And(GreaterThanOrEqual(expr.sec, Literal(lower)), LessThan(expr.sec, Literal(upper)))
    val guarded = CaseWhen(
      Seq(
        IsNull(expr.sec) -> Literal.create(null, expr.dataType),
        inRange -> Shims.get.createNativeExprWrapper(native, expr.dataType, nullable = true)),
      Some(
        Shims.get.createNativeExprWrapper(
          buildSparkUdfWrapperExpr(expr, fallback),
          expr.dataType,
          nullable = true)))
    convertExprWithFallback(guarded, isPruningExpr, fallback)
  }

  private def buildMonthsBetweenExt(
      name: String,
      expr: MonthsBetween,
      isPruningExpr: Boolean,
      fallback: Expression => pb.PhysicalExprNode): pb.PhysicalExprNode = {
    val tzArg: Expression = if (Seq(expr.date1, expr.date2).exists(_.dataType == TimestampType)) {
      Literal.create(SQLConf.get.sessionLocalTimeZone, StringType)
    } else {
      Literal.create(null, StringType)
    }
    buildExtScalarFunctionNode(
      name,
      Seq(expr.date1, expr.date2, expr.roundOff, tzArg),
      DoubleType,
      isPruningExpr,
      fallback)
  }

  def castIfNecessary(expr: Expression, dataType: DataType): Expression = {
    if (expr.dataType == dataType) {
      return expr
    }
    Cast(expr, dataType)
  }

  private def isNoOpAnsiCast(expr: Expression): Boolean =
    expr.getClass.getSimpleName == "AnsiCast" &&
      expr.children.size == 1 &&
      expr.children.head.dataType == expr.dataType

  def unpackBinaryTypeCast(expr: Expression): Expression =
    expr match {
      case expr: Cast if expr.dataType == BinaryType => expr.child
      case expr => expr
    }

  def nullIfNegative(expr: Expression): Expression = {
    If(LessThanOrEqual(expr, Literal.default(expr.dataType)), Literal(null, expr.dataType), expr)
  }

  def serializeExpression[E <: Expression](
      expr: E with Serializable,
      paramsSchema: Serializable): Array[Byte] = {
    Utils.tryWithResource(new ByteArrayOutputStream()) { bos =>
      Utils.tryWithResource(new ObjectOutputStream(bos)) { oos =>
        oos.writeObject(expr)
        oos.writeObject(paramsSchema)
        null
      }
      bos.toByteArray
    }
  }

  def deserializeExpression[E <: Expression, S <: Serializable](
      serialized: Array[Byte]): (E with Serializable, S) = {
    Utils.tryWithResource(new ByteArrayInputStream(serialized)) { bis =>
      // Resolve classes with the task's classloader so UDFs from user jars can be loaded.
      Utils.tryWithResource(
        new JavaDeserializationStream(bis, Utils.getContextOrSparkClassLoader)) { ois =>
        def read(): (E with Serializable, S) = {
          val expr = ois.readObject[AnyRef]().asInstanceOf[E with Serializable]
          val payload = ois.readObject[AnyRef]().asInstanceOf[S with Serializable]
          (expr, payload)
        }
        // Spark TaskMetrics#externalAccums is not thread-safe
        val taskContext = TaskContext.get()
        if (taskContext != null) {
          taskContext.taskMetrics().synchronized {
            read()
          }
        } else {
          read()
        }
      }
    }
  }

  def prepareExecSubquery(subquery: ExecSubqueryExpression): Unit = {
    val isCanonicalized =
      MethodUtils.invokeMethod(subquery.plan, true, "isCanonicalizedPlan").asInstanceOf[Boolean]

    if (!isCanonicalized) {
      subquery match {
        case e if e.getClass.getName == "org.apache.spark.sql.execution.ScalarSubquery" =>
          if (!FieldUtils.readField(e, "updated", true).asInstanceOf[Boolean]) {
            e.updateResult()
          }
        case e if e.getClass.getName == "org.apache.spark.sql.execution.InSubquery" =>
          if (!FieldUtils.readField(e, "updated", true).asInstanceOf[Boolean]) {
            e.updateResult()
          }
        case e if e.getClass.getName == "org.apache.spark.sql.execution.InSubqueryExec" =>
          val result = FieldUtils.readField(e, "result", true)
          val resultBroadcast = FieldUtils.readField(e, "resultBroadcast", true)
          if (result == null && resultBroadcast == null) {
            e.updateResult()
          }
        case _ =>
      }
    }
  }

  case class StubExpr(
      name: String,
      override val dataType: DataType,
      override val nullable: Boolean)
      extends LeafExpression {
    override def eval(input: InternalRow): Any = null
    override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = null
  }
}
