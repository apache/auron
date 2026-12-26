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

import java.util.ServiceLoader

import scala.annotation.tailrec
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.commons.lang3.reflect.MethodUtils
import org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat
import org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat
import org.apache.spark.Partition
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.{config, Logging}
import org.apache.spark.sql.auron.AuronConvertStrategy.{childOrderingRequiredTag, convertibleTag, convertStrategyTag, convertToNonNativeReasonTag, convertToNonNativeTag, isNeverConvert, neverConvertReasonTag, requiredReservedOrderTag}
import org.apache.spark.sql.auron.NativeConverters.{existTimestampType, isTypeSupported, roundRobinTypeSupported, StubExpr}
import org.apache.spark.sql.auron.join.JoinBuildSides
import org.apache.spark.sql.auron.join.JoinBuildSides.{JoinBuildLeft, JoinBuildRight, JoinBuildSide}
import org.apache.spark.sql.auron.util.AuronLogUtils.logDebugPlanConversion
import org.apache.spark.sql.catalyst.expressions.AggregateWindowFunction
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.expressions.Ascending
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.expressions.BoundReference
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.expressions.DayOfMonth
import org.apache.spark.sql.catalyst.expressions.DayOfWeek
import org.apache.spark.sql.catalyst.expressions.DayOfYear
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.expressions.ExprId
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.expressions.Month
import org.apache.spark.sql.catalyst.expressions.NamedExpression
import org.apache.spark.sql.catalyst.expressions.PlanExpression
import org.apache.spark.sql.catalyst.expressions.Quarter
import org.apache.spark.sql.catalyst.expressions.SortOrder
import org.apache.spark.sql.catalyst.expressions.UserDefinedExpression
import org.apache.spark.sql.catalyst.expressions.WeekOfYear
import org.apache.spark.sql.catalyst.expressions.WindowExpression
import org.apache.spark.sql.catalyst.expressions.WindowSpecDefinition
import org.apache.spark.sql.catalyst.expressions.Year
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateFunction
import org.apache.spark.sql.catalyst.expressions.aggregate.Final
import org.apache.spark.sql.catalyst.expressions.aggregate.Partial
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType}
import org.apache.spark.sql.catalyst.plans.logical.Join
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning
import org.apache.spark.sql.catalyst.plans.physical.RoundRobinPartitioning
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.aggregate.ObjectHashAggregateExec
import org.apache.spark.sql.execution.aggregate.SortAggregateExec
import org.apache.spark.sql.execution.auron.plan.ConvertToNativeBase
import org.apache.spark.sql.execution.auron.plan.NativeAggBase
import org.apache.spark.sql.execution.auron.plan.NativeBroadcastExchangeBase
import org.apache.spark.sql.execution.auron.plan.NativeExpandBase
import org.apache.spark.sql.execution.auron.plan.NativeOrcInsertIntoHiveTableBase
import org.apache.spark.sql.execution.auron.plan.NativeOrcScanBase
import org.apache.spark.sql.execution.auron.plan.NativeParquetScanBase
import org.apache.spark.sql.execution.auron.plan.NativeShuffledHashJoinBase
import org.apache.spark.sql.execution.auron.plan.NativeSortBase
import org.apache.spark.sql.execution.auron.plan.NativeUnionBase
import org.apache.spark.sql.execution.auron.plan.Util
import org.apache.spark.sql.execution.command.DataWritingCommandExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.BroadcastExchangeExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.hive.execution.InsertIntoHiveTable
import org.apache.spark.sql.hive.execution.auron.plan.NativeHiveTableScanBase
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.BinaryType
import org.apache.spark.sql.types.BooleanType
import org.apache.spark.sql.types.ByteType
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.types.FloatType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.NumericType
import org.apache.spark.sql.types.ShortType
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.types.StructType

import org.apache.auron.configuration.AuronConfiguration
import org.apache.auron.jni.AuronAdaptor
import org.apache.auron.metric.SparkMetricNode
import org.apache.auron.protobuf.EmptyPartitionsExecNode
import org.apache.auron.protobuf.PhysicalPlanNode
import org.apache.auron.spark.configuration.SparkAuronConfiguration
import org.apache.auron.spark.ui.AuronFallbackReason

object AuronConverters extends Logging {
  def enableScan: Boolean = SparkAuronConfiguration.ENABLE_SCAN.get()
  def enableProject: Boolean = SparkAuronConfiguration.ENABLE_PROJECT.get()
  def enableFilter: Boolean = SparkAuronConfiguration.ENABLE_FILTER.get()
  def enableSort: Boolean = SparkAuronConfiguration.ENABLE_SORT.get()
  def enableUnion: Boolean = SparkAuronConfiguration.ENABLE_UNION.get()
  def enableSmj: Boolean = SparkAuronConfiguration.ENABLE_SMJ.get()
  def enableShj: Boolean = SparkAuronConfiguration.ENABLE_SHJ.get()
  def enableBhj: Boolean = SparkAuronConfiguration.ENABLE_BHJ.get()
  def enableBnlj: Boolean = SparkAuronConfiguration.ENABLE_BNLJ.get()
  def enableLocalLimit: Boolean = SparkAuronConfiguration.ENABLE_LOCAL_LIMIT.get()
  def enableGlobalLimit: Boolean = SparkAuronConfiguration.ENABLE_GLOBAL_LIMIT.get()
  def enableTakeOrderedAndProject: Boolean =
    SparkAuronConfiguration.ENABLE_TAKE_ORDERED_AND_PROJECT.get()
  def enableCollectLimit: Boolean = SparkAuronConfiguration.ENABLE_COLLECT_LIMIT.get()
  def enableAggr: Boolean = SparkAuronConfiguration.ENABLE_AGGR.get()
  def enableExpand: Boolean = SparkAuronConfiguration.ENABLE_EXPAND.get()
  def enableWindow: Boolean = SparkAuronConfiguration.ENABLE_WINDOW.get()
  def enableWindowGroupLimit: Boolean = SparkAuronConfiguration.ENABLE_WINDOW_GROUP_LIMIT.get()
  def enableGenerate: Boolean = SparkAuronConfiguration.ENABLE_GENERATE.get()
  def enableLocalTableScan: Boolean = SparkAuronConfiguration.ENABLE_LOCAL_TABLE_SCAN.get()
  def enableDataWriting: Boolean = SparkAuronConfiguration.ENABLE_DATA_WRITING.get()
  def enableDataWritingParquet: Boolean =
    SparkAuronConfiguration.ENABLE_DATA_WRITING_PARQUET.get()
  def enableDataWritingOrc: Boolean = SparkAuronConfiguration.ENABLE_DATA_WRITING_ORC.get()
  def enableScanParquet: Boolean = SparkAuronConfiguration.ENABLE_SCAN_PARQUET.get()
  def enableScanParquetTimestamp: Boolean =
    SparkAuronConfiguration.ENABLE_SCAN_PARQUET_TIMESTAMP.get()
  def enableScanOrc: Boolean = SparkAuronConfiguration.ENABLE_SCAN_ORC.get()
  def enableScanOrcTimestamp: Boolean = SparkAuronConfiguration.ENABLE_SCAN_ORC_TIMESTAMP.get()
  def enableBroadcastExchange: Boolean = SparkAuronConfiguration.ENABLE_BROADCAST_EXCHANGE.get()
  def enableShuffleExechange: Boolean = SparkAuronConfiguration.ENABLE_SHUFFLE_EXCHANGE.get()

  private val extConvertProviders = ServiceLoader.load(classOf[AuronConvertProvider]).asScala

  private val sparkAuronConfig: AuronConfiguration =
    AuronAdaptor.getInstance.getAuronConfiguration

  def extConvertSupported(exec: SparkPlan): Boolean = {
    extConvertProviders.exists(_.isSupported(exec))
  }

  def enableExchange: Boolean = {
    enableShuffleExechange && supportedShuffleManager
  }

  private val supportedShuffleManagers: Seq[String] =
    Seq("AuronShuffleManager", "AuronUniffleShuffleManager", "AuronCelebornShuffleManager")

  def supportedShuffleManager: Boolean = {
    val name = SQLConf.get.getConfString(
      config.SHUFFLE_MANAGER.key,
      config.SHUFFLE_MANAGER.defaultValueString)
    supportedShuffleManagers.exists(name.contains)
  }

  private val supportedOrcWriteTypeNames: String =
    Seq[DataType](
      BooleanType,
      ByteType,
      ShortType,
      IntegerType,
      LongType,
      FloatType,
      DoubleType,
      StringType,
      BinaryType).map(_.catalogString).mkString(", ")

  def isOrcWriteTypeSupported(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | FloatType | DoubleType |
        StringType | BinaryType =>
      true
    case _ => false
  }

  def isOrcWriteSchemaSupported(schema: StructType): Boolean =
    schema.forall(field => isOrcWriteTypeSupported(field.dataType))

  def unsupportedOrcWriteSchemaMessage(schema: StructType): String = {
    val unsupportedFields = schema
      .filterNot(field => isOrcWriteTypeSupported(field.dataType))
      .map(field => s"${field.name}: ${field.dataType.catalogString}")
    val unsupportedFieldsMessage =
      if (unsupportedFields.nonEmpty) {
        s" Unsupported fields/types: ${unsupportedFields.mkString(", ")}."
      } else {
        ""
      }
    s"Unsupported ORC write schema.$unsupportedFieldsMessage Supported ORC write types are: " +
      s"$supportedOrcWriteTypeNames."
  }

  def convertSparkPlanRecursively(exec: SparkPlan): SparkPlan = {
    // convert
    var danglingConverted: Seq[SparkPlan] = Nil
    exec.foreachUp { exec =>
      val (newDanglingConverted, newChildren) =
        danglingConverted.splitAt(danglingConverted.length - exec.children.length)

      var newExec = exec.withNewChildren(newChildren)
      exec.getTagValue(convertibleTag).foreach(newExec.setTagValue(convertibleTag, _))
      exec.getTagValue(convertStrategyTag).foreach(newExec.setTagValue(convertStrategyTag, _))
      exec
        .getTagValue(convertToNonNativeReasonTag)
        .foreach(newExec.setTagValue(convertToNonNativeReasonTag, _))
      exec
        .getTagValue(childOrderingRequiredTag)
        .foreach(newExec.setTagValue(childOrderingRequiredTag, _))
      exec
        .getTagValue(requiredReservedOrderTag)
        .foreach(newExec.setTagValue(requiredReservedOrderTag, _))

      if (!isNeverConvert(newExec)) {
        newExec = convertSparkPlan(newExec)
      }
      if (exec.isInstanceOf[SortMergeJoinExec] &&
        newExec.isInstanceOf[NativeShuffledHashJoinBase]) {
        def resetOrdering(plan: SparkPlan, required: Boolean): Boolean = {
          var changed = plan.getTagValue(childOrderingRequiredTag).contains(true) != required
          plan.setTagValue(childOrderingRequiredTag, required)
          plan match {
            case _: BroadcastHashJoinExec | _: BroadcastNestedLoopJoinExec |
                _: ShuffledHashJoinExec =>
              changed ||= plan.getTagValue(requiredReservedOrderTag).contains(true) != required
              plan.setTagValue(requiredReservedOrderTag, required)
            case _ =>
          }
          val inherited = required && !plan.isInstanceOf[SortExec] &&
            !plan.isInstanceOf[NativeSortBase]
          plan.children.zip(plan.requiredChildOrdering).foreach { case (child, ordering) =>
            val childChanged = resetOrdering(child, inherited || ordering.nonEmpty)
            changed ||= childChanged
          }
          changed
        }
        val children = exec.children.zip(newExec.children).map { case (child, converted) =>
          val input = child match {
            case sort: SortExec => sort.child
            case other => other
          }
          if (resetOrdering(input, required = false)) {
            addRenameColumnsExec(convertToNative(convertSparkPlanRecursively(input)))
          } else {
            converted
          }
        }
        newExec = newExec.withNewChildren(children)
      }
      danglingConverted = newDanglingConverted :+ newExec
    }
    danglingConverted.head
  }

  def convertSparkPlan(exec: SparkPlan): SparkPlan = {
    exec match {
      case e: ShuffleExchangeExec if enableExchange => tryConvert(e, convertShuffleExchangeExec)
      case e: BroadcastExchangeExec if enableBroadcastExchange =>
        tryConvert(e, convertBroadcastExchangeExec)
      case e: FileSourceScanExec if enableScan => // scan
        try {
          extConvertProviders.find(p => p.isEnabled(e) && p.isSupported(e)) match {
            case Some(provider) => tryConvert(e, provider.convert)
            case None => tryConvert(e, convertFileSourceScanExec)
          }
        } catch {
          case err @ (_: NotImplementedError | _: AssertionError | _: Exception) =>
            val msg =
              Option(err.getMessage)
                .getOrElse(err.toString)
                .replaceFirst("^assertion failed: ?", "")
            exec.setTagValue(convertToNonNativeTag, true)
            exec.setTagValue(
              convertToNonNativeReasonTag,
              AuronFallbackReason.conversionFailure(exec.getClass.getSimpleName, msg))
            exec.setTagValue(convertibleTag, false)
            exec.setTagValue(convertStrategyTag, NeverConvert)
            exec.setTagValue(neverConvertReasonTag, msg)
            exec
        }
      case e: ProjectExec if enableProject => // project
        tryConvert(e, convertProjectExec)
      case e: FilterExec if enableFilter => // filter
        tryConvert(e, convertFilterExec)
      case e: SortExec if enableSort => // sort
        tryConvert(e, convertSortExec)
      case e: UnionExec if enableUnion => // union
        tryConvert(e, convertUnionExec)
      case e: SortMergeJoinExec if enableSmj => // sort merge join
        tryConvert(e, convertSortMergeJoinExec)
      case e: ShuffledHashJoinExec if enableShj => // shuffled hash join
        tryConvert(e, convertShuffledHashJoinExec)
      case e: BroadcastHashJoinExec if enableBhj => // broadcast hash join
        tryConvert(e, convertBroadcastHashJoinExec)
      case e: BroadcastNestedLoopJoinExec if enableBnlj => // broadcast nested loop join
        tryConvert(e, convertBroadcastNestedLoopJoinExec)
      case e: LocalLimitExec if enableLocalLimit => // local limit
        tryConvert(e, convertLocalLimitExec)
      case e: GlobalLimitExec if enableGlobalLimit => // global limit
        tryConvert(e, convertGlobalLimitExec)
      case e: TakeOrderedAndProjectExec if enableTakeOrderedAndProject =>
        tryConvert(e, convertTakeOrderedAndProjectExec)
      case e: CollectLimitExec if enableCollectLimit =>
        tryConvert(e, convertCollectLimitExec)

      case e: HashAggregateExec if enableAggr => // hash aggregate
        val convertedAgg = tryConvert(e, convertHashAggregateExec)
        if (!e.getTagValue(convertibleTag).contains(true)) {
          if (e.requiredChildDistributionExpressions.isDefined) {
            assert(
              NativeAggBase.findPreviousNativeAggrExec(e).isEmpty,
              "native agg followed by non-native agg is forbidden")
          }
        }
        convertedAgg

      case e: ObjectHashAggregateExec if enableAggr => // object hash aggregate
        val convertedAgg = tryConvert(e, convertObjectHashAggregateExec)
        if (!e.getTagValue(convertibleTag).contains(true)) {
          if (e.requiredChildDistributionExpressions.isDefined) {
            assert(
              NativeAggBase.findPreviousNativeAggrExec(e).isEmpty,
              "native agg followed by non-native agg is forbidden")
          }
        }
        convertedAgg

      case e: SortAggregateExec if enableAggr => // sort aggregate
        val convertedAgg = tryConvert(e, convertSortAggregateExec)
        if (!e.getTagValue(convertibleTag).contains(true)) {
          if (e.requiredChildDistributionExpressions.isDefined) {
            assert(
              NativeAggBase.findPreviousNativeAggrExec(e).isEmpty,
              "native agg followed by non-native agg is forbidden")
          }
        }
        convertedAgg

      case e: ExpandExec if enableExpand => // expand
        tryConvert(e, convertExpandExec)
      case e: WindowExec if enableWindow => // window
        tryConvert(e, convertWindowExec)
      case e: UnaryExecNode
          if e.getClass.getSimpleName == "WindowGroupLimitExec" && enableWindowGroupLimit => // window group limit
        tryConvert(e, convertWindowGroupLimitExec)
      case e: GenerateExec if enableGenerate => // generate
        tryConvert(e, convertGenerateExec)
      case e: LocalTableScanExec if enableLocalTableScan => // local table scan
        tryConvert(e, convertLocalTableScanExec)
      case e: DataWritingCommandExec if enableDataWriting => // data writing
        tryConvert(e, convertDataWritingCommandExec)

      case exec: ForceNativeExecutionWrapperBase => exec
      case exec =>
        try {
          extConvertProviders.find(h => h.isEnabled(exec) && h.isSupported(exec)) match {
            case Some(provider) => tryConvert(exec, provider.convert)
            case None =>
              Shims.get.convertMoreSparkPlan(exec) match {
                case Some(exec) =>
                  exec.setTagValue(convertibleTag, true)
                  exec.setTagValue(convertStrategyTag, AlwaysConvert)
                  exec
                case None =>
                  if (Shims.get.isNative(exec)) { // for QueryStageInput and CustomShuffleReader
                    exec.setTagValue(convertibleTag, true)
                    exec.setTagValue(convertStrategyTag, AlwaysConvert)
                    exec
                  } else {
                    addNeverConvertReasonTag(exec)
                  }
              }
          }
        } catch {
          case e @ (_: NotImplementedError | _: AssertionError | _: Exception) =>
            exec.setTagValue(convertToNonNativeTag, true)
            exec.setTagValue(
              convertToNonNativeReasonTag,
              AuronFallbackReason.conversionFailure(exec.getClass.getSimpleName, e.getMessage))
            exec.setTagValue(convertibleTag, false)
            exec.setTagValue(convertStrategyTag, NeverConvert)
            exec.setTagValue(
              neverConvertReasonTag,
              s"${e.getMessage.replaceFirst("^assertion failed: ?", "")}")
            exec
        }
    }
  }

  private def addNeverConvertReasonTag(exec: SparkPlan) = {
    val neverConvertReason =
      exec match {
        case _: FileSourceScanExec if !enableScan =>
          "Conversion disabled: spark.auron.enable.scan=false."
        case _: ProjectExec if !enableProject =>
          "Conversion disabled: spark.auron.enable.project=false."
        case _: FilterExec if !enableFilter =>
          "Conversion disabled: spark.auron.enable.filter=false."
        case _: SortExec if !enableSort =>
          "Conversion disabled: spark.auron.enable.sort=false."
        case _: UnionExec if !enableUnion =>
          "Conversion disabled: spark.auron.enable.union=false."
        case _: SortMergeJoinExec if !enableSmj =>
          "Conversion disabled: spark.auron.enable.smj=false."
        case _: ShuffledHashJoinExec if !enableShj =>
          "Conversion disabled: spark.auron.enable.shj=false."
        case _: BroadcastHashJoinExec if !enableBhj =>
          "Conversion disabled: spark.auron.enable.bhj=false."
        case _: BroadcastNestedLoopJoinExec if !enableBnlj =>
          "Conversion disabled: spark.auron.enable.bnlj=false."
        case _: LocalLimitExec if !enableLocalLimit =>
          "Conversion disabled: spark.auron.enable.local.limit=false."
        case _: GlobalLimitExec if !enableGlobalLimit =>
          "Conversion disabled: spark.auron.enable.global.limit=false."
        case _: TakeOrderedAndProjectExec if !enableTakeOrderedAndProject =>
          "Conversion disabled: spark.auron.enable.take.ordered.and.project=false."
        case _: CollectLimitExec if !enableCollectLimit =>
          "Conversion disabled: spark.auron.enable.collectLimit=false."
        case _: HashAggregateExec if !enableAggr =>
          "Conversion disabled: spark.auron.enable.aggr=false."
        case _: ObjectHashAggregateExec if !enableAggr =>
          "Conversion disabled: spark.auron.enable.aggr=false."
        case _: SortAggregateExec if !enableAggr =>
          "Conversion disabled: spark.auron.enable.aggr=false."
        case _: ExpandExec if !enableExpand =>
          "Conversion disabled: spark.auron.enable.expand=false."
        case _: WindowExec if !enableWindow =>
          "Conversion disabled: spark.auron.enable.window=false."
        case _: UnaryExecNode
            if exec.getClass.getSimpleName == "WindowGroupLimitExec" && !enableWindowGroupLimit =>
          "Conversion disabled: spark.auron.enable.window.group.limit=false."
        case _: GenerateExec if !enableGenerate =>
          "Conversion disabled: spark.auron.enable.generate=false."
        case _: LocalTableScanExec if !enableLocalTableScan =>
          "Conversion disabled: spark.auron.enable.local.table.scan=false."
        case _: DataWritingCommandExec if !enableDataWriting =>
          "Conversion disabled: spark.auron.enable.data.writing=false."
        case _ =>
          s"${exec.getClass.getSimpleName} is not supported yet."
      }
    exec.setTagValue(convertibleTag, false)
    exec.setTagValue(convertStrategyTag, NeverConvert)
    exec.setTagValue(neverConvertReasonTag, neverConvertReason)
    exec
  }

  def tryConvert[T <: SparkPlan](exec: T, convert: T => SparkPlan): SparkPlan = {
    try {
      exec.setTagValue(convertibleTag, true)
      convert(exec)

    } catch {
      case e @ (_: NotImplementedError | _: AssertionError | _: Exception) =>
        if (log.isDebugEnabled()) {
          logWarning(s"Falling back exec: ${exec.getClass.getSimpleName}: ${e.getMessage}", e)
        } else {
          logWarning(s"Falling back exec: ${exec.getClass.getSimpleName}: ${e.getMessage}")
        }
        val neverConvertReason = e match {
          case _: AssertionError =>
            exec match {
              case _: FileSourceScanExec if enableScan =>
                if (!enableScanParquet) {
                  "Conversion disabled: spark.auron.enable.scan.parquet=false."
                } else if (!enableScanOrc) {
                  "Conversion disabled: spark.auron.enable.scan.orc=false."
                } else {
                  s"Falling back exec: ${exec.getClass.getSimpleName}: ${e.getMessage}"
                }
              case _: BatchScanExec =>
                s"${e.getMessage.replaceFirst("^assertion failed: ?", "")}"
              case _ =>
                s"Falling back exec: ${exec.getClass.getSimpleName}: ${e.getMessage}"
            }
          case _ =>
            s"Falling back exec: ${exec.getClass.getSimpleName}: ${e.getMessage}"
        }
        exec.setTagValue(convertibleTag, false)
        exec.setTagValue(convertStrategyTag, NeverConvert)
        exec.setTagValue(neverConvertReasonTag, neverConvertReason)
        exec
    }
  }

  def convertShuffleExchangeExec(exec: ShuffleExchangeExec): SparkPlan = {
    val (outputPartitioning, child) = (exec.outputPartitioning, exec.child)
    logDebugPlanConversion(exec)

    assert(
      outputPartitioning.numPartitions == 1 || outputPartitioning
        .isInstanceOf[HashPartitioning] || outputPartitioning
        .isInstanceOf[RoundRobinPartitioning] || outputPartitioning
        .isInstanceOf[RangePartitioning],
      s"partitioning not supported: $outputPartitioning")

    outputPartitioning match {
      case partitioning: RangePartitioning =>
        val unsupportedOrderType = partitioning.ordering
          .find(e => !isTypeSupported(e.dataType) && e.dataType != BinaryType)
        assert(
          unsupportedOrderType.isEmpty,
          s"Unsupported order type in range partitioning: ${unsupportedOrderType.get}")
      case _: RoundRobinPartitioning =>
        val unsupportedTypeInRR =
          exec.output.find(attr => !roundRobinTypeSupported(attr.dataType))
        assert(
          unsupportedTypeInRR.isEmpty,
          s"Unsupported data type in $outputPartitioning: attribute=${unsupportedTypeInRR.get.name}" +
            s", dataType=${unsupportedTypeInRR.get.dataType}")
      case _ =>
    }

    val convertedChild = outputPartitioning match {
      case p
          if p.isInstanceOf[HashPartitioning] || p
            .isInstanceOf[RoundRobinPartitioning] || p.isInstanceOf[RangePartitioning]
            || p.numPartitions == 1 =>
        convertToNative(child)
      case _ => child
    }
    Shims.get.createNativeShuffleExchangeExec(
      outputPartitioning,
      addRenameColumnsExec(convertedChild),
      Shims.get.getShuffleOrigin(exec))
  }

  def convertFileSourceScanExec(exec: FileSourceScanExec): SparkPlan = {
    val (
      relation,
      output,
      requiredSchema,
      partitionFilters,
      optionalBucketSet,
      dataFilters,
      tableIdentifier) = (
      exec.relation,
      exec.output,
      exec.requiredSchema,
      exec.partitionFilters,
      exec.optionalBucketSet,
      exec.dataFilters,
      exec.tableIdentifier)
    logDebugPlanConversion(
      exec,
      Seq(
        "relation" -> relation,
        "relation.location" -> relation.location,
        "output" -> output,
        "requiredSchema" -> requiredSchema,
        "partitionFilters" -> partitionFilters,
        "optionalBucketSet" -> optionalBucketSet,
        "dataFilters" -> dataFilters,
        "tableIdentifier" -> tableIdentifier))
    relation.fileFormat match {
      case p if p.getClass.getName.endsWith("ParquetFileFormat") =>
        assert(enableScanParquet)
        if (!enableScanParquetTimestamp) {
          assert(
            !exec.requiredSchema.exists(e => existTimestampType(e.dataType)),
            s"Parquet scan with timestamp type is not supported for table: ${tableIdentifier
                .getOrElse("unknown")}. " +
              "Set spark.auron.enable.scan.parquet.timestamp=true to enable timestamp support " +
              "or remove timestamp columns from the query.")
        }
        addRenameColumnsExec(Shims.get.createNativeParquetScanExec(exec))
      case p if p.getClass.getName.endsWith("OrcFileFormat") =>
        assert(enableScanOrc)
        if (!enableScanOrcTimestamp) {
          assert(
            !exec.requiredSchema.exists(e => existTimestampType(e.dataType)),
            s"ORC scan with timestamp type is not supported for tableIdentifier: ${tableIdentifier
                .getOrElse("unknown")}. " +
              "Set spark.auron.enable.scan.orc.timestamp=true to enable timestamp support " +
              "or remove timestamp columns from the query.")
        }
        addRenameColumnsExec(Shims.get.createNativeOrcScanExec(exec))
      case p =>
        throw new NotImplementedError(
          s"Cannot convert FileSourceScanExec tableIdentifier: ${tableIdentifier.getOrElse(
              "unknown")}, class: ${p.getClass.getName}")
    }
  }

  def convertProjectExec(exec: ProjectExec): SparkPlan = {
    val (projectList, child) = (exec.projectList, exec.child)
    logDebugPlanConversion(exec, Seq("projectExprs" -> projectList.mkString("[", ", ", "]")))
    child match {
      case expand: NativeExpandBase =>
        pushProjectThroughExpand(exec, expand) match {
          case Some(rewritten) => return rewritten
          case None =>
        }
      case _ =>
    }
    Shims.get.createNativeProjectExec(projectList, addRenameColumnsExec(convertToNative(child)))
  }

  private def pushProjectThroughExpand(
      project: ProjectExec,
      expand: NativeExpandBase): Option[NativeExpandBase] = {
    val branches = expand.branchProjections
    val branchCount = branches.size
    val output = expand.output
    if (branchCount < 2 || branches.exists(_.size != output.size)) {
      return None
    }

    val input = expand.child.output
    val inputsById = input.map(attr => attr.exprId -> attr).toMap
    if (inputsById.size != input.size) {
      return None
    }

    val branchValuesById = mutable.Map.empty[ExprId, Seq[Expression]]
    val sharedInputs = mutable.Map.empty[ExprId, Attribute]
    val outputColumns = output.iterator.zip(branches.transpose.iterator)
    while (outputColumns.hasNext) {
      val (attr, branchValues) = outputColumns.next()
      if (branchValuesById.contains(attr.exprId)) {
        return None
      }
      branchValuesById(attr.exprId) = branchValues

      var sharedInput = branchValues.head match {
        case source: AttributeReference => inputsById.get(source.exprId)
        case _ => None
      }
      val values = branchValues.iterator
      while (values.hasNext) {
        values.next() match {
          case source: AttributeReference
              if source.dataType == attr.dataType &&
                inputsById.get(source.exprId).exists(_.dataType == source.dataType) =>
            sharedInput = sharedInput.filter(_.exprId == source.exprId)
          case literal: Literal if literal.dataType == attr.dataType =>
            sharedInput = None
          case _ => return None
        }
      }
      sharedInput.foreach(source => sharedInputs(attr.exprId) = source)
    }

    val computations = Vector.newBuilder[Alias]
    val projectedColumns = Vector.newBuilder[Seq[Expression]]
    val branchInputs = mutable.HashSet.empty[ExprId]
    val projects = project.projectList.iterator
    while (projects.hasNext) {
      val named = projects.next()
      val expr = named match {
        case alias: Alias => alias.child
        case attr: AttributeReference => attr
        case _ => return None
      }
      expr match {
        case attr: AttributeReference =>
          // A plain reference can forward each branch's value, including NULL or grouping ID.
          branchValuesById.get(attr.exprId) match {
            case Some(values) if values.head.dataType == attr.dataType =>
              branchInputs ++= values.iterator.collect { case source: AttributeReference =>
                source.exprId
              }
              projectedColumns += values
            case _ => return None
          }
        case literal: Literal =>
          projectedColumns += Seq.fill(branchCount)(literal)
        case computation =>
          if (!computation.deterministic || computation.find {
              case cast: Cast if !named.nullable && !cast.nullable =>
                // Native numeric casts can return NULL on overflow in a non-nullable slot.
                cast.child.dataType.isInstanceOf[NumericType] &&
                cast.dataType.isInstanceOf[NumericType] &&
                !Cast.canUpCast(cast.child.dataType, cast.dataType)
              case part @ (_: Year | _: Quarter | _: Month | _: WeekOfYear | _: DayOfYear |
                  _: DayOfMonth | _: DayOfWeek) =>
                // Native date extraction can return NULL for an out-of-range date.
                !named.nullable && !part.nullable && NativeConverters.nativeDateTimeFunctionsEnabled
              case _: BoundReference | _: PlanExpression[_] | _: UserDefinedExpression |
                  _: NativeConverters.NativeExprWrapperBase =>
                true
              case _ => false
            }.isDefined) {
            return None
          }
          val references = computation.references
          if (!references.forall { ref =>
              sharedInputs.get(ref.exprId).exists { source =>
                source.dataType == ref.dataType && source.nullable == ref.nullable
              }
            }) {
            return None
          }
          val rebound = computation.transform {
            case attr: AttributeReference if references.contains(attr) =>
              sharedInputs(attr.exprId)
          }
          val result = Alias(rebound, named.name)()
          computations += result
          val resultAttr = result.toAttribute
          projectedColumns += Seq.fill(branchCount)(resultAttr)
      }
    }

    val aliases = computations.result()
    if (aliases.isEmpty) {
      return None
    }

    val inputProject =
      input.filter(attr => branchInputs.contains(attr.exprId)) ++ aliases
    try {
      val projected = Shims.get.createNativeProjectExec(inputProject, expand.child)
      Some(
        Shims.get
          .createNativeExpandExec(projectedColumns.result().transpose, project.output, projected))
    } catch {
      case _: NotImplementedError | _: AssertionError | NonFatal(_) => None
    }
  }

  def convertFilterExec(exec: FilterExec): SparkPlan = {
    logDebugPlanConversion(exec, Seq("condition" -> exec.condition))
    Shims.get.createNativeFilterExec(
      exec.condition,
      addRenameColumnsExec(convertToNative(exec.child)))
  }

  def prepareExtensionPlans(exec: SparkPlan): Unit =
    extConvertProviders.foreach(_.prepare(exec))

  def convertSortExec(exec: SortExec): SparkPlan = {
    val (sortOrder, global, child) = (exec.sortOrder, exec.global, exec.child)
    logDebugPlanConversion(
      exec,
      Seq("global" -> global, "sortOrder" -> sortOrder.mkString("[", ", ", "]")))
    Shims.get.createNativeSortExec(
      sortOrder,
      global,
      addRenameColumnsExec(convertToNative(child)))
  }

  def convertUnionExec(exec: UnionExec): SparkPlan = {
    logDebugPlanConversion(exec)
    Shims.get.createNativeUnionExec(
      exec.children.map(child => addRenameColumnsExec(convertToNative(child))),
      exec.output)
  }

  /**
   * Size statistics of one side of a join.
   *
   * `maxPartitionBytes` is the largest single *shuffle* partition, when known. That is a lower
   * bound of the largest partition a task actually reads, because AQE may coalesce several
   * shuffle partitions into one read partition. The gap is bounded by
   * `spark.sql.adaptive.advisoryPartitionSizeInBytes`, which is negligible compared to the
   * partition sizes this heuristic compares.
   */
  private case class SideStats(totalBytes: BigInt, maxPartitionBytes: Option[BigInt] = None)

  private def validSize(size: BigInt): Boolean = size >= 0 && size < BigInt(Long.MaxValue)

  /**
   * Total size of `plan`: the runtime statistics of a materialized query stage when available,
   * otherwise the native operators' own output-size estimates (see
   * [[NativeSupports.runtimeSizeOf]]), which see through converted subplans. Carries no
   * per-partition size: those only exist for a materialized shuffle stage.
   */
  private def runtimeSideStats(plan: SparkPlan): Option[SideStats] =
    NativeSupports.runtimeSizeOf(plan).filter(validSize).map(size => SideStats(size))

  /**
   * Size statistics of one side of a join, walking through the wrappers Spark may have put around
   * a query stage. The per-partition size is only known for a materialized shuffle stage, which
   * is the only place where Spark records how many bytes each shuffle partition produced.
   */
  private def joinSideStats(plan: SparkPlan): Option[SideStats] = {
    import org.apache.spark.sql.execution.adaptive.QueryStageExec
    import org.apache.spark.sql.execution.auron.plan.NativeRenameColumnsBase

    plan match {
      // A materialized shuffle stage is the only place where Spark records the size of every
      // shuffle partition, which is what the skew-aware build side needs. Any other stage, or a
      // stage that is not materialized yet, only contributes its total size.
      case stage: QueryStageExec =>
        Shims.get
          .getShuffleStagePartitionBytes(stage)
          .filter(_.nonEmpty)
          .map { bytes =>
            SideStats(totalBytes = BigInt(bytes.sum), maxPartitionBytes = Some(BigInt(bytes.max)))
          }
          .filter(stats => validSize(stats.totalBytes))
          .orElse(runtimeSideStats(stage))
      case _: NativeSortBase | _: SortExec | _: NativeRenameColumnsBase | _: ConvertToNativeBase |
          _: InputAdapter | _: ForceNativeExecutionWrapperBase =>
        plan.children.headOption.flatMap(joinSideStats)
      case reader if Seq("AQEShuffleRead", "CustomShuffleReader").contains(reader.nodeName) =>
        reader.children.headOption.flatMap(joinSideStats)
      // Anything else may still expose an output size through the native operators' estimates.
      case _ => runtimeSideStats(plan)
    }
  }

  private case class JoinSizes(left: SideStats, right: SideStats, source: String)

  /**
   * Sizes of both sides of a join: the runtime ones when both sides expose one (measured shuffle
   * statistics or native operator estimates), otherwise the logical statistics carried by the
   * plan.
   */
  private def joinSizes(exec: SparkPlan, left: SparkPlan, right: SparkPlan): Option[JoinSizes] = {
    try {
      val runtimeSizes = for {
        leftStats <- joinSideStats(left)
        rightStats <- joinSideStats(right)
      } yield JoinSizes(leftStats, rightStats, "runtime")
      runtimeSizes.orElse {
        exec.logicalLink
          .collect { case join: Join =>
            JoinSizes(
              SideStats(join.left.stats.sizeInBytes),
              SideStats(join.right.stats.sizeInBytes),
              "logical")
          }
          .filter { sizes =>
            Seq(sizes.left.totalBytes, sizes.right.totalBytes)
              .forall(size => validSize(size) && size != SQLConf.get.defaultSizeInBytes)
          }
      }
    } catch {
      case NonFatal(err) =>
        logWarning("Unable to read join statistics, defaults to BuildRight", err)
        None
    }
  }

  /**
   * Picks the build side of a native shuffled hash join.
   *
   * `candidate` is the build side Spark itself picked, or `None` when the caller forces the join
   * to be a shuffled hash join and the side has to be derived from the sizes only. When both
   * sides have been materialized as shuffle query stages, a side whose largest shuffle partition
   * is more than twice as large as the other side's is not built, which bounds the hash table
   * every task has to build.
   *
   * The adjustment is only applied to inner joins, where the two sides are interchangeable, and
   * only when nothing downstream depends on this join's output ordering and the join is not
   * already handled as a skewed join: for inner joins with the hybrid join enabled the native
   * operator reports no output ordering, so swapping build and probe side is not observable.
   */
  private def decideShuffledHashJoinBuildSide(
      exec: SparkPlan,
      left: SparkPlan,
      right: SparkPlan,
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinType: JoinType,
      candidate: Option[JoinBuildSide],
      requiredReservedOrder: Boolean,
      isSkewJoin: Boolean): JoinBuildSide = {
    val sizes = joinSizes(exec, left, right)
    val bySize = candidate.getOrElse {
      sizes match {
        case Some(s) =>
          if (s.left.totalBytes < s.right.totalBytes) JoinBuildLeft else JoinBuildRight
        case None =>
          logWarning("Join statistics are missing or invalid, defaults to BuildRight")
          JoinBuildRight
      }
    }
    val skewAware = joinType == Inner &&
      !requiredReservedOrder &&
      !isSkewJoin &&
      SparkAuronConfiguration.HYBRID_JOIN_ENABLE.get() &&
      SparkAuronConfiguration.HYBRID_JOIN_SKEW_AWARE_BUILD_SIDE.get()
    // Prefer the side whose largest shuffle partition is smaller: the native hybrid join builds a
    // whole bucket group per task and can never split one, so a single hot partition is what makes
    // a build side run out of memory. Only switch when the candidate side's largest partition is
    // more than twice the other side's, so a marginal difference keeps Spark's own choice.
    val skewAdjusted = sizes.flatMap { s =>
      (s.left.maxPartitionBytes, s.right.maxPartitionBytes) match {
        case (Some(leftMax), Some(rightMax)) =>
          val (buildMax, otherMax) =
            if (bySize == JoinBuildLeft) (leftMax, rightMax) else (rightMax, leftMax)
          if (buildMax > otherMax * 2) {
            Some(if (bySize == JoinBuildLeft) JoinBuildRight else JoinBuildLeft)
          } else {
            None
          }
        case _ => None
      }
    }
    val decided = if (skewAware) skewAdjusted.getOrElse(bySize) else bySize

    val sizesDesc = sizes
      .map { s =>
        val partitions = (s.left.maxPartitionBytes, s.right.maxPartitionBytes) match {
          case (Some(leftMax), Some(rightMax)) =>
            s", largestPartition: left=$leftMax right=$rightMax"
          case _ => ""
        }
        s"statistics=${s.source}, leftSize=${s.left.totalBytes}, " +
          s"rightSize=${s.right.totalBytes}$partitions"
      }
      .getOrElse("statistics=none")
    val detail =
      s"leftKeys=${leftKeys.mkString("[", ", ", "]")}, " +
        s"rightKeys=${rightKeys.mkString("[", ", ", "]")}, $sizesDesc, " +
        s"candidate=$bySize, decided=$decided"
    val message =
      if (candidate.isEmpty) s"Forced shuffled hash join: $detail"
      else s"Shuffled hash join build side: $detail"
    if (candidate.isEmpty || decided != bySize) {
      logInfo(message)
    } else {
      logDebug(message)
    }
    decided
  }

  def convertSortMergeJoinExec(exec: SortMergeJoinExec): SparkPlan = {
    val requireOrdering = exec.getTagValue(childOrderingRequiredTag).contains(true)

    // force shuffled-hash join
    if (!requireOrdering
      && sparkAuronConfig.getBoolean(SparkAuronConfiguration.FORCE_SHUFFLED_HASH_JOIN)) {
      val (leftKeys, rightKeys, joinType, condition, left, right, isSkewJoin) =
        (
          exec.leftKeys,
          exec.rightKeys,
          exec.joinType,
          exec.condition,
          exec.left,
          exec.right,
          exec.isSkewJoin)
      logDebugPlanConversion(
        exec,
        Seq(
          "leftKeys" -> leftKeys,
          "rightKeys" -> rightKeys,
          "joinType" -> joinType,
          "condition" -> condition))

      val buildSide = decideShuffledHashJoinBuildSide(
        exec,
        left,
        right,
        leftKeys,
        rightKeys,
        joinType,
        None,
        // this branch only converts when !requireOrdering, so no downstream operator
        // depends on this join's output order.
        requiredReservedOrder = false,
        isSkewJoin = isSkewJoin)
      def withoutSort(plan: SparkPlan): SparkPlan = plan match {
        case sort: NativeSortBase => sort.child
        case sort: SortExec => sort.child
        case other => other
      }

      validateNativeJoinCondition(condition)
      return Shims.get.createNativeShuffledHashJoinExec(
        addRenameColumnsExec(convertToNative(withoutSort(left))),
        addRenameColumnsExec(convertToNative(withoutSort(right))),
        leftKeys,
        rightKeys,
        joinType,
        condition,
        buildSide,
        isSkewJoin,
        // this branch only converts when !requireOrdering, so no downstream operator
        // depends on this join's output order.
        requiredReservedOrder = false)
    }

    val (leftKeys, rightKeys, joinType, condition, left, right, isSkewJoin) =
      (
        exec.leftKeys,
        exec.rightKeys,
        exec.joinType,
        exec.condition,
        exec.left,
        exec.right,
        exec.isSkewJoin)
    logDebugPlanConversion(
      exec,
      Seq(
        "leftKeys" -> leftKeys,
        "rightKeys" -> rightKeys,
        "joinType" -> joinType,
        "condition" -> condition))

    validateNativeJoinCondition(condition)
    Shims.get.createNativeSortMergeJoinExec(
      addRenameColumnsExec(convertToNative(left)),
      addRenameColumnsExec(convertToNative(right)),
      leftKeys,
      rightKeys,
      joinType,
      condition,
      isSkewJoin)
  }

  def convertShuffledHashJoinExec(exec: ShuffledHashJoinExec): SparkPlan = {
    val (leftKeys, rightKeys, joinType, condition, left, right) =
      (exec.leftKeys, exec.rightKeys, exec.joinType, exec.condition, exec.left, exec.right)
    val requiredReservedOrder = exec.getTagValue(requiredReservedOrderTag).contains(true)
    val isSkewJoin = Shims.get.getIsSkewJoinFromSHJ(exec)
    val buildSide = decideShuffledHashJoinBuildSide(
      exec,
      left,
      right,
      leftKeys,
      rightKeys,
      joinType,
      Some(Shims.get.getJoinBuildSide(exec)),
      requiredReservedOrder,
      isSkewJoin)
    logDebugPlanConversion(
      exec,
      Seq(
        "leftKeys" -> leftKeys,
        "rightKeys" -> rightKeys,
        "joinType" -> joinType,
        "condition" -> condition,
        "buildSide" -> buildSide,
        "requiredReservedOrder" -> requiredReservedOrder))
    try {
      validateNativeJoinCondition(condition)
      Shims.get.createNativeShuffledHashJoinExec(
        addRenameColumnsExec(convertToNative(left)),
        addRenameColumnsExec(convertToNative(right)),
        leftKeys,
        rightKeys,
        joinType,
        condition,
        buildSide,
        isSkewJoin,
        requiredReservedOrder)
    } catch {
      case error
          if sparkAuronConfig.getBoolean(SparkAuronConfiguration.FORCE_SHUFFLED_HASH_JOIN) =>
        logWarning(
          "in forceShuffledHashJoin mode, hash joins are likely too run OOM because of " +
            "small on-heap memory configuration. to avoid this, we will fall back this " +
            "ShuffledHashJoin to SortMergeJoin. ")

        val leftOrder = leftKeys.map(SortOrder(_, Ascending))
        val rightOrder = rightKeys.map(SortOrder(_, Ascending))
        val leftSorted =
          if (left.outputOrdering.startsWith(leftOrder)) {
            left
          } else {
            val leftSorted = SortExec(leftOrder, global = false, left)
            if (Shims.get.isNative(left)) {
              convertSortExec(leftSorted)
            } else {
              leftSorted
            }
          }
        val rightSorted = if (right.outputOrdering.startsWith(rightOrder)) {
          right
        } else {
          val rightSorted = SortExec(rightOrder, global = false, right)
          if (Shims.get.isNative(right)) {
            convertSortExec(rightSorted)
          } else {
            rightSorted
          }
        }

        val smj =
          SortMergeJoinExec(leftKeys, rightKeys, joinType, condition, leftSorted, rightSorted)
        smj.setTagValue(convertToNonNativeTag, true)
        smj.setTagValue(
          convertToNonNativeReasonTag,
          s"Auron used SortMergeJoin instead. ${AuronFallbackReason.conversionFailure(exec.getClass.getSimpleName, error.getMessage)}")
        smj
    }
  }

  private def validateNativeJoinCondition(condition: Option[Expression]): Unit = {
    condition.foreach { expr =>
      assert(
        SparkAuronConfiguration.ENABLE_NATIVE_JOIN_CONDITION.get(),
        "native join condition is disabled")
      validateNativeJoinConditionExpr(expr)
    }
  }

  private def validateNativeJoinConditionExpr(condition: Expression): Unit = {
    Shims.get.shimVersion match {
      case "spark-3.0" | "spark-3.1" =>
        NativeConverters.convertExprWithFallback(
          condition,
          isPruningExpr = false,
          expr => throw new NotImplementedError(s"unsupported join condition expression: $expr"))
      case _ =>
    }
  }

  def convertBroadcastHashJoinExec(exec: BroadcastHashJoinExec): SparkPlan = {
    val buildSide = Shims.get.getJoinBuildSide(exec)
    try {
      val (leftKeys, rightKeys, joinType, condition, left, right, naaj) =
        (
          exec.leftKeys,
          exec.rightKeys,
          exec.joinType,
          exec.condition,
          exec.left,
          exec.right,
          Shims.get.isNullAwareAntiJoin(exec))
      val requiredReservedOrder = exec.getTagValue(requiredReservedOrderTag).contains(true)
      logDebugPlanConversion(
        exec,
        Seq(
          "leftKeys" -> leftKeys,
          "rightKeys" -> rightKeys,
          "joinType" -> joinType,
          "condition" -> condition,
          "buildSide" -> buildSide,
          "requiredReservedOrder" -> requiredReservedOrder))
      validateNativeJoinCondition(condition)

      // verify build side is native
      buildSide match {
        case JoinBuildRight =>
          assert(NativeHelper.isNative(right), "broadcast join build side is not native")
        case JoinBuildLeft =>
          assert(NativeHelper.isNative(left), "broadcast join build side is not native")
      }

      Shims.get.createNativeBroadcastJoinExec(
        addRenameColumnsExec(convertToNative(left)),
        addRenameColumnsExec(convertToNative(right)),
        exec.outputPartitioning,
        leftKeys,
        rightKeys,
        joinType,
        condition,
        buildSide,
        naaj,
        requiredReservedOrder)

    } catch {
      case e @ (_: NotImplementedError | _: Exception) =>
        val underlyingBroadcast = buildSide match {
          case JoinBuildLeft => Shims.get.getUnderlyingBroadcast(exec.left)
          case JoinBuildRight => Shims.get.getUnderlyingBroadcast(exec.right)
        }
        underlyingBroadcast.setTagValue(NativeBroadcastExchangeBase.nativeExecutionTag, false)
        throw e
    }
  }

  def convertBroadcastNestedLoopJoinExec(exec: BroadcastNestedLoopJoinExec): SparkPlan = {
    val buildSide = Shims.get.getJoinBuildSide(exec)
    try {
      val (joinType, condition, left, right) =
        (exec.joinType, exec.condition, exec.left, exec.right)
      val requiredReservedOrder = exec.getTagValue(requiredReservedOrderTag).contains(true)
      logDebugPlanConversion(
        exec,
        Seq(
          "joinType" -> joinType,
          "condition" -> condition,
          "buildSide" -> buildSide,
          "requiredReservedOrder" -> requiredReservedOrder))

      // Preserving broadcast-side rows requires global match tracking across probe partitions.
      require(
        JoinBuildSides.supportsBroadcastJoin(joinType, buildSide),
        s"native broadcast join does not support $joinType with $buildSide")
      validateNativeJoinCondition(condition)

      // verify build side is native
      buildSide match {
        case JoinBuildRight =>
          assert(NativeHelper.isNative(right), "broadcast join build side is not native")
        case JoinBuildLeft =>
          assert(NativeHelper.isNative(left), "broadcast join build side is not native")
      }

      // reuse NativeBroadcastJoin with empty equality keys
      Shims.get.createNativeBroadcastJoinExec(
        addRenameColumnsExec(convertToNative(left)),
        addRenameColumnsExec(convertToNative(right)),
        exec.outputPartitioning,
        Nil,
        Nil,
        joinType,
        condition,
        buildSide,
        isNullAwareAntiJoin = false,
        requiredReservedOrder)
    } catch {
      case e @ (_: NotImplementedError | _: Exception) =>
        val underlyingBroadcast = buildSide match {
          case JoinBuildLeft => Shims.get.getUnderlyingBroadcast(exec.left)
          case JoinBuildRight => Shims.get.getUnderlyingBroadcast(exec.right)
        }
        underlyingBroadcast.setTagValue(NativeBroadcastExchangeBase.nativeExecutionTag, false)
        throw e
    }
  }

  def convertBroadcastExchangeExec(exec: BroadcastExchangeExec): SparkPlan = {
    logDebugPlanConversion(exec, Seq("mode" -> exec.mode))
    val converted = Shims.get.createNativeBroadcastExchangeExec(exec.mode, exec.child)
    converted.setTagValue(NativeBroadcastExchangeBase.nativeExecutionTag, true)
    converted
  }

  def convertLocalLimitExec(exec: LocalLimitExec): SparkPlan = {
    logDebugPlanConversion(exec)
    Shims.get.createNativeLocalLimitExec(exec.limit, exec.child)
  }

  def convertGlobalLimitExec(exec: GlobalLimitExec): SparkPlan = {
    logDebugPlanConversion(exec)
    val (limit, offset) = Shims.get.getLimitAndOffset(exec)
    Shims.get.createNativeGlobalLimitExec(limit, offset, exec.child)
  }

  def convertTakeOrderedAndProjectExec(exec: TakeOrderedAndProjectExec): SparkPlan = {
    logDebugPlanConversion(exec)
    val (limit, offset) = Shims.get.getLimitAndOffset(exec)
    val nativeTakeOrdered = Shims.get.createNativeTakeOrderedExec(
      limit,
      offset,
      exec.sortOrder,
      addRenameColumnsExec(convertToNative(exec.child)))

    if (exec.projectList != exec.child.output) {
      val project = ProjectExec(exec.projectList, nativeTakeOrdered)
      tryConvert(project, convertProjectExec)
    } else {
      nativeTakeOrdered
    }
  }

  def convertCollectLimitExec(exec: CollectLimitExec): SparkPlan = {
    logDebugPlanConversion(exec)
    val (limit, offset) = Shims.get.getLimitAndOffset(exec)
    Shims.get.createNativeCollectLimitExec(limit, offset, exec.child)
  }

  def convertHashAggregateExec(exec: HashAggregateExec): SparkPlan = {
    // split non-trivial children exprs in partial-agg to a ProjectExec
    // for enabling filter-project optimization in native side
    getPartialAggProjection(
      exec.aggregateExpressions,
      exec.groupingExpressions,
      exec.child.output) match {
      case Some((transformedAggregateExprs, transformedGroupingExprs, projections)) =>
        val transformedExec =
          try {
            exec.copy(
              aggregateExpressions = transformedAggregateExprs,
              groupingExpressions = transformedGroupingExprs,
              child = convertProjectExec(ProjectExec(projections, exec.child)))
          } catch {
            case _: NoSuchMethodError =>
              import scala.reflect.runtime.universe._
              import scala.reflect.runtime.currentMirror
              val mirror = currentMirror.reflect(exec)
              val copyMethod = typeOf[HashAggregateExec].decl(TermName("copy")).asMethod
              val params = copyMethod.paramLists.flatten
              val args = params.map { param =>
                param.name.toString match {
                  case "aggregateExpressions" => transformedAggregateExprs
                  case "groupingExpressions" => transformedGroupingExprs
                  case "child" => convertProjectExec(ProjectExec(projections, exec.child))
                  case _ =>
                    mirror
                      .reflectField(
                        typeOf[HashAggregateExec].decl(TermName(param.name.toString)).asTerm)
                      .get
                }
              }
              mirror.reflectMethod(copyMethod)(args: _*).asInstanceOf[HashAggregateExec]
          }
        return convertHashAggregateExec(transformedExec)
      case None => // passthrough
    }

    logDebugPlanConversion(exec)

    // ensure native partial agg exists
    if (exec.requiredChildDistributionExpressions.isDefined) {
      assert(
        NativeAggBase.findPreviousNativeAggrExec(exec).isDefined,
        "partial AggregateExec is not native")
    }
    val boundAggregateExpressions =
      bindAggregateFilters(exec.aggregateExpressions, exec.child.output)
    val nativeAggr = Shims.get.createNativeAggExec(
      NativeAggBase.HashAgg,
      exec.requiredChildDistributionExpressions,
      exec.groupingExpressions,
      boundAggregateExpressions,
      exec.aggregateAttributes,
      exec.initialInputBufferOffset,
      exec.requiredChildDistributionExpressions match {
        case None =>
          addRenameColumnsExec(convertToNative(exec.child))
        case _ =>
          if (needRenameColumns(exec.child)) {
            val newNames = exec.groupingExpressions.map(Util.getFieldNameByExprId)
            Shims.get.createNativeRenameColumnsExec(convertToNative(exec.child), newNames)
          } else {
            convertToNative(exec.child)
          }
      })

    val isFinal = exec.requiredChildDistributionExpressions.isDefined &&
      exec.aggregateExpressions.forall(_.mode == Final)
    if (isFinal) { // wraps with a projection to handle resultExpressions
      try {
        return Shims.get.createNativeProjectExec(exec.resultExpressions, nativeAggr)
      } catch {
        case e @ (_: NotImplementedError | _: AssertionError | _: Exception) =>
          logWarning(
            s"Error projecting resultExpressions, fallback to non-native projection: " +
              s"${e.getMessage}")
          val proj = ProjectExec(exec.resultExpressions, nativeAggr)
          proj.setTagValue(convertToNonNativeTag, true)
          proj.setTagValue(
            convertToNonNativeReasonTag,
            AuronFallbackReason.conversionFailure(proj.getClass.getSimpleName, e.getMessage))
          return proj
      }
    }
    nativeAggr
  }

  def convertObjectHashAggregateExec(exec: ObjectHashAggregateExec): SparkPlan = {
    // split non-trivial children exprs in partial-agg to a ProjectExec
    // for enabling filter-project optimization in native side
    getPartialAggProjection(
      exec.aggregateExpressions,
      exec.groupingExpressions,
      exec.child.output) match {
      case Some((transformedAggregateExprs, transformedGroupingExprs, projections)) =>
        return convertObjectHashAggregateExec(
          exec.copy(
            aggregateExpressions = transformedAggregateExprs,
            groupingExpressions = transformedGroupingExprs,
            child = convertProjectExec(ProjectExec(projections, exec.child))))
      case None => // passthrough
    }

    logDebugPlanConversion(exec)

    // ensure native partial agg exists
    if (exec.requiredChildDistributionExpressions.isDefined) {
      assert(NativeAggBase.findPreviousNativeAggrExec(exec).isDefined)
    }
    val boundAggregateExpressions =
      bindAggregateFilters(exec.aggregateExpressions, exec.child.output)
    val nativeAggr = Shims.get.createNativeAggExec(
      NativeAggBase.HashAgg,
      exec.requiredChildDistributionExpressions,
      exec.groupingExpressions,
      boundAggregateExpressions,
      exec.aggregateAttributes,
      exec.initialInputBufferOffset,
      exec.requiredChildDistributionExpressions match {
        case None =>
          addRenameColumnsExec(convertToNative(exec.child))
        case _ =>
          if (needRenameColumns(exec.child)) {
            val newNames = exec.groupingExpressions.map(Util.getFieldNameByExprId)
            Shims.get.createNativeRenameColumnsExec(convertToNative(exec.child), newNames)
          } else {
            convertToNative(exec.child)
          }
      })

    val isFinal = exec.requiredChildDistributionExpressions.isDefined &&
      exec.aggregateExpressions.forall(_.mode == Final)
    if (isFinal) { // wraps with a projection to handle resultExpressions
      try {
        return Shims.get.createNativeProjectExec(exec.resultExpressions, nativeAggr)
      } catch {
        case e @ (_: NotImplementedError | _: AssertionError | _: Exception) =>
          logWarning(
            s"Error projecting resultExpressions, fallback to non-native projection: " +
              s"${e.getMessage}")
          val proj = ProjectExec(exec.resultExpressions, nativeAggr)
          proj.setTagValue(convertToNonNativeTag, true)
          proj.setTagValue(
            convertToNonNativeReasonTag,
            AuronFallbackReason.conversionFailure(proj.getClass.getSimpleName, e.getMessage))
          return proj
      }
    }
    nativeAggr
  }

  def convertSortAggregateExec(exec: SortAggregateExec): SparkPlan = {
    logDebugPlanConversion(exec)

    // ensure native partial agg exists
    if (exec.requiredChildDistributionExpressions.isDefined) {
      assert(NativeAggBase.findPreviousNativeAggrExec(exec).isDefined)
    }
    val requireOrdering = exec.getTagValue(childOrderingRequiredTag).contains(true)
    val canUseHashAgg = !requireOrdering && (exec.child.isInstanceOf[NativeSortBase] || exec.child
      .isInstanceOf[SortExec])
    val (aggMode, child) = if (canUseHashAgg) {
      (NativeAggBase.HashAgg, exec.child.children.head)
    } else {
      (NativeAggBase.SortAgg, exec.child)
    }

    val boundAggregateExpressions = bindAggregateFilters(exec.aggregateExpressions, child.output)
    val nativeAggr = Shims.get.createNativeAggExec(
      aggMode,
      exec.requiredChildDistributionExpressions,
      exec.groupingExpressions,
      boundAggregateExpressions,
      exec.aggregateAttributes,
      exec.initialInputBufferOffset,
      exec.requiredChildDistributionExpressions match {
        case None =>
          addRenameColumnsExec(convertToNative(child))
        case _ =>
          if (needRenameColumns(child)) {
            val newNames = exec.groupingExpressions.map(Util.getFieldNameByExprId)
            Shims.get.createNativeRenameColumnsExec(convertToNative(child), newNames)
          } else {
            convertToNative(child)
          }
      })

    val isFinal = exec.requiredChildDistributionExpressions.isDefined &&
      exec.aggregateExpressions.forall(_.mode == Final)
    if (isFinal) { // wraps with a projection to handle resultExpressions
      try {
        return Shims.get.createNativeProjectExec(exec.resultExpressions, nativeAggr)
      } catch {
        case e @ (_: NotImplementedError | _: AssertionError | _: Exception) =>
          logWarning(
            s"Error projecting resultExpressions, fallback to non-native projection: " +
              s"${e.getMessage}")
          val proj = ProjectExec(exec.resultExpressions, nativeAggr)
          proj.setTagValue(convertToNonNativeTag, true)
          proj.setTagValue(
            convertToNonNativeReasonTag,
            AuronFallbackReason.conversionFailure(proj.getClass.getSimpleName, e.getMessage))
          return proj
      }
    }
    nativeAggr
  }

  def convertExpandExec(exec: ExpandExec): SparkPlan = {
    logDebugPlanConversion(exec, Seq("projections" -> exec.projections))
    Shims.get.createNativeExpandExec(
      exec.projections,
      exec.output,
      addRenameColumnsExec(convertToNative(exec.child)))
  }

  def convertWindowExec(exec: WindowExec): SparkPlan = {
    logDebugPlanConversion(
      exec,
      Seq(
        "window exprs" -> exec.windowExpression,
        "partition spec" -> exec.partitionSpec,
        "order spec" -> exec.orderSpec))
    Shims.get.createNativeWindowExec(
      exec.windowExpression,
      exec.partitionSpec,
      exec.orderSpec,
      None,
      outputWindowCols = true,
      addRenameColumnsExec(convertToNative(exec.child)))
  }

  def convertWindowGroupLimitExec(exec: SparkPlan): SparkPlan = {
    // WindowGroupLimit is only supported in Spark3.5+, so use reflection to access its fields
    val (rankLikeFunction, partitionSpec, orderSpec, limit) = (
      MethodUtils.invokeMethod(exec, "rankLikeFunction").asInstanceOf[AggregateWindowFunction],
      MethodUtils.invokeMethod(exec, "partitionSpec").asInstanceOf[Seq[Expression]],
      MethodUtils.invokeMethod(exec, "orderSpec").asInstanceOf[Seq[SortOrder]],
      MethodUtils.invokeMethod(exec, "limit").asInstanceOf[Int])

    logDebugPlanConversion(
      exec,
      Seq(
        "rank like function" -> rankLikeFunction,
        "partition spec" -> partitionSpec,
        "order spec" -> orderSpec,
        "limit" -> limit))

    val windowSpec = WindowSpecDefinition(partitionSpec, orderSpec, rankLikeFunction.frame)
    val windowExpression = WindowExpression(rankLikeFunction, windowSpec)

    Shims.get.createNativeWindowExec(
      Alias(windowExpression, "__window_expression__")() :: Nil,
      partitionSpec,
      orderSpec,
      Some(limit),
      outputWindowCols = false,
      addRenameColumnsExec(convertToNative(exec.children.head)))
  }

  def convertGenerateExec(exec: GenerateExec): SparkPlan = {
    logDebugPlanConversion(
      exec,
      Seq(
        "generator" -> exec.generator,
        "generatorOutput" -> exec.generatorOutput,
        "requiredChildOutput" -> exec.requiredChildOutput,
        "outer" -> exec.outer))
    Shims.get.createNativeGenerateExec(
      exec.generator,
      exec.requiredChildOutput,
      exec.outer,
      exec.generatorOutput,
      addRenameColumnsExec(convertToNative(exec.child)))
  }

  def convertLocalTableScanExec(exec: LocalTableScanExec): SparkPlan = {
    if (exec.rows.isEmpty) {
      return createEmptyExec(exec.output, exec.outputPartitioning, exec.outputOrdering)
    }
    convertToNative(exec)
  }

  def convertDataWritingCommandExec(exec: DataWritingCommandExec): SparkPlan = {
    logDebugPlanConversion(exec)

    def isParquetInsertIntoHiveTable(cmd: InsertIntoHiveTable): Boolean =
      cmd.table.storage.outputFormat.contains(classOf[MapredParquetOutputFormat].getName)

    def isOrcInsertIntoHiveTable(cmd: InsertIntoHiveTable): Boolean =
      cmd.table.storage.outputFormat.contains(classOf[OrcOutputFormat].getName)

    def failWhenDataWritingDisabled(enabled: Boolean, confKey: String): Unit = {
      if (!enabled) {
        throw new NotImplementedError(s"Conversion disabled: $confKey=false.")
      }
    }

    def sortInsertChild(cmd: InsertIntoHiveTable, child: SparkPlan): SparkPlan = {
      var sortedChild = convertToNative(child)
      val numDynParts = cmd.partition.count(_._2.isEmpty)
      val requiredOrdering =
        child.output.slice(child.output.length - numDynParts, child.output.length)
      if (requiredOrdering.nonEmpty && child.outputOrdering.map(_.child) != requiredOrdering) {
        val rowNumExpr = StubExpr("RowNum", LongType, nullable = false)
        sortedChild = Shims.get.createNativeSortExec(
          requiredOrdering.map(SortOrder(_, Ascending)) ++ Seq(SortOrder(rowNumExpr, Ascending)),
          global = false,
          sortedChild)
      }
      sortedChild
    }

    exec match {
      case DataWritingCommandExec(cmd: InsertIntoHiveTable, child)
          if isParquetInsertIntoHiveTable(cmd) =>
        failWhenDataWritingDisabled(
          enableDataWritingParquet,
          s"${SparkAuronConfiguration.SPARK_PREFIX}" +
            s"${SparkAuronConfiguration.ENABLE_DATA_WRITING_PARQUET.key()}")
        Shims.get.createNativeParquetInsertIntoHiveTableExec(cmd, sortInsertChild(cmd, child))

      case DataWritingCommandExec(cmd: InsertIntoHiveTable, child)
          if isOrcInsertIntoHiveTable(cmd) =>
        failWhenDataWritingDisabled(
          enableDataWritingOrc,
          s"${SparkAuronConfiguration.SPARK_PREFIX}" +
            s"${SparkAuronConfiguration.ENABLE_DATA_WRITING_ORC.key()}")
        val dataSchema = NativeOrcInsertIntoHiveTableBase.dataSchema(cmd.table, cmd.partition)
        if (isOrcWriteSchemaSupported(dataSchema)) {
          Shims.get.createNativeOrcInsertIntoHiveTableExec(cmd, sortInsertChild(cmd, child))
        } else {
          throw new NotImplementedError(unsupportedOrcWriteSchemaMessage(dataSchema))
        }

      case _ =>
        throw new NotImplementedError("unsupported DataWritingCommandExec")
    }
  }

  def convertToNative(exec: SparkPlan): SparkPlan = {
    exec match {
      case exec if NativeHelper.isNative(exec) => exec
      case exec =>
        assert(exec.find(_.isInstanceOf[DataWritingCommandExec]).isEmpty)
        Shims.get.createConvertToNativeExec(exec)
    }
  }

  def createEmptyExec(
      output: Seq[Attribute],
      outputPartitioning: Partitioning,
      outputOrdering: Seq[SortOrder]): SparkPlan = {

    case class NativeEmptyExec(
        override val output: Seq[Attribute],
        override val outputPartitioning: Partitioning,
        override val outputOrdering: Seq[SortOrder])
        extends LeafExecNode
        with NativeSupports {

      private def nativeSchema = Util.getNativeSchema(output)

      // check whether native converting is supported
      nativeSchema

      override protected def doExecuteNative(): NativeRDD = {
        val partitions = Range(0, outputPartitioning.numPartitions)
          .map(i =>
            new Partition {
              override def index: Int = i
            })
          .toArray

        new NativeRDD(
          sparkContext,
          SparkMetricNode(Map(), Nil),
          rddPartitions = partitions,
          rddPartitioner = None,
          rddDependencies = Nil,
          false,
          (_, _) => {
            val nativeEmptyExec = EmptyPartitionsExecNode
              .newBuilder()
              .setNumPartitions(outputPartitioning.numPartitions)
              .setSchema(nativeSchema)
            PhysicalPlanNode.newBuilder().setEmptyPartitions(nativeEmptyExec).build()
          },
          friendlyName = "NativeRDD.Empty")
      }

      override val nodeName: String = s"NativeEmpty"
    }
    NativeEmptyExec(output, outputPartitioning, outputOrdering)
  }

  @tailrec
  def needRenameColumns(plan: SparkPlan): Boolean = {
    if (plan.output.isEmpty) {
      return false
    }
    plan match {
      case _: NativeParquetScanBase | _: NativeOrcScanBase | _: NativeHiveTableScanBase |
          _: NativeUnionBase =>
        true
      case exec if exec.nodeName == "NativeIcebergTableScan" =>
        true
      case exec if exec.nodeName == "NativePaimonV2TableScan" =>
        true
      case _: ConvertToNativeBase => needRenameColumns(plan.children.head)
      case exec if NativeHelper.isNative(exec) =>
        NativeHelper.getUnderlyingNativePlan(exec).output != plan.output
      case _ => false
    }
  }

  def addRenameColumnsExec(exec: SparkPlan): SparkPlan = {
    if (needRenameColumns(exec)) {
      return Shims.get.createNativeRenameColumnsExec(
        exec,
        exec.output.map(Util.getFieldNameByExprId))
    }
    exec
  }

  /** Bind aggregate filter references to the current input by exprId. */
  private def aggregateFilterAttributeResolver(
      childOutput: Seq[Attribute]): AttributeReference => Attribute = {
    lazy val attrsByExprId = childOutput.map(a => a.exprId -> a).toMap
    ar =>
      attrsByExprId.getOrElse(
        ar.exprId,
        throw new IllegalArgumentException(s"Aggregate filter attribute $ar not found in input"))
  }

  private def bindAggregateFilters(
      aggregateExprs: Seq[AggregateExpression],
      childOutput: Seq[Attribute]): Seq[AggregateExpression] = {
    val resolveAttribute = aggregateFilterAttributeResolver(childOutput)
    aggregateExprs.map { expr =>
      expr.filter match {
        case Some(filterExpr) =>
          val newFilter = filterExpr.transform { case ar: AttributeReference =>
            resolveAttribute(ar)
          }
          if (newFilter.eq(filterExpr)) {
            expr
          } else {
            expr.copy(filter = Some(newFilter))
          }
        case None => expr
      }
    }
  }

  private def getPartialAggProjection(
      aggregateExprs: Seq[AggregateExpression],
      groupingExprs: Seq[NamedExpression],
      childOutput: Seq[Attribute])
      : Option[(Seq[AggregateExpression], Seq[NamedExpression], Seq[Alias])] = {

    if (!aggregateExprs.forall(_.mode == Partial)) {
      return None
    }
    val aggExprChildren = aggregateExprs.flatMap(_.aggregateFunction.children)
    val containsNonTrivial = (aggExprChildren ++ groupingExprs).exists {
      case _: AttributeReference | _: Literal => false
      case e: Alias if e.child.isInstanceOf[Literal] => false
      case _ => true
    }
    if (!containsNonTrivial) {
      return None
    }

    val projections = mutable.LinkedHashMap[Expression, Attribute]()
    val transformedGroupingExprs = groupingExprs.map {
      case e @ Alias(_: Literal, _) => e
      case e =>
        projections.getOrElseUpdate(
          e,
          AttributeReference(e.name, e.dataType, e.nullable, e.metadata)(e.exprId, e.qualifier))
    }
    val transformedAggExprs = aggregateExprs.map { expr =>
      expr.copy(aggregateFunction = expr.aggregateFunction
        .mapChildren {
          case e @ (Literal(_, _) | Alias(_: Literal, _)) => e
          case e =>
            val nextCol = s"_c${projections.size}"
            projections.getOrElseUpdate(e, AttributeReference(nextCol, e.dataType, e.nullable)())
        }
        .asInstanceOf[AggregateFunction])
    }

    val resolveAttribute = aggregateFilterAttributeResolver(childOutput)
    val projectedAggExprs = transformedAggExprs.map { expr =>
      expr.filter.fold(expr) { predicate =>
        val filter = predicate.transform { case ar: AttributeReference =>
          val attr = resolveAttribute(ar)
          projections.getOrElseUpdate(attr, attr)
        }
        expr.copy(filter = Some(filter))
      }
    }

    Some(
      (
        projectedAggExprs.toList,
        transformedGroupingExprs.toList,
        projections.map(kv => Alias(kv._1, kv._2.name)(kv._2.exprId)).toList))
  }

  def getBooleanConf(key: String, defaultValue: Boolean): Boolean = {
    val s = SQLConf.get.getConfString(key, defaultValue.toString)
    try {
      s.trim.toBoolean
    } catch {
      case _: IllegalArgumentException =>
        throw new IllegalArgumentException(s"$key should be boolean, but was $s")
    }
  }

  abstract class ForceNativeExecutionWrapperBase(override val child: SparkPlan)
      extends UnaryExecNode
      with NativeSupports {

    setTagValue(convertibleTag, true)
    setTagValue(convertStrategyTag, AlwaysConvert)

    override def output: Seq[Attribute] = child.output
    override def outputPartitioning: Partitioning = child.outputPartitioning
    override def outputOrdering: Seq[SortOrder] = child.outputOrdering
    override def requiredChildOrdering: Seq[Seq[SortOrder]] = child.requiredChildOrdering
    override def doExecuteNative(): NativeRDD = Shims.get.executeNative(child)
    override def doExecuteBroadcast[T](): Broadcast[T] = child.doExecuteBroadcast()

    override val nodeName: String = "InputAdapter"
  }
}
