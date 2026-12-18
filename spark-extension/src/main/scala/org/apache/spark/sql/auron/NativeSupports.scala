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

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.protobuf.MessageOrBuilder
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.ExplainUtils
import org.apache.spark.sql.execution.SparkPlan

import org.apache.auron.{protobuf => pb}

trait NativeSupports extends SparkPlan {
  protected def doExecuteNative(): NativeRDD

  override protected def doExecute(): RDD[InternalRow] = doExecuteNative()

  def executeNative(): NativeRDD = executeQuery {
    doExecuteNative()
  }

  def shuffleReadFull: Boolean = Shims.get.getRDDShuffleReadFull(this.doExecuteNative())

  /**
   * Native protobufs for the expressions this operator evaluates, such as projections,
   * conditions, keys, and generators. Used only for EXPLAIN. Each call converts them from the
   * operator's Spark expressions.
   *
   * @throws NotImplementedError
   *   if an expression can't be converted, either natively or as a JVM fallback wrapper
   */
  protected def nativeExprs: Seq[MessageOrBuilder] = Nil

  override def verboseStringWithOperatorId(): String =
    withJvmExpressions(super.verboseStringWithOperatorId())

  protected def withJvmExpressions(details: String): String = {
    // Conversion uses the current settings, which may no longer match the ones used to plan.
    val field =
      try {
        val exprs = jvmExpressions(nativeExprs)
        if (exprs.isEmpty) None
        else Some(ExplainUtils.generateFieldString("JVM expressions", exprs))
      } catch {
        case e @ (NonFatal(_) | _: NotImplementedError) =>
          logWarning(s"Could not render JVM expressions for $nodeName", e)
          Some("JVM expressions: could not render")
      }
    field.fold(details)(f => s"${details.stripSuffix("\n")}\n$f\n")
  }

  /**
   * Returns the Spark expression string of every JVM fallback: scalar wrappers, aggregate
   * functions, and generators, including nested ones.
   */
  private def jvmExpressions(exprs: Seq[MessageOrBuilder]): Seq[String] = {
    val exprStrings = mutable.ArrayBuffer[String]()
    def visit(value: Any): Unit = value match {
      case wrapper: pb.PhysicalSparkUDFWrapperExprNodeOrBuilder =>
        exprStrings += wrapper.getExprString
        wrapper.getParamsList.asScala.foreach(visit)
      case agg: pb.PhysicalAggExprNodeOrBuilder if agg.getAggFunction == pb.AggFunction.UDAF =>
        exprStrings += agg.getUdaf.getExprString
        agg.getAllFields.values.asScala.foreach(visit)
      case generator: pb.GeneratorOrBuilder if generator.getFunc == pb.GenerateFunction.Udtf =>
        exprStrings += generator.getUdtf.getExprString
        generator.getAllFields.values.asScala.foreach(visit)
      case message: MessageOrBuilder =>
        message.getAllFields.values.asScala.foreach(visit)
      case values: java.util.List[_] =>
        values.asScala.foreach(visit)
      case _ =>
    }
    exprs.foreach(visit)
    exprStrings.toSeq
  }
}
