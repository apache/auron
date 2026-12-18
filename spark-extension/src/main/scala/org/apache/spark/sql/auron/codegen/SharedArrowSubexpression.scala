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

import scala.collection.mutable

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.types.DataType

private case class SharedArrowSubexpression(
    original: Expression,
    evaluate: String,
    cachedNull: String,
    cachedValue: String)
    extends LeafExpression {
  override def dataType: DataType = original.dataType
  override def nullable: Boolean = original.nullable
  override def eval(input: InternalRow): Any = original.eval(input)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    ExprCode(
      code"$evaluate(${ctx.INPUT_ROW});",
      JavaCode.isNullGlobal(cachedNull),
      JavaCode.global(cachedValue, dataType))
}

private object SharedArrowSubexpression {
  def prepare(expressions: Seq[Expression], ctx: CodegenContext): (Seq[Expression], String) = {
    val seen = mutable.HashSet.empty[Expression]
    val repeated = mutable.HashSet.empty[Expression]
    def opaque(e: Expression): Boolean =
      e.isInstanceOf[CodegenFallback] || e.isInstanceOf[LambdaFunction]
    def count(e: Expression): Unit = {
      if (e.deterministic && !e.foldable && e.children.nonEmpty) {
        if (!seen.add(e)) repeated += e
        else if (!opaque(e)) e.children.foreach(count)
      }
    }
    expressions.foreach(count)

    val cache = mutable.HashMap.empty[Expression, SharedArrowSubexpression]
    val resets = mutable.ArrayBuffer.empty[String]
    def rewriteChildren(e: Expression): Expression =
      if (opaque(e) || !e.deterministic) e else e.mapChildren(rewrite)
    def rewrite(e: Expression): Expression = {
      if (!repeated.contains(e)) return rewriteChildren(e)
      cache.get(e).getOrElse {
        // Compute on first use: nullable operands and conditional branches may skip this
        // expression altogether. Hoisting its evaluation could raise a previously skipped error.
        val computed = rewriteChildren(e).genCode(ctx)
        val ready = ctx.addMutableState("boolean", "sharedReady")
        val isNull = ctx.addMutableState("boolean", "sharedNull")
        val value = ctx.addMutableState(CodeGenerator.javaType(e.dataType), "sharedValue")
        val name = ctx.freshName("evaluateShared")
        val fn = ctx.addNewFunction(
          name,
          s"""
          private void $name(org.apache.spark.sql.catalyst.InternalRow ${ctx.INPUT_ROW}) {
            if (!$ready) {
              ${computed.code}
              $isNull = ${computed.isNull};
              $value = ${computed.value};
              $ready = true;
            }
          }""")
        resets += s"$ready = false;"
        if (!CodeGenerator.isPrimitiveType(e.dataType)) resets += s"$value = null;"
        val shared = SharedArrowSubexpression(e, fn, isNull, value)
        cache.put(e, shared)
        shared
      }
    }
    val result = expressions.map(rewrite)
    (result, resets.mkString("\n"))
  }
}
