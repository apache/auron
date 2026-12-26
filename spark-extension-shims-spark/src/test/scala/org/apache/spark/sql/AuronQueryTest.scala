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

import org.apache.spark.sql.auron.NativeSupports
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.scalatest.BeforeAndAfterEach

import org.apache.auron.sparkverExcludeParents

/**
 * Base test class under org.apache.spark.sql to extends [[QueryTest]] for comparisons and checks.
 * Before spark-4.1 also extends package-private [[org.apache.spark.sql.test.SQLTestUtils]].
 */
@sparkverExcludeParents("4.2 / 4.3", "org.apache.spark.sql.test.SQLTestUtils")
abstract class AuronQueryTest
    extends QueryTest
    with BeforeAndAfterEach
    with org.apache.spark.sql.test.SQLTestUtils
    with AdaptiveSparkPlanHelper {

  /**
   * Assert results match vanilla Spark, skip operator checks.
   */
  protected def checkSparkAnswer(sqlStr: String): DataFrame = {
    checkSparkAnswerAndOperator(() => sql(sqlStr), requireNative = false)
  }

  /**
   * Assert results match vanilla Spark, fail if any operator is not native.
   */
  protected def checkSparkAnswerAndOperator(sqlStr: String): DataFrame = {
    checkSparkAnswerAndOperator(() => sql(sqlStr), requireNative = true)
  }

  /**
   * Assert results match vanilla Spark, fail if any operator is not native.
   */
  protected def checkSparkAnswerAndOperator(
      dataframe: () => DataFrame,
      requireNative: Boolean = true): DataFrame = {

    var expected: Seq[Row] = null
    withSQLConf("spark.auron.enable" -> "false") {
      val dfSpark = dataframe()
      expected = dfSpark.collect()
    }

    val dfAuron = dataframe()
    checkAnswer(dfAuron, expected)

    if (requireNative) {
      assertPlanIsNative(dfAuron)
    }

    dfAuron
  }

  /** Fail if any operator in the executed plan is not native or a pass-through. */
  protected def assertPlanIsNative(df: DataFrame): Unit = {
    val plan = stripAQEPlan(df.queryExecution.executedPlan)
    plan
      .collectFirst { case op if !isNativeOrPassThrough(op) => op }
      .foreach { op: SparkPlan =>
        fail(s"""
             |Found non-native operator: ${op.nodeName}
             |plan:
             |${plan}""".stripMargin)
      }
  }

  protected def isNativeOrPassThrough(op: SparkPlan): Boolean = op match {
    case _: NativeSupports => true
    case e: UnaryExecNode
        if Seq("QueryStage", "InputAdapter", "CustomShuffleRead", "AQEShuffleRead")
          .exists(e.nodeName.contains) || e.nodeName.startsWith("WholeStageCodegen") =>
      true
    case e: LeafExecNode
        if Seq("ShuffleQueryStage", "BroadcastQueryStage").exists(e.nodeName.contains) =>
      true
    case _ => false
  }

  protected def waitUntilListenerBusEmpty(): Unit = {
    spark.sparkContext.listenerBus.waitUntilEmpty()
  }
}
