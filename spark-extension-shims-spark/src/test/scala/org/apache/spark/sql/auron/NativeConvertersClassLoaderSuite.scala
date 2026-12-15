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

import java.net.URLClassLoader

import org.apache.spark.{Partition, TestUtils}
import org.apache.spark.sql.AuronQueryTest
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, ScalaUDF}
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.{ThreadUtils, Utils}

import org.apache.auron.BaseAuronSQLSuite
import org.apache.auron.protobuf.{EmptyPartitionsExecNode, PhysicalPlanNode}

class NativeConvertersClassLoaderSuite extends AuronQueryTest with BaseAuronSQLSuite {

  test("deserializeExpression resolves UDF classes with the context classloader") {
    // Simulates a UDF from a user jar that Auron's own classloader cannot see.
    val jar = TestUtils.createJarWithClasses(Seq("HiddenUdfState"), toStringValue = "hidden")
    val loader = new URLClassLoader(Array(jar), getClass.getClassLoader)
    val state = loader.loadClass("HiddenUdfState").getConstructor().newInstance()
    spark.udf.register("hidden_udf", (s: String) => s"$state:$s")
    val udf = spark
      .sql("SELECT hidden_udf('a')")
      .queryExecution
      .analyzed
      .expressions
      .head
      .collectFirst { case u: ScalaUDF => u }
      .get
    val serialized = NativeConverters.serializeExpression(udf, StructType(Nil))

    val (expr, _) = Utils.withContextClassLoader(loader) {
      NativeConverters.deserializeExpression[Expression, StructType](serialized)
    }
    assert(expr.eval(InternalRow.empty).toString == "hidden:a")
  }

  test("native calls keep the calling thread's context classloader") {
    val plan = PhysicalPlanNode
      .newBuilder()
      .setEmptyPartitions(
        EmptyPartitionsExecNode
          .newBuilder()
          .setSchema(NativeConverters.convertSchema(StructType(Nil)))
          .setNumPartitions(1))
      .build()
    val partition = new Partition { override def index: Int = 0 }

    // Each loader is used on a new thread, so it is that thread's first native call. The JNI
    // bridge caches the loader of the JVM's first native call, so at least one loader differs.
    Seq.fill(2)(new ClassLoader(getClass.getClassLoader) {}).foreach { loader =>
      val loaderAfterCall = ThreadUtils.runInNewThread("native-call") {
        Thread.currentThread().setContextClassLoader(loader)
        assert(NativeHelper.executeNativePlan(plan, null, partition, None).isEmpty)
        Thread.currentThread().getContextClassLoader
      }
      assert(loaderAfterCall eq loader)
    }
  }
}
