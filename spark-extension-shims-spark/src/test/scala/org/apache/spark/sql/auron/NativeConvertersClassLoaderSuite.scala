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

import org.apache.spark.TestUtils
import org.apache.spark.sql.AuronQueryTest
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Expression, ScalaUDF}
import org.apache.spark.sql.types.StructType

import org.apache.auron.BaseAuronSQLSuite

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
      .flatMap(_.collect { case u: ScalaUDF => u })
      .head
    val serialized = NativeConverters.serializeExpression(udf, StructType(Nil))

    val previous = Thread.currentThread().getContextClassLoader
    Thread.currentThread().setContextClassLoader(loader)
    try {
      val (expr, _) = NativeConverters.deserializeExpression[Expression, StructType](serialized)
      assert(expr.eval(InternalRow.empty).toString == "hidden:a")
    } finally {
      Thread.currentThread().setContextClassLoader(previous)
      loader.close()
    }
  }
}
