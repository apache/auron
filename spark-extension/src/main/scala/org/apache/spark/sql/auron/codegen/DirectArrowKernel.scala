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

import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow
import org.apache.spark.sql.execution.auron.columnar.{AuronColumnarBatchRow, AuronColumnVector}
import org.apache.spark.sql.types.DataType
import org.apache.spark.unsafe.types.UTF8String

abstract class DirectArrowKernel(inputTypes: Array[DataType])
    extends AuronColumnarBatchRow(Array.empty[AuronColumnVector]) {
  override def numFields: Int = inputTypes.length

  override def anyNull: Boolean = (0 until numFields).exists(isNullAt)

  override def copy: GenericInternalRow = {
    val values = inputTypes.indices
      .map { i =>
        get(i, inputTypes(i)) match {
          case value: UTF8String => value.copy()
          case value => value
        }
      }
      .toArray[Any]
    new GenericInternalRow(values)
  }

  def initialize(partitionIndex: Int): Unit

  def process(input: VectorSchemaRoot, output: VectorSchemaRoot, numRows: Int): Unit
}
