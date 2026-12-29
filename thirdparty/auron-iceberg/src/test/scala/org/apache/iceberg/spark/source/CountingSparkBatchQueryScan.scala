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
package org.apache.iceberg.spark.source

import java.util.Collections

import org.apache.iceberg.Table
import org.apache.iceberg.spark.SparkReadConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReaderFactory}

// Count Batch calls directly because Iceberg can reuse planned tasks across calls.
final class CountingSparkBatchQueryScan(spark: SparkSession, icebergTable: Table)
    extends SparkBatchQueryScan(
      spark,
      icebergTable,
      icebergTable.newScan(),
      new SparkReadConf(spark, icebergTable, Collections.emptyMap()),
      icebergTable.schema(),
      Collections.emptyList(),
      () => null) {
  var partitionPlans: Int = 0

  override def toBatch(): Batch = {
    val batch = super.toBatch()
    new Batch {
      override def planInputPartitions(): Array[InputPartition] = {
        partitionPlans += 1
        batch.planInputPartitions()
      }

      override def createReaderFactory(): PartitionReaderFactory = batch.createReaderFactory()
    }
  }
}
