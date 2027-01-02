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
package org.apache.spark.sql.execution.datasources.parquet

import org.apache.spark.sql.{Row, SparkQueryTestsBase}
import org.apache.spark.sql.execution.auron.plan.NativeParquetScanBase

class AuronParquetQuerySuite extends ParquetQuerySuite with SparkQueryTestsBase {
  testAuron("parquet read uses native scan") {
    withTempPath { path =>
      spark.range(10).write.parquet(path.getCanonicalPath)
      val df = spark.read.parquet(path.getCanonicalPath)
      checkAnswer(df, (0L until 10L).map(Row(_)))
      assert(getExecutedPlan(df).exists(_.isInstanceOf[NativeParquetScanBase]))
    }
  }
}
