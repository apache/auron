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
package org.apache.spark.sql.hive.auron.paimon

import org.apache.spark.internal.Logging
import org.apache.spark.sql.auron.AuronConverters
import org.apache.spark.sql.auron.AuronConvertProvider
import org.apache.spark.sql.auron.paimon.PaimonScanSupport
import org.apache.spark.sql.auron.util.AuronLogUtils
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.auron.plan.NativePaimonV2TableScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.hive.execution.HiveTableScanExec
import org.apache.spark.sql.hive.execution.auron.plan.NativePaimonTableScanExec

import org.apache.auron.spark.configuration.SparkAuronConfiguration

class PaimonConvertProvider extends AuronConvertProvider with Logging {

  override def isEnabled(exec: SparkPlan): Boolean = {
    exec match {
      case _: HiveTableScanExec =>
        SparkAuronConfiguration.ENABLE_PAIMON_SCAN.get()
      case _: BatchScanExec =>
        SparkAuronConfiguration.ENABLE_PAIMON_SCAN.get()
      case _ => false
    }

  }

  override def isSupported(exec: SparkPlan): Boolean = {
    exec match {
      case e: HiveTableScanExec
          if e.relation.tableMeta.storage.serde.isDefined
            && e.relation.tableMeta.storage.serde.get.contains("Paimon") =>
        true
      case e: BatchScanExec =>
        PaimonScanSupport.isPaimonScan(e) &&
        !hasKeyGroupedPartitioning(e) && PaimonScanSupport.plan(e).nonEmpty
      case _ => false
    }
  }

  override def convert(exec: SparkPlan): SparkPlan = {
    exec match {
      case hiveExec: HiveTableScanExec => convertPaimonTableScanExec(hiveExec)
      case batchScan: BatchScanExec => convertPaimonV2BatchScanExec(batchScan)
      case _ => exec
    }
  }

  private def convertPaimonTableScanExec(exec: HiveTableScanExec): SparkPlan = {
    assert(
      PaimonUtil.isPaimonCowTable(
        PaimonUtil.loadTable(exec.relation.tableMeta.location.toString)),
      "paimon MOR/MOW mode is not supported")
    val (relation, output, requestedAttributes, partitionPruningPred) =
      (exec.relation, exec.output, exec.requestedAttributes, exec.partitionPruningPred)
    AuronLogUtils.logDebugPlanConversion(
      exec,
      Seq(
        "relation" -> relation.getClass,
        "relation.location" -> relation.tableMeta.location,
        "output" -> output,
        "requestedAttributes" -> requestedAttributes,
        "partitionPruningPred" -> partitionPruningPred))

    AuronConverters.addRenameColumnsExec(NativePaimonTableScanExec(exec))
  }

  // Native file bin packing cannot preserve the grouped partitions Spark uses for
  // storage-partitioned joins. KeyGroupedPartitioning is absent on older Spark versions.
  private def hasKeyGroupedPartitioning(exec: BatchScanExec): Boolean =
    exec.outputPartitioning.getClass.getName ==
      "org.apache.spark.sql.catalyst.plans.physical.KeyGroupedPartitioning"

  private def convertPaimonV2BatchScanExec(exec: BatchScanExec): SparkPlan = {
    val scanPlan = if (hasKeyGroupedPartitioning(exec)) None else PaimonScanSupport.plan(exec)
    scanPlan match {
      case Some(plan) =>
        AuronLogUtils.logDebugPlanConversion(
          exec,
          Seq(
            "scan" -> exec.scan.getClass,
            "output" -> exec.output,
            "fileFormat" -> plan.fileFormat,
            "numFiles" -> plan.files.size))
        AuronConverters.addRenameColumnsExec(
          NativePaimonV2TableScanExec(exec, plan, exec.runtimeFilters))
      case None => exec
    }
  }
}
