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
package org.apache.spark.sql.execution.auron.plan

import scala.collection.mutable

import org.apache.spark.OneToOneDependency
import org.apache.spark.Partition
import org.apache.spark.sql.auron.NativeHelper
import org.apache.spark.sql.auron.NativePartition
import org.apache.spark.sql.auron.NativeRDD
import org.apache.spark.sql.auron.NativeSupports
import org.apache.spark.sql.auron.Shims
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.physical.{SinglePartition, UnknownPartitioning}
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}

import org.apache.auron.metric.SparkMetricNode
import org.apache.auron.protobuf.{LimitExecNode, PhysicalPlanNode}

abstract class NativeCollectLimitBase(limit: Int, offset: Int, override val child: SparkPlan)
    extends UnaryExecNode
    with NativeSupports {
  override def output: Seq[Attribute] = child.output

  /** Mirrors SizeInBytesOnlyStatsPlanVisitor.visitGlobalLimit: bound the output by the limit. */
  override def runtimeSize: Option[BigInt] =
    NativeSupports.limitRuntimeSize(limit, output, child)

  override lazy val metrics: Map[String, SQLMetric] =
    (mutable.LinkedHashMap[String, SQLMetric]() ++
      Map(
        "dataSize" -> SQLMetrics.createSizeMetric(sparkContext, "data size"),
        "numPartitions" -> SQLMetrics.createMetric(sparkContext, "number of partitions"))).toMap

  override def executeCollect(): Array[InternalRow] = {
    val partial = Shims.get.createNativeLocalLimitExec(limit, child)
    val rows = partial.executeTake(limit)
    if (offset > 0) rows.drop(offset) else rows
  }

  override def doExecuteNative(): NativeRDD = {
    val singlePartitionInput =
      if (!child.outputPartitioning.isInstanceOf[UnknownPartitioning]
        && child.outputPartitioning.numPartitions <= 1) {
        child
      } else {
        val partial = Shims.get.createNativeLocalLimitExec(limit, child)
        Shims.get.createNativeShuffleExchangeExec(SinglePartition, partial)
      }
    val singlePartitionRDD = NativeHelper.executeNative(singlePartitionInput)
    val nativePartitions = singlePartitionRDD.partitions.map { p =>
      NativePartition[Partition](p.index, p)
    }

    new NativeRDD(
      sparkContext,
      SparkMetricNode(metrics, singlePartitionRDD.metrics :: Nil),
      rddPartitions = nativePartitions.toArray,
      singlePartitionRDD.partitioner,
      new OneToOneDependency(singlePartitionRDD) :: Nil,
      rddShuffleReadFull = false,
      (partition, taskContext) => {
        val inputPartition = NativePartition.unwrap(partition)
        val nativeLimitExec = LimitExecNode
          .newBuilder()
          .setInput(singlePartitionRDD.nativePlan(inputPartition, taskContext))
          .setLimit(limit)
          .setOffset(offset)
          .build()
        PhysicalPlanNode.newBuilder().setLimit(nativeLimitExec).build()
      },
      friendlyName = "NativeRDD.CollectLimit")
  }

  override val nodeName: String = "NativeCollectLimit"
}
