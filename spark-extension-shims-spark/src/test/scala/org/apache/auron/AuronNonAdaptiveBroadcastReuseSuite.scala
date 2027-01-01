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
package org.apache.auron

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.auron.Shims
import org.apache.spark.sql.auron.join.JoinBuildSides.JoinBuildLeft
import org.apache.spark.sql.catalyst.expressions.DynamicPruningExpression
import org.apache.spark.sql.execution.{FileSourceScanExec, InSubqueryExec, SparkPlan, SubqueryBroadcastExec}
import org.apache.spark.sql.execution.auron.plan.NativeBroadcastExchangeBase
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.execution.joins.auron.plan.NativeBroadcastJoinExec

class AuronNonAdaptiveBroadcastReuseSuite extends QueryTest with BaseAuronSQLSuite {
  test("non-adaptive DPP reuses only the matching join broadcast") {
    withTable("dpp_fact", "dpp_dim") {
      sql("CREATE TABLE dpp_fact (id INT, p INT) USING parquet PARTITIONED BY (p)")
      sql("INSERT INTO dpp_fact VALUES (11, 1), (22, 2), (33, 3)")
      sql("CREATE TABLE dpp_dim (k INT, p INT) USING parquet")
      sql("INSERT INTO dpp_dim VALUES (1, 2), (2, 9), (3, 1), (4, 22)")

      withSQLConf(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.exchange.reuse" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true",
        "spark.auron.enable.scan.parquet" -> "false") {
        // The second broadcast scans the same table but builds a different set of keys.
        val query = sql("""
               |SELECT /*+ BROADCAST(d, other) */ f.id
               |FROM dpp_fact f JOIN dpp_dim d ON f.p = d.p
               |JOIN dpp_dim other ON f.id = other.p AND other.k = 4
               |WHERE d.k = 1
               |""".stripMargin)
        assert(query.collect().toSeq == Seq(Row(22)))
        val plan = query.queryExecution.executedPlan
        val fact = plan.collectFirst {
          case scan: FileSourceScanExec if scan.output.exists(_.name == "id") => scan
        }.get
        val pruning = fact.partitionFilters
          .collect { case DynamicPruningExpression(in: InSubqueryExec) =>
            in.plan
          }
          .collect { case subquery: SubqueryBroadcastExec => subquery.child }
        assert(pruning.size == 1, plan.toString)
        assert(fact.metrics("numFiles").value == 1L, plan.toString)
        val partitionKey = fact.output.find(_.name == "p").get
        val joins = plan.collect {
          case join: BroadcastHashJoinExec =>
            if (Shims.get.getJoinBuildSide(join) == JoinBuildLeft) (join.rightKeys, join.left)
            else (join.leftKeys, join.right)
          case join: NativeBroadcastJoinExec =>
            if (join.broadcastSide == JoinBuildLeft) (join.rightKeys, join.left)
            else (join.leftKeys, join.right)
        }
        val (partitionJoins, otherJoins) = joins.partition { case (probeKeys, _) =>
          probeKeys.exists(_.references.exists(_.exprId == partitionKey.exprId))
        }
        assert(partitionJoins.size == 1 && otherJoins.size == 1, plan.toString)

        def broadcast(plan: SparkPlan): NativeBroadcastExchangeBase =
          plan
            .collectFirst {
              case native: NativeBroadcastExchangeBase => native
              case reused: ReusedExchangeExec
                  if reused.child.isInstanceOf[NativeBroadcastExchangeBase] =>
                reused.child.asInstanceOf[NativeBroadcastExchangeBase]
            }
            .getOrElse(fail(s"Expected a native broadcast in $plan"))

        val partitionBroadcast = broadcast(partitionJoins.head._2)
        val otherBroadcast = broadcast(otherJoins.head._2)
        assert(broadcast(pruning.head) eq partitionBroadcast, plan.toString)
        assert(otherBroadcast.canonicalized != partitionBroadcast.canonicalized, plan.toString)
      }
    }
  }
}
