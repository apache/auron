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

import java.lang.reflect.InvocationTargetException

import scala.util.control.NonFatal

import org.apache.commons.lang3.reflect.MethodUtils
import org.apache.spark.internal.Logging
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

private[auron] object RuntimeFilteredPartitions extends Logging {
  def read(exec: BatchScanExec): Option[Seq[InputPartition]] = {
    if (exec.runtimeFilters.isEmpty) {
      return None
    }

    exec.prepare()
    val partitions =
      try {
        MethodUtils.invokeMethod(exec, true, "waitForSubqueries")
        MethodUtils.invokeMethod(exec, true, "filteredPartitions")
      } catch {
        case e: InvocationTargetException if e.getCause != null => throw e.getCause
        case e: InvocationTargetException => throw e
        case NonFatal(e) =>
          logDebug(s"Unable to read runtime-filtered partitions for ${exec.nodeName}.", e)
          return None
      }
    flatten(partitions)
  }

  // File scans that bin-pack independently only use the nonempty slots from Spark's groups.
  // Fall back to the static plan when an unknown shape prevents us from reading all the slots.
  private def flatten(partitions: Any): Option[Seq[InputPartition]] = partitions match {
    case partition: InputPartition => Some(Seq(partition))
    case Some(value) => flatten(value)
    case None => Some(Seq.empty)
    case groups: scala.collection.Seq[_] =>
      val slots = groups.map(flatten)
      if (slots.forall(_.isDefined)) Some(slots.flatten.flatten.toSeq) else None
    case _ => None
  }
}
