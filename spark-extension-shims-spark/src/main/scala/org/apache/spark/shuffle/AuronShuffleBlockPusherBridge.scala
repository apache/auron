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
package org.apache.spark.shuffle

// no imports besides the annotation: the object body is macro-emptied on
// Spark 3.0/3.1, so any import only used by the body becomes an
// unused-import error there - the signature uses fully-qualified names
import org.apache.auron.sparkverEnableMembers

// push-based shuffle (SPARK-32923) only exists on Spark 3.2+; on older shims
// the object shell stays with an empty body (a top-level object cannot be
// macro-expanded away entirely)
@sparkverEnableMembers("3.2 / 3.3 / 3.4 / 3.5 / 4.0 / 4.1 / 4.2 / 4.3")
private[spark] object AuronShuffleBlockPusherBridge {

  /**
   * Bridges Auron's native shuffle write path to Spark's push-based shuffle (SPARK-32923) block
   * push mechanism, mirroring what the built-in [[ShuffleWriteProcessor#write]] does for the
   * regular (non-native) shuffle write path.
   */
  def initiateBlockPush(
      conf: org.apache.spark.SparkConf,
      dataFile: java.io.File,
      partitionLengths: Array[Long],
      dep: org.apache.spark.ShuffleDependency[_, _, _],
      mapIndex: Int): Unit = {
    new ShuffleBlockPusher(conf).initiateBlockPush(dataFile, partitionLengths, dep, mapIndex)
  }
}
