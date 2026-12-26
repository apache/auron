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

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileStatus
import org.apache.spark.sql.{AuronQueryTest, Row, SparkSession}
import org.apache.spark.sql.auron.AuronConvertStrategy
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.auron.plan.{NativeOrcScanBase, NativeOrcScanExec, NativeParquetScanBase, NativeParquetScanExec}
import org.apache.spark.sql.execution.datasources.PartitionedFile
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.{StructField, StructType}

/**
 * Custom ParquetFileFormat subclass whose class name ends with "ParquetFileFormat", mimicking
 * Delta column mapping by exposing logical names (id, name) over physical Parquet columns
 * (col_id, col_name).
 */
class ColumnMappingTestParquetFileFormat extends ParquetFileFormat {

  private val physicalToLogical = Map("col_id" -> "id", "col_name" -> "name")
  private val logicalToPhysical = physicalToLogical.map(_.swap)

  override def shortName(): String = "columnMappingTestParquet"

  override def supportBatch(sparkSession: SparkSession, dataSchema: StructType): Boolean = false

  override def inferSchema(
      sparkSession: SparkSession,
      options: Map[String, String],
      files: Seq[FileStatus]): Option[StructType] = {
    super.inferSchema(sparkSession, options, files).map { physicalSchema =>
      StructType(physicalSchema.fields.map { field =>
        StructField(
          physicalToLogical.getOrElse(field.name, field.name),
          field.dataType,
          field.nullable,
          field.metadata)
      })
    }
  }

  override def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    val mapToPhysical = (schema: StructType) =>
      StructType(schema.fields.map { field =>
        StructField(
          logicalToPhysical.getOrElse(field.name, field.name),
          field.dataType,
          field.nullable,
          field.metadata)
      })
    super.buildReaderWithPartitionValues(
      sparkSession,
      mapToPhysical(dataSchema),
      partitionSchema,
      mapToPhysical(requiredSchema),
      Nil,
      options,
      hadoopConf)
  }
}

/**
 * Custom ParquetFileFormat subclass whose class name ends with "ParquetFileFormat", mimicking
 * Delta deletion vector filtering by skipping rows with id < 5 inside the file format reader.
 */
class RowFilteringTestParquetFileFormat extends ParquetFileFormat {

  override def shortName(): String = "rowFilteringTestParquet"

  override def supportBatch(sparkSession: SparkSession, dataSchema: StructType): Boolean = false

  override def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    val baseReader = super.buildReaderWithPartitionValues(
      sparkSession,
      dataSchema,
      partitionSchema,
      requiredSchema,
      filters,
      options,
      hadoopConf)
    (file: PartitionedFile) => baseReader(file).filter(_.getInt(0) >= 5)
  }
}

/**
 * Custom OrcFileFormat subclass whose class name ends with "OrcFileFormat" and filters rows in
 * its custom reader.
 */
class RowFilteringTestOrcFileFormat extends OrcFileFormat {

  override def shortName(): String = "rowFilteringTestOrc"

  override def supportBatch(sparkSession: SparkSession, dataSchema: StructType): Boolean = false

  override def buildReaderWithPartitionValues(
      sparkSession: SparkSession,
      dataSchema: StructType,
      partitionSchema: StructType,
      requiredSchema: StructType,
      filters: Seq[Filter],
      options: Map[String, String],
      hadoopConf: Configuration): PartitionedFile => Iterator[InternalRow] = {
    val baseReader = super.buildReaderWithPartitionValues(
      sparkSession,
      dataSchema,
      partitionSchema,
      requiredSchema,
      filters,
      options,
      hadoopConf)
    (file: PartitionedFile) => baseReader(file).filter(_.getInt(0) >= 5)
  }
}

class AuronFileSourceScanConversionSuite extends AuronQueryTest with BaseAuronSQLSuite {

  test("custom ParquetFileFormat subclass with column mapping falls back to Spark") {
    // Regression test for issue 2770: non-built-in ParquetFileFormat subclasses such as Delta's
    // DeltaParquetFileFormat implement custom column mapping and must fall back to Spark so
    // results match vanilla Spark instead of reading NULLs under native Parquet scan.
    withTempPath { path =>
      withSQLConf("spark.auron.enable" -> "false") {
        spark
          .range(10)
          .selectExpr("cast(id as int) as col_id", "concat('n', id) as col_name")
          .write
          .parquet(path.getCanonicalPath)
      }

      val formatClassName = classOf[ColumnMappingTestParquetFileFormat].getName
      val df = checkSparkAnswerAndOperator(
        () => spark.read.format(formatClassName).load(path.getCanonicalPath),
        requireNative = false)
      checkAnswer(df, (0 until 10).map(i => Row(i, s"n$i")))

      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      assert(collect(plan) { case s: NativeParquetScanBase => s }.isEmpty, plan.toString)
      val scan = collectFirst(plan) { case s: FileSourceScanExec => s }
      assert(scan.isDefined, plan.toString)
      val reason = scan.get.getTagValue(AuronConvertStrategy.neverConvertReasonTag).getOrElse("")
      assert(reason.contains(formatClassName), s"Unexpected fallback reason: $reason")
    }
  }

  test("custom ParquetFileFormat subclass with row filtering falls back to Spark") {
    // Regression test for issue 2770: non-built-in ParquetFileFormat subclasses such as Delta's
    // DeltaParquetFileFormat apply reader-level filtering (e.g. deletion vectors) and must fall
    // back to Spark so results match vanilla Spark (rows with id >= 5).
    withTempPath { path =>
      withSQLConf("spark.auron.enable" -> "false") {
        spark
          .range(10)
          .selectExpr("cast(id as int) as id", "concat('n', id) as name")
          .write
          .parquet(path.getCanonicalPath)
      }

      val formatClassName = classOf[RowFilteringTestParquetFileFormat].getName
      val df = checkSparkAnswerAndOperator(
        () => spark.read.format(formatClassName).load(path.getCanonicalPath),
        requireNative = false)
      checkAnswer(df, (5 until 10).map(i => Row(i, s"n$i")))

      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      assert(collect(plan) { case s: NativeParquetScanBase => s }.isEmpty, plan.toString)
      val scan = collectFirst(plan) { case s: FileSourceScanExec => s }
      assert(scan.isDefined, plan.toString)
      val reason = scan.get.getTagValue(AuronConvertStrategy.neverConvertReasonTag).getOrElse("")
      assert(reason.contains(formatClassName), s"Unexpected fallback reason: $reason")
    }
  }

  test("custom OrcFileFormat subclass falls back to Spark") {
    // Regression test for issue 2770: non-built-in OrcFileFormat subclasses must also fall back
    // to Spark rather than matching endsWith("OrcFileFormat"), preserving vanilla Spark results
    // (rows with id >= 5).
    withTempPath { path =>
      withSQLConf("spark.auron.enable" -> "false") {
        spark
          .range(10)
          .selectExpr("cast(id as int) as id", "concat('n', id) as name")
          .write
          .orc(path.getCanonicalPath)
      }

      val formatClassName = classOf[RowFilteringTestOrcFileFormat].getName
      val df = checkSparkAnswerAndOperator(
        () => spark.read.format(formatClassName).load(path.getCanonicalPath),
        requireNative = false)
      checkAnswer(df, (5 until 10).map(i => Row(i, s"n$i")))

      val plan = stripAQEPlan(df.queryExecution.executedPlan)
      assert(collect(plan) { case s: NativeOrcScanBase => s }.isEmpty, plan.toString)
      val scan = collectFirst(plan) { case s: FileSourceScanExec => s }
      assert(scan.isDefined, plan.toString)
      val reason = scan.get.getTagValue(AuronConvertStrategy.neverConvertReasonTag).getOrElse("")
      assert(reason.contains(formatClassName), s"Unexpected fallback reason: $reason")
    }
  }

  test("built-in Spark Parquet and ORC file formats still convert to native scans") {
    // Verifies exact file-format matching preserves native scan conversion for Spark's built-in
    // ParquetFileFormat, native OrcFileFormat, and Hive OrcFileFormat.
    withTempPath { parquetPath =>
      withTempPath { orcPath =>
        withSQLConf("spark.auron.enable" -> "false") {
          spark.range(3).write.parquet(parquetPath.getCanonicalPath)
          spark.range(3).write.orc(orcPath.getCanonicalPath)
        }

        withSQLConf(
          "spark.sql.adaptive.enabled" -> "false",
          "spark.sql.sources.useV1SourceList" -> "orc,parquet") {
          val parquetPlan =
            spark.read.parquet(parquetPath.getCanonicalPath).queryExecution.executedPlan
          val nativeParquet = collectFirst(parquetPlan) { case s: NativeParquetScanExec => s }
          assert(nativeParquet.isDefined, parquetPlan.toString)
          assert(
            nativeParquet.get.basedFileScan.relation.fileFormat.getClass.getName ==
              "org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat")

          withSQLConf("spark.sql.orc.impl" -> "native") {
            val nativeOrcPlan =
              spark.read.orc(orcPath.getCanonicalPath).queryExecution.executedPlan
            val nativeOrc = collectFirst(nativeOrcPlan) { case s: NativeOrcScanExec => s }
            assert(nativeOrc.isDefined, nativeOrcPlan.toString)
            assert(
              nativeOrc.get.basedFileScan.relation.fileFormat.getClass.getName ==
                "org.apache.spark.sql.execution.datasources.orc.OrcFileFormat")
          }

          withSQLConf("spark.sql.orc.impl" -> "hive") {
            val hiveOrcPlan =
              spark.read
                .schema("id LONG")
                .orc(orcPath.getCanonicalPath)
                .queryExecution
                .executedPlan
            val hiveOrc = collectFirst(hiveOrcPlan) { case s: NativeOrcScanExec => s }
            assert(hiveOrc.isDefined, hiveOrcPlan.toString)
            assert(
              hiveOrc.get.basedFileScan.relation.fileFormat.getClass.getName ==
                "org.apache.spark.sql.hive.orc.OrcFileFormat")
          }
        }
      }
    }
  }
}
