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
package org.apache.auron.iceberg

import java.util.{Locale, UUID}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.commons.lang3.reflect.FieldUtils
import org.apache.hadoop.fs.Path
import org.apache.iceberg.{AddedRowsScanTask, BaseScanTaskGroup, ChangelogScanTask, DataFiles, DeletedDataFileScanTask, FileFormat, FileMetadata, FileScanTask, MetadataColumns, PartitionData, ScanTask, Table, TableProperties}
import org.apache.iceberg.data.{GenericAppenderFactory, GenericRecord, Record}
import org.apache.iceberg.deletes.PositionDelete
import org.apache.iceberg.mapping.{MappingUtil, NameMappingParser}
import org.apache.iceberg.spark.Spark3Util
import org.apache.iceberg.spark.source.CountingSparkBatchQueryScan
import org.apache.parquet.column.ParquetProperties.WriterVersion
import org.apache.parquet.example.data.simple.SimpleGroupFactory
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.MessageTypeParser
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.auron.{AuronColumnarOverrides, AuronConvertStrategy, AuronPlanDiagnostics}
import org.apache.spark.sql.auron.iceberg.{IcebergConvertProvider, IcebergScanSupport}
import org.apache.spark.sql.catalyst.CatalystTypeConverters
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Attribute, Cast, EqualTo, Expression, GreaterThan, In, InSet, IsNotNull, Literal, Not, Or, Rand}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.execution.{FilterExec, FormattedMode, ProjectExec, SparkPlan}
import org.apache.spark.sql.execution.ExplainUtils.collectFirst
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.auron.plan.NativeIcebergTableScanExec
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.ui.SparkListenerDriverAccumUpdates
import org.apache.spark.sql.types.{DecimalType, DoubleType, FloatType, IntegerType, LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

class AuronIcebergIntegrationSuite
    extends org.apache.spark.sql.QueryTest
    with BaseAuronIcebergSuite {

  private val mappingProperty = TableProperties.DEFAULT_NAME_MAPPING
  private val nameMappingFallbackReason =
    "Iceberg name mapping (schema.name-mapping.default) is not supported by native scans."
  private val deleteFilesFallbackReason =
    "Iceberg delete files are not supported by native scans."
  private val mixedFormatsFallbackReason =
    "Mixed Iceberg data file formats are not supported by native scans: ORC, PARQUET."

  test("imported parquet without field IDs remains readable with name mapping") {
    withImportedParquet("local.db.t_mapping_import") { _ =>
      checkNameMappingFallback(
        "select id, value from local.db.t_mapping_import",
        Seq(Row(1, "old")))
      checkNameMappingFallback(
        "select id from local.db.t_mapping_import where value = 'old'",
        Seq(Row(1)))
    }
  }

  for (changelog <- Seq(false, true)) {
    test(s"imported parquet name mapping preserves renamed aliases: changelog=$changelog") {
      val tableName = s"local.db.t_mapping_rename_$changelog"
      withImportedParquet(tableName) { table =>
        val fieldId = table.schema().findField("value").fieldId()
        sql(s"alter table $tableName rename column value to renamed")
        table.refresh()
        val mapping = NameMappingParser.fromJson(table.properties().get(mappingProperty))
        assert(mapping.find("value").id().intValue() == fieldId)
        assert(mapping.find("renamed").id().intValue() == fieldId)
        sql(s"insert into $tableName values (2, 'new')")

        val source = if (changelog) s"$tableName.changes" else tableName
        val scan = sql(s"select id, renamed from $source").queryExecution.sparkPlan.collectFirst {
          case scan: BatchScanExec => scan
        }.get
        assert(IcebergScanSupport.plan(scan).isEmpty)
        val copied = IcebergScanSupport.withRuntimeFilters(scan, Seq(Literal(true)))
        assert(copied.runtimeFilters.nonEmpty)
        assert(IcebergScanSupport.plan(copied, useRuntimeFilters = true).isEmpty)
        assert(IcebergScanSupport.fallbackReason(copied).contains(nameMappingFallbackReason))

        checkNameMappingFallback(
          s"select id, renamed from $source",
          Seq(Row(1, "old"), Row(2, "new")))
        checkNameMappingFallback(s"select id from $source where renamed = 'old'", Seq(Row(1)))
        checkNameMappingFallback(s"select id from $source where renamed is null", Seq.empty)
        if (changelog) {
          checkNameMappingFallback(
            s"select id, _change_type from $source",
            Seq(Row(1, "INSERT"), Row(2, "INSERT")))
        }
      }
    }

    test(s"imported parquet name mapping isolates a re-added column: changelog=$changelog") {
      val tableName = s"local.db.t_mapping_drop_add_$changelog"
      withImportedParquet(tableName) { table =>
        val idFieldId = table.schema().findField("id").fieldId()
        val oldFieldId = table.schema().findField("value").fieldId()
        sql(s"alter table $tableName drop column value")
        sql(s"alter table $tableName add column value string")
        table.refresh()
        val newFieldId = table.schema().findField("value").fieldId()
        assert(newFieldId != oldFieldId)
        // Schema updates reassign names; keep the imported name owned by the dropped field.
        table
          .updateProperties()
          .set(
            mappingProperty,
            s"""[{"field-id":$idFieldId,"names":["id"]},
             |{"field-id":$oldFieldId,"names":["value"]},
             |{"field-id":$newFieldId,"names":[]}]""".stripMargin)
          .commit()
        spark.catalog.refreshTable(tableName)
        table.refresh()
        val mapping = NameMappingParser.fromJson(table.properties().get(mappingProperty))
        assert(mapping.find("value").id().intValue() == oldFieldId)
        assert(mapping.find(newFieldId).names().isEmpty)
        sql(s"insert into $tableName values (2, 'new')")

        val source = if (changelog) s"$tableName.changes" else tableName
        checkNameMappingFallback(
          s"select id, value from $source",
          Seq(Row(1, null), Row(2, "new")))
        checkNameMappingFallback(s"select value from $source", Seq(Row(null), Row("new")))
        checkNameMappingFallback(s"select id from $source where value is null", Seq(Row(1)))
        checkNameMappingFallback(s"select id from $source where value = 'old'", Seq.empty)
        checkNameMappingFallback(s"select id from $source where value = 'new'", Seq(Row(2)))
      }
    }
  }

  test("imported parquet name mapping preserves aliases in full-data-file delete changelog") {
    val tableName = "local.db.t_mapping_delete_changes"
    withImportedParquet(tableName) { _ =>
      sql(s"alter table $tableName rename column value to renamed")
      sql(s"insert into $tableName values (2, 'new')")
      sql(s"delete from $tableName")

      val query = s"select id, renamed, _change_type from $tableName.changes"
      val tasks = changelogScanTasks(query)
      assert(tasks.exists(_.isInstanceOf[AddedRowsScanTask]))
      assert(tasks.count(_.isInstanceOf[DeletedDataFileScanTask]) == 2)
      checkNameMappingFallback(
        query,
        Seq(
          Row(1, "old", "INSERT"),
          Row(2, "new", "INSERT"),
          Row(1, "old", "DELETE"),
          Row(2, "new", "DELETE")))
      checkNameMappingFallback(
        s"select id from $tableName.changes where renamed = 'old'",
        Seq(Row(1), Row(1)))
    }
  }

  test("field-ID parquet stays native without name mapping and falls back when it is set") {
    val tableName = "local.db.t_mapping_field_ids"
    withTable(tableName) {
      sql(s"create table $tableName (id int, value string) using iceberg")
      sql(s"insert into $tableName values (1, 'native')")
      val table = Spark3Util.loadIcebergTable(spark, tableName)
      assert(!table.properties().containsKey(mappingProperty))
      val df = sql(s"select id, value from $tableName")
      checkAnswer(df, Seq(Row(1, "native")))
      assert(df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))

      table
        .updateProperties()
        .set(mappingProperty, NameMappingParser.toJson(MappingUtil.create(table.schema())))
        .commit()
      spark.catalog.refreshTable(tableName)
      checkNameMappingFallback(s"select id, value from $tableName", Seq(Row(1, "native")))
    }
  }

  test("iceberg native scan with auron.enable.iceberg.scan=false") {
    withTable("local.db.t2") {
      withSQLConf("spark.auron.enabled" -> "true", "spark.auron.enable.iceberg.scan" -> "false") {
        sql("create table local.db.t2 using iceberg as select 1 as id, 'a' as v")
        val df = sql("select * from local.db.t2")
        df.collect()
        val neverConvertReasonTag: TreeNodeTag[String] = TreeNodeTag("auron.never.convert.reason")
        assert(collectFirst(df.queryExecution.executedPlan) { case batchScanExec: BatchScanExec =>
          batchScanExec.getTagValue(neverConvertReasonTag)
        }.get.get.equals("Conversion disabled: auron.enable.iceberg.scan=false."))
      }
    }
  }

  test(
    "iceberg scan falls back when reading unsupported metadata columns and check never convert reason") {
    withTable("local.db.t4_pos") {
      sql("create table local.db.t4_pos using iceberg as select 1 as id, 'a' as v")
      withSQLConf("spark.auron.enabled" -> "true", "spark.auron.enable.iceberg.scan" -> "true") {
        val df = sql("select _pos from local.db.t4_pos")
        df.collect()
        val neverConvertReasonTag: TreeNodeTag[String] = TreeNodeTag("auron.never.convert.reason")
        assert(collectFirst(df.queryExecution.executedPlan) { case batchScanExec: BatchScanExec =>
          batchScanExec.getTagValue(neverConvertReasonTag)
        }.get.get.equals("Has per-row materialization (for example _pos)."))
      }
    }
  }

  test("test iceberg integrate ") {
    withTable("local.db.t1") {
      sql(
        "create table local.db.t1 using iceberg PARTITIONED BY (part) as select 1 as c1, 2 as c2, 'test test' as part")
      val df = sql("select * from local.db.t1")
      checkAnswer(df, Seq(Row(1, 2, "test test")))
    }
  }

  test("iceberg native scan is applied for simple COW table") {
    withTable("local.db.t2") {
      sql("create table local.db.t2 using iceberg as select 1 as id, 'a' as v")
      val df = sql("select * from local.db.t2")
      df.collect()
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg native scan exposes file scan driver metrics") {
    withTable("local.db.t_metrics") {
      sql("create table local.db.t_metrics using iceberg as select 1 as id, 'a' as v")
      withSQLConf("spark.sql.adaptive.enabled" -> "false") {
        checkNativeScanMetrics(sql("select * from local.db.t_metrics"), Seq(Row(1, "a")), 1L, 1L)
      }
    }
  }

  test("iceberg snapshot scan metrics count distinct data files across ranges") {
    withTable("local.db.t_metrics_ranges", "local.db.t_metrics_dim") {
      sql("""CREATE TABLE local.db.t_metrics_ranges (id INT, p INT)
          |USING iceberg PARTITIONED BY (p)
          |TBLPROPERTIES ('read.split.target-size' = '1024', 'read.split.open-file-cost' = '0')
          |""".stripMargin)
      val table = Spark3Util.loadIcebergTable(spark, "local.db.t_metrics_ranges")
      val rowsPerFile = 1000
      val parquetSchema =
        MessageTypeParser.parseMessageType("message metrics { required int32 id = 1; }")
      val groups = new SimpleGroupFactory(parquetSchema)

      withSQLConf(
        "spark.sql.adaptive.enabled" -> "false",
        "spark.sql.files.openCostInBytes" -> "0",
        "spark.sql.files.minPartitionNum" -> "1") {
        Seq(1, 2).foreach { fileCount =>
          val path =
            new Path(table.locationProvider().newDataLocation(s"metrics-$fileCount/data.parquet"))
          val writer = ExampleParquetWriter
            .builder(path)
            .withConf(spark.sessionState.newHadoopConf())
            .withType(parquetSchema)
            .withDictionaryEncoding(false)
            .withRowGroupSize(1024L)
            .withMinRowCountForPageSizeCheck(100)
            .withMaxRowCountForPageSizeCheck(100)
            .build()
          try {
            (0 until rowsPerFile).foreach { index =>
              writer.write(groups.newGroup().append("id", (fileCount - 1) * rowsPerFile + index))
            }
          } finally {
            writer.close()
          }
          val reader = ParquetFileReader.open(
            HadoopInputFile.fromPath(path, spark.sessionState.newHadoopConf()))
          val blocks =
            try reader.getFooter.getBlocks.asScala.toSeq
            finally reader.close()
          assert(blocks.size > 1)
          val partition = new PartitionData(table.spec().partitionType())
          partition.set(0, Int.box(fileCount))
          val dataFile = DataFiles
            .builder(table.spec())
            .withInputFile(table.io().newInputFile(path.toString))
            .withPartition(partition)
            .withRecordCount(rowsPerFile)
            .withSplitOffsets(blocks.map(block => Long.box(block.getStartingPos)).asJava)
            .build()
          table.newAppend().appendFile(dataFile).commit()

          val query = "SELECT id, p FROM local.db.t_metrics_ranges"
          val expected =
            (0 until fileCount * rowsPerFile).map(id => Row(id, id / rowsPerFile + 1))
          withSQLConf("spark.auron.enabled" -> "false") {
            checkAnswer(sql(query), expected)
          }
          Seq("1", "1048576").foreach { maxPartitionBytes =>
            withSQLConf("spark.sql.files.maxPartitionBytes" -> maxPartitionBytes) {
              val df = sql(query)
              val scanTasks = executedNativeIcebergTableScanExec(df).staticPlan.scanTasks
              val tasksByFile = scanTasks.groupBy(_.location)
              assert(tasksByFile.size == fileCount)
              assert(tasksByFile.values.forall(_.size > 1))
              val expectedPartitions = if (maxPartitionBytes == "1") scanTasks.size else 1
              checkNativeScanMetrics(df, expected, fileCount, expectedPartitions)
            }
          }
        }

        checkNativeScanMetrics(
          sql("SELECT id, p FROM local.db.t_metrics_ranges WHERE p = 9"),
          Seq.empty,
          0L,
          0L)

        sql("CREATE TABLE local.db.t_metrics_dim USING iceberg AS SELECT 1 AS id, 2 AS p")
        withSQLConf(
          "spark.sql.files.maxPartitionBytes" -> "1048576",
          "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
          "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true",
          "spark.sql.autoBroadcastJoinThreshold" -> "1024") {
          val df = sql("""SELECT /*+ BROADCAST(d) */ f.id, f.p
              |FROM local.db.t_metrics_ranges f JOIN local.db.t_metrics_dim d ON f.p = d.p
              |WHERE d.id = 1
              |""".stripMargin)
          val scan = executedNativeIcebergTableScanExec(df, "t_metrics_ranges")
          assert(scan.runtimeFilters.nonEmpty)
          assert(scan.staticPlan.scanTasks.map(_.location).distinct.size == 2)
          checkNativeScanMetrics(
            df,
            (rowsPerFile until 2 * rowsPerFile).map(id => Row(id, 2)),
            1L,
            1L,
            "t_metrics_ranges")
        }

        sql("DELETE FROM local.db.t_metrics_ranges WHERE p = 1")
        val changesQuery = "SELECT id, p, _change_type FROM local.db.t_metrics_ranges.changes"
        val expectedChanges =
          (0 until 2 * rowsPerFile).map(id => Row(id, id / rowsPerFile + 1, "INSERT")) ++
            (0 until rowsPerFile).map(id => Row(id, 1, "DELETE"))
        withSQLConf("spark.auron.enabled" -> "false") {
          checkAnswer(sql(changesQuery), expectedChanges)
        }
        val changes = sql(changesQuery)
        val changelogScan = executedNativeIcebergTableScanExec(changes)
        val changelogTasks = changelogScan.staticPlan.scanTasks
        assert(changelogTasks.size > changelogTasks.map(_.location).distinct.size)
        checkNativeScanMetrics(changes, expectedChanges, changelogTasks.size, 1L)
      }
    }
  }

  test("iceberg native scan is applied for empty COW table") {
    withTable("local.db.t_empty") {
      sql("""
            |create table local.db.t_empty (id int, v string)
            |using iceberg
            |tblproperties (
            |  'format-version' = '2'
            |)
            |""".stripMargin)
      val df = sql("select * from local.db.t_empty")
      checkAnswer(df, Seq.empty)
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg native scan is applied for projection on COW table") {
    withTable("local.db.t3") {
      sql("create table local.db.t3 using iceberg as select 1 as id, 'a' as v")
      val df = sql("select id from local.db.t3")
      checkAnswer(df, Seq(Row(1)))
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
    }
  }

  Seq("parquet", "orc").foreach { format =>
    test(s"iceberg native scan fills omitted identity partition columns: $format") {
      withTable("local.db.t_identity") {
        sql("""CREATE TABLE local.db.t_identity (id INT, p STRING, d DATE, amount DECIMAL(8, 2))
            |USING iceberg PARTITIONED BY (amount, p, d)""".stripMargin)
        val table = Spark3Util.loadIcebergTable(spark, "local.db.t_identity")
        val dataSchema = table.schema().select("id")
        val append = table.newAppend()
        Seq("east", "west", null).zipWithIndex.foreach { case (value, index) =>
          val partition = new PartitionData(table.spec().partitionType())
          partition.set(0, if (value == null) null else new java.math.BigDecimal("12.34"))
          partition.set(1, value)
          partition.set(2, if (value == null) null else Int.box(20000 + index))
          val path = table.locationProvider().newDataLocation(s"identity-$index.$format")
          val output = table.encryption().encrypt(table.io().newOutputFile(path))
          val writer = new GenericAppenderFactory(dataSchema, table.spec())
            .newDataWriter(output, FileFormat.fromString(format), partition)
          val record = GenericRecord.create(dataSchema)
          record.setField("id", Int.box(index))
          try {
            writer.write(record)
          } finally {
            writer.close()
          }
          append.appendFile(writer.toDataFile())
        }
        append.commit()

        val df = checkSparkAnswerAndOperator("SELECT p, id FROM local.db.t_identity")
        checkAnswer(df, Seq(Row("east", 0), Row("west", 1), Row(null, 2)))
        checkSparkAnswerAndOperator("SELECT p FROM local.db.t_identity WHERE p = 'east'")
        checkSparkAnswerAndOperator("SELECT p FROM local.db.t_identity WHERE p IS NULL")
        checkSparkAnswerAndOperator("SELECT amount, d, p FROM local.db.t_identity")
        checkSparkAnswerAndOperator("SELECT id, p, _file, _spec_id FROM local.db.t_identity")
        checkSparkAnswerAndOperator(
          "SELECT id, p, d, amount, _change_type FROM local.db.t_identity.changes")

      }
    }
  }

  test("iceberg native scan is applied for partitioned COW table with filter") {
    withTable("local.db.t_partition") {
      sql("""
            |create table local.db.t_partition (id int, v string, p string)
            |using iceberg
            |partitioned by (p)
            |""".stripMargin)
      sql("insert into local.db.t_partition values (1, 'a', 'p1'), (2, 'b', 'p2')")
      val df = sql("select * from local.db.t_partition where p = 'p1'")
      checkAnswer(df, Seq(Row(1, "a", "p1")))
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg native scan preserves dynamic pruning runtime filters") {
    withTable("local.db.t_dpp_fact", "local.db.t_dpp_dim") {
      sql("""
            |create table local.db.t_dpp_fact (id int, v string, p int)
            |using iceberg
            |partitioned by (p)
            |""".stripMargin)
      sql("insert into local.db.t_dpp_fact values (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)")
      sql("create table local.db.t_dpp_dim using iceberg as select 1 as id, 2 as p")

      withSQLConf(
        "spark.auron.enabled" -> "true",
        "spark.auron.enable.iceberg.scan" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "1024") {
        val df = sql("""
            |select /*+ BROADCAST(d) */ f.id, f.v, f.p
            |from local.db.t_dpp_fact f
            |join local.db.t_dpp_dim d
            |on f.p = d.p
            |where d.id = 1
            |""".stripMargin)

        checkNativeDppScan(df, Seq(Row(2, "b", 2)), "t_dpp_fact", 1L, 1L)
      }
    }
  }

  test("iceberg native scan handles dynamic pruning to empty partitions") {
    withTable("local.db.t_dpp_empty_fact", "local.db.t_dpp_empty_dim") {
      sql("""
            |create table local.db.t_dpp_empty_fact (id int, v string, p int)
            |using iceberg
            |partitioned by (p)
            |""".stripMargin)
      sql("""
            |insert into local.db.t_dpp_empty_fact
            |values (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)
            |""".stripMargin)
      sql("create table local.db.t_dpp_empty_dim using iceberg as select 1 as id, 9 as p")

      withSQLConf(
        "spark.auron.enabled" -> "true",
        "spark.auron.enable.iceberg.scan" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "1024") {
        val df = sql("""
            |select /*+ BROADCAST(d) */ f.id, f.v, f.p
            |from local.db.t_dpp_empty_fact f
            |join local.db.t_dpp_empty_dim d
            |on f.p = d.p
            |where d.id = 1
            |""".stripMargin)

        checkNativeDppScan(df, Seq.empty[Row], "t_dpp_empty_fact", 0L, 0L)
      }
    }
  }

  test("iceberg native scan is applied for ORC COW table") {
    withTable("local.db.t_orc") {
      sql("""
            |create table local.db.t_orc (id int, v string)
            |using iceberg
            |tblproperties ('write.format.default' = 'orc')
            |""".stripMargin)
      sql("insert into local.db.t_orc values (1, 'a'), (2, 'b')")
      val df = sql("select * from local.db.t_orc")
      checkAnswer(df, Seq(Row(1, "a"), Row(2, "b")))
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg native ORC scan applies dynamic pruning runtime filters") {
    withTable("local.db.t_orc_dpp_fact", "local.db.t_orc_dpp_dim") {
      sql("""
            |create table local.db.t_orc_dpp_fact (id int, v string, p int)
            |using iceberg
            |partitioned by (p)
            |tblproperties ('write.format.default' = 'orc')
            |""".stripMargin)
      sql("""
            |insert into local.db.t_orc_dpp_fact
            |values (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)
            |""".stripMargin)
      sql("create table local.db.t_orc_dpp_dim using iceberg as select 1 as id, 2 as p")

      withSQLConf(
        "spark.auron.enabled" -> "true",
        "spark.auron.enable.iceberg.scan" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
        "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true",
        "spark.sql.autoBroadcastJoinThreshold" -> "1024") {
        val df = sql("""
            |select /*+ BROADCAST(d) */ f.id, f.v, f.p
            |from local.db.t_orc_dpp_fact f
            |join local.db.t_orc_dpp_dim d
            |on f.p = d.p
            |where d.id = 1
            |""".stripMargin)

        checkNativeDppScan(df, Seq(Row(2, "b", 2)), "t_orc_dpp_fact", 1L, 1L)
      }
    }
  }

  test("iceberg native parquet scan reads top-level renamed columns by field id") {
    withTable("local.db.t_rename") {
      sql("create table local.db.t_rename (id int, old_name string) using iceberg")
      sql("insert into local.db.t_rename values (1, 'before')")
      sql("alter table local.db.t_rename rename column old_name to new_name")
      sql("insert into local.db.t_rename values (2, 'after')")

      val df = sql("select id, new_name from local.db.t_rename")
      checkAnswer(df, Seq(Row(1, "before"), Row(2, "after")))
      assert(df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))
      for (pageFiltering <- Seq("false", "true")) {
        withSQLConf("spark.auron.parquet.enable.pageFiltering" -> pageFiltering) {
          checkSparkAnswerAndOperator(
            "select id from local.db.t_rename where new_name = 'before'")
        }
      }
    }
  }

  test("iceberg native parquet scan does not reuse a dropped field id for an added column") {
    withTable("local.db.t_drop_add") {
      sql("create table local.db.t_drop_add (id int, value string) using iceberg")
      sql("insert into local.db.t_drop_add values (1, 'old')")
      sql("alter table local.db.t_drop_add drop column value")
      sql("alter table local.db.t_drop_add add column value string")
      sql("insert into local.db.t_drop_add values (2, 'new')")

      val df = checkSparkAnswerAndOperator("select id, value from local.db.t_drop_add")
      checkAnswer(df, Seq(Row(1, null), Row(2, "new")))
      // The old file has no matching field when only the new column is projected.
      checkSparkAnswerAndOperator("select value from local.db.t_drop_add")
      for (pageFiltering <- Seq("false", "true")) {
        withSQLConf("spark.auron.parquet.enable.pageFiltering" -> pageFiltering) {
          checkSparkAnswerAndOperator("select id from local.db.t_drop_add where value is null")
          checkSparkAnswerAndOperator("select id from local.db.t_drop_add where value = 'old'")
          checkSparkAnswerAndOperator(
            "select id from local.db.t_drop_add where value is null or value = 'new'")
        }
      }
    }
  }

  Seq(
    (IntegerType, LongType, -7L, 2147483648L),
    (FloatType, DoubleType, 1.5d, 1.0000000000000002d),
    (
      DecimalType(9, 2),
      DecimalType(18, 2),
      new java.math.BigDecimal("-123.45"),
      new java.math.BigDecimal("12345678.90")))
    .foreach { case (oldType, newType, oldValue, newValue) =>
      test(
        s"iceberg native parquet scan reads mixed files after ${oldType.sql} to ${newType.sql} promotion") {
        val table = "local.db.t_type_promotion"
        val oldLiteral = s"CAST('$oldValue' AS ${oldType.sql})"
        val newLiteral = s"CAST('$newValue' AS ${newType.sql})"

        withTable(table) {
          sql(s"""CREATE TABLE $table (id INT, v ${oldType.sql}) USING iceberg
                 |TBLPROPERTIES ('write.format.default' = 'parquet')
                 |""".stripMargin)
          sql(s"INSERT INTO $table VALUES (1, $oldLiteral), (2, NULL)")
          val oldSnapshotId = currentSnapshotId(table)
          sql(s"ALTER TABLE $table ALTER COLUMN v TYPE ${newType.sql}")
          sql(s"INSERT INTO $table VALUES (3, $newLiteral), (4, NULL)")

          val iceberg = Spark3Util.loadIcebergTable(spark, table)
          val newSnapshot = iceberg.currentSnapshot()
          assert(newSnapshot.snapshotId() != oldSnapshotId)
          val filesBySnapshot = Seq(iceberg.snapshot(oldSnapshotId), newSnapshot)
            .map(_.addedDataFiles(iceberg.io()).asScala.map(_.location()).toSet)
          assert(filesBySnapshot.forall(_.nonEmpty))

          val projected = checkSparkAnswerAndOperator(s"SELECT id, v FROM $table")
          assert(projected.schema("v").dataType == newType)
          val scan = executedNativeIcebergTableScanExec(projected)
          assert(scan.staticPlan.scanTasks.map(_.location).toSet == filesBySnapshot.flatten.toSet)
          checkAnswer(
            projected,
            Seq(Row(1, oldValue), Row(2, null), Row(3, newValue), Row(4, null)))

          for (pageFiltering <- Seq("false", "true")) {
            withSQLConf("spark.auron.parquet.enable.pageFiltering" -> pageFiltering) {
              checkAnswer(
                checkSparkAnswerAndOperator(s"SELECT id FROM $table WHERE v >= -1000"),
                Seq(Row(1), Row(3)))
              checkAnswer(
                checkSparkAnswerAndOperator(s"SELECT id FROM $table WHERE v = $newLiteral"),
                Seq(Row(3)))
              checkAnswer(
                checkSparkAnswerAndOperator(s"SELECT id FROM $table WHERE v IS NULL"),
                Seq(Row(2), Row(4)))
            }
          }

          checkAnswer(
            checkSparkAnswerAndOperator(
              s"SELECT id < 3, SUM(v), COUNT(v) FROM $table GROUP BY id < 3"),
            Seq(Row(true, oldValue, 1L), Row(false, newValue, 1L)))
        }
      }
    }

  test("iceberg ORC scan falls back after a top-level column rename") {
    withTable("local.db.t_orc_rename") {
      sql("""
            |create table local.db.t_orc_rename (id int, old_name string)
            |using iceberg
            |tblproperties ('write.format.default' = 'orc')
            |""".stripMargin)
      sql("insert into local.db.t_orc_rename values (1, 'before')")
      sql("alter table local.db.t_orc_rename rename column old_name to new_name")

      val df = sql("select id, new_name from local.db.t_orc_rename")
      checkAnswer(df, Seq(Row(1, "before")))
      assert(!df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg ORC scan falls back after top-level drop and add with the same name") {
    withTable("local.db.t_orc_drop_add") {
      sql("""
            |create table local.db.t_orc_drop_add (id int, value string)
            |using iceberg
            |tblproperties ('write.format.default' = 'orc')
            |""".stripMargin)
      sql("insert into local.db.t_orc_drop_add values (1, 'old')")
      sql("alter table local.db.t_orc_drop_add drop column value")
      sql("alter table local.db.t_orc_drop_add add column value string")
      sql("insert into local.db.t_orc_drop_add values (2, 'new')")

      val df = sql("select id, value from local.db.t_orc_drop_add")
      checkAnswer(df, Seq(Row(1, null), Row(2, "new")))
      assert(!df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg ORC scan remains native for additive schema evolution") {
    withTable("local.db.t_orc_add") {
      sql("""
            |create table local.db.t_orc_add (id int)
            |using iceberg
            |tblproperties ('write.format.default' = 'orc')
            |""".stripMargin)
      sql("insert into local.db.t_orc_add values (1)")
      sql("alter table local.db.t_orc_add add column value string")

      val df = sql("select id, value from local.db.t_orc_add")
      checkAnswer(df, Seq(Row(1, null)))
      assert(df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg scan falls back after a nested column rename") {
    withTable("local.db.t_nested_rename") {
      sql("""
            |create table local.db.t_nested_rename (
            |  id int,
            |  payload struct<old_name:string>
            |) using iceberg
            |""".stripMargin)
      sql("insert into local.db.t_nested_rename values (1, named_struct('old_name', 'before'))")
      sql("alter table local.db.t_nested_rename rename column payload.old_name to new_name")

      val df = sql("select id, payload.new_name from local.db.t_nested_rename")
      checkAnswer(df, Seq(Row(1, "before")))
      assert(!df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg scan falls back when top-level and nested columns are both renamed") {
    withTable("local.db.t_top_and_nested_rename") {
      sql("""
            |create table local.db.t_top_and_nested_rename (
            |  old_id int,
            |  payload struct<old_name:string>
            |) using iceberg
            |""".stripMargin)
      sql("""insert into local.db.t_top_and_nested_rename
          |values (1, named_struct('old_name', 'before'))
          |""".stripMargin)
      sql("alter table local.db.t_top_and_nested_rename rename column old_id to new_id")
      sql("""
            |alter table local.db.t_top_and_nested_rename
            |rename column payload.old_name to new_name
            |""".stripMargin)

      val df =
        sql("select new_id, payload.new_name from local.db.t_top_and_nested_rename")
      checkAnswer(df, Seq(Row(1, "before")))
      assert(!df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))
    }
  }

  Seq("parquet", "orc").foreach { format =>
    test(s"iceberg primitive projections remain native after nested schema evolution: $format") {
      withTable("local.db.t_nested_projection") {
        sql(s"""CREATE TABLE local.db.t_nested_projection (
             |  id INT, payload STRUCT<a: INT, b: STRING>,
             |  items ARRAY<INT>, attributes MAP<STRING, INT>
             |) USING iceberg TBLPROPERTIES ('write.format.default' = '$format')
             |""".stripMargin)
        sql("""INSERT INTO local.db.t_nested_projection
            |VALUES (1, named_struct('a', 10, 'b', 'before'), array(10), map('k', 10))
            |""".stripMargin)
        sql("ALTER TABLE local.db.t_nested_projection RENAME COLUMN payload.a TO renamed")
        sql("""INSERT INTO local.db.t_nested_projection
            |VALUES (2, named_struct('renamed', 20, 'b', 'after'), array(20), map('k', 20))
            |""".stripMargin)

        Seq("local.db.t_nested_projection", "local.db.t_nested_projection.changes").foreach {
          source =>
            checkAnswer(
              checkSparkAnswerAndOperator(s"SELECT id FROM $source"),
              Seq(Row(1), Row(2)))
            checkAnswer(
              checkSparkAnswerAndOperator(s"SELECT id FROM $source WHERE id = 2"),
              Seq(Row(2)))
            checkAnswer(
              checkSparkAnswerAndOperator(s"SELECT id, _spec_id FROM $source"),
              Seq(Row(1, 0), Row(2, 0)))
            checkAnswer(
              checkSparkAnswerAndOperator(s"SELECT _spec_id FROM $source"),
              Seq(Row(0), Row(0)))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT payload FROM $source",
                nativeScanExpected = false),
              Seq(Row(Row(10, "before")), Row(Row(20, "after"))))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT payload.renamed FROM $source",
                nativeScanExpected = false),
              Seq(Row(10), Row(20)))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT id FROM $source WHERE payload.renamed = 10",
                nativeScanExpected = false),
              Seq(Row(1)))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT id FROM $source WHERE length(payload.b) = 6",
                nativeScanExpected = false),
              Seq(Row(1)))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT items FROM $source",
                nativeScanExpected = false),
              Seq(Row(Seq(10)), Row(Seq(20))))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT attributes FROM $source",
                nativeScanExpected = false),
              Seq(Row(Map("k" -> 10)), Row(Map("k" -> 20))))
        }

        sql("ALTER TABLE local.db.t_nested_projection DROP COLUMN payload.renamed")
        sql("""INSERT INTO local.db.t_nested_projection
            |VALUES (3, named_struct('b', 'dropped'), array(30), map('k', 30))
            |""".stripMargin)
        Seq("local.db.t_nested_projection", "local.db.t_nested_projection.changes").foreach {
          source =>
            checkAnswer(
              checkSparkAnswerAndOperator(s"SELECT id FROM $source"),
              Seq(Row(1), Row(2), Row(3)))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT payload FROM $source",
                nativeScanExpected = false),
              Seq(Row(Row("before")), Row(Row("after")), Row(Row("dropped"))))
        }

        sql("ALTER TABLE local.db.t_nested_projection ADD COLUMN payload.renamed INT")
        sql("""INSERT INTO local.db.t_nested_projection
            |VALUES (4, named_struct('b', 'added', 'renamed', 40), array(40), map('k', 40))
            |""".stripMargin)
        Seq("local.db.t_nested_projection", "local.db.t_nested_projection.changes").foreach {
          source =>
            checkAnswer(
              checkSparkAnswerAndOperator(s"SELECT id FROM $source"),
              Seq(Row(1), Row(2), Row(3), Row(4)))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT payload.renamed FROM $source",
                nativeScanExpected = false),
              Seq(Row(null), Row(null), Row(null), Row(40)))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT id FROM $source WHERE payload.renamed IS NULL",
                nativeScanExpected = false),
              Seq(Row(1), Row(2), Row(3)))
        }
      }
    }

    test(s"iceberg primitive projections preserve top-level evolution guards: $format") {
      withTable("local.db.t_mixed_projection") {
        sql(s"""CREATE TABLE local.db.t_mixed_projection (
             |  id INT, value STRING, payload STRUCT<a: INT>
             |) USING iceberg TBLPROPERTIES ('write.format.default' = '$format')
             |""".stripMargin)
        sql("""INSERT INTO local.db.t_mixed_projection
            |VALUES (1, 'old', named_struct('a', 10))
            |""".stripMargin)
        sql("ALTER TABLE local.db.t_mixed_projection RENAME COLUMN id TO renamed_id")
        sql("ALTER TABLE local.db.t_mixed_projection RENAME COLUMN payload.a TO renamed")
        sql("ALTER TABLE local.db.t_mixed_projection DROP COLUMN value")
        sql("ALTER TABLE local.db.t_mixed_projection ADD COLUMN value STRING")
        sql("""INSERT INTO local.db.t_mixed_projection
            |VALUES (2, named_struct('renamed', 20), 'new')
            |""".stripMargin)

        Seq("local.db.t_mixed_projection", "local.db.t_mixed_projection.changes").foreach {
          source =>
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT renamed_id, value FROM $source",
                nativeScanExpected = format == "parquet"),
              Seq(Row(1, null), Row(2, "new")))
            checkAnswer(
              checkSparkAnswerAndOperator(
                s"SELECT renamed_id, payload.renamed FROM $source",
                nativeScanExpected = false),
              Seq(Row(1, 10), Row(2, 20)))
        }
      }
    }
  }

  test("iceberg native scan is applied when delete files are null (format v1)") {
    withTable("local.db.t_v1") {
      sql("""
            |create table local.db.t_v1 (id int, v string)
            |using iceberg
            |tblproperties ('format-version' = '1')
            |""".stripMargin)
      sql("insert into local.db.t_v1 values (1, 'a'), (2, 'b')")
      val icebergTable = Spark3Util.loadIcebergTable(spark, "local.db.t_v1")
      val scanTasks = icebergTable.newScan().planFiles()
      val allDeletesEmpty =
        try {
          scanTasks
            .iterator()
            .asScala
            .forall(task => task.deletes() == null || task.deletes().isEmpty)
        } finally {
          scanTasks.close()
        }
      assert(allDeletesEmpty)
      val df = sql("select * from local.db.t_v1")
      checkAnswer(df, Seq(Row(1, "a"), Row(2, "b")))
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
    }
  }

  test("iceberg scan pushes residual filters into native scan pruning predicates") {
    withTable("local.db.t_residual") {
      sql("create table local.db.t_residual (id int, v string) using iceberg")
      sql("insert into local.db.t_residual values (1, 'a'), (2, 'b')")
      val df = sql("select * from local.db.t_residual where id = 1")
      checkAnswer(df, Seq(Row(1, "a")))
      val nativeScanPlan = icebergScanPlan(df)
      assert(nativeScanPlan.nonEmpty)
      assert(nativeScanPlan.get.pruningPredicates.nonEmpty)
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
      assert(plan.contains("NativeFilter"))
    }
  }

  Seq(
    ("int32", 9, 2),
    ("int64", 18, 0),
    ("int64", 18, 2),
    ("int64", 18, 18),
    ("fixed_len_byte_array(8)", 18, 2))
    .foreach { case (physicalType, precision, scale) =>
      test(
        s"iceberg decimal pruning skips Parquet row groups safely: $physicalType, scale $scale") {
        withTable("local.db.t_decimal_pruning") {
          sql(
            s"CREATE TABLE local.db.t_decimal_pruning (id INT, d DECIMAL($precision, $scale)) USING iceberg")
          val table = Spark3Util.loadIcebergTable(spark, "local.db.t_decimal_pruning")
          val path = new Path(table.locationProvider().newDataLocation("decimal-pruning.parquet"))
          val parquetSchema = MessageTypeParser.parseMessageType(s"""
            |message decimal_pruning {
            |  required int32 id = 1;
            |  optional $physicalType d (DECIMAL($precision, $scale)) = 2;
            |}
            |""".stripMargin)
          val groups = new SimpleGroupFactory(parquetSchema)
          val writer = ExampleParquetWriter
            .builder(path)
            .withConf(spark.sessionState.newHadoopConf())
            .withType(parquetSchema)
            .withWriterVersion(WriterVersion.PARQUET_1_0)
            .withDictionaryEncoding(true)
            .withBloomFilterEnabled("d", true)
            .withBloomFilterNDV("d", 16L)
            .config("parquet.bloom.filter.max.bytes", "1024")
            .withRowGroupSize(1024L)
            .withMinRowCountForPageSizeCheck(100)
            .withMaxRowCountForPageSizeCheck(100)
            .build()
          val max = BigInt(10).pow(precision).toLong - 1
          val values =
            Seq(Some(-max), Some(-100L), Some(0L), Some(100L), Some(500L), Some(max), None)
          def decimalLiteral(unscaled: Long): String =
            java.math.BigDecimal.valueOf(unscaled, scale).toPlainString
          val rowsPerValue = 500
          try {
            values.zipWithIndex.foreach { case (value, index) =>
              (0 until rowsPerValue).foreach { offset =>
                val group = groups.newGroup().append("id", index * rowsPerValue + offset)
                value.foreach { unscaled =>
                  physicalType match {
                    case "int32" => group.append("d", unscaled.toInt)
                    case "int64" => group.append("d", unscaled)
                    case _ =>
                      group.append(
                        "d",
                        Binary.fromConstantByteArray(
                          java.nio.ByteBuffer.allocate(8).putLong(unscaled).array()))
                  }
                }
                writer.write(group)
              }
            }
          } finally {
            writer.close()
          }
          val reader = ParquetFileReader.open(
            HadoopInputFile.fromPath(path, spark.sessionState.newHadoopConf()))
          val footer =
            try reader.getFooter
            finally reader.close()
          assert(footer.getBlocks.size() > 1)
          assert(footer.getBlocks.asScala.exists(_.getColumns.get(1).getBloomFilterOffset > 0))
          if (physicalType != "fixed_len_byte_array(8)") {
            assert(
              footer.getBlocks.asScala.exists(
                _.getColumns.get(1).getEncodings.asScala.exists(_.name() == "PLAIN_DICTIONARY")))
          }
          val dataFile = DataFiles
            .builder(table.spec())
            .withInputFile(table.io().newInputFile(path.toString))
            .withRecordCount(values.size * rowsPerValue)
            .build()
          table.newAppend().appendFile(dataFile).commit()

          withSQLConf(
            "spark.sql.adaptive.enabled" -> "false",
            "spark.auron.parquet.enable.pageFiltering" -> "false",
            "spark.auron.parquet.enable.bloomFilter" -> "true") {
            Seq(
              s"= ${decimalLiteral(100)}",
              s"= ${decimalLiteral(-100)}",
              "= 0",
              s"= ${decimalLiteral(500)}",
              s"= ${decimalLiteral(150)}",
              s"= ${decimalLiteral(max)}",
              s"= ${decimalLiteral(-max)}",
              "< 0",
              s"<= ${decimalLiteral(-100)}",
              "> 0",
              s">= ${decimalLiteral(100)}")
              .foreach { predicate =>
                val df = checkSparkAnswerAndOperator(
                  s"SELECT * FROM local.db.t_decimal_pruning WHERE d $predicate")
                val scanPlan = icebergScanPlan(df).get
                assert(scanPlan.scanTasks.map(_.location).distinct.size == 1)
                assert(scanPlan.pruningPredicates.nonEmpty)
                assert(df.queryExecution.executedPlan.toString.contains("NativeFilter"))
                val scan = executedNativeIcebergTableScanExec(df)
                assert(scan.metrics("numFiles").value == 1L)
                // Exclude pruning provided by IS NOT NULL, with page filtering disabled.
                assert(
                  scan.metrics("output_rows").value < values.count(_.nonEmpty) * rowsPerValue)
                assert(scan.metrics("row_groups_pruned_bloom_filter").value == 0)
              }
            checkSparkAnswerAndOperator(
              "SELECT * FROM local.db.t_decimal_pruning WHERE d IS NULL")
            checkSparkAnswerAndOperator(
              s"SELECT * FROM local.db.t_decimal_pruning WHERE d != ${decimalLiteral(100)}")
            checkSparkAnswerAndOperator(
              s"SELECT * FROM local.db.t_decimal_pruning WHERE d IN (${decimalLiteral(100)}, ${decimalLiteral(500)})")
            checkSparkAnswerAndOperator(
              s"SELECT * FROM local.db.t_decimal_pruning WHERE d = ${decimalLiteral(100)} OR id < 10")
            checkSparkAnswerAndOperator(
              s"SELECT * FROM local.db.t_decimal_pruning.changes WHERE d = ${decimalLiteral(100)}")
            withSQLConf("spark.auron.parquet.enable.pageFiltering" -> "true") {
              checkSparkAnswerAndOperator(
                s"SELECT * FROM local.db.t_decimal_pruning WHERE d = ${decimalLiteral(100)}")
            }
          }
        }
      }
    }

  test("iceberg ORC decimal comparisons keep post-scan filtering") {
    withTable("local.db.t_orc_decimal") {
      sql("""CREATE TABLE local.db.t_orc_decimal (id INT, d DECIMAL(18, 2)) USING iceberg
          |TBLPROPERTIES ('write.format.default'='orc')""".stripMargin)
      sql("INSERT INTO local.db.t_orc_decimal VALUES (1, -1.00), (2, 1.00), (3, NULL)")
      val df = checkSparkAnswerAndOperator("SELECT * FROM local.db.t_orc_decimal WHERE d = 1.00")
      assert(icebergScanPlan(df).get.pruningPredicates.forall(_.hasIsNotNullExpr))
    }
  }

  test("iceberg scan pushes supported IN filters into native scan pruning predicates") {
    withTable("local.db.t_residual_supported") {
      sql("create table local.db.t_residual_supported (id int, v string) using iceberg")
      sql(
        "insert into local.db.t_residual_supported values (1, 'alpha'), (2, 'beta'), (3, 'atom')")
      val df = sql("""
          |select * from local.db.t_residual_supported
          |where id in (1, 3)
          |""".stripMargin)
      checkAnswer(df, Seq(Row(1, "alpha"), Row(3, "atom")))
      val nativeScanPlan = icebergScanPlan(df)
      assert(nativeScanPlan.nonEmpty)
      assert(nativeScanPlan.get.pruningPredicates.nonEmpty)
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
      assert(plan.contains("NativeFilter"))
    }
  }

  test("iceberg scan pushes STARTS_WITH filters into native scan pruning predicates") {
    withTable("local.db.t_residual_starts_with") {
      sql("create table local.db.t_residual_starts_with (id int, v string) using iceberg")
      sql("""
          |insert into local.db.t_residual_starts_with
          |values (1, 'alpha'), (2, 'beta'), (3, 'atom'), (4, null)
          |""".stripMargin)
      val df = sql("""
          |select * from local.db.t_residual_starts_with
          |where v like 'a%'
          |""".stripMargin)
      checkAnswer(df, Seq(Row(1, "alpha"), Row(3, "atom")))
      val nativeScanPlan = icebergScanPlan(df)
      assert(nativeScanPlan.nonEmpty)
      val pruningPredicateText = nativeScanPlan.get.pruningPredicates.mkString("\n")
      assert(
        pruningPredicateText.contains("name: \"starts_with\"") &&
          pruningPredicateText.contains("fun: StartsWith"),
        pruningPredicateText)
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
      assert(plan.contains("NativeFilter"))
    }
  }

  test("iceberg scan keeps native post-scan filter when only part of the predicate is pushed") {
    withTable("local.db.t_residual_partial_pushdown") {
      sql("create table local.db.t_residual_partial_pushdown (id int, v string) using iceberg")
      sql(
        "insert into local.db.t_residual_partial_pushdown values (1, 'alpha'), (2, 'beta'), (3, 'atom'), (4, 'delta')")
      val df = sql("""
          |select * from local.db.t_residual_partial_pushdown
          |where id in (1, 2, 3) and id % 2 = 1
          |""".stripMargin)
      checkAnswer(df, Seq(Row(1, "alpha"), Row(3, "atom")))
      val nativeScanPlan = icebergScanPlan(df)
      assert(nativeScanPlan.nonEmpty)
      assert(nativeScanPlan.get.pruningPredicates.nonEmpty)
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
      assert(plan.contains("NativeFilter"))
    }
  }

  test("iceberg scan keeps native string filter outside scan pruning") {
    withTable("local.db.t_residual_string") {
      sql("create table local.db.t_residual_string (id int, v string) using iceberg")
      sql("insert into local.db.t_residual_string values (1, 'a'), (2, 'b'), (3, null)")
      val df = sql("""
          |select * from local.db.t_residual_string
          |where v = 'a'
          |""".stripMargin)
      checkAnswer(df, Seq(Row(1, "a")))
      val nativeScanPlan = icebergScanPlan(df)
      assert(nativeScanPlan.nonEmpty)
      assert(nativeScanPlan.get.pruningPredicates.nonEmpty)
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan"))
      assert(
        plan.contains("NativeFilter"),
        "string equality should remain on the post-scan native filter path")
    }
  }

  test("iceberg native scan supports _file metadata column") {
    withTable("local.db.t4") {
      sql("create table local.db.t4 using iceberg as select 1 as id, 'a' as v")
      checkSparkAnswerAndOperator("select _file from local.db.t4")
    }
  }

  test("iceberg native scan supports _spec_id metadata column") {
    withTable("local.db.t4_spec_id") {
      sql("create table local.db.t4_spec_id using iceberg as select 1 as id, 'a' as v")
      checkSparkAnswerAndOperator("select _spec_id from local.db.t4_spec_id")
    }
  }

  Seq("parquet", "orc").foreach { format =>
    test(s"iceberg native scan supports _partition on unpartitioned tables: $format") {
      withTable("local.db.t_partition_metadata") {
        sql(s"""CREATE TABLE local.db.t_partition_metadata (id INT) USING iceberg
            |TBLPROPERTIES ('write.format.default' = '$format')""".stripMargin)
        checkSparkAnswerAndOperator("SELECT id, _partition FROM local.db.t_partition_metadata")
        sql("INSERT INTO local.db.t_partition_metadata VALUES (1), (2)")
        withSQLConf("spark.sql.adaptive.enabled" -> "true") {
          val df =
            checkSparkAnswerAndOperator(
              "SELECT id, _partition FROM local.db.t_partition_metadata")
          // The helper collects once; this second action must also work with AQE.
          checkAnswer(df, Seq(Row(1, null), Row(2, null)))
        }
        checkSparkAnswerAndOperator("SELECT _partition FROM local.db.t_partition_metadata")
      }
    }

    test(s"iceberg native scan supports _partition values and field projections: $format") {
      withTable("local.db.t_partition_metadata") {
        sql(s"""CREATE TABLE local.db.t_partition_metadata
            |(id INT, p STRING, ts TIMESTAMP, d DATE, amount DECIMAL(8, 2)) USING iceberg
            |PARTITIONED BY (p, bucket(4, id), days(ts), d, amount)
            |TBLPROPERTIES ('write.format.default' = '$format')""".stripMargin)
        sql("""INSERT INTO local.db.t_partition_metadata VALUES
            |(1, 'east', TIMESTAMP '2026-01-01 12:00:00', DATE '2026-01-01', 12.34),
            |(2, 'west', TIMESTAMP '2026-01-02 12:00:00', DATE '2026-01-02', 56.78),
            |(3, NULL, NULL, NULL, NULL)""".stripMargin)

        checkSparkAnswerAndOperator("SELECT _partition FROM local.db.t_partition_metadata")
        checkSparkAnswerAndOperator("SELECT id, _partition FROM local.db.t_partition_metadata")
        checkSparkAnswerAndOperator(
          "SELECT _partition, _file, p, id, _spec_id FROM local.db.t_partition_metadata")
        checkSparkAnswerAndOperator(
          "SELECT _partition.p, _partition.id_bucket, _partition.ts_day, " +
            "_partition.d, _partition.amount FROM local.db.t_partition_metadata")
        val df = checkSparkAnswerAndOperator(
          "SELECT id, _partition.p FROM local.db.t_partition_metadata")
        checkAnswer(df, Seq(Row(1, "east"), Row(2, "west"), Row(3, null)))
      }
    }

    test(s"iceberg native scan supports _partition across partition specs: $format") {
      withTable("local.db.t_partition_metadata") {
        sql(s"""CREATE TABLE local.db.t_partition_metadata
            |(id INT, p STRING, ts TIMESTAMP) USING iceberg
            |PARTITIONED BY (p, bucket(4, id))
            |TBLPROPERTIES ('format-version' = '2', 'write.format.default' = '$format')
            |""".stripMargin)
        sql("""INSERT INTO local.db.t_partition_metadata VALUES
            |(1, 'east', TIMESTAMP '2026-01-01 12:00:00'), (2, NULL, NULL)""".stripMargin)
        sql("ALTER TABLE local.db.t_partition_metadata DROP PARTITION FIELD p")
        sql("ALTER TABLE local.db.t_partition_metadata ADD PARTITION FIELD days(ts)")
        sql("""INSERT INTO local.db.t_partition_metadata VALUES
            |(3, 'west', TIMESTAMP '2026-01-03 12:00:00'), (4, NULL, NULL)""".stripMargin)

        val df = checkSparkAnswerAndOperator(
          "SELECT id, _partition, _spec_id FROM local.db.t_partition_metadata")
        assert(df.collect().map(_.getInt(2)).distinct.length == 2)
        checkSparkAnswerAndOperator("SELECT _partition FROM local.db.t_partition_metadata")
        val fields = checkSparkAnswerAndOperator(
          "SELECT id, _partition.p, _partition.ts_day FROM local.db.t_partition_metadata")
        val rows = fields.collect().map(row => row.getInt(0) -> row).toMap
        assert(rows(1).getString(1) == "east" && rows(1).isNullAt(2))
        assert(rows(3).isNullAt(1) && !rows(3).isNullAt(2))
        assert(rows(2).isNullAt(1) && rows(2).isNullAt(2))
        assert(rows(4).isNullAt(1) && rows(4).isNullAt(2))
      }
    }
  }

  test("iceberg _partition scan falls back for unsupported partition types") {
    withTable("local.db.t_partition_metadata") {
      sql("""CREATE TABLE local.db.t_partition_metadata (id INT, p DECIMAL(20, 2))
          |USING iceberg PARTITIONED BY (p)""".stripMargin)
      sql("INSERT INTO local.db.t_partition_metadata VALUES (1, 12.34)")
      Seq("local.db.t_partition_metadata", "local.db.t_partition_metadata.changes").foreach {
        source =>
          checkSparkAnswerAndOperator(
            s"SELECT _partition FROM $source",
            nativeScanExpected = false)
      }
    }
  }

  test("iceberg _partition scan falls back for row metadata") {
    withTable("local.db.t_partition_metadata") {
      sql(
        "CREATE TABLE local.db.t_partition_metadata (id INT, p STRING) " +
          "USING iceberg PARTITIONED BY (p)")
      sql("INSERT INTO local.db.t_partition_metadata VALUES (1, 'east')")
      Seq("local.db.t_partition_metadata", "local.db.t_partition_metadata.changes").foreach {
        source =>
          checkSparkAnswerAndOperator(
            s"SELECT id, _partition, _pos FROM $source",
            nativeScanExpected = false)
      }
    }
  }

  Seq("parquet", "orc").foreach { format =>
    test(s"iceberg native changelog scan supports _partition values and projections: $format") {
      val tableName = "local.db.t_changelog_partition"
      withTable(tableName) {
        sql(s"""CREATE TABLE $tableName
            |(id INT, p STRING, ts TIMESTAMP, d DATE, amount DECIMAL(8, 2)) USING iceberg
            |PARTITIONED BY (p, bucket(4, id), days(ts), d, amount)
            |TBLPROPERTIES ('format-version' = '2', 'write.format.default' = '$format')
            |""".stripMargin)
        sql(s"""INSERT INTO $tableName VALUES
            |(1, 'east', TIMESTAMP '2026-01-01 12:00:00', DATE '2026-01-01', 12.34),
            |(2, 'west', TIMESTAMP '2026-01-02 12:00:00', DATE '2026-01-02', 56.78),
            |(3, NULL, NULL, NULL, NULL)""".stripMargin)

        Seq(
          "_partition",
          "id, _partition",
          "_partition, _file, p, id, _spec_id",
          "_partition.amount, _partition.ts_day, _partition.p, _partition.id_bucket, _partition.d")
          .foreach { projection =>
            checkSparkAnswerAndOperator(s"SELECT $projection FROM $tableName.changes")
          }
        val fields = checkSparkAnswerAndOperator(
          s"SELECT id, _partition.p, _partition.amount FROM $tableName.changes")
        checkAnswer(
          fields,
          Seq(
            Row(1, "east", new java.math.BigDecimal("12.34")),
            Row(2, "west", new java.math.BigDecimal("56.78")),
            Row(3, null, null)))

        val mixedProjection = "_partition, _file, p, id, _spec_id"
        var expectedMixed: Seq[Row] = Nil
        withSQLConf("spark.auron.enabled" -> "false") {
          expectedMixed = sql(s"SELECT $mixedProjection FROM $tableName.changes")
            .collect()
            .toSeq
            .map(row => Row.fromSeq(row.toSeq :+ "INSERT"))
        }
        // Iceberg 1.10.1 appends changelog values after metadata, unlike its scan schema order.
        checkNativeAnswerAndOperator(
          s"SELECT $mixedProjection, _change_type FROM $tableName.changes",
          expectedMixed)
      }
    }

    test(s"iceberg native changelog scan supports _partition across specs and deletes: $format") {
      val tableName = "local.db.t_changelog_partition_evolution"
      withTable(tableName) {
        sql(s"""CREATE TABLE $tableName (id INT, p STRING, ts TIMESTAMP) USING iceberg
            |PARTITIONED BY (p)
            |TBLPROPERTIES ('format-version' = '2', 'write.format.default' = '$format')
            |""".stripMargin)
        sql(s"""INSERT INTO $tableName VALUES
            |(1, 'east', TIMESTAMP '2026-01-01 12:00:00'), (2, NULL, NULL)""".stripMargin)
        val table = Spark3Util.loadIcebergTable(spark, tableName)
        val oldTasks = table.newScan().planFiles()
        val oldFile =
          try {
            oldTasks
              .iterator()
              .asScala
              .find(_.file().partition().get(0, classOf[String]) == "east")
              .get
              .file()
              .copy()
          } finally {
            oldTasks.close()
          }
        sql(s"ALTER TABLE $tableName DROP PARTITION FIELD p")
        sql(s"ALTER TABLE $tableName ADD PARTITION FIELD days(ts)")
        sql(s"""INSERT INTO $tableName VALUES
            |(3, 'west', TIMESTAMP '2026-01-03 12:00:00'), (4, NULL, NULL)""".stripMargin)
        table.refresh()
        val newSpecId = table.spec().specId()
        table.newDelete().deleteFile(oldFile).commit()

        val query = s"SELECT id, _partition, _spec_id, _change_type FROM $tableName.changes"
        val tasks = changelogScanTasks(query)
        val deletes = tasks.collect { case task: DeletedDataFileScanTask => task }
        assert(deletes.size == 1 && deletes.head.existingDeletes().isEmpty, tasks)
        assert(deletes.head.file().specId() == oldFile.specId())
        checkSparkAnswerAndOperator(s"SELECT id, _partition, _spec_id FROM $tableName.changes")
        val day = java.sql.Date.valueOf("2026-01-03")
        checkNativeAnswerAndOperator(
          query,
          Seq(
            Row(1, Row("east", null), oldFile.specId(), "INSERT"),
            Row(2, Row(null, null), oldFile.specId(), "INSERT"),
            Row(3, Row(null, day), newSpecId, "INSERT"),
            Row(4, Row(null, null), newSpecId, "INSERT"),
            Row(1, Row("east", null), oldFile.specId(), "DELETE")))
        checkSparkAnswerAndOperator(s"SELECT _partition FROM $tableName.changes")
        checkSparkAnswerAndOperator(
          s"SELECT id, _partition.ts_day, _partition.p FROM $tableName.changes")
        checkNativeAnswerAndOperator(
          s"SELECT id, _partition.ts_day, _partition.p, _change_type FROM $tableName.changes",
          Seq(
            Row(1, null, "east", "INSERT"),
            Row(2, null, null, "INSERT"),
            Row(3, day, null, "INSERT"),
            Row(4, null, null, "INSERT"),
            Row(1, null, "east", "DELETE")))
      }
    }

    test(s"iceberg native changelog scan preserves null _partition structs: $format") {
      val tableName = "local.db.t_changelog_partition_null"
      withTable(tableName) {
        sql(s"""CREATE TABLE $tableName (id INT, p STRING) USING iceberg
            |TBLPROPERTIES ('format-version' = '2', 'write.format.default' = '$format')
            |""".stripMargin)
        checkSparkAnswerAndOperator(s"SELECT id, _partition FROM $tableName.changes")
        sql(s"INSERT INTO $tableName VALUES (1, 'old')")
        // Iceberg 1.10.1 dropChangelogMetadata drops the empty _partition struct.
        checkNativeAnswerAndOperator(
          s"SELECT id, _partition FROM $tableName.changes",
          Seq(Row(1, null)))
        sql(s"ALTER TABLE $tableName ADD PARTITION FIELD p")
        sql(s"INSERT INTO $tableName VALUES (2, 'east'), (3, NULL)")
        val evolved =
          checkSparkAnswerAndOperator(s"SELECT id, _partition FROM $tableName.changes")
        checkAnswer(evolved, Seq(Row(1, Row(null)), Row(2, Row("east")), Row(3, Row(null))))
        checkSparkAnswerAndOperator(s"SELECT _partition FROM $tableName.changes")
      }
    }
  }

  test("iceberg native changelog scan prunes tasks while projecting _partition") {
    val tableName = "local.db.t_changelog_partition_pruning"
    withTable(tableName) {
      sql(s"""CREATE TABLE $tableName (id INT, p STRING) USING iceberg PARTITIONED BY (p)
          |TBLPROPERTIES ('format-version' = '2')""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES (0, 'seed')")
      val startSnapshotId = currentSnapshotId(tableName)
      sql(s"INSERT INTO $tableName VALUES (1, 'east')")
      sql(s"DELETE FROM $tableName WHERE p = 'east'")
      val deleteSnapshotId = currentSnapshotId(tableName)
      sql(s"ALTER TABLE $tableName SET TBLPROPERTIES ('write.format.default' = 'orc')")
      sql(s"INSERT INTO $tableName VALUES (2, 'west')")
      val endSnapshotId = currentSnapshotId(tableName)
      val columns =
        Seq("id", "_partition", "_change_type", "_change_ordinal", "_commit_snapshot_id")
      val unfiltered = rawChangelogScan(tableName, startSnapshotId, endSnapshotId, columns)
      assert(IcebergScanSupport.plan(unfiltered).isEmpty)
      assert(IcebergScanSupport.fallbackReason(unfiltered).contains(mixedFormatsFallbackReason))

      val cases = Seq(
        (
          "_change_type",
          Literal("DELETE"),
          Seq(Row(1, Row("east"), "DELETE", 1, deleteSnapshotId)),
          1),
        (
          "_commit_snapshot_id",
          Literal(endSnapshotId),
          Seq(Row(2, Row("west"), "INSERT", 2, endSnapshotId)),
          1),
        ("_commit_snapshot_id", Literal(-1L), Seq.empty[Row], 0))

      cases.foreach { case (column, value, expected, expectedTaskCount) =>
        def filteredScan(projectPartition: Boolean): FilterExec = {
          val selected = if (projectPartition) columns else columns.filterNot(_ == "_partition")
          val scan = rawChangelogScan(tableName, startSnapshotId, endSnapshotId, selected)
          assert(scan.scan.readSchema().fieldNames.contains("_partition") == projectPartition)
          FilterExec(EqualTo(scan.output.find(_.name == column).get, value), scan)
        }

        def checkRows(
            plan: SparkPlan,
            originalPlan: SparkPlan,
            projectPartition: Boolean): Unit = {
          val schema = originalPlan.schema
          assert(plan.output.map(_.exprId) == originalPlan.output.map(_.exprId))
          val selected = if (projectPartition) columns else columns.filterNot(_ == "_partition")
          val rows = plan
            .execute()
            .mapPartitions { rows =>
              val toScala = CatalystTypeConverters.createToScalaConverter(schema)
              rows.map { row =>
                val converted = toScala(row).asInstanceOf[Row]
                Row.fromSeq(selected.map(name => converted.get(schema.fieldIndex(name))))
              }
            }
            .collect()
            .toSeq
          val expectedRows = if (projectPartition) {
            expected
          } else {
            expected.map(row =>
              Row(row.getInt(0), row.getString(2), row.getInt(3), row.getLong(4)))
          }
          assert(rows == expectedRows, plan.treeString)
        }

        withSQLConf("spark.auron.enabled" -> "false") {
          // Iceberg 1.10.1 mixes up _partition and changelog metadata in reader output.
          val plan = filteredScan(projectPartition = false)
          checkRows(plan, plan, projectPartition = false)
        }
        withSQLConf(
          "spark.auron.enabled" -> "true",
          "spark.auron.enable.iceberg.scan" -> "true") {
          val original = filteredScan(projectPartition = true)
          val transformed =
            AuronColumnarOverrides(spark).preColumnarTransitions.apply(original)
          val nativeScan = transformed.collectFirst { case native: NativeIcebergTableScanExec =>
            native
          }.get
          assert(nativeScan.staticPlan.scanTasks.size == expectedTaskCount)
          checkRows(transformed, original, projectPartition = true)
        }
      }
    }
  }

  test("iceberg _partition changelog scan falls back for existing delete files") {
    val tableName = "local.db.t_changelog_partition_deletes"
    withTable(tableName) {
      sql(s"""CREATE TABLE $tableName (id INT, p STRING) USING iceberg PARTITIONED BY (p)
          |TBLPROPERTIES ('format-version' = '2')""".stripMargin)
      sql(s"INSERT INTO $tableName VALUES (0, 'seed')")
      val startSnapshotId = currentSnapshotId(tableName)
      sql(s"INSERT INTO $tableName VALUES (1, 'east')")
      sql(s"DELETE FROM $tableName WHERE p = 'east'")
      val endSnapshotId = currentSnapshotId(tableName)
      val columns = Seq("id", "_partition", "_change_type")
      val scan = rawChangelogScan(tableName, startSnapshotId, endSnapshotId, columns)
      val tasks = scan.scan.toBatch
        .planInputPartitions()
        .toSeq
        .flatMap(icebergScanTasks)
      val added = tasks.collectFirst { case task: AddedRowsScanTask => task }.get
      val deleted = tasks.collectFirst { case task: DeletedDataFileScanTask => task }.get
      assert(added.deletes().isEmpty && deleted.existingDeletes().isEmpty)
      assert(IcebergScanSupport.plan(scan).nonEmpty)

      val deleteFile = FileMetadata
        .deleteFileBuilder(added.spec())
        .ofPositionDeletes()
        .withPath(s"${added.file().location()}.delete")
        .withFormat(FileFormat.PARQUET)
        .withPartition(added.partition())
        .withRecordCount(1L)
        .withFileSizeInBytes(1L)
        .build()
      val deleteFiles = Seq(deleteFile).asJava
      val addedWithDeletes = new AddedRowsScanTask {
        override def file() = added.file()
        override def spec() = added.spec()
        override def start() = added.start()
        override def length() = added.length()
        override def residual() = added.residual()
        override def changeOrdinal() = added.changeOrdinal()
        override def commitSnapshotId() = added.commitSnapshotId()
        override def deletes() = deleteFiles
      }
      val deletedWithDeletes = new DeletedDataFileScanTask {
        override def file() = deleted.file()
        override def spec() = deleted.spec()
        override def start() = deleted.start()
        override def length() = deleted.length()
        override def residual() = deleted.residual()
        override def changeOrdinal() = deleted.changeOrdinal()
        override def commitSnapshotId() = deleted.commitSnapshotId()
        override def existingDeletes() = deleteFiles
      }
      // Iceberg 1.10.1 rejects delete files before Auron receives changelog tasks.
      val unsupportedTasks: Seq[ChangelogScanTask] = Seq(addedWithDeletes, deletedWithDeletes)
      unsupportedTasks.foreach { task =>
        val unsupportedScan = rawChangelogScan(tableName, startSnapshotId, endSnapshotId, columns)
        val taskGroup = new BaseScanTaskGroup[ChangelogScanTask](Seq(task).asJava)
        FieldUtils.writeField(unsupportedScan.scan, "taskGroups", Seq(taskGroup).asJava, true)
        assert(IcebergScanSupport.plan(unsupportedScan).isEmpty)
      }
    }
  }

  test("iceberg native scan supports data columns with _file and _spec_id metadata columns") {
    withTable("local.db.t4_metadata_mixed") {
      sql("create table local.db.t4_metadata_mixed using iceberg as select 1 as id, 'a' as v")
      checkSparkAnswerAndOperator("select id, _file, _spec_id from local.db.t4_metadata_mixed")
    }
  }

  test("iceberg native scan supports data columns with _file metadata column") {
    withTable("local.db.t4_mixed") {
      sql("create table local.db.t4_mixed using iceberg as select 1 as id, 'a' as v")
      checkSparkAnswerAndOperator("select id, _file from local.db.t4_mixed")
    }
  }

  test("iceberg native scan preserves projected order for _file metadata column") {
    withTable("local.db.t4_metadata_first") {
      sql("create table local.db.t4_metadata_first using iceberg as select 1 as id, 'a' as v")
      checkSparkAnswerAndOperator("select _file, id from local.db.t4_metadata_first")
    }
  }

  test("iceberg native scan supports insert-only changelog scan") {
    withTable("local.db.t_changelog_insert") {
      withTempView("t_changelog_insert_changes") {
        sql("""
              |create table local.db.t_changelog_insert (id int, v string)
              |using iceberg
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("insert into local.db.t_changelog_insert values (1, 'a')")
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_insert")
        sql("insert into local.db.t_changelog_insert values (2, 'b'), (3, 'c')")
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_insert")
        createChangelogView(
          "local.db.t_changelog_insert",
          "t_changelog_insert_changes",
          startSnapshotId,
          endSnapshotId)

        val df = checkSparkAnswerAndOperator("""
            |select id, v, _change_type, _change_ordinal, _commit_snapshot_id
            |from t_changelog_insert_changes
            |order by id
            |""".stripMargin)
        val nativeScanPlan = icebergScanPlan(df)
        assert(nativeScanPlan.nonEmpty)
        assert(
          nativeScanPlan.get.partitionSchema.fieldNames
            .contains(MetadataColumns.CHANGE_TYPE.name()))
      }
    }
  }

  test("iceberg native changelog scan prunes direct scan tasks by metadata predicates") {
    withTable("local.db.t_changelog_direct_pruning") {
      sql("""
            |create table local.db.t_changelog_direct_pruning (id int, v string)
            |using iceberg
            |tblproperties ('format-version' = '2')
            |""".stripMargin)
      sql("insert into local.db.t_changelog_direct_pruning values (0, 'seed')")
      val startSnapshotId = currentSnapshotId("local.db.t_changelog_direct_pruning")
      sql("insert into local.db.t_changelog_direct_pruning values (1, 'a')")
      val firstSnapshotId = currentSnapshotId("local.db.t_changelog_direct_pruning")
      sql("insert into local.db.t_changelog_direct_pruning values (2, 'b')")
      val secondSnapshotId = currentSnapshotId("local.db.t_changelog_direct_pruning")
      sql("insert into local.db.t_changelog_direct_pruning values (3, 'c')")
      val endSnapshotId = currentSnapshotId("local.db.t_changelog_direct_pruning")

      def checkPlan(
          condition: Map[
            String,
            Attribute] => org.apache.spark.sql.catalyst.expressions.Expression,
          expectedTaskCount: Int): Unit = {
        val scan =
          rawChangelogScan("local.db.t_changelog_direct_pruning", startSnapshotId, endSnapshotId)
        val attributes = scan.output.map(attribute => attribute.name -> attribute).toMap
        new IcebergConvertProvider().prepare(FilterExec(condition(attributes), scan))
        assert(IcebergScanSupport.plan(scan).get.scanTasks.size == expectedTaskCount)
      }

      checkPlan(
        attributes => EqualTo(attributes("_commit_snapshot_id"), Literal(secondSnapshotId)),
        expectedTaskCount = 1)
      checkPlan(
        attributes => EqualTo(attributes("_commit_snapshot_id"), Literal(-1L)),
        expectedTaskCount = 0)
      checkPlan(
        attributes => In(attributes("_change_ordinal"), Seq(Literal(0), Literal(2))),
        expectedTaskCount = 2)
      checkPlan(
        attributes =>
          And(
            EqualTo(attributes("_change_type"), Literal("INSERT")),
            EqualTo(attributes("_commit_snapshot_id"), Literal(firstSnapshotId))),
        expectedTaskCount = 1)
      checkPlan(
        attributes =>
          Or(
            EqualTo(attributes("_commit_snapshot_id"), Literal(firstSnapshotId)),
            EqualTo(attributes("_commit_snapshot_id"), Literal(secondSnapshotId))),
        expectedTaskCount = 3)
      checkPlan(
        attributes => Not(EqualTo(attributes("_commit_snapshot_id"), Literal(firstSnapshotId))),
        expectedTaskCount = 3)
      checkPlan(
        attributes =>
          And(
            EqualTo(attributes("_commit_snapshot_id"), Literal(secondSnapshotId)),
            EqualTo(attributes("id"), Literal(2))),
        expectedTaskCount = 1)
      checkPlan(
        attributes =>
          EqualTo(attributes("_commit_snapshot_id").newInstance(), Literal(secondSnapshotId)),
        expectedTaskCount = 3)
      checkPlan(
        attributes =>
          And(
            EqualTo(attributes("id"), Literal(2)),
            EqualTo(attributes("_commit_snapshot_id"), Literal(secondSnapshotId))),
        expectedTaskCount = 1)
      checkPlan(
        attributes =>
          And(
            EqualTo(attributes("_commit_snapshot_id").newInstance(), Literal(secondSnapshotId)),
            EqualTo(attributes("id"), Literal(2))),
        expectedTaskCount = 3)
      checkPlan(
        attributes =>
          And(
            EqualTo(attributes("_commit_snapshot_id"), Literal(secondSnapshotId)),
            EqualTo(attributes("_commit_snapshot_id").newInstance(), Literal(-1L))),
        expectedTaskCount = 1)
      checkPlan(
        attributes =>
          And(
            GreaterThan(Rand(Literal(0L)), Literal(0.5)),
            EqualTo(attributes("_commit_snapshot_id"), Literal(secondSnapshotId))),
        expectedTaskCount = 3)

      val projectedScan =
        rawChangelogScan("local.db.t_changelog_direct_pruning", startSnapshotId, endSnapshotId)
      val projectedId =
        Alias(Add(projectedScan.output.find(_.name == "id").get, Literal(1)), "next_id")()
      val project = ProjectExec(projectedScan.output :+ projectedId, projectedScan)
      val condition = And(
        EqualTo(
          projectedScan.output.find(_.name == "_commit_snapshot_id").get,
          Literal(secondSnapshotId)),
        EqualTo(projectedId.toAttribute, Literal(3)))
      new IcebergConvertProvider().prepare(FilterExec(condition, project))
      assert(IcebergScanSupport.plan(projectedScan).get.scanTasks.size == 1)

      withSQLConf("spark.auron.enabled" -> "true", "spark.auron.enable.iceberg.scan" -> "true") {
        val scan =
          rawChangelogScan("local.db.t_changelog_direct_pruning", startSnapshotId, endSnapshotId)
        val commitSnapshotId = scan.output.find(_.name == "_commit_snapshot_id").get
        val transformed = AuronColumnarOverrides(spark).preColumnarTransitions.apply(
          FilterExec(EqualTo(commitSnapshotId, Literal(secondSnapshotId)), scan))
        val nativeScan = transformed.collectFirst { case nativeScan: NativeIcebergTableScanExec =>
          nativeScan
        }.get
        assert(nativeScan.staticPlan.scanTasks.size == 1)
      }
    }
  }

  test("iceberg changelog metadata pruning does not cross unsafe operators") {
    withTable("local.db.t_changelog_snapshot_pruning") {
      withTempView("t_changelog_snapshot_pruning_changes") {
        sql("""
              |create table local.db.t_changelog_snapshot_pruning (id int, v string)
              |using iceberg
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("insert into local.db.t_changelog_snapshot_pruning values (0, 'seed')")
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_snapshot_pruning")
        sql("insert into local.db.t_changelog_snapshot_pruning values (1, 'a')")
        sql("insert into local.db.t_changelog_snapshot_pruning values (2, 'b')")
        sql("insert into local.db.t_changelog_snapshot_pruning values (3, 'c')")
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_snapshot_pruning")
        createChangelogView(
          "local.db.t_changelog_snapshot_pruning",
          "t_changelog_snapshot_pruning_changes",
          startSnapshotId,
          endSnapshotId)

        def checkQuery(query: String, expected: Seq[Row], expectedTaskCount: Int): Unit = {
          withSQLConf("spark.auron.enabled" -> "false") {
            checkAnswer(sql(query), expected)
          }
          withSQLConf(
            "spark.auron.enabled" -> "true",
            "spark.auron.enable.iceberg.scan" -> "true") {
            if (expectedTaskCount > 0) {
              val df = sql(query)
              checkAnswer(df, expected)
              val nativeScan = executedNativeIcebergTableScanExec(df)
              assert(nativeScan.metrics("numFiles").value == expectedTaskCount)
            } else {
              val zeroFilesReported = new CountDownLatch(1)
              val listener = new SparkListener {
                override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
                  case SparkListenerDriverAccumUpdates(_, updates)
                      if updates.size == 2 && updates.forall(_._2 == 0L) =>
                    zeroFilesReported.countDown()
                  case _ =>
                }
              }
              spark.sparkContext.addSparkListener(listener)
              try {
                checkAnswer(sql(query), expected)
                assert(zeroFilesReported.await(30, TimeUnit.SECONDS))
              } finally {
                spark.sparkContext.removeSparkListener(listener)
              }
            }
          }
        }

        checkQuery(
          """
            |select _change_ordinal
            |from (
            |  select max(_change_ordinal) as _change_ordinal
            |  from t_changelog_snapshot_pruning_changes
            |)
            |where _change_ordinal = 0
            |""".stripMargin,
          Seq.empty,
          expectedTaskCount = 3)
        checkQuery(
          """
            |select _change_ordinal
            |from (
            |  select _change_ordinal
            |  from t_changelog_snapshot_pruning_changes
            |  order by _change_ordinal
            |  limit 1
            |)
            |where _change_ordinal = 0
            |""".stripMargin,
          Seq(Row(0)),
          expectedTaskCount = 3)
        val nondeterministicDf = sql("""
            |select _change_ordinal, random_value
            |from (
            |  select _change_ordinal, rand() as random_value
            |  from t_changelog_snapshot_pruning_changes
            |)
            |where _change_ordinal = 0
            |""".stripMargin)
        assert(nondeterministicDf.collect().map(_.getInt(0)).toSeq == Seq(0))
        assert(
          executedNativeIcebergTableScanExec(nondeterministicDf).staticPlan.scanTasks.size == 3)
      }
    }
  }

  test("iceberg native changelog scan prunes tasks by _file and _spec_id") {
    val tableName = "local.db.t_changelog_file_spec_pruning"
    withTable(tableName) {
      sql(s"""
             |create table $tableName (id int, p int)
             |using iceberg
             |partitioned by (p)
             |tblproperties ('format-version' = '2')
             |""".stripMargin)
      sql(s"insert into $tableName values (1, 1)")
      val startSnapshotId = currentSnapshotId(tableName)
      sql(s"delete from $tableName where p = 1")
      sql(s"insert into $tableName values (2, 2)")
      sql(s"alter table $tableName add partition field bucket(4, id)")
      sql(s"insert into $tableName values (3, 3)")
      val endSnapshotId = currentSnapshotId(tableName)

      def collectChanges(columns: String*): Seq[Row] = {
        var rows: Seq[Row] = Nil
        withSQLConf("spark.auron.enabled" -> "false") {
          rows = spark.read
            .option("start-snapshot-id", startSnapshotId)
            .option("end-snapshot-id", endSnapshotId)
            .table(s"$tableName.changes")
            .select(columns.head, columns.tail: _*)
            .collect()
            .toSeq
        }
        rows
      }
      val changeById = collectChanges("id", "_change_type", "_change_ordinal")
        .map(r => r.getInt(0) -> ((r.getString(1), r.getInt(2))))
        .toMap
      val fileSpecRows = collectChanges("id", "_spec_id", "_file")
      val specById = fileSpecRows.map(r => r.getInt(0) -> r.getInt(1)).toMap
      val fileById = fileSpecRows.map(r => r.getInt(0) -> r.getString(2)).toMap
      assert(
        changeById.keys.toSeq.sorted.map(id =>
          (id, changeById(id)._1, changeById(id)._2, specById(id))) ==
          Seq((1, "DELETE", 0, 0), (2, "INSERT", 1, 0), (3, "INSERT", 2, 1)))

      def checkPlan(
          condition: Map[String, Attribute] => Expression,
          expectedTaskCount: Int): Unit = {
        val scan = rawChangelogScan(
          tableName,
          startSnapshotId,
          endSnapshotId,
          Seq("id", "_change_type", "_spec_id", "_file"))
        val attributes = scan.output.map(attribute => attribute.name -> attribute).toMap
        val predicate = condition(attributes)
        new IcebergConvertProvider().prepare(FilterExec(predicate, scan))
        assert(IcebergScanSupport.plan(scan).get.scanTasks.size == expectedTaskCount, predicate)
      }

      checkPlan(a => EqualTo(a("_spec_id"), Literal(1)), 1)
      checkPlan(a => EqualTo(Literal(0), a("_spec_id")), 2)
      checkPlan(a => In(a("_spec_id"), Seq(Literal(1), Literal(99))), 1)
      checkPlan(a => EqualTo(a("_spec_id"), Literal(99)), 0)
      checkPlan(a => EqualTo(a("_file"), Literal(fileById(1))), 1)
      checkPlan(
        a => In(a("_file"), Seq(Literal(fileById(2)), Literal.create(null, StringType))),
        1)
      checkPlan(a => InSet(a("_file"), Set(UTF8String.fromString(fileById(3)))), 1)
      checkPlan(a => EqualTo(a("_file"), Literal("missing")), 0)
      checkPlan(
        a =>
          And(EqualTo(a("_spec_id"), Literal(0)), EqualTo(a("_change_type"), Literal("INSERT"))),
        1)
      checkPlan(a => IsNotNull(a("_file")), 3)
      checkPlan(a => EqualTo(a("_spec_id").newInstance(), Literal(1)), 3)
      checkPlan(a => EqualTo(Cast(a("_spec_id"), LongType), Literal(1L)), 3)
      checkPlan(a => Not(EqualTo(a("_spec_id"), Literal(0))), 3)

      val viewName = "t_changelog_file_spec_pruning_events"
      withTempView(viewName) {
        spark.read
          .option("start-snapshot-id", startSnapshotId)
          .option("end-snapshot-id", endSnapshotId)
          .table(s"$tableName.changes")
          .select("id", "_spec_id", "_file")
          .createOrReplaceTempView(viewName)

        def checkPruned(predicate: String, expectedId: Int): Unit = {
          val df = checkSparkAnswerAndOperator(s"""
               |select c.id
               |from $viewName c
               |where exists (
               |  select 1
               |  from values (1), (2), (3), (4) as w(id)
               |  where w.id = c.id and $predicate
               |)
               |""".stripMargin)
          val scan = executedNativeIcebergTableScanExec(df, "t_changelog_file_spec_pruning")
          assert(scan.staticPlan.scanTasks.size == 1, predicate)
          assert(scan.metrics("numFiles").value == 1L, predicate)
          checkAnswer(df, Seq(Row(expectedId)))
        }

        checkPruned("c._spec_id = 1", 3)
        checkPruned(s"c._file = '${fileById(2)}'", 2)
        checkPruned(s"c._file = '${fileById(1)}'", 1)
      }
    }
  }

  test("iceberg native scan supports full-data-file delete changelog scan") {
    withTable("local.db.t_changelog_full_file_delete") {
      withTempView("t_changelog_full_file_delete_changes") {
        sql("""
              |create table local.db.t_changelog_full_file_delete (id int, v string, p int)
              |using iceberg
              |partitioned by (p)
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("""
              |insert into local.db.t_changelog_full_file_delete
              |values (1, 'a', 1), (2, 'b', 2)
              |""".stripMargin)
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_full_file_delete")
        sql("delete from local.db.t_changelog_full_file_delete where p = 1")
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_full_file_delete")
        createChangelogView(
          "local.db.t_changelog_full_file_delete",
          "t_changelog_full_file_delete_changes",
          startSnapshotId,
          endSnapshotId)

        val query =
          """
            |select id, v, p, _change_type
            |from t_changelog_full_file_delete_changes
            |order by id
            |""".stripMargin
        val expected = Seq(Row(1, "a", 1, "DELETE"))
        withSQLConf("spark.auron.enabled" -> "false") {
          checkAnswer(sql(query), expected)
        }
        withSQLConf(
          "spark.auron.enabled" -> "true",
          "spark.auron.enable.iceberg.scan" -> "true") {
          val df = sql(query)
          checkAnswer(df, expected)
          val nativeScan = executedNativeIcebergTableScanExec(df)
          assert(nativeScan.staticPlan.scanTasks.size == 1)
        }

        val metadataFilterQuery = """
            |select id
            |from t_changelog_full_file_delete_changes
            |where _change_type = 'INSERT'
            |""".stripMargin
        withSQLConf("spark.auron.enabled" -> "false") {
          checkAnswer(sql(metadataFilterQuery), Seq.empty)
        }
        withSQLConf(
          "spark.auron.enabled" -> "true",
          "spark.auron.enable.iceberg.scan" -> "true") {
          val df = sql(metadataFilterQuery)
          checkAnswer(df, Seq.empty)
          // The changelog view's row processing prevents pushing this filter down to the scan.
          assert(executedNativeIcebergTableScanExec(df).metrics("numFiles").value == 1L)
        }
      }
    }
  }

  test(
    "iceberg native changelog scan prunes full-data-file delete tasks by metadata predicates") {
    val tableName = "local.db.t_changelog_delete_pruning"
    withTable(tableName) {
      sql(s"""
             |create table $tableName (id int, p int)
             |using iceberg
             |partitioned by (p)
             |tblproperties ('format-version' = '2')
             |""".stripMargin)
      sql(s"insert into $tableName values (1, 1), (2, 2)")
      val startSnapshotId = currentSnapshotId(tableName)
      sql(s"delete from $tableName where p = 1")
      val firstDeleteSnapshotId = currentSnapshotId(tableName)
      sql(s"insert into $tableName values (3, 3), (4, 3)")
      val insertSnapshotId = currentSnapshotId(tableName)
      sql(s"delete from $tableName where p = 2")
      val endSnapshotId = currentSnapshotId(tableName)

      val scan = rawChangelogScan(tableName, startSnapshotId, endSnapshotId)
      val tasks = scan.scan.toBatch.planInputPartitions().toSeq.flatMap(icebergScanTasks)
      assert(tasks.size == 3)
      assert(tasks.count(_.isInstanceOf[AddedRowsScanTask]) == 1)
      val deleteTasks = tasks.collect { case task: DeletedDataFileScanTask => task }
      assert(deleteTasks.size == 2)
      assert(deleteTasks.forall(_.existingDeletes().isEmpty))

      val firstDelete = Row(1, 1, "DELETE", 0, firstDeleteSnapshotId)
      val insert = Row(3, 3, "INSERT", 1, insertSnapshotId)
      val otherInsert = Row(4, 3, "INSERT", 1, insertSnapshotId)
      val secondDelete = Row(2, 2, "DELETE", 2, endSnapshotId)
      val cases: Seq[(Map[String, Attribute] => Expression, Seq[Row], Int)] = Seq(
        (
          attributes => EqualTo(attributes("_change_type"), Literal("DELETE")),
          Seq(firstDelete, secondDelete),
          2),
        (
          attributes => EqualTo(attributes("_change_type"), Literal("INSERT")),
          Seq(insert, otherInsert),
          1),
        (
          attributes => EqualTo(attributes("_commit_snapshot_id"), Literal(endSnapshotId)),
          Seq(secondDelete),
          1),
        (
          attributes =>
            In(
              attributes("_commit_snapshot_id"),
              Seq(Literal(firstDeleteSnapshotId), Literal(insertSnapshotId))),
          Seq(firstDelete, insert, otherInsert),
          2),
        (attributes => EqualTo(attributes("_change_ordinal"), Literal(0)), Seq(firstDelete), 1),
        (
          attributes => In(attributes("_change_ordinal"), Seq(Literal(1), Literal(2))),
          Seq(insert, otherInsert, secondDelete),
          2),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("DELETE")),
              EqualTo(attributes("_commit_snapshot_id"), Literal(firstDeleteSnapshotId))),
          Seq(firstDelete),
          1),
        (
          attributes => EqualTo(attributes("_commit_snapshot_id"), Literal(startSnapshotId)),
          Seq.empty,
          0),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("INSERT")),
              EqualTo(attributes("_change_ordinal"), Literal(0))),
          Seq.empty,
          0),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("INSERT")),
              EqualTo(attributes("id"), Literal(3))),
          Seq(insert),
          1),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("DELETE")),
              GreaterThan(attributes("id"), Literal(1))),
          Seq(secondDelete),
          2),
        (
          attributes =>
            And(
              And(
                In(
                  attributes("_commit_snapshot_id"),
                  Seq(Literal(firstDeleteSnapshotId), Literal(insertSnapshotId))),
                EqualTo(attributes("id"), Literal(3))),
              EqualTo(attributes("_change_type"), Literal("INSERT"))),
          Seq(insert),
          1),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("INSERT")),
              And(
                EqualTo(attributes("_change_ordinal"), Literal(0)),
                EqualTo(attributes("id"), Literal(3)))),
          Seq.empty,
          0),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("INSERT")),
              EqualTo(attributes("id"), Literal(-1))),
          Seq.empty,
          1),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("INSERT")),
              Or(EqualTo(attributes("id"), Literal(3)), EqualTo(attributes("id"), Literal(4)))),
          Seq(insert, otherInsert),
          1),
        (
          attributes =>
            And(
              EqualTo(attributes("_change_type"), Literal("INSERT")),
              Not(EqualTo(attributes("id"), Literal(4)))),
          Seq(insert),
          1),
        (
          attributes =>
            Or(
              And(
                EqualTo(attributes("_change_type"), Literal("INSERT")),
                EqualTo(attributes("id"), Literal(3))),
              EqualTo(attributes("_change_type"), Literal("DELETE"))),
          Seq(firstDelete, insert, secondDelete),
          3),
        (
          attributes =>
            Not(
              And(
                EqualTo(attributes("_change_type"), Literal("INSERT")),
                EqualTo(attributes("id"), Literal(3)))),
          Seq(firstDelete, otherInsert, secondDelete),
          3),
        (attributes => EqualTo(attributes("id"), Literal(3)), Seq(insert), 3))

      cases.foreach { case (condition, expected, expectedTaskCount) =>
        def filteredScan: FilterExec = {
          val scan = rawChangelogScan(tableName, startSnapshotId, endSnapshotId)
          FilterExec(
            condition(scan.output.map(attribute => attribute.name -> attribute).toMap),
            scan)
        }

        def checkRows(plan: SparkPlan): Unit = {
          val schema = plan.schema
          val rows = plan
            .execute()
            .mapPartitions { rows =>
              val toScala = CatalystTypeConverters.createToScalaConverter(schema)
              rows.map(row => toScala(row).asInstanceOf[Row])
            }
            .collect()
            .toSeq
          assert(rows.sortBy(_.getInt(0)) == expected.sortBy(_.getInt(0)), plan.treeString)
        }

        withSQLConf("spark.auron.enabled" -> "false") {
          checkRows(filteredScan)
        }
        withSQLConf(
          "spark.auron.enabled" -> "true",
          "spark.auron.enable.iceberg.scan" -> "true") {
          val transformed =
            AuronColumnarOverrides(spark).preColumnarTransitions.apply(filteredScan)
          val nativeScan = transformed.collectFirst { case native: NativeIcebergTableScanExec =>
            native
          }.get
          assert(nativeScan.staticPlan.scanTasks.size == expectedTaskCount)
          checkRows(transformed)
          assert(nativeScan.metrics("numFiles").value == expectedTaskCount)
        }
      }
    }
  }

  test("iceberg native changelog scan remains correct in dynamic pruning join") {
    withTable("local.db.t_changelog_dpp", "local.db.t_changelog_dpp_dim") {
      withTempView("t_changelog_dpp_changes") {
        sql("""
              |create table local.db.t_changelog_dpp (id int, v string, p int)
              |using iceberg
              |partitioned by (p)
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("insert into local.db.t_changelog_dpp values (0, 'seed', 0)")
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_dpp")
        sql("""
              |insert into local.db.t_changelog_dpp
              |values (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)
              |""".stripMargin)
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_dpp")
        createChangelogView(
          "local.db.t_changelog_dpp",
          "t_changelog_dpp_changes",
          startSnapshotId,
          endSnapshotId)
        sql("create table local.db.t_changelog_dpp_dim using iceberg as select 1 as id, 2 as p")

        withSQLConf(
          "spark.auron.enabled" -> "true",
          "spark.auron.enable.iceberg.scan" -> "true",
          "spark.sql.optimizer.dynamicPartitionPruning.enabled" -> "true",
          "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly" -> "true",
          "spark.sql.autoBroadcastJoinThreshold" -> "1024") {
          val df = sql("""
              |select /*+ BROADCAST(d) */ c.id, c.v, c.p, c._change_type
              |from t_changelog_dpp_changes c
              |join local.db.t_changelog_dpp_dim d
              |on c.p = d.p
              |where d.id = 1
              |""".stripMargin)

          checkAnswer(df, Seq(Row(2, "b", 2, "INSERT")))
          executedNativeIcebergTableScanExec(df)
        }
      }
    }
  }

  test("iceberg changelog task filter survives a runtime-filter scan copy") {
    withTable("local.db.t_changelog_runtime_filter_copy") {
      sql("""
            |create table local.db.t_changelog_runtime_filter_copy (id int, v string, p int)
            |using iceberg
            |partitioned by (p)
            |tblproperties ('format-version' = '2')
            |""".stripMargin)
      sql("insert into local.db.t_changelog_runtime_filter_copy values (0, 'seed', 0)")
      val startSnapshotId = currentSnapshotId("local.db.t_changelog_runtime_filter_copy")
      sql("insert into local.db.t_changelog_runtime_filter_copy values (1, 'a', 1)")
      sql("insert into local.db.t_changelog_runtime_filter_copy values (2, 'b', 2)")
      sql("insert into local.db.t_changelog_runtime_filter_copy values (3, 'c', 3)")
      val endSnapshotId = currentSnapshotId("local.db.t_changelog_runtime_filter_copy")
      val scan = rawChangelogScan(
        "local.db.t_changelog_runtime_filter_copy",
        startSnapshotId,
        endSnapshotId)
      val changeOrdinal = scan.output.find(_.name == "_change_ordinal").get
      val id = scan.output.find(_.name == "id").get
      new IcebergConvertProvider().prepare(
        FilterExec(And(EqualTo(changeOrdinal, Literal(1)), EqualTo(id, Literal(2))), scan))

      val copied = IcebergScanSupport.withRuntimeFilters(scan, Seq(Literal(true)))
      assert(copied.runtimeFilters.nonEmpty)
      assert(IcebergScanSupport.plan(copied).get.scanTasks.size == 1)
    }
  }

  test("iceberg changelog scan reads renamed columns by field id") {
    withTable("local.db.t_changelog_rename") {
      withTempView("t_changelog_rename_changes") {
        sql("""
              |create table local.db.t_changelog_rename (id int, old_name string)
              |using iceberg
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("insert into local.db.t_changelog_rename values (0, 'initial')")
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_rename")
        sql("insert into local.db.t_changelog_rename values (1, 'before')")
        sql("alter table local.db.t_changelog_rename rename column old_name to new_name")
        sql("insert into local.db.t_changelog_rename values (2, 'after')")
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_rename")
        createChangelogView(
          "local.db.t_changelog_rename",
          "t_changelog_rename_changes",
          startSnapshotId,
          endSnapshotId)

        checkSparkAnswerAndOperator("""
            |select id, new_name, _change_type, _change_ordinal, _commit_snapshot_id
            |from t_changelog_rename_changes
            |order by id
            |""".stripMargin)
      }
    }
  }

  test("iceberg changelog scan does not reuse dropped field id for an added column") {
    withTable("local.db.t_changelog_drop_add") {
      withTempView("t_changelog_drop_add_changes") {
        sql("""
              |create table local.db.t_changelog_drop_add (id int, value string)
              |using iceberg
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("insert into local.db.t_changelog_drop_add values (0, 'initial')")
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_drop_add")
        sql("insert into local.db.t_changelog_drop_add values (1, 'old')")
        sql("alter table local.db.t_changelog_drop_add drop column value")
        sql("alter table local.db.t_changelog_drop_add add column value string")
        sql("insert into local.db.t_changelog_drop_add values (2, 'new')")
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_drop_add")
        createChangelogView(
          "local.db.t_changelog_drop_add",
          "t_changelog_drop_add_changes",
          startSnapshotId,
          endSnapshotId)

        checkSparkAnswerAndOperator("""
            |select id, value, _change_type, _change_ordinal, _commit_snapshot_id
            |from t_changelog_drop_add_changes
            |order by id
            |""".stripMargin)
      }
    }
  }

  test("iceberg native scan supports mixed insert and full-data-file delete changelog scan") {
    withTable("local.db.t_changelog_mixed_delete") {
      withTempView("t_changelog_mixed_delete_changes") {
        sql("""
              |create table local.db.t_changelog_mixed_delete (id int, v string, p int)
              |using iceberg
              |partitioned by (p)
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("""
              |insert into local.db.t_changelog_mixed_delete
              |values (1, 'a', 1), (2, 'b', 2)
              |""".stripMargin)
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_mixed_delete")
        sql("delete from local.db.t_changelog_mixed_delete where p = 1")
        sql("insert into local.db.t_changelog_mixed_delete values (3, 'c', 3)")
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_mixed_delete")
        createChangelogView(
          "local.db.t_changelog_mixed_delete",
          "t_changelog_mixed_delete_changes",
          startSnapshotId,
          endSnapshotId)

        val query =
          """
            |select id, v, p, _change_type, _change_ordinal, _commit_snapshot_id
            |from t_changelog_mixed_delete_changes
            |order by id, _change_type
            |""".stripMargin
        var expected: Seq[Row] = Nil
        withSQLConf("spark.auron.enabled" -> "false") {
          expected = sql(query).collect().toSeq
        }
        assert(expected.exists(row => row.getString(3) == "DELETE"))
        assert(expected.exists(row => row.getString(3) == "INSERT"))
        withSQLConf(
          "spark.auron.enabled" -> "true",
          "spark.auron.enable.iceberg.scan" -> "true") {
          val df = sql(query)
          checkAnswer(df, expected)
          executedNativeIcebergTableScanExec(df)
        }
      }
    }
  }

  test("iceberg snapshot scan reports mixed file formats only for selected files") {
    val tableName = "local.db.t_mixed_formats"
    withTable(tableName) {
      sql(s"create table $tableName (id int, v string) using iceberg partitioned by (id)")
      sql(s"insert into $tableName values (1, 'parquet')")
      checkCachedPlanning(tableName, None)
      sql(s"alter table $tableName set tblproperties ('write.format.default' = 'orc')")
      sql(s"insert into $tableName values (2, 'orc')")

      val query = s"select * from $tableName"
      val scan = sql(query).queryExecution.sparkPlan.collectFirst { case s: BatchScanExec =>
        s
      }.get
      val tasks = scan.scan.toBatch.planInputPartitions().toSeq.flatMap(icebergScanTasks)
      val formats = tasks.collect { case task: FileScanTask => task.file().format() }
      assert(formats.toSet == Set(FileFormat.PARQUET, FileFormat.ORC), formats)
      checkScanFallback(query, mixedFormatsFallbackReason)
      checkCachedPlanning(tableName, Some(mixedFormatsFallbackReason))
      checkSparkAnswerAndOperator(s"$query where id = 1")
      checkSparkAnswerAndOperator(s"$query where id = 2")

      assert(IcebergScanSupport.plan(scan).isEmpty)
      assert(IcebergScanSupport.fallbackReason(scan).contains(mixedFormatsFallbackReason))
      val copied = IcebergScanSupport.withRuntimeFilters(scan, Seq(Literal(true)))
      assert(IcebergScanSupport.fallbackReason(copied).isEmpty)
      assert(IcebergScanSupport.plan(copied, useRuntimeFilters = true).isEmpty)
      assert(IcebergScanSupport.fallbackReason(copied).isEmpty)
      assert(IcebergScanSupport.plan(copied).isEmpty)
      assert(IcebergScanSupport.fallbackReason(copied).contains(mixedFormatsFallbackReason))
    }
  }

  test("iceberg changelog scan falls back for mixed file formats") {
    withTable("local.db.t_changelog_mixed_formats") {
      withTempView("t_changelog_mixed_formats_changes") {
        sql("""
              |create table local.db.t_changelog_mixed_formats (id int, v string)
              |using iceberg
              |tblproperties ('format-version' = '2')
              |""".stripMargin)
        sql("insert into local.db.t_changelog_mixed_formats values (0, 'seed')")
        val startSnapshotId = currentSnapshotId("local.db.t_changelog_mixed_formats")
        sql("insert into local.db.t_changelog_mixed_formats values (1, 'parquet')")
        sql("""
              |alter table local.db.t_changelog_mixed_formats
              |set tblproperties ('write.format.default' = 'orc')
              |""".stripMargin)
        sql("insert into local.db.t_changelog_mixed_formats values (2, 'orc')")
        val endSnapshotId = currentSnapshotId("local.db.t_changelog_mixed_formats")
        createChangelogView(
          "local.db.t_changelog_mixed_formats",
          "t_changelog_mixed_formats_changes",
          startSnapshotId,
          endSnapshotId)

        val query =
          """
            |select id, v, _change_type, _change_ordinal, _commit_snapshot_id
            |from t_changelog_mixed_formats_changes
            |order by id
            |""".stripMargin
        val changelogTasks = changelogScanTasks(query)
        assert(changelogTasks.forall(_.isInstanceOf[AddedRowsScanTask]), changelogTasks)
        val formats = changelogTasks.collect { case task: AddedRowsScanTask =>
          task.file().format()
        }
        assert(formats.toSet == Set(FileFormat.PARQUET, FileFormat.ORC), formats)
        checkScanFallback(query, mixedFormatsFallbackReason)
      }
    }
  }

  test("iceberg changelog metadata pruning runs before mixed-format fallback") {
    val tableName = "local.db.t_changelog_mixed_format_pruning"
    val viewName = "t_changelog_mixed_format_pruning_events"
    withTable(tableName) {
      withTempView(viewName) {
        sql(s"""
               |create table $tableName (id int, v string, p int)
               |using iceberg
               |partitioned by (p)
               |tblproperties ('format-version' = '2')
               |""".stripMargin)
        sql(s"insert into $tableName values (1, 'seed', 1)")
        val startSnapshotId = currentSnapshotId(tableName)
        sql(s"delete from $tableName where p = 1")
        sql(s"insert into $tableName values (2, 'p1', 2)")
        sql(s"insert into $tableName values (3, 'p2', 3)")
        sql(s"""
               |alter table $tableName
               |set tblproperties ('write.format.default' = 'orc')
               |""".stripMargin)
        sql(s"insert into $tableName values (4, 'orc', 4)")
        val endSnapshotId = currentSnapshotId(tableName)

        spark.read
          .option("start-snapshot-id", startSnapshotId)
          .option("end-snapshot-id", endSnapshotId)
          .table(s"$tableName.changes")
          .createOrReplaceTempView(viewName)

        val tasks = changelogScanTasks(
          s"select id, _change_type, _change_ordinal, _commit_snapshot_id from $viewName")
        assert(tasks.size == 4, tasks)
        val deleteTasks = tasks.collect { case task: DeletedDataFileScanTask => task }
        val addedTasks = tasks.collect { case task: AddedRowsScanTask => task }
        assert(deleteTasks.size == 1 && deleteTasks.forall(_.existingDeletes().isEmpty))
        assert(addedTasks.size == 3 && addedTasks.forall(_.deletes().isEmpty))
        assert(deleteTasks.map(_.file().format()) == Seq(FileFormat.PARQUET))
        assert(
          addedTasks.map(_.file().format()).groupBy(identity).map { case (format, grouped) =>
            format -> grouped.size
          } ==
            Map(FileFormat.PARQUET -> 2, FileFormat.ORC -> 1))

        def existsQuery(predicate: String): String =
          s"""
             |select c.id, c._change_type, c._change_ordinal, c._commit_snapshot_id
             |from $viewName c
             |where exists (
             |  select 1
             |  from values (1), (2), (3), (4) as w(id)
             |  where w.id = c.id and $predicate
             |)
             |""".stripMargin

        Seq(
          ("c._change_ordinal = 1", Seq(2), FileFormat.PARQUET, 1),
          ("c._change_ordinal in (0, 1)", Seq(1, 2), FileFormat.PARQUET, 2),
          ("c._change_ordinal = 3", Seq(4), FileFormat.ORC, 1),
          ("c._change_ordinal = 99", Seq.empty, FileFormat.PARQUET, 0)).foreach {
          case (predicate, expectedIds, expectedFormat, expectedTasks) =>
            val df =
              checkSparkAnswerAndOperator(existsQuery(predicate), nativeScanExpected = true)
            val nativeScan = executedNativeIcebergTableScanExec(df)
            assert(nativeScan.staticPlan.fileFormat == expectedFormat)
            assert(nativeScan.staticPlan.scanTasks.size == expectedTasks)
            assert(nativeScan.metrics("numFiles").value == expectedTasks)
            if (expectedTasks == 0) {
              assert(nativeScan.metrics("numPartitions").value == 0L)
            }
            assert(df.collect().map(_.getInt(0)).toSeq.sorted == expectedIds)
        }

        val mixedDf = checkSparkAnswerAndOperator(
          existsQuery("c._change_ordinal in (1, 3)"),
          nativeScanExpected = false)
        assert(mixedDf.collect().map(_.getInt(0)).toSeq.sorted == Seq(2, 4))
      }
    }
  }

  test("iceberg changelog metadata pruning preserves schema evolution and format checks") {
    val renameTable = "local.db.t_changelog_mixed_rename"
    val renameView = "t_changelog_mixed_rename_events"
    withTable(renameTable) {
      withTempView(renameView) {
        sql(s"""
               |create table $renameTable (id int, old_name string)
               |using iceberg
               |tblproperties ('format-version' = '2')
               |""".stripMargin)
        sql(s"insert into $renameTable values (0, 'seed')")
        val startSnapshotId = currentSnapshotId(renameTable)
        sql(s"insert into $renameTable values (1, 'parquet_before')")
        sql(s"alter table $renameTable rename column old_name to new_name")
        sql(s"""
               |alter table $renameTable
               |set tblproperties ('write.format.default' = 'orc')
               |""".stripMargin)
        sql(s"insert into $renameTable values (2, 'orc_after')")
        val endSnapshotId = currentSnapshotId(renameTable)

        spark.read
          .option("start-snapshot-id", startSnapshotId)
          .option("end-snapshot-id", endSnapshotId)
          .table(s"$renameTable.changes")
          .createOrReplaceTempView(renameView)

        def renameQuery(ordinal: Int): String =
          s"""
             |select c.id, c.new_name, c._change_type, c._change_ordinal
             |from $renameView c
             |where exists (
             |  select 1
             |  from values (1), (2) as w(id)
             |  where w.id = c.id and c._change_ordinal = $ordinal
             |)
             |""".stripMargin

        // Top-level rename still blocks native ORC execution when only ORC tasks remain.
        val orcDf = checkSparkAnswerAndOperator(renameQuery(1), nativeScanExpected = false)
        checkAnswer(orcDf, Seq(Row(2, "orc_after", "INSERT", 1)))

        // Parquet matches columns by field ID, so retaining only the Parquet task can run natively.
        val parquetDf = checkSparkAnswerAndOperator(renameQuery(0), nativeScanExpected = true)
        val parquetScan = executedNativeIcebergTableScanExec(parquetDf)
        assert(parquetScan.staticPlan.fileFormat == FileFormat.PARQUET)
        assert(parquetScan.staticPlan.scanTasks.size == 1)
        assert(parquetScan.metrics("numFiles").value == 1L)
        checkAnswer(parquetDf, Seq(Row(1, "parquet_before", "INSERT", 0)))
      }
    }

    val avroTable = "local.db.t_changelog_mixed_avro"
    val avroView = "t_changelog_mixed_avro_events"
    withTable(avroTable) {
      withTempView(avroView) {
        sql(s"""
               |create table $avroTable (id int, v string)
               |using iceberg
               |tblproperties ('format-version' = '2')
               |""".stripMargin)
        sql(s"insert into $avroTable values (0, 'seed')")
        val startSnapshotId = currentSnapshotId(avroTable)
        sql(s"insert into $avroTable values (1, 'parquet')")
        sql(s"""
               |alter table $avroTable
               |set tblproperties ('write.format.default' = 'avro')
               |""".stripMargin)
        sql(s"insert into $avroTable values (2, 'avro')")
        val endSnapshotId = currentSnapshotId(avroTable)

        spark.read
          .option("start-snapshot-id", startSnapshotId)
          .option("end-snapshot-id", endSnapshotId)
          .table(s"$avroTable.changes")
          .createOrReplaceTempView(avroView)

        val tasks = changelogScanTasks(s"select id, _change_type, _change_ordinal from $avroView")
        assert(
          tasks.collect { case task: AddedRowsScanTask => task.file().format() }.toSet ==
            Set(FileFormat.PARQUET, FileFormat.AVRO),
          tasks)

        def avroQuery(ordinal: Int): String =
          s"""
             |select c.id, c.v, c._change_type, c._change_ordinal
             |from $avroView c
             |where exists (
             |  select 1
             |  from values (1), (2) as w(id)
             |  where w.id = c.id and c._change_ordinal = $ordinal
             |)
             |""".stripMargin

        // Retaining only an unsupported Avro task must still fall back to Spark.
        val avroDf = checkSparkAnswerAndOperator(avroQuery(1), nativeScanExpected = false)
        checkAnswer(avroDf, Seq(Row(2, "avro", "INSERT", 1)))

        // Retaining only the Parquet task allows native execution.
        val parquetDf = checkSparkAnswerAndOperator(avroQuery(0), nativeScanExpected = true)
        val parquetScan = executedNativeIcebergTableScanExec(parquetDf)
        assert(parquetScan.staticPlan.fileFormat == FileFormat.PARQUET)
        assert(parquetScan.staticPlan.scanTasks.size == 1)
        assert(parquetScan.metrics("numFiles").value == 1L)
        checkAnswer(parquetDf, Seq(Row(1, "parquet", "INSERT", 0)))
      }
    }
  }

  test("iceberg scan falls back when reading unsupported metadata columns") {
    withTable("local.db.t4_pos") {
      sql("create table local.db.t4_pos using iceberg as select 1 as id, 'a' as v")
      withSQLConf("spark.auron.enabled" -> "true", "spark.auron.enable.iceberg.scan" -> "true") {
        val df = sql("select _pos from local.db.t4_pos")
        df.collect()
        val plan = df.queryExecution.executedPlan.toString()
        assert(!plan.contains("NativeIcebergTableScan"))
      }
    }
  }

  test("iceberg scan falls back for unsupported decimal types") {
    withTable("local.db.t5") {
      sql("create table local.db.t5 (id int, amount decimal(38, 10)) using iceberg")
      sql("insert into local.db.t5 values (1, 123.45)")
      val df = sql("select * from local.db.t5")
      checkAnswer(df, Seq(Row(1, new java.math.BigDecimal("123.4500000000"))))
      val plan = df.queryExecution.executedPlan.toString()
      assert(!plan.contains("NativeIcebergTableScan"))
      val neverConvertReasonTag: TreeNodeTag[String] = TreeNodeTag("auron.never.convert.reason")
      assert(
        collectFirst(df.queryExecution.executedPlan) { case batchScanExec: BatchScanExec =>
          batchScanExec.getTagValue(neverConvertReasonTag)
        }.get.get.equals(
          "Unsupported Iceberg scan schema. Unsupported fields/types: amount: decimal(38,10)."))
    }
  }

  test("iceberg scan falls back when delete files exist") {
    withTable("local.db.t_delete") {
      sql("""
            |create table local.db.t_delete (id int, v string)
            |using iceberg
            |tblproperties (
            |  'format-version' = '2',
            |  'write.delete.mode' = 'merge-on-read'
            |)
            |""".stripMargin)
      sql("insert into local.db.t_delete values (1, 'a')")
      addPositionDeleteFile("local.db.t_delete")
      sql("insert into local.db.t_delete values (2, 'b')")
      val icebergTable = Spark3Util.loadIcebergTable(spark, "local.db.t_delete")
      val scanTasks = icebergTable.newScan().planFiles()
      val hasDeletes =
        try {
          scanTasks
            .iterator()
            .asScala
            .exists(task => task.deletes() != null && !task.deletes().isEmpty)
        } finally {
          scanTasks.close()
        }
      assert(hasDeletes)
      val query = "select * from local.db.t_delete"
      checkAnswer(checkScanFallback(query, deleteFilesFallbackReason), Seq(Row(2, "b")))
      checkCachedPlanning("local.db.t_delete", Some(deleteFilesFallbackReason))
      sql("alter table local.db.t_delete set tblproperties ('write.format.default' = 'orc')")
      sql("insert into local.db.t_delete values (3, 'c')")
      checkScanFallback(query, deleteFilesFallbackReason)
    }
  }

  test("iceberg scan is disabled via spark.auron.enable.iceberg.scan") {
    withTable("local.db.t_disable") {
      sql("create table local.db.t_disable using iceberg as select 1 as id, 'a' as v")
      withSQLConf("spark.auron.enable.iceberg.scan" -> "false") {
        assert(
          !org.apache.auron.spark.configuration.SparkAuronConfiguration.ENABLE_ICEBERG_SCAN.get())
        val df = sql("select * from local.db.t_disable")
        df.collect()
        val plan = df.queryExecution.executedPlan.toString()
        assert(!plan.contains("NativeIcebergTableScan"))
      }
    }
  }

  private def addPositionDeleteFile(tableName: String): Unit = {
    val table = Spark3Util.loadIcebergTable(spark, tableName)
    val taskIterable = table.newScan().planFiles()
    val taskIter = taskIterable.iterator()
    if (!taskIter.hasNext) {
      taskIterable.close()
      return
    }

    try {
      val task = taskIter.next().asInstanceOf[FileScanTask]
      val deletePath =
        table.locationProvider().newDataLocation(s"delete-${UUID.randomUUID().toString}.parquet")
      val outputFile = table.io().newOutputFile(deletePath)
      val encryptedOutput = table.encryption().encrypt(outputFile)
      val appenderFactory = new GenericAppenderFactory(table.schema(), table.spec())
      val writer =
        appenderFactory.newPosDeleteWriter(encryptedOutput, FileFormat.PARQUET, task.partition())

      val delete = PositionDelete.create[Record]().set(task.file().location(), 0L, null)
      writer.write(delete)
      writer.close()

      val deleteFile = writer.toDeleteFile()
      table.newRowDelta().addDeletes(deleteFile).commit()
    } finally {
      taskIterable.close()
    }
  }

  private def createChangelogView(
      tableName: String,
      viewName: String,
      startSnapshotId: Long,
      endSnapshotId: Long): Unit = {
    val tableIdent = tableName.stripPrefix("local.")
    sql(s"""
         |CALL local.system.create_changelog_view(
         |  table => '$tableIdent',
         |  changelog_view => '$viewName',
         |  options => map(
         |    'start-snapshot-id', '$startSnapshotId',
         |    'end-snapshot-id', '$endSnapshotId'
         |  )
         |)
         |""".stripMargin)
  }

  private def rawChangelogScan(
      tableName: String,
      startSnapshotId: Long,
      endSnapshotId: Long,
      columns: Seq[String] = Nil): BatchScanExec = {
    val changes = spark.read
      .option("start-snapshot-id", startSnapshotId)
      .option("end-snapshot-id", endSnapshotId)
      .table(s"$tableName.changes")
    val df = if (columns.isEmpty) changes else changes.selectExpr(columns: _*)
    df.queryExecution.sparkPlan
      .collectFirst {
        case scan: BatchScanExec if isChangelogScan(scan.scan) => scan
      }
      .getOrElse {
        throw new AssertionError(s"Cannot find changelog BatchScanExec for table: $tableName")
      }
  }

  private def currentSnapshotId(tableName: String): Long =
    Spark3Util.loadIcebergTable(spark, tableName).currentSnapshot().snapshotId()

  private def checkSparkAnswerAndOperator(
      sqlText: String,
      nativeScanExpected: Boolean = true): DataFrame = {
    var expected: Seq[Row] = Nil
    withSQLConf("spark.auron.enabled" -> "false") {
      val iceberg = sql(sqlText)
      expected = iceberg.collect().toSeq
      val plan = iceberg.queryExecution.executedPlan.toString()
      assert(!plan.contains("NativeIcebergTableScan"), plan)
      assert(plan.contains("BatchScan"), plan)
    }

    var df: DataFrame = null
    withSQLConf("spark.auron.enabled" -> "true", "spark.auron.enable.iceberg.scan" -> "true") {
      df = sql(sqlText)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan.toString()
      assert(plan.contains("NativeIcebergTableScan") == nativeScanExpected, plan)
      if (!nativeScanExpected) {
        assert(plan.contains("BatchScan"), plan)
      }
    }
    df
  }

  private def checkNativeAnswerAndOperator(sqlText: String, expected: Seq[Row]): Unit = {
    withSQLConf("spark.auron.enabled" -> "true", "spark.auron.enable.iceberg.scan" -> "true") {
      val df = sql(sqlText)
      checkAnswer(df, expected)
      executedNativeIcebergTableScanExec(df)
    }
  }

  private def checkCachedPlanning(tableName: String, expectedReason: Option[String]): Unit = {
    val table = Spark3Util.loadIcebergTable(spark, tableName)
    val countingScan = new CountingSparkBatchQueryScan(spark, table)
    val scan = sql(s"select * from $tableName").queryExecution.sparkPlan.collectFirst {
      case s: BatchScanExec => s.copy(scan = countingScan)
    }.get
    val provider = new IcebergConvertProvider()
    assert(IcebergScanSupport.fallbackReason(scan).isEmpty)
    assert(countingScan.partitionPlans == 0)
    // With no runtime filters, both calls must share the base plan and its reason.
    assert(scan.runtimeFilters.isEmpty)
    val plan = IcebergScanSupport.plan(scan, useRuntimeFilters = true)
    assert(plan.isEmpty == expectedReason.isDefined)
    assert(countingScan.partitionPlans == 1)
    for (_ <- 1 to 2) {
      assert(IcebergScanSupport.plan(scan) == plan)
      assert(IcebergScanSupport.fallbackReason(scan) == expectedReason)
      assert(provider.isSupported(scan))
      expectedReason.foreach { reason =>
        assert(intercept[AssertionError](provider.convert(scan)).getMessage == reason)
      }
    }
    assert(countingScan.partitionPlans == 1)
  }

  private def checkScanFallback(query: String, expectedReason: String): DataFrame = {
    val df = checkSparkAnswerAndOperator(query, nativeScanExpected = false)
    val plan = df.queryExecution.executedPlan
    val scan = collectFirst(plan) { case s: BatchScanExec => s }.get
    val reason = scan.getTagValue(AuronConvertStrategy.neverConvertReasonTag)
    assert(reason.contains(expectedReason), s"$reason\n$plan")
    val nodes = AuronPlanDiagnostics.collect(plan)
    assert(
      nodes.exists(n =>
        n.name == scan.nodeName && n.status == "Fallback" && n.reason == expectedReason),
      nodes)
    df
  }

  private def checkNativeScanMetrics(
      df: DataFrame,
      expected: Seq[Row],
      expectedFiles: Long,
      expectedPartitions: Long,
      tableName: String = ""): Unit = {
    val nativeScan = executedNativeIcebergTableScanExec(df, tableName)
    val metricIds = Map(
      "numPartitions" -> nativeScan.metrics("numPartitions").id,
      "numFiles" -> nativeScan.metrics("numFiles").id)
    val driverMetricUpdates = new ConcurrentLinkedQueue[(Long, Long)]()
    val driverMetricUpdatesPosted = new CountDownLatch(1)
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case SparkListenerDriverAccumUpdates(_, updates) =>
          updates.foreach { case (metricId, value) =>
            driverMetricUpdates.add(metricId -> value)
          }
          val updatedMetricIds = driverMetricUpdates.iterator().asScala.map(_._1).toSet
          if (metricIds.values.forall(updatedMetricIds.contains)) {
            driverMetricUpdatesPosted.countDown()
          }
        case _ =>
      }
    }

    spark.sparkContext.addSparkListener(listener)
    try {
      checkAnswer(df, expected)
      assert(driverMetricUpdatesPosted.await(30, TimeUnit.SECONDS))
    } finally {
      spark.sparkContext.removeSparkListener(listener)
    }

    assert(nativeScan.metrics("numFiles").value == expectedFiles)
    assert(nativeScan.metrics("numPartitions").value == expectedPartitions)
    assert(nativeScan.executeNative().getNumPartitions == expectedPartitions)
    val driverMetricValues = driverMetricUpdates.iterator().asScala.toMap
    assert(driverMetricValues(metricIds("numFiles")) == expectedFiles)
    assert(driverMetricValues(metricIds("numPartitions")) == expectedPartitions)
  }

  private def checkNativeDppScan(
      df: DataFrame,
      expected: Seq[Row],
      tableName: String,
      expectedFiles: Long,
      expectedPartitions: Long): NativeIcebergTableScanExec = {
    checkAnswer(df, expected)

    val nativeScan = executedNativeIcebergTableScanExec(df, tableName)
    assert(nativeScan.runtimeFilters.nonEmpty, df.queryExecution.explainString(FormattedMode))
    assert(nativeScan.metrics("numFiles").value === expectedFiles)
    assert(nativeScan.metrics("numPartitions").value === expectedPartitions)

    val explain = df.queryExecution.explainString(FormattedMode)
    assert(explain.contains("NativeIcebergTableScan"), explain)
    assert(explain.toLowerCase(Locale.ROOT).contains("dynamicpruning"), explain)

    nativeScan
  }

  private def changelogScanTasks(sqlText: String): Seq[ChangelogScanTask] = {
    val scan = sql(sqlText).queryExecution.sparkPlan
      .collectFirst {
        case batchScan: BatchScanExec if isChangelogScan(batchScan.scan) =>
          batchScan
      }
      .getOrElse {
        throw new AssertionError(s"Cannot find changelog BatchScanExec for query: $sqlText")
      }

    val tasks =
      scan.scan.toBatch.planInputPartitions().toSeq.flatMap { partition =>
        icebergScanTasks(partition)
      }
    assert(tasks.forall(_.isInstanceOf[ChangelogScanTask]), tasks)
    tasks.collect { case task: ChangelogScanTask => task }
  }

  private def isChangelogScan(scan: org.apache.spark.sql.connector.read.Scan): Boolean =
    scan.getClass.getName == "org.apache.iceberg.spark.source.SparkChangelogScan"

  private def icebergScanTasks(partition: AnyRef): Seq[ScanTask] = {
    try {
      val taskGroupField = partition.getClass.getDeclaredField("taskGroup")
      taskGroupField.setAccessible(true)
      val taskGroup = taskGroupField.get(partition)

      val tasksMethod = taskGroup.getClass.getDeclaredMethod("tasks")
      tasksMethod.setAccessible(true)
      tasksMethod
        .invoke(taskGroup)
        .asInstanceOf[java.util.Collection[_]]
        .asScala
        .collect { case task: ScanTask =>
          task
        }
        .toSeq
    } catch {
      case NonFatal(t) =>
        throw new AssertionError(
          s"Cannot read Iceberg scan tasks from ${partition.getClass.getName}",
          t)
    }
  }

  private def icebergScanPlan(df: DataFrame) =
    df.queryExecution.sparkPlan.collectFirst { case scan: BatchScanExec =>
      IcebergScanSupport.plan(scan)
    }.flatten

  private def executedNativeIcebergTableScanExec(
      df: DataFrame,
      tableName: String = ""): NativeIcebergTableScanExec = {
    val plan = df.queryExecution.executedPlan match {
      case adaptive: AdaptiveSparkPlanExec => adaptive.executedPlan
      case other => other
    }
    val nativeScan = collectMaterializedPlans(plan).collectFirst {
      case scan: NativeIcebergTableScanExec
          if tableName.isEmpty || scan.basedScan.scan.description().contains(tableName) =>
        scan
    }
    assert(
      nativeScan.nonEmpty,
      s"""
         |No NativeIcebergTableScanExec found.
         |
         |Materialized plan:
         |${plan.treeString}
         |""".stripMargin)
    nativeScan.get
  }

  private def collectMaterializedPlans(plan: SparkPlan): Seq[SparkPlan] = {
    val actualPlan = plan match {
      case stage: QueryStageExec => stage.plan
      case other => other
    }
    actualPlan +: actualPlan.children.flatMap(collectMaterializedPlans)
  }

  test("native iceberg scan respects SinglePartition for global sort correctness") {
    withTable("local.db.t_global_sort") {
      sql("create table local.db.t_global_sort (id int, value string) using iceberg")
      sql("insert into local.db.t_global_sort values (4, 'd'), (1, 'a')")
      sql("insert into local.db.t_global_sort values (3, 'c'), (2, 'b')")

      val df = sql("select id, value from local.db.t_global_sort order by id")
      val result = df.collect().map(_.getInt(0)).toSeq
      assert(result === Seq(1, 2, 3, 4), s"Global ORDER BY must produce [1,2,3,4], got: $result")
      assert(df.queryExecution.executedPlan.toString().contains("NativeIcebergTableScan"))
      assert(df.rdd.getNumPartitions === 1)
    }
  }

  private def withImportedParquet(tableName: String)(f: Table => Unit): Unit = {
    withTable(tableName) {
      withTempDir { dir =>
        sql(s"""create table $tableName (id int, value string) using iceberg
               |tblproperties ('format-version' = '2')""".stripMargin)
        val path = new Path(dir.toURI.toString, "imported.parquet")
        val schema = MessageTypeParser.parseMessageType("""
            |message imported {
            |  required int32 id;
            |  optional binary value (UTF8);
            |}
            |""".stripMargin)
        val conf = spark.sessionState.newHadoopConf()
        val writer = ExampleParquetWriter.builder(path).withConf(conf).withType(schema).build()
        try {
          writer.write(
            new SimpleGroupFactory(schema).newGroup().append("id", 1).append("value", "old"))
        } finally {
          writer.close()
        }
        val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))
        try {
          assert(
            reader.getFooter.getFileMetaData.getSchema.getFields.asScala.forall(_.getId == null))
        } finally {
          reader.close()
        }
        sql(s"""CALL local.system.add_files(
               |  table => '${tableName.stripPrefix("local.")}',
               |  source_table => 'parquet.`${dir.toURI}`')""".stripMargin)
        val table = Spark3Util.loadIcebergTable(spark, tableName)
        val mapping = NameMappingParser.fromJson(table.properties().get(mappingProperty))
        assert(
          mapping.find("value").id().intValue() == table.schema().findField("value").fieldId())
        f(table)
      }
    }
  }

  private def checkNameMappingFallback(query: String, expected: Seq[Row]): Unit = {
    withSQLConf("spark.auron.enabled" -> "false") {
      val reference = sql(query)
      checkAnswer(reference, expected)
      val plan = reference.queryExecution.executedPlan.toString()
      assert(plan.contains("BatchScan") && !plan.contains("NativeIcebergTableScan"), plan)
    }
    withSQLConf("spark.auron.enabled" -> "true", "spark.auron.enable.iceberg.scan" -> "true") {
      val df = sql(query)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      assert(!plan.toString().contains("NativeIcebergTableScan"), plan)
      val reason = collectFirst(plan) { case scan: BatchScanExec =>
        scan.getTagValue(TreeNodeTag[String]("auron.never.convert.reason"))
      }.flatten
      assert(reason.contains(nameMappingFallbackReason), s"$reason\n$plan")
    }
  }

}
