/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.hudi.functional

import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.common.config.HoodieMetadataConfig
import org.apache.hudi.common.schema.HoodieSchema
import org.apache.hudi.common.table.timeline.versioning.v2.ActiveTimelineV2
import org.apache.hudi.metadata.HoodieBackedTableMetadata
import org.apache.hudi.testutils.HoodieSparkClientTestBase

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Configurator
import org.apache.spark.sql.{Row, SaveMode, SparkSession}
import org.apache.spark.sql.types.{ArrayType, FloatType, LongType, MetadataBuilder, StringType, StructField, StructType}
import org.junit.jupiter.api.{AfterEach, BeforeEach, Test}
import org.junit.jupiter.api.Assertions.{assertEquals, assertFalse, assertTrue}

import java.util.concurrent.CopyOnWriteArrayList

import scala.collection.JavaConverters._

/**
 * The record-index arbiter of an approximate `hudi_vector_search` is skipped while no write has completed since
 * the index generation was built, with the same result as running it, and decided without any extra timeline
 * load; any later write brings it back.
 */
class TestVectorSearchArbiterSkip extends HoodieSparkClientTestBase {

  private val IndexName = "vec_skip"
  private val NumClusters = 2
  private val SkipKey = "hoodie.vector.search.arbiter.skip.unchanged.enabled"

  private val Rows = Seq(
    Row("left-1", 1L, Seq(-10.0f, -9.8f), "left"),
    Row("left-2", 1L, Seq(-9.7f, -10.0f), "left"),
    Row("right-1", 1L, Seq(10.0f, 9.8f), "right"),
    Row("right-2", 1L, Seq(9.7f, 10.0f), "right"),
    Row("right-3", 1L, Seq(10.3f, 10.2f), "right"))
  private val Query = Array(10.2, 10.1)

  private var spark: SparkSession = _

  @BeforeEach
  override def setUp(): Unit = {
    initPath()
    initSparkContexts()
    spark = sqlContext.sparkSession
    spark.sql("set hoodie.write.lock.provider = org.apache.hudi.client.transaction.lock.InProcessLockProvider")
    initHoodieStorage()
  }

  @AfterEach
  override def tearDown(): Unit = {
    cleanupSparkContexts()
    cleanupFileSystem()
  }

  @Test
  def skipsOnAnUnchangedTableWithTheArbitersResultAndNoExtraTimelineLoad(): Unit = {
    val (name, _) = createIndexedTable("unchanged")
    search(name) // warm the planning context, so both measured searches below are warm

    spark.conf.set(SkipKey, "true")
    val (skipped, skippedRun) = capture(search(name))
    spark.conf.set(SkipKey, "false")
    val (ran, ranRun) = capture(search(name))
    spark.conf.unset(SkipKey)

    assertEquals(Seq("skipped"), skippedRun.arbiter.asScala.toSeq)
    assertEquals(0, skippedRun.recordIndexLookups.size, "a skipped arbiter does no record-index lookup")
    assertEquals(Seq("ran"), ranRun.arbiter.asScala.toSeq)
    assertTrue(ranRun.recordIndexLookups.size > 0)
    assertEquals(ran, skipped, "skipping must return what the arbiter returns")
    assertTrue(skippedRun.timelineLoads.size <= ranRun.timelineLoads.size,
      s"the skip decision loads no timeline: ${skippedRun.timelineLoads.size} vs ${ranRun.timelineLoads.size}")
  }

  @Test
  def runsAfterAnUpsertAndStillServesTheRow(): Unit = {
    val (name, path) = createIndexedTable("upserted")
    write(name, path, Seq(Row("right-3", 2L, Seq(10.3f, 10.2f), "right-updated")))
    val (results, run) = capture(search(name))

    assertEquals(Seq("ran"), run.arbiter.asScala.toSeq)
    assertTrue(results.map(_._1).contains("right-3"))
  }

  @Test
  def runsAfterADeleteAndExcludesTheDeletedRow(): Unit = {
    val (name, _) = createIndexedTable("deleted")
    val before = search(name).map(_._1)
    assertTrue(before.contains("right-3"))
    spark.sql(s"delete from $name where id = 'right-3'")
    spark.catalog.refreshTable(name)
    val (results, run) = capture(search(name))

    assertEquals(Seq("ran"), run.arbiter.asScala.toSeq)
    assertFalse(results.map(_._1).contains("right-3"))
  }

  // ---- fixture -------------------------------------------------------------------------------------------

  private def createIndexedTable(suffix: String): (String, String) = {
    val name = s"vector_arbiter_skip_$suffix"
    val path = s"$basePath/$name"
    spark.sql(
      s"""
         |CREATE TABLE $name (id STRING, ts BIGINT, embedding VECTOR(2), label STRING) USING hudi
         |OPTIONS (
         |  primaryKey = 'id',
         |  preCombineField = 'ts',
         |  type = 'cow',
         |  hoodie.metadata.enable = 'true',
         |  hoodie.metadata.global.record.level.index.enable = 'true'
         |)
         |LOCATION '$path'
         |""".stripMargin)
    write(name, path, Rows)
    val options = Map("vector.metric" -> "l2", "vector.rabitq.bits" -> "4", "vector.num_clusters" -> NumClusters.toString,
      "vector.max_iter" -> "10", "vector.rabitq.seed" -> "42").map { case (k, v) => s"`$k` = '$v'" }.mkString(", ")
    spark.sql(s"CREATE INDEX $IndexName ON $name USING VECTOR (embedding) OPTIONS ($options)")
    (name, path)
  }

  private def write(name: String, path: String, rows: Seq[Row]): Unit = {
    val vectorMetadata = new MetadataBuilder().putString(HoodieSchema.TYPE_METADATA_FIELD, "VECTOR(2)").build()
    val schema = StructType(Seq(
      StructField("id", StringType, nullable = false),
      StructField("ts", LongType, nullable = false),
      StructField("embedding", ArrayType(FloatType, containsNull = false), nullable = true, vectorMetadata),
      StructField("label", StringType, nullable = false)))
    spark.createDataFrame(spark.sparkContext.parallelize(rows, 1), schema)
      .write.format("hudi")
      .options(Map(
        TABLE_NAME.key -> name,
        TABLE_TYPE.key -> "COPY_ON_WRITE",
        RECORDKEY_FIELD.key -> "id",
        PRECOMBINE_FIELD.key -> "ts",
        HoodieMetadataConfig.ENABLE.key -> "true",
        HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_ENABLE_PROP.key -> "true",
        // A record index of several file groups, so each lookup is a distributed read that logs its key grouping.
        HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MIN_FILE_GROUP_COUNT_PROP.key -> "4",
        HoodieMetadataConfig.GLOBAL_RECORD_LEVEL_INDEX_MAX_FILE_GROUP_COUNT_PROP.key -> "4",
        "hoodie.write.lock.provider" -> "org.apache.hudi.client.transaction.lock.InProcessLockProvider"))
      .mode(SaveMode.Append)
      .save(path)
    spark.catalog.refreshTable(name)
  }

  private def search(name: String): Seq[(String, Double)] =
    spark.sql(
      s"""
         |SELECT _hoodie_record_key AS id, _hudi_distance
         |FROM hudi_vector_search('$name', 'embedding', ${Query.mkString("ARRAY(", ",", ")")}, 3, 'l2',
         |  'ivf_rabitq_mdt', 'vector.query.nprobes=$NumClusters,vector.query.mode=approximate')
         |""".stripMargin)
      .collect()
      .map(row => row.getAs[String]("id") -> row.getAs[Double]("_hudi_distance"))
      .sortBy { case (key, distance) => (distance, key) }
      .toSeq

  private case class Run(arbiter: java.util.List[String], recordIndexLookups: java.util.List[String],
                         timelineLoads: java.util.List[String])

  private val PlannerFrames = Seq("IvfRaBitQMdtSearchAlgorithm", "HoodieVectorSearchPlanBuilder")

  /** What the planner logged while `body` ran: the arbiter field, record-index lookups and timeline loads. */
  private def capture[T](body: => T): (T, Run) = {
    val run = Run(new CopyOnWriteArrayList[String](), new CopyOnWriteArrayList[String](), new CopyOnWriteArrayList[String]())
    val appender = new AbstractAppender("ArbiterSkipCapture", null, null, false, null) {
      override def append(event: LogEvent): Unit = {
        val message = event.getMessage.getFormattedMessage
        // The plan's summary line, not its "[vector_search][approximate][arbiter]" exclusions line.
        if (message.startsWith("[vector_search][approximate] ")) {
          val field = "arbiter=(\\w+)".r.findFirstMatchIn(message).map(_.group(1)).getOrElse("missing")
          run.arbiter.add(field)
        } else if (message.startsWith("Repartitioning keys for partition record_index")) {
          run.recordIndexLookups.add(message)
        } else if (message.startsWith("Loaded instants upto") && Thread.currentThread.getStackTrace.exists(frame =>
          PlannerFrames.exists(planner => frame.getClassName.contains(planner)))) {
          run.timelineLoads.add(message)
        }
      }
    }
    val loggerNames = Seq("org.apache.spark.sql.hudi.analysis.HoodieVectorSearchPlanBuilder$",
      "org.apache.spark.sql.hudi.analysis.IvfRaBitQMdtSearchAlgorithm$", classOf[HoodieBackedTableMetadata].getName,
      classOf[ActiveTimelineV2].getName)
    val loggers = loggerNames.map(name => LogManager.getLogger(name).asInstanceOf[Logger])
    val previousLevels = loggers.map(_.getLevel)
    loggerNames.foreach(name => Configurator.setLevel(name,
      if (name == classOf[ActiveTimelineV2].getName) Level.DEBUG else Level.INFO))
    appender.start()
    loggers.foreach(_.addAppender(appender))
    val result = try body finally {
      loggers.foreach(_.removeAppender(appender))
      appender.stop()
      loggerNames.zip(previousLevels).foreach { case (name, level) => Configurator.setLevel(name, level) }
    }
    (result, run)
  }
}
