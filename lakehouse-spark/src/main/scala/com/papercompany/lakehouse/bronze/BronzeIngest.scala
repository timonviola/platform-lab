package com.papercompany.lakehouse.bronze

import com.papercompany.lakehouse.common.{CatalogConfig, Telemetry}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}

/** Job 1: "simple pattern" — Structured Streaming, Kafka -> Iceberg bronze
  * append, one row per event, no joins/aggregations. Runs as a long-lived
  * streaming query (see k8s/base/lakehouse-spark/bronze-ingest-sparkapplication.yaml).
  *
  * Reads `erp.orders.v1` / `erp.invoices.v1` / `erp.shipments.v1` from
  * Redpanda and appends as-is (schema-on-write for the envelope,
  * schema-on-read for `payload`) into `paper_company.bronze.orders` /
  * `.invoices` / `.shipments`.
  */
object BronzeIngest {

  /** topic -> (bronze table name, payload field holding the entity id) */
  val TopicTableMap: Seq[(String, String, String)] = Seq(
    ("erp.orders.v1", "orders", "order_id"),
    ("erp.invoices.v1", "invoices", "invoice_id"),
    ("erp.shipments.v1", "shipments", "shipment_id")
  )

  def main(args: Array[String]): Unit = {
    val brokers = sys.env.getOrElse("KAFKA_BROKERS", "redpanda.streaming.svc.cluster.local:9092")
    val checkpointRoot = sys.env.getOrElse("CHECKPOINT_ROOT", "/checkpoints/bronze-ingest")

    val builder = SparkSession.builder().appName("bronze-ingest")
    CatalogConfig.configureRestCatalog(builder)
    val spark = builder.getOrCreate()

    val otel = Telemetry.init()
    sys.addShutdownHook(Telemetry.shutdown(otel))
    spark.streams.addListener(
      new SourceLagListener(otel, TopicTableMap.map { case (topic, table, _) => queryName(table) -> topic }.toMap)
    )

    ensureNamespaceAndTables(spark)

    val queries: Seq[StreamingQuery] = TopicTableMap.map { case (topic, table, entityKey) =>
      startTopicStream(spark, brokers, topic, table, entityKey, s"$checkpointRoot/$table")
    }

    spark.streams.awaitAnyTermination()
    queries.foreach(_.awaitTermination())
  }

  /** Stable query name: Spark's streaming metrics source and the
    * PrometheusServlet series are keyed by it (the query id would also be
    * stable via the checkpoint, but is opaque on a dashboard).
    */
  def queryName(table: String): String = s"bronze_$table"

  /** Creates the bronze namespace/tables if they don't exist yet. Bronze
    * tables are intentionally unpartitioned beyond day(occurred_at) — bronze
    * is the raw/replayable layer, query performance is a silver/gold concern.
    */
  def ensureNamespaceAndTables(spark: SparkSession): Unit = {
    spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ${CatalogConfig.CatalogName}.bronze")
    TopicTableMap.foreach { case (_, table, _) =>
      spark.sql(s"""
        CREATE TABLE IF NOT EXISTS ${CatalogConfig.table("bronze", table)} (
          event_id STRING,
          event_type STRING,
          version BIGINT,
          occurred_at TIMESTAMP,
          trace_id STRING,
          source STRING,
          entity_id STRING,
          payload_json STRING,
          ingested_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(occurred_at))
      """)
    }
  }

  def startTopicStream(
      spark: SparkSession,
      brokers: String,
      topic: String,
      table: String,
      entityKey: String,
      checkpointLocation: String
  ): StreamingQuery = {
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", brokers)
      .option("subscribe", topic)
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS json")

    val bronze = EnvelopeTransform.parseEnvelopes(raw, "json", entityKey)

    bronze.writeStream
      .queryName(queryName(table))
      .format("iceberg")
      .outputMode("append")
      .option("checkpointLocation", checkpointLocation)
      .option("fanout-enabled", "true")
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .toTable(CatalogConfig.table("bronze", table))
  }
}
