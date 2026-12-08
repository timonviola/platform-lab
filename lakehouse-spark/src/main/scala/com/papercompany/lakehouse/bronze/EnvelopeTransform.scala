package com.papercompany.lakehouse.bronze

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{Column, DataFrame}

/** Pure(-ish) transform: canonical event envelope JSON string -> bronze row.
  *
  * Envelope shape (docs/contracts.md, frozen):
  *   { event_id, event_type, version, occurred_at, trace_id, source, payload }
  *
  * The envelope itself is schema-on-write (every field above is a typed
  * column). `payload` stays an opaque JSON string column (schema-on-read):
  * its per-event_type shape is owned by erp-core/event-backbone, not this
  * job, and letting it evolve additively without a bronze schema migration
  * is exactly the point of bronze being the raw/replayable layer. We do
  * promote `entity_id` (order_id / invoice_id / shipment_id) out of the
  * payload as a first-class column since it is the natural partition/dedupe
  * key for every downstream consumer.
  *
  * This is intentionally "the simple pattern": no joins, no aggregation, one
  * row in -> one row out, which is why it's unit-testable with plain
  * DataFrames of JSON strings and no actual Kafka/Iceberg involved.
  */
object EnvelopeTransform {

  /** Output columns, in order, matching the bronze Iceberg table schema. */
  val OutputColumns: Seq[String] = Seq(
    "event_id",
    "event_type",
    "version",
    "occurred_at",
    "trace_id",
    "source",
    "entity_id",
    "payload_json",
    "ingested_at"
  )

  /** @param raw            a DataFrame with one string column holding the raw
    *                       envelope JSON (e.g. Kafka's `value` column, cast to string)
    * @param jsonColumn     name of that column
    * @param entityKeyField payload field holding this topic's entity id,
    *                       e.g. "order_id" for erp.orders.v1
    */
  def parseEnvelopes(raw: DataFrame, jsonColumn: String, entityKeyField: String): DataFrame = {
    val json: Column = col(jsonColumn)
    raw
      .select(json.as("json"))
      .withColumn("event_id", get_json_object(col("json"), "$.event_id"))
      .withColumn("event_type", get_json_object(col("json"), "$.event_type"))
      .withColumn("version", get_json_object(col("json"), "$.version").cast("long"))
      .withColumn("occurred_at", to_timestamp(get_json_object(col("json"), "$.occurred_at")))
      .withColumn("trace_id", get_json_object(col("json"), "$.trace_id"))
      .withColumn("source", get_json_object(col("json"), "$.source"))
      .withColumn("payload_json", get_json_object(col("json"), "$.payload"))
      .withColumn("entity_id", get_json_object(col("payload_json"), s"$$.$entityKeyField"))
      .withColumn("ingested_at", current_timestamp())
      // Malformed/invalid envelopes (missing event_id, or payload missing the
      // entity key) are dropped rather than ingested (TODO: route them to
      // erp.dlq.v1 instead).
      .filter(col("event_id").isNotNull && col("event_type").isNotNull && col("entity_id").isNotNull)
      .select(OutputColumns.map(col): _*)
  }
}
