package com.papercompany.lakehouse.bronze

import com.papercompany.lakehouse.common.SparkTestSession

class EnvelopeTransformSpec extends SparkTestSession {

  private val validOrderCreated =
    """{"event_id":"e1","event_type":"order.created","version":1,
      | "occurred_at":"2024-01-01T00:00:00Z","trace_id":"t1","source":"erp-core",
      | "payload":{"order_id":"ORD-1","customer_id":"CUST-9","status":"CREATED","total_amount":42.5}}"""
      .stripMargin.replaceAll("\n", "")

  private val validOrderUpdated =
    """{"event_id":"e2","event_type":"order.updated","version":1,
      | "occurred_at":"2024-01-02T00:00:00Z","source":"erp-core",
      | "payload":{"order_id":"ORD-1","status":"FULFILLED","total_amount":42.5}}"""
      .stripMargin.replaceAll("\n", "")

  private val missingEntityId =
    """{"event_id":"e3","event_type":"order.created","version":1,
      | "occurred_at":"2024-01-01T00:00:00Z","source":"erp-core","payload":{"status":"CREATED"}}"""
      .stripMargin.replaceAll("\n", "")

  private val missingEventId =
    """{"event_type":"order.created","version":1,"occurred_at":"2024-01-01T00:00:00Z",
      | "source":"erp-core","payload":{"order_id":"ORD-2"}}"""
      .stripMargin.replaceAll("\n", "")

  "parseEnvelopes" should "promote entity_id from the payload and keep the envelope fields" in {
    import spark.implicits._
    val raw = Seq(validOrderCreated).toDF("json")

    val bronze = EnvelopeTransform.parseEnvelopes(raw, "json", "order_id")
    val row = bronze.collect().head

    row.getAs[String]("event_id") shouldBe "e1"
    row.getAs[String]("event_type") shouldBe "order.created"
    row.getAs[Long]("version") shouldBe 1L
    row.getAs[String]("entity_id") shouldBe "ORD-1"
    row.getAs[String]("trace_id") shouldBe "t1"
    row.getAs[String]("payload_json") should include("\"total_amount\":42.5")
  }

  it should "produce one row per event, both events for the same entity preserved (bronze is append-only)" in {
    import spark.implicits._
    val raw = Seq(validOrderCreated, validOrderUpdated).toDF("json")

    val bronze = EnvelopeTransform.parseEnvelopes(raw, "json", "order_id")

    bronze.count() shouldBe 2
    bronze.select("entity_id").distinct().count() shouldBe 1
  }

  it should "drop envelopes whose payload is missing the entity id field" in {
    import spark.implicits._
    val raw = Seq(validOrderCreated, missingEntityId).toDF("json")

    val bronze = EnvelopeTransform.parseEnvelopes(raw, "json", "order_id")

    bronze.count() shouldBe 1
    bronze.collect().head.getAs[String]("event_id") shouldBe "e1"
  }

  it should "drop envelopes missing required fields like event_id" in {
    import spark.implicits._
    val raw = Seq(validOrderCreated, missingEventId).toDF("json")

    val bronze = EnvelopeTransform.parseEnvelopes(raw, "json", "order_id")

    bronze.count() shouldBe 1
  }

  it should "tolerate missing optional fields like trace_id" in {
    import spark.implicits._
    val raw = Seq(validOrderUpdated).toDF("json")

    val bronze = EnvelopeTransform.parseEnvelopes(raw, "json", "order_id")
    val row = bronze.collect().head

    row.getAs[String]("trace_id") shouldBe null
    row.getAs[String]("entity_id") shouldBe "ORD-1"
  }
}
