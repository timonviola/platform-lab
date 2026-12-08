package com.papercompany.lakehouse.risk

import com.papercompany.lakehouse.common.SparkTestSession
import java.sql.Timestamp

class RiskTransformSpec extends SparkTestSession {

  import spark.implicits._

  private def ts(s: String) = Timestamp.valueOf(s)

  private val orders = Seq(
    ("ORD-1", "CUST-1", "FULFILLED", 100.0, "EUR", ts("2024-01-01 00:00:00")),
    ("ORD-2", "CUST-1", "FULFILLED", 105.0, "EUR", ts("2024-01-02 00:00:00")),
    ("ORD-3", "CUST-1", "FULFILLED", 95.0, "EUR", ts("2024-01-03 00:00:00")),
    ("ORD-4", "CUST-1", "FULFILLED", 110.0, "EUR", ts("2024-01-04 00:00:00")),
    // ORD-5 deliberately has no matching invoice/shipment below.
    ("ORD-5", "CUST-2", "CREATED", 50.0, "EUR", ts("2024-01-01 00:00:00"))
  ).toDF("order_id", "customer_id", "status", "total_amount", "currency", "occurred_at")

  private val invoices = Seq(
    ("INV-1", "ORD-1", "CUST-1", 100.0, "EUR", "PAID", ts("2024-01-01 01:00:00")),
    ("INV-2", "ORD-2", "CUST-1", 105.0, "EUR", "PAID", ts("2024-01-02 01:00:00")),
    ("INV-3", "ORD-3", "CUST-1", 95.0, "EUR", "PAID", ts("2024-01-03 01:00:00")),
    // wild outlier for CUST-1, every prior invoice was ~95-110
    ("INV-4", "ORD-4", "CUST-1", 5000.0, "EUR", "ISSUED", ts("2024-01-04 01:00:00")),
    // INV-5 references an order_id that doesn't exist (data-quality drift case)
    ("INV-5", "ORD-999", "CUST-2", 50.0, "EUR", "ISSUED", ts("2024-01-01 01:00:00"))
  ).toDF("invoice_id", "order_id", "customer_id", "amount", "currency", "status", "occurred_at")

  private val shipments = Seq(
    ("SHP-1", "ORD-1", "DHL", "DELIVERED", ts("2024-01-01 02:00:00")),
    ("SHP-2", "ORD-2", "UPS", "DISPATCHED", ts("2024-01-02 02:00:00"))
  ).toDF("shipment_id", "order_id", "carrier", "status", "occurred_at")

  "computeRiskFlags" should "left-join invoices to orders and shipments, preserving unmatched invoices" in {
    val result = RiskTransform.computeRiskFlags(orders, invoices, shipments)

    result.count() shouldBe 5
    val inv5 = result.filter($"invoice_id" === "INV-5").collect().head
    inv5.getAs[String]("order_status") shouldBe null
    inv5.getAs[String]("shipment_status") shouldBe null

    val inv1 = result.filter($"invoice_id" === "INV-1").collect().head
    inv1.getAs[String]("order_status") shouldBe "FULFILLED"
    inv1.getAs[String]("carrier") shouldBe "DHL"
  }

  it should "flag the wild outlier invoice as anomalous relative to the customer's rolling stats" in {
    val result = RiskTransform.computeRiskFlags(orders, invoices, shipments)
    val byId = result.collect().map(r => r.getAs[String]("invoice_id") -> r).toMap

    byId("INV-4").getAs[Boolean]("is_anomalous") shouldBe true
    byId("INV-4").getAs[Double]("risk_score") should be > 2.5

    byId("INV-1").getAs[Boolean]("is_anomalous") shouldBe false
    byId("INV-2").getAs[Boolean]("is_anomalous") shouldBe false
  }

  it should "not flag a customer's very first invoice (no stddev yet) as anomalous" in {
    val result = RiskTransform.computeRiskFlags(orders, invoices, shipments)
    val inv5 = result.filter($"invoice_id" === "INV-5").collect().head

    inv5.getAs[Boolean]("is_anomalous") shouldBe false
    inv5.getAs[Double]("risk_score") shouldBe 0.0
  }
}
