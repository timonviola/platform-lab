package com.papercompany.lakehouse.risk

import com.papercompany.lakehouse.common.SparkTestSession
import java.sql.Timestamp

class SilverMaterializerSpec extends SparkTestSession {

  "materializeLatest" should "keep only the latest row per entity by occurred_at" in {
    import spark.implicits._
    val bronze = Seq(
      ("e1", "ORD-1", "CREATED", Timestamp.valueOf("2024-01-01 00:00:00")),
      ("e2", "ORD-1", "FULFILLED", Timestamp.valueOf("2024-01-02 00:00:00")),
      ("e3", "ORD-2", "CREATED", Timestamp.valueOf("2024-01-01 00:00:00"))
    ).toDF("event_id", "entity_id", "status", "occurred_at")

    val silver = SilverMaterializer.materializeLatest(bronze, "entity_id", "occurred_at")

    silver.count() shouldBe 2
    val ord1 = silver.filter($"entity_id" === "ORD-1").collect().head
    ord1.getAs[String]("status") shouldBe "FULFILLED"
  }

  it should "break ties on event_id (descending) when occurred_at is identical" in {
    import spark.implicits._
    val sameTs = Timestamp.valueOf("2024-01-01 00:00:00")
    val bronze = Seq(
      ("e1", "ORD-1", "A", sameTs),
      ("e2", "ORD-1", "B", sameTs)
    ).toDF("event_id", "entity_id", "status", "occurred_at")

    val silver = SilverMaterializer.materializeLatest(bronze, "entity_id", "occurred_at")

    silver.count() shouldBe 1
    silver.collect().head.getAs[String]("status") shouldBe "B"
  }

  it should "pass through entities that have only a single bronze event untouched" in {
    import spark.implicits._
    val bronze = Seq(("e1", "ORD-1", "CREATED", Timestamp.valueOf("2024-01-01 00:00:00")))
      .toDF("event_id", "entity_id", "status", "occurred_at")

    val silver = SilverMaterializer.materializeLatest(bronze, "entity_id", "occurred_at")

    silver.count() shouldBe 1
  }
}
