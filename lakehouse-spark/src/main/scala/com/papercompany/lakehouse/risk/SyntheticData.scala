package com.papercompany.lakehouse.risk

import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Generates a scaled-up synthetic **bronze-shaped** dataset standing in for
  * what BronzeIngest would have appended from Kafka, so RiskAnalytics's
  * inlined silver-materialization step (SilverMaterializer) and its
  * compute-intensive join/window stage both have meaningful row counts,
  * independent of whatever tiny amount of seed data erp-core happens
  * to have produced by demo time.
  *
  * Each entity gets TWO bronze "events" (an initial state and a later
  * update, like `order.created` -> `order.updated`) at different
  * `occurred_at` timestamps, specifically so SilverMaterializer's
  * "keep latest per entity" dedup logic has work to do - if every
  * entity had exactly one bronze row, dedup would be a no-op and wouldn't
  * prove anything. Deterministic (fixed seed) so local runs and tests are
  * reproducible.
  */
object SyntheticData {

  private def twoEventsPerEntity(base: DataFrame): DataFrame =
    base.withColumn("version_idx", explode(array(lit(0), lit(1))))

  def generateBronzeOrders(spark: SparkSession, numOrders: Long, numCustomers: Long, seed: Long = 42L): DataFrame = {
    import spark.implicits._
    val base = spark
      .range(0, numOrders)
      .withColumn("entity_id", concat(lit("ORD-"), $"id"))
      .withColumn("customer_id", concat(lit("CUST-"), (rand(seed) * numCustomers).cast("long")))
      .withColumn("final_status", element_at(array(lit("FULFILLED"), lit("CANCELLED")), (($"id" % 2L) + 1L).cast("int")))
      .withColumn("total_amount", round(rand(seed + 1) * 2000 + 10, 2))
      .withColumn("base_occurred_at", (current_timestamp().cast("long") - ($"id" % 1000000L) - 2000000L).cast("timestamp"))

    twoEventsPerEntity(base)
      .withColumn("event_id", concat($"entity_id", lit("-v"), $"version_idx"))
      .withColumn("status", when($"version_idx" === 0, lit("CREATED")).otherwise($"final_status"))
      .withColumn("occurred_at", $"base_occurred_at" + ($"version_idx".cast("long") * expr("INTERVAL 1 HOURS")))
      .select($"event_id", $"entity_id", $"customer_id", $"status", $"total_amount", lit("EUR").as("currency"), $"occurred_at")
  }

  /** Invoice amounts are *mostly* close to the matching order's total_amount
    * but a small injected fraction are wild outliers, so the z-score
    * anomaly logic in `RiskTransform` has known outliers (~2%) to find.
    */
  def generateBronzeInvoices(spark: SparkSession, silverOrders: DataFrame, seed: Long = 42L): DataFrame = {
    import spark.implicits._
    val base = silverOrders
      .withColumn("entity_id", concat(lit("INV-"), row_number().over(Window.orderBy(monotonically_increasing_id()))))
      .withColumn("is_outlier", rand(seed + 2) < 0.02)
      .withColumn(
        "final_amount",
        round(
          when($"is_outlier", $"total_amount" * (lit(5.0) + rand(seed + 3) * 10.0))
            .otherwise($"total_amount" * (lit(0.95) + rand(seed + 4) * 0.1)),
          2
        )
      )
      .withColumn("base_occurred_at", $"occurred_at" + expr("INTERVAL 1 DAYS"))

    twoEventsPerEntity(base)
      .withColumn("event_id", concat($"entity_id", lit("-v"), $"version_idx"))
      .withColumn("status", when($"version_idx" === 0, lit("ISSUED")).otherwise(lit("PAID")))
      .withColumn("occurred_at", $"base_occurred_at" + ($"version_idx".cast("long") * expr("INTERVAL 1 HOURS")))
      .select($"event_id", $"entity_id", $"order_id", $"customer_id", $"final_amount".as("amount"), lit("EUR").as("currency"), $"status", $"occurred_at")
  }

  def generateBronzeShipments(spark: SparkSession, silverOrders: DataFrame, seed: Long = 42L): DataFrame = {
    import spark.implicits._
    val base = silverOrders
      .withColumn("entity_id", concat(lit("SHP-"), row_number().over(Window.orderBy(monotonically_increasing_id()))))
      .withColumn("carrier_idx", (rand(seed + 5) * 3).cast("int"))
      .withColumn("base_occurred_at", $"occurred_at" + expr("INTERVAL 2 DAYS"))

    twoEventsPerEntity(base)
      .withColumn("event_id", concat($"entity_id", lit("-v"), $"version_idx"))
      .withColumn("carrier", element_at(array(lit("DHL"), lit("UPS"), lit("DPD")), $"carrier_idx" + 1))
      .withColumn("status", when($"version_idx" === 0, lit("DISPATCHED")).otherwise(lit("DELIVERED")))
      .withColumn("occurred_at", $"base_occurred_at" + ($"version_idx".cast("long") * expr("INTERVAL 1 HOURS")))
      .select($"event_id", $"entity_id", $"order_id", $"carrier", $"status", $"occurred_at")
  }
}
