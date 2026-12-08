package com.papercompany.lakehouse.risk

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** The compute-intensive core of RiskAnalytics: a multi-way join across
  * silver orders/invoices/shipments, followed by per-customer rolling
  * (expanding) statistics and a z-score anomaly flag.
  *
  * `z_score` threshold: an invoice amount more than 2.5 standard deviations
  * from that customer's rolling mean (computed from every *prior* invoice for
  * that customer, ordered by time, explicitly excluding the current row - see
  * the window spec below for why) is flagged `is_anomalous`. `risk_score` is
  * `abs(z_score)` (0.0 when a customer doesn't have at least two prior
  * invoices yet, i.e. no stddev is defined).
  */
object RiskTransform {

  /** Number of output shuffle partitions for the repartition() call below.
    * Kept small and deterministic for a kind-cluster/demo scale dataset;
    * in production this would scale with distinct customer_id
    * cardinality (roughly 2-4x the number of executor cores).
    */
  val RiskPartitionCount = 8

  /** @param orders    silver.orders-shaped: order_id, customer_id, status, total_amount, currency, occurred_at
    * @param invoices  silver.invoices-shaped: invoice_id, order_id, customer_id, amount, currency, status, occurred_at
    * @param shipments silver.shipments-shaped: shipment_id, order_id, carrier, status, occurred_at
    */
  def computeRiskFlags(orders: DataFrame, invoices: DataFrame, shipments: DataFrame): DataFrame = {
    val i = invoices.as("i")
    val o = orders.as("o")
    val s = shipments.as("s")

    // Multi-way join: invoices is the "fact" we're scoring, left-joined to
    // orders (for order status/context) and shipments (for fulfillment
    // context) via order_id. Left joins on purpose: a legitimate invoice can
    // exist before its shipment is dispatched, or (data-quality case) point
    // at an order that's missing/late - we still want to score the invoice,
    // just with nulls for the missing side rather than silently dropping it.
    val joined = i
      .join(o, col("i.order_id") === col("o.order_id"), "left")
      .join(s, col("i.order_id") === col("s.order_id"), "left")
      .select(
        col("i.invoice_id").as("invoice_id"),
        col("i.order_id").as("order_id"),
        col("i.customer_id").as("customer_id"),
        col("i.amount").as("invoice_amount"),
        col("i.status").as("invoice_status"),
        col("i.occurred_at").as("invoice_occurred_at"),
        col("o.status").as("order_status"),
        col("o.total_amount").as("order_total_amount"),
        col("s.shipment_id").as("shipment_id"),
        col("s.carrier").as("carrier"),
        col("s.status").as("shipment_status")
      )

    // repartition() justification: every window function below partitions
    // by customer_id, which requires all of a customer's rows co-located in
    // a single task/partition. Left join output partitioning here is
    // whatever the two SortMergeJoins produced (driven by
    // spark.sql.shuffle.partitions, decoupled from customer_id locality and
    // typically much higher-cardinality than our customer count). Explicitly
    // hash-repartitioning on customer_id *before* the window stage means
    // Catalyst only needs one shuffle (this one) to get customer-local data,
    // instead of the join's shuffle plus a second implicit shuffle inside
    // the WindowExec; it also lets us pick the output partition count
    // explicitly (RiskPartitionCount) rather than inheriting
    // shuffle.partitions' default of 200, which would badly over-partition
    // a demo-scale customer set and waste task-scheduling overhead.
    val repartitioned = joined.repartition(RiskPartitionCount, col("customer_id"))

    // rowsBetween(unboundedPreceding, -1): EXCLUDES the current
    // row from its own mean/stddev. Including it (unboundedPreceding ->
    // currentRow) would let a wild outlier pull itself into its own
    // baseline, diluting the stddev and masking exactly the anomaly we're
    // trying to detect - the z-score must compare each invoice against the
    // customer's *prior* history, not a baseline that already contains it.
    val customerWindow = Window
      .partitionBy("customer_id")
      .orderBy("invoice_occurred_at")
      .rowsBetween(Window.unboundedPreceding, -1)

    repartitioned
      .withColumn("rolling_mean", avg("invoice_amount").over(customerWindow))
      .withColumn("rolling_stddev", stddev("invoice_amount").over(customerWindow))
      .withColumn(
        "z_score",
        when(
          col("rolling_stddev").isNotNull && col("rolling_stddev") > 0.0,
          (col("invoice_amount") - col("rolling_mean")) / col("rolling_stddev")
        ).otherwise(lit(0.0))
      )
      .withColumn("risk_score", abs(col("z_score")))
      .withColumn("is_anomalous", col("risk_score") > 2.5)
      .drop("z_score")
  }
}
