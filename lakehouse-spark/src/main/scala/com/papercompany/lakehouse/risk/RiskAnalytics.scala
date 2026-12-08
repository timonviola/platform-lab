package com.papercompany.lakehouse.risk

import com.papercompany.lakehouse.common.{CatalogConfig, Telemetry}
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import io.opentelemetry.api.trace.{StatusCode, Tracer}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, SparkSession}

/** Job 2: "compute-intensive pattern" — batch job, run on demand or on a
  * schedule (see k8s/base/lakehouse-spark/risk-analytics-sparkapplication.yaml).
  *
  * Silver materialization is currently inlined here for simplicity (dedupe
  * bronze to latest-state-per-entity via SilverMaterializer); in a more
  * mature pipeline this would be its own scheduled job sitting between
  * BronzeIngest and RiskAnalytics, writing `silver.*` independently of
  * whatever reads it. We inline it here because, at demo time, nothing else
  * in this repo populates `silver.*` yet, and this job needs it to exist.
  *
  * The distributed-compute work is `RiskTransform.computeRiskFlags`:
  * a multi-way join across orders/invoices/shipments, a customer_id
  * repartition to make the subsequent per-customer window functions
  * shuffle-efficient, and windowed rolling mean/stddev + z-score anomaly
  * scoring. Because nothing in this demo's erp-core seed data is anywhere
  * near big enough to make that interesting, this job also generates its
  * own scaled-up synthetic dataset (SyntheticData) rather than relying on
  * the small volume of ERP data that exists.
  */
object RiskAnalytics {

  final val JobName = "risk-analytics"

  /** Row counts of one run, reported as span attributes and OTLP metrics. */
  final case class RunStats(
      silverRows: Map[String, Long],
      riskFlagRows: Long,
      anomalies: Long,
      stageSeconds: Double
  )

  def main(args: Array[String]): Unit = {
    val numOrders = sys.env.get("SYNTHETIC_ORDER_COUNT").map(_.toLong).getOrElse(60000L)
    val numCustomers = sys.env.get("SYNTHETIC_CUSTOMER_COUNT").map(_.toLong).getOrElse(500L)
    val localMode = sys.env.get("CATALOG_MODE").contains("local")

    val builder = SparkSession.builder().appName("risk-analytics")
    if (localMode) {
      // Local verification only - see README.md "Local verification". Uses
      // Iceberg's Hadoop catalog against a local directory instead of
      // Lakekeeper's REST catalog, so this job can be smoke-tested with
      // `local[*]` and zero live services.
      val warehouseDir = sys.env.getOrElse("LOCAL_WAREHOUSE_DIR", "lakehouse-spark-local-warehouse")
      CatalogConfig.configureLocalHadoopCatalog(builder, warehouseDir)
      builder.master(sys.env.getOrElse("SPARK_MASTER", "local[*]"))
    } else {
      CatalogConfig.configureRestCatalog(builder)
    }

    val spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val otel = Telemetry.init()
    try {
      instrumented(otel) { tracer => run(spark, numOrders, numCustomers, tracer) }
    } finally {
      Telemetry.shutdown(otel)
      spark.stop()
    }
  }

  /** Wraps one run in a root span and records job-level metrics:
    *   - `lakehouse.job.duration` (s) {lakehouse.job.name, outcome=ok|error}
    *   - `lakehouse.job.rows.written` {lakehouse.job.name, table}
    *   - `lakehouse.risk.anomalies.flagged` {lakehouse.job.name}
    * The driver exits seconds after the last write, usually before the next
    * Prometheus scrape of its UI, so these are pushed and flushed by
    * Telemetry.shutdown rather than scraped.
    */
  private def instrumented(otel: OpenTelemetry)(body: Tracer => RunStats): Unit = {
    // Not `job`: that attribute would collide with Prometheus' own job label.
    val JobKey = AttributeKey.stringKey("lakehouse.job.name")
    val tracer = otel.getTracer(Telemetry.InstrumentationScope)
    val meter = otel.getMeter(Telemetry.InstrumentationScope)
    val duration = meter
      .histogramBuilder("lakehouse.job.duration")
      .setUnit("s")
      .setDescription("Wall-clock duration of a batch job run")
      .build()
    val rowsWritten = meter
      .counterBuilder("lakehouse.job.rows.written")
      .setUnit("{row}")
      .setDescription("Rows written per output table")
      .build()
    val anomalies = meter
      .counterBuilder("lakehouse.risk.anomalies.flagged")
      .setUnit("{flag}")
      .setDescription("Invoices with risk_score above the anomaly threshold")
      .build()

    val span = tracer.spanBuilder(JobName).startSpan()
    val scope = span.makeCurrent()
    val start = System.nanoTime()
    var outcome = "error"
    try {
      val stats = body(tracer)
      stats.silverRows.foreach { case (table, n) =>
        rowsWritten.add(n, Attributes.of(JobKey, JobName, AttributeKey.stringKey("table"), s"silver.$table"))
        span.setAttribute(s"lakehouse.silver.$table.rows", n)
      }
      rowsWritten.add(stats.riskFlagRows, Attributes.of(JobKey, JobName, AttributeKey.stringKey("table"), "gold.risk_flags"))
      anomalies.add(stats.anomalies, Attributes.of(JobKey, JobName))
      span.setAttribute("lakehouse.gold.risk_flags.rows", stats.riskFlagRows)
      span.setAttribute("lakehouse.risk.anomalies", stats.anomalies)
      span.setAttribute("lakehouse.risk.stage_seconds", stats.stageSeconds)
      outcome = "ok"
    } catch {
      case e: Throwable =>
        span.recordException(e)
        span.setStatus(StatusCode.ERROR, e.getClass.getSimpleName)
        throw e
    } finally {
      duration.record(
        (System.nanoTime() - start) / 1e9,
        Attributes.of(JobKey, JobName, AttributeKey.stringKey("outcome"), outcome)
      )
      scope.close()
      span.end()
    }
  }

  private def inSpan[T](tracer: Tracer, name: String)(body: => T): T = {
    val span = tracer.spanBuilder(name).startSpan()
    val scope = span.makeCurrent()
    try body
    catch {
      case e: Throwable =>
        span.recordException(e)
        span.setStatus(StatusCode.ERROR)
        throw e
    } finally {
      scope.close()
      span.end()
    }
  }

  def run(spark: SparkSession, numOrders: Long, numCustomers: Long, tracer: Tracer): RunStats = {
    ensureNamespaces(spark)

    // --- Silver materialization (inlined, see class doc) ---------------
    val bronzeOrders = SyntheticData.generateBronzeOrders(spark, numOrders, numCustomers)
    val silverOrders = SilverMaterializer
      .materializeLatest(bronzeOrders, "entity_id", "occurred_at")
      .withColumnRenamed("entity_id", "order_id")
      .cache()

    val bronzeInvoices = SyntheticData.generateBronzeInvoices(spark, silverOrders)
    val silverInvoices = SilverMaterializer
      .materializeLatest(bronzeInvoices, "entity_id", "occurred_at")
      .withColumnRenamed("entity_id", "invoice_id")
      .cache()

    val bronzeShipments = SyntheticData.generateBronzeShipments(spark, silverOrders)
    val silverShipments = SilverMaterializer
      .materializeLatest(bronzeShipments, "entity_id", "occurred_at")
      .withColumnRenamed("entity_id", "shipment_id")
      .cache()

    val (ordersCount, invoicesCount, shipmentsCount) = inSpan(tracer, "materialize silver") {
      val counts = (silverOrders.count(), silverInvoices.count(), silverShipments.count())
      writeIceberg(silverOrders, CatalogConfig.table("silver", "orders"))
      writeIceberg(silverInvoices, CatalogConfig.table("silver", "invoices"))
      writeIceberg(silverShipments, CatalogConfig.table("silver", "shipments"))
      counts
    }

    println(
      s"[risk-analytics] silver materialized from bronze (2 events/entity, deduped to latest): " +
        s"orders=$ordersCount invoices=$invoicesCount shipments=$shipmentsCount"
    )

    // --- Compute-intensive stage, timed ---------------------------------
    val (rowCount, anomalyCount, elapsedSeconds) = inSpan(tracer, "compute risk_flags") {
      val startNanos = System.nanoTime()
      val riskFlags = RiskTransform.computeRiskFlags(silverOrders, silverInvoices, silverShipments).cache()
      val rows = riskFlags.count()
      val flagged = riskFlags.filter(col("is_anomalous")).count()
      val elapsed = (System.nanoTime() - startNanos) / 1e9
      writeIceberg(riskFlags, CatalogConfig.table("gold", "risk_flags"))
      (rows, flagged, elapsed)
    }

    println(
      f"""
         |[risk-analytics] COMPUTE-INTENSIVE STAGE TIMING
         |  silver input rows:        orders=$ordersCount invoices=$invoicesCount shipments=$shipmentsCount
         |  multi-way join + window output rows: $rowCount
         |  shuffle/window partitions (customer_id repartition): ${RiskTransform.RiskPartitionCount}
         |  anomalies flagged (risk_score > 2.5): $anomalyCount
         |  elapsed (join + window + count + write-triggering actions): $elapsedSeconds%.2f s
         |""".stripMargin
    )

    RunStats(
      silverRows = Map("orders" -> ordersCount, "invoices" -> invoicesCount, "shipments" -> shipmentsCount),
      riskFlagRows = rowCount,
      anomalies = anomalyCount,
      stageSeconds = elapsedSeconds
    )
  }

  private def ensureNamespaces(spark: SparkSession): Unit =
    Seq("bronze", "silver", "gold").foreach { ns =>
      spark.sql(s"CREATE NAMESPACE IF NOT EXISTS ${CatalogConfig.CatalogName}.$ns")
    }

  private def writeIceberg(df: DataFrame, table: String): Unit =
    df.writeTo(table).using("iceberg").createOrReplace()
}
