package com.papercompany.lakehouse.common

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk

import java.util.concurrent.TimeUnit
import scala.collection.JavaConverters._

/** OpenTelemetry bootstrap for the driver of either job.
  *
  * Configuration is the standard OTEL_* environment (endpoint, protocol,
  * service name, resource attributes, export interval), read by the SDK's
  * autoconfigure module. Without OTEL_EXPORTER_OTLP_ENDPOINT the no-op API is
  * returned, so `sbt test`, `sbt run` and executors need no collector.
  *
  * Spark's engine metrics (stages, streaming rates, JVM) are scraped from the
  * driver's PrometheusServlet. OTLP covers what Spark does not expose: job
  * outcome and duration, business row counts, and Kafka source lag. Pushing
  * matters most for the batch job, whose driver can finish between two
  * scrapes.
  */
object Telemetry {
  final val InstrumentationScope = "com.papercompany.lakehouse"

  /** Lowest-precedence defaults; OTEL_* env vars and -Dotel.* override them.
    * The Java SDK defaults to OTLP/gRPC, which needs a gRPC sender this jar
    * does not ship. The jobs emit no OTel logs.
    */
  private val Defaults = Map(
    "otel.exporter.otlp.protocol" -> "http/protobuf",
    "otel.logs.exporter" -> "none"
  )

  def init(env: Map[String, String] = sys.env): OpenTelemetry =
    if (env.get("OTEL_EXPORTER_OTLP_ENDPOINT").exists(_.trim.nonEmpty))
      AutoConfiguredOpenTelemetrySdk
        .builder()
        .addPropertiesSupplier(() => Defaults.asJava)
        .disableShutdownHook()
        .build()
        .getOpenTelemetrySdk
    else OpenTelemetry.noop()

  /** Ends the providers, which exports pending spans and a final metric
    * collection. Bounded so an unreachable collector cannot hold the driver.
    */
  def shutdown(otel: OpenTelemetry): Unit = otel match {
    case sdk: OpenTelemetrySdk => sdk.shutdown().join(10, TimeUnit.SECONDS)
    case _                     => ()
  }
}
