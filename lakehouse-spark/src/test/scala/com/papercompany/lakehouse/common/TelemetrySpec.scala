package com.papercompany.lakehouse.common

import io.opentelemetry.sdk.OpenTelemetrySdk
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class TelemetrySpec extends AnyFlatSpec with Matchers {

  "init" should "return the no-op API when no OTLP endpoint is configured" in {
    Telemetry.init(Map.empty) should not be an[OpenTelemetrySdk]
    Telemetry.init(Map("OTEL_EXPORTER_OTLP_ENDPOINT" -> " ")) should not be an[OpenTelemetrySdk]
  }

  it should "build an SDK when an endpoint is configured" in {
    val otel = Telemetry.init(Map("OTEL_EXPORTER_OTLP_ENDPOINT" -> "http://127.0.0.1:1"))
    try otel shouldBe an[OpenTelemetrySdk]
    finally Telemetry.shutdown(otel)
  }
}
