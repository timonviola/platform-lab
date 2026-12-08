package com.papercompany.lakehouse.bronze

import com.papercompany.lakehouse.common.Telemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.{AttributeKey, Attributes}
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener.{QueryProgressEvent, QueryStartedEvent, QueryTerminatedEvent}

import java.util.concurrent.ConcurrentHashMap
import scala.collection.JavaConverters._
import scala.util.Try

/** Publishes Kafka source lag per topic as the gauge
  * `lakehouse.bronze.offsets_behind` (Prometheus: `lakehouse_bronze_offsets_behind`).
  *
  * Structured Streaming keeps Kafka offsets in its checkpoint and never
  * commits them to a consumer group, so Redpanda's consumer-group lag series
  * have nothing to report for BronzeIngest. The Kafka micro-batch source
  * does report `maxOffsetsBehindLatest` (worst partition) in every progress
  * event, including idle triggers; the listener keeps the latest value per
  * topic and the gauge callback reads it at export time.
  *
  * @param queryTopics streaming query name -> Kafka topic
  */
class SourceLagListener(otel: OpenTelemetry, queryTopics: Map[String, String]) extends StreamingQueryListener {
  private val TopicKey = AttributeKey.stringKey("topic")
  private val lagByTopic = new ConcurrentHashMap[String, java.lang.Long]()
  private val topicByQueryId = new ConcurrentHashMap[java.util.UUID, String]()

  otel
    .getMeter(Telemetry.InstrumentationScope)
    .gaugeBuilder("lakehouse.bronze.offsets_behind")
    .ofLongs()
    .setUnit("{offset}")
    .setDescription("Offsets between the latest available and the latest consumed offset, worst partition")
    .buildWithCallback { m =>
      lagByTopic.asScala.foreach { case (topic, lag) => m.record(lag.longValue(), Attributes.of(TopicKey, topic)) }
    }

  override def onQueryStarted(event: QueryStartedEvent): Unit =
    Option(event.name).flatMap(queryTopics.get).foreach(topicByQueryId.put(event.id, _))

  override def onQueryProgress(event: QueryProgressEvent): Unit =
    for {
      topic <- queryTopics.get(event.progress.name)
      source <- event.progress.sources
      raw <- Option(source.metrics.get("maxOffsetsBehindLatest"))
      lag <- Try(raw.toLong).toOption
    } lagByTopic.put(topic, lag)

  // A stopped query's last value would otherwise be reported as current lag.
  override def onQueryTerminated(event: QueryTerminatedEvent): Unit =
    Option(topicByQueryId.remove(event.id)).foreach(lagByTopic.remove)
}
