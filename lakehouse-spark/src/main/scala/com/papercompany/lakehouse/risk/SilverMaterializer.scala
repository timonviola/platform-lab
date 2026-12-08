package com.papercompany.lakehouse.risk

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/** Silver materialization, currently inlined in RiskAnalytics for simplicity
  * (see RiskAnalytics.scala's doc comment) — in a more mature pipeline this
  * would be its own scheduled batch job sitting between BronzeIngest and
  * RiskAnalytics, writing `silver.*` once per bronze micro-batch window
  * instead of being recomputed inside the batch job that consumes it.
  *
  * Dedupes bronze-shaped rows down to one row per entity: the row with the
  * latest `occurredAtCol`, ties broken by `event_id` descending so the
  * result is deterministic even when two events share a timestamp.
  */
object SilverMaterializer {

  def materializeLatest(
      bronze: DataFrame,
      entityIdCol: String,
      occurredAtCol: String,
      tieBreakCol: String = "event_id"
  ): DataFrame = {
    val hasTieBreak = bronze.columns.contains(tieBreakCol)
    val orderCols =
      if (hasTieBreak) Seq(col(occurredAtCol).desc, col(tieBreakCol).desc)
      else Seq(col(occurredAtCol).desc)

    val latestPerEntity = Window.partitionBy(col(entityIdCol)).orderBy(orderCols: _*)

    bronze
      .withColumn("_rn", row_number().over(latestPerEntity))
      .filter(col("_rn") === 1)
      .drop("_rn")
  }
}
