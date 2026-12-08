package com.papercompany.lakehouse.common

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Shared local[*] SparkSession for unit tests. No cluster, no live
  * Kafka/Lakekeeper - every test suite that mixes this in gets a fresh
  * in-process Spark session scoped to that suite.
  */
trait SparkTestSession extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  lazy val spark: SparkSession = SparkSession
    .builder()
    .appName(getClass.getSimpleName)
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()

  override def afterAll(): Unit = {
    try spark.stop()
    finally super.afterAll()
  }
}
