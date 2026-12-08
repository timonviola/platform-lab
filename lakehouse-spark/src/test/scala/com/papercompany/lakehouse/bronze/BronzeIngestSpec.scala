package com.papercompany.lakehouse.bronze

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Path}
import scala.reflect.io.Directory

/** Verifies BronzeIngest's DDL (namespace + table creation) against a local
  * Iceberg Hadoop catalog - the same "local verification only" pattern
  * documented in README.md, standing in for Lakekeeper's REST catalog so
  * this can run with zero live services. Does NOT touch Kafka/streaming;
  * that part only runs against a live Redpanda broker (see
  * k8s/base/lakehouse-spark/bronze-ingest-sparkapplication.yaml).
  */
class BronzeIngestSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  private var tmpDir: Path = _
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    tmpDir = Files.createTempDirectory("bronze-ingest-spec-warehouse")
    spark = SparkSession
      .builder()
      .appName("bronze-ingest-ddl-spec")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config("spark.sql.catalog.paper_company", "org.apache.iceberg.spark.SparkCatalog")
      .config("spark.sql.catalog.paper_company.type", "hadoop")
      .config("spark.sql.catalog.paper_company.warehouse", tmpDir.toString)
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try spark.stop()
    finally new Directory(tmpDir.toFile).deleteRecursively()
  }

  "ensureNamespaceAndTables" should "create the bronze namespace and all three tables" in {
    BronzeIngest.ensureNamespaceAndTables(spark)

    val namespaces = spark.sql("SHOW NAMESPACES IN paper_company").collect().map(_.getString(0))
    namespaces should contain("bronze")

    val tables = spark.sql("SHOW TABLES IN paper_company.bronze").collect().map(_.getString(1))
    tables should contain allOf ("orders", "invoices", "shipments")
  }

  it should "be idempotent (safe to call twice)" in {
    BronzeIngest.ensureNamespaceAndTables(spark)
    noException should be thrownBy BronzeIngest.ensureNamespaceAndTables(spark)
  }
}
