package com.papercompany.lakehouse.common

import org.apache.spark.sql.SparkSession

/** Iceberg REST catalog (Lakekeeper) configuration, frozen in
  * docs/contracts.md:
  *   - catalog name:  paper_company  (SparkSession catalog identifier; the
  *     actual Lakekeeper *warehouse* is named "paper-company" with a hyphen,
  *     set via `spark.sql.catalog.paper_company.warehouse`)
  *   - REST URI:      http://lakekeeper.lakehouse.svc.cluster.local:8181/catalog
  *   - namespaces:    bronze / silver / gold
  *
  * Both jobs share this so the catalog wiring lives in exactly one place.
  */
object CatalogConfig {
  final val CatalogName = "paper_company"
  final val Warehouse = "paper-company"
  final val DefaultRestUri = "http://lakekeeper.lakehouse.svc.cluster.local:8181/catalog"

  /** Applies the REST-catalog config used in production (k8s, against
    * Lakekeeper). Reads overrides from env vars so the same jar can be
    * pointed at a different Lakekeeper URI/warehouse without a rebuild.
    */
  def configureRestCatalog(builder: SparkSession.Builder): SparkSession.Builder = {
    val uri = sys.env.getOrElse("CATALOG_URI", DefaultRestUri)
    val warehouse = sys.env.getOrElse("CATALOG_WAREHOUSE", Warehouse)
    // S3FileIO needs to be told explicitly where MinIO lives and how to
    // authenticate to it -- unlike an AWS S3 bucket, there's no
    // IMDS/instance-profile fallback here. Without these, S3FileIO defaults
    // to AWS S3 endpoints and fails to resolve the "warehouse" bucket.
    val s3Endpoint = sys.env.getOrElse("MINIO_ENDPOINT", "http://minio.lakehouse.svc.cluster.local:9000")
    val s3AccessKey = sys.env.getOrElse("MINIO_ACCESS_KEY", "")
    val s3SecretKey = sys.env.getOrElse("MINIO_SECRET_KEY", "")
    builder
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config(s"spark.sql.catalog.$CatalogName", "org.apache.iceberg.spark.SparkCatalog")
      .config(s"spark.sql.catalog.$CatalogName.catalog-impl", "org.apache.iceberg.rest.RESTCatalog")
      .config(s"spark.sql.catalog.$CatalogName.uri", uri)
      .config(s"spark.sql.catalog.$CatalogName.warehouse", warehouse)
      .config(s"spark.sql.catalog.$CatalogName.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
      .config(s"spark.sql.catalog.$CatalogName.s3.endpoint", s3Endpoint)
      .config(s"spark.sql.catalog.$CatalogName.s3.path-style-access", "true")
      .config(s"spark.sql.catalog.$CatalogName.s3.access-key-id", s3AccessKey)
      .config(s"spark.sql.catalog.$CatalogName.s3.secret-access-key", s3SecretKey)
      .config(s"spark.sql.catalog.$CatalogName.client.region", "us-east-1")
  }

  /** Local-only verification config: Iceberg's built-in Hadoop catalog
    * backed by a local filesystem directory, standing in for Lakekeeper so
    * the jobs can be smoke-tested with `local[*]` and no live services.
    * NEVER used in production — see README.md "Local verification" section.
    */
  def configureLocalHadoopCatalog(builder: SparkSession.Builder, warehouseDir: String): SparkSession.Builder = {
    builder
      .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .config(s"spark.sql.catalog.$CatalogName", "org.apache.iceberg.spark.SparkCatalog")
      .config(s"spark.sql.catalog.$CatalogName.type", "hadoop")
      .config(s"spark.sql.catalog.$CatalogName.warehouse", warehouseDir)
  }

  def table(namespace: String, name: String): String = s"$CatalogName.$namespace.$name"
}
