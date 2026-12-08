name := "lakehouse-spark"
organization := "com.papercompany"
version := "0.1.0"

scalaVersion := "2.12.18"

val sparkVersion = "3.5.1"
val icebergVersion = "1.5.2"
val otelVersion = "1.68.0"

// NOTE on dependency scoping: we do NOT mark the Spark
// dependencies `% "provided"` here. That's the textbook sbt-assembly pattern
// (base Spark image already has spark-core/spark-sql on its classpath, so
// `provided` keeps the fat jar small) but it also means `sbt test`/`sbt run`
// need extra wiring to put `provided` jars back on the test/run classpath.
// At this project's scale, trading a larger fat jar (~300MB vs ~50MB) for a
// build.sbt that "just works" with `sbt compile`/`sbt test`/`sbt assembly`
// with zero extra Defaults.runTask plumbing is the right call. The Iceberg
// REST catalog classes and the Kafka connector are NOT bundled with the
// Spark base image either way, so those always need to be on the fat jar
// regardless of this choice.
libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % sparkVersion,
  "org.apache.spark" %% "spark-sql" % sparkVersion,
  "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
  "org.apache.iceberg" % s"iceberg-spark-runtime-3.5_2.12" % icebergVersion,
  // iceberg-spark-runtime does NOT bundle S3FileIO or the AWS SDK -- without
  // this, Iceberg's CatalogUtil.loadFileIO throws NoSuchMethodException /
  // NoClassDefFoundError for org.apache.iceberg.aws.s3.S3FileIO at runtime
  // against Lakekeeper+MinIO (local[*] unit tests never hit this because they
  // use the Hadoop local catalog, not S3FileIO). iceberg-aws-bundle shades the AWS SDK v2 S3
  // client Iceberg's S3FileIO needs.
  "org.apache.iceberg" % "iceberg-aws-bundle" % icebergVersion,
  // Job-level telemetry over OTLP/HTTP (see common/Telemetry.scala). The JDK
  // HttpClient sender replaces the default OkHttp one, which would pull
  // okhttp + kotlin-stdlib into a classpath that already carries Spark's
  // own HTTP stacks.
  "io.opentelemetry" % "opentelemetry-sdk" % otelVersion,
  "io.opentelemetry" % "opentelemetry-sdk-extension-autoconfigure" % otelVersion,
  ("io.opentelemetry" % "opentelemetry-exporter-otlp" % otelVersion)
    .exclude("io.opentelemetry", "opentelemetry-exporter-sender-okhttp"),
  "io.opentelemetry" % "opentelemetry-exporter-sender-jdk" % otelVersion,
  "org.scalatest" %% "scalatest" % "3.2.18" % Test
)

// Spark on JDK17+/21 needs the classic --add-opens set (JDK's module system
// blocks the reflective access Spark's Tungsten/unsafe code relies on).
val sparkJavaOpts = Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false"
)

Test / fork := true
Test / javaOptions ++= sparkJavaOpts
Test / parallelExecution := false

run / fork := true
run / javaOptions ++= sparkJavaOpts

assembly / assemblyMergeStrategy := {
  case PathList("META-INF", xs @ _*) =>
    xs.map(_.toLowerCase) match {
      case ("manifest.mf" :: Nil) | ("index.list" :: Nil) | ("dependencies" :: Nil) =>
        MergeStrategy.discard
      case ps if ps.last.endsWith(".sf") || ps.last.endsWith(".dsa") || ps.last.endsWith(".rsa") =>
        MergeStrategy.discard
      case "services" :: _ =>
        MergeStrategy.concat
      case _ => MergeStrategy.first
    }
  case "module-info.class" => MergeStrategy.discard
  case "reference.conf"    => MergeStrategy.concat
  case "application.conf"  => MergeStrategy.concat
  case _                   => MergeStrategy.first
}

assembly / assemblyJarName := "lakehouse-spark-assembly.jar"

Compile / mainClass := Some("com.papercompany.lakehouse.bronze.BronzeIngest")
