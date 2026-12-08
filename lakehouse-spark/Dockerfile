# Spark base image. Pinned to the exact Spark version the Iceberg runtime jar
# (iceberg-spark-runtime-3.5_2.12) and this project's build.sbt both target -
# see README.md "Versions" for why these three (Spark/Scala/Iceberg) have to
# move together.
FROM apache/spark:3.5.1-scala2.12-java17-python3-ubuntu AS base

USER root

# The fat jar already bundles spark-sql-kafka-0-10 and the Iceberg Spark
# runtime (see build.sbt's dependency scoping note), so nothing extra needs
# to be fetched here - just bake the assembly in next to Spark's own jars
# dir so it's on every job's classpath without extra --jars plumbing.
COPY target/scala-2.12/lakehouse-spark-assembly.jar /opt/spark/jars/lakehouse-spark-assembly.jar

USER spark

WORKDIR /opt/spark/work-dir
