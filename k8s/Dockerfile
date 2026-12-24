# Image for the driver and executor pods: official Spark (Java 21, Scala 2.13, no Python/R)
# plus our job jar. Spark itself is in the base image, so the jar is built with
# -Dspark.scope=provided and does not carry Spark again.
FROM apache/spark:4.3.0-java21-scala

# spark-submit points at this file with a local:// path ("already inside the image").
COPY billing-spark.jar /opt/spark/app/billing-spark.jar
