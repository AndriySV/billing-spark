# Spark Learning Project

Learning project: Apache Spark with Java 21 and Maven. The full background, goals, rules, and plan are in the imported file below. Read it and follow it.

@docs/PLAN.md

## Quick rules
- I am new to Spark: explain Spark-specific things briefly, using simple English.
- Work step by step. Propose first, wait for my OK.
- Never guess versions or APIs. Check official docs.
- Keep the "Current status" section in `docs/PLAN.md` up to date after each step.
- Build command: `mvn clean verify`

## Commands
Use JDK 21: `export JAVA_HOME=$(/usr/libexec/java_home -v 21)` (the default `java` on this machine is 25).
- Build and test: `mvn clean verify`
- Run smoke job: `mvn compile exec:exec` (default job; other jobs: `-Dexec.mainClass=<class>`)
- Cluster build (Spark not in jar): `mvn clean package -Dspark.scope=provided`
- `--add-opens` flags live in the `spark.jvm.args` property in `pom.xml` (used by Surefire and `exec:exec`).
- Spark runs in a separate JVM via `exec:exec`, not `exec:java`, because `--add-opens` cannot be set inside Maven's own JVM.

## Layout
Base package `dev.learning.billingspark`: `common` (SparkSessionFactory), `generator`, `jobs` (HelloSparkJob), `model`.
