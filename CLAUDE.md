# Spark Learning Project

Learning project: Apache Spark with Java 21 and Maven. The full background, goals, rules, and plan are in the imported file below. Read it and follow it.

@docs/PLAN.md

## Quick rules
- I am new to Spark: explain Spark-specific things briefly, using simple English.
- Work step by step. Propose first, wait for my OK.
- Never guess versions or APIs. Check official docs.
- Keep the "Current status" section in `docs/PLAN.md` up to date after each step.
- Build command: `mvn -s /Users/asvyryd/IdeaProjects/settings.xml clean verify`
- After each implementation step, run the `simplify` skill on the changed code, then rebuild.

## Commands
Use JDK 21: `export JAVA_HOME=$(/usr/libexec/java_home -v 21)` (the default `java` on this machine is 25).
- Maven settings file: `/Users/asvyryd/IdeaProjects/settings.xml` (outside this repo). Pass it with `-s` on every `mvn` command below, e.g. `mvn -s /Users/asvyryd/IdeaProjects/settings.xml clean verify`.
- Build and test: `mvn clean verify`
- Run smoke job: `mvn compile exec:exec` (default job; other jobs: `-Dexec.mainClass=<class>`, main args: `-Djob.args="a b c"`)
- Generate raw data: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.GenerateDataJob -Djob.args="data/raw 1000000 42"`
- Cluster build (Spark not in jar): `mvn clean package -Dspark.scope=provided`
- `--add-opens` flags live in the file `spark-jvm.args` (Java @argfile, used by Surefire and `exec:exec`).
- All jobs run in a separate JVM via `exec:exec`, not `exec:java`: `--add-opens` cannot be set inside Maven's own JVM, and the plugin config (`commandlineArgs`) is shared by both goals, so `exec:java` is not supported.
- `exec:exec` prints the job's output through Maven's log, so `mvn -q` hides it.

## Layout
Base package `dev.learning.billingspark`: `common` (SparkSessionFactory), `generator` (plain Java, no Spark: InvoiceGenerator, RawInvoice, Defect, ReferenceData), `jobs` (HelloSparkJob, GenerateDataJob), `model`.
