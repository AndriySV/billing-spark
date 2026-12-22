# billing-spark

Learning project: a billing batch pipeline with Apache Spark 4.3.0 (Java 21, Maven, DataFrame API).
Full plan and rules: [docs/PLAN.md](docs/PLAN.md). Current state: skeleton plus a smoke-test job.

## Requirements
JDK 21 and Maven. If your default `java` is another version:

    export JAVA_HOME=$(/usr/libexec/java_home -v 21)

## Build and test

    mvn clean verify

This also builds a fat jar `target/billing-spark-1.0-SNAPSHOT-fat.jar` (for Phase 2).
For a small jar without Spark (cluster use): `mvn clean package -Dspark.scope=provided`.

## Run HelloSparkJob

    mvn compile exec:exec

It runs in a new JVM with the needed `--add-opens` options (file `spark-jvm.args`).
Other jobs later: `mvn compile exec:exec -Dexec.mainClass=dev.learning.billingspark.jobs.<Job>`.

## Spark UI
While a job runs, open http://localhost:4040. It closes when the job ends.
`HelloSparkJob` is very short, so to look at the UI add a pause (for example `Thread.sleep(60_000)`) before `spark.stop()`.

## IntelliJ IDEA run configuration
Spark needs extra JVM options on Java 17+, or you get `InaccessibleObjectException`.
Run configuration: main class `dev.learning.billingspark.jobs.HelloSparkJob`, JDK 21. Put this in **VM options**
(copied from `extraJavaTestArgs` in the Spark 4.3.0 `pom.xml`):

    -XX:+IgnoreUnrecognizedVMOptions --add-modules=jdk.incubator.vector --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.lang.invoke=ALL-UNNAMED --add-opens=java.base/java.lang.reflect=ALL-UNNAMED --add-opens=java.base/java.io=ALL-UNNAMED --add-opens=java.base/java.net=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED --add-opens=java.base/java.util.concurrent=ALL-UNNAMED --add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED --add-opens=java.base/jdk.internal.ref=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/sun.nio.cs=ALL-UNNAMED --add-opens=java.base/sun.security.action=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED -Dio.netty.tryReflectionSetAccessible=true --enable-native-access=ALL-UNNAMED -XX:+EnableDynamicAgentLoading

Do the same for JUnit run configurations (Run > Edit Configurations > Edit configuration templates > JUnit).
Because the Spark dependency has the switchable scope, set `spark.scope` back to `compile` in IDE runs (it is the default).
