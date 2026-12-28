package dev.learning.billingspark.common;

import java.time.Duration;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import scala.Option;

/**
 * The one place where a SparkSession is created.
 * Think of SparkSession as the entry point to Spark, like an ApplicationContext in Spring.
 */
public final class SparkSessionFactory {

    private static final Logger LOG = LoggerFactory.getLogger(SparkSessionFactory.class);
    private static final String UI_WAIT_PROPERTY = "spark.ui.wait";

    private SparkSessionFactory() {
    }

    /**
     * Creates the session. Run by spark-submit, the master (e.g. k8s://...) comes from spark-submit.
     * Run without it (mvn exec:exec, IntelliJ, tests), it falls back to local mode: the driver and the
     * executors all run as threads inside this JVM.
     */
    public static SparkSession create(String appName) {
        SparkSession.Builder builder = SparkSession.builder()
                .appName(appName)
                // Default is 200 shuffle partitions, which is too many for our small data.
                .config("spark.sql.shuffle.partitions", "8");
        // A master set in code wins over spark-submit --master, so set it only when spark-submit did not.
        // spark-submit passes its settings to main() as spark.* system properties.
        if (System.getProperty("spark.master") == null) {
            // local[*] = use all CPU cores of this machine as task slots.
            builder.master("local[*]");
        }
        return builder.getOrCreate();
    }

    /**
     * Stops the session. The Spark UI lives inside the driver, so it disappears at stop().
     * With spark.ui.wait=SECONDS the run waits first, so you have time to open the UI in a browser
     * (local: -Dspark.ui.wait=30; cluster: spark-submit --conf spark.ui.wait=30). We read it from the Spark
     * config: Spark copies every spark.* system property there. On a cluster the wait also keeps the executor
     * pods alive, so you can see them. It holds cluster resources, so use it only for debugging; in production,
     * finished jobs are seen with event logs and the Spark History Server.
     */
    public static void stop(SparkSession spark) {
        long waitSeconds = Long.parseLong(spark.conf().get(UI_WAIT_PROPERTY, "0"));
        if (waitSeconds > 0) {
            Option<String> url = spark.sparkContext().uiWebUrl();
            LOG.info("Spark UI: {} - waiting {} s before stop", url.isDefined() ? url.get() : "disabled", waitSeconds);
            try {
                Thread.sleep(Duration.ofSeconds(waitSeconds));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        spark.stop();
    }
}
