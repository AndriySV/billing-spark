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

    /** Local session: the driver and the executors all run as threads inside this JVM. */
    public static SparkSession local(String appName) {
        return SparkSession.builder()
                .appName(appName)
                // local[*] = use all CPU cores of this machine as task slots.
                // In Phase 2 the master comes from spark-submit, so we will not hard-code it then.
                .master("local[*]")
                // Default is 200 shuffle partitions, which is too many for small local data.
                .config("spark.sql.shuffle.partitions", "8")
                .getOrCreate();
    }

    /**
     * Stops the session. The Spark UI lives inside the driver, so it disappears at stop().
     * With -Dspark.ui.wait=SECONDS a LOCAL run waits first, so you have time to open the UI in a browser.
     * We read it from the Spark config: Spark copies every spark.* system property there, and in Phase 2
     * spark-submit --conf would set it the same way. On a cluster we never wait (it would only hold resources);
     * there, finished jobs are seen with event logs and the Spark History Server.
     */
    public static void stop(SparkSession spark) {
        long waitSeconds = Long.parseLong(spark.conf().get(UI_WAIT_PROPERTY, "0"));
        if (waitSeconds > 0 && spark.sparkContext().isLocal()) {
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
