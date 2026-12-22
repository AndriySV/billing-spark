package dev.learning.billingspark.common;

import org.apache.spark.sql.SparkSession;

/**
 * The one place where a SparkSession is created.
 * Think of SparkSession as the entry point to Spark, like an ApplicationContext in Spring.
 */
public final class SparkSessionFactory {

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
}
