package dev.learning.billingspark.common;

import org.apache.spark.sql.Dataset;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Prints the plan of a Dataset when the job runs with -Dspark.job.explain=true. Like EXPLAIN in SQL: it does not run anything.
 * Read from the Spark config, like spark.ui.wait: locally -D works, and in Phase 2 spark-submit --conf works the same way.
 * What to look for: Exchange = shuffle, the join type (BroadcastHashJoin / SortMergeJoin), and the Scan (columns, filters).
 * The plan starts with AdaptiveSparkPlan: Spark may still change it at runtime. The Spark UI (SQL tab) shows the final plan
 * with real row counts, like EXPLAIN ANALYZE.
 */
public final class PlanExplainer {

    private static final Logger LOG = LoggerFactory.getLogger(PlanExplainer.class);
    private static final String PROPERTY = "spark.job.explain";

    private PlanExplainer() {
    }

    public static void explainIfEnabled(String title, Dataset<?> dataset) {
        if (Boolean.parseBoolean(dataset.sparkSession().conf().get(PROPERTY, "false"))) {
            LOG.info("Plan of '{}':", title);
            dataset.explain("formatted");
        }
    }
}
