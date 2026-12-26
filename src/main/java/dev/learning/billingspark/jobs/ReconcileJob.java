package dev.learning.billingspark.jobs;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.when;

import dev.learning.billingspark.common.PlanExplainer;
import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.model.InvoiceSchemas;
import dev.learning.billingspark.model.ReconResult;
import dev.learning.billingspark.model.ReferenceData;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Compares our clean invoices with the payment provider's export and writes:
 *   reconDir/discrepancies  one row per problem, both sides next to each other (Parquet, InvoiceSchemas.RECON_DISCREPANCY)
 *   reconDir/summary        count per result, MATCHED included (one small Parquet file)
 * Args (all optional): [cleanDir=data/clean] [rawDir=data/raw] [reconDir=data/reconciliation]
 * (rawDir is used for provider_export/.)
 */
public final class ReconcileJob {

    private static final Logger LOG = LoggerFactory.getLogger(ReconcileJob.class);

    static final String RESULT = "result";
    private static final BigDecimal MINOR_UNITS_PER_UNIT = BigDecimal.TEN.pow(ReferenceData.MINOR_UNIT_DIGITS);

    public static void main(String[] args) {
        Path cleanDir = Path.of(args.length > 0 ? args[0] : "data/clean");
        Path rawDir = Path.of(args.length > 1 ? args[1] : "data/raw");
        Path reconDir = Path.of(args.length > 2 ? args[2] : "data/reconciliation");

        SparkSession spark = SparkSessionFactory.create("reconcile");
        try {
            run(spark, cleanDir, rawDir, reconDir);
        } finally {
            SparkSessionFactory.stop(spark);
        }
    }

    /** I/O part: read, transform, write. Returns the count per result. */
    static Map<String, Long> run(SparkSession spark, Path cleanDir, Path rawDir, Path reconDir) {
        Dataset<Row> invoices = spark.read().schema(InvoiceSchemas.CLEAN_INVOICE).parquet(cleanDir.resolve("invoices").toString());
        Dataset<Row> provider = spark.read()
                .schema(InvoiceSchemas.PROVIDER_EXPORT)
                .option("header", "true")
                .csv(rawDir.resolve("provider_export").toString());

        Dataset<Row> reconciled = reconcile(invoices, normalizeProvider(provider));
        // Explain BEFORE cache(), as in CleanInvoicesJob: look for SortMergeJoin with an Exchange on BOTH sides.
        PlanExplainer.explainIfEnabled("reconcile: join", reconciled);
        // Two actions use this result (discrepancies and summary). Without cache() Spark would read both inputs
        // and do the join (with its two shuffles) twice.
        reconciled.cache();
        try {
            discrepancies(reconciled).write().mode(SaveMode.Overwrite).parquet(reconDir.resolve("discrepancies").toString());
            // The summary has 5 rows: one file is enough.
            Path summaryDir = reconDir.resolve("summary");
            reconciled.groupBy(RESULT).count().coalesce(1).write().mode(SaveMode.Overwrite).parquet(summaryDir.toString());

            // Read back the tiny summary file instead of scanning the join result a third time.
            Map<String, Long> counts = new TreeMap<>();
            for (Row row : spark.read().parquet(summaryDir.toString()).collectAsList()) {
                counts.put(row.getString(0), row.getLong(1));
            }
            LOG.info("Reconciled {} with the provider export, written to {}", cleanDir.toAbsolutePath(), reconDir.toAbsolutePath());
            counts.forEach((result, count) -> LOG.info("  {}: {}", result, count));
            return counts;
        } finally {
            reconciled.unpersist();
        }
    }

    /**
     * Pure transformation: the provider's format -> ours. Columns get a provider_ prefix, so they never clash
     * with ours after the join. provider_ref stays as it is: it is the join key (our invoice_id).
     */
    static Dataset<Row> normalizeProvider(Dataset<Row> provider) {
        // Cents -> money. Decimal / decimal is exact. (A long divided by 100 would give a double: not for money.)
        Column amount = col("amount_minor").cast(DataTypes.createDecimalType(18, 0))
                .divide(lit(MINOR_UNITS_PER_UNIT))
                .cast(InvoiceSchemas.MONEY);
        return provider.select(
                col("provider_ref"),
                col("account_id").as("provider_customer_id"),
                col("currency").as("provider_currency"),
                amount.as("provider_amount_net"),
                ourStatus(col("state")).as("provider_status"));
    }

    /** OPEN -> ISSUED, SETTLED -> PAID, VOID -> CANCELLED. An unknown state gives null (then: STATUS_MISMATCH). */
    private static Column ourStatus(Column state) {
        Column status = null;
        for (Map.Entry<String, String> e : ReferenceData.PROVIDER_STATES.entrySet()) {
            Column matches = state.equalTo(e.getValue());
            status = status == null ? when(matches, e.getKey()) : status.when(matches, e.getKey());
        }
        return status;
    }

    /**
     * Pure transformation: one row per invoice_id from either side, with a result column.
     * FULL OUTER join keeps rows that exist on only one side (the other side's columns are null).
     * Both inputs are large, so Spark cannot broadcast one of them: it does a SortMergeJoin, which SHUFFLES
     * both sides by invoice_id, so that each pair of rows meets in the same partition.
     */
    static Dataset<Row> reconcile(Dataset<Row> invoices, Dataset<Row> provider) {
        Dataset<Row> joined = invoices.join(provider, invoices.col("invoice_id").equalTo(provider.col("provider_ref")), "full_outer");

        // eqNullSafe: null == null is true, null == "X" is false (plain equalTo would give null, not false).
        Column sameMoney = col("amount_net").eqNullSafe(col("provider_amount_net"))
                .and(col("currency").eqNullSafe(col("provider_currency")));
        Column result = when(col("provider_ref").isNull(), ReconResult.MISSING_AT_PROVIDER.name())
                .when(col("invoice_id").isNull(), ReconResult.MISSING_INTERNAL.name())
                // Money = amount AND currency: the same number in another currency is not the same amount.
                .when(not(sameMoney), ReconResult.AMOUNT_MISMATCH.name())
                .when(not(col("status").eqNullSafe(col("provider_status"))), ReconResult.STATUS_MISMATCH.name())
                .otherwise(ReconResult.MATCHED.name());

        return joined.select(
                coalesce(col("invoice_id"), col("provider_ref")).as("invoice_id"),
                result.as(RESULT),
                coalesce(col("customer_id"), col("provider_customer_id")).as("customer_id"),
                col("currency"),
                col("amount_net"),
                col("status"),
                col("provider_currency"),
                col("provider_amount_net"),
                col("provider_status"));
    }

    /** Pure transformation: only the problems. */
    static Dataset<Row> discrepancies(Dataset<Row> reconciled) {
        return reconciled.filter(col(RESULT).notEqual(ReconResult.MATCHED.name()));
    }
}
