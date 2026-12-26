package dev.learning.billingspark.jobs;

import static org.apache.spark.sql.functions.broadcast;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.sum;

import dev.learning.billingspark.common.PlanExplainer;
import dev.learning.billingspark.common.ReferenceReader;
import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.model.InvoiceSchemas;
import dev.learning.billingspark.model.ReferenceData;
import java.nio.file.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads clean invoices, adds tax from tax_rates and writes revenue per month, country and currency:
 *   reportsDir/monthly_revenue   one small Parquet file
 * Args (all optional): [cleanDir=data/clean] [rawDir=data/raw] [reportsDir=data/reports]
 * (rawDir is only used for the tax_rates reference file.)
 */
public final class MonthlyRevenueJob {

    private static final Logger LOG = LoggerFactory.getLogger(MonthlyRevenueJob.class);

    public static void main(String[] args) {
        Path cleanDir = Path.of(args.length > 0 ? args[0] : "data/clean");
        Path rawDir = Path.of(args.length > 1 ? args[1] : "data/raw");
        Path reportsDir = Path.of(args.length > 2 ? args[2] : "data/reports");

        SparkSession spark = SparkSessionFactory.create("monthly-revenue");
        try {
            run(spark, cleanDir, rawDir, reportsDir);
        } finally {
            SparkSessionFactory.stop(spark);
        }
    }

    /** I/O part: read, transform, write. Returns the number of report rows. */
    static long run(SparkSession spark, Path cleanDir, Path rawDir, Path reportsDir) {
        // Parquet files already contain a schema. Giving ours anyway makes the read fail fast
        // if CleanInvoicesJob ever writes something different (the schema is the contract).
        Path out = reportsDir.resolve("monthly_revenue");
        Dataset<Row> invoices = spark.read().schema(InvoiceSchemas.CLEAN_INVOICE).parquet(cleanDir.resolve("invoices").toString());

        // The report has only ~100 rows, so 8 small files make no sense. coalesce(1) merges partitions
        // WITHOUT a shuffle. sortWithinPartitions then sorts that one partition, also without a shuffle.
        Dataset<Row> report = monthlyRevenue(invoices, ReferenceReader.taxRates(spark, rawDir))
                .coalesce(1)
                .sortWithinPartitions("month", "country", "currency");
        PlanExplainer.explainIfEnabled("monthly-revenue: report", report);
        report.write().mode(SaveMode.Overwrite).parquet(out.toString());

        // A second action: Spark reads the small report file, not the 1M invoices.
        long rows = spark.read().parquet(out.toString()).count();
        LOG.info("Wrote {} report rows to {}", rows, out.toAbsolutePath());
        return rows;
    }

    /**
     * Pure transformation: revenue per month, country and currency.
     * Tax is rounded per invoice (as printed on a real invoice), then summed.
     */
    static Dataset<Row> monthlyRevenue(Dataset<Row> invoices, Dataset<Row> taxRates) {
        return invoices
                .filter(col("status").isInCollection(ReferenceData.REVENUE_STATUSES))
                // tax_rates is tiny, so broadcast() sends a full copy of it to every task. Then each task joins its own
                // partition of invoices locally, and the 1M invoices are NOT shuffled (BroadcastHashJoin in the plan).
                // Inner join is safe: CleanInvoicesJob already rejected countries that are not in tax_rates.
                .join(broadcast(taxRates), "country")
                .withColumn("tax_amount", round(col("amount_net").multiply(col("tax_rate")), 2).cast(InvoiceSchemas.MONEY))
                .withColumn("amount_gross", col("amount_net").plus(col("tax_amount")).cast(InvoiceSchemas.MONEY))
                // groupBy = SHUFFLE by (month, country, currency). Currency is a key on purpose: never sum different currencies.
                .groupBy(date_format(col("issue_date"), "yyyy-MM").as("month"), col("country"), col("currency"))
                .agg(
                        count("*").as("invoice_count"),
                        sum("amount_net").cast(InvoiceSchemas.MONEY).as("amount_net"),
                        sum("tax_amount").cast(InvoiceSchemas.MONEY).as("tax_amount"),
                        sum("amount_gross").cast(InvoiceSchemas.MONEY).as("amount_gross"));
    }
}
