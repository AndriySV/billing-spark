package dev.learning.billingspark.jobs;

import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.sum;
import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.generator.Defect;
import dev.learning.billingspark.model.ReferenceData;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** The whole pipeline on small data in a temp folder: generate -> clean -> report -> reconcile. */
class PipelineEndToEndTest {

    private static final LocalDate AS_OF = LocalDate.of(2026, 12, 1);

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSessionFactory.create("pipeline-e2e-test");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @Test
    void generateCleanReportReconcile(@TempDir Path dir) throws Exception {
        Path raw = dir.resolve("raw");
        Path clean = dir.resolve("clean");
        Path reports = dir.resolve("reports");

        GenerateDataJob.Counts generatedCounts = GenerateDataJob.writeRawData(raw, 20_000, 7L, AS_OF);
        Map<Defect, Long> generated = generatedCounts.defects();
        Map<String, Long> rejectCounts = CleanInvoicesJob.run(spark, raw, clean, dir.resolve("rejected"), AS_OF);
        MonthlyRevenueJob.run(spark, clean, raw, reports);
        Map<String, Long> reconCounts = ReconcileJob.run(spark, clean, raw, dir.resolve("reconciliation"));

        // 1. Clean: every generated defect is rejected with the same reason (Defect names = RejectReason names).
        Map<String, Long> expectedCounts = generated.entrySet().stream().collect(Collectors.toMap(
                e -> e.getKey() == Defect.NONE ? CleanInvoicesJob.OK : e.getKey().name(), Map.Entry::getValue,
                Long::sum, TreeMap::new));
        assertEquals(expectedCounts, rejectCounts);

        Dataset<Row> cleanInvoices = spark.read().parquet(clean.resolve("invoices").toString());
        assertEquals(cleanInvoices.count(), cleanInvoices.select("invoice_id").distinct().count());

        // 2. Report: adds up to exactly the same totals as the clean revenue invoices.
        Row expected = cleanInvoices
                .filter(cleanInvoices.col("status").isInCollection(ReferenceData.REVENUE_STATUSES))
                .agg(count("*"), sum("amount_net"))
                .first();
        Row actual = spark.read().parquet(reports.resolve("monthly_revenue").toString())
                .agg(sum("invoice_count"), sum("amount_net"), sum("tax_amount"), sum("amount_gross"))
                .first();

        assertEquals(expected.getLong(0), actual.getLong(0));
        assertEquals(expected.getDecimal(1), actual.getDecimal(1));
        assertEquals(actual.getDecimal(1).add(actual.getDecimal(2)), actual.getDecimal(3));

        // 3. Reconcile: every planted discrepancy is found (Discrepancy names = ReconResult names).
        Map<String, Long> expectedRecon = new TreeMap<>();
        generatedCounts.discrepancies().forEach((discrepancy, count) -> expectedRecon.put(discrepancy.name(), count));
        assertEquals(expectedRecon, reconCounts);
    }
}
