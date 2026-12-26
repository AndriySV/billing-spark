package dev.learning.billingspark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.model.InvoiceSchemas;
import java.math.BigDecimal;
import java.sql.Date;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class ReconcileJobTest {

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSessionFactory.create("reconcile-test");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    private static Row ours(String id, String currency, String amount, String status) {
        return RowFactory.create(id, "C1", "DE", currency, Date.valueOf("2026-03-05"), new BigDecimal(amount), status);
    }

    private static Row theirs(String ref, String currency, long amountMinor, String state) {
        return RowFactory.create(ref, "C1", currency, amountMinor, state);
    }

    private static Dataset<Row> reconcile(List<Row> ours, List<Row> theirs) {
        return ReconcileJob.reconcile(
                spark.createDataFrame(ours, InvoiceSchemas.CLEAN_INVOICE),
                ReconcileJob.normalizeProvider(spark.createDataFrame(theirs, InvoiceSchemas.PROVIDER_EXPORT)));
    }

    /** "invoice_id result" per row, sorted. */
    private static List<String> results(Dataset<Row> reconciled) {
        return reconciled.select("invoice_id", ReconcileJob.RESULT).collectAsList().stream()
                .map(r -> r.mkString(" ")).sorted().toList();
    }

    @Test
    void itFindsOneResultPerRule() {
        Dataset<Row> reconciled = reconcile(
                List.of(
                        ours("I1", "EUR", "123.45", "PAID"),
                        ours("I2", "EUR", "10.00", "ISSUED"),
                        ours("I3", "EUR", "10.00", "ISSUED"),
                        ours("I4", "EUR", "10.00", "ISSUED"),
                        ours("I5", "EUR", "10.00", "ISSUED"),
                        ours("I6", "EUR", "10.00", "CANCELLED")),
                List.of(
                        theirs("I1", "EUR", 12_345L, "SETTLED"),   // same amount in cents, SETTLED = PAID
                        // I2: no provider row
                        theirs("I3", "EUR", 1_001L, "OPEN"),       // 10.01, not 10.00
                        theirs("I4", "GBP", 1_000L, "OPEN"),       // same number, other currency
                        theirs("I5", "EUR", 1_000L, "SETTLED"),    // PAID, not ISSUED
                        theirs("I6", "EUR", 1_000L, "REFUNDED"),   // a state we do not know
                        theirs("PRV-1", "EUR", 1_000L, "OPEN")));  // we never issued it

        assertEquals(List.of(
                "I1 MATCHED",
                "I2 MISSING_AT_PROVIDER",
                "I3 AMOUNT_MISMATCH",
                "I4 AMOUNT_MISMATCH",
                "I5 STATUS_MISMATCH",
                "I6 STATUS_MISMATCH",
                "PRV-1 MISSING_INTERNAL"), results(reconciled));
    }

    @Test
    void itConvertsCentsAndStatesToOurFormat() {
        Row row = ReconcileJob.normalizeProvider(
                spark.createDataFrame(List.of(theirs("I1", "EUR", 12_345L, "VOID")), InvoiceSchemas.PROVIDER_EXPORT)).first();

        BigDecimal amount = row.getAs("provider_amount_net");
        String status = row.getAs("provider_status");
        assertEquals(new BigDecimal("123.45"), amount);
        assertEquals("CANCELLED", status);
    }

    @Test
    void itKeepsOnlyProblemsInTheDiscrepancySchema() {
        Dataset<Row> discrepancies = ReconcileJob.discrepancies(reconcile(
                List.of(ours("I1", "EUR", "10.00", "PAID"), ours("I2", "EUR", "10.00", "PAID")),
                List.of(theirs("I1", "EUR", 1_000L, "SETTLED"))));

        assertEquals(InvoiceSchemas.RECON_DISCREPANCY, discrepancies.schema());
        assertEquals(List.of("I2 MISSING_AT_PROVIDER"), results(discrepancies));
    }
}
