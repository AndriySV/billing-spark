package dev.learning.billingspark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.generator.Defect;
import dev.learning.billingspark.model.InvoiceSchemas;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CleanInvoicesJobTest {

    private static final LocalDate AS_OF = LocalDate.of(2026, 12, 1);
    private static final Set<String> COUNTRIES = Set.of("DE", "US");

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSessionFactory.local("clean-invoices-test");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    private static Row invoice(String id, String customer, String country, String currency, String date, String amount,
            String status) {
        return RowFactory.create(id, customer, country, currency, date, amount, status);
    }

    private static Dataset<Row> validate(Row... rows) {
        return CleanInvoicesJob.validate(spark.createDataFrame(List.of(rows), InvoiceSchemas.RAW_INVOICE), COUNTRIES, AS_OF);
    }

    /** "invoice_id:reason" for each row, sorted, with OK for valid rows. */
    private static List<String> reasons(Dataset<Row> validated) {
        return validated.collectAsList().stream()
                .map(r -> r.<String>getAs("invoice_id") + ":"
                        + Objects.requireNonNullElse(r.<String>getAs(CleanInvoicesJob.REJECT_REASON), CleanInvoicesJob.OK))
                .sorted()
                .toList();
    }

    @Test
    void givesEachBadRowItsReason() {
        Dataset<Row> validated = validate(
                invoice("OK", "C1", "DE", "EUR", "2026-03-15", "100.00", "PAID"),
                invoice("NULL_FIELD", null, "DE", "EUR", "2026-03-15", "100.00", "PAID"),
                invoice("BLANK_FIELD", "C1", "  ", "EUR", "2026-03-15", "100.00", "PAID"),
                invoice("COUNTRY", "C1", "XX", "EUR", "2026-03-15", "100.00", "PAID"),
                invoice("CURRENCY", "C1", "DE", "XYZ", "2026-03-15", "100.00", "PAID"),
                invoice("STATUS", "C1", "DE", "EUR", "2026-03-15", "100.00", "UNKNOWN"),
                invoice("DATE_EU", "C1", "DE", "EUR", "15/03/2026", "100.00", "PAID"),
                invoice("DATE_MONTH", "C1", "DE", "EUR", "2026-13-01", "100.00", "PAID"),
                invoice("FUTURE", "C1", "DE", "EUR", "2026-12-02", "100.00", "PAID"),
                invoice("AMOUNT_TEXT", "C1", "DE", "EUR", "2026-03-15", "12,50", "PAID"),
                invoice("AMOUNT_NEG", "C1", "DE", "EUR", "2026-03-15", "-5.00", "PAID"),
                invoice("AMOUNT_ZERO", "C1", "DE", "EUR", "2026-03-15", "0.00", "PAID"));

        assertEquals(List.of(
                "AMOUNT_NEG:NON_POSITIVE_AMOUNT",
                "AMOUNT_TEXT:INVALID_AMOUNT",
                "AMOUNT_ZERO:NON_POSITIVE_AMOUNT",
                "BLANK_FIELD:MISSING_FIELD",
                "COUNTRY:INVALID_COUNTRY",
                "CURRENCY:INVALID_CURRENCY",
                "DATE_EU:BAD_DATE_FORMAT",
                "DATE_MONTH:BAD_DATE_FORMAT",
                "FUTURE:FUTURE_DATE",
                "NULL_FIELD:MISSING_FIELD",
                "OK:OK",
                "STATUS:INVALID_STATUS"), reasons(validated));
    }

    @Test
    void keepsOneValidCopyAndLeavesInvalidCopiesWithTheirReason() {
        Dataset<Row> validated = validate(
                invoice("DUP", "C1", "DE", "EUR", "2026-03-15", "100.00", "PAID"),
                invoice("DUP", "C1", "DE", "EUR", "2026-03-15", "100.00", "PAID"),
                invoice("BAD_DUP", "C1", "XX", "EUR", "2026-03-15", "100.00", "PAID"),
                invoice("BAD_DUP", "C1", "XX", "EUR", "2026-03-15", "100.00", "PAID"));

        assertEquals(List.of("BAD_DUP:INVALID_COUNTRY", "BAD_DUP:INVALID_COUNTRY", "DUP:DUPLICATE", "DUP:OK"),
                reasons(validated));
    }

    @Test
    void cleanRowsMatchTheCleanSchema() {
        Dataset<Row> validated = validate(invoice("OK", "C1", "DE", "EUR", "2026-03-15", "100.00", "PAID"));

        assertEquals(InvoiceSchemas.CLEAN_INVOICE, CleanInvoicesJob.cleanRows(validated).schema());
    }

    @Test
    void endToEndRejectsEachGeneratedDefectWithTheSameReason(@TempDir Path dir) throws Exception {
        Path raw = dir.resolve("raw");
        Map<Defect, Long> generated =
                GenerateDataJob.writeInvoices(raw.resolve("invoices/invoices.csv"), 20_000, 7L, AS_OF);
        GenerateDataJob.writeTaxRates(raw.resolve("tax_rates/tax_rates.csv"));

        Map<String, Long> counts = CleanInvoicesJob.run(spark, raw, dir.resolve("clean"), dir.resolve("rejected"), AS_OF);

        // Defect names match RejectReason names; NONE means the row must be clean ("OK").
        Map<String, Long> expected = generated.entrySet().stream().collect(Collectors.toMap(
                e -> e.getKey() == Defect.NONE ? CleanInvoicesJob.OK : e.getKey().name(), Map.Entry::getValue,
                Long::sum, TreeMap::new));
        assertEquals(expected, counts);

        Dataset<Row> clean = spark.read().parquet(dir.resolve("clean/invoices").toString());
        long cleanCount = clean.count();
        assertEquals(expected.get(CleanInvoicesJob.OK), cleanCount);
        assertEquals(cleanCount, clean.select("invoice_id").distinct().count());
    }
}
