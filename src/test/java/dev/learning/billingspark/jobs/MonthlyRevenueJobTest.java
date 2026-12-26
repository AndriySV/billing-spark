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

class MonthlyRevenueJobTest {

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSessionFactory.create("monthly-revenue-test");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    private static Row invoice(String id, String country, String currency, String date, String amount, String status) {
        return RowFactory.create(id, "C1", country, currency, Date.valueOf(date), new BigDecimal(amount), status);
    }

    private static Dataset<Row> report(Row... invoices) {
        Dataset<Row> taxRates = spark.createDataFrame(List.of(
                RowFactory.create("DE", new BigDecimal("0.1900")),
                RowFactory.create("US", new BigDecimal("0.0000"))), InvoiceSchemas.TAX_RATES);
        return MonthlyRevenueJob.monthlyRevenue(
                spark.createDataFrame(List.of(invoices), InvoiceSchemas.CLEAN_INVOICE), taxRates);
    }

    /** "month country currency count net tax gross" per row, sorted. */
    private static List<String> lines(Dataset<Row> report) {
        return report.collectAsList().stream().map(r -> r.mkString(" ")).sorted().toList();
    }

    @Test
    void sumsRevenuePerMonthCountryAndCurrency() {
        Dataset<Row> report = report(
                // 100.03 x 0.19 = 19.0057 -> 19.01 per invoice, so 38.02 for two.
                // (Rounding the total instead would give 200.06 x 0.19 = 38.0114 -> 38.01.)
                invoice("I1", "DE", "EUR", "2026-03-05", "100.03", "PAID"),
                invoice("I2", "DE", "EUR", "2026-03-20", "100.03", "ISSUED"),
                invoice("I3", "DE", "EUR", "2026-03-25", "999.99", "CANCELLED"),
                invoice("I4", "DE", "EUR", "2026-04-01", "50.00", "PAID"),
                invoice("I5", "US", "USD", "2026-03-10", "200.00", "PAID"));

        assertEquals(List.of(
                "2026-03 DE EUR 2 200.06 38.02 238.08",
                "2026-03 US USD 1 200.00 0.00 200.00",
                "2026-04 DE EUR 1 50.00 9.50 59.50"), lines(report));
    }

    @Test
    void reportMatchesTheReportSchema() {
        Dataset<Row> report = report(invoice("I1", "DE", "EUR", "2026-03-05", "100.00", "PAID"));

        assertEquals(InvoiceSchemas.MONTHLY_REVENUE, report.schema());
    }
}
