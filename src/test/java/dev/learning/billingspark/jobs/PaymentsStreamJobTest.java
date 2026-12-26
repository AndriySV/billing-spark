package dev.learning.billingspark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.generator.PaymentEvent;
import dev.learning.billingspark.model.InvoiceSchemas;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * The stream logic tested on a normal (batch) DataFrame: parse and perMinute do not know if their input is a stream.
 * On a batch DataFrame the watermark does nothing, so every window is complete.
 */
class PaymentsStreamJobTest {

    /** The Kafka source gives the message as bytes in the column "value" (other columns are not used). */
    private static final StructType KAFKA_ROW = new StructType().add("value", DataTypes.BinaryType);

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSessionFactory.create("payments-stream-test");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    private static Row kafkaRow(String json) {
        return RowFactory.create(json.getBytes(StandardCharsets.UTF_8));
    }

    private static Row event(String currency, String amount, String paidAt) {
        return kafkaRow(new PaymentEvent("E1", "INV-00000001", currency, amount, Instant.parse(paidAt)).toJson());
    }

    private static Dataset<Row> parse(List<Row> rows) {
        return PaymentsStreamJob.parse(spark.createDataFrame(rows, KAFKA_ROW));
    }

    @Test
    void itReadsTheProducerJsonAndDropsBadEvents() {
        Dataset<Row> events = parse(List.of(
                // Instant.toString() as the producer sends it, with nanoseconds: Spark keeps microseconds.
                event("EUR", "12.34", "2026-12-26T10:00:05.123456789Z"),
                kafkaRow("not json"),
                event("EUR", "abc", "2026-12-26T10:00:05Z"),
                kafkaRow("""
                        {"event_id":"E2","invoice_id":"INV-2","currency":"EUR","amount":"1.00","paid_at":"yesterday"}""")));

        List<Row> rows = events.collectAsList();
        assertEquals(1, rows.size());
        Row row = rows.get(0);
        String currency = row.getAs("currency");
        BigDecimal amount = row.getAs("amount");
        Timestamp paidAt = row.getAs("paid_at");
        assertEquals("EUR", currency);
        assertEquals(new BigDecimal("12.34"), amount);
        assertEquals(Instant.parse("2026-12-26T10:00:05.123456Z"), paidAt.toInstant());
    }

    @Test
    void itCountsAndSumsPerMinuteAndCurrency() {
        Dataset<Row> perMinute = PaymentsStreamJob.perMinute(parse(List.of(
                event("EUR", "10.00", "2026-12-26T10:00:00Z"),
                event("EUR", "2.50", "2026-12-26T10:00:59.999Z"),
                event("USD", "1.00", "2026-12-26T10:00:30Z"),
                // 10:01:00 belongs to the next window: a window is [start, end).
                event("EUR", "5.00", "2026-12-26T10:01:00Z"))));

        assertEquals(
                List.of(
                        "2026-12-26T10:00:00Z..2026-12-26T10:01:00Z EUR 2 12.50",
                        "2026-12-26T10:00:00Z..2026-12-26T10:01:00Z USD 1 1.00",
                        "2026-12-26T10:01:00Z..2026-12-26T10:02:00Z EUR 1 5.00"),
                perMinute.collectAsList().stream()
                        .map(r -> r.getTimestamp(0).toInstant() + ".." + r.getTimestamp(1).toInstant() + " "
                                + r.getString(2) + " " + r.getLong(3) + " " + r.getDecimal(4).toPlainString())
                        .sorted()
                        .toList());
        assertEquals(
                InvoiceSchemas.PAYMENTS_PER_MINUTE.simpleString(),
                perMinute.schema().simpleString());
    }
}
