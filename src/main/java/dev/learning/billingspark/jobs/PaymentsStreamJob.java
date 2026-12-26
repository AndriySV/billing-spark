package dev.learning.billingspark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.window;

import dev.learning.billingspark.common.LabEndpoints;
import dev.learning.billingspark.common.PlanExplainer;
import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.model.InvoiceSchemas;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Objects;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import org.apache.spark.sql.types.DataTypes;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Structured Streaming (Phase 4): reads payment events from Kafka, counts them per 1-minute window (by paid_at, the
 * EVENT time) and currency, and writes each finished window to Postgres (lab.payments_per_minute) with an UPSERT.
 * Runs until it is stopped. Every 10 s Spark runs one micro-batch: a small batch job over the new Kafka records.
 *
 * Args (all optional): [bootstrapServers=ast-lab:39092,ast-lab:39094,ast-lab:39096] [topic=billing.payment.v1]
 *                      [jdbcUrl=jdbc:postgresql://ast-lab:5432/play_db] [checkpointDir=data/checkpoints/payments]
 * DB user and password: env PG_USER, PG_PASSWORD (on kind from the Secret billing-postgres, never in args or git).
 */
public final class PaymentsStreamJob {

    private static final Logger LOG = LoggerFactory.getLogger(PaymentsStreamJob.class);

    private static final String WINDOW = "1 minute";
    /** Events up to 2 minutes late still count. Later ones are dropped: their window is already written. */
    private static final String WATERMARK = "2 minutes";
    private static final String TRIGGER_INTERVAL = "10 seconds";
    /** At most this many Kafka records per micro-batch: after a long stop the backlog is read in steps, not at once. */
    private static final long MAX_RECORDS_PER_BATCH = 10_000;

    // ON CONFLICT: a repeated micro-batch (after a crash or restart) writes the same rows again, so the result stays the same.
    private static final String UPSERT_SQL = """
            INSERT INTO lab.payments_per_minute (window_start, window_end, currency, payment_count, amount)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (window_start, currency) DO UPDATE SET
                window_end = EXCLUDED.window_end,
                payment_count = EXCLUDED.payment_count,
                amount = EXCLUDED.amount,
                written_at = now()""";

    public static void main(String[] args) throws Exception {
        String bootstrapServers = args.length > 0 ? args[0] : LabEndpoints.KAFKA_BOOTSTRAP_SERVERS;
        String topic = args.length > 1 ? args[1] : LabEndpoints.PAYMENT_TOPIC;
        String jdbcUrl = args.length > 2 ? args[2] : LabEndpoints.POSTGRES_JDBC_URL;
        String checkpointDir = args.length > 3 ? args[3] : "data/checkpoints/payments";
        String dbUser = Objects.requireNonNull(System.getenv("PG_USER"), "env PG_USER is not set");
        String dbPassword = Objects.requireNonNull(System.getenv("PG_PASSWORD"), "env PG_PASSWORD is not set");

        SparkSession spark = SparkSessionFactory.create("payments-stream");
        try {
            // readStream: same DataFrame API as read, but the source has no end. Nothing runs before start().
            Dataset<Row> kafkaRows = spark.readStream()
                    .format("kafka")
                    .option("kafka.bootstrap.servers", bootstrapServers)
                    .option("subscribe", topic)
                    .option("maxOffsetsPerTrigger", MAX_RECORDS_PER_BATCH)
                    .load();
            Dataset<Row> perMinute = perMinute(parse(kafkaRows));
            PlanExplainer.explainIfEnabled("payments per minute", perMinute);

            // The checkpoint keeps the Kafka offsets and the open windows (state). After a restart the query goes on
            // from there: no event is lost, and the last micro-batch may run again (at-least-once, made safe by the UPSERT).
            StreamingQuery query = perMinute.writeStream()
                    .queryName("payments-per-minute")
                    // Append: a window is written once, when the watermark has passed its end (= it cannot change anymore).
                    .outputMode(OutputMode.Append())
                    .trigger(Trigger.ProcessingTime(TRIGGER_INTERVAL))
                    .option("checkpointLocation", checkpointDir)
                    .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) ->
                            upsert(batch, batchId, jdbcUrl, dbUser, dbPassword))
                    .start();
            LOG.info("Started: {} on {} -> {}, checkpoint {}", topic, bootstrapServers, jdbcUrl, checkpointDir);
            query.awaitTermination();
        } finally {
            SparkSessionFactory.stop(spark);
        }
    }

    /**
     * Kafka rows (value = JSON bytes) -> typed events: event_id, invoice_id, currency, amount, paid_at.
     * Events that cannot be read (bad JSON, bad amount or time) are dropped. try_cast: Spark 4 ANSI mode would throw.
     */
    static Dataset<Row> parse(Dataset<Row> kafkaRows) {
        return kafkaRows
                .select(from_json(col("value").cast(DataTypes.StringType), InvoiceSchemas.PAYMENT_EVENT).as("e"))
                .select(
                        col("e.event_id").as("event_id"),
                        col("e.invoice_id").as("invoice_id"),
                        col("e.currency").as("currency"),
                        col("e.amount").try_cast(InvoiceSchemas.MONEY).as("amount"),
                        col("e.paid_at").try_cast(DataTypes.TimestampType).as("paid_at"))
                .filter(col("currency").isNotNull().and(col("amount").isNotNull()).and(col("paid_at").isNotNull()));
    }

    /**
     * Events -> one row per (1-minute window, currency): InvoiceSchemas.PAYMENTS_PER_MINUTE.
     * The watermark tells Spark how long to keep a window open (in the state) for late events.
     * groupBy is a shuffle, like in a batch job; in a stream the open groups also stay in the state between micro-batches.
     */
    static Dataset<Row> perMinute(Dataset<Row> events) {
        return events
                .withWatermark("paid_at", WATERMARK)
                .groupBy(window(col("paid_at"), WINDOW), col("currency"))
                .agg(count(lit(1)).as("payment_count"), sum("amount").as("amount"))
                .select(
                        col("window.start").as("window_start"),
                        col("window.end").as("window_end"),
                        col("currency"),
                        col("payment_count"),
                        // sum() makes the type wider (decimal(28,2)); the table has NUMERIC(18,2).
                        col("amount").cast(InvoiceSchemas.MONEY).as("amount"));
    }

    /**
     * Runs on the driver once per micro-batch. In append mode a batch has only the windows that just finished:
     * a few rows (currencies x 1 minute), so collect() to the driver is fine. For big outputs, write from the
     * executors instead (foreachPartition, or the JDBC data source into a staging table).
     * One transaction per batch: the batch is written fully or not at all.
     */
    private static void upsert(Dataset<Row> batch, long batchId, String jdbcUrl, String user, String password)
            throws SQLException {
        List<Row> rows = batch.collectAsList();
        if (rows.isEmpty()) {
            return;
        }
        try (Connection connection = DriverManager.getConnection(jdbcUrl, user, password);
                PreparedStatement statement = connection.prepareStatement(UPSERT_SQL)) {
            connection.setAutoCommit(false);
            for (Row row : rows) {
                // Spark timestamps are moments in time (UTC inside); TIMESTAMPTZ stores a moment too.
                statement.setObject(1, row.getTimestamp(0).toInstant().atOffset(ZoneOffset.UTC));
                statement.setObject(2, row.getTimestamp(1).toInstant().atOffset(ZoneOffset.UTC));
                statement.setString(3, row.getString(2));
                statement.setLong(4, row.getLong(3));
                statement.setBigDecimal(5, row.getDecimal(4));
                statement.addBatch();
            }
            statement.executeBatch();
            connection.commit();
        }
        LOG.info("Batch {}: wrote {} windows", batchId, rows.size());
    }
}
