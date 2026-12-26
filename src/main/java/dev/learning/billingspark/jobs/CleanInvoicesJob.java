package dev.learning.billingspark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.trim;
import static org.apache.spark.sql.functions.try_to_date;
import static org.apache.spark.sql.functions.when;

import dev.learning.billingspark.common.PlanExplainer;
import dev.learning.billingspark.common.ReferenceReader;
import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.model.InvoiceSchemas;
import dev.learning.billingspark.model.ReferenceData;
import dev.learning.billingspark.model.RejectReason;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads raw invoices (CSV), validates them, removes duplicates and writes:
 *   cleanDir/invoices     typed rows (Parquet, schema InvoiceSchemas.CLEAN_INVOICE)
 *   rejectedDir/invoices  bad rows as original text + reject_reason (Parquet)
 * Args (all optional): [rawDir=data/raw] [cleanDir=data/clean] [rejectedDir=data/rejected] [asOfDate=today]
 * asOfDate defines "future"; use the same value as for GenerateDataJob.
 */
public final class CleanInvoicesJob {

    private static final Logger LOG = LoggerFactory.getLogger(CleanInvoicesJob.class);

    static final String REJECT_REASON = "reject_reason";
    static final String OK = "OK";
    private static final String PARSED_DATE = "parsed_issue_date";
    private static final String PARSED_AMOUNT = "parsed_amount_net";

    public static void main(String[] args) {
        Path rawDir = Path.of(args.length > 0 ? args[0] : "data/raw");
        Path cleanDir = Path.of(args.length > 1 ? args[1] : "data/clean");
        Path rejectedDir = Path.of(args.length > 2 ? args[2] : "data/rejected");
        LocalDate asOfDate = args.length > 3 ? LocalDate.parse(args[3]) : LocalDate.now();

        SparkSession spark = SparkSessionFactory.create("clean-invoices");
        try {
            run(spark, rawDir, cleanDir, rejectedDir, asOfDate);
        } finally {
            SparkSessionFactory.stop(spark);
        }
    }

    /** I/O part: read, transform, write. Returns row counts by reject reason ("OK" = clean). */
    static Map<String, Long> run(SparkSession spark, Path rawDir, Path cleanDir, Path rejectedDir, LocalDate asOfDate) {
        Dataset<Row> raw = spark.read()
                .schema(InvoiceSchemas.RAW_INVOICE)
                .option("header", "true")
                .csv(rawDir.resolve("invoices").toString());

        // Valid countries come from the reference file (the list of countries we have tax rates for),
        // not from code. The file is tiny, so we bring it to the driver as a Java Set.
        // collectAsList() is an ACTION: this line already runs a small Spark job.
        Set<String> validCountries = new HashSet<>(ReferenceReader.taxRates(spark, rawDir)
                .select("country")
                .as(Encoders.STRING())
                .collectAsList());

        // We use this result 3 times (two writes and the counts). Without cache() every action would read
        // and parse the CSV again from the start, because Spark is lazy and keeps only the plan, not the data.
        Dataset<Row> validated = validate(raw, validCountries, asOfDate);
        // Explain BEFORE cache(): after it, the plan would only show "read from cache" and hide the real work.
        PlanExplainer.explainIfEnabled("clean-invoices: validate", validated);
        validated.cache();
        try {
            cleanRows(validated).write().mode(SaveMode.Overwrite).parquet(cleanDir.resolve("invoices").toString());
            rejectedRows(validated).write().mode(SaveMode.Overwrite).parquet(rejectedDir.resolve("invoices").toString());

            Map<String, Long> counts = new TreeMap<>();
            for (Row row : validated.groupBy(REJECT_REASON).count().collectAsList()) {
                counts.put(row.isNullAt(0) ? OK : row.getString(0), row.getLong(1));
            }
            LOG.info("Cleaned invoices from {} (asOfDate={})", rawDir.toAbsolutePath(), asOfDate);
            counts.forEach((reason, count) -> LOG.info("  {}: {}", reason, count));
            return counts;
        } finally {
            validated.unpersist();
        }
    }

    /**
     * Pure transformation. Adds typed columns and reject_reason (null = valid row).
     * The rules are checked in order and the first failing rule wins, like an if / else-if chain.
     */
    static Dataset<Row> validate(Dataset<Row> raw, Set<String> validCountries, LocalDate asOfDate) {
        // try_* functions return null for bad input. Plain cast / to_date would throw and stop the whole job,
        // because Spark 4 runs in ANSI mode by default.
        Dataset<Row> parsed = raw
                .withColumn(PARSED_DATE, try_to_date(col("issue_date"), "yyyy-MM-dd"))
                .withColumn(PARSED_AMOUNT, col("amount_net").try_cast(InvoiceSchemas.MONEY));

        Column missingField = Arrays.stream(InvoiceSchemas.RAW_INVOICE.fieldNames())
                .map(name -> col(name).isNull().or(trim(col(name)).equalTo("")))
                .reduce(Column::or)
                .orElseThrow();

        Column reason = when(missingField, RejectReason.MISSING_FIELD.name())
                .when(not(col("country").isInCollection(validCountries)), RejectReason.INVALID_COUNTRY.name())
                .when(not(col("currency").isInCollection(ReferenceData.CURRENCIES)), RejectReason.INVALID_CURRENCY.name())
                .when(not(col("status").isInCollection(ReferenceData.STATUSES)), RejectReason.INVALID_STATUS.name())
                .when(col(PARSED_DATE).isNull(), RejectReason.BAD_DATE_FORMAT.name())
                .when(col(PARSED_DATE).gt(lit(asOfDate)), RejectReason.FUTURE_DATE.name())
                .when(col(PARSED_AMOUNT).isNull(), RejectReason.INVALID_AMOUNT.name())
                .when(col(PARSED_AMOUNT).leq(0), RejectReason.NON_POSITIVE_AMOUNT.name());

        // Duplicates: number the rows inside each invoice_id group. Valid rows come first (null reason first),
        // so the first valid row is kept and other valid copies become DUPLICATE. Invalid rows keep their reason.
        // partitionBy causes a SHUFFLE: all rows with the same invoice_id move to the same partition.
        Column rowNumber = row_number().over(Window.partitionBy("invoice_id").orderBy(reason.asc_nulls_first()));

        return parsed.withColumn(REJECT_REASON,
                when(reason.isNull().and(rowNumber.gt(1)), RejectReason.DUPLICATE.name()).otherwise(reason));
    }

    /** Pure transformation: valid rows with real types (date, decimal). */
    static Dataset<Row> cleanRows(Dataset<Row> validated) {
        return validated
                .filter(col(REJECT_REASON).isNull())
                .select(
                        col("invoice_id"),
                        col("customer_id"),
                        col("country"),
                        col("currency"),
                        col(PARSED_DATE).as("issue_date"),
                        col(PARSED_AMOUNT).as("amount_net"),
                        col("status"));
    }

    /** Pure transformation: bad rows as original text, plus the reason. */
    static Dataset<Row> rejectedRows(Dataset<Row> validated) {
        return validated.filter(col(REJECT_REASON).isNotNull()).drop(PARSED_DATE, PARSED_AMOUNT);
    }
}
