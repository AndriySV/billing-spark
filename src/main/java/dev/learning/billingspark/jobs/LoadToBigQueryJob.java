package dev.learning.billingspark.jobs;

import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.lit;

import dev.learning.billingspark.common.ReferenceReader;
import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.model.InvoiceSchemas;
import java.nio.file.Path;
import java.sql.Date;
import java.time.LocalDate;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loads the pipeline's output into BigQuery. The tables must exist (sql/bigquery/01_schema.sql).
 * Two modes, because the report exists only after MonthlyRevenueJob:
 *   clean  [cleanDir=data/clean] [rejectedDir=data/rejected] [rawDir=data/raw] [dataset] [asOfDate=today]
 *          invoices and tax_rates are replaced completely (every run is a full snapshot); in rejected_invoices only
 *          the partition of asOfDate is replaced, so earlier days stay
 *   report [reportsDir=data/reports] [dataset]
 *          spark_monthly_revenue is replaced completely
 * dataset defaults to fin-events-lab.billing_dw.
 */
public final class LoadToBigQueryJob {

    private static final Logger LOG = LoggerFactory.getLogger(LoadToBigQueryJob.class);
    private static final String DEFAULT_DATASET = "fin-events-lab.billing_dw";
    private static final String CREDENTIALS_SCOPE = "https://www.googleapis.com/auth/cloud-platform";

    /** Columns of rejected/: the original text of the row plus why it was refused. */
    static final StructType REJECTED_INVOICE =
            InvoiceSchemas.RAW_INVOICE.add(CleanInvoicesJob.REJECT_REASON, DataTypes.StringType);

    public static void main(String[] args) {
        String mode = args.length > 0 ? args[0] : "clean";
        SparkSession spark = SparkSessionFactory.create("load-to-bigquery");
        try {
            switch (mode) {
                case "clean" -> loadClean(spark,
                        Path.of(args.length > 1 ? args[1] : "data/clean"),
                        Path.of(args.length > 2 ? args[2] : "data/rejected"),
                        Path.of(args.length > 3 ? args[3] : "data/raw"),
                        args.length > 4 ? args[4] : DEFAULT_DATASET,
                        args.length > 5 ? LocalDate.parse(args[5]) : LocalDate.now());
                case "report" -> loadReport(spark,
                        Path.of(args.length > 1 ? args[1] : "data/reports"),
                        args.length > 2 ? args[2] : DEFAULT_DATASET);
                default -> throw new IllegalArgumentException("Unknown mode '" + mode + "', expected clean or report");
            }
        } finally {
            SparkSessionFactory.stop(spark);
        }
    }

    private static void loadReport(SparkSession spark, Path reportsDir, String dataset) {
        Dataset<Row> report = readParquet(spark, reportsDir.resolve("monthly_revenue"), InvoiceSchemas.MONTHLY_REVENUE);
        overwrite(report, dataset, "spark_monthly_revenue", Map.of());
    }

    private static void loadClean(SparkSession spark, Path cleanDir, Path rejectedDir, Path rawDir, String dataset,
                            LocalDate asOfDate) {
        // Read and check both inputs before writing anything, so a wrong folder does not leave a half-done load.
        Dataset<Row> invoices = readParquet(spark, cleanDir.resolve("invoices"), InvoiceSchemas.CLEAN_INVOICE);
        Dataset<Row> rejected = readParquet(spark, rejectedDir.resolve("invoices"), REJECTED_INVOICE);

        overwrite(ReferenceReader.taxRates(spark, rawDir), dataset, "tax_rates", Map.of());
        overwrite(invoices, dataset, "invoices", Map.of());
        // DYNAMIC: replace only the partitions present in the data. Set on this write only: the default (STATIC)
        // is what the full overwrite of the other tables needs.
        overwrite(forLoad(rejected, asOfDate), dataset, "rejected_invoices",
                Map.of("spark.sql.sources.partitionOverwriteMode", "DYNAMIC"));
    }

    /**
     * Reads Parquet and fails if the files do not have the expected columns. Passing the schema to the reader is not
     * enough: Spark fills a column that is missing in the file with nulls, without an error.
     */
    private static Dataset<Row> readParquet(SparkSession spark, Path dir, StructType expected) {
        Dataset<Row> data = spark.read().parquet(dir.toString());
        requireColumns(data.schema(), expected, dir.toString());
        return data;
    }

    /** Compares names and types, in order. Nullability is ignored: Parquet reads every column as nullable. */
    static void requireColumns(StructType actual, StructType expected, String source) {
        List<String> actualColumns = columns(actual);
        List<String> expectedColumns = columns(expected);
        if (!actualColumns.equals(expectedColumns)) {
            throw new IllegalStateException(
                    "Unexpected columns in " + source + ": " + actualColumns + ", expected " + expectedColumns);
        }
    }

    private static List<String> columns(StructType schema) {
        return Arrays.stream(schema.fields()).map(f -> f.name() + " " + f.dataType().sql()).toList();
    }

    /** Pure transformation: adds the two columns that exist only in the warehouse. */
    static Dataset<Row> forLoad(Dataset<Row> rejected, LocalDate asOfDate) {
        return rejected
                .withColumn("as_of_date", lit(Date.valueOf(asOfDate)))
                .withColumn("loaded_at", current_timestamp());
    }

    /** Replaces rows of an existing table. Schema, partitioning and clustering stay as the DDL defined them. */
    private static void overwrite(Dataset<Row> rows, String dataset, String table, Map<String, String> options) {
        String target = dataset + "." + table;
        rows.write()
                .format("bigquery")
                // Default is "indirect", which needs a GCS bucket.
                .option("writeMethod", "direct")
                // The project that runs (and pays for) the jobs. Set it, so it does not depend on the credentials.
                .option("parentProject", dataset.substring(0, dataset.indexOf('.')))
                // With impersonated credentials the connector's write client asks for a token without scopes,
                // and Google rejects it (400). Naming the scope fixes it; other credential types accept it too.
                .option("credentialsScopes", CREDENTIALS_SCOPE)
                .options(options)
                .mode(SaveMode.Overwrite)
                .save(target);
        LOG.info("Overwrote {}", target);
    }
}
