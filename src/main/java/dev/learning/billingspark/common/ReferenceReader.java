package dev.learning.billingspark.common;

import dev.learning.billingspark.model.InvoiceSchemas;
import java.nio.file.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

/** Reads the reference data that several jobs need. */
public final class ReferenceReader {

    private ReferenceReader() {
    }

    /** rawDir/tax_rates/*.csv with columns country, tax_rate (decimal). Lazy: nothing is read yet. */
    public static Dataset<Row> taxRates(SparkSession spark, Path rawDir) {
        return spark.read()
                .schema(InvoiceSchemas.TAX_RATES)
                .option("header", "true")
                .csv(rawDir.resolve("tax_rates").toString());
    }
}
