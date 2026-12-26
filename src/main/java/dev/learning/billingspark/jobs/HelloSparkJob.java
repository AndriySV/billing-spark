package dev.learning.billingspark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.sum;

import dev.learning.billingspark.common.PlanExplainer;
import dev.learning.billingspark.common.SparkSessionFactory;
import java.math.BigDecimal;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/** Smoke test: proves that Spark runs on this machine. Not part of the real pipeline. */
public final class HelloSparkJob {

    // Explicit schema. Money is DecimalType(18,2), never double.
    static final StructType INVOICE_SCHEMA = new StructType()
            .add("invoice_id", DataTypes.StringType, false)
            .add("country", DataTypes.StringType, false)
            .add("amount_net", DataTypes.createDecimalType(18, 2), false);

    public static void main(String[] args) {
        SparkSession spark = SparkSessionFactory.create("hello-spark");
        try {
            Dataset<Row> result = revenueByCountry(sampleInvoices(spark));
            PlanExplainer.explainIfEnabled("hello-spark: revenue by country", result);
            // ACTION: show() makes Spark really run the plan above. Before this line nothing was computed.
            result.show();
        } finally {
            SparkSessionFactory.stop(spark);
        }
    }

    static Dataset<Row> sampleInvoices(SparkSession spark) {
        List<Row> rows = List.of(
                RowFactory.create("INV-1", "DE", new BigDecimal("100.00")),
                RowFactory.create("INV-2", "DE", new BigDecimal("50.50")),
                RowFactory.create("INV-3", "US", new BigDecimal("200.00")),
                RowFactory.create("INV-4", "US", new BigDecimal("-10.00")),
                RowFactory.create("INV-5", "FR", new BigDecimal("75.25")));
        return spark.createDataFrame(rows, INVOICE_SCHEMA);
    }

    /**
     * Pure transformation: Dataset in, Dataset out, no I/O. Easy to unit test.
     * LAZY: these calls only build a plan (like building a Java Stream pipeline without a terminal operation).
     */
    static Dataset<Row> revenueByCountry(Dataset<Row> invoices) {
        return invoices
                .filter(col("amount_net").gt(0))
                // groupBy + agg causes a shuffle: rows with the same country are moved to the same partition.
                .groupBy("country")
                .agg(sum("amount_net").alias("revenue"), count("*").alias("invoice_count"))
                .orderBy("country");
    }
}
