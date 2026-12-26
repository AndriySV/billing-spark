package dev.learning.billingspark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.learning.billingspark.common.SparkSessionFactory;
import java.math.BigDecimal;
import java.util.List;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class HelloSparkJobTest {

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSessionFactory.create("hello-spark-test");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @Test
    void sumsOnlyPositiveAmountsPerCountry() {
        // collectAsList() is an ACTION: it triggers the computation and brings rows to the driver.
        List<Row> rows = HelloSparkJob.revenueByCountry(HelloSparkJob.sampleInvoices(spark)).collectAsList();

        assertEquals(3, rows.size());
        assertEquals("DE", rows.get(0).getString(0));
        assertEquals(new BigDecimal("150.50"), rows.get(0).getDecimal(1));
        assertEquals("FR", rows.get(1).getString(0));
        assertEquals("US", rows.get(2).getString(0));
        // The -10.00 invoice is filtered out, so US has one invoice and 200.00.
        assertEquals(new BigDecimal("200.00"), rows.get(2).getDecimal(1));
        assertEquals(1L, rows.get(2).getLong(2));
    }
}
