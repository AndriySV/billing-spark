package dev.learning.billingspark.jobs;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.learning.billingspark.common.SparkSessionFactory;
import dev.learning.billingspark.model.InvoiceSchemas;
import java.sql.Date;
import java.time.LocalDate;
import java.util.List;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class LoadToBigQueryJobTest {

    private static SparkSession spark;

    @BeforeAll
    static void startSpark() {
        spark = SparkSessionFactory.create("load-to-bigquery-test");
    }

    @AfterAll
    static void stopSpark() {
        spark.stop();
    }

    @Test
    void addsRunDateAndLoadTimeToRejectedRows() {
        Row rejected = RowFactory.create("INV-1", "C1", "DE", "EUR", "yesterday", "1.00", "PAID", "BAD_DATE_FORMAT");

        Row loaded = LoadToBigQueryJob.forLoad(
                        spark.createDataFrame(List.of(rejected), LoadToBigQueryJob.REJECTED_INVOICE),
                        LocalDate.of(2026, 12, 28))
                .first();

        assertEquals("yesterday", loaded.getAs("issue_date"));
        assertEquals(Date.valueOf("2026-12-28"), loaded.getAs("as_of_date"));
        assertFalse(loaded.isNullAt(loaded.fieldIndex("loaded_at")));
    }

    @Test
    void acceptsExpectedColumnsAndRejectsOthers() {
        assertDoesNotThrow(() -> LoadToBigQueryJob.requireColumns(
                InvoiceSchemas.CLEAN_INVOICE, InvoiceSchemas.CLEAN_INVOICE, "clean"));
        // RAW_INVOICE has the same names, but the date and the amount are still text.
        assertThrows(IllegalStateException.class, () -> LoadToBigQueryJob.requireColumns(
                InvoiceSchemas.RAW_INVOICE, InvoiceSchemas.CLEAN_INVOICE, "raw"));
    }
}
