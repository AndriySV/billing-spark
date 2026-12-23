package dev.learning.billingspark.model;

import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructType;

/** Explicit schemas of the pipeline's datasets. The column order must match the CSV files (Spark matches by position). */
public final class InvoiceSchemas {

    /** Money: exact decimal, never double. */
    public static final DecimalType MONEY = DataTypes.createDecimalType(18, 2);

    /**
     * Raw invoices: every column is String on purpose. Raw data can be broken, and we want to keep
     * the original text of bad rows. Typing happens in CleanInvoicesJob.
     */
    public static final StructType RAW_INVOICE = new StructType()
            .add("invoice_id", DataTypes.StringType)
            .add("customer_id", DataTypes.StringType)
            .add("country", DataTypes.StringType)
            .add("currency", DataTypes.StringType)
            .add("issue_date", DataTypes.StringType)
            .add("amount_net", DataTypes.StringType)
            .add("status", DataTypes.StringType);

    /** Clean invoices (output of CleanInvoicesJob, input of the report jobs). */
    public static final StructType CLEAN_INVOICE = new StructType()
            .add("invoice_id", DataTypes.StringType)
            .add("customer_id", DataTypes.StringType)
            .add("country", DataTypes.StringType)
            .add("currency", DataTypes.StringType)
            .add("issue_date", DataTypes.DateType)
            .add("amount_net", MONEY)
            .add("status", DataTypes.StringType);

    /** Tax rates are trusted reference data, so they are typed when read. */
    public static final StructType TAX_RATES = new StructType()
            .add("country", DataTypes.StringType)
            .add("tax_rate", DataTypes.createDecimalType(5, 4));

    private InvoiceSchemas() {
    }
}
