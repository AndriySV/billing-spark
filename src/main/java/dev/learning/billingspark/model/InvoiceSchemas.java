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

    /**
     * Monthly revenue report (output of MonthlyRevenueJob). Money columns are summed per group.
     * month is text "yyyy-MM": easy to read, and it sorts correctly as text.
     */
    public static final StructType MONTHLY_REVENUE = new StructType()
            .add("month", DataTypes.StringType)
            .add("country", DataTypes.StringType)
            .add("currency", DataTypes.StringType)
            .add("invoice_count", DataTypes.LongType, false)
            .add("amount_net", MONEY)
            .add("tax_amount", MONEY)
            .add("amount_gross", MONEY);

    /**
     * The payment provider's export (Phase 3). It is typed when read: it comes from a trusted system,
     * only in its own format (amount in cents, own state names), which ReconcileJob converts to ours.
     */
    public static final StructType PROVIDER_EXPORT = new StructType()
            .add("provider_ref", DataTypes.StringType)
            .add("account_id", DataTypes.StringType)
            .add("currency", DataTypes.StringType)
            .add("amount_minor", DataTypes.LongType)
            .add("state", DataTypes.StringType);

    /**
     * One problem found by ReconcileJob: our side and the provider's side next to each other.
     * A side is null when that side has no row (MISSING_AT_PROVIDER / MISSING_INTERNAL).
     */
    public static final StructType RECON_DISCREPANCY = new StructType()
            .add("invoice_id", DataTypes.StringType)
            .add("result", DataTypes.StringType, false)
            .add("customer_id", DataTypes.StringType)
            .add("currency", DataTypes.StringType)
            .add("amount_net", MONEY)
            .add("status", DataTypes.StringType)
            .add("provider_currency", DataTypes.StringType)
            .add("provider_amount_net", MONEY)
            .add("provider_status", DataTypes.StringType);

    /**
     * One payment event in Kafka (JSON, written by generator.PaymentEvent.toJson; Phase 4). All String, like RAW_INVOICE:
     * PaymentsStreamJob types the values itself with try_cast (amount is a JSON string, paid_at is ISO-8601 text).
     */
    public static final StructType PAYMENT_EVENT = new StructType()
            .add("event_id", DataTypes.StringType)
            .add("invoice_id", DataTypes.StringType)
            .add("currency", DataTypes.StringType)
            .add("amount", DataTypes.StringType)
            .add("paid_at", DataTypes.StringType);

    /** Payments per 1-minute window and currency (output of PaymentsStreamJob, table lab.payments_per_minute). */
    public static final StructType PAYMENTS_PER_MINUTE = new StructType()
            .add("window_start", DataTypes.TimestampType)
            .add("window_end", DataTypes.TimestampType)
            .add("currency", DataTypes.StringType)
            .add("payment_count", DataTypes.LongType, false)
            .add("amount", MONEY);

    /** Tax rates are trusted reference data, so they are typed when read. */
    public static final StructType TAX_RATES = new StructType()
            .add("country", DataTypes.StringType)
            .add("tax_rate", DataTypes.createDecimalType(5, 4));

    private InvoiceSchemas() {
    }
}
