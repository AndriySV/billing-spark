package dev.learning.billingspark.generator;

import dev.learning.billingspark.model.InvoiceSchemas;

/**
 * One invoice line as it is written to the raw CSV file.
 * All fields are String on purpose: raw data can be broken, so it is not typed yet.
 * Typing (dates, decimals) is the job of CleanInvoicesJob.
 */
public record RawInvoice(
        String invoiceId,
        String customerId,
        String country,
        String currency,
        String issueDate,
        String amountNet,
        String status) {

    // Built from the Spark schema: Spark matches CSV columns by position, so both must have the same order.
    public static final String CSV_HEADER = String.join(",", InvoiceSchemas.RAW_INVOICE.fieldNames());

    /** No value contains a comma or a quote, so a simple join is a valid CSV line. */
    public String toCsvLine() {
        return String.join(",", invoiceId, customerId, country, currency, issueDate, amountNet, status);
    }

    // Records are immutable, so "changing" a field means making a copy with one new value.

    public RawInvoice withCustomerId(String value) {
        return new RawInvoice(invoiceId, value, country, currency, issueDate, amountNet, status);
    }

    public RawInvoice withCountry(String value) {
        return new RawInvoice(invoiceId, customerId, value, currency, issueDate, amountNet, status);
    }

    public RawInvoice withCurrency(String value) {
        return new RawInvoice(invoiceId, customerId, country, value, issueDate, amountNet, status);
    }

    public RawInvoice withIssueDate(String value) {
        return new RawInvoice(invoiceId, customerId, country, currency, value, amountNet, status);
    }

    public RawInvoice withAmountNet(String value) {
        return new RawInvoice(invoiceId, customerId, country, currency, issueDate, value, status);
    }
}
