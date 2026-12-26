package dev.learning.billingspark.generator;

import dev.learning.billingspark.model.InvoiceSchemas;

/**
 * One line of the payment provider's export. The provider has its own format, as real exports do:
 * other column names, the amount in minor units (cents) and its own state names (see ReferenceData.PROVIDER_STATES).
 */
public record ProviderRecord(String providerRef, String accountId, String currency, long amountMinor, String state) {

    // Built from the Spark schema: Spark matches CSV columns by position, so both must have the same order.
    public static final String CSV_HEADER = String.join(",", InvoiceSchemas.PROVIDER_EXPORT.fieldNames());

    /** No value contains a comma or a quote, so a simple join is a valid CSV line. */
    public String toCsvLine() {
        return String.join(",", providerRef, accountId, currency, Long.toString(amountMinor), state);
    }

    public ProviderRecord withAmountMinor(long value) {
        return new ProviderRecord(providerRef, accountId, currency, value, state);
    }

    public ProviderRecord withState(String value) {
        return new ProviderRecord(providerRef, accountId, currency, amountMinor, value);
    }
}
