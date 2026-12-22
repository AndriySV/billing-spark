package dev.learning.billingspark.generator;

import java.math.BigDecimal;
import java.util.List;

/** Valid countries with their currency and tax rate. Used for invoices and for tax_rates.csv. */
public final class ReferenceData {

    public record Country(String code, String currency, BigDecimal taxRate) {
    }

    public static final List<Country> COUNTRIES = List.of(
            new Country("DE", "EUR", new BigDecimal("0.19")),
            new Country("FR", "EUR", new BigDecimal("0.20")),
            new Country("PL", "PLN", new BigDecimal("0.23")),
            new Country("GB", "GBP", new BigDecimal("0.20")),
            // Simplified: the US has no single national sales tax.
            new Country("US", "USD", new BigDecimal("0.00")));

    public static final List<String> STATUSES = List.of("ISSUED", "PAID", "CANCELLED");

    private ReferenceData() {
    }
}
