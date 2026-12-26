package dev.learning.billingspark.model;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

/** Valid codes, shared by the generator and the cleaning job. Countries with currency and tax rate also go to tax_rates.csv. */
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

    // Simplified: a real system would use the full ISO 4217 currency list.
    public static final List<String> CURRENCIES = COUNTRIES.stream().map(Country::currency).distinct().toList();

    public static final List<String> STATUSES = List.of("ISSUED", "PAID", "CANCELLED");

    /** Statuses that count as revenue: CANCELLED invoices are not revenue. */
    public static final List<String> REVENUE_STATUSES = List.of("ISSUED", "PAID");

    /**
     * All our currencies have 2 decimal places, so 1 unit = 100 minor units (cents). Used for the provider's
     * amount_minor. A currency like JPY (0 places) would need this per currency.
     */
    public static final int MINOR_UNIT_DIGITS = 2;

    /** Our status -> the payment provider's state name (used by the generator and by ReconcileJob). */
    public static final Map<String, String> PROVIDER_STATES = Map.of(
            "ISSUED", "OPEN",
            "PAID", "SETTLED",
            "CANCELLED", "VOID");

    private ReferenceData() {
    }
}
