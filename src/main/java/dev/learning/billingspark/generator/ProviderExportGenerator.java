package dev.learning.billingspark.generator;

import static dev.learning.billingspark.generator.InvoiceGenerator.pick;

import dev.learning.billingspark.model.ReferenceData;
import java.math.BigDecimal;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

/**
 * Creates the payment provider's export from our valid invoices, with some differences planted on purpose.
 * Pure logic, no I/O. The same seed and the same invoices always give the same export.
 */
public final class ProviderExportGenerator {

    /** Each discrepancy type gets this share of the valid invoices (4 types x 1% = about 4%). */
    private static final double DISCREPANCY_RATE = 0.01;

    /** What export() can plant on one of our invoices. MISSING_INTERNAL is not here: see unknownRecords(). */
    private static final Discrepancy[] PER_INVOICE = {
        Discrepancy.MISSING_AT_PROVIDER, Discrepancy.AMOUNT_MISMATCH, Discrepancy.STATUS_MISMATCH
    };
    /** Largest planted amount difference, in cents. */
    private static final int MAX_AMOUNT_DIFF_MINOR = 500;
    /** All our currencies have 2 decimal places (cents). A currency like JPY (0 places) would need a per-currency value. */
    private static final int MINOR_UNIT_DIGITS = 2;
    /** Provider state names in a fixed order (Map.of has no fixed order), so random picks are reproducible. */
    private static final List<String> STATES =
            ReferenceData.STATUSES.stream().map(ReferenceData.PROVIDER_STATES::get).toList();
    /** Mixed into the seed: two Random objects with the same seed give the same numbers as InvoiceGenerator. */
    private static final long SEED_SALT = 0x5052_5644L;

    private final Random random;

    public ProviderExportGenerator(long seed) {
        this.random = new Random(seed ^ SEED_SALT);
    }

    /** What the provider reports for one of our valid invoices. Its row (if any) goes to {@code out}. */
    public Discrepancy export(RawInvoice invoice, Consumer<ProviderRecord> out) {
        Discrepancy discrepancy = pickDiscrepancy();
        ProviderRecord exact = new ProviderRecord(
                invoice.invoiceId(),
                invoice.customerId(),
                invoice.currency(),
                new BigDecimal(invoice.amountNet()).movePointRight(MINOR_UNIT_DIGITS).longValueExact(),
                ReferenceData.PROVIDER_STATES.get(invoice.status()));
        switch (discrepancy) {
            case NONE -> out.accept(exact);
            case MISSING_AT_PROVIDER -> {
                // The provider never got this invoice: no row.
            }
            case AMOUNT_MISMATCH -> out.accept(exact.withAmountMinor(exact.amountMinor() + amountDiff()));
            case STATUS_MISMATCH -> out.accept(exact.withState(otherState(exact.state())));
            case MISSING_INTERNAL -> throw new IllegalStateException("Unknown rows are made in unknownRecords()");
        }
        return discrepancy;
    }

    /**
     * Rows the provider has but we never issued ("PRV-" instead of "INV-"), the same share as each other
     * discrepancy. They belong to no invoice of ours, so they are made once, after all invoices.
     * Returns how many were written (the expected MISSING_INTERNAL count).
     */
    public long unknownRecords(long validInvoices, Consumer<ProviderRecord> out) {
        long count = Math.round(validInvoices * DISCREPANCY_RATE);
        for (long n = 1; n <= count; n++) {
            out.accept(new ProviderRecord(
                    "PRV-%08d".formatted(n),
                    InvoiceGenerator.randomCustomerId(random),
                    pick(ReferenceData.CURRENCIES, random),
                    InvoiceGenerator.randomAmountMinor(random),
                    pick(STATES, random)));
        }
        return count;
    }

    private Discrepancy pickDiscrepancy() {
        int index = (int) (random.nextDouble() / DISCREPANCY_RATE);
        return index < PER_INVOICE.length ? PER_INVOICE[index] : Discrepancy.NONE;
    }

    /** A difference of 1..500 cents, up or down, never 0. */
    private long amountDiff() {
        long diff = random.nextInt(1, MAX_AMOUNT_DIFF_MINOR + 1);
        return random.nextBoolean() ? diff : -diff;
    }

    private String otherState(String state) {
        return pick(STATES.stream().filter(s -> !s.equals(state)).toList(), random);
    }
}
