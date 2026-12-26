package dev.learning.billingspark.generator;

import dev.learning.billingspark.model.ReferenceData;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

/**
 * Creates invoice rows, some of them dirty on purpose. Pure logic, no I/O: the caller decides where rows go.
 * The same seed and asOfDate always give the same rows, so runs and tests are reproducible.
 */
public final class InvoiceGenerator {

    /** Each defect type gets this share of the rows (7 types x 1% = about 7% dirty rows). */
    private static final double DEFECT_RATE = 0.01;

    private static final Defect[] DEFECTS =
            Arrays.stream(Defect.values()).filter(d -> d != Defect.NONE).toArray(Defect[]::new);
    private static final List<String> BAD_COUNTRIES = List.of("XX", "ZZ", "D3");
    private static final List<String> BAD_CURRENCIES = List.of("XYZ", "ABC", "EU");
    private static final DateTimeFormatter EUROPEAN_DATE = DateTimeFormatter.ofPattern("dd/MM/yyyy");

    public record GeneratedRow(RawInvoice invoice, Defect defect) {
    }

    private final long seed;
    private final LocalDate asOfDate;

    public InvoiceGenerator(long seed, LocalDate asOfDate) {
        this.seed = seed;
        this.asOfDate = asOfDate;
    }

    /** Sends rows one by one to {@code out}, so 1M rows never have to be in memory at the same time. */
    public void generate(int rows, Consumer<GeneratedRow> out) {
        Random random = new Random(seed);
        GeneratedRow previous = null;
        for (int n = 1; n <= rows; n++) {
            Defect defect = pickDefect(random);
            // A duplicate copies the previous row, so the first row cannot be one.
            if (defect == Defect.DUPLICATE && previous == null) {
                defect = Defect.NONE;
            }
            GeneratedRow row;
            if (defect == Defect.DUPLICATE) {
                // A copy of a bad row is still rejected for its first problem, so it keeps that label.
                row = new GeneratedRow(previous.invoice(), previous.defect() == Defect.NONE ? Defect.DUPLICATE : previous.defect());
            } else {
                row = new GeneratedRow(applyDefect(validInvoice(n, random), defect, random), defect);
            }
            out.accept(row);
            previous = row;
        }
    }

    private static Defect pickDefect(Random random) {
        int index = (int) (random.nextDouble() / DEFECT_RATE);
        return index < DEFECTS.length ? DEFECTS[index] : Defect.NONE;
    }

    private RawInvoice validInvoice(int n, Random random) {
        ReferenceData.Country country = pick(ReferenceData.COUNTRIES, random);
        return new RawInvoice(
                invoiceId(n),
                randomCustomerId(random),
                country.code(),
                country.currency(),
                asOfDate.minusDays(random.nextInt(730)).toString(),
                randomAmount(random),
                pick(ReferenceData.STATUSES, random));
    }

    private RawInvoice applyDefect(RawInvoice v, Defect defect, Random random) {
        return switch (defect) {
            case NONE -> v;
            case DUPLICATE -> throw new IllegalArgumentException("Duplicates are made in generate()");
            case MISSING_FIELD -> switch (random.nextInt(3)) {
                case 0 -> v.withCustomerId("");
                case 1 -> v.withCountry("");
                default -> v.withAmountNet("");
            };
            case NON_POSITIVE_AMOUNT -> v.withAmountNet(random.nextBoolean() ? "0.00" : "-" + v.amountNet());
            case INVALID_COUNTRY -> v.withCountry(pick(BAD_COUNTRIES, random));
            case INVALID_CURRENCY -> v.withCurrency(pick(BAD_CURRENCIES, random));
            case BAD_DATE_FORMAT -> v.withIssueDate(switch (random.nextInt(3)) {
                case 0 -> LocalDate.parse(v.issueDate()).format(EUROPEAN_DATE);
                case 1 -> "2026-13-01";
                default -> "yesterday";
            });
            case FUTURE_DATE -> v.withIssueDate(asOfDate.plusDays(random.nextInt(1, 366)).toString());
        };
    }

    // Shared with ProviderExportGenerator and PaymentEventGenerator, so their rows look like (and join to) real invoices.

    static String invoiceId(int n) {
        return "INV-%08d".formatted(n);
    }

    static String randomCustomerId(Random random) {
        return "CUST-%04d".formatted(random.nextInt(1, 2001));
    }

    /** 100..500000 cents = 1.00..5000.00. */
    static int randomAmountMinor(Random random) {
        return random.nextInt(100, 500_001);
    }

    /** Same range as randomAmountMinor, as text with 2 decimals. BigDecimal with scale 2, never double. */
    static String randomAmount(Random random) {
        return BigDecimal.valueOf(randomAmountMinor(random), 2).toPlainString();
    }

    static <T> T pick(List<T> values, Random random) {
        return values.get(random.nextInt(values.size()));
    }
}
