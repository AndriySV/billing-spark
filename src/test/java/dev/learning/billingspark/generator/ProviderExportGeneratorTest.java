package dev.learning.billingspark.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.learning.billingspark.model.ReferenceData;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Plain JUnit, no SparkSession: the generator is plain Java. */
class ProviderExportGeneratorTest {

    private static final RawInvoice INVOICE =
            new RawInvoice("INV-00000001", "CUST-0001", "DE", "EUR", "2026-01-15", "123.45", "PAID");
    /** INVOICE in the provider's format: amount in cents, PAID -> SETTLED. */
    private static final ProviderRecord EXACT = new ProviderRecord("INV-00000001", "CUST-0001", "EUR", 12_345L, "SETTLED");

    /** The label of one export() call and the rows it wrote. */
    private record Exported(Discrepancy label, List<ProviderRecord> records) {
    }

    /** Exports the same invoice many times, so every discrepancy shows up. */
    private static List<Exported> exportMany(long seed, int times) {
        ProviderExportGenerator generator = new ProviderExportGenerator(seed);
        List<Exported> result = new ArrayList<>();
        for (int i = 0; i < times; i++) {
            List<ProviderRecord> records = new ArrayList<>();
            Discrepancy label = generator.export(INVOICE, records::add);
            result.add(new Exported(label, records));
        }
        return result;
    }

    @Test
    void itPlantsEveryPerInvoiceDiscrepancy() {
        Set<Discrepancy> seen = exportMany(42, 5_000).stream().map(Exported::label).collect(Collectors.toSet());
        assertEquals(EnumSet.complementOf(EnumSet.of(Discrepancy.MISSING_INTERNAL)), seen);
    }

    @Test
    void itWritesRowsThatMatchTheLabel() {
        for (Exported e : exportMany(42, 5_000)) {
            switch (e.label()) {
                case MATCHED -> assertEquals(List.of(EXACT), e.records());
                case MISSING_AT_PROVIDER -> assertEquals(List.of(), e.records());
                case AMOUNT_MISMATCH -> {
                    ProviderRecord r = e.records().getFirst();
                    long diff = Math.abs(EXACT.amountMinor() - r.amountMinor());
                    assertTrue(diff >= 1 && diff <= 500, "diff " + diff);
                    assertEquals(EXACT.withAmountMinor(r.amountMinor()), r);
                }
                case STATUS_MISMATCH -> {
                    ProviderRecord r = e.records().getFirst();
                    assertNotEquals(EXACT.state(), r.state());
                    assertTrue(ReferenceData.PROVIDER_STATES.containsValue(r.state()));
                    assertEquals(EXACT.withState(r.state()), r);
                }
                case MISSING_INTERNAL -> throw new AssertionError("export() never returns MISSING_INTERNAL");
            }
        }
    }

    @Test
    void itWritesUniqueUnknownRecords() {
        List<ProviderRecord> records = new ArrayList<>();
        long count = new ProviderExportGenerator(42).unknownRecords(10_000, records::add);

        assertEquals(100, count);
        assertEquals(100, records.size());
        assertEquals(100, records.stream().map(ProviderRecord::providerRef).distinct().count());
        assertTrue(records.stream().allMatch(r -> r.providerRef().startsWith("PRV-")));
    }

    @Test
    void itGivesTheSameExportForTheSameSeed() {
        assertEquals(exportMany(42, 2_000), exportMany(42, 2_000));
    }
}
