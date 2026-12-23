package dev.learning.billingspark.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.learning.billingspark.generator.InvoiceGenerator.GeneratedRow;
import dev.learning.billingspark.model.ReferenceData;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;

/** Plain JUnit, no SparkSession: the generator is plain Java. */
class InvoiceGeneratorTest {

    private static final LocalDate AS_OF = LocalDate.of(2026, 12, 1);

    private static List<GeneratedRow> generate(long seed, int rows) {
        List<GeneratedRow> result = new ArrayList<>();
        new InvoiceGenerator(seed, AS_OF).generate(rows, result::add);
        return result;
    }

    @Test
    void generatesRequestedNumberOfRows() {
        assertEquals(1_000, generate(42, 1_000).size());
    }

    @Test
    void sameSeedGivesSameRows() {
        assertEquals(generate(42, 1_000), generate(42, 1_000));
    }

    @Test
    void everyDefectAppears() {
        Set<Defect> seen = generate(42, 10_000).stream().map(GeneratedRow::defect).collect(Collectors.toSet());
        assertEquals(EnumSet.allOf(Defect.class), seen);
    }

    @Test
    void duplicateRowCopiesPreviousRow() {
        List<GeneratedRow> rows = generate(42, 10_000);
        for (int i = 1; i < rows.size(); i++) {
            if (rows.get(i).defect() == Defect.DUPLICATE) {
                assertEquals(rows.get(i - 1).invoice(), rows.get(i).invoice());
            }
        }
    }

    @Test
    void cleanRowsAreValid() {
        Map<String, String> currencyByCountry = ReferenceData.COUNTRIES.stream()
                .collect(Collectors.toMap(ReferenceData.Country::code, ReferenceData.Country::currency));

        for (GeneratedRow row : generate(42, 10_000)) {
            if (row.defect() != Defect.NONE) {
                continue;
            }
            RawInvoice invoice = row.invoice();
            assertFalse(invoice.customerId().isEmpty());
            assertEquals(currencyByCountry.get(invoice.country()), invoice.currency());
            assertFalse(LocalDate.parse(invoice.issueDate()).isAfter(AS_OF));
            BigDecimal amount = new BigDecimal(invoice.amountNet());
            assertTrue(amount.signum() > 0);
            assertEquals(2, amount.scale());
            assertTrue(ReferenceData.STATUSES.contains(invoice.status()));
        }
    }
}
