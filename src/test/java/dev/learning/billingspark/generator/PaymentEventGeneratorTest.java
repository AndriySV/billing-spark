package dev.learning.billingspark.generator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.learning.billingspark.model.ReferenceData;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Plain JUnit, no Kafka: the generator is plain Java. */
class PaymentEventGeneratorTest {

    private static final Instant NOW = Instant.parse("2026-12-26T12:00:00Z");

    private static List<PaymentEvent> generate(long seed, int count) {
        PaymentEventGenerator generator = new PaymentEventGenerator(seed);
        List<PaymentEvent> events = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            events.add(generator.next(NOW));
        }
        return events;
    }

    @Test
    void itWritesTheEventAsJson() {
        PaymentEvent event = new PaymentEvent("e-1", "INV-00000001", "EUR", "123.45", NOW);

        assertEquals("{\"event_id\":\"e-1\",\"invoice_id\":\"INV-00000001\",\"currency\":\"EUR\","
                + "\"amount\":\"123.45\",\"paid_at\":\"2026-12-26T12:00:00Z\"}", event.toJson());
    }

    @Test
    void itMakesValidEvents() {
        for (PaymentEvent e : generate(42, 2_000)) {
            assertTrue(ReferenceData.CURRENCIES.contains(e.currency()), e.currency());
            BigDecimal amount = new BigDecimal(e.amount());
            assertEquals(2, amount.scale());
            assertTrue(amount.signum() > 0);
            assertTrue(e.invoiceId().startsWith("INV-"));
        }
    }

    @Test
    void itMakesSomeEventsLateByAtMostThreeMinutes() {
        List<PaymentEvent> events = generate(42, 2_000);
        long late = events.stream().filter(e -> e.paidAt().isBefore(NOW)).count();

        // About 5% of 2000 = 100.
        assertTrue(late > 50 && late < 150, "late events: " + late);
        for (PaymentEvent e : events) {
            Duration age = Duration.between(e.paidAt(), NOW);
            assertTrue(age.isZero() || (age.toSeconds() >= 30 && age.toSeconds() <= 180), "age " + age);
        }
    }

    @Test
    void itGivesTheSameEventsForTheSameSeed() {
        assertEquals(generate(42, 500), generate(42, 500));
    }
}
