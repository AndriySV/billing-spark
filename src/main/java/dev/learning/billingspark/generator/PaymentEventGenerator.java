package dev.learning.billingspark.generator;

import static dev.learning.billingspark.generator.InvoiceGenerator.invoiceId;
import static dev.learning.billingspark.generator.InvoiceGenerator.pick;
import static dev.learning.billingspark.generator.InvoiceGenerator.randomAmount;

import dev.learning.billingspark.model.ReferenceData;
import java.time.Duration;
import java.time.Instant;
import java.util.Random;
import java.util.UUID;

/**
 * Creates payment events for the Kafka producer. Pure logic, no I/O. The same seed gives the same events
 * (except paidAt, which comes from the "now" the caller passes in).
 *
 * Some events are LATE on purpose: their paidAt is up to 3 minutes before "now", like a payment that a
 * terminal sends after it was offline. The streaming job's watermark (2 minutes) decides which late events
 * still count and which are dropped.
 */
public final class PaymentEventGenerator {

    /** Share of events that arrive late. */
    private static final double LATE_RATE = 0.05;
    /** A late event is 30 s .. 3 min old; above the job's 2-minute watermark it is dropped. */
    private static final int MIN_LATE_SECONDS = 30;
    private static final int MAX_LATE_SECONDS = 180;

    private final Random random;

    public PaymentEventGenerator(long seed) {
        this.random = new Random(seed);
    }

    /** One event that happened at {@code now}, or a little earlier if it is late. */
    public PaymentEvent next(Instant now) {
        Instant paidAt = random.nextDouble() < LATE_RATE
                ? now.minus(Duration.ofSeconds(random.nextInt(MIN_LATE_SECONDS, MAX_LATE_SECONDS + 1)))
                : now;
        return new PaymentEvent(
                randomUuid(),
                invoiceId(random.nextInt(1, 1_000_001)),
                pick(ReferenceData.CURRENCIES, random),
                randomAmount(random),
                paidAt);
    }

    /** UUID.randomUUID() would not follow the seed, so tests could not compare events. */
    private String randomUuid() {
        return new UUID(random.nextLong(), random.nextLong()).toString();
    }
}
