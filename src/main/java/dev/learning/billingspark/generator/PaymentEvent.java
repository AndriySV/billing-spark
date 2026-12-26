package dev.learning.billingspark.generator;

import java.time.Instant;

/**
 * One payment event as it is sent to Kafka (topic billing.payment.v1), as JSON.
 * paidAt is the EVENT time: when the payment happened, which is not always when it reaches Kafka (late events).
 * The streaming job groups by this time, not by the time it reads the event.
 */
public record PaymentEvent(String eventId, String invoiceId, String currency, String amount, Instant paidAt) {

    /**
     * No value contains a quote or a backslash, so plain formatting is valid JSON (the same idea as toCsvLine).
     * amount is a JSON string, not a number: JSON numbers are often read as double, and money is never double.
     */
    public String toJson() {
        return """
                {"event_id":"%s","invoice_id":"%s","currency":"%s","amount":"%s","paid_at":"%s"}"""
                .formatted(eventId, invoiceId, currency, amount, paidAt);
    }
}
