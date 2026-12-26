package dev.learning.billingspark.jobs;

import dev.learning.billingspark.common.LabEndpoints;
import dev.learning.billingspark.generator.PaymentEvent;
import dev.learning.billingspark.generator.PaymentEventGenerator;
import java.time.Duration;
import java.time.Instant;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends payment events (JSON) to Kafka at a fixed rate: the input of PaymentsStreamJob (Phase 4).
 * Plain Java, no Spark: sending messages needs no cluster. On kind it runs in a driver pod only, like GenerateDataJob.
 * Args (all optional): [bootstrapServers=ast-lab:39092,ast-lab:39094,ast-lab:39096] [topic=billing.payment.v1]
 *                      [eventsPerSecond=50] [durationSeconds=900, 0 = until the pod is stopped] [seed=42]
 */
public final class PaymentEventProducer {

    private static final Logger LOG = LoggerFactory.getLogger(PaymentEventProducer.class);

    private static final int LOG_EVERY_SECONDS = 10;

    public static void main(String[] args) throws InterruptedException {
        String bootstrapServers = args.length > 0 ? args[0] : LabEndpoints.KAFKA_BOOTSTRAP_SERVERS;
        String topic = args.length > 1 ? args[1] : LabEndpoints.PAYMENT_TOPIC;
        int eventsPerSecond = args.length > 2 ? Integer.parseInt(args[2]) : 50;
        long durationSeconds = args.length > 3 ? Long.parseLong(args[3]) : 900;
        long seed = args.length > 4 ? Long.parseLong(args[4]) : 42L;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // acks=all: a send counts only when all in-sync replicas have it (the topic has 3 copies, min 2 in sync).
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        PaymentEventGenerator generator = new PaymentEventGenerator(seed);
        AtomicLong failed = new AtomicLong();
        LOG.info("Sending {} events/s to {} on {} for {}", eventsPerSecond, topic, bootstrapServers,
                durationSeconds == 0 ? "ever" : durationSeconds + " s");

        long sent = 0;
        // close() at the end of try waits until every buffered event is sent, so "failed" is final after it.
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (long second = 1; durationSeconds == 0 || second <= durationSeconds; second++) {
                Instant start = Instant.now();
                for (int i = 0; i < eventsPerSecond; i++) {
                    PaymentEvent event = generator.next(Instant.now());
                    // Key = invoice_id: all events of one invoice go to the same partition, so they keep their order.
                    producer.send(new ProducerRecord<>(topic, event.invoiceId(), event.toJson()), (metadata, error) -> {
                        if (error != null) {
                            failed.incrementAndGet();
                        }
                    });
                }
                sent += eventsPerSecond;
                if (second % LOG_EVERY_SECONDS == 0) {
                    LOG.info("Sent {} events ({} failed)", sent, failed.get());
                }
                // Wait for the rest of this second, so the rate stays fixed.
                Duration left = Duration.ofSeconds(1).minus(Duration.between(start, Instant.now()));
                if (!left.isNegative()) {
                    Thread.sleep(left);
                }
            }
        }
        LOG.info("Done: sent {} events ({} failed)", sent, failed.get());
    }
}
