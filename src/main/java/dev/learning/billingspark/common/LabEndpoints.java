package dev.learning.billingspark.common;

/**
 * Default addresses of the Phase 4 lab services on the server ast-lab (Docker, outside kind; pods reach "ast-lab"
 * through k8s/pod-template.yaml). One place, so the producer and the stream job always use the same topic.
 * Jobs take them as args too; these are only the defaults.
 */
public final class LabEndpoints {

    public static final String KAFKA_BOOTSTRAP_SERVERS = "ast-lab:39092,ast-lab:39094,ast-lab:39096";
    public static final String PAYMENT_TOPIC = "billing.payment.v1";
    public static final String POSTGRES_JDBC_URL = "jdbc:postgresql://ast-lab:5432/play_db";

    private LabEndpoints() {
    }
}
