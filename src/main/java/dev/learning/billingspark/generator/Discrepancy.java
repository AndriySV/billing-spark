package dev.learning.billingspark.generator;

/**
 * A difference the generator plants between our clean invoices and the provider export.
 * NONE means the provider row matches ours exactly. The other names will match the reconciliation
 * results of ReconcileJob, so its counts can be checked exactly (the same trick as Defect / RejectReason).
 */
public enum Discrepancy {
    NONE,
    MISSING_AT_PROVIDER,
    MISSING_INTERNAL,
    AMOUNT_MISMATCH,
    STATUS_MISMATCH
}
