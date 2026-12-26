package dev.learning.billingspark.generator;

/**
 * A difference the generator plants between our clean invoices and the provider export (MATCHED = none).
 * Names match ReconcileJob's ReconResult, so its counts can be checked exactly (the same trick as Defect / RejectReason).
 */
public enum Discrepancy {
    MATCHED,
    MISSING_AT_PROVIDER,
    MISSING_INTERNAL,
    AMOUNT_MISMATCH,
    STATUS_MISMATCH
}
