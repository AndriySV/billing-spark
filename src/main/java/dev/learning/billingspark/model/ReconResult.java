package dev.learning.billingspark.model;

/**
 * The result of comparing one of our invoices with the provider's row for it. Rules are checked in this order;
 * the first failing one wins. Names match the generator's Discrepancy.
 */
public enum ReconResult {
    MATCHED,
    MISSING_AT_PROVIDER,
    MISSING_INTERNAL,
    AMOUNT_MISMATCH,
    STATUS_MISMATCH
}
