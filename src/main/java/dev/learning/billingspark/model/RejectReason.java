package dev.learning.billingspark.model;

/** Why CleanInvoicesJob rejected a row. Rules are checked in this order; the first failing one wins. */
public enum RejectReason {
    MISSING_FIELD,
    INVALID_COUNTRY,
    INVALID_CURRENCY,
    INVALID_STATUS,
    BAD_DATE_FORMAT,
    FUTURE_DATE,
    INVALID_AMOUNT,
    NON_POSITIVE_AMOUNT,
    DUPLICATE
}
