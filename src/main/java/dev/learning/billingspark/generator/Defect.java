package dev.learning.billingspark.generator;

/**
 * The kind of "dirt" the generator puts into a row. At most one defect per row.
 * Names match {@link dev.learning.billingspark.model.RejectReason}, so CleanInvoicesJob results can be checked exactly.
 */
public enum Defect {
    NONE,
    DUPLICATE,
    MISSING_FIELD,
    NON_POSITIVE_AMOUNT,
    INVALID_COUNTRY,
    INVALID_CURRENCY,
    BAD_DATE_FORMAT,
    FUTURE_DATE
}
