package dev.learning.billingspark.generator;

/** The kind of "dirt" the generator puts into a row. At most one defect per row. */
public enum Defect {
    NONE,
    DUPLICATE_ID,
    MISSING_FIELD,
    NON_POSITIVE_AMOUNT,
    INVALID_COUNTRY,
    INVALID_CURRENCY,
    BAD_DATE_FORMAT,
    FUTURE_DATE
}
