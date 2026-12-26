-- Target of PaymentsStreamJob (Phase 4): payments per 1-minute window and currency.
-- The primary key makes the job's write idempotent: after a restart Spark may run the last micro-batch again
-- ("at-least-once"), and INSERT ... ON CONFLICT (window_start, currency) DO UPDATE turns a repeat into a no-op.
-- Run: psql -d play_db -U play_user -f sql/lab_payments_per_minute.sql   (safe to run again)
CREATE TABLE IF NOT EXISTS lab.payments_per_minute (
    window_start  TIMESTAMPTZ    NOT NULL,
    window_end    TIMESTAMPTZ    NOT NULL,
    currency      CHAR(3)        NOT NULL,
    payment_count BIGINT         NOT NULL,
    amount        NUMERIC(18, 2) NOT NULL,
    -- When this row was last written: shows the job working, and repeats after a restart.
    written_at    TIMESTAMPTZ    NOT NULL DEFAULT now(),
    PRIMARY KEY (window_start, currency)
);
