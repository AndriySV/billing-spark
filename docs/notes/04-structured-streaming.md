# Structured Streaming: how PaymentsStreamJob works

## The whole flow

```
IntelliJ "PaymentEventProducer on kind"
   └─► pod payment-producer-driver (plain Java, no Spark) ──► Kafka topic billing.payment.v1
                                                                  │ every 10 s
   pod payments-stream-driver (always running) + 2 executor pods ◄┘
        from_json + try_cast ─► watermark 2 min ─► 1-minute window per currency
        ─► append mode ─► foreachBatch: UPSERT ─► Postgres lab.payments_per_minute
        checkpoint: /data/checkpoints/payments (PVC)
```

## Micro-batch loop

Structured Streaming is NOT "one event, one call". It is a loop of small batch jobs.

```
driver, every 10 s (Trigger.ProcessingTime):
  1. ask Kafka: newest offset per partition?
  2. plan the batch: partition 0 offsets 4502..4980, partition 1 ..., partition 2 ...
  3. write that plan to the checkpoint (offsets log)
  4. start tasks ─► executors: KafkaConsumer seek(from) + poll until "to"
                    ─► parse, window, aggregate (shuffle, like groupBy in batch)
  5. foreachBatch on the driver ─► UPSERT into Postgres
  6. mark the batch as done in the checkpoint (commit log)
```

- The executors read Kafka, not the driver: one task per Kafka partition.
- Spark does not use consumer-group commits. The offsets live in the checkpoint.
- Same DataFrame API as batch: `readStream` instead of `read`, `writeStream` instead of `write`.

## Event time, window, watermark

- **Event time** = `paid_at`, when the payment happened. Not when Spark reads it.
- **Window** = 1 minute, `[start, end)`. One output row per window and currency (count, sum).
- **Watermark** = how long Spark waits for late events. Ours: 2 minutes.

```
watermark = (newest paid_at seen) - 2 min

14:30 ─── window ─── 14:31 ──── wait for late events ──── 14:33 → window is final, write it
                       event for 14:30 arrives at 14:32  → still counted
                       event for 14:30 arrives at 14:34  → dropped (window already written)
```

- The watermark moves only when NEW events arrive. No new events: the last windows stay open.
- The open windows are the **state**. Spark keeps it on the executors and saves it in the checkpoint.

## Output mode: append

- **Append**: a window is written ONCE, when the watermark has passed its end. Delay = window + watermark (~3 min).
- **Update** (not used): a window is written after every batch that changed it. Fast, but the same row many times.

## Checkpoint and restart

```
checkpoint/
  offsets/   what each batch will read       (written BEFORE the batch)
  commits/   which batches are done          (written AFTER the batch)
  state/     the open windows
```

- Stop + start: Spark reads the checkpoint and goes on. Log: `Resuming at batch 27 with committed offsets {...}`.
- A crash between step 3 and step 6 runs that batch again → **at-least-once**.
- The UPSERT (`ON CONFLICT (window_start, currency) DO UPDATE`) makes a repeat harmless → the result is exactly-once.
- Some settings are fixed by the checkpoint (shuffle partitions, window, groupBy).
  To change them: delete the checkpoint folder and start fresh.

## Writing to a database

- Spark's JDBC writer cannot UPSERT, so `foreachBatch` gives us each micro-batch as a normal DataFrame.
- Our output is tiny (a few rows per minute), so we `collect()` to the driver and use plain JDBC.
  For big outputs, write from the executors (`foreachPartition`) or into a staging table.
- DB credentials: Kubernetes Secret → env variables of the driver pod (`secretKeyRef`), never in git.

## What we saw on kind

- Window 14:30 written at 14:33:21 with 2,970 events (50/s, minus the late ones that moved to other windows).
- The first window had only 23 events: only late events, from before the producer started.
- After stop + start, the windows that were still open were written with full counts: the state survived.

## When NOT to use Structured Streaming

- One event needs an answer in milliseconds → a plain Kafka consumer.
- Data comes once a day → a batch job is simpler.
