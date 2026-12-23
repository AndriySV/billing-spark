# 01. Execution models: plain Java vs Spark local vs Spark cluster

How does the same task (clean 1M invoices) run in four different setups?
Line width is at most 95 characters, so the page prints well on A4.

## Glossary: main Spark terms

| Term | Short meaning |
|---|---|
| Application | Your whole Spark program: one driver plus its executors. |
| SparkSession | Entry point to Spark, made once in the driver (like ApplicationContext). |
| Driver | The JVM process that runs `main()`, builds the plan and schedules tasks. |
| Executor | A JVM that runs tasks and keeps cached data. Local mode: in the driver JVM. |
| Worker node | A machine (or K8s node) that hosts executors. |
| Cluster manager | Gives resources for executors: `local`, Kubernetes, YARN, Standalone. |
| Dataset / DataFrame | A table of rows with a schema. Describes data, does not hold it. |
| Partition | A chunk of rows. Spark works on partitions in parallel. |
| Transformation | Lazy step that only builds the plan: `filter`, `select`, `groupBy`. |
| Action | Step that really runs the plan: `count`, `collect`, `show`, `write`. |
| Lazy evaluation | Nothing runs until an action. Like a Java Stream with no terminal call. |
| Plan | What Spark will do. Catalyst (optimizer) turns it into the real (physical) plan. |
| Job | All the work started by ONE action. One application runs many jobs. |
| Stage | Part of a job between two shuffles. All tasks in a stage do the same work. |
| Task | Work on ONE partition, run by ONE thread (core) of an executor. |
| Slot / core | A thread that runs one task at a time. `local[*]` = one slot per core. |
| Shuffle | Moving rows between partitions by key (`groupBy`, `join`, Window). Costly. |
| Narrow / wide | Narrow: no shuffle (`filter`). Wide: needs a shuffle (`groupBy`). |
| Cache / persist | Keep a result in memory, so the next actions do not compute it again. |
| Spill | Spark writes data to disk when it does not fit in memory, instead of crashing. |
| Data skew | One key has much more data, so one task runs much longer than others. |
| Schema | Column names and types. We always give it explicitly (no `inferSchema`). |
| Parquet | Columnar, compressed file format. One `part-*` file per partition. |
| Spark UI | Web page of the driver (port 4040), only while the application runs. |
| History Server | Separate process: shows the UI of finished apps from event logs. |

## Two common mistakes first

- **"Many threads in one JVM use only one core."** Not true. Java threads are OS threads,
  and the OS spreads them over all cores. One JVM with 8 threads can keep 8 cores busy.
- **"Spark local mode uses several JVMs."** Not true. Local mode is ONE JVM. The driver and
  the executor live in it together, and tasks run on a thread pool (`local[*]` = one thread
  per core). Several JVMs appear only in cluster mode.

## Scenario 1. Plain Java, one thread

```
Host (8 cores)
┌─ JVM ──────────────────────────────────────────────────────────────────────────┐
│  main thread:  read CSV ──► validate ──► dedupe ──► write                      │
└────────────────────────────────────────────────────────────────────────────────┘
 core1 ████   core2 ····   core3 ····   core4 ····   ...   core8 ····
 Only 1 core works. The other 7 wait.
```

## Scenario 2. Plain Java, many threads (ExecutorService)

```
Host (8 cores)
┌─ JVM ──────────────────────────────────────────────────────────────────────────┐
│  main ──► ExecutorService(8 threads)                                           │
│     T1: rows       1 .. 125k  ──► validate ──► partial result  ──► core1       │
│     T2: rows    125k .. 250k  ──► validate ──► partial result  ──► core2       │
│     ...                                                                        │
│     T8: rows    875k .. 1M    ──► validate ──► partial result  ──► core8       │
│                                                                                │
│  YOU must write all of this:                                                   │
│     - how to split the file into parts                                         │
│     - dedupe across threads (shared map + locks, or a second merge pass)       │
│     - merge the partial results                                                │
│     - error handling and retries                                               │
└────────────────────────────────────────────────────────────────────────────────┘
 All 8 cores work ✅   but a lot of hand-written plumbing ❌
```

## Scenario 3. Spark `local[*]` (what we run now)

```
Host (8 cores)
┌─ ONE JVM ──────────────────────────────────────────────────────────────────────┐
│  DRIVER (main thread)                                                          │
│     SparkSession ──► plan ──► optimizer ──► scheduler: stages ──► tasks        │
│                                                                   │            │
│                                                hands tasks to threads          │
│                                                                   ▼            │
│  EXECUTOR (same JVM): task thread pool, 8 slots                                │
│     T1[p1]  T2[p2]  T3[p3]  T4[p4]  T5[p5]  T6[p6]  T7[p7]  T8[p8] ──► 8 cores │
│        │                                                                       │
│        ▼                                                                       │
│     SHUFFLE (dedupe by invoice_id): files on local disk, read back by tasks    │
│     CACHE: partitions kept in JVM memory (spill to disk if RAM is short)       │
└────────────────────────────────────────────────────────────────────────────────┘
 Same hardware as Scenario 2, but Spark writes the "YOU must write" part.
```

## Scenario 4. Spark on Kubernetes (Phase 2)

```
   Node A                       Node B                       Node C
┌─ Driver pod ──────────┐    ┌─ Executor pod 1 ──────┐    ┌─ Executor pod 2 ──────┐
│ JVM: plan, scheduler  │──► │ JVM, 4 task threads   │    │ JVM, 4 task threads   │
│ NO data work          │──► │ [p1] [p2] [p3] [p4]   │    │ [p5] [p6] [p7] [p8]   │
└───────────────────────┘    └───────────┬───────────┘    └───────────┬───────────┘
                                         └────────── SHUFFLE ─────────┘
                                                  over the NETWORK
 Data comes from shared storage (S3 / HDFS / PVC), not from local files.
```

## Local mode vs cluster mode

| | Local mode | Cluster mode |
|---|---|---|
| JVMs | 1 (driver and executor together) | 1 driver + N executors |
| A task runs on | a thread | a thread inside an executor JVM |
| Shuffle goes through | local disk | network (the expensive part) |
| Limit | RAM and cores of one machine | add more nodes |
| **Our code** | **same** | **same** |

## Scenario 2 vs Scenario 3: same hardware, different work for you

| | Scenario 2: own threads | Scenario 3: Spark local |
|---|---|---|
| Hardware | 1 JVM, 8 cores | 1 JVM, 8 cores (same) |
| Split the file | you write it | Spark (partitions) |
| Run threads | you write it | Spark (tasks in slots) |
| Dedupe / group by key | you: shared map + locks | Spark: shuffle by key |
| Merge results | you write it | Spark |
| Errors | you write it | Spark retries the failed task |
| Data bigger than RAM | `OutOfMemoryError` | Spark spills to disk |
| See what happened | add your own logs | Spark UI (localhost:4040) |
| Your code | hundreds of lines | only the business logic |

Extra things Spark gives on the same machine:
- **Optimizer:** reads only the needed columns and filters early.
- **Spill to disk:** a big shuffle or cache does not crash the JVM.
- **Spark UI:** stages, tasks and timings without extra code.

The cost of Spark: about 2 to 3 seconds of startup and planning, a big dependency, and a new
way of thinking (lazy plan, actions, shuffle). That is why `GenerateDataJob` is plain Java:
writing one file gets no benefit from Spark.

## Honest note about our 1M rows

For 1M rows, a well-written Scenario 2 is probably **as fast or faster** than Spark, because
Spark adds startup and planning work. Spark wins when:
- the data is **bigger than one machine's RAM** (spill to disk now, more machines later),
- you want **parallel work, shuffle and retries without writing that code yourself**,
- you want the **same code** to run on a laptop and on a cluster.

## Words: application vs job

- **Spark application:** the whole program (one driver, one SparkSession). `CleanInvoicesJob`
  is one application.
- **Spark job:** the work that ONE action starts. One application runs several jobs.

```
CleanInvoicesJob (application, 1 driver)
 ├─ job 1: collectAsList()   tax rates ──► Java Set
 ├─ job 2: write clean       CSV read ──► parse ──► shuffle (dedupe) ──► Parquet + fill cache
 ├─ job 3: write rejected    read from cache ──► Parquet
 └─ job 4: groupBy().count() read from cache ──► counts to the driver
```

You can see these jobs in the Spark UI (http://localhost:4040) while the application runs.

## Parquet vs CSV: why Spark writes Parquet

CSV stores data **row by row** as text. Parquet stores it **column by column** in a binary,
compressed form, with the schema and min/max statistics inside the file.

```
CSV (row by row, text)                  Parquet (column by column, binary)
──────────────────────────────────────  ─────────────────────────────────────────────────
INV-1,CUST-7,DE,EUR,2026-03-15,100.00   invoice_id : INV-1  INV-2  INV-3  ...
INV-2,CUST-9,FR,EUR,2026-04-01,50.50    country    : DE     FR     DE     ...  (compressed)
INV-3,CUST-2,DE,EUR,2026-05-20,75.25    amount_net : 100.00 50.50  75.25  ...  (decimal)
                                        + schema + min/max for each block
```

Why Spark likes it:
- **Reads only the needed columns.** MonthlyRevenueJob needs 5 of 7 columns; Parquet does
  not even read `invoice_id` and `customer_id`. A CSV must always be read whole.
- **Skips blocks.** Each block has min/max values, so for `issue_date >= 2026-06` Spark skips
  blocks that cannot match (predicate pushdown; visible as `PushedFilters` in `explain()`).
- **Keeps types.** A date stays a date, money stays `decimal(18,2)`. With CSV everything is
  text and must be parsed (`try_cast`) on every read.
- **Small.** Values of one type sit together and compress well: our 53 MB CSV became 12 MB.
- **Splits well.** `part-*` files and blocks map to partitions and tasks.

What it does NOT give, and its costs:
- **Less disk and less I/O, not less RAM.** After loading, Spark decodes the data in memory.
- **Not human-readable** (binary).
- **Immutable.** You cannot change one row in place; you write new files and replace old
  ones. Table formats like Delta Lake or Iceberg do this on top of Parquet (out of scope).
- **Bad for single-row updates or small files people read.** Great for reading many rows
  and few columns (analytics).

Analogy: CSV is like a row database (PostgreSQL), Parquet like a column database (Redshift,
ClickHouse). That is why we use CSV only for the messy raw input, and Parquet for everything
Spark writes (`data/clean/`, `data/rejected/`, `data/reports/`).
