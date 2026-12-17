# How correctness and latency are measured

This document explains what `make verify` checks, where the latency numbers
come from, and how the pipeline factory keeps the pipeline count fixed as
tables are added. Names follow [DESIGN.md](DESIGN.md). Why the delivery rules
hold is in [ARCHITECTURE.md](ARCHITECTURE.md). Measured results on AWS are in
[BENCHMARKS.md](BENCHMARKS.md).

## What works in each mode

The verifier and the per-row latency read the databases and the topics, so
they work wherever the pipelines run. The scoreboard's rates and consumer
lag, and Grafana's pipeline panels, read the Prometheus metrics of pipelines
that run in Docker on the same machine, so they are empty or read 0 when
Redpanda BYOC runs the pipelines.

| Measurement | Laptop (`local`) | EC2 host, self-managed (`aws`) | Redpanda BYOC (`byoc`) |
|---|---|---|---|
| `make verify`, `make verify-negative` | yes | yes | yes, on the host (`make ssh`); from your laptop, `make byoc-verify` runs load first, then `make verify` |
| Scoreboard per-row latency percentiles | yes | yes | yes: they come from the rows |
| Scoreboard replication slot backlog | yes | yes | yes: read from Aurora |
| Scoreboard TiCDC checkpoint lag | yes | yes | yes: TiCDC runs on the host |
| Scoreboard rows/s and consumer lag | yes | yes | no: rows/s shows `-` and lag shows `0`, because they come from the local pipelines' metrics |
| Grafana TiDB, TiKV, PD and TiCDC panels | yes | yes | yes |
| Grafana pipeline and Redpanda broker panels | yes | yes | empty, and "Pipeline connections" and "Redpanda brokers up" read 0: the managed pipelines' and brokers' metrics are in Redpanda Cloud |

## How correctness is proven

`tools/verify.py` (`make verify`) compares every table across Aurora, TiDB
and reporting:

- **Row count** in each database.
- **Content fingerprint**, computed inside each database with equivalent SQL:
  the sum over all rows of the first 60 bits of `md5` of the row's canonical
  text. Columns are taken from the Aurora catalog in name order and joined
  with `|`; NULL becomes `~`; timestamps become epoch microseconds. The sum
  does not depend on row order, and it reads every row and every source
  column. Bookkeeping columns are not part of it.
- **Masked columns** are compared after applying the same rule in SQL:
  `sha256(email)` against `email_sha256`, and `right(tax_id, 4)` against
  `tax_id_last4`. A match proves the masking rule ran on every row.
- **MSK records.** For `card_authorizations` it reads every record on the MSK
  topic over mTLS and fingerprints every column the pipeline writes
  (`auth_id`, `account_id`, `amount`, `merchant`, `mcc`, `decision`,
  `event_ms`), then compares count and fingerprint with TiDB and reporting.
  It uses the client certificate in `certs/generated`: on a laptop a
  throwaway one from `local/gen-certs.sh`, on AWS the one AWS Private CA
  issued, copied to the host by `deploy/push.sh`.
- **Derived columns.** Every reporting transaction's `amount_band` is checked
  against the rule applied to its amount.
- **Drain first.** It waits until `apply-tidb` and the MSK consumer have no
  consumer lag, `fanout-reporting` lag is within two messages per
  `tidb.ledger.*` partition (TiCDC writes about one watermark per partition
  per second, and the fanout drops them; override with
  `VERIFY_WATERMARK_SLACK`), the TiCDC changefeed's checkpoint has passed the
  moment the check started, and row counts are unchanged for two polls in a
  row. Then it compares. The checkpoint condition is there because consumer
  lag alone cannot see a stalled changefeed: if TiCDC stops emitting, the
  fanout's lag reads 0 while reporting falls behind TiDB. Because the
  watermark allowance could hide a few unapplied changes, a fingerprint
  difference is not reported at once: it drains and compares again until
  `--timeout` (default 600 s). Exit code 0 is PASS, 1 is FAIL, 2 means the
  pipelines did not drain (load still running).

The verifier reads committed offsets only; it never joins a consumer group or
commits. It reads them from the Redpanda cluster of the mode: the local
brokers, or in BYOC mode the BYOC cluster with SCRAM-SHA-256 over TLS
(`deploy/docker-compose.byoc.yml` gives the tools container the BYOC brokers
and user). A transient Kafka error while it reads lag, such as
`NOT_LEADER_FOR_PARTITION` right after topics are created or a broker
restarts, counts as not drained yet, and it reads again.

`make verify-negative` is the negative control. It changes one TiDB account
balance by one cent outside any pipeline, shows that counts stay equal while
the fingerprints differ, then writes the Aurora value back. Run it with the
load stopped.

The fingerprints can only match because every hop follows the same delivery
rules:

1. **Per-key partitioning.** All changes to one primary key go to one
   partition: `cdc-aurora` keys messages by primary key, and TiCDC uses the
   index-value dispatcher.
2. **Ordered apply.** The `redpanda` input processes one batch per partition
   at a time and commits offsets only after the database acknowledges the
   write. Different partitions run in parallel; they never share a key.
3. **One message per batch, last change per key.** The apply pipelines turn
   each input batch into one message, keep only the last change for each key,
   and write multi-row upserts and deletes per table: one multi-statement
   round trip per batch to TiDB, one statement and one transaction per batch
   to reporting. A batch is acknowledged all or nothing: its offsets commit
   only after every statement for it succeeded.
4. **Idempotent writes.** Every write is an upsert or a delete by primary key,
   so replaying changes in order after a crash ends in the same state.
5. **Reject, never skip.** If any step fails for a batch, the batch is
   rejected. Its partitions stop and are retried in order; they never move
   past a change. An empty statement is an error, not a no-op.

Delivery is at-least-once on every hop. With rules 1 to 4, a replay
converges: the target tables end in the state they would have if each change
had been applied once. [ARCHITECTURE.md](ARCHITECTURE.md) explains why, and
where the rules stop holding.

The rules are the same for the managed pipelines on Redpanda BYOC: they are
the same pipeline files, rendered by `deploy/render-pipelines.sh` (credentials
become `${secrets.NAME}`, Redpanda connections get TLS and SASL), with the
same consumer groups.

### Recorded verifier runs

| Date | Where | Result |
|---|---|---|
| 2026-12-17 | AWS, Redpanda BYOC (smallest tier on AWS Graviton, four managed pipelines) | After 120 s of load at 1,000 TPS: PASS, 5,968,473 rows fingerprinted across Aurora/MSK, TiDB and reporting; nothing lost, duplicated or altered. |
| Before the restructure | AWS, self-managed on the EC2 host | Acts 2 to 8 of `make test` passed, including the failure drills; after adding 200 tables, 206 tables and 6.39M rows verified. |

## How latency is measured

The pipelines and the databases stamp bookkeeping columns on every row:

| Column | Where | Meaning |
|---|---|---|
| `_src_lsn` | TiDB, reporting | Aurora LSN of the change |
| `_src_commit_ms` | TiDB, reporting | Aurora commit time, epoch ms |
| `_applied_at` | TiDB | TiDB write time (`ON UPDATE CURRENT_TIMESTAMP(6)`) |
| `_tidb_applied_at` | reporting | `_applied_at` carried from TiDB |
| `_tidb_commit_ms` | reporting | TiDB commit time from TiCDC (`es`), epoch ms |
| `_reported_at` | reporting | Reporting write time, refreshed by a trigger on every update |
| `_src_partition`, `_src_offset` | `card_authorizations` | MSK partition and offset of the event |

The scoreboard (`make scoreboard`, `tools/scoreboard.py`) reports four hops:

| Hop | Per-row latency |
|---|---|
| Aurora to TiDB | TiDB `_applied_at - _src_commit_ms` |
| MSK (mTLS) to TiDB | TiDB `_applied_at - event_ms` (producer timestamp) |
| TiDB to reporting | reporting `_reported_at - _tidb_commit_ms` |
| Aurora to reporting, end to end | reporting `_reported_at - _src_commit_ms` |

Percentiles come from rows written in the last 15 seconds
(`SCOREBOARD_WINDOW`), up to 5,000 rows
per table from `transactions`, `ledger_entries`, `accounts` and `risk_scores`.
Snapshot rows have no source commit time and are left out. Rows per second
come from the pipelines' Prometheus counters (`cdc_changes_captured`,
`cdc_rows_submitted`, `output_sent`). Backlog is the Aurora replication
slot's unconfirmed WAL in bytes, each pipeline's consumer lag
(`redpanda_lag`), and TiCDC's checkpoint lag. Grafana's latency panels use a
different measurement: `cdc_hop_latency`, a histogram the pipelines record
when they process a change, before the write. The scoreboard's numbers are
taken after the write, from the rows.

In BYOC mode the percentiles still come from the rows, so they are measured
the same way. Every timestamp is taken by a database or a producer, never by
a pipeline: `_src_commit_ms` is Aurora's commit time, `_applied_at` and
`_tidb_commit_ms` come from TiDB, `_reported_at` from reporting, and
`event_ms` from the MSK producer. The managed pipelines' clocks are not part
of any measurement. The rates and consumer lag come from the local pipelines'
metrics, so in BYOC mode they show `-` and `0`; read them in Redpanda Cloud.
`make verify` reads the consumer lag of the BYOC groups directly, so its
drain lines show it.

On a laptop all containers share one clock. On AWS, `_src_commit_ms` comes
from Aurora's clock and the other timestamps from the EC2 host's, so
cross-system latency also includes the clock skew between them. Keep hosts
on a common time source.

On 2026-12-17, with the four pipelines on Redpanda BYOC and load at 1,000
TPS, Aurora to TiDB per-row latency was p50 182 ms and p99 313 ms, over
27,621 transactions in a 30 s window. The benchmarks (`make bench`, results
in [BENCHMARKS.md](BENCHMARKS.md)) measure the same way: latency from row
timestamps, change rates from topic offsets.

## Scale and the pipeline factory

`tools/factory.py` (`make factory`) reads Aurora's `information_schema` and:

1. Creates `SCALE_TABLES` extra tables `evt_0001` to `evt_NNNN` in Aurora when
   asked, with their TiDB and reporting DDL.
2. Reads every table in schema `public` and its primary key columns. Tables
   without a primary key are skipped with a warning.
3. Creates or extends the publication `pglog_stream_tidbcdc_ingest`, so the
   replication role needs no table ownership.
4. Renders `connect/generated/cdc-aurora.yaml` from
   `connect/templates/cdc-aurora.yaml.tmpl`: the table list and the
   primary-key map.
5. Writes `config/generated/topics.txt` for `redpanda-init`, and
   `config/generated/catalog.json` for `verify.py`.

`make scale TABLES=200` runs the factory with 200 extra tables, creates their
topics, creates the target tables, and recreates `cdc-aurora` with the new
table list. It resumes from its replication slot. `apply-tidb` and
`fanout-reporting` are untouched: they subscribe by topic pattern and read
the table name and key columns from each message. TiCDC picks up the new
TiDB tables through its `ledger.*` filter. The result: 205 captured tables,
412 topics, 4 pipelines. To include the new tables in the load, run
`SCALE_TABLES=200 make load`.

TiCDC replicates DDL one statement at a time, each behind a barrier that
flushes every table first, so 200 `CREATE TABLE` statements take about 7
minutes, and consumer lag reads 0 meanwhile. `scripts/scale.sh` therefore
waits for the changefeed's checkpoint to catch up, and restarts a changefeed
whose checkpoint has not moved for 60 s (from its checkpoint, so nothing is
skipped).

`make scale` runs where the pipelines run in Docker: on a laptop and in
self-managed mode on the EC2 host. In BYOC mode the factory runs on the host
during `make byoc-up` (through `deploy/up-aws.sh`), and
`deploy/render-pipelines.sh` renders the generated `cdc-aurora` for Redpanda
Cloud before `deploy/byoc.sh` creates the managed pipeline. On the EC2 host
in self-managed mode, adding 200 tables ended with 206 tables and 6.39M rows
verified.

Core tables get 12 partitions per topic and scale tables get 1
(`CORE_PARTITIONS`, `SCALE_PARTITIONS`; they apply when a topic is first
created).
