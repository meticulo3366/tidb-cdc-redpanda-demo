# TiDB CDC with Redpanda: data into and out of TiDB, continuously

This repository runs, on one machine, a typical change data capture estate on
AWS. An Aurora PostgreSQL ledger and
existing Amazon MSK event streams feed TiDB continuously, and TiDB feeds a
downstream reporting database. Every hop is a declarative Redpanda Connect
pipeline or TiDB's own TiCDC changefeed, with Redpanda in the middle as the
durable, replayable log. Local containers stand in for Aurora, MSK and the
reporting database. The same pipeline files, rendered for Redpanda Cloud by
`deploy/aws/render-pipelines.sh`, deploy as managed Redpanda Connect
pipelines on Redpanda BYOC ([docs/AWS.md](docs/AWS.md)).

## What this shows

| Proof | How the demo shows it |
|---|---|
| Volume | A 1.62M-row snapshot moves from Aurora through Redpanda into TiDB in about 60 s on a laptop, then pgbench drives continuous inserts, updates and deletes. |
| Zero loss | `make verify` reads every row in every database and compares counts and content fingerprints. `make chaos` runs it again after `kill -9` of pipelines, a broker outage and a TiDB restart under load. A negative control shows it catches a one-cent difference. |
| Measured latency | Every streamed row carries its source commit time and the time each database applied it. The scoreboard computes percentiles from the rows themselves. |
| Pipelines scale with sources and targets, not tables | Four pipelines carry 5 tables or 205. The CDC pipeline is generated from the Aurora catalog, so adding tables adds topics, not pipelines. |

## Architecture

```mermaid
flowchart LR
  AUR[("Aurora PostgreSQL<br/>local stand-in: aurora")]
  LP["Existing MSK producers<br/>local stand-in: legacy-producer"]
  MSK["Amazon MSK<br/>local stand-in: msk, mTLS on 9094"]
  subgraph RP["Redpanda: 3 brokers, replication factor 3"]
    TA["aurora.ledger.*"]
    TT["tidb.ledger.*"]
  end
  CDC["cdc-aurora<br/>postgres_cdc, generated"]
  APPLY["apply-tidb"]
  INGEST["msk-ingest"]
  TIDB[("TiDB<br/>database ledger")]
  TICDC["TiCDC changefeed<br/>canal-json"]
  FAN["fanout-reporting"]
  REP[("Reporting PostgreSQL<br/>stand-in for Redshift or analytics PostgreSQL")]

  AUR -- "logical replication, slot tidbcdc_ingest" --> CDC --> TA
  TA --> APPLY -- "ordered, batched upsert and delete" --> TIDB
  LP -- "mTLS" --> MSK -- "TLS client certificate" --> INGEST -- "insert or ignore" --> TIDB
  TIDB --> TICDC -- "partitioned by primary key" --> TT
  TT --> FAN -- "PII masked, upsert and delete" --> REP
```

Names of services, ports, topics, tables and variables are fixed in
[docs/DESIGN.md](docs/DESIGN.md). Each hop, its configuration and its
delivery rules are explained in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Requirements

- Docker with Compose v2. Give Docker 16 GiB of memory or more; `make up`
  warns below 12 GiB. The results below were measured with 12 CPUs and 24 GiB.
- About 10 GB of disk for the images (measured uncompressed on the test
  machine; the download is smaller), plus data volumes.
- `bash`, `make`, `openssl`, `curl` and `python3` on the host. The scripts use
  them for certificate generation and status checks.
- A Redpanda Enterprise license that includes Redpanda Connect.
  `postgres_cdc`, used by `cdc-aurora`, is an Enterprise component. A 30-day
  trial license works. See [license/README.md](license/README.md).
- These host ports free. Every one binds to 127.0.0.1 only:

| Port | Service |
|---|---|
| 3000 | Grafana |
| 4000, 10080 | TiDB SQL, TiDB status |
| 4195, 4196, 4197, 4198, 4199 | Connect HTTP (metrics, readiness): cdc-aurora, apply-tidb, msk-ingest, fanout-reporting, legacy-producer |
| 8080 | Redpanda Console |
| 8300 | TiCDC API |
| 9090 | Prometheus |
| 15432 | Aurora stand-in (PostgreSQL) |
| 15433 | Reporting (PostgreSQL) |
| 19092, 19644 | Redpanda Kafka API and Admin API (redpanda-0 only) |

The MSK stand-in has no host port. Only the containers reach it, over mTLS.

## Quick start

```bash
cp /path/to/redpanda.license license/redpanda.license
make up      # infrastructure, factory, topics, changefeed, pipelines; the snapshot starts
make test    # every act unattended, with assertions; exit 0 means safe to present
make reset   # fresh stack for the live session (make test already ran the scale act)
make demo    # guided walkthrough, one act at a time; press Enter to advance
```

`make up` is safe to re-run. When it finishes it prints the Grafana
(http://localhost:3000) and Redpanda Console (http://localhost:8080) URLs.
The presenter talk track is [docs/DEMO-SCRIPT.md](docs/DEMO-SCRIPT.md).

## What's in the box

All services run in the docker compose project `tidbcdc`.

| Service | Image | Role |
|---|---|---|
| aurora | postgres:17 | Aurora PostgreSQL stand-in. Database `ledger`, `wal_level=logical`, seeded with 1.62M rows. |
| msk | apache/kafka:4.1.1 | Amazon MSK stand-in. KRaft, one broker, SSL listener 9094 with client authentication required. |
| redpanda-0, redpanda-1, redpanda-2 | redpandadata/redpanda:v26.3.2 | Three-broker Redpanda cluster. |
| console | redpandadata/console:v3.15.0 | Redpanda Console. |
| pd, tikv, tidb, ticdc | pingcap/pd, pingcap/tikv, pingcap/tidb, pingcap/ticdc v8.5.8 | TiDB cluster with one replica, and TiCDC. |
| reporting | postgres:17 | Downstream analytics database, schema `ledger` in database `analytics`. |
| cdc-aurora | redpandadata/connect:4.123.0 | Pipeline: Aurora logical replication to `aurora.ledger.<table>`. Rendered by the factory. |
| apply-tidb | redpandadata/connect:4.123.0 | Pipeline: `aurora.ledger.*` to TiDB. |
| msk-ingest | redpandadata/connect:4.123.0 | Pipeline: MSK `payments.card-authorizations` (mTLS) to TiDB `card_authorizations`. |
| fanout-reporting | redpandadata/connect:4.123.0 | Pipeline: `tidb.ledger.*` (TiCDC canal-json) to reporting, PII masked. |
| legacy-producer | redpandadata/connect:4.123.0 | Load: card authorization events to MSK over mTLS, standing in for existing MSK producers. |
| loadgen | postgres:17 (pgbench) | Load: OLTP writes on Aurora. |
| redpanda-init, tidb-schema, ticdc-changefeed | redpanda, mysql:8.4, ticdc | One-shot jobs: create topics, apply TiDB DDL, create the changefeed. |
| tools | tidbcdc-tools, built from `tools/Dockerfile` (python:3.13-slim) | `factory.py`, `verify.py`, `scoreboard.py`. |
| prometheus | prom/prometheus:v3.8.0 | Scrapes the pipelines, Redpanda, TiDB, TiKV, PD and TiCDC. |
| grafana | grafana/grafana:12.3.0 | TiDB CDC overview dashboard (throughput, latency per hop, backlog and health, platform), anonymous viewer access. |

Each Connect pipeline runs in its own container, the way Redpanda Cloud runs
one pod per pipeline.

## The acts

`make demo` runs these in order and `make test` runs them unattended. Acts 1
to 7 each have a proof point that `make test` asserts; act 8 is a document.

| Act | Command | What the audience sees | Proof point |
|---|---|---|---|
| 1 The estate | `make verify` | The architecture, then a table of every table's row counts in Aurora, TiDB and reporting, each marked `match`. | The 1.62M-row snapshot is in TiDB and reporting, row for row. |
| 2 Data into TiDB, continuously | `make load`, `make scoreboard` | pgbench traffic; the scoreboard's rows/s and latency percentiles per hop; topics and message headers in Console; the Grafana dashboard; recent TiDB rows with their own latency. | TiDB has rows applied in the last 60 s; their latency comes from `_src_commit_ms` and `_applied_at` on each row. |
| 3 Existing MSK streams with mutual TLS | `make mtls-proof` | The same client refused at the TLS handshake without a certificate and accepted with one; `msk-ingest` connected; `card_authorizations` rows in TiDB. | MSK is read in place with client certificates. |
| 4 Data out of TiDB | Console, `make sql-reporting`, `make scoreboard` | The TiCDC canal-json topics; reporting rows with `email_sha256`, `tax_id_last4` and `amount_band`; TiDB-to-reporting and end-to-end latency. | No clear-text email or tax ID column exists in reporting. |
| 5 Break it | `make chaos` | `kill -9` of apply-tidb, one of three brokers stopped, TiDB restarted, `kill -9` of cdc-aurora, all under load; then verify. | `PASS`: nothing lost, duplicated or altered. |
| 6 Pipelines scale with sources, not tables | `make scale TABLES=200` | 200 tables added to Aurora; the factory regenerates the one CDC pipeline, topics and DDL; `Captured tables: 205 ... pipelines: 4`. | Still four pipelines; verify covers all 205 source tables. |
| 7 Re-apply a downstream from the log | `make replay-reporting` | `fanout-reporting` rewound to the start of every `tidb.ledger.*` topic; its lag spikes and drains. | Reporting re-applied from Redpanda and verified. |
| 8 Where it runs and who supports it | [docs/AWS.md](docs/AWS.md) | BYOC, BYOVPC and self-managed options; the same pipeline YAML deployed as managed Redpanda Connect pipelines; the support split. | The pipeline files deploy after a mechanical render: credentials become secrets, Redpanda connections get TLS and SASL. |

## Make targets

| Target | What it does |
|---|---|
| `make help` | Show targets |
| `make up` | Start everything: infrastructure, factory, topics, changefeed, pipelines |
| `make demo` | Guided walkthrough, one act at a time (press Enter to advance) |
| `make test` | Unattended run of the whole walkthrough with assertions (exit 0 = safe to present) |
| `make load` | Start OLTP load on Aurora and event load on MSK (`LOAD_TPS`, `LOAD_SECONDS`) |
| `make load-stop` | Stop the load generators |
| `make scoreboard` | Live view: throughput, per-row latency and lag per hop |
| `make verify` | Prove zero loss: counts and content fingerprints across all databases |
| `make verify-negative` | Show the verifier catches a one-cent change made behind the pipeline's back |
| `make chaos` | Kill pipelines, a broker and TiDB under load, then verify every row |
| `make scale` | Add `TABLES=200` tables to Aurora; the pipeline count does not change |
| `make mtls-proof` | Show MSK mutual TLS: refused without a client certificate, accepted with one |
| `make replay-reporting` | Re-apply the reporting database from the TiDB changefeed kept in Redpanda |
| `make sql-tidb` | Open a SQL shell on TiDB |
| `make sql-aurora` | Open a SQL shell on the Aurora stand-in |
| `make sql-reporting` | Open a SQL shell on the reporting database |
| `make factory` | Re-render the CDC pipeline and topics from the Aurora catalog |
| `make test-pipelines` | Unit-test the Connect pipelines (no stack needed) |
| `make lint` | Lint every Connect pipeline (no stack needed) |
| `make logs` | Follow pipeline logs |
| `make down` | Stop everything, keep data |
| `make clean` | Stop everything and delete all data volumes and generated files |
| `make reset` | Fresh start: clean, then up |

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
- **Derived columns.** Every reporting transaction's `amount_band` is checked
  against the rule applied to its amount.
- **Drain first.** It waits until `apply-tidb` and the MSK consumer have no
  consumer lag, `fanout-reporting` lag is within two messages per
  `tidb.ledger.*` partition (TiCDC writes about one watermark per partition
  per second, and the fanout drops them; override with
  `VERIFY_WATERMARK_SLACK`), and row counts are unchanged for two
  polls in a row. Then it compares. Because that allowance could hide a few
  unapplied changes, a fingerprint difference is not reported at once: it
  drains and compares again until `--timeout` (default 600 s). Exit code 0 is
  PASS, 1 is FAIL, 2 means the pipelines did not drain (load still running).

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
had been applied once. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) explains
why, and where the rules stop holding.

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

All containers share one clock here. Across hosts, cross-system latency also
includes clock skew, so keep hosts on a common time source.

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

Core tables get 12 partitions per topic and scale tables get 1
(`CORE_PARTITIONS`, `SCALE_PARTITIONS`; they apply when a topic is first
created).

## Results

Measured on 2026-12-16 on one Apple M-series laptop, Docker with 12 CPUs and
24 GiB. Every component, including the databases and the load generators,
shared that one Docker VM. These are not production numbers; size production
on Redpanda BYOC tiers and pipeline compute units
([docs/AWS.md, Sizing](docs/AWS.md#sizing)).

| Measurement | Result |
|---|---|
| Initial snapshot | 1.62M rows in 5 tables from the Aurora stand-in through Redpanda into TiDB in about 60 s (about 25k rows/s), then on to reporting. |
| Load at a pgbench target of 3,000 TPS (2,400 to 3,300 achieved) | About 11.6k row changes/s captured, 11.8k rows/s applied to TiDB, 9.5k rows/s into reporting. The laptop was CPU-saturated (Aurora 170%, fanout-reporting 167%, apply-tidb 131%, TiKV 109%), so latency was seconds and backlog grew. |
| Load at the default `LOAD_TPS=1000` | The stack keeps up. |
| MSK (mTLS) to TiDB | p50 96 ms, p99 328 ms at about 270 events/s. |
| `make verify` after that load | PASS: 6 tables, 7,029,735 rows read and fingerprinted across Aurora/MSK, TiDB and reporting (inserts, updates and deletes), in about 27 s. |
| `make chaos`, then `make verify` | PASS: 8,564,565 rows fingerprinted after `kill -9` of `apply-tidb` mid-batch, one of three brokers stopped for 30 s, a TiDB restart and `kill -9` of `cdc-aurora`, all under load. |
| Full replay of `apply-tidb` from offset 0 | 2.94M changes re-applied to TiDB in about 90 s (about 32k changes/s). |
| `make verify-negative` | A one-cent change to one TiDB balance outside the pipeline is caught (counts equal, fingerprint differs) and repaired. |
| `make mtls-proof` | Without a client certificate, the MSK stand-in refuses at the TLS handshake (`bad certificate`). With it, the handshake succeeds. |

## Configuration

Copy `.env.example` to `.env` and uncomment what you want to change. Docker
Compose reads `.env` from the repository root, and `scripts/lib.sh` exports it
for `make up`, `chaos`, `scale`, `mtls-proof`, `demo` and `test`. In both,
a variable set on the command line wins over `.env`, so `LOAD_TPS=3000 make
load` works whatever `.env` says.

| Variable | Default | Used by |
|---|---|---|
| `REDPANDA_LICENSE_FILE` | `./license/redpanda.license` | `cdc-aurora` (mounted read-only); checked by `make up` |
| `AURORA_PASSWORD` | `demo-only-aurora` | Aurora admin role `ledger_admin`; loadgen; tools |
| `CDC_PASSWORD` | `demo-only-cdc` | Aurora replication role `cdc_reader`; `cdc-aurora` |
| `REPORTING_PASSWORD` | `demo-only-reporting` | Reporting admin role `analytics_admin`; tools |
| `REPORTING_WRITER_PASSWORD` | `demo-only-writer` | Reporting role `reporting_writer`; `fanout-reporting` |
| `GRAFANA_ADMIN_PASSWORD` | `demo-only-grafana` | Grafana admin; viewers need no login |
| `SEED_CUSTOMERS` | `20000` | Aurora seed |
| `SEED_ACCOUNTS` | `50000` | Aurora seed, loadgen, legacy-producer |
| `SEED_TRANSACTIONS` | `500000` | Aurora seed (two ledger entries each), loadgen reversals |
| `LOAD_TPS` | `1000` | loadgen, pgbench `-R` |
| `LOAD_CLIENTS` | `16` | loadgen, pgbench `-c` |
| `LOAD_SECONDS` | `600` | loadgen, pgbench `-T` |
| `MSK_PRODUCE_INTERVAL` | `2ms` | legacy-producer: at most one event per interval |
| `SCALE_TABLES` | `0` | factory and loadgen: number of `evt_NNNN` tables |
| `LOG_LEVEL` | `INFO` | Every Connect pipeline |
| `APPLY_THREADS` | `4` | apply-tidb and fanout-reporting: batches processed in parallel |
| `APPLY_MAX_IN_FLIGHT` | `8` | apply-tidb and fanout-reporting: concurrent writes to the database |
| `APPLY_BATCH_COUNT` | `2000` | apply-tidb: changes per batch |
| `FANOUT_BATCH_COUNT` | `2000` | fanout-reporting: messages per batch (one statement must stay under 65,535 parameters) |
| `DEMO_LOAD_SECONDS` | `600` | `make demo` and `make test`, act 2 load |
| `DEMO_CHAOS_SECONDS` | `200` | `make demo` and `make test`, act 5 load |
| `DEMO_SCALE_TABLES` | `200` | `make demo` and `make test`, act 6 |
| `CHAOS_LOAD_SECONDS` | `240` | `make chaos`, when it has to start the load itself |
| `SCOREBOARD_WINDOW` | `15` | scoreboard: seconds of rows behind each percentile and rate |
| `CORE_PARTITIONS` | `12` | factory: partitions of each core table's topics |
| `SCALE_PARTITIONS` | `1` | factory: partitions of each scale table's topics |
| `CONNECT_VERSION` | `4.123.0` | Connect image for the compose services |
| `REDPANDA_VERSION` | `v26.3.2` | Redpanda image |
| `CONSOLE_VERSION` | `v3.15.0` | Console image |
| `KAFKA_VERSION` | `4.1.1` | MSK stand-in image |
| `TIDB_VERSION` | `v8.5.8` | PD, TiKV, TiDB and TiCDC images |
| `PROMETHEUS_VERSION` | `v3.8.0` | Prometheus image |
| `GRAFANA_VERSION` | `12.3.0` | Grafana image |

Notes:

- Seed sizes apply only when the Aurora volume is first created. Change them
  with `make reset`.
- `make lint`, `make test-pipelines` and `make mtls-proof` use
  `redpandadata/connect:4.123.0` whatever `CONNECT_VERSION` says.
- The pipelines read more tuning variables with defaults written in the YAML
  (for example `APPLY_BATCH_PERIOD`, `FANOUT_BATCH_PERIOD`, `CDC_BATCH_COUNT`).
  `docker-compose.yml` passes only the four `APPLY_*` and `FANOUT_*` variables
  above, so to change another one, add it to that service's `environment`. All
  of them are listed in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).
- Each Connect container is limited to 3 CPUs and 3 GiB, with
  `GOMEMLIMIT=2400MiB` so the Go runtime collects garbage before the limit.
  Catching up a backlog of millions of messages needs that setting.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `make up` stops with `no Redpanda license at ./license/redpanda.license` | Put the license at `license/redpanda.license`, or set `REDPANDA_LICENSE_FILE` in `.env`. See [license/README.md](license/README.md). |
| `cdc-aurora` restarts in a loop | `docker compose logs cdc-aurora \| grep -i license` shows whether the license loaded, its type and its expiry. Replace an expired file, then `docker compose --profile pipelines up -d --force-recreate cdc-aurora`. |
| `make up` warns `Docker has N GiB of memory`, or containers exit with code 137 | Give Docker 16 GiB or more. Lower `LOAD_TPS` if the machine is also running other work. |
| After repeated out-of-memory restarts, a pipeline's consumer group makes no progress | Stop the pipeline (`docker compose --profile pipelines stop apply-tidb`), delete its group (`docker compose exec redpanda-0 rpk group delete apply-tidb`), and start it again. It replays every retained change from the earliest offset; the writes are idempotent, so the target converges. |
| TiCDC reports `cannot find the message.max.bytes from the broker's configuration` | The changefeed started before its topics existed. Run `make factory`, then `docker compose --profile init run --rm redpanda-init`, then `docker compose --profile init run --rm ticdc-changefeed` (it resumes a stopped or failed changefeed). Re-running `make up` does all three. |
| A pipeline pauses for 10 to 15 seconds after a crash or restart | Expected. The consumer group rebalances (`session_timeout` 10s, `rebalance_timeout` 15s), then the partitions resume from their committed offsets. |
| `port is already allocated` or `address already in use` | Another process holds a port from the list above. Stop it, or change the host side of that mapping in `docker-compose.yml`. |
| `rpk` on the host cannot reach `redpanda-1` or `redpanda-2` | Only redpanda-0 has a host listener (127.0.0.1:19092). For cluster-wide commands use `docker compose exec redpanda-0 rpk ...`. |
| Scoreboard latency in seconds and growing backlog | The machine is saturated. Go back to the default `LOAD_TPS=1000`, and check `docker stats`. |
| A pipeline stops moving and its consumer lag grows | A step or a write failed (for example `could not translate a batch`, `msk-ingest could not read the event`, or a statement the database refused), so the batch was rejected and its partitions wait. Read the error with `make logs`, fix the cause, and the pipeline retries the same changes in order. |
| `make verify` exits with `Pipelines did not drain` | Load is still running. `make load-stop`, then run it again. |
| Aurora's disk grows while `cdc-aurora` is stopped; the scoreboard's slot backlog grows | The replication slot `tidbcdc_ingest` keeps WAL until `cdc-aurora` confirms it. Start the pipeline again (`docker compose --profile pipelines up -d cdc-aurora`), or `make reset` to discard everything. |
| `make scale` reports tables that already exist | The scale act ran before. Continue, or `make reset` for a five-table start. |
| Apple silicon | Every image used here has an arm64 build and runs natively; the results above came from an Apple M-series machine. |

## Demo vs production

| In this demo | In production |
|---|---|
| Aurora, MSK and the reporting database are local containers (`postgres:17`, `apache/kafka:4.1.1`). | Aurora PostgreSQL with `rds.logical_replication=1`; Amazon MSK with TLS client authentication through AWS Private CA; Redshift or RDS PostgreSQL. See [docs/AWS.md](docs/AWS.md). |
| One PD, one TiKV with one replica (`max-replicas = 1`), one TiDB server, one TiCDC node. | A production TiDB and TiCDC topology, sized with PingCAP. |
| A throwaway CA and certificates from `scripts/gen-certs.sh`, valid 365 days. | Certificates from AWS Private CA, with rotation. |
| Plaintext inside the compose network for Redpanda and the databases (`sslmode=disable`, TiDB `root` without a password). Only the MSK hop uses TLS. | TLS and authentication on every connection; least-privilege database users. |
| Credentials in `.env`, with demo-only defaults. | A secrets store; in Redpanda Cloud the same names become `${secrets.NAME}`. |
| No Schema Registry; values are JSON. | Add schemas (Avro, Protobuf or JSON Schema) if other teams consume the topics. |
| Topics keep 24 hours (`retention.ms=86400000`, `cleanup.policy=delete`). A replay re-applies only what is retained: enough to bring an existing target back in line, not to rebuild an empty one once the snapshot is older than 24 hours. | Retention, or Tiered Storage, sized for how far back you need to rebuild. |
| Prometheus and Grafana, no alerting. | Alerts on consumer lag, replication slot lag, TiCDC checkpoint lag and stalled partitions. |
| Unchanged-TOAST markers are dropped before the write; compaction can then lose a large-column change in rare batches (see [ARCHITECTURE.md](docs/ARCHITECTURE.md#toast-sentinel)). No demo column is large enough to be TOASTed. | Merge columns per key inside a batch, or test with your real column sizes. |
| A primary-key update in Aurora upserts the new key and leaves the old row in TiDB. | Avoid primary-key updates, or handle them explicitly. |
| A DDL change in Aurora needs a factory rerun and hand-applied target DDL; the factory writes DDL only for its own `evt_` tables. TiCDC DDL events are dropped by `fanout-reporting`. | A schema-change runbook per source and target. |

## Project layout

```
.
├── Makefile                  make targets (make help)
├── docker-compose.yml        the local stack, project tidbcdc
├── .env.example              every setting and its default
├── connect/
│   ├── apply-tidb.yaml       aurora.ledger.* -> TiDB
│   ├── fanout-reporting.yaml tidb.ledger.* -> reporting
│   ├── msk-ingest.yaml       MSK (mTLS) -> TiDB card_authorizations
│   ├── legacy-producer.yaml  load: events -> MSK (mTLS)
│   ├── templates/            cdc-aurora.yaml.tmpl, rendered by the factory
│   ├── generated/            cdc-aurora.yaml (generated, do not edit)
│   └── tests/                make test-pipelines
├── tools/                    factory.py, verify.py, scoreboard.py, Dockerfile
├── scripts/                  up, demo, chaos, scale, mtls-proof, gen-certs, create-topics, create-changefeed
├── sql/                      aurora/, tidb/, reporting/ schemas and the Aurora seed
├── load/                     pgbench scripts: spend, risk, reversal, scale-event
├── config/                   ticdc/changefeed.toml, tidb/*.toml, prometheus/, grafana/, generated/
├── deploy/aws/               Terraform and scripts for Redpanda BYOC on AWS
├── docs/                     DESIGN.md, ARCHITECTURE.md, DEMO-SCRIPT.md, AWS.md
├── license/                  your Redpanda license (git-ignored) and README.md
├── certs/generated/          throwaway CA and certificates (git-ignored)
└── .github/workflows/ci.yml  lint, pipeline unit tests, secret check
```

## License

No license has been chosen yet for the code in this repository; that is for
the repository owner to decide. The container images it runs are under their
own licenses. `postgres_cdc` needs a Redpanda Enterprise license, which is
never stored in this repository; see [license/README.md](license/README.md).
