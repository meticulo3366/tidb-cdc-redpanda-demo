# Design contract

This file fixes the names every part of the demo shares: services, ports,
topics, tables, environment variables, files. Change a name here first, then
everywhere it is used. Facts marked "verified" were observed on a running
stack on the date given.

## Story in one paragraph

A ledger application's operational database is consolidated into one TiDB
cluster, and TiDB feeds downstream databases. Every hop is a
declarative Redpanda Connect pipeline or a native changefeed, with Redpanda
in the middle as the durable, replayable log. The demo proves four things on
screen: data moves in and out of TiDB continuously at volume; nothing is lost
or duplicated, even through failures; latency is measured per row, not
claimed; and the number of pipelines grows with sources and targets, not with
tables, so the pipeline count stays fixed as tables are added.

## Data flow

```
Aurora PostgreSQL (stand-in: aurora)          Amazon MSK (stand-in: msk, mTLS :9094)
  |  logical replication (pgoutput)              |  client certificate auth
  v                                              v
[cdc-aurora]  postgres_cdc -> topics         [msk-ingest]  redpanda input (TLS client cert)
  aurora.ledger.<table>, key = primary key        -> sql_insert, idempotent
  |                                              |
  v                                              v
[apply-tidb]  generic batched upsert/delete ----> TiDB  (database ledger)
                                                  |
                                                  |  TiCDC changefeed, canal-json + TiDB extension
                                                  v
                                       topics tidb.ledger.<table>, partition = index-value (PK)
                                                  |
                                                  v
                              [fanout-reporting]  transform (mask PII, derive) + generic upsert/delete
                                                  |
                                                  v
                                   reporting PostgreSQL (stand-in for Redshift/Postgres analytics)
```

`[legacy-producer]` simulates existing MSK producers: it writes card
authorization events to MSK over mTLS.

## Services (docker compose project `tidbcdc`)

`docker-compose.yml` defines the host stack. On a laptop,
`local/docker-compose.local.yml` adds the `aurora` and `msk` stand-ins. In
BYOC mode, `deploy/docker-compose.byoc.yml` scales the brokers, Console and
the four pipelines to 0, because Redpanda BYOC provides them.

| Service | Image | Role | Host port (127.0.0.1) |
|---|---|---|---|
| aurora | postgres:17 | Aurora PostgreSQL stand-in, `wal_level=logical`; laptop only, in `local/docker-compose.local.yml` | 15432 |
| reporting | postgres:17 | Downstream analytics database | 15433 |
| msk | apache/kafka:4.1.1 | MSK stand-in, KRaft, SSL listener 9094, client auth required; laptop only, in `local/docker-compose.local.yml` | none |
| redpanda-0/1/2 | redpandadata/redpanda:v26.3.2 | 3-broker cluster, RF 3 | 19092 (redpanda-0 Kafka), 19644 (admin) |
| redpanda-init | redpandadata/redpanda:v26.3.2 | one-shot: create topics | none |
| console | redpandadata/console:v3.15.0 | Redpanda Console | 8080 |
| pd, tikv, tidb, ticdc | pingcap/*:v8.5.8 | TiDB cluster, single replica | 4000 (SQL), 10080 (status), 8300 (TiCDC) |
| tidb-schema | mysql:8.4 | one-shot: TiDB DDL | none |
| ticdc-changefeed | pingcap/ticdc:v8.5.8 | one-shot: create changefeed | none |
| cdc-aurora | redpandadata/connect:4.123.0 | pipeline | 4195 |
| apply-tidb | redpandadata/connect:4.123.0 | pipeline | 4196 |
| msk-ingest | redpandadata/connect:4.123.0 | pipeline | 4197 |
| fanout-reporting | redpandadata/connect:4.123.0 | pipeline | 4198 |
| legacy-producer | redpandadata/connect:4.123.0 | load: MSK producer | 4199 |
| loadgen | postgres:17 (pgbench) | load: Aurora OLTP writes, profile `load` | none |
| prometheus | prom/prometheus:v3.8.0 | metrics | 9090 |
| grafana | grafana/grafana:12.3.0 | dashboards, anonymous viewer | 3000 |
| tools | built from `tools/Dockerfile` (python:3.13-slim) | factory, verify, scoreboard | none |

Every Connect pipeline runs in its own container, the same way Redpanda Cloud
runs one pod per pipeline. Every Connect HTTP port binds to 127.0.0.1 only.

## Databases and tables

Aurora: database `ledger`, schema `public`. TiDB: database `ledger`.
Reporting: database `analytics`, schema `ledger`.

| Table | Primary key | Notes |
|---|---|---|
| customers | customer_id | PII: `email`, `tax_id` (masked downstream) |
| accounts | account_id | `balance numeric(18,2)` updated by every transaction |
| transactions | txn_id | inserts, updates, deletes (reversals) |
| ledger_entries | (txn_id, entry_no) | composite key, two rows per transaction |
| risk_scores | account_id | upserted by the risk workload |
| card_authorizations | auth_id | TiDB and reporting only, from MSK |

Replication bookkeeping columns, set by the pipelines or the target
databases:

| Column | Where | Meaning |
|---|---|---|
| `_src_lsn` | TiDB, reporting | Aurora LSN of the change (apply-tidb) |
| `_src_commit_ms` | TiDB, reporting | Aurora commit time, epoch ms (apply-tidb) |
| `_applied_at` | TiDB | TiDB write time (`DEFAULT` and `ON UPDATE CURRENT_TIMESTAMP(6)`) |
| `_src_partition`, `_src_offset` | TiDB, reporting `card_authorizations` | MSK partition and offset (msk-ingest) |
| `_tidb_applied_at` | reporting | TiDB's `_applied_at`, renamed by fanout-reporting |
| `_tidb_commit_ms` | reporting | TiDB commit time from TiCDC (`es`), epoch ms (fanout-reporting) |
| `_reported_at` | reporting | reporting write time: `clock_timestamp()` default, refreshed by a `BEFORE UPDATE` trigger |

Per-row latency: Aurora to TiDB = `_applied_at - _src_commit_ms`; TiDB to
reporting = `_reported_at - _tidb_commit_ms`; end to end =
`_reported_at - _src_commit_ms`.

## Topics

| Topic | Partitions | Producer | Key |
|---|---|---|---|
| `aurora.ledger.<table>` | 12 core (`CORE_PARTITIONS`), 1 for scale tables (`SCALE_PARTITIONS`) | cdc-aurora | PK values joined with `\|` |
| `tidb.ledger.<table>` | same as above | TiCDC | TiCDC index-value (PK) |
| `tidb.ledger._default` | 1 | TiCDC default topic | none |
| `payments.card-authorizations` (on msk) | 6 | legacy-producer | `auth_id` |

All Redpanda topics are created explicitly (RF 3, `max.message.bytes=4194304`,
`cleanup.policy=delete`, `retention.ms=86400000`). Retention is 24 hours, so
a replay from the start of a topic re-applies only the last 24 hours: enough
to bring an existing target back in line, not to rebuild an empty one once
the snapshot is older than that.
Verified 2026-12-16: TiCDC v8.5.8 refuses to create topics on Redpanda
(`cannot find the message.max.bytes from the broker's configuration`), so the
topics must exist before the changefeed starts.

Message headers set by cdc-aurora: `table`, `op` (`read|insert|update|delete`),
`pk_cols` (comma-separated PK column names), `src_lsn`, `src_commit_ms`
(absent for snapshot rows).

## Pipelines

| File | Reads | Writes | Ordering and delivery |
|---|---|---|---|
| `connect/generated/cdc-aurora.yaml` (rendered by the factory) | Aurora slot `tidbcdc_ingest` | `aurora.ledger.<table>` | keyed by PK, idempotent producer, acks all, one batch in flight |
| `connect/apply-tidb.yaml` | `^aurora\.ledger\..*` | TiDB | per-partition order, one batch per partition in flight; each input batch is one message, compacted to the last change per key, written as multi-row upserts (per column set, at most 1,000 rows each) and deletes in one multi-statement round trip |
| `connect/msk-ingest.yaml` | msk `payments.card-authorizations` | TiDB `card_authorizations` | at-least-once, insert-or-ignore on `auth_id`; an unreadable event is rejected and its partition stops |
| `connect/fanout-reporting.yaml` | `^tidb\.ledger\..*` | reporting | same generic apply as apply-tidb, PostgreSQL dialect, PII masking; one statement (data-modifying CTEs) and one transaction per batch |
| `connect/legacy-producer.yaml` | generate | msk | load only |

Delivery is at-least-once everywhere. Correctness comes from these rules:
messages for one key stay in one partition, each partition is applied in
order, every write is an idempotent upsert or delete by primary key, each
input batch is applied and acknowledged as one message, and a failed batch is
rejected and retried, never skipped. A replay after a crash re-applies
changes in order and ends in the same state.

## Pipeline factory

`tools/factory.py` reads Aurora's catalog (`information_schema`) and renders:
`connect/generated/cdc-aurora.yaml` (table list and PK map), the topic list
for `redpanda-init`, and TiDB and reporting DDL for its own `evt_NNNN` scale
tables only; DDL for any other table is written by hand. The point for the
audience: pipelines are generated from the database catalog.
Adding 500 tables changes zero pipeline code and adds zero pipelines.

## Environment variables (`.env`, see `.env.example`)

| Variable | Default | Used by |
|---|---|---|
| `REDPANDA_LICENSE_FILE` | `./license/redpanda.license` | mounted read-only into cdc-aurora only (Enterprise `postgres_cdc`) |
| `AURORA_PASSWORD` | `demo-only-aurora` | aurora admin role `ledger_admin`; loadgen, tools |
| `CDC_PASSWORD` | `demo-only-cdc` | aurora replication role `cdc_reader`; cdc-aurora |
| `REPORTING_PASSWORD` | `demo-only-reporting` | reporting admin role `analytics_admin`; tools |
| `REPORTING_WRITER_PASSWORD` | `demo-only-writer` | reporting role `reporting_writer`; fanout-reporting |
| `GRAFANA_ADMIN_PASSWORD` | `demo-only-grafana` | grafana |
| `SEED_CUSTOMERS` | `20000` | aurora seed |
| `SEED_ACCOUNTS` | `50000` | aurora seed, loadgen, legacy-producer |
| `SEED_TRANSACTIONS` | `500000` | aurora seed, loadgen |
| `LOAD_TPS` | `1000` | loadgen (pgbench `-R`) |
| `LOAD_CLIENTS` | `16` | loadgen |
| `LOAD_SECONDS` | `600` | loadgen |
| `MSK_PRODUCE_INTERVAL` | `2ms` | legacy-producer: at most one event per interval |
| `SCALE_TABLES` | `0` | factory and loadgen: extra `evt_NNNN` tables for the scale act |
| `APPLY_THREADS`, `APPLY_MAX_IN_FLIGHT`, `APPLY_BATCH_COUNT`, `FANOUT_BATCH_COUNT`, `LOG_LEVEL` | `4`, `8`, `2000`, `2000`, `INFO` | Connect pipelines |
| `SCOREBOARD_WINDOW`, `CORE_PARTITIONS`, `SCALE_PARTITIONS` | `15`, `12`, `1` | tools (scoreboard, factory) |

The full list, with the walkthrough and image-version variables, is in
[`.env.example`](../.env.example).

Connection variables every pipeline reads (compose sets them; in Redpanda
Cloud the same names become `${secrets.NAME}`, rendered by
`deploy/render-pipelines.sh`):

| Variable | Laptop value |
|---|---|
| `REDPANDA_BROKERS` | `redpanda-0:9092,redpanda-1:9092,redpanda-2:9092` |
| `AURORA_DSN` | `postgres://cdc_reader:<pw>@aurora:5432/ledger?sslmode=disable` |
| `TIDB_DSN` | `root@tcp(tidb:4000)/ledger?interpolateParams=true&multiStatements=true&time_zone=%27%2B00%3A00%27&maxAllowedPacket=67108864` (apply-tidb needs `interpolateParams` and `multiStatements` for its one-request batches) |
| `REPORTING_DSN` | `postgres://reporting_writer:<pw>@reporting:5432/analytics?sslmode=disable` |
| `MSK_BROKERS` | `msk:9094` |
| `MSK_CA_PEM`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM` | contents of `certs/generated/{ca.crt,client.crt,client.key}`, passed inline so the same YAML works with Cloud secrets |

## Local secrets

`license/` and `certs/generated/` are git-ignored. On a laptop,
`local/gen-certs.sh` creates a throwaway CA, the MSK broker certificate and
the Connect client certificate (subject `CN=tidb-cdc-connect`). On AWS,
`deploy/push.sh` writes the client certificate AWS Private CA issued (same
subject) to the host's `certs/generated/`, and `deploy/byoc.sh` keeps the
passwords it generates in `certs/generated/byoc.env` on your laptop.

## Redpanda BYOC names

Set by `deploy/byoc.sh` (`make byoc-up`):

| Name | What it is |
|---|---|
| `cdc-aurora`, `apply-tidb`, `msk-ingest`, `fanout-reporting` | Managed pipeline display names, tagged `demo=tidb-cdc` |
| `tidb-cdc` | SCRAM-SHA-256 Kafka user for the pipelines, TiCDC and the tools |
| `connect_apply` | TiDB user of `apply-tidb` and `msk-ingest` (SELECT, INSERT, UPDATE, DELETE on `ledger.*`) |
| `AURORA_DSN`, `TIDB_DSN`, `REPORTING_DSN`, `MSK_BROKERS`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM`, `RP_USER_<PIPELINE>`, `RP_PASSWORD_<PIPELINE>` | The 12 secrets, scope Redpanda Connect (`<PIPELINE>` is `CDC_AURORA`, `APPLY_TIDB` or `FANOUT_REPORTING`) |
| `.env.byoc` on the host | `DEMO_MODE=byoc`, `COMPOSE_FILE`, `HOST_PRIVATE_IP`, `BYOC_BROKERS`, `BYOC_USER`, `BYOC_PASSWORD`, `REPORTING_PASSWORD`, `REPORTING_WRITER_PASSWORD` |
| `certs/generated/byoc.env` on the laptop | The generated passwords (git-ignored) |

## AWS mapping

The main path is Redpanda BYOC (`DEMO_MODE=byoc`); the self-managed
alternative (`DEMO_MODE=aws`) runs Redpanda and the pipelines on the EC2
host. Both use the same AWS services, created by `terraform/`.

| Local service | AWS, Redpanda BYOC (main path) | AWS, self-managed |
|---|---|---|
| aurora | Aurora PostgreSQL 17, one `db.r7g.large` writer, cluster parameter `rds.logical_replication=1` (`terraform/aurora.tf`) | Same |
| msk | Amazon MSK 3.9.x, 3 x `kafka.t3.small`, TLS client authentication through AWS Private CA (`terraform/msk.tf`) | Same |
| redpanda-* and console | Redpanda BYOC cluster in the same account and region, peered with the demo VPC (`terraform/byoc.tf`); Redpanda Cloud is the console | Docker on the EC2 host |
| cdc-aurora, apply-tidb, msk-ingest, fanout-reporting | Managed Redpanda Connect pipelines on the BYOC cluster, created by `deploy/byoc.sh`, credentials as `${secrets.NAME}` | Docker on the EC2 host |
| pd, tikv, tidb, ticdc | Docker on the EC2 host (`terraform/host.tf`); TiCDC writes to the BYOC cluster | Docker on the EC2 host; TiCDC writes to the local brokers |
| reporting | PostgreSQL in Docker on the EC2 host, standing in for RDS PostgreSQL or Redshift | Same |
| loadgen, legacy-producer, tools, prometheus, grafana | Docker on the EC2 host | Same |

In production, TiDB can also be TiDB Cloud Dedicated with its changefeed to
Kafka, and reporting RDS PostgreSQL or Redshift; see
[FAQ.md](FAQ.md#tidb-cloud-dedicated-with-redpanda-byoc).
