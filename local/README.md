# Laptop mode: the whole demo in Docker

Laptop mode runs the demo on one machine. Containers stand in for Aurora
PostgreSQL and Amazon MSK, and Redpanda, the four pipelines, TiDB and the
reporting database run in Docker next to them. It is for development and for
a walkthrough without an AWS account. The main path, on real Aurora and MSK
with the pipelines on Redpanda BYOC, is in the [README](../README.md) and
[docs/DEPLOY.md](../docs/DEPLOY.md).

Run every command below from the repository root. Names of services, ports,
topics, tables and variables are fixed in [docs/DESIGN.md](../docs/DESIGN.md);
each hop is explained in [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md).

| File | Purpose |
|---|---|
| `local/up.sh` | `make local`: writes `.env` for laptop mode, then brings the stack up |
| `local/docker-compose.local.yml` | The `aurora` and `msk` stand-ins, added to `docker-compose.yml` |
| `local/gen-certs.sh` | Throwaway CA, MSK broker certificate and client certificate in `certs/generated` (`make local` runs it when they are missing) |
| `local/msk-client.properties` | Kafka CLI settings for the MSK stand-in (mutual TLS with PEM files) |

## Requirements

- Docker with Compose v2. Give Docker 16 GiB of memory or more; `make local`
  warns below 12 GiB. The checks under [Results](#results) ran with 12 CPUs
  and 24 GiB.
- About 10 GB of disk for the images (measured uncompressed on the test
  machine; the download is smaller), plus data volumes.
- `bash`, `make`, `openssl`, `curl` and `python3` on the host. The scripts use
  them for certificate generation and status checks.
- A Redpanda Enterprise license that includes Redpanda Connect.
  `postgres_cdc`, used by `cdc-aurora`, is an Enterprise component. A 30-day
  trial license works. See [license/README.md](../license/README.md).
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
make local   # writes .env (DEMO_MODE=local), then infrastructure, factory, topics, changefeed, pipelines; the snapshot starts
make test    # every act unattended, with assertions; exit 0 means safe to present
make reset   # fresh stack for the live session (make test already ran the scale act)
make demo    # guided walkthrough, one act at a time; press Enter to advance
```

`make local` is safe to re-run; once `.env` says `DEMO_MODE=local`, `make up`
does the same. When it finishes it prints `Ready (laptop mode).` with the
Grafana (http://localhost:3000) and Redpanda Console (http://localhost:8080)
URLs. The presenter talk track is
[docs/DEMO-SELF-MANAGED.md](../docs/DEMO-SELF-MANAGED.md).

Laptop mode and the AWS targets (`make aws-up`, `make byoc-up`) can share one
checkout: `.env` and `certs/generated` stay on the laptop, and
`deploy/push.sh` does not copy them to the EC2 host. `local/up.sh` refuses to
run in a checkout whose `.env` belongs to an EC2 host (`DEMO_MODE=aws` or
`byoc`).

## What's in the box

All services run in the docker compose project `tidbcdc`.
`docker-compose.yml` is the same host stack the EC2 host runs;
`local/docker-compose.local.yml` adds `aurora` and `msk`.

| Service | Image | Role |
|---|---|---|
| aurora | postgres:17 | Aurora PostgreSQL stand-in (`local/docker-compose.local.yml`). Database `ledger`, `wal_level=logical`, seeded with 1.62M rows. |
| msk | apache/kafka:4.1.1 | Amazon MSK stand-in (`local/docker-compose.local.yml`). KRaft, one broker, SSL listener 9094 with client authentication required. |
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
| 8 Where it runs and who supports it | [docs/FAQ.md](../docs/FAQ.md) | BYOC, BYOVPC and self-managed options; the same pipeline YAML deployed as managed Redpanda Connect pipelines; the support split. | The pipeline files deploy after a mechanical render: credentials become secrets, Redpanda connections get TLS and SASL. |

## Make targets

The targets for a laptop checkout. `make help` lists every target, including
the AWS ones.

| Target | What it does |
|---|---|
| `make local` | Write `.env` for laptop mode, then start everything: infrastructure, factory, topics, changefeed, pipelines |
| `make up` | The same, once `.env` says `DEMO_MODE=local` |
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
| `make logs` | Follow pipeline logs |
| `make down` | Stop everything, keep data |
| `make clean` | Stop everything and delete all data volumes and generated files |
| `make reset` | Fresh start: clean, then `local/up.sh` |
| `make test-pipelines` | Unit-test the Connect pipelines (no stack needed) |
| `make lint` | Lint every Connect pipeline (no stack needed) |

How `make verify` and the scoreboard measure is in
[docs/VERIFICATION.md](../docs/VERIFICATION.md).

## Results

Laptop mode proves that the walkthrough works end to end; it is not a
performance test. Every component, including the databases and the load
generators, shares one Docker VM, so its throughput and latency say nothing
about a deployment. Performance figures come from AWS, with the pipelines on
Redpanda BYOC: [docs/BENCHMARKS.md](../docs/BENCHMARKS.md). For sizing, see
[docs/FAQ.md, Sizing](../docs/FAQ.md#sizing).

Checked on 2026-12-16 on one Apple M-series laptop, Docker with 12 CPUs and
24 GiB, before the repository was restructured (laptop mode then started
with `make up` and `scripts/up.sh`). Laptop mode has not been re-run since
the files moved.

| Check | Result |
|---|---|
| `make verify` after load | PASS: 6 tables, 7,029,735 rows read and fingerprinted across Aurora/MSK, TiDB and reporting (inserts, updates and deletes). |
| `make chaos`, then `make verify` | PASS: 8,564,565 rows fingerprinted after `kill -9` of `apply-tidb` mid-batch, one of three brokers stopped for 30 s, a TiDB restart and `kill -9` of `cdc-aurora`, all under load. |
| `make verify-negative` | A one-cent change to one TiDB balance outside the pipeline is caught (counts equal, fingerprint differs) and repaired. |
| `make mtls-proof` | Without a client certificate, the MSK stand-in refuses at the TLS handshake (`bad certificate`). With it, the handshake succeeds. |
| Load at the default `LOAD_TPS=1000` | The stack keeps up. Higher rates saturate a laptop; use the default. |

## Configuration

`make local` writes five keys into `.env` and keeps every other line in it:
`DEMO_MODE=local`,
`COMPOSE_FILE=docker-compose.yml:local/docker-compose.local.yml`,
`AURORA_HOST=aurora`, `AURORA_SSLMODE=disable` and `MSK_BROKERS=msk:9094`.
To change anything else, add it to `.env`. [`.env.example`](../.env.example)
lists every setting with its default; `cp .env.example .env` before the first
`make local` is a good start. Docker Compose reads `.env` from the repository
root, and `scripts/lib.sh` exports it for the scripts. In both, a variable
set on the command line wins over `.env`, so `LOAD_TPS=3000 make load` works
whatever `.env` says.

Notes:

- Seed sizes (`SEED_*`) and database passwords apply only when a data volume
  is first created. Change them with `make reset`.
- `make lint`, `make test-pipelines` and `make mtls-proof` use
  `redpandadata/connect:4.123.0` whatever `CONNECT_VERSION` says.
- The pipelines read more tuning variables with defaults written in the YAML
  (for example `APPLY_BATCH_PERIOD`, `FANOUT_BATCH_PERIOD`, `CDC_BATCH_COUNT`).
  `docker-compose.yml` passes only `APPLY_THREADS`, `APPLY_MAX_IN_FLIGHT`,
  `APPLY_BATCH_COUNT` and `FANOUT_BATCH_COUNT`, so to change another one, add
  it to that service's `environment`. All of them are listed in
  [docs/ARCHITECTURE.md](../docs/ARCHITECTURE.md).
- Each Connect container is limited to 3 CPUs and 3 GiB, with
  `GOMEMLIMIT=2400MiB` so the Go runtime collects garbage before the limit.
  Catching up a backlog of millions of messages needs that setting.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `make up` stops with `no DEMO_MODE in .env` | Run `make local` first; it writes the laptop-mode keys into `.env`. |
| `make local` stops with `.env here is an AWS host's` | That checkout is an EC2 host's. Use a separate checkout for laptop mode. |
| `make local` stops with `no Redpanda license at ./license/redpanda.license` | Put the license at `license/redpanda.license`, or set `REDPANDA_LICENSE_FILE` in `.env`. See [license/README.md](../license/README.md). |
| `cdc-aurora` restarts in a loop | `docker compose logs cdc-aurora \| grep -i license` shows whether the license loaded, its type and its expiry. Replace an expired file, then `docker compose --profile pipelines up -d --force-recreate cdc-aurora`. |
| On a Linux host, a pipeline or the MSK stand-in cannot read the license or a certificate | The containers run as non-root users and read these files through bind mounts. Make them readable: `chmod 644 license/redpanda.license`, `chmod 755 certs/generated` and `chmod 644 certs/generated/*`. macOS Docker Desktop hides this. |
| `make local` warns `Docker has N GiB of memory`, or containers exit with code 137 | Give Docker 16 GiB or more. Lower `LOAD_TPS` if the machine is also running other work. |
| After repeated out-of-memory restarts, a pipeline's consumer group makes no progress | Stop the pipeline (`docker compose --profile pipelines stop apply-tidb`), delete its group (`docker compose exec redpanda-0 rpk group delete apply-tidb`), and start it again. It replays every retained change from the earliest offset; the writes are idempotent, so the target converges. |
| TiCDC reports `cannot find the message.max.bytes from the broker's configuration` | The changefeed started before its topics existed. Run `make factory`, then `docker compose --profile init run --rm redpanda-init`, then `docker compose --profile init run --rm ticdc-changefeed` (it resumes a stopped or failed changefeed). Re-running `make local` does all three. |
| A pipeline pauses for 10 to 15 seconds after a crash or restart | Expected. The consumer group rebalances (`session_timeout` 10s, `rebalance_timeout` 15s), then the partitions resume from their committed offsets. |
| `port is already allocated` or `address already in use` | Another process holds a port from the list above. Stop it, or change the host side of that mapping in `docker-compose.yml` (or, for `aurora`, in `local/docker-compose.local.yml`). |
| `rpk` on the host cannot reach `redpanda-1` or `redpanda-2` | Only redpanda-0 has a host listener (127.0.0.1:19092). For cluster-wide commands use `docker compose exec redpanda-0 rpk ...`. |
| `make mtls-proof` says the broker did not accept the client certificate, or warns that it expires within 30 days | Regenerate the throwaway certificates with `local/gen-certs.sh --force`, then `make reset`. |
| Scoreboard latency in seconds and growing backlog | The machine is saturated. Go back to the default `LOAD_TPS=1000`, and check `docker stats`. |
| A pipeline stops moving and its consumer lag grows | A step or a write failed (for example `could not translate a batch`, `msk-ingest could not read the event`, or a statement the database refused), so the batch was rejected and its partitions wait. Read the error with `make logs`, fix the cause, and the pipeline retries the same changes in order. |
| `make verify` exits with `Pipelines did not drain` | Load is still running. `make load-stop`, then run it again. |
| Aurora's disk grows while `cdc-aurora` is stopped; the scoreboard's slot backlog grows | The replication slot `tidbcdc_ingest` keeps WAL until `cdc-aurora` confirms it. Start the pipeline again (`docker compose --profile pipelines up -d cdc-aurora`), or `make reset` to discard everything. |
| `make scale` reports tables that already exist | The scale act ran before. Continue, or `make reset` for a five-table start. |
| `make scale` waits several minutes after creating the tables | Expected. TiCDC replicates DDL one statement at a time behind a barrier, so 200 `CREATE TABLE` statements take minutes while consumer lag reads 0. `make scale` waits for the changefeed to catch up. |
| Apple silicon | Every image used here has an arm64 build and runs natively; the checks above ran on an Apple M-series machine. |

## Demo versus production

| In laptop mode | In production |
|---|---|
| Aurora, MSK and the reporting database are local containers (`postgres:17`, `apache/kafka:4.1.1`). | Aurora PostgreSQL with `rds.logical_replication=1`; Amazon MSK with TLS client authentication through AWS Private CA; Redshift or RDS PostgreSQL. The AWS path in this repository runs on real Aurora and MSK ([docs/DEPLOY.md](../docs/DEPLOY.md)); see also [docs/FAQ.md](../docs/FAQ.md). |
| One PD, one TiKV with one replica (`max-replicas = 1`), one TiDB server, one TiCDC node. | A production TiDB and TiCDC topology, sized with PingCAP. |
| A throwaway CA and certificates from `local/gen-certs.sh`, valid 365 days. | Certificates from AWS Private CA, with rotation. |
| Plaintext inside the compose network for Redpanda and the databases (`sslmode=disable`, TiDB `root` without a password). Only the MSK hop uses TLS. | TLS and authentication on every connection; least-privilege database users. |
| Credentials in `.env`, with demo-only defaults. | A secrets store; in Redpanda Cloud the same names become `${secrets.NAME}`. |
| No Schema Registry; values are JSON. | Add schemas (Avro, Protobuf or JSON Schema) if other teams consume the topics. |
| Topics keep 24 hours (`retention.ms=86400000`, `cleanup.policy=delete`). A replay re-applies only what is retained: enough to bring an existing target back in line, not to rebuild an empty one once the snapshot is older than 24 hours. | Retention, or Tiered Storage, sized for how far back you need to rebuild. |
| Prometheus and Grafana, no alerting. | Alerts on consumer lag, replication slot lag, TiCDC checkpoint lag and stalled partitions. |
| Unchanged-TOAST markers are dropped before the write; compaction can then lose a large-column change in rare batches (see [ARCHITECTURE.md](../docs/ARCHITECTURE.md#toast-sentinel)). No demo column is large enough to be TOASTed. | Merge columns per key inside a batch, or test with your real column sizes. |
| A primary-key update in Aurora upserts the new key and leaves the old row in TiDB. | Avoid primary-key updates, or handle them explicitly. |
| A DDL change in Aurora needs a factory rerun and hand-applied target DDL; the factory writes DDL only for its own `evt_` tables. TiCDC DDL events are dropped by `fanout-reporting`. | A schema-change runbook per source and target. |
