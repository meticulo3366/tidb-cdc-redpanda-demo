# Live demo on Redpanda BYOC

A talk track for a 25 minute session on the AWS deployment, with the four
pipelines running as managed Redpanda Connect pipelines on a Redpanda BYOC
cluster. It is written for a presenter. Every command below works in BYOC
mode. Setup is in [SETUP.md](SETUP.md); problems are in
[TROUBLESHOOTING.md](TROUBLESHOOTING.md).

The story in one breath: a ledger application's operational database, Aurora
PostgreSQL, is consolidated into TiDB, and TiDB feeds a downstream reporting
database. Existing applications keep publishing to Amazon MSK. Every hop is a
declarative Redpanda Connect pipeline or a TiCDC changefeed, with Redpanda as
the durable, replayable log in the middle. Redpanda BYOC runs the brokers and
the pipelines in your AWS account. We prove four things: data moves
continuously, latency is measured per row, nothing is lost when things break,
and a downstream can be rebuilt from the log.

Two places run commands:

- **Laptop**: the repository root on your laptop. The `make byoc-*` targets
  call Redpanda Cloud and reach the host over SSH.
- **Host**: a shell on the EC2 host, opened with `make ssh` from the laptop.
  It lands in the repository on the host.

## What runs where

| Piece | Where it runs |
|---|---|
| Aurora PostgreSQL 17 (source ledger) | Amazon Aurora, one `db.r7g.large` writer, logical replication on |
| Existing card authorization stream | Amazon MSK, topic `payments.card-authorizations`, mutual TLS on port 9094 |
| Brokers: topics `aurora.ledger.*` and `tidb.ledger.*` | Redpanda BYOC cluster in the same AWS account and region |
| `cdc-aurora`, `apply-tidb`, `msk-ingest`, `fanout-reporting` | Managed Redpanda Connect pipelines on the BYOC cluster |
| TiDB (PD, TiKV, TiDB), TiCDC, reporting PostgreSQL | Docker on one EC2 host (`m7g.4xlarge`) |
| Load: pgbench on Aurora, `legacy-producer` on MSK | Docker on the same host |
| Verifier, scoreboard, Grafana | Docker on the same host |

```mermaid
flowchart LR
  CP["Redpanda Cloud control plane"]
  subgraph ACCT["Your AWS account, one region"]
    subgraph RP["Redpanda BYOC VPC"]
      BR["Brokers<br/>aurora.ledger.*, tidb.ledger.*"]
      P1["cdc-aurora"]
      P2["apply-tidb"]
      P3["msk-ingest"]
      P4["fanout-reporting"]
    end
    subgraph DEMO["Demo VPC 10.60.0.0/16"]
      AUR[("Aurora PostgreSQL")]
      MSK["Amazon MSK<br/>mTLS 9094"]
      subgraph HOST["EC2 host, Docker"]
        TIDB[("TiDB")]
        CDC["TiCDC"]
        REP[("Reporting PostgreSQL")]
      end
    end
  end
  CP -. "control and metadata" .-> RP
  AUR -- "logical replication" --> P1 --> BR
  BR --> P2 -- "batched upserts and deletes" --> TIDB
  MSK -- "TLS client certificate" --> P3 --> TIDB
  TIDB --> CDC -- "canal-json, SCRAM over TLS" --> BR
  BR --> P4 -- "PII masked" --> REP
  RP ===|"VPC peering"| DEMO
```

The BYOC VPC is peered with the demo VPC. The managed pipelines reach Aurora
(5432), MSK (9094), TiDB (4000) and reporting (15433) over the peering; TiCDC
and the verifier on the host reach the BYOC brokers the same way.

## Numbers you can quote

Measured on AWS on 2026-12-17, on the smallest BYOC tier on AWS Graviton
(three brokers), with the default load settings:

| What | Result |
|---|---|
| Initial snapshot | 1.62M rows from Aurora into TiDB in 68 s (23.7k rows/s); reporting about a minute later |
| Sustained CDC | 7,062 row changes/s, all the 2-vCPU Aurora writer could commit; Aurora to TiDB p50 375 ms, p99 618 ms |
| Backfill from the log | 3.8M changes re-applied into TiDB from offset 0 in 167 s: 22.7k changes/s |
| Raw produce on the smallest tier | p99 10 ms at the rated 20 MB/s; 68 MB/s from one producer; `acks=all`, replication factor 3 |
| Failure drill on BYOC | Every managed pipeline and TiDB restarted under load, then `make verify`: PASS, 11,913,099 rows fingerprinted |
| Aurora to TiDB latency, per row, under load | p50 182 ms, p99 313 ms (27,621 transactions in a 30 s window) |
| Zero loss after load | 120 s at 1,000 TPS, then `make verify`: PASS, 5,968,473 rows fingerprinted across Aurora/MSK, TiDB and reporting; nothing lost, duplicated or altered |
| Mutual TLS against Amazon MSK | Refused at the TLS handshake without a client certificate, accepted with it |
| Same AWS stack, self-managed mode | Acts 2 to 8 of `make test` passed, including the failure drills; 206 tables and 6.39M rows verified after adding 200 tables |

More measurements from the cloud deployment, and how to reproduce them, are
in [BENCHMARKS.md](BENCHMARKS.md). Quote numbers from these two places only.

## T-30 checklist

| When | Where | Step | Done when |
|---|---|---|---|
| T-30 | Laptop | `rpk cloud login`. The token lasts a few hours, so log in now, not the day before. | `make byoc-status` lists the pipelines without asking you to log in. |
| T-30 | Laptop | Fresh AWS credentials for the demo account (re-export SSO or temporary credentials). You need them if you have to run Terraform, for example after your IP changes. | `aws sts get-caller-identity` shows the demo account. |
| T-30 | Laptop | Your public IP still matches `admin_cidr` (`curl -s https://checkip.amazonaws.com`). | `make ssh` opens a shell on the host. |
| T-30, at the latest T-15 | Laptop | `make byoc-up`. A fresh start: about 6 to 8 minutes, then about two minutes for the snapshot to land. If you ran `make bench` on this stack, this also takes you back to the 1.62M-row seed. | The four pipelines are listed as `STATE_RUNNING`. |
| After `make byoc-up` | Laptop | `make byoc-verify`: 120 s of load at 1,000 TPS, then the verifier. | It ends with `PASS`. |
| T-10 | Browser | Redpanda Cloud, your cluster, the Connect page. A second tab on the cluster's Topics page. | Four pipelines, all running. |
| T-10 | Laptop | `make tunnel` in its own terminal, then open http://localhost:3000 (dashboard "TiDB CDC overview"). The Console port it prints is for self-managed mode only. In BYOC mode show only the TiDB, TiKV and TiCDC panels: the pipeline panels are empty, and "Pipeline connections" and "Redpanda brokers up" read 0, because those run on BYOC. | Grafana loads and the TiDB panels show data. |
| T-10 | Host | `make ssh` in a terminal for the host commands. Optional: a second `make ssh` for `make scoreboard`. | Two prompts in the repository on the host. |
| T-5 | | Large font, dark background. Open [FAQ.md](FAQ.md) and [ARCHITECTURE.md](ARCHITECTURE.md) in tabs. | |

## Timing

| Act | Minutes | Wait to talk over |
|---|---|---|
| Opening: the story and the diagram above | 1 | |
| 1 The estate | 3 | |
| 2 Zero loss at rest | 2 | the verifier |
| 3 Data into TiDB, continuously | 4 | |
| 4 Data out of TiDB | 3 | |
| 5 Break it | 5 | each restart waits for the pipeline state; then drain and verify |
| 6 Replay a downstream | 3 | the replay drains, then verify |
| 7 Existing MSK streams | 2 | two probes |
| 8 Where it runs and who supports it | 2 | |
| Total | 25 | |

Keep Q&A for the end. If time is short, shorten Act 4 and Act 7; do not skip
Act 5. Rehearse once on the stack you will present from: the verifier and the
replay take longer as the topics and tables grow.

## Act 1: The estate

**Say:**
- "Aurora PostgreSQL holds the operational ledger: customers, accounts,
  transactions, double-entry ledger lines and risk scores. Synthetic data,
  1.62 million rows."
- "Existing applications publish card authorizations to Amazon MSK with
  mutual TLS. TiDB is the hub. A reporting database sits downstream."
- "Four Redpanda Connect pipelines and one TiCDC changefeed move all of it.
  The pipelines run as managed pipelines on a Redpanda BYOC cluster in this
  AWS account. Redpanda is the durable log in the middle."
- "One pipeline per source or target, not per table."

**Run:** Laptop: `make byoc-status`.

**Show:**
- Redpanda Cloud, the cluster's Connect page: the four pipelines, their state
  and their descriptions:

  | Pipeline | Description shown in Redpanda Cloud |
  |---|---|
  | `cdc-aurora` | Aurora PostgreSQL logical replication -> topics aurora.ledger.&lt;table&gt;: snapshot, then streaming, one pipeline for every table |
  | `apply-tidb` | aurora.ledger.* -> TiDB: per-key order, idempotent upserts and deletes, one multi-statement transaction per batch |
  | `msk-ingest` | Amazon MSK payments.card-authorizations (mutual TLS) -> TiDB card_authorizations, validated, duplicates ignored |
  | `fanout-reporting` | TiCDC changefeed tidb.ledger.* -> reporting PostgreSQL, PII hashed and masked, derived columns added |

- Open `apply-tidb` to show its configuration: the same YAML as
  `connect/apply-tidb.yaml`, with credentials as `${secrets.NAME}` and TLS
  and SCRAM added to its Redpanda input.
- The diagram in [What runs where](#what-runs-where).

**Proof point:** four pipelines in `STATE_RUNNING` in `make byoc-status` and
in Redpanda Cloud, with the CPU each one requested.

**If asked:**
- *How much compute do the pipelines use?* Requested CPU: `cdc-aurora` 1,
  `apply-tidb` 2, `msk-ingest` 0.5, `fanout-reporting` 2. Redpanda Cloud
  reserves 400 MB of memory per 0.1 CPU and may adjust the allocation.
- *Where do the credentials live?* In the cluster's secrets store, scope
  Redpanda Connect: 12 secrets, written by `deploy/byoc.sh` through the Data
  Plane API. The pipeline YAML references them as `${secrets.NAME}`.
- *Why TiCDC and not a Connect input for TiDB?* TiDB does not provide the
  MySQL binlog protocol that `mysql_cdc` reads; TiCDC is TiDB's change
  stream. See [ARCHITECTURE.md](ARCHITECTURE.md#why-ticdc-not-mysql_cdc-reads-tidb).

## Act 2: Zero loss at rest

**Say:**
- "The initial snapshot already landed: 1.62 million rows, about two minutes
  after the pipelines started."
- "Before we add any load, we prove every row matches in every database."

**Run:** Host: `make verify`.

**Show:** the drain lines (row counts per database and consumer lag per
group, read from the BYOC cluster), then the table: one line per table with
counts for Aurora, TiDB and reporting, a `match` for count and one for
content, a `card_authorizations` line compared with every record on MSK, and
the `PASS` line with the number of rows read and fingerprinted.

**Proof point:** `PASS 6 tables, ... rows read and fingerprinted across
Aurora/MSK, TiDB and reporting. Nothing lost, duplicated or altered.`

**If asked:**
- *How does it compare without pulling the data out?* Each database computes
  the fingerprint itself in SQL: the sum of the first 60 bits of the md5 of
  every row's canonical text. The sum does not depend on row order, and every
  row and every source column goes into it.
- *What about the masked columns?* The verifier applies the same rule in SQL
  (sha256 of the email, last four digits of the tax ID) and compares the
  results, so it also proves the masking ran on every row. Details:
  [VERIFICATION.md](VERIFICATION.md).
- *Would it notice a one-cent difference?* Host: `make verify-negative`. It
  changes one TiDB balance by one cent outside any pipeline, shows the
  fingerprints differ, then repairs the row from Aurora.

## Act 3: Data into TiDB, continuously

**Say:**
- "Now real OLTP traffic on Aurora: card purchases with two ledger lines and a
  balance update, risk rescoring, and reversals, which are deletes. 1,000
  transactions per second. Card authorizations flow into MSK at the same
  time."
- "One managed pipeline, `apply-tidb`, applies every table. Table name,
  operation and key columns travel as message headers, so it has no table
  list."
- "Every row carries its Aurora commit time and the time TiDB applied it. The
  latency is computed from the rows, not estimated."

**Run:**
- Host: `LOAD_SECONDS=1200 make load`. pgbench runs at `LOAD_TPS` (default
  1000) for 20 minutes, long enough to last through Act 5, and
  `legacy-producer` writes events to MSK. `make load-stop` in Act 5 ends it.
- Host: `make sql-tidb`, then run this a few times:

  ```sql
  SET time_zone = '+00:00';
  SELECT txn_id, amount, status, _src_lsn,
         FROM_UNIXTIME(_src_commit_ms / 1000) AS aurora_commit,
         _applied_at AS tidb_applied,
         UNIX_TIMESTAMP(_applied_at) * 1000 - _src_commit_ms AS latency_ms
  FROM transactions
  WHERE _src_commit_ms IS NOT NULL
  ORDER BY _applied_at DESC LIMIT 5;
  ```

- Optional, second host terminal: `make scoreboard`. In BYOC mode, read only
  its latency columns (p50, p95, p99 per hop, from the rows) and the Aurora
  slot backlog. Its rows/s show `-` and its message backlog shows `0`: those
  come from the metrics of local pipelines, which do not run in BYOC mode.

**Show:**
- The newest TiDB rows, each with its own `latency_ms`.
- Redpanda Cloud, Topics, `aurora.ledger.transactions`: open a message. The
  key is the primary key; the headers are `table`, `op`, `pk_cols`, `src_lsn`
  and `src_commit_ms`; the value is the row as JSON.
- Grafana: TiDB statements per second, TiKV write flow, TiDB cluster CPU,
  TiCDC checkpoint lag. The pipeline panels are empty in BYOC mode, and
  "Pipeline connections" and "Redpanda brokers up" read 0; the managed
  pipelines' and brokers' metrics are in Redpanda Cloud.

**Proof point:** rows applied seconds ago, each with a measured latency. On
the verification run, Aurora to TiDB was p50 182 ms and p99 313 ms at 1,000
TPS.

**If asked:**
- *How does it write to TiDB?* Batches of up to 2,000 changes, compacted to
  the last change per key, written as multi-row upserts and deletes in one
  multi-statement transaction per batch. See
  [ARCHITECTURE.md](ARCHITECTURE.md#tidb-write-path).
- *Why 12 partitions per topic?* Parallelism. All changes to a key go to one
  partition and partitions are applied in parallel, so more partitions means
  more concurrent apply without breaking per-row order.
- *Same clock?* No. The commit time comes from Aurora and the applied time
  from TiDB on the host, so any clock skew between them is in the number.
- *Snapshot rows have no latency?* Right. They have no source commit time, so
  they are left out.
- *How far does it go?* Higher rates are in [BENCHMARKS.md](BENCHMARKS.md).
  Size production with your workload, on BYOC throughput tiers and pipeline
  compute.

## Act 4: Data out of TiDB

**Say:**
- "TiCDC streams every TiDB change to Redpanda as canal-json, one topic per
  table, partitioned by primary key."
- "One generic pipeline, `fanout-reporting`, lands all of it downstream. PII
  never arrives in clear text: the email is hashed with SHA-256 and the tax ID
  is reduced to its last four digits. Transactions gain a derived
  `amount_band`."
- "Latency per hop and end to end, from the rows again."

**Run:**
- Host: `curl -s http://127.0.0.1:8300/api/v2/changefeeds` shows the
  changefeed `ledger-to-redpanda` and its state.
- Host: `make sql-reporting`, then:

  ```sql
  SELECT customer_id, full_name, email_sha256, tax_id_last4
  FROM customers ORDER BY customer_id LIMIT 3;

  SELECT txn_id, amount, amount_band,
         round((extract(epoch FROM _reported_at) * 1000 - _tidb_commit_ms)::numeric) AS tidb_to_reporting_ms,
         round((extract(epoch FROM _reported_at) * 1000 - _src_commit_ms)::numeric)  AS end_to_end_ms
  FROM transactions
  WHERE _src_commit_ms IS NOT NULL
  ORDER BY _reported_at DESC LIMIT 5;
  ```

  `\d customers` shows that the table has no `email` or `tax_id` column.

**Show:**
- Redpanda Cloud, Topics, `tidb.ledger.customers`: a canal-json message with
  `type`, `pkNames`, `mysqlType`, `data` and `es`. This topic carries TiDB's
  rows as they are (synthetic data); the masking happens in the pipeline.
- Reporting `customers` with `email_sha256` and `tax_id_last4`.
- `transactions` with `amount_band`, `tidb_to_reporting_ms` and
  `end_to_end_ms`.

**Proof point:** no clear-text email or tax ID column in reporting, and the
verifier in Acts 2 and 5 checks the masking and `amount_band` on every row.

**If asked:**
- *Why are the topics created up front?* TiCDC cannot create topics on
  Redpanda: it looks for the broker setting `message.max.bytes`. The factory
  lists every topic and `redpanda-init` creates them first, on the BYOC
  cluster in this mode. See [ARCHITECTURE.md](ARCHITECTURE.md#ticdc-on-redpanda).
- *Is a SHA-256 of the email enough?* It removes the clear text. For
  production use a keyed hash (HMAC), since a plain hash can be matched
  against known emails.
- *How does TiCDC authenticate to Redpanda?* SCRAM-SHA-256 over TLS, as the
  Kafka user `tidb-cdc` that `make byoc-up` creates. Its ACLs cover topics
  prefixed `aurora.ledger.`, `tidb.ledger.` and `bench.` (the benchmarks),
  consumer groups, and reading the pipeline log topic. The pipelines and the
  verifier use the same user in this demo; production gives each client its
  own ([FAQ.md, Secrets](FAQ.md#secrets)).

Do not run `cdc cli changefeed query` on a shared screen: in BYOC mode its
output includes the sink URI, which contains the SASL password.

## Act 5: Break it

The load from Act 3 is still running.

**Say:**
- "Production breaks things. Under load we stop and start the TiDB apply
  pipeline, restart the TiDB server while it is being written to, and stop and
  start the Aurora CDC reader."
- "Those are a pipeline being rescheduled or redeployed, a database restart,
  and the reader of the replication slot going away."
- "Then we stop the load and check every row again. Zero loss is something we
  prove."

**Run:**
1. Laptop: `make byoc-restart P=apply-tidb`. It stops the managed pipeline,
   waits for `STATE_STOPPED`, starts it and waits for `STATE_RUNNING`.
2. Host: `docker compose restart tidb`. The managed pipelines that write to
   TiDB retry; TiCDC reconnects.
3. Laptop: `make byoc-restart P=cdc-aurora`.
4. Host: `make load-stop`, then `make verify`.

To rehearse this act unattended, run `make bench-drill` on the laptop. It
starts load on the host (`DRILL_SECONDS`, default 240, at `LOAD_TPS`,
default 1000),
restarts `apply-tidb`, `cdc-aurora`, TiDB, `fanout-reporting` and
`msk-ingest`, then stops the load and runs `make verify`.

**Show:**
- The restart output: `apply-tidb running; it resumes from its committed
  position`.
- Optional, after step 1: run the TiDB latency query from Act 3 again. Rows
  committed while `apply-tidb` was stopped show the wait in `latency_ms`, then
  latency returns to normal.
- Optional, during step 3: the scoreboard's `slot ... bytes` grows while
  `cdc-aurora` is stopped and falls after it starts.
- The drain lines, then the verifier's table and `PASS`.

**Proof point:** `PASS` after the failures, with every row compared across
Aurora/MSK, TiDB and reporting.

**If asked:**
- *Why was nothing skipped while TiDB was down?* The batch failed, so it was
  not acknowledged; its partitions waited and retried. An apply pipeline never
  moves past a change it could not write.
- *Why no duplicates?* Some changes may be applied twice. The writes are
  upserts and deletes by primary key, applied in order per key, so applying a
  change twice ends in the same row.
- *Where does `cdc-aurora` resume?* From the replication slot's confirmed
  position. While it is stopped Aurora keeps the WAL since that position; see
  [ARCHITECTURE.md](ARCHITECTURE.md#replication-slot-and-wal-retention).
- *Is a stop the same as a crash?* No, a stop is graceful. Delivery is
  at-least-once either way. The self-managed walkthrough
  ([DEMO-SELF-MANAGED.md](DEMO-SELF-MANAGED.md)) kills pipelines with
  `kill -9`.
- *Can you take a broker down?* Not from here: on BYOC, Redpanda operates the
  brokers. The self-managed walkthrough stops one of three brokers under load.
- *Is it exactly-once?* Delivery is at-least-once on every hop. Per-key order
  plus idempotent writes make the target tables end in the state they would
  have if each change had been applied once, which the verifier checks. See
  [ARCHITECTURE.md](ARCHITECTURE.md#ordering-and-delivery-semantics).

## Act 6: Replay a downstream

**Say:**
- "Redpanda keeps the TiDB changefeed: 24 hours of it in this setup. We stop
  the reporting pipeline, rewind its consumer group to the start of every
  `tidb.ledger.*` topic, and start it again."
- "It re-applies everything, idempotently, and reporting ends up identical.
  A new downstream works the same way: point a new pipeline at the topics."

**Run:**
1. Laptop: `make byoc-replay`.
2. Host: `make verify`.

**Show:**
- `rewinding consumer group fanout-reporting to the start of every topic it
  reads`, then `replaying`.
- In the verifier's drain lines, the `fanout-reporting` lag: large right after
  the rewind, falling to 0. Then the table and `PASS`.

**Proof point:** reporting re-applied from the log and verified row by row.

**If asked:**
- *How far back can you replay?* As far as the topics retain. Here that is
  24 hours (`retention.ms=86400000`). In production, set retention or use
  Tiered Storage to cover the history you need to rebuild.
- *How fast is a replay?* The backfill measurement is in
  [BENCHMARKS.md](BENCHMARKS.md).
- *Does TiCDC or TiDB do anything?* No. The replay reads Redpanda only.

## Act 7: Existing MSK streams

**Say:**
- "Redpanda Connect reads the MSK topic that exists today, in place, with the
  client certificate MSK requires."
- "Same client, two attempts against Amazon MSK. Without a certificate it is
  refused at the TLS handshake. With it, it connects."
- "`msk-ingest` is just another managed pipeline with its own consumer group.
  Existing producers and consumers are not touched."

**Run:** Host: `make mtls-proof`.

**Show:**
- The client certificate subject `CN=tidb-cdc-connect`, issued by the demo's
  AWS Private CA.
- `1. connect WITHOUT a client certificate`, then `refused at the TLS
  handshake, before any Kafka request`.
- `2. connect WITH the client certificate`, then `TLS handshake accepted`: the
  probe topic does not exist, so the broker answers at the Kafka layer.
- `3. on BYOC, the managed msk-ingest pipeline uses the same certificate from
  the secrets store`.

**Proof point:** Amazon MSK refuses the client without the certificate and
accepts it with one; the verifier's `card_authorizations` line matched the MSK
records in TiDB and reporting in Acts 2 and 5.

**If asked:**
- *Where do the certificate and key live?* AWS Private CA issues the client
  certificate (90 days). It is stored with its key as the secrets
  `MSK_CLIENT_CERT_PEM` and `MSK_CLIENT_KEY_PEM`. MSK's broker certificates
  chain to public Amazon roots, so the pipeline verifies them with the system
  trust store.
- *What if an event is duplicated?* The insert is idempotent on `auth_id`.
- *What if an event cannot be read?* It is rejected with its partition and
  offset in the error, and that partition stops; it is never dropped.

## Act 8: Where it runs and who supports it

**Say:**
- "The data plane, brokers and pipelines, runs in this AWS account, and the
  streaming data stays here. Redpanda's control plane manages it from
  outside."
- "These are the same pipeline files that run self-managed, after a
  mechanical render: credentials become `${secrets.NAME}`, and connections to
  the Redpanda cluster get TLS and SASL."
- "Redpanda supports the BYOC cluster and the managed pipelines. PingCAP
  supports TiDB and TiCDC. The account owner owns MSK, Aurora and the network."

**Run:** open [FAQ.md](FAQ.md).

**Show:** the deployment options and the support split in FAQ.md. Optional:
`deploy/render-pipelines.sh`, whose header lists every rule of the render.

## Recovery: if something fails mid-demo

| Problem | Do this | Say |
|---|---|---|
| A laptop command says `run rpk cloud login` | `rpk cloud login`, then run the command again. | |
| `make ssh` hangs or says `connection reset` | Your public IP changed, or the laptop slept and the session died. Check the IP; if it changed, update `admin_cidr` in `terraform/terraform.tfvars` and `terraform -chdir=terraform apply` (with fresh AWS credentials). Restart `make tunnel` too. | |
| `make byoc-restart` stops at `not STATE_RUNNING` | `make byoc-status`; `make byoc-logs P=<pipeline>`. Start the pipeline from the Connect page in Redpanda Cloud if it stayed stopped. | "It resumes from its committed position whenever it starts." |
| The TiDB latency query returns old rows only | The load is not running: `make load` on the host. | |
| TiDB does not come back after the restart | Host: `docker compose ps tidb`, then `docker compose up -d tidb`. | "The pipelines are waiting, not skipping." |
| `make verify` says `did not drain` | `make load-stop`, then `make verify` again. | "The verifier waits for every hop to drain before comparing." |
| `make verify` FAILs right after `make byoc-replay` | The replay had not finished within the verifier's timeout. Run `make verify` again. | "The replay is still running; rows pass through older versions on the way to the current one." |
| `make verify` FAILs at any other time | `make byoc-logs P=apply-tidb` (and the other pipelines); look for `could not translate a batch` or `could not read the event`. Do not explain it away. | "A partition is waiting on an error, which is the design: it stops instead of skipping. Let me show you the error." |
| The TiCDC changefeed is not `normal` | Host: `docker compose --profile init run --rm ticdc-changefeed` resumes a stopped or failed changefeed. | |
| `make mtls-proof` says `the broker did not accept the client certificate` | See [TROUBLESHOOTING.md](TROUBLESHOOTING.md#credentials-and-access) (the certificate lasts 90 days). Move on to Act 8. | |
| Grafana does not load | `make tunnel` is still running? Host: `docker compose up -d grafana`. | |
| Anything that needs a full reset | `make byoc-up` takes 6 to 8 minutes plus the snapshot: too long mid-session. Finish on the numbers in [Numbers you can quote](#numbers-you-can-quote). | |

## Not in this walkthrough

These need the pipelines and brokers in Docker on the host, so they run in
self-managed mode only ([DEMO-SELF-MANAGED.md](DEMO-SELF-MANAGED.md)): the
scale act that adds 200 tables to Aurora with the pipeline count unchanged
(`make scale`), `kill -9` of pipelines, stopping a broker (`make chaos`), and
the unattended walkthrough with assertions (`make test`). In BYOC mode those
targets refuse with a pointer to this file. The BYOC counterpart of the
failure drill is `make bench-drill` (see Act 5).

## After the session

- Next session on the same stack: `make byoc-up` for a fresh start.
- Leaving the stack idle: a running `cdc-aurora` keeps confirming its
  replication slot, so Aurora does not pile up WAL. A stopped or deleted one
  does not: after `make byoc-delete`, also drop the slot
  (`SELECT pg_drop_replication_slot('tidbcdc_ingest');` in `make sql-aurora`
  on the host), or tear the stack down. `make byoc-up` recreates both.
- Teardown: `make aws-down`, then delete the BYOC cluster in Redpanda Cloud
  and remove its AWS resources. Steps are in
  [DEPLOY.md, Tear down](DEPLOY.md#7-tear-down) and costs in
  [DEPLOY.md, Costs](DEPLOY.md#costs).
