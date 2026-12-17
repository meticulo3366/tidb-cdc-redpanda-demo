# Demo script: TiDB CDC with Redpanda

A talk track for a 20 to 25 minute session with engineers who know TiDB and
TiCDC. Spend the time on what sits around TiDB: how data gets in, how it gets
out, and how you know nothing was lost.

`make demo` runs the acts below in order. It prints what to say, runs each
command, and checks each proof point; press Enter to advance. You can also
run the commands yourself, as listed under each act.

The story in one breath: a ledger application's operational database is
consolidated into TiDB, and TiDB feeds downstream systems. Every
hop is a declarative Redpanda Connect pipeline or a TiCDC changefeed, with
Redpanda as the durable, replayable log in the middle. We prove four things:
volume, zero loss, measured latency, and pipelines that grow with sources and
targets, not with tables.

## T-30: pre-call checklist

| When | Step | Done when |
|---|---|---|
| T-30 | Docker running with 16 GiB or more; license at `license/redpanda.license`. | `make up` does not stop at preflight. |
| T-30 | `make up` (or `make reset` if this stack has been used). | It prints `Ready.` and the URLs. |
| T-30 | `make test`. It runs every act unattended with assertions, including chaos, scale and replay, so it takes a while. | It ends with `PASS every proof point held.` and exit code 0. |
| After `make test` | Optional: `make reset`, so Act 6 starts from five tables. `make test` already added the 200 scale tables; without a reset, Act 6 reports them as existing and the proof still holds. Start earlier than T-30 if you plan this step. | `Ready.` again. |
| T-10 | Open Grafana at http://localhost:3000 (the TiDB CDC overview dashboard) and Redpanda Console at http://localhost:8080 (Topics). | Both load. |
| T-10 | Terminal 1 at the repository root for `make demo`. Terminal 2 at the repository root for `make scoreboard`. Large font, dark background. | |
| T-5 | Close heavy applications; plug in power. Have `docs/ARCHITECTURE.md` and `docs/AWS.md` open in a tab. | |

## Timing

| Act | Minutes | Wait to talk over |
|---|---|---|
| Opening: the story and the architecture diagram | 1 | |
| 1 The estate | 2 | verify, about 30 s |
| 2 Data into TiDB, continuously | 4 | |
| 3 Existing MSK streams with mutual TLS | 2 | |
| 4 Data out of TiDB | 3 | |
| 5 Break it | 4 | failures about 90 s, then drain and verify |
| 6 Pipelines scale with sources, not tables | 3 | factory, 400 topics, target DDL |
| 7 Re-apply a downstream from the log | 3 | replay, then verify |
| 8 Where it runs and who supports it | 2 | |
| Total | 24 | |

Keep Q&A for the end. If time is short, shorten Act 4 and skip the Grafana
tour in Act 2; do not skip Act 5.

## Act 1: The estate

**Run:** `make demo` (Act 1 runs the verifier), or `make verify`.

**Say:**
- "Aurora PostgreSQL holds the operational ledger: customers, accounts,
  transactions, double-entry ledger lines, risk scores. Synthetic data, 1.62
  million rows."
- "Existing applications already publish card authorizations to MSK with
  mutual TLS. TiDB is the hub; a reporting database sits downstream."
- "Four Redpanda Connect pipelines and one TiCDC changefeed move all of it.
  Redpanda is the durable log in the middle."
- "The initial snapshot has already landed. Before any load, we prove every
  row matches in every database."

**Audience sees:** the verifier's table: one line per table with counts for
Aurora, TiDB and reporting, two `match` columns (count and content), and a
`PASS` line with the number of rows read and fingerprinted.

**If asked:**
- *How does it compare without pulling the data out?* Each database computes
  the fingerprint itself in SQL: the sum of the first 60 bits of the md5 of
  every row's canonical text. The sum does not depend on row order, and every
  row and every source column goes into it.
- *What about the masked columns?* The verifier applies the same rule in SQL
  (sha256 of email, last four of tax ID) and compares the results, so it also
  proves the masking ran on every row.
- *How long did the snapshot take?* About 60 s for 1.62M rows on a laptop,
  about 25k rows/s.

## Act 2: Data into TiDB, continuously

**Run:**
- Terminal 1: `make load` (pgbench at `LOAD_TPS=1000`, plus MSK events).
- Terminal 2: `make scoreboard`.
- Console: Topics, `aurora.ledger.transactions`, open a message and show its
  key and headers.
- Grafana: the TiDB CDC overview dashboard.
- Optional, in `make sql-tidb`:

  ```sql
  SET time_zone = '+00:00';
  SELECT txn_id, amount, _src_lsn,
         UNIX_TIMESTAMP(_applied_at) * 1000 - _src_commit_ms AS latency_ms
  FROM transactions
  WHERE _src_commit_ms IS NOT NULL
  ORDER BY _applied_at DESC LIMIT 5;
  ```

**Say:**
- "Real OLTP traffic: card purchases with two ledger lines and a balance
  update, risk rescoring, and reversals, which are deletes."
- "One pipeline, `apply-tidb`, applies every table. Table name, operation and
  key columns travel as message headers, so it has no table list."
- "Every row carries its Aurora commit time and the time TiDB applied it. The
  latency on the scoreboard is computed from the rows, not estimated."

**Audience sees:**
- Scoreboard rows: `Aurora -> Redpanda` (rows/s and the slot backlog in
  bytes), `Aurora -> TiDB` (rows/s, p50, p95, p99, consumer lag).
- In Console: key `817026`-style primary keys; headers `table`, `op`,
  `pk_cols`, `src_lsn`, `src_commit_ms`; a JSON row as the value.
- Recent TiDB rows with their own `latency_ms`.
- In Grafana: the Throughput row (changes captured, rows into TiDB and
  reporting, MSK events), the Latency per hop row, and Backlog and health
  (consumer lag by pipeline, replication slot lag, TiCDC checkpoint lag,
  write and processing errors).

**If asked:**
- *Why do Grafana's latency numbers differ from the scoreboard's?* Grafana
  plots `cdc_hop_latency`, which each pipeline records when it processes a
  change, before the write. The scoreboard reads the rows after the write.
- *Why 12 partitions per topic?* Parallelism. All changes to a key go to one
  partition, and partitions are applied in parallel, so more partitions means
  more concurrent apply without breaking per-row order.
- *How do you write to TiDB?* Batches of up to 2,000 changes, compacted to the
  last change per key, then multi-row `INSERT ... ON DUPLICATE KEY UPDATE`
  and `DELETE ... IN (...)`, at most 1,000 rows per statement, sent as one
  multi-statement round trip per batch. Insert-heavy tables use a `NONCLUSTERED` key with
  `SHARD_ROW_ID_BITS` because Aurora's keys are sequential.
- *Snapshot rows have no latency?* Right. They have no source commit time, so
  the scoreboard leaves them out.
- *Same clock?* Here, yes: one host. Across hosts, latency also includes clock
  skew.

## Act 3: Existing MSK streams with mutual TLS

**Run:** `make mtls-proof`.

**Say:**
- "Redpanda Connect reads existing MSK topics in place, with the client
  certificates MSK requires."
- "Same client, two attempts. Without a certificate it is refused at the TLS
  handshake. With it, it connects."
- "The running `msk-ingest` pipeline uses the same certificate and writes
  `card_authorizations` into TiDB."

**Audience sees:**
- The client certificate's subject `CN=tidb-cdc-connect` (from
  `scripts/gen-certs.sh`) and issuer `CN=demo-private-ca`.
- `connect WITHOUT a client certificate`: `broker answered: bad certificate`,
  then `refused at the TLS handshake, before any Kafka request`.
- `connect WITH the client certificate`: the handshake is accepted; the broker
  answers at the Kafka layer because the probe topic does not exist.
- `msk-ingest` metrics with `input_connection_up`.
- The scoreboard's `MSK (mTLS) -> TiDB` row.

**If asked:**
- *Is that the real MSK behaviour?* The stand-in is Apache Kafka with
  `ssl.client.auth=required`, which is how MSK enforces TLS client
  authentication. On AWS the certificate comes from AWS Private CA; see
  [AWS.md, mTLS to Amazon MSK](AWS.md#mtls-to-amazon-msk).
- *What if an event is duplicated?* The insert is idempotent on `auth_id`.
- *What if an event cannot be read?* It is rejected with its partition and
  offset in the error, and that partition stops; it is never dropped. A
  dead-letter topic is the alternative if one bad producer must not hold up
  a partition.
- *What does the verifier check for MSK?* It reads every record on the MSK
  topic over mTLS, fingerprints every column the pipeline writes, and
  compares that with TiDB and reporting.

## Act 4: Data out of TiDB

**Run:**
- Console: Topics, `tidb.ledger.customers`, open a message (canal-json).
- `curl -s http://127.0.0.1:8300/api/v2/changefeeds` shows changefeed
  `ledger-to-redpanda` and its state.
- In `make sql-reporting`:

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

**Say:**
- "TiCDC streams every TiDB change to Redpanda as canal-json, one topic per
  table, partitioned by primary key with the index-value dispatcher."
- "One generic pipeline, `fanout-reporting`, lands all of it downstream. PII
  never arrives in clear text: email is hashed with SHA-256, the tax ID is
  reduced to its last four digits. Transactions gain a derived
  `amount_band`."
- "Each batch is one SQL statement, so it lands in one transaction."
- "Latency per hop and end to end, from the rows again."

**Audience sees:**
- canal-json with `type`, `pkNames`, `mysqlType`, `data` (values as strings)
  and `es`.
- Reporting `customers` with `email_sha256` and `tax_id_last4`, and no
  `email` or `tax_id` column.
- `transactions` with `amount_band`, `tidb_to_reporting_ms` and
  `end_to_end_ms`.
- Scoreboard rows `TiDB -> reporting` and `Aurora -> reporting (e2e)`, plus
  the TiCDC checkpoint lag.

**If asked:**
- *Why did you have to pre-create topics?* TiCDC v8.5.8 looks for the broker
  setting `message.max.bytes` before creating a topic, and Redpanda does not
  report it (tiflow issue 9186). The factory lists every topic and
  `redpanda-init` creates them first, with `max.message.bytes=4194304` to
  match the sink.
- *Why not read TiDB with Connect's `mysql_cdc`?* TiDB does not provide the
  MySQL binlog replication protocol that `mysql_cdc` reads. TiCDC is the
  change stream.
- *Do you use the `_tidb` extension?* `enable-tidb-extension=true` is on; the
  pipeline uses `es` for the commit time and drops watermark events.
- *Is a SHA-256 of the email enough?* It removes the clear text. For
  production use a keyed hash (HMAC), since a plain hash can be matched
  against known emails.

## Act 5: Break it

**Run:** `make chaos`. If no load is running it starts load for 240 s first.

**Say:**
- "Production breaks things. Under load we kill the TiDB apply pipeline in
  the middle of a batch, stop one of three Redpanda brokers, restart TiDB, and
  kill the Aurora CDC reader."
- "Each one is a real event: a pod eviction, a broker upgrade, a database
  failover, a node crash."
- "Then we stop the load and check every row again."

**Audience sees:**
- `1/4 kill -9 apply-tidb in the middle of a batch`, then the restart: it
  resumes from the last committed offset.
- `2/4 stop Redpanda broker redpanda-2 for 30s`: producers and consumers carry
  on with two brokers; it catches up from its peers.
- `3/4 restart the TiDB server`: `apply-tidb` retries and TiCDC reconnects.
- `4/4 kill -9 the Aurora CDC pipeline`: it restarts from the replication
  slot's confirmed position.
- The drain lines, then the verifier's table and `PASS`.
- In Grafana, keep the Platform row (Redpanda brokers up, under-replicated
  partitions) and Consumer lag by pipeline on screen while the failures run.

**If asked:**
- *Why did nothing get skipped when TiDB was down?* The batch failed, so it
  was not acknowledged; its partitions waited and retried. An apply pipeline
  never moves past a change it could not write.
- *Why no duplicates after the kill -9?* Some changes were applied twice. The
  writes are upserts and deletes by primary key, applied in order per key, so
  applying a change twice ends in the same row.
- *What if only part of a batch fails?* Each input batch is applied as one
  message, so it is acknowledged all or nothing: no offset commits until
  every statement for the batch succeeded, and a failed batch is retried
  whole. On the test laptop, `make chaos` then `make verify` passed with
  8,564,565 rows fingerprinted.
- *Do readers see anything odd during recovery?* While a pipeline replays from
  its last committed offset, a row can briefly show an older version until the
  replay passes it. The end state matches the source, and the verifier
  checks it. A version check on `_src_lsn`
  would remove that window; see
  [ARCHITECTURE.md](ARCHITECTURE.md#how-to-extend).
- *How long is the pause after a crash?* About 10 to 15 seconds for the
  consumer group to move partitions (`session_timeout` 10s,
  `rebalance_timeout` 15s).

## Act 6: Pipelines scale with sources, not tables

**Run:** `make scale TABLES=200`, then `SCALE_TABLES=200 make load` for about a
minute, `make load-stop`, `make verify`.

**Say:**
- "Pipelines here scale with sources and targets, not with tables. We add 200
  tables to Aurora."
- "The factory reads the catalog and regenerates the one CDC pipeline. Topics
  and target tables are created. The apply pipelines subscribe by topic
  pattern, so they need nothing. TiCDC picks up the new TiDB tables through
  its filter."
- "A per-table design would now have hundreds of consumers to deploy and
  watch. This one still has four pipelines."

**Audience sees:** `Captured tables: 205   topics: 412   pipelines: 4`, then
the verifier with one summary line for the 200 `evt_*` tables (`all match`)
and `PASS` over 206 tables (205 source tables plus `card_authorizations`).

**If asked:**
- *What does the generated pipeline look like?*
  `connect/generated/cdc-aurora.yaml`: the template plus a table list and a
  primary-key map from the catalog.
- *What about partitions?* Each new table adds two one-partition topics, so
  table count moves the partition count, and that is what sizes the
  cluster, not the pipeline count. See [AWS.md, Sizing](AWS.md#sizing).
- *How do you handle a table without a primary key?* The factory skips it with
  a warning; upserts need a key.

## Act 7: Re-apply a downstream from the log

**Run:** `make replay-reporting`. Watch the scoreboard's `TiDB -> reporting`
backlog rise and fall back to 0, then `make verify`.

**Say:**
- "Redpanda keeps the TiDB changefeed. We stop the reporting pipeline, rewind
  its consumer group to the start of every `tidb.ledger.*` topic, and start
  it again."
- "It re-applies everything, idempotently, and the reporting database ends up
  identical. The same works for a new downstream: point a new pipeline at the
  topics."

**Audience sees:** `fanout-reporting rewound to the start of every
tidb.ledger.* topic; it re-applies idempotently`, the lag spike and drain on
the scoreboard, then `PASS`.

**If asked:**
- *How far back can you replay?* As far as the topics retain. Locally that is
  24 hours (`retention.ms=86400000`). In production, set retention or use
  Tiered Storage to cover the history you need to rebuild.
- *How fast is a replay?* On the test laptop, a full replay of `apply-tidb`
  from offset 0, 2.94M changes, re-applied to TiDB in about 90 s (about 32k
  changes/s).
- *Does TiCDC have to do anything?* No. The replay reads Redpanda only;
  TiDB and TiCDC are not involved.

## Act 8: Where it runs and who supports it

**Run:** open [docs/AWS.md](AWS.md).

**Say:**
- "These pipeline files deploy as managed Redpanda Connect pipelines on a
  Redpanda BYOC or BYOVPC cluster, in the AWS account you choose, after a
  mechanical render: credentials become `${secrets.NAME}`, and connections
  to the Redpanda cluster get TLS and SASL."
- "The data plane, brokers and pipelines, runs in that account, and the
  streaming data stays there. Redpanda's control plane manages it from
  outside."
- "AWS.md covers deployment options, networking, mTLS to MSK, sizing and the
  support split."

**Audience sees:** the AWS architecture diagram and the "Who supports what"
table in AWS.md.

## Recovery: if something goes wrong mid-demo

| Problem | Do this | Say |
|---|---|---|
| `make demo` stops with `the stack is not running` | `make up` (safe to re-run). | "The pipelines were not up; bringing them up resumes from their offsets." |
| Scoreboard shows `-` for latency | No rows in the last 15 s (`SCOREBOARD_WINDOW`): start the load with `make load`. | |
| Latency in seconds, backlog growing | `make load-stop`, or restart load at the default `LOAD_TPS`. | "This laptop runs the databases, the load and the pipelines on shared CPU. Production sizing is separate." |
| A pipeline container has exited | `docker compose --profile pipelines up -d`. | "It resumes from its committed offsets, or for cdc-aurora from its slot." |
| `make verify` says `did not drain` | `make load-stop`, then `make verify` again. | "The verifier waits for every hop to drain before comparing." |
| `make verify` FAILs right after `make replay-reporting` | The verifier rechecks a difference until its 600 s timeout, so a FAIL means the replay had not finished by then. Wait until the scoreboard's `fanout-reporting` backlog is 0, then `make verify` again. | "The replay is still running; rows are passing through older versions on the way to the current one." |
| `make verify` FAILs at any other time | `make logs` and look for `could not translate a batch` or `could not read the event`; check the scoreboard backlog; re-run after drain. Do not explain it away. | "A partition is waiting on an error, which is the design: it stops instead of skipping. Let me show you the error." |
| A pipeline's consumer group makes no progress after repeated out-of-memory restarts | Stop the pipeline, `docker compose exec redpanda-0 rpk group delete <group>`, start it again; it replays from the earliest offset, idempotently. | "Replaying from the log is safe: every write is an idempotent upsert or delete." |
| TiCDC changefeed not `normal` | `curl -s http://127.0.0.1:8300/api/v2/changefeeds`; then `docker compose --profile init run --rm ticdc-changefeed` resumes a stopped or failed changefeed. | |
| `make mtls-proof` shows `connection refused` | MSK is not healthy yet: `docker compose ps msk`, wait for `healthy`. | |
| Console or Grafana does not load | `docker compose up -d console grafana`. | |
| Act 6 reports existing tables | It already ran on this stack. Continue: the verifier still covers every table. | |
| Port already in use at `make up` | Stop the process holding it; ports are listed in the README. | |

## Q&A

### Can it connect to MSK with mTLS client certificates?

Yes, and Act 3 shows it. `msk-ingest` uses the `redpanda` input with
`tls.root_cas` and `tls.client_certs`. Without a certificate the broker
refuses at the TLS handshake; with it, the pipeline consumes. In Redpanda
Cloud the client certificate and key are secrets, referenced as
`${secrets.MSK_CLIENT_CERT_PEM}` and `${secrets.MSK_CLIENT_KEY_PEM}`; MSK's
broker certificates verify against the system roots, so no CA file is
needed. On AWS
this needs a provisioned MSK cluster with TLS client authentication through
AWS Private CA, and a network path to the brokers on port 9094. Details:
[AWS.md, mTLS to Amazon MSK](AWS.md#mtls-to-amazon-msk).

### Which AWS account does it run in?

The one you choose. A Redpanda BYOC cluster runs its data plane, brokers and
Connect pipelines, in whichever AWS account it is deployed to: your account,
or a service provider's account when a provider hosts it for you. Streaming
data stays in that account. Redpanda's control plane manages the cluster from outside. With
BYOVPC, the account owner
also creates and owns the VPC, subnets and IAM roles. Self-managed Redpanda
Connect, on your own compute with an Enterprise license, is the option when a
managed data plane is not acceptable. See
[AWS.md, Deployment options](AWS.md#deployment-options).

### Who supports it in production?

Redpanda operates and supports the BYOC or BYOVPC cluster and the managed
Redpanda Connect pipelines on it (BYOVPC requires Redpanda Premium support).
The TiDB vendor, PingCAP, supports TiDB and TiCDC. The AWS account owner owns
MSK and its VPC and IAM.

R = responsible (does the work), A = accountable, C = consulted, I =
informed. Pipeline configuration belongs to whoever authors it; the table
shows the AWS account owner as the author.

| Area | Redpanda | TiDB vendor | AWS account owner |
|---|---|---|---|
| Redpanda cluster: brokers, Console, upgrades, monitoring, incidents | R, A | I | I |
| Managed Redpanda Connect pipelines: runtime, connectors, scaling | R, A | I | I |
| Pipeline configuration (`connect/*.yaml`) | C | C | R, A |
| TiDB, TiCDC, TiDB Cloud changefeeds | I | R, A | C |
| Amazon MSK, AWS Private CA, client certificates | C | I | R, A |
| Aurora and the reporting database | I | C | R, A |
| VPC, peering, routes, security groups, IAM | C | C | R, A |

Confirm the support scope for custom Bloblang in pipeline configuration with
your Redpanda team. Networking details and the items to validate before
production are in [AWS.md, Who supports what](AWS.md#who-supports-what),
[Networking](AWS.md#networking) and [Before production](AWS.md#before-production).

### What about existing MSK consumers?

They keep running. `msk-ingest` reads MSK directly with its own consumer
group (`tidb-card-authorizations`); existing producers and consumers are not
touched, and nothing has to move first. Moving other MSK consumers onto
Redpanda Connect later is optional and can be done one at a time.

### Is it exactly-once?

Be precise. Delivery is at-least-once on every hop. Changes to one key stay
on one partition, each partition is applied in order, and every write is an
idempotent upsert or delete by primary key. Together, the target tables end
in the state they would have if each change had been applied once, which the
verifier checks row by row. It is not exactly-once delivery: a change can be
applied more than once, and during a replay a row can briefly show an older
version. The limits are in ARCHITECTURE.md:
[Limitations](ARCHITECTURE.md#limitations) (primary-key updates) and
[TOAST sentinel](ARCHITECTURE.md#toast-sentinel).

### How do we size throughput?

Not from these numbers. The laptop runs every database, the load and the
pipelines on one shared CPU; at a 3,000 TPS target it was CPU-bound. Size
production on Redpanda BYOC throughput tiers and on pipeline compute units,
measured with your workload. One compute unit is 0.1 CPU and 400 MB. See
[AWS.md, Sizing](AWS.md#sizing).

### What happens on DDL changes?

- New table: create it in Aurora with a primary key, run `make factory` (it
  re-renders `cdc-aurora` and adds the table to the publication), create its
  topics and its TiDB and reporting tables, then restart `cdc-aurora`.
  `apply-tidb`, `fanout-reporting` and TiCDC pick it up by pattern.
  `make scale` is this sequence for generated tables.
- New column: add it to TiDB and reporting before the first change that
  carries it. The apply pipelines build column lists from each row, so they
  need no change. If a change arrives first, its batch is rejected and waits,
  then applies once the column exists.
- TiCDC DDL events are dropped by `fanout-reporting`, so reporting DDL is
  applied by hand. There is no automatic schema propagation in this demo.

### What about other sources?

Each one is one more source pipeline writing topics with the same key and
headers; the apply pipelines do not change. Redpanda Connect has CDC inputs
besides `postgres_cdc`: `mysql_cdc`, `mongodb_cdc`,
`microsoft_sql_server_cdc`, `oracledb_cdc`, `gcp_spanner_cdc` and
`aws_dynamodb_cdc` (DynamoDB Streams). None of them is part of this demo. A
warehouse without change data capture is a batch source: periodic queries or
an export to object storage, then load.

### How do large initial loads work?

Here, `postgres_cdc` snapshots the tables and then streams from its slot:
1.62M rows in about 60 s on a laptop. For multi-terabyte tables, a bulk path
into TiDB (`IMPORT INTO` or TiDB Lightning from a consistent export) is
usually faster. The pattern: create the replication slot first, take the
export, bulk-load TiDB, then stream from the slot. Changes that are already
in the export are re-applied as idempotent upserts, so the overlap is
harmless. Validate the slot handoff for your versions with your Redpanda and
TiDB teams.
