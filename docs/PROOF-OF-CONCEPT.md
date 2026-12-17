# Proof of concept: setup guide for the platform team and PingCAP

This guide is for the three teams that run a proof of concept (PoC) together:

- **Your data platform team** owns the AWS account, the network, Aurora
  PostgreSQL, any Amazon MSK clusters and the reporting database.
- **PingCAP** owns TiDB and its changefeed (TiCDC, or a TiDB Cloud
  changefeed).
- **Redpanda** owns the Redpanda BYOC cluster and the managed Redpanda
  Connect pipelines on it.

There are two ways to use this repository:

| Path | What it is | Where it runs | Guide |
|---|---|---|---|
| A. The reference demo | The whole pipeline, built from scratch with its own Aurora, MSK, TiDB and synthetic data, then benchmarked and verified | A sandbox AWS account, with its own BYOC cluster | [Path A](#path-a-the-reference-demo-in-a-sandbox-account) |
| B. Your own systems | The same pipelines and proofs, pointed at your Aurora tables, your TiDB and an existing MSK topic | Your AWS account, next to your databases, with a BYOC cluster used only by the PoC | [Path B](#path-b-your-own-aurora-tidb-and-msk) |

Path A shows the design working end to end in about two hours. Path B is the
PoC itself. In path B you build each piece by hand from the repository's
files, because the repository's own scripts build and reset a demo stack.

## Never point the demo's commands at real systems

The `make` targets and scripts below assume the demo stack. Several of them
delete data on whatever they are pointed at. Use them in path A only, and run
path A on its own BYOC cluster: path B keeps the demo's topic, group and
secret names, which these commands delete or overwrite.

| Command | What it does |
|---|---|
| `make byoc-up`, `deploy/byoc.sh up` | Every run starts fresh: it runs `deploy/reset-aws.sh`. It also deletes any managed pipeline named `cdc-aurora`, `apply-tidb`, `msk-ingest` or `fanout-reporting`, resets the password of a user named `tidb-cdc` and gives it all operations on every consumer group, and overwrites secrets with the demo's names. |
| `make reset`, `deploy/reset-aws.sh` | On Aurora: drops the replication slot and publication, runs `DROP SCHEMA public CASCADE`, and drops the `cdc_reader` role and everything it owns. On MSK: deletes the topic `payments.card-authorizations` and its consumer group. On the BYOC cluster: deletes the topics matching `^(aurora\|tidb)\.ledger\..*` and `^bench\..*`, and the groups `apply-tidb` and `fanout-reporting`. On the host: deletes every container volume. Then it runs `deploy/up-aws.sh`. |
| `deploy/up-aws.sh`, `deploy/push.sh`, `make aws-self-managed`, `make up` in AWS or BYOC mode | Create the demo tables and the `cdc_reader` role in Aurora's `public` schema and load 1.62M synthetic rows, then run `tools/factory.py`, create the MSK topic, apply the TiDB schema and create the changefeed. |
| `tools/factory.py`, `make factory`, `make scale` | Add every table with a primary key in Aurora's `public` schema to the publication, and overwrite `connect/generated/` and `config/generated/`. `make scale` also creates up to 200 tables in Aurora, with their topics and TiDB and reporting tables. |
| `make load`, `make byoc-verify`, `make bench`, `make bench-cdc`, `make bench-drill`, `make chaos`, `make test`, `make demo` | Run pgbench against Aurora, which inserts, updates and deletes rows in tables named `transactions`, `ledger_entries`, `accounts` and `risk_scores`. They also write synthetic events to the MSK topic. `make bench` also rewinds `apply-tidb` and runs the produce test. `make test` and `make demo` add the chaos and scale acts. |
| The `legacy-producer` pipeline | The demo's synthetic event generator. It writes a card event every 2 ms to the MSK topic, which in path B is your real topic. |
| `make byoc-replay`, `make bench-backfill` | Rewind the consumer group `apply-tidb` or `fanout-reporting` to the start of every topic it reads. |
| `make byoc-delete`, `make aws-down` | Delete the managed pipelines with the demo's names and drop the replication slot `tidbcdc_ingest` on Aurora. `aws-down` then destroys the demo stack, deleting the demo Aurora cluster with no final snapshot. Never import an existing resource into this Terraform state. |
| `make verify-negative` | Changes a balance in TiDB's `accounts` table outside the pipelines, then repairs it. |
| `make bench-produce` | Writes a million 1 KiB records (`RECORDS`) to `bench.produce`, at full speed by default (`RATE=-1`). |
| `make clean` | Deletes the container volumes and everything in `connect/generated/` and `config/generated/`. |

## Who does what

| Step | Your platform team | PingCAP | Redpanda |
|---|---|---|---|
| [0. Scope and success criteria](#0-agree-the-scope-and-the-success-criteria) | Picks the tables, the MSK topic and the peak rate | Confirms the TiDB side | Proposes the measures and tooling |
| [1. Cluster and network](#1-the-redpanda-byoc-cluster-and-the-network) | Runs the BYOC agent command in its own account; CIDR, peering, routes, security groups | Network path from TiCDC or TiDB Cloud | Creates the BYOC cluster in Redpanda Cloud |
| [2. Topics, users and ACLs](#2-topics-users-and-acls-on-the-cluster) | | User for the changefeed | Creates them |
| [3. Aurora](#3-aurora-prepare-change-capture) | Parameter group, CDC role, publication, slot monitoring | | Reviews the settings |
| [4. TiDB target](#4-tidb-target-tables-and-the-apply-user) | | Target tables, apply user, TiDB settings | Maps the types with PingCAP |
| [5. TiDB out](#5-tidb-out-the-changefeed-into-redpanda) | | Changefeed into Redpanda | Topics and user |
| [6. Fan-out to reporting](#6-fan-out-to-reporting) | Reporting tables and writer role | | The pipeline and its rules |
| [7. Capture and apply](#7-the-capture-and-apply-pipelines) | DSN values for the secrets; agrees the snapshot time | DSN for TiDB | Builds, renders and runs the pipelines |
| [8. Existing MSK stream](#8-an-existing-msk-stream) | Client certificate and MSK ACLs | | The pipeline |
| [9. Prove it](#9-prove-it-verifier-latency-and-failure-drill) | Approves load, verification and drill windows | Restarts or fails over TiDB in the drill | Adapts and runs the verifier and the drill |
| [10. Tear down](#10-tear-down) | Drops the slot, publication and CDC role; removes peering, routes and the MSK certificate | Removes the changefeed and the apply user | Deletes the pipelines and the cluster |

The steps are in build order. The changefeed (step 5) and the fan-out
(step 6) come before the capture pipeline (step 7), so that the initial
snapshot of Aurora flows through TiDB to the downstream target, as it does
in the demo.

## Path A: the reference demo in a sandbox account

1. Do the one-time setup in [SETUP.md](SETUP.md): tools, AWS credentials for
   a sandbox account, the SSH key, a Redpanda BYOC cluster in the same account
   and region (about 40 minutes), and `terraform/terraform.tfvars`.
2. Deploy, benchmark and verify, as in [DEPLOY.md](DEPLOY.md). Run the
   benchmarks right after `make byoc-up`, because they read the snapshot it
   loads:

   ```bash
   make aws-up        # VPC, Aurora, MSK, Private CA, EC2 host, peering (MSK takes 25-35 min)
   make byoc-up       # user, ACLs, fresh data, secrets and the four managed pipelines
   make bench         # snapshot, sustained CDC, re-apply and produce benchmarks, then verify
   make byoc-up       # fresh data again
   make byoc-verify   # 120 s of load, then every row checked in every database
   ```

3. Walk through it with [DEMO.md](DEMO.md). The results to compare against
   are in [BENCHMARKS.md](BENCHMARKS.md).
4. Tear it down with `make aws-down`, then delete the BYOC cluster in Redpanda
   Cloud and run the `rpk cloud byoc aws destroy` command it shows.

The demo stack costs about $42 a day at AWS list prices, plus roughly $20 to
$25 a day for the BYOC cluster's own AWS resources by estimate, plus
Redpanda's charges.

## Path B: your own Aurora, TiDB and MSK

**Names.** The guide keeps the names that let the repository's pipeline files
work with the fewest edits: topics `aurora.ledger.<table>` and
`tidb.ledger.<table>`, and consumer groups `apply-tidb` and
`fanout-reporting`. It uses its own names for the replication slot
(`poc_cdc_ingest`), the publication (`pglog_stream_poc_cdc_ingest`) and the
CDC role (`poc_cdc`). Choose your own names for the users and the pipelines
too.

**Your edited files.** Leave the repository's tracked files unchanged. Put
your adapted pipelines in `connect/generated/` (`cdc-aurora.yaml`,
`fanout-reporting.yaml`, `msk-ingest.yaml`, and `apply-tidb.yaml` if you
change it): `deploy/render-pipelines.sh` uses a file there in place of the
one in `connect/`. Put the verifier's catalog in `config/generated/`. Git
ignores both folders, and `make clean`, `make reset`, `deploy/reset-aws.sh`
and `tools/factory.py` delete or overwrite them, so keep your copies, and
your copies of `changefeed.toml` and `verify.py`, outside the checkout in
your own private version control. Copy them in just before you render or
verify. They hold your table names, masking rules and topics: never commit
them to a public repository.

### 0. Agree the scope and the success criteria

Write these down before anything is deployed:

- **The tables in scope.** Every captured table needs a primary key. Note
  each table's primary key columns in order.
- **No primary key updates.** Confirm that the tables in scope never update
  a primary key. An update that changes a key reaches TiDB as an upsert of
  the new key, and the old row stays in TiDB ([ARCHITECTURE.md](ARCHITECTURE.md),
  "Limitations").
- **Three pipelines that matter:**
  - your busiest Aurora source into TiDB;
  - one downstream target fed from TiDB, with its masking rules;
  - one existing MSK topic read in place.
- **The peak rate** in row changes per second, and the latency target.
  Redpanda proposes p99 under one second from Aurora commit to TiDB at that
  peak. On the smallest BYOC tier we measured p99 618 ms at 7,062 row changes
  per second, the most the demo's 2-vCPU Aurora writer could commit
  ([BENCHMARKS.md](BENCHMARKS.md)). Size the BYOC tier for your peak with
  Redpanda.
- **How far back a replay must reach.** Topics keep data for as long as
  their retention allows: 24 hours in the demo, longer with Tiered Storage.
  Rebuilding a target from the log needs retention that covers its history.
- **Windows for verification and the drill.** The verifier compares once
  row counts stop changing, so it needs a pause in writes to the tables in
  scope and to the MSK topic, or PoC-owned tables and topics. The failure
  drill restarts TiDB, so it needs a TiDB cluster used only by the PoC or an
  approved window.

The proposed success criteria:

| Criterion | How it is shown |
|---|---|
| Zero rows lost, duplicated or altered | The verifier's PASS on every table in scope, after the failure drill |
| p99 commit-to-TiDB latency under 1 s at the agreed peak | Per-row latency from `_src_commit_ms` and `_applied_at` |
| PII masked in flight | No clear-text column of the masked kind in the downstream target |
| A target re-applied from the log on demand | A consumer group rewound to the start of what the topics retain, then the verifier's PASS |
| An existing MSK topic read in place | Events land in TiDB, with no change to the producers or the existing consumers |
| A new, empty table added by configuration, not code | Its topics and its TiDB and reporting tables created; the DBA adds it to the publication; it is added to the capture pipeline's table list and primary key map; the pipeline is re-rendered, updated and restarted; then load and the verifier's PASS. The repository has shown this only in self-managed mode, with empty tables. |

### 1. The Redpanda BYOC cluster and the network

**Create the cluster**, as in [SETUP.md](SETUP.md), "Create the BYOC
cluster":

- Redpanda creates a BYOC cluster in Redpanda Cloud, on AWS, in the region
  that holds Aurora, TiDB and MSK, with private connectivity.
- Choose its CIDR with your network team first. It must be RFC 1918, between
  /16 and /20, and overlap none of the VPCs it will peer with. It cannot be
  changed later. If policy requires your team to build the VPC, use BYOVPC
  instead ([FAQ.md](FAQ.md)).
- Your platform team then runs the agent command in its own account, with
  its own credentials and a role that has the IAM permissions Redpanda
  documents for BYOC on AWS. No AWS credentials pass to Redpanda.

  ```bash
  rpk cloud login
  rpk cloud byoc aws apply --redpanda-id=<cluster-id>
  ```

**Connect the networks** (your platform team):

- Your VPCs must be in 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 or
  100.64.0.0/10, the ranges the cluster's security groups accept by default.
  A VPC the pipelines reach in 172.20.0.0/16, the cluster's internal service
  range, needs egress allowlist entries ([FAQ.md](FAQ.md)).
- Peer the Redpanda VPC with the VPC or VPCs that hold Aurora, MSK, TiDB,
  TiCDC and the reporting database, or attach them all to a Transit Gateway.
  The repository's Terraform (`terraform/byoc.tf`) accepts the peering
  automatically, which only works when both VPCs are in one account and
  region. For another account, accept the peering there or use Transit
  Gateway; the repository has no code for that.
- Add a route to your VPC's CIDR in every Redpanda route table tagged
  `Name=network-<network-id>`, including the one the broker subnets use. The
  network ID is on the cluster's network page in Redpanda Cloud. In the demo
  the brokers' subnets used the VPC's main route table. Without a route
  there, the brokers' replies went out by the internet gateway, and clients
  in the demo VPC (TiCDC, rpk, the verifier) timed out reaching the brokers.
- Add a route to the Redpanda CIDR in every route table your Aurora, MSK,
  TiDB, TiCDC and reporting database subnets use.
- Allow the Redpanda CIDR into your security groups: Aurora on 5432, MSK on
  9094 (TLS client certificates) or 9098 (IAM), self-managed TiDB on 4000,
  and the reporting database on its port.
- Let TiCDC reach the brokers on the seed address and the advertised broker
  port shown in the cluster's details (30092 on the cluster the demo was
  verified on).
- Give the operators a path to the cluster's Data Plane API on 443. Its URL
  is in the cluster's details in Redpanda Cloud. The demo reached it through
  an SSH tunnel to its host.

Check routes and reachability with the commands in
[TROUBLESHOOTING.md](TROUBLESHOOTING.md) before going on.

### 2. Topics, users and ACLs on the cluster

The brokers are private. Run `rpk` from a host on a network peered with the
cluster, with a profile from `rpk cloud cluster select` (TLS on) and the
operator user below. Create the operator user and its ACLs first, in the
Redpanda Cloud console.

**Topics** (Redpanda). Create every topic before the changefeed and the
capture pipeline start: TiCDC cannot create topics on Redpanda, and a missing
topic lets the capture pipeline deliver a later batch ahead of a failed one.
For each table in scope, and for the MSK pipeline's TiDB target table if the
changefeed captures it:

```bash
rpk topic create aurora.ledger.<table> tidb.ledger.<table> -p 12 -r 3 \
  -c max.message.bytes=4194304 -c cleanup.policy=delete -c retention.ms=<replay window in ms>
rpk topic create tidb.ledger._default -p 1 -r 3 \
  -c max.message.bytes=4194304 -c cleanup.policy=delete -c retention.ms=<replay window in ms>
```

The MSK target table needs only its `tidb.ledger.<table>` topic. The
changefeed's `max-message-bytes` must equal the topics' `max.message.bytes`.
To use other topic names, change them together in the capture pipeline's
output topic (`connect/templates/cdc-aurora.yaml.tmpl`), the apply pipeline's
topic pattern (`connect/apply-tidb.yaml`), the fan-out pipeline's topic
pattern (`connect/fanout-reporting.yaml`), the changefeed's dispatcher
(`config/ticdc/changefeed.toml`) and the ACL prefixes below.

**Users and ACLs** (Redpanda, with PingCAP for the changefeed's user).
Create one SCRAM-SHA-256 user per client, in the Redpanda Cloud console or
with the Data Plane API (`POST /v1/users`, `POST /v1/acls`, as
`deploy/byoc.sh` does):

| User for | Needs |
|---|---|
| The capture pipeline | Write and describe on topics prefixed `aurora.ledger.`; idempotent write and describe on the cluster |
| The apply pipeline | Read and describe on `aurora.ledger.`; its consumer group |
| The changefeed | The demo ran with all operations on topics prefixed `tidb.ledger.`, plus describe and describe-configs on the cluster: TiCDC reads the broker setting `message.max.bytes`, and each topic's `max.message.bytes` under its topic rights. Confirm the minimum with PingCAP before narrowing it. |
| The fan-out pipeline | Read and describe on `tidb.ledger.`; its consumer group |
| Operators and the verifier | Create, describe, describe-configs and read on `aurora.ledger.` and `tidb.ledger.` (a rewind commits offsets, which needs read on the topics); describe and read on the PoC's consumer groups (lag for the verifier, a rewind for a re-apply); read and describe on `__redpanda.connect.logs`; for throughput tests, create, write and describe on `bench.` |

The MSK pipeline needs no user on this cluster: it reads MSK and writes
TiDB. The demo shares one user, `tidb-cdc`, with rights on every consumer
group (`deploy/byoc.sh`). That suits a demo cluster, not a shared one.

### 3. Aurora: prepare change capture

All of this is done by your DBA, by hand. Do not run `sql/aurora/`,
`deploy/up-aws.sh` or `tools/factory.py` against your database.

1. In the Aurora cluster parameter group, set `rds.logical_replication = 1`.
   It is a static parameter, so plan a reboot of the writer. Check that
   `max_replication_slots` and `max_wal_senders` leave room for one more slot
   and sender; the demo sets both to 20. Afterwards, `SHOW
   rds.logical_replication;` returns `on`.
2. Create the CDC role and the publication:

   ```sql
   -- A login role for the capture pipeline. On Aurora, rds_replication stands in for REPLICATION.
   CREATE ROLE poc_cdc WITH LOGIN PASSWORD '<password>';
   GRANT rds_replication TO poc_cdc;
   GRANT USAGE ON SCHEMA <schema> TO poc_cdc;
   GRANT SELECT ON <schema>.<table_1>, <schema>.<table_2> TO poc_cdc;

   -- As the role that owns the tables: on Aurora the master user is not a superuser.
   -- That role also needs CREATE on the database:
   --   GRANT CREATE ON DATABASE <database> TO <owner>;  (revoke it afterwards)
   -- The name must be pglog_stream_<slot name>.
   CREATE PUBLICATION pglog_stream_poc_cdc_ingest FOR TABLE <schema>.<table_1>, <schema>.<table_2>;
   ```

   PostgreSQL grants `USAGE` to `PUBLIC` only on the `public` schema, so the
   `GRANT USAGE` line is needed for any other schema. If `CONNECT` on the
   database has been revoked from `PUBLIC`, also run
   `GRANT CONNECT ON DATABASE <database> TO poc_cdc;`.
3. Never add a table without a primary key to the publication: PostgreSQL
   then refuses the application's `UPDATE` and `DELETE` on it.
4. The capture pipeline creates the replication slot `poc_cdc_ingest` itself
   (step 7), after its first snapshot is acknowledged. While the pipeline is
   stopped, the slot keeps WAL on Aurora. Alarm on it with the
   `pg_replication_slots` query in [TROUBLESHOOTING.md](TROUBLESHOOTING.md).
5. The DSN for the secrets store, pointing at the writer endpoint:
   `postgres://poc_cdc:<password>@<writer endpoint>:5432/<database>?sslmode=require`.
   URL-encode the password if it is not alphanumeric; the demo generates
   alphanumeric passwords. `sslmode=require` encrypts but does not verify
   Aurora's certificate. If you need `verify-full` with the RDS CA bundle,
   settle with Redpanda how the managed pipeline receives the bundle; the
   demo has no pattern for it.

### 4. TiDB: target tables and the apply user

PingCAP creates these in your TiDB.

- **Map the types first**, with Redpanda. Aurora values arrive as JSON:
  numeric values as strings, timestamps as RFC 3339 strings in UTC, `jsonb`
  as JSON text ([ARCHITECTURE.md](ARCHITECTURE.md)). TiDB's `TIMESTAMP` stops
  at 2038-01-19, so use `DATETIME(6)` for business timestamps that can fall
  outside 1970 to 2038. A value TiDB refuses rejects its whole batch and
  stops that partition.
- **A target table for each source table**, with the same name, in one TiDB
  database, with every source column and the same primary key, plus three
  bookkeeping columns, as in `sql/tidb/01-schema.sql`:

  ```sql
  _src_lsn       VARCHAR(32)  NULL,
  _src_commit_ms BIGINT       NULL,
  _applied_at    TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
  ```

  The apply pipeline writes `_src_lsn` and `_src_commit_ms` on every row;
  `_applied_at` gives the latency. Leave the tables empty until step 7.
  Sequential keys on insert-heavy tables can be spread with a
  `NONCLUSTERED` primary key and `SHARD_ROW_ID_BITS`, as the demo's schema
  does; PingCAP advises on hotspots.
- **The database name sets the topic names.** The changefeed writes to
  `tidb.{schema}.{table}`, where `{schema}` is the TiDB database. The
  simplest PoC puts its target tables in a database named `ledger`. With any
  other name, use `tidb.<database>.` in the topic names, the default topic,
  the ACL prefixes and the fan-out pipeline's topic pattern, and
  `<database>.<table>` in the changefeed's filter and matcher (step 5).
- **An apply user** with `SELECT`, `INSERT`, `UPDATE` and `DELETE` on that
  database.
- **A transaction size limit that fits the batches.** The demo sets
  `txn-total-size-limit` to 1 GiB (`config/tidb/tidb.toml`). On TiDB Cloud,
  ask PingCAP what applies.

The apply DSN needs these driver parameters, because each batch is sent as
one multi-statement request:

```text
<user>:<password>@tcp(<tidb host>:4000)/<database>?interpolateParams=true&multiStatements=true&time_zone=%27%2B00%3A00%27&maxAllowedPacket=67108864
```

Add `&tls=true` when TiDB's certificate chains to a public root, or
`&tls=skip-verify` to encrypt without verifying, as `sslmode=require` does
for Aurora. For TiDB Cloud, PingCAP confirms which certificate its endpoint
presents. The demo's TiDB ran without TLS on a private host. Avoid `/` in
the password.

### 5. TiDB out: the changefeed into Redpanda

PingCAP sets this up, while the TiDB target tables are still empty. The
repository validates self-managed TiCDC v8.5.8.

1. Copy `config/ticdc/changefeed.toml`. Change the filter rule and the
   dispatcher matcher from `ledger.*` to the exact tables, for example
   `['ledger.<table_1>', 'ledger.<table_2>']`, and add the MSK target table
   if the downstream target should receive it. Every table the filter
   matches needs its `tidb.ledger.<table>` topic from step 2 before the
   changefeed starts. Keep `topic = "tidb.{schema}.{table}"` and
   `partition = "index-value"`, so each row's changes stay in order on one
   partition.
2. Create the changefeed with a sink URI like the demo's
   (`deploy/docker-compose.byoc.yml`), on one line:

   ```text
   kafka://<seed broker host:port>/tidb.ledger._default?protocol=canal-json&enable-tidb-extension=true&kafka-version=3.7.0&partition-num=1&replication-factor=3&max-message-bytes=4194304&required-acks=-1&compression=lz4&enable-tls=true&sasl-mechanism=SCRAM-SHA-256&sasl-user=<user>&sasl-password=<password>
   ```

   ```bash
   cdc cli changefeed create --server=<ticdc address> --changefeed-id=<id> \
     --sink-uri='<sink URI>' --config=changefeed.toml
   ```

   URL-encode the password if it is not alphanumeric. The URI holds it in
   plain text, and `cdc cli changefeed query` prints it.
3. Run the TiCDC server with `--tz=UTC`, and pin the reporting writer role
   to UTC (step 6): TiCDC renders timestamps without an offset, in its
   `--tz`.
4. Because the changefeed starts before the capture pipeline, Aurora's
   snapshot reaches the downstream target through it. Rows that were in TiDB
   before the changefeed started would need a separate initial load into the
   downstream target; the repository has no step for that.
5. Monitor the changefeed's checkpoint (`/api/v2/changefeeds/<id>/status` on
   the TiCDC API) as well as consumer lag: a stalled changefeed shows zero
   lag.

For a TiDB Cloud Dedicated changefeed, set the equivalent options in its
changefeed settings: Kafka sink, TLS, SCRAM user, canal-json with the TiDB
extension, a topic per table and partitioning by primary key. PingCAP also
confirms which time zone it renders timestamps in, and the writer role is
set to that zone. That path is not yet validated with Redpanda BYOC,
including whether it accepts pre-created topics and how it reaches the
cluster. See [Open items](#open-items-to-validate-first).

### 6. Fan-out to reporting

Your platform team creates the target tables; Redpanda adapts a copy of
`connect/fanout-reporting.yaml` in `connect/generated/`.

- **The target tables** need the same primary key as in TiDB: the pipeline
  upserts with `ON CONFLICT` on exactly those columns. They need every TiDB
  column except `_applied_at` and the columns your masking rules replace,
  plus the columns those rules add, plus `_tidb_applied_at timestamptz` and
  `_tidb_commit_ms bigint`, which the pipeline always writes. Add
  `_reported_at` with the trigger in `sql/reporting/01-schema.sql` if you
  want per-row latency.
- **The writer role** needs `USAGE` on the target schema and DML on those
  tables, with `timezone = 'UTC'` set on the role. Create the tables and the
  role by hand: the demo's `sql/reporting/` scripts initialise an empty
  database only. Its DSN:
  `postgres://<writer>:<password>@<host>:<port>/<database>?sslmode=require`,
  not the demo's `sslmode=disable`.
- **In the pipeline:**
  - the topic pattern, if you renamed the topics;
  - the masking and derived-column rules, which in the demo apply to tables
    named `customers` and `transactions`;
  - the target schema, written as `ledger.` in its SQL builder.
- **Check the types.** Column types outside the pipeline's cast map are
  written as text. Write a test in a git-ignored subfolder, such as
  `connect/generated/tests/fanout-poc_test.yaml`, with
  `target_processors: '../fanout-reporting.yaml#/pipeline/processors'` (your
  copy in `connect/generated/`) and messages shaped like yours but filled
  with synthetic values. Run it with the Makefile's `test-pipelines` command,
  pointed at `/connect/generated/tests/...`. A subfolder keeps it out of the
  render and the lint. Never use real rows: before masking they carry PII.
  Never commit the test.

Create the pipeline in step 7, with the others.

### 7. The capture and apply pipelines

Redpanda builds these from the repository on a laptop. Nothing here contacts
your systems until the pipelines start.

1. **Make the capture pipeline for your tables.** Copy
   `connect/templates/cdc-aurora.yaml.tmpl` to
   `connect/generated/cdc-aurora.yaml`, then:
   - replace the `@@TABLES_YAML@@` line with your tables, one per line as
     `      - <table>` (six spaces);
   - replace `@@PK_MAP@@` with a JSON map of each table to its primary key
     columns in order, for example `{"accounts":["account_id"]}`;
   - replace `@@TABLE_COUNT@@` and `@@GENERATED_AT@@` with any value;
   - replace `${CDC_SLOT:tidbcdc_ingest}` with `poc_cdc_ingest`, so that no
     later render can fall back to the demo's slot name;
   - change `schema: public` if your tables are in another schema.

   CI does the same for one table with `sed` (`.github/workflows/ci.yml`).
2. **Render for Redpanda Cloud.** This is awk only and contacts nothing:

   ```bash
   deploy/render-pipelines.sh
   ```

   It writes one file per pipeline into `deploy/rendered/` and lists the
   secrets they need in `deploy/rendered/secrets-required.txt`. Connection
   values become `${secrets.NAME}`, and TLS and SCRAM are added to every
   block that talks to the cluster. Create only `cdc-aurora`, `apply-tidb`,
   `fanout-reporting` and, in step 8, `msk-ingest`. Never create
   `legacy-producer`.
3. **Create the secrets** in the cluster's secrets store, with the Redpanda
   Connect scope: in the Redpanda Cloud console, or with the Data Plane API
   and the value read from a file, as `deploy/byoc.sh` does (`POST
   /v1/secrets` with `id`, `scopes: ["SCOPE_REDPANDA_CONNECT"]` and the value
   base64-encoded in `secret_data`). Never pass a DSN, password or key on a
   command line, where shell history and the process list keep it.

   | Secret | Used by |
   |---|---|
   | `AURORA_DSN` | The capture pipeline |
   | `TIDB_DSN` | The apply pipeline and the MSK pipeline |
   | `RP_USER_CDC_AURORA`, `RP_PASSWORD_CDC_AURORA` | The capture pipeline's user |
   | `RP_USER_APPLY_TIDB`, `RP_PASSWORD_APPLY_TIDB` | The apply pipeline's user |
   | `REPORTING_DSN`, `RP_USER_FANOUT_REPORTING`, `RP_PASSWORD_FANOUT_REPORTING` | The fan-out pipeline |
   | `MSK_BROKERS`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM`, and `MSK_CA_PEM` if needed | The MSK pipeline (step 8) |

   A changed secret takes effect when the pipeline restarts.
4. **Create the pipelines** in the Redpanda Cloud console (Connect: paste the
   rendered YAML and set the resources) or with the Data Plane API, as
   `deploy/byoc.sh` does: `POST /v1/redpanda-connect/pipelines` with
   `display_name`, `description`, `config_yaml`, `resources` and `tags`.
   Start with 1 CPU for capture and 2 each for apply and fan-out, and size
   them from what you measure. Create them in this order, once the topics,
   the TiDB and reporting tables and the changefeed exist:
   1. `fanout-reporting`;
   2. `apply-tidb`;
   3. `cdc-aurora`, at the time agreed with your DBA.
5. **The snapshot.** On its first start the capture pipeline reads every row
   of every listed table from the writer: 20,000 rows per batch, four tables
   at a time. Do not restart it until the snapshot is done. A restart runs
   the snapshot again, and rows deleted on Aurora between the two passes stay
   in TiDB. If that happens:
   1. Stop the pipelines and drop the slot.
   2. Delete the `aurora.ledger.<table>` topics and the `apply-tidb`
      consumer group, and create the topics again as in step 2. The first
      pass is still in those topics, with no deletes for the rows removed
      since, so a later re-apply would bring them back.
   3. Empty the PoC's TiDB target tables with `DELETE`, not `TRUNCATE`, so
      the changefeed carries the deletes to reporting and its topics. Check
      that the reporting target tables are empty. Never touch a source table.
   4. Start again from step 7.4.
6. **Watch them.** A new pipeline can show an error state for a few seconds
   while it is scheduled. Its logs are in the cluster topic
   `__redpanda.connect.logs`.

How the pipelines keep order and stay idempotent (one key, one partition, one
batch in flight, upserts by primary key) is in
[ARCHITECTURE.md](ARCHITECTURE.md).

### 8. An existing MSK stream

Your platform team issues the client identity; Redpanda adapts a copy of
`connect/msk-ingest.yaml` in `connect/generated/`.

- **Mutual TLS**, the path this repository validates. The MSK cluster must be
  provisioned (not Serverless), with TLS client authentication trusting an AWS
  Private CA. Issue a client certificate from that CA with the
  `EndEntityClientAuthCertificate/V1` template. If MSK ACLs are on, grant its
  principal read on the topic and on the PoC's consumer group. Put the TLS
  bootstrap brokers (port 9094), the certificate with its chain, and the key
  in the secrets `MSK_BROKERS`, `MSK_CLIENT_CERT_PEM` and
  `MSK_CLIENT_KEY_PEM`. If your brokers' certificates do not chain to the
  public Amazon roots, render with `RENDER_MSK_ROOT_CAS=secret` and add
  `MSK_CA_PEM`.
- **IAM authentication**: [FAQ.md](FAQ.md) has the configuration (port
  9098). Whether managed pipelines can use role-based credentials is still to
  be confirmed.
- **In the pipeline:**
  - the topic, and a new consumer group that nothing else uses
    (`RENDER_SET_MSK_TOPIC` and `RENDER_SET_MSK_GROUP`, or edit them). Never
    reuse an existing application's group: the pipeline would take some of
    its partitions and commit offsets for them, and that application would
    skip those messages;
  - the mapping, which in the demo expects card-authorization events;
  - the insert into your TiDB target table.
- **The first run** starts from the earliest offset the topic retains, so it
  loads the topic's whole retained history into TiDB. Agree that with your
  platform team.

The producers and the existing consumers on the topic do not change.

### 9. Prove it: verifier, latency and failure drill

The proofs in [VERIFICATION.md](VERIFICATION.md) and
[BENCHMARKS.md](BENCHMARKS.md) are wired to the demo's names. For your tables,
Redpanda adapts a copy of `tools/verify.py`, runs it from a host that reaches
Aurora, TiDB, MSK and the cluster, and agrees the windows with your teams.

- **The verifier** counts and fingerprints every row and column in each
  database and compares them. To point it at your tables:
  - Write `config/generated/catalog.json` by hand with only the tables in
    scope: `{"tables": {"<table>": ["<pk column>"]}, "scale_tables": []}`.
    Every table in it must exist in Aurora, TiDB and reporting; leave out of
    the reporting comparison any table that is not fanned out.
  - Replace `card_authorizations`, which it always compares in TiDB and
    reporting, with your MSK target table.
  - Change its schema names: `public` in Aurora, `ledger` in TiDB and in
    reporting.
  - Set `DEMO_ROOT` to the checkout, and the connections in
    `AURORA_ADMIN_DSN`, `REPORTING_ADMIN_DSN`, `TIDB_HOST`, `MSK_BROKERS`,
    `REDPANDA_BROKERS`, `REDPANDA_SASL_USER`, `REDPANDA_SASL_PASSWORD`,
    `TICDC_URL` and `CHANGEFEED_ID`, using read-only users. Its TiDB
    connection needs your user, password and TLS settings: it connects as
    `root` without a password in the demo. It reads the MSK certificate from
    `certs/generated/`.
  - Replace its masking rules and the demo's derived-column check with yours.
  - Set the MSK topic, its fields, its authentication and the consumer
    groups.
  - Check that it can reach the changefeed's checkpoint: when `TICDC_URL`
    does not answer, it treats the changefeed as caught up. For TiDB Cloud,
    PingCAP supplies the source.
  - Check that every column type renders the same in both databases: only
    timestamps are normalised. It normalises TiDB timestamps with
    `unix_timestamp()`, which returns 0 before 1970; for `DATETIME` columns,
    compare `TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', <column>)`
    instead.
  - Set `REDPANDA_CA_LOCATION` if the host's CA bundle is not at
    `/etc/ssl/certs/ca-certificates.crt`.

  It scans whole tables, so run it at an agreed time. It finishes only once
  row counts stop changing, so run it after the load stops. Its MSK check
  reads every record still on the topic and compares them with every row in
  TiDB: pause the producers during verification, or compare a bounded offset
  range. Records the topic no longer retains show up as extra rows in TiDB.
- **Latency** is read from each row: Aurora's commit time in
  `_src_commit_ms` against `_applied_at` in TiDB, then TiDB's commit against
  `_reported_at` downstream. Keep the systems' clocks on a common time
  source before quoting cross-system figures. The queries in
  `scripts/bench.sh` name the demo's tables; replace them.
- **Load** comes from you. Never run the demo's `load/*.sql` against your
  Aurora: they update and delete rows in tables with the demo's names. Use
  load you approve on PoC-owned tables, or measure your own traffic over a
  chosen window.
- **The failure drill** stops and starts each managed pipeline under load
  through the Data Plane API (`PUT /v1/redpanda-connect/pipelines/<id>/stop`,
  then `/start`). PingCAP restarts or fails over a TiDB server, on a TiDB
  cluster used only by the PoC or in a window your platform team approves.
  Then the verifier runs. The demo's version is `deploy/bench.sh drill`.
- **Throughput tests** with `bench.sh produce` belong on a cluster used only
  by the PoC, at a fixed rate.

### 10. Tear down

In this order:

1. Stop and delete the managed pipelines.
2. When the slot shows inactive in `pg_replication_slots`, drop the slot, the
   publication and the CDC role. Drop no table and no schema.

   ```sql
   -- As the role that owns the tables and the publication (step 3):
   DROP PUBLICATION pglog_stream_poc_cdc_ingest;

   -- As the master user, which created poc_cdc:
   SELECT pg_drop_replication_slot('poc_cdc_ingest');
   GRANT poc_cdc TO CURRENT_USER;
   DROP OWNED BY poc_cdc;  -- poc_cdc owns no objects: this only revokes its privileges, CONNECT included
   DROP ROLE poc_cdc;
   ```

   Revoke the temporary `CREATE` on the database from the owning role, if
   step 3 granted it.

   Decide with your DBA whether to set `rds.logical_replication` back to 0,
   which needs another writer reboot.
3. Remove the changefeed (`cdc cli changefeed remove`).
4. Remove the PoC's credentials and leftovers: the TiDB apply user, the
   reporting writer role, the verifier's read-only users on Aurora, TiDB and
   reporting, and the MSK client certificate (revoke it in AWS Private CA),
   its MSK ACLs and the PoC's consumer group on MSK.
5. Remove the peering or Transit Gateway attachments, and every route and
   security-group rule you added.
6. Delete the BYOC cluster in Redpanda Cloud, then run
   `rpk cloud byoc aws destroy --redpanda-id=<cluster-id>`.

## Open items to validate first

| Item | Why it matters | Owner |
|---|---|---|
| A TiDB Cloud changefeed into Redpanda BYOC | Whether it accepts pre-created topics and offers canal-json with the TiDB extension and per-key partitioning | PingCAP |
| TiDB Cloud networking to the cluster | Peering and Private Connect are not yet validated with BYOC | PingCAP and Redpanda |
| MSK IAM authentication from managed pipelines | Only client certificates are validated here | Redpanda |
| Verifying Aurora's certificate from a managed pipeline | The demo uses `sslmode=require`, which does not verify | Redpanda |
| TLS from a managed pipeline to TiDB Cloud | Whether it verifies with `tls=true`; the demo has no pattern for a private CA | PingCAP and Redpanda |
| The changefeed user's minimum rights on the cluster | The demo's shared user is broader than needed | PingCAP and Redpanda |
| Loading rows already in TiDB into the downstream target | The changefeed carries changes from its start | PingCAP |
| Existing rows of a table added after the slot exists | Whether the capture pipeline snapshots them; shown only with empty tables | Redpanda |
| The logical slot across an Aurora writer failover | The demo has one writer and no reader | Your platform team and Redpanda |
| Updates that change a primary key, on the TiDB side | How TiCDC's canal-json encodes them, and how the fan-out applies them | PingCAP and Redpanda |

## The files you reuse

| File | What it is | What to change for path B |
|---|---|---|
| `connect/templates/cdc-aurora.yaml.tmpl` | Capture from Aurora (`postgres_cdc`) into `aurora.ledger.<table>` | Table list, primary key map, slot name, schema |
| `connect/apply-tidb.yaml` | Ordered upserts and deletes into TiDB | Topic pattern, if renamed |
| `connect/fanout-reporting.yaml` | TiDB's changes to the reporting database, with masking | Topic pattern, rules, target schema |
| `connect/msk-ingest.yaml` | An MSK topic into TiDB over mutual TLS | Topic, a new group, mapping, target table |
| `deploy/render-pipelines.sh` | Turns the pipelines into managed-pipeline YAML and lists their secrets | Run it; `RENDER_SET_<NAME>` overrides other defaults |
| `config/ticdc/changefeed.toml` | The changefeed's filter and dispatcher | The exact tables |
| `sql/tidb/01-schema.sql` | The pattern for target tables and bookkeeping columns | Your tables and types |
| `sql/reporting/01-schema.sql` | The pattern for downstream tables, the latency trigger and the writer role | Your tables |
| `tools/verify.py` | The row-level zero-loss check | Tables, schemas, connections, rules |
| `scripts/bench.sh`, `deploy/bench.sh` | Latency, snapshot, re-apply and the failure drill | Table names, hosts, how TiDB is restarted |

Background on every hop is in [ARCHITECTURE.md](ARCHITECTURE.md), the fixed
names in [DESIGN.md](DESIGN.md), and networking, secrets and sizing questions
in [FAQ.md](FAQ.md).
