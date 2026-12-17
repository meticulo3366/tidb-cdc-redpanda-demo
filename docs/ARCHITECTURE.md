# Architecture

This document explains how each hop works, what each configuration knob does,
and why the delivery rules give correct target tables. It describes the files
in this repository: `connect/*.yaml`, `connect/templates/cdc-aurora.yaml.tmpl`,
`config/ticdc/changefeed.toml`, `scripts/create-changefeed.sh`,
`scripts/create-topics.sh`, `sql/**` and `docker-compose.yml`. Names follow
[DESIGN.md](DESIGN.md). All pipelines run Redpanda Connect 4.123.0.

## Hops at a glance

| Hop | Runs in | Reads | Writes | Delivery |
|---|---|---|---|---|
| 1 | `cdc-aurora` | Aurora slot `tidbcdc_ingest`, publication `pglog_stream_tidbcdc_ingest` | `aurora.ledger.<table>` | Keyed by primary key, one batch in flight, idempotent producer |
| 2 | `apply-tidb` | `^aurora\.ledger\..*` | TiDB database `ledger` | Ordered per partition, batch compacted per key, applied and acknowledged as a unit |
| 3 | `msk-ingest` | MSK `payments.card-authorizations` over mTLS | TiDB `card_authorizations` | At-least-once, insert or ignore on `auth_id`; an unreadable event stops its partition |
| 4 | TiCDC changefeed `ledger-to-redpanda` | TiDB `ledger.*` | `tidb.ledger.<table>` | canal-json, index-value partitioning |
| 5 | `fanout-reporting` | `^tidb\.ledger\..*` | reporting `analytics.ledger.*` | Same rules as hop 2, PostgreSQL dialect, one transaction per batch |

`legacy-producer` is load only. It stands in for the applications that
already publish card authorizations to MSK.

## On Redpanda BYOC

The values below are the ones `docker-compose.yml` passes to the pipelines in
Docker (laptop and self-managed modes). On Redpanda BYOC, the main path, the
four pipelines run as managed pipelines rendered from the same files by
`deploy/render-pipelines.sh`, so the hops, settings and delivery rules are the
same. What differs:

| Setting | In Docker | On Redpanda BYOC |
|---|---|---|
| Connection variables (`AURORA_DSN`, `TIDB_DSN`, `REPORTING_DSN`, `MSK_*`) | Environment variables from compose | `${secrets.NAME}` from the cluster's secrets store, written by `deploy/byoc.sh` |
| `TIDB_DSN` user and address | `root` at `tidb:4000` | `connect_apply` (SELECT, INSERT, UPDATE, DELETE on `ledger.*`) at the host's private IP, port 4000 |
| `REPORTING_DSN` address | `reporting:5432` | The host's private IP, port 15433 |
| Redpanda inputs and outputs | Plaintext to the local brokers | TLS and SCRAM-SHA-256 (`${secrets.RP_USER_<PIPELINE>}`) to the BYOC brokers |
| MSK `tls.root_cas` | `${MSK_CA_PEM}` | Removed: MSK's broker certificates verify against the system roots |
| `${NAME:default}` tuning variables | Read from the environment | Replaced by their defaults (override with `RENDER_SET_<NAME>`) |
| Top-level `http` and `logger` blocks | Kept | Removed: Redpanda Cloud runs the HTTP endpoint and collects logs |
| Compute | 3 CPUs and 3 GiB per container, `GOMEMLIMIT=2400MiB` | Requested CPU: `cdc-aurora` 1, `apply-tidb` 2, `msk-ingest` 0.5, `fanout-reporting` 2 |
| TiCDC sink | The local brokers | The BYOC brokers, SCRAM-SHA-256 over TLS (`deploy/docker-compose.byoc.yml`) |

The rules of the render are in [FAQ.md, Rendering the pipelines for Redpanda
Cloud](FAQ.md#rendering-the-pipelines-for-redpanda-cloud) and in the header
of `deploy/render-pipelines.sh`.

## Hop 1: Aurora to Redpanda (`cdc-aurora`)

The factory renders `connect/generated/cdc-aurora.yaml` from
`connect/templates/cdc-aurora.yaml.tmpl`. It fills in the table list and a
map of primary-key columns per table, both read from Aurora's catalog.

**Input `postgres_cdc`** (Enterprise component, needs the license):

| Field | Value | Why |
|---|---|---|
| `dsn` | `${AURORA_DSN}`, role `cdc_reader` | `LOGIN REPLICATION`, `SELECT` on the tables in `public`, `CREATE` on the database. The factory owns the publication, so the role owns no tables. |
| `schema`, `tables` | `public`, generated list | One pipeline for every table. |
| `slot_name` | `${CDC_SLOT:tidbcdc_ingest}` | A named, persistent slot (`temporary_slot: false`), so a restart resumes where it stopped. `postgres_cdc` creates the slot once the snapshot is acknowledged; a restart before that runs the snapshot again. |
| `stream_snapshot` | `true` | Snapshot existing rows first, then stream changes from the slot. |
| `snapshot_batch_size` | `${CDC_SNAPSHOT_BATCH:20000}` | Rows per snapshot read. |
| `max_parallel_snapshot_tables` | `4` | Tables snapshotted at once. |
| `checkpoint_limit` | `8192` | Messages in flight before the input waits. An LSN is acknowledged to Aurora only after everything before it is delivered. |
| `heartbeat_interval` | `30s` | Lets the slot advance when the captured tables are quiet. |
| `unchanged_toast_value` | `"__unchanged_toast__"` | Marker for large values an update did not change. See [TOAST sentinel](#toast-sentinel). |
| `batching` | count `${CDC_BATCH_COUNT:4096}`, period `${CDC_BATCH_PERIOD:20ms}` | Batches handed to the output. |

**Processors.** `pipeline.threads: 1` keeps commit order. The
`key_and_headers` mapping looks up the table's primary-key columns in the
generated map and fails the message if the table has none. It sets the
message key to the key values joined by `|`, and the headers `table`, `op`
(from `@operation`), `pk_cols`, `src_lsn` (from `@lsn`) and `src_commit_ms`
(from `@commit_ts_ms`). Snapshot rows have no LSN or commit time, so those two
headers are absent for them. A `metric` processor counts
`cdc_changes_captured` by table and operation.

**Output `redpanda`:**

| Field | Value | Why |
|---|---|---|
| `topic` | `aurora.ledger.${! @table }` | One topic per table. |
| `key` | `${! @key }` | Primary key, so a row's changes share a partition. |
| `partitioner` | `murmur2_hash` | The Kafka Java client's default hashing of keys. |
| `idempotent_write` | `true` | Producer retries cannot duplicate or reorder records in a partition. |
| `max_in_flight` | `1` | One batch at a time, so each partition receives changes in commit order. |
| `compression` | `lz4` | |
| `metadata.include_patterns` | `table`, `op`, `pk_cols`, `src_lsn`, `src_commit_ms` | Only these headers are written. |

## Hop 2: Redpanda to TiDB (`apply-tidb`)

One pipeline applies every table. It needs no table list: each message
carries its table, operation and key columns in headers.

**Input.** A `broker` wraps one `redpanda` input so that small per-partition
reads are assembled into larger batches.

| Field | Value | Why |
|---|---|---|
| `regexp_topics_include` | `^aurora\.ledger\..*` | New tables' topics are picked up without a restart, at the next metadata refresh (`metadata_max_age`, 1 minute by default). |
| `consumer_group` | `${APPLY_TIDB_GROUP:apply-tidb}` | Offsets are committed and resumed under this name. |
| `start_offset` | `earliest` | A new group, or a new topic, starts at the beginning. |
| `session_timeout`, `rebalance_timeout`, `heartbeat_interval` | `10s`, `15s`, `1s` | A crashed consumer's partitions move to another member quickly. |
| `commit_period` | `1s` | Offsets of acknowledged batches are committed every second. |
| `max_yield_batch_bytes` | `256KiB` | Small reads per partition. |
| `batching` (on the broker) | count `${APPLY_BATCH_COUNT:2000}`, `byte_size` 8388608, period `${APPLY_BATCH_PERIOD:50ms}` | Up to 2,000 changes or 8 MiB per batch. |

`pipeline.threads: ${APPLY_THREADS:4}` processes several batches at once.
That is safe because the `redpanda` input never has two batches from the same
partition in flight, and one key always maps to one partition.

`docker-compose.yml` passes `APPLY_THREADS`, `APPLY_MAX_IN_FLIGHT`,
`APPLY_BATCH_COUNT`, `FANOUT_BATCH_COUNT` and `LOG_LEVEL` to the Connect
containers, and `MSK_PRODUCE_INTERVAL` to `legacy-producer`, with the same
defaults. The other `${VAR:default}` values in this document keep
their defaults unless you add them to a service's `environment`. Each Connect
container is limited to 3 CPUs and 3 GiB (`GOMEMLIMIT=2400MiB`).

**Memory.** The consumers keep Connect's default fetch settings. Catching up
a backlog of millions of messages across the 60 `aurora.ledger.*` partitions
needs `GOMEMLIMIT`, so the Go runtime collects garbage before the container
limit. Smaller per-partition fetch limits (`fetch_max_partition_bytes:
512KiB`) were tried and stalled partitions whose producer batches were
larger.

**Processors:**

1. `hop_latency`: a `cdc_hop_latency` timing (`hop=aurora_to_tidb`) for
   changes that have a source commit time. Errors fall back to 0, so a metric
   can never fail a change.
2. `to_change`: builds `{op, table, pk, row}`. JSON values (`jsonb`) become
   JSON text. Columns carrying the TOAST marker are removed. `_src_lsn` and
   `_src_commit_ms` are added to the row.
3. `archive` (`json_array`): the whole input batch becomes one message, so it
   is applied, and acknowledged, as a unit (see [One message per
   batch](#one-message-per-batch)).
4. `build_sql`: per table, compacts the batch to the last change per key
   (see [Idempotency and compaction](#idempotency-and-compaction)), then
   builds:
   - `INSERT INTO t (cols) VALUES (...),(...) ON DUPLICATE KEY UPDATE c=VALUES(c),...`
     for every non-key column. Rows with the same column set share a
     statement; at most 1,000 rows per statement.
   - `DELETE FROM t WHERE (pk cols) IN ((...),(...))`, at most 1,000 rows per
     statement.

   All statements of the batch are joined with `;\n` into one
   multi-statement string with one argument list. A batch that produces no
   statement throws an error.
5. `rows_submitted`: counter `cdc_rows_submitted{target="tidb"}` by rows.

**Output.** A `switch`:

- `errored()` goes to `reject`. See [Reject, never skip](#reject-never-skip).
- Everything else goes to `sql_raw` with `driver: mysql`,
  `dsn: ${TIDB_DSN}`, `unsafe_dynamic_query: true`,
  `query: '${! json("sql").not_empty() }'`, `args_mapping: root = this.args`,
  `conn_max_open: 8`, `max_in_flight: ${APPLY_MAX_IN_FLIGHT:8}`.

In Docker, `TIDB_DSN` is
`root@tcp(tidb:4000)/ledger?interpolateParams=true&multiStatements=true&time_zone=%27%2B00%3A00%27&maxAllowedPacket=67108864`.
On Redpanda BYOC the user and address differ ([On Redpanda
BYOC](#on-redpanda-byoc)) and the parameters are the same:

| Parameter | Why |
|---|---|
| `multiStatements=true` | The batch's statements run in order on one connection in one round trip. Without it TiDB rejects a multi-statement query (`tidb_multi_statement_mode` is `OFF` by default). |
| `interpolateParams=true` | The driver inlines arguments client-side. A server-side prepared statement cannot hold several statements, so the multi-statement batch needs this too. |
| `time_zone='+00:00'` | Timestamps are read and written as UTC. |
| `maxAllowedPacket=67108864` | Room for large multi-row statements (64 MiB). |

The statements of one batch are not one transaction. Each one commits on its
own. If one fails, the whole batch is retried; every statement is idempotent,
so the retry ends in the same state.

## Hop 3: MSK to TiDB (`msk-ingest`)

**Input `redpanda`** against `${MSK_BROKERS}` (`msk:9094` on a laptop, the
MSK TLS bootstrap brokers on AWS):

| Field | Value |
|---|---|
| `topics` | `${MSK_TOPIC:payments.card-authorizations}` |
| `consumer_group` | `${MSK_GROUP:tidb-card-authorizations}` |
| `start_offset` | `earliest` |
| Timeouts | `session_timeout` 10s, `rebalance_timeout` 15s, `heartbeat_interval` 1s, `commit_period` 1s |
| `tls.enabled` | `true` |
| `tls.root_cas` | `${MSK_CA_PEM}` |
| `tls.client_certs` | `cert: ${MSK_CLIENT_CERT_PEM}`, `key: ${MSK_CLIENT_KEY_PEM}` |

In Docker, the container's entrypoint reads
`certs/generated/{ca.crt,client.crt,client.key}` into those three variables,
so the YAML references certificates the same way Redpanda Cloud references
secrets. On Redpanda BYOC the certificate and key are the secrets
`MSK_CLIENT_CERT_PEM` and `MSK_CLIENT_KEY_PEM`, and `root_cas` is removed. The client certificate's subject
(`CN=tidb-cdc-connect`, from `local/gen-certs.sh` on a laptop, from AWS
Private CA on AWS) becomes the Kafka
principal, as on Amazon MSK, where ACLs are granted to the certificate's
principal. This pipeline reads MSK in place, with its own consumer group;
existing MSK
consumers are not affected.

**Processors.** `to_row` maps the event to columns, adding `@kafka_partition`
and `@kafka_offset`. A `cdc_hop_latency` timing (`hop=msk_to_tidb`) uses the
producer's `event_ms`.

**Output.** A `switch`, as in hop 2. An event a step failed on goes to
`reject` with a message naming its partition and offset, so that partition
stops instead of dropping the event. Everything else goes to `sql_insert`
into `card_authorizations` with
`suffix: ON DUPLICATE KEY UPDATE auth_id = auth_id` (insert or ignore),
`max_in_flight: 4`, batching 1,000 rows or 50 ms. A redelivered event finds
its `auth_id` already present and changes nothing.

`legacy-producer` generates events (`generate`, interval
`${MSK_PRODUCE_INTERVAL:2ms}`, `batch_size: ${MSK_PRODUCE_BATCH:1}`) and writes them to the same topic over mTLS,
keyed by `auth_id`.

## Hop 4: TiDB to Redpanda (TiCDC)

`scripts/create-changefeed.sh` creates the changefeed `ledger-to-redpanda`
once. It is idempotent: an existing changefeed is left alone, and a stopped
or failed one is resumed. The sink URI with the local brokers (in BYOC mode,
`deploy/docker-compose.byoc.yml` sets `CHANGEFEED_SINK` to the BYOC brokers
with the same parameters plus `enable-tls=true` and SCRAM-SHA-256
credentials):

```
kafka://redpanda-0:9092,redpanda-1:9092,redpanda-2:9092/tidb.ledger._default
  ?protocol=canal-json&enable-tidb-extension=true&kafka-version=3.7.0
  &partition-num=1&replication-factor=3&max-message-bytes=4194304
  &required-acks=-1&compression=lz4
```

| Parameter | Why |
|---|---|
| `protocol=canal-json` | Self-describing JSON: table, key names, column types, commit time. |
| `enable-tidb-extension=true` | Adds TiDB fields (`_tidb.commitTs`) and watermark events. |
| `max-message-bytes=4194304` | Matches the topics' `max.message.bytes`. |
| `required-acks=-1` | Every in-sync replica acknowledges. |
| `/tidb.ledger._default`, `partition-num=1` | The default topic, for events that no dispatcher rule routes. |

`config/ticdc/changefeed.toml`:

```toml
case-sensitive = false
[filter]
rules = ['ledger.*']
[sink]
dispatchers = [
  { matcher = ['ledger.*'], topic = "tidb.{schema}.{table}", partition = "index-value" },
]
```

The filter captures every table in `ledger`, including tables created later.
The dispatcher writes one topic per table and chooses the partition from the
primary key, so each row's changes stay on one partition. The TiCDC server
runs with `--tz=UTC`.

## Hop 5: Redpanda to reporting (`fanout-reporting`)

The input is the same as hop 2 (timeouts, yield size, default fetch
settings), with
`regexp_topics_include: ^tidb\.ledger\..*`,
`consumer_group: ${FANOUT_GROUP:fanout-reporting}` and batching
`${FANOUT_BATCH_COUNT:2000}`, 8 MiB, `${FANOUT_BATCH_PERIOD:50ms}`.
`threads: ${APPLY_THREADS:4}`.

**Processors:**

1. `parse_canal_json`: keeps `INSERT`, `UPDATE` and `DELETE` events that are
   not DDL. Watermarks (`TIDB_WATERMARK`) and DDL events are deleted. Each kept
   message becomes `{"changes": [...]}`, one entry per row in `data`, with
   `op`, `table`, `pk` (from `pkNames`), `types` (from `mysqlType`),
   `tidb_commit_ms` (from `es`) and `row`. Rows stay inside their message, so
   every message still maps to exactly one Kafka offset.
2. `hop_latency`: `cdc_hop_latency` (`hop=tidb_to_reporting`) from the first
   row's `es`.
3. `transform`, per row:
   - TiDB's `_applied_at` becomes `_tidb_applied_at`; `es` becomes
     `_tidb_commit_ms`.
   - `customers`: `email` and `tax_id` are removed. `email_sha256` is the hex
     SHA-256 of `email`; `tax_id_last4` is the last four characters of
     `tax_id`.
   - `transactions`: `amount_band` is `large` at 1,000 or more, `medium` at
     100 or more, `small` below, `unknown` if the amount is null.
4. `archive` (`json_array`): the whole input batch becomes one message.
5. `build_sql`: per table, compacts to the last change per key, then plans one
   upsert per column set and one delete. Placeholders `$1..$n` are numbered
   across the whole batch, and each gets a cast from the column's
   `mysqlType` (see [PostgreSQL target](#postgresql-target)). One plan is
   sent as a plain statement. Several are combined into one statement with
   data-modifying CTEs:

   ```sql
   WITH s0 AS (INSERT INTO ledger."customers" (...) VALUES (...) ON CONFLICT ("customer_id") DO UPDATE SET ...),
        s1 AS (DELETE FROM ledger."customers" WHERE ("customer_id") IN (($13::bigint))),
        s2 AS (INSERT INTO ledger."transactions" ...)
   SELECT 1
   ```

   One statement is one transaction: all of the batch lands, or none of it.
   A batch that would need more than 65,535 parameters throws an error that
   names `FANOUT_BATCH_COUNT`.
6. `rows_submitted`: counter `cdc_rows_submitted{target="reporting"}`.

**Output.** The same `switch` as hop 2: `errored()` to `reject`, otherwise
`sql_raw` with `driver: postgres`, `dsn: ${REPORTING_DSN}` (role
`reporting_writer`), `query: '${! json("sql").not_empty() }'`,
`conn_max_open: 8`, `max_in_flight: ${APPLY_MAX_IN_FLIGHT:8}`.

## Message contracts

### `aurora.ledger.<table>` (written by `cdc-aurora`)

| Part | Content | Example |
|---|---|---|
| Key | Primary-key values in key-column order, as strings, joined by `\|` | `817026`; for `ledger_entries`, `817026\|1` |
| Value | The row as a JSON object. Integers are numbers, `numeric` values are strings, timestamps are RFC 3339 UTC strings, `jsonb` is nested JSON. A delete carries the key columns; the other columns are null. | `{"txn_id":817026,"amount":"1097.28","created_at":"2026-12-17T00:16:20.249847Z",...}` |
| Header `table` | Source table name | `transactions` |
| Header `op` | `read` (snapshot), `insert`, `update` or `delete` | `insert` |
| Header `pk_cols` | Primary-key column names, comma-separated | `txn_id,entry_no` |
| Header `src_lsn` | Aurora LSN of the change; absent for snapshot rows | `00000000/2D402F8B` |
| Header `src_commit_ms` | Aurora commit time, epoch ms; absent for snapshot rows | `1797466580250` |

### `tidb.ledger.<table>` (written by TiCDC, canal-json with the TiDB extension)

| Field | Used for |
|---|---|
| `type` | `INSERT`, `UPDATE`, `DELETE` are applied. `TIDB_WATERMARK` is dropped. |
| `isDdl` | `true` is dropped. |
| `table` | Target table. |
| `pkNames` | Key columns for compaction, `ON CONFLICT` and deletes. |
| `mysqlType` | Column types, used to cast parameters. TiCDC v8.5.8 sends the bare type name, for example `"amount":"decimal"`. |
| `data` | Rows. Every value is a string or null, for example `"customer_id":"7"`. |
| `es` | TiDB commit time, epoch ms. Becomes `_tidb_commit_ms`. |

Not used: `database`, `old`, `ts` (when TiCDC built the message), `sql`,
`sqlType`, `_tidb`.

### `payments.card-authorizations` (on MSK)

Key `auth_id`. Value: `{"auth_id": "<uuid>", "account_id": 123, "amount":
"45.10", "merchant": "merchant-123", "mcc": "5123", "decision":
"approved|declined", "event_ms": <epoch ms>}`.

## Ordering and delivery semantics

Delivery is at-least-once on every hop: a change can be delivered more than
once, never zero times. The target tables still end in the right state,
because of four properties that hold together.

1. **One key, one partition.** `cdc-aurora` keys every message by primary key
   and hashes keys to partitions. TiCDC's index-value dispatcher does the same
   for TiDB rows. So all changes to one row are in one partition.
2. **Each partition is written in commit order.** `postgres_cdc` emits changes
   in commit order; `cdc-aurora` runs one processing thread and one batch in
   flight, and its idempotent producer cannot reorder or duplicate records on
   retry. TiCDC writes each row's changes to its partition in commit order.
3. **Each partition is applied in order.** The `redpanda` input processes one
   batch per partition at a time and commits a partition's offsets only after
   the output has acknowledged the batch. Several partitions are in flight at
   once (`threads: 4`), but no two of them hold the same key.
4. **Every write is idempotent.** Each change carries the full row (or, for a
   delete, its key), and is written as an upsert or a delete by primary key.

Together: after a crash, a consumer resumes at the last committed offset of
each partition and re-applies, in order, a suffix of changes some of which
already landed. For any key, the last change applied is the last change in
the partition, so the row ends where it would have ended had each change been
applied once. The replay converges on at-least-once delivery alone; it does
not use Kafka transactions.

Two consequences to state plainly:

- **During a replay a row can briefly show an older version.** Re-applying
  from the committed offset rewrites rows that already held newer values,
  until the replay passes them. The state converges; readers can see the
  regression while it happens. A version guard on the upsert (apply only when
  `_src_lsn` is newer) would prevent it; see [How to extend](#how-to-extend).
- **A batch is the unit of acknowledgement.** See [One message per
  batch](#one-message-per-batch).

What would break these properties:

- `unordered_processing` on the `redpanda` input.
- Routing failed changes to a dead-letter topic and moving on (see
  [Reject, never skip](#reject-never-skip)).
- Writes that are not idempotent, such as `balance = balance + x`.
- Adding partitions to a topic that still has unconsumed changes: keys would
  map to new partitions while older changes for them wait in old ones.
- Primary-key updates (see [Limitations](#limitations)).

## Idempotency and compaction

Inside a batch, `build_sql` sorts changes by (primary key, arrival order) and
keeps the last change for each key. Then upserts and deletes for one table
touch disjoint keys.

Why it matters:

- **Fewer writes.** A row updated five times in a batch is written once.
- **PostgreSQL requires it.** `INSERT ... ON CONFLICT DO UPDATE` cannot
  affect the same row twice in one command, and data-modifying CTEs in one
  statement must not touch the same row twice.
- **Order inside the batch stops mattering.** With one change per key, the
  statements of a batch commute, so retrying all of them, or the order they
  run in, cannot reorder changes to a key.

A delete followed by a re-insert of the same key keeps the insert. Unit tests
for these cases are in `connect/tests/` (`make test-pipelines`).

## One message per batch

Design rule: `apply-tidb` and `fanout-reporting` turn each input batch into
exactly one message and one SQL request, and never split it into several
output messages. The output then acknowledges the batch as a whole: its
offsets commit only after every statement for it succeeded, and a failure
rejects all of it. In TiDB the statements commit one by one and a failed
batch is retried whole (each statement is idempotent); in reporting the batch
is one statement and one transaction.

Splitting a batch, for example into one message per table, would make
acknowledgement depend on mapping each result back to its source offsets.
When only some of the statements fail, offsets of changes that were never
written can then be committed, and those changes never reach the target.

Verified on AWS, against real Aurora and MSK: in self-managed mode on the
EC2 host, the failure drill of `make test` (`kill -9` of `apply-tidb`
mid-batch, one of three brokers stopped for 30 s, a TiDB restart and
`kill -9` of `cdc-aurora`, all under load) ended in a verifier `PASS`. On
Redpanda BYOC, after 120 s of load at 1,000 TPS, `make verify` passed on
5,968,473 rows.

## Reject, never skip

Both apply pipelines end in an output `switch`:

```yaml
- check: errored()
  output:
    reject: 'apply-tidb could not translate a batch: ${! error() }'
- output:
    sql_raw:
      query: '${! json("sql").not_empty() }'
```

and `build_sql` throws when a batch produces no statement.

The reason: a failed processor in Redpanda Connect marks the message as
errored and passes it on. Without this rule, a batch whose mapping failed
could reach `sql_raw` as an empty statement, which a database can accept as
success. The offsets would then commit, and the changes would be gone with no
error anywhere.

With the rule, the input receives a rejection. The `redpanda` input replays a
rejected batch with back-off (`auto_replay_nacks`, default `true`) and does
not advance those partitions' offsets. Consumer lag grows, the error is in
the log, and once the cause is fixed the same changes apply in order. Nothing
is skipped.

`msk-ingest` follows the same rule with its own `switch` in front of
`sql_insert`: an event it cannot read is rejected, with its partition and
offset in the error, and that partition stops. A
dead-letter topic is the alternative when one bad producer must not hold up a
partition (see [How to extend](#how-to-extend)).

## Why TiCDC, not `mysql_cdc`, reads TiDB

TiDB speaks the MySQL wire protocol for SQL, but it does not provide a MySQL
binlog or the binlog replication protocol. Redpanda Connect's `mysql_cdc`
input reads exactly that, so it cannot read TiDB. TiCDC is TiDB's own change
data capture. It reads row changes from TiKV and delivers them in commit
order per row, with commit timestamps, to Kafka-compatible sinks such as
Redpanda.

## TiCDC on Redpanda

- **Pre-create every topic.** TiCDC v8.5.8 looks up the broker setting
  `message.max.bytes` before it creates a topic. Redpanda does not report that
  setting, so creation fails with `cannot find the message.max.bytes from the
  broker's configuration` (tiflow issue 9186). The factory therefore lists
  every `tidb.ledger.<table>` topic, plus `tidb.ledger._default`, and
  `redpanda-init` creates them before the changefeed starts.
  `scripts/create-topics.sh` also sets `auto_create_topics_enabled=false` and
  raises `topic_partitions_per_shard` to 20000 for the scale act.
- **`max.message.bytes`.** Every topic is created with
  `max.message.bytes=4194304`, the same as the sink's `max-message-bytes`.
  Topics are created with replication factor 3, `cleanup.policy=delete` and
  `retention.ms=86400000`.
- **New tables.** The `ledger.*` filter captures new TiDB tables, but their
  topic must exist before their first change. `scripts/scale.sh` runs the
  factory and `redpanda-init` before it creates the TiDB tables.
- **Index-value dispatcher.** Partitions by the primary key, so per-row order
  holds and parallelism scales with partitions. It needs a primary key; the
  factory skips tables without one.
- **Values are strings.** canal-json carries every value as a string or null.
  `fanout-reporting` casts each parameter from `mysqlType`.
- **`es` is the commit time.** `es` is the TiDB commit time in ms;
  `_tidb_commit_ms` stores it. `ts` is when TiCDC built the message and is not
  used.
- **Watermarks and DDL.** With `enable-tidb-extension=true`, TiCDC also writes
  `TIDB_WATERMARK` events; DDL arrives as events with `isDdl: true`. Both are
  dropped by `fanout-reporting`.

## TiDB write path

- **Multi-row upserts.** `INSERT ... VALUES (...),(...) ON DUPLICATE KEY
  UPDATE c=VALUES(c)` for every non-key column, at most 1,000 rows per
  statement, and multi-row `DELETE ... WHERE (pk) IN (...)`. All of a batch's
  statements go in one round trip. `config/tidb/tidb.toml` sets
  `txn-total-size-limit = 1073741824`.
- **Write hotspots.** Aurora assigns sequential keys (`bigserial`). With a
  clustered primary key, every new row would land in the last TiKV Region.
  The insert-heavy tables (`transactions`, `ledger_entries`,
  `card_authorizations`) therefore use `PRIMARY KEY (...) NONCLUSTERED` with
  `SHARD_ROW_ID_BITS = 4 PRE_SPLIT_REGIONS = 4`: row data is stored by a hidden
  row ID scattered over 16 shards, in 16 Regions created up front. The
  primary-key index itself is still ordered by key, and a key lookup reads the
  index, then the row. `AUTO_RANDOM` does not apply because keys come from the
  source. `customers`, `accounts`, `risk_scores` and the scale tables keep a
  clustered key; they are updated by key or small. Apply PingCAP's hotspot
  guidance at production rates.
- **`_applied_at`** is `TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON
  UPDATE CURRENT_TIMESTAMP(6)`. TiDB sets it on insert and on every upsert
  that changes a value. Every streamed change carries a new `_src_lsn`, so it
  is refreshed on every applied change; a replay of the identical change
  leaves it as it was.

## PostgreSQL target

- **Upsert and delete.** `INSERT ... ON CONFLICT (pk) DO UPDATE SET
  c=EXCLUDED.c`, and `DELETE ... WHERE (pk) IN (...)`, in one statement per
  batch (data-modifying CTEs when there is more than one).
- **Casts from `mysqlType`.** The type is taken up to the first space or
  parenthesis:

  | `mysqlType` | Cast |
  |---|---|
  | `bigint` | `::bigint` |
  | `int`, `mediumint` | `::integer` |
  | `smallint`, `tinyint` | `::smallint` |
  | `decimal` | `::numeric` |
  | `double` | `::double precision` |
  | `float` | `::real` |
  | `timestamp` | `::timestamptz` |
  | `datetime` | `::timestamp` |
  | `date` | `::date` |
  | `json` | `::jsonb` |
  | anything else | none (text) |

- **Parameter limit.** A PostgreSQL statement takes at most 65,535 bind
  parameters. The whole batch is one statement, so rows times columns must
  stay under it. At the default 2,000 messages per batch, one row per
  message and at most 15 written columns per reporting row, a batch needs
  about 30,000. A batch over the limit is rejected with an error naming
  `FANOUT_BATCH_COUNT`.
- **`_reported_at`.** Defaults to `clock_timestamp()` on insert. A `BEFORE
  UPDATE` trigger (`touch_reported_at`) refreshes it on every update of the
  five core tables and `card_authorizations`, so latency is measured for
  updates too. The scale tables
  have the default but no trigger.
- **PII.** `customers` in reporting has no `email` or `tax_id` columns at all.
  An unsalted SHA-256 of an email can be matched against a list of known
  emails; for production, use a keyed hash (HMAC) with a secret key.

## Replication slot and WAL retention

The slot `tidbcdc_ingest` is persistent. That is what lets `cdc-aurora`
resume after `kill -9` without loss: Aurora keeps every change after the
slot's confirmed position, and `postgres_cdc` confirms an LSN only after the
changes before it are in Redpanda.

The cost: while the pipeline is stopped, Aurora keeps all WAL since that
position. A pipeline stopped for hours on a busy database holds hours of WAL.

- The scoreboard shows it as `slot N bytes`:
  `pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)` from
  `pg_replication_slots`. Grafana's "Aurora replication slot lag" panel
  plots the pipeline's `postgres_replication_lag_bytes` metric.
- In production, alarm on that value and on the slot's `active` flag. Decide
  in advance how much WAL a slot may hold (PostgreSQL has
  `max_slot_wal_keep_size`; check its behaviour on your Aurora version).
- When retiring the pipeline, drop the slot:
  `SELECT pg_drop_replication_slot('tidbcdc_ingest');`.

On Aurora, logical replication needs the cluster parameter
`rds.logical_replication=1`.

## TOAST sentinel

PostgreSQL stores large values out of line (TOAST). When an `UPDATE` does not
change such a column, logical replication sends "unchanged" for it instead of
its value. `postgres_cdc` replaces that with `__unchanged_toast__`.
`apply-tidb` removes marked columns from the row, so the upsert leaves the
stored value alone. Rows with different column sets go to separate
statements (unit-tested).

Limitation: compaction keeps only the last change per key. If one batch
holds a change that sets a large column and a later change to the same row
that leaves it unchanged, only the later change is written, and the large
column keeps its older value. If the earlier change was the row's insert,
the row is inserted without that column: it gets NULL or the column's
default, or, for a `NOT NULL` column without a default, TiDB refuses the
write and the partition waits. None of the demo's columns is large enough to
be TOASTed. For tables with large text or JSON columns, merge changes per key
inside the
batch column by column (take each column's last value that is not the
marker) instead of keeping the last change whole.

TiCDC's canal-json carries full rows, so `fanout-reporting` has no such
marker.

## Limitations

- **Primary-key updates.** An Aurora `UPDATE` that changes a primary key
  arrives as an update of the new key. `apply-tidb` upserts the new key and
  the old row stays in TiDB. The new key can also hash to a different
  partition. Avoid key updates, or add explicit handling. On the TiDB side,
  check how your TiCDC version encodes key-changing updates.
- **Schema changes.** Adding a table needs `make factory`, topic creation,
  target DDL and a `cdc-aurora` restart. The factory writes target DDL only
  for its own `evt_` tables; other tables' DDL is written by hand. A new
  column must exist in TiDB and reporting before the first change that
  carries it, or the batch is rejected and waits until it does. TiCDC DDL
  events are dropped, so reporting DDL is applied by hand.
- **No Schema Registry.** Messages are JSON; column names travel in the data
  and types in canal-json's `mysqlType`.
- **Single replicas.** One TiKV replica, one PD, one TiDB server and one TiCDC
  node.
- **Replay transient.** Rows can show older versions during a replay (see
  above).
- **Retention.** Topics keep 24 hours, on the BYOC cluster too, so a replay
  (`make byoc-replay`, or `make replay-reporting` in Docker) re-applies at
  most the last 24 hours. Rebuilding an empty target from the log needs
  retention, or Tiered Storage, that covers its whole history.
- **Scale tables have one partition each,** which keeps order and limits
  per-table parallelism.
- **Clock skew.** Per-row latency compares clocks of different systems. On
  AWS, `_src_commit_ms` comes from Aurora's clock and the apply times from
  the EC2 host's, so the skew between them is part of the number. On a
  laptop they share one clock.
- **Partition ownership changes during a retry.** Order rests on one owner
  per partition. If a partition is revoked while a batch for it is being
  retried (a consumer misses its session timeout during a database outage,
  or a second replica joins), the new owner can apply newer changes before
  the old retry lands, leaving an older value until that key changes again.
  The demo runs one consumer per pipeline. For production, add a version
  guard so order no longer matters: carry a numeric source position (Aurora
  LSN, TiDB commitTs) and update only when it is newer (`col =
  IF(VALUES(_v) >= _v, VALUES(col), col)` in TiDB, `ON CONFLICT ... DO UPDATE
  ... WHERE EXCLUDED._v >= t._v` in PostgreSQL), with tombstones for deletes.
- **CDC produce retries.** If `cdc-aurora` cannot produce a batch (a topic
  missing after a table is added, a row over 4 MiB), postgres_cdc retries it
  while later batches go ahead, so that batch can land after newer changes.
  Create topics before restarting `cdc-aurora` (`make scale` and `make up` do)
  and keep `max_message_bytes` at the topics' limit. The version guard above
  removes the risk.
- **Restart during the initial snapshot.** postgres_cdc creates its slot only
  after the whole snapshot is acknowledged; a restart before that snapshots
  again. Rows deleted between the two passes stay in TiDB from the first
  pass. Recover by truncating the targets and snapshotting again.
- **Time zones.** TiCDC renders timestamps without an offset, in its `--tz`
  (UTC here), and the reporting writer role is pinned to `timezone = 'UTC'`.
  Keep both pinned to UTC on any other deployment.

## How to extend

- **Another source database.** Add a CDC pipeline per source, generated from
  that source's catalog the same way, writing `<source>.<db>.<table>` topics
  with the same key and headers. Then widen `apply-tidb`'s topic pattern or
  add one apply pipeline for the new prefix. MySQL sources use `mysql_cdc`;
  DynamoDB tables can use `aws_dynamodb_cdc` (not in this demo). The rule
  holds: one pipeline per source, not per table.
- **Another target.** Copy `fanout-reporting`, keep the input, parsing,
  compaction and the reject rule, and change the statement builder and the
  output for the target's dialect.
- **A version guard.** Make upserts conditional on the source version, for
  example update only when the incoming `_src_lsn` is newer than the stored
  one (the LSN text is fixed-width hexadecimal, so it compares correctly as a
  string). This removes the replay transient.
- **A dead-letter topic.** Redpanda Connect can route failed messages to a
  `fallback` output, such as a DLQ topic, and keep going. For CDC apply that
  trades correctness for flow: later changes to the same key would apply
  before the failed one. If you add a DLQ, quarantine the whole key or
  partition and alert, rather than skip one change.
