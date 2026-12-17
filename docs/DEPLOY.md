# Deploy on AWS with Redpanda BYOC

This is the main path. Aurora PostgreSQL and Amazon MSK are real AWS
services. A Redpanda BYOC cluster in the same AWS account provides the
brokers and runs the four pipelines as managed Redpanda Connect pipelines.
One EC2 host runs TiDB and everything else the demo needs.

Do [SETUP.md](SETUP.md) first. Every command below runs on your laptop, in
the repository root, unless it says "on the host".

| Step | Command | Time |
|---|---|---|
| [1. Create the AWS stack](#1-create-the-aws-stack-make-aws-up) | `make aws-up` | MSK takes 25 to 35 minutes; it sets the pace |
| [2. Run the pipelines on BYOC](#2-run-the-pipelines-on-byoc-make-byoc-up) | `make byoc-up` | about 6 to 8 minutes |
| [3. Verify every row](#3-verify-every-row-make-byoc-verify) | `make byoc-verify`, then the [cloud benchmarks](#cloud-benchmarks) (`make bench`) | 120 s of load, then the drain and the comparison |
| [4. Look around](#4-look-around) | `make tunnel`, `make ssh`, `make byoc-status` | |
| [5. Operate it](#5-operate-it) | `make aws-sync`, `make byoc-up` | |
| [6. Self-managed alternative](#6-alternative-self-managed-redpanda-on-the-same-host) | `make byoc-delete`, `make aws-self-managed` | |
| [7. Tear down](#7-tear-down) | `make aws-down`, then delete the BYOC cluster | |

## What runs where

| Component | Runs on | Role |
|---|---|---|
| Aurora PostgreSQL 17 | AWS, private subnets | The source ledger, with logical replication on |
| Amazon MSK 3.9 | AWS, private subnets | The existing event stream, mutual TLS on 9094 |
| Redpanda brokers | Your BYOC cluster | Topics `aurora.ledger.*` and `tidb.ledger.*` |
| `cdc-aurora`, `apply-tidb`, `msk-ingest`, `fanout-reporting` | Your BYOC cluster, as managed Redpanda Connect pipelines | Every hop between the databases |
| PD, TiKV, TiDB, TiCDC | EC2 host, in Docker | The target database and its changefeed |
| Reporting PostgreSQL | EC2 host, in Docker | The downstream database |
| Prometheus, Grafana | EC2 host, in Docker | TiDB, TiKV, PD and TiCDC metrics |
| `loadgen`, `legacy-producer` | EC2 host, in Docker | pgbench writes on Aurora; card events on MSK |
| `tools` | EC2 host, in Docker | `factory.py`, `verify.py`, `scoreboard.py` |

| Pipeline | Reads | Writes |
|---|---|---|
| `cdc-aurora` | Aurora logical replication (slot `tidbcdc_ingest`) | `aurora.ledger.<table>` on BYOC |
| `apply-tidb` | `aurora.ledger.*` | TiDB `ledger` |
| `msk-ingest` | MSK `payments.card-authorizations`, with a client certificate | TiDB `card_authorizations` |
| `fanout-reporting` | `tidb.ledger.*`, written by the TiCDC changefeed | Reporting PostgreSQL, PII masked |

The host's mode is `DEMO_MODE=byoc` in its `.env`. Your laptop checkout has
no `.env`; `make help` there prints `DEMO_MODE=none`.

## 1. Create the AWS stack: make aws-up

```bash
make aws-up
```

This runs `terraform init` and `terraform apply` in `terraform/`. Terraform
shows its plan and waits for you to type `yes`. Then it runs
`deploy/push.sh --sync`.

What Terraform creates:

| Resource | Details | File |
|---|---|---|
| VPC | `10.60.0.0/16` (`vpc_cidr`), DNS hostnames on, an internet gateway | `network.tf` |
| Public subnet | `10.60.0.0/24`, first Availability Zone, for the host. Route to the internet gateway. | `network.tf` |
| Private subnets | `10.60.10.0/24` to `10.60.12.0/24`, three zones, for Aurora and MSK. No route to the internet. | `network.tf` |
| Security groups | Host: SSH from `admin_cidr` only. Aurora: 5432 from the host. MSK: 9094 from the host. | `network.tf` |
| Aurora PostgreSQL | Engine 17.12, one `db.r7g.large` writer, encrypted, not public. Cluster parameters `rds.logical_replication=1`, `max_replication_slots=20`, `max_wal_senders=20`. Database `ledger`, master user `ledger_admin` with a generated password. | `aurora.tf` |
| AWS Private CA | A root CA that issues the MSK client certificate, `CN=tidb-cdc-connect`, valid 90 days | `msk.tf` |
| Amazon MSK | Kafka 3.9.x, 3 x `kafka.t3.small`, 50 GiB each. TLS in transit, TLS client authentication through the Private CA, no unauthenticated access. `auto.create.topics.enable=false`, replication factor 3, `min.insync.replicas=2`. | `msk.tf` |
| EC2 host | `m7g.4xlarge`, Ubuntu 24.04 arm64, 300 GiB gp3 (6,000 IOPS, 500 MB/s), encrypted, IMDSv2 required. User data installs Docker, Compose, make, jq, psql and openssl. | `host.tf` |
| BYOC peering (when `byoc_network_id` is set) | A peering connection requested from the Redpanda VPC (tagged `Name=network-<network-id>`) and accepted automatically. A route to the demo CIDR in every route table of the Redpanda network. A route to the BYOC CIDR in the demo VPC's route tables. Aurora 5432, MSK 9094, TiDB 4000 and reporting 15433 opened to the BYOC CIDR. | `byoc.tf`, `network.tf` |

Every resource is tagged `purpose=tidb-cdc-demo`, `owner` and `ttl`.

The route in every Redpanda route table matters. The pipelines run in
subnets tagged `purpose=private`, but the brokers answer from subnets on the
VPC's main route table. Without a route there, their replies leave through
the internet gateway and connections from the host time out.

Then `deploy/push.sh --sync`:

1. Waits until the host has finished booting (`/var/tmp/bootstrap-done`).
2. Builds the MSK client material from Terraform outputs: the key, the
   certificate with its chain, a PKCS#8 key, a PEM bundle, and
   `msk-client.properties` for the Kafka CLI.
3. Copies the repository to `~/tidb-cdc-redpanda-demo` on the host with
   rsync. It leaves out `.git`, Terraform state, `terraform.tfvars`,
   `certs/generated`, license files, generated pipelines and `.env` files.
4. Writes the host's `.env` (mode 600): `DEMO_MODE=aws`, the Aurora endpoint
   and passwords, and the MSK TLS brokers. If the host has a `.env.byoc` from
   an earlier `make byoc-up`, its settings are applied again, so the host
   stays in BYOC mode.
5. Writes `certs/generated/ca.crt` with only the Amazon and Starfield root
   CAs. MSK brokers present public ACM certificates, and the full system
   bundle (about 170 KB) is too large for one environment variable.
6. Makes the bind-mounted files readable by the containers' non-root users:
   755 on `certs/generated`, 644 on its files and on the license. Only `.env`
   is 600.

It ends with:

```text
synced to <host-public-ip>. Next, for Redpanda BYOC: deploy/byoc.sh up
```

`make aws-up` is safe to re-run. It applies any change in
`terraform.tfvars` and syncs again.

**Saving time.** You can run `make aws-up` while the BYOC cluster is still
being created, with `byoc_cluster_id` and `byoc_network_id` empty. When the
cluster is ready, fill in both IDs and run `make aws-up` again: the second
apply adds only the peering, the routes and the security group rules.
Terraform looks the Redpanda VPC up by its tag, so it cannot peer before the
cluster's network exists.

## 2. Run the pipelines on BYOC: make byoc-up

```bash
make byoc-up
```

This runs `deploy/byoc.sh up`. It is a fresh start: every run wipes the demo
data and loads it again. It takes about 6 to 8 minutes.

What it does, in order:

1. Reads your Redpanda Cloud token from rpk's config and the cluster from the
   Cloud API (`byoc_cluster_id`). It stops unless the cluster is
   `STATE_READY`. It calls the cluster's Data Plane API directly, or through
   an SSH tunnel to the host if your laptop cannot reach it.
2. Generates passwords once into `certs/generated/byoc.env` (git-ignored):
   the Kafka user, the TiDB apply user and the reporting users.
3. Creates or updates the Kafka user `tidb-cdc` (SCRAM-SHA-256) and its ACLs:
   all operations on topics prefixed `aurora.ledger.`, `tidb.ledger.` and
   `bench.` (the benchmark topic), all consumer groups, cluster `describe`,
   `describe_configs` and `idempotent_write`, and read and describe on
   `__redpanda.connect.logs`.
4. Deletes the managed pipelines from an earlier run and waits until they
   are gone, so the Aurora replication slot is released.
5. Writes `.env.byoc` on the host and merges it into the host's `.env`:
   `DEMO_MODE=byoc`, `COMPOSE_FILE` with `deploy/docker-compose.byoc.yml`,
   the host's private IP, the BYOC brokers and credentials.
6. Runs `deploy/reset-aws.sh` on the host:
   - removes the host's containers, volumes and generated files;
   - on Aurora, drops the replication slot, the publication, the `public`
     schema and the `cdc_reader` role;
   - on MSK, deletes the topic and the consumer group;
   - on BYOC, deletes the `aurora.ledger.*`, `tidb.ledger.*` and `bench.*`
     topics and the `apply-tidb` and `fanout-reporting` groups;
   - then runs `deploy/up-aws.sh`: TiDB, TiCDC, reporting, Prometheus and
     Grafana start; Aurora gets its schema and seed (1.62M rows); the
     factory reads the Aurora catalog; topics are created on BYOC from
     `config/generated/topics.txt`; the MSK topic is created over mutual
     TLS; the TiDB schema is applied; the TiCDC changefeed
     `ledger-to-redpanda` starts writing to BYOC.
7. Creates the TiDB user `connect_apply` with `SELECT, INSERT, UPDATE,
   DELETE` on `ledger.*`. The managed pipelines use it instead of `root`.
8. Renders the pipelines on the host with `deploy/render-pipelines.sh`:
   connection settings become `${secrets.NAME}`, Redpanda connections get
   TLS and SASL, and MSK's root CAs come from the system trust store.
9. Stores 12 secrets in the cluster's secrets store, scope Redpanda Connect,
   through the Data Plane API:

   | Secrets | Used by |
   |---|---|
   | `AURORA_DSN` | `cdc-aurora` |
   | `TIDB_DSN` | `apply-tidb`, `msk-ingest` |
   | `REPORTING_DSN` | `fanout-reporting` |
   | `MSK_BROKERS`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM` | `msk-ingest` |
   | `RP_USER_<PIPELINE>`, `RP_PASSWORD_<PIPELINE>` for `CDC_AURORA`, `APPLY_TIDB`, `FANOUT_REPORTING` | The pipelines that use the BYOC brokers |

10. Creates the four pipelines, each with a description and the tag
    `demo=tidb-cdc`:

    | Pipeline | CPU requested |
    |---|---|
    | `cdc-aurora` | 1 |
    | `apply-tidb` | 2 |
    | `msk-ingest` | 0.5 |
    | `fanout-reporting` | 2 |

    Redpanda Cloud reserves 400 MB of memory per 0.1 CPU and may adjust the
    allocation.
11. Waits until all four run. A new pipeline can show `STATE_ERROR` briefly
    while it is scheduled; only an error that lasts a minute stops the
    script.

On your laptop, passwords and the Cloud token never appear on a command
line: they travel to the API and the host in files. The token stays on your
laptop. On the host, the TiCDC sink URI carries the SASL password (see
[Security limitations](#security-limitations-of-this-demo)).

The end of the output looks like this. The order of the pipelines may
differ, and the CPU column shows what Redpanda Cloud granted:

```text
==> waiting for the pipelines to run
  PIPELINE           STATE            CPU
  cdc-aurora         STATE_RUNNING    1
  apply-tidb         STATE_RUNNING    2
  msk-ingest         STATE_RUNNING    500m
  fanout-reporting   STATE_RUNNING    2

On Redpanda BYOC. The four pipelines run as managed Redpanda Connect
pipelines on <cluster-name> (Redpanda Cloud, cluster <cluster-name>, Connect); TiCDC on the
host writes its changefeed there. Next:
  deploy/byoc.sh verify     load, then verify every row (docs/DEMO.md)
```

In Redpanda Cloud, open the cluster, then **Connect**: the four pipelines
are listed with their descriptions and state. The cluster's topics page
shows `aurora.ledger.*` and `tidb.ledger.*`.

The initial snapshot (1.62M rows) reached TiDB and reporting about two
minutes after the pipelines started, in the verified run.

## 3. Verify every row: make byoc-verify

```bash
make byoc-verify
```

`deploy/byoc.sh verify` runs these on the host over SSH:

1. `make load` with `LOAD_SECONDS=120` and `LOAD_TPS=1000`: pgbench writes on
   Aurora and `legacy-producer` writes card events on MSK.
2. Waits for the load to end, then `make load-stop`.
3. `make verify`: `tools/verify.py` waits until every hop has drained
   (consumer lag at 0, the TiCDC checkpoint past the start of the check, row
   counts stable), then reads every row in Aurora, MSK, TiDB and reporting
   and compares counts and content fingerprints.

Change the load on the command line:

```bash
LOAD_SECONDS=300 LOAD_TPS=2000 make byoc-verify
```

A pass ends like this. Every table shows `match` twice (count and content).
The row total is the sum over the databases it read:

```text
Waiting for every hop to drain (consumer lag at 0, changefeed caught up, row counts stable)
     0s  aurora <rows>  tidb <rows>  reporting <rows>   lag: apply-tidb <n>  ...
...
table                       aurora        tidb   reporting   count   content
customers                    <rows>      <rows>      <rows>   match   match
...
card_authorizations          <rows>      <rows>      <rows>   match   match   (source: <n> MSK records)

PASS 6 tables, 5,968,473 rows read and fingerprinted across Aurora/MSK, TiDB and reporting. Nothing lost, duplicated or altered.
```

The exit code is 0 for PASS, 1 for FAIL (a table differs) and 2 when the
pipelines did not drain within 600 s.

Verified on 2026-12-17, on the smallest BYOC tier: after 120 s of load at
1,000 TPS, verify passed on 5,968,473 rows. Under load, Aurora to TiDB
per-row latency was p50 182 ms and p99 313 ms (27,621 transactions in a 30 s
window). More cloud measurements are in [BENCHMARKS.md](BENCHMARKS.md).

### Cloud benchmarks

From your laptop, `deploy/bench.sh` runs the measurements on the host
(`scripts/bench.sh`). Every figure comes from the data: row timestamps for
latency, topic offsets for change rates. Run them right after
`make byoc-up`: `snapshot` reads the initial snapshot of the last
`make byoc-up`, and the load and backfill change the data.

| Command | What it measures |
|---|---|
| `make bench` | `snapshot`, `cdc` at `TPS` (default 3000) for 180 s, `backfill`, `produce`, then `make verify` |
| `make bench-cdc TPS=3000 DURATION=180` | pgbench on Aurora at the target rate (16 clients) and events on MSK. Change rates from the `aurora.ledger.*` and `tidb.ledger.*` offsets; per-row p50, p95, p99 and max for each hop over the last 60 s of load |
| `make bench-backfill` | Rewinds `apply-tidb` to offset 0 (on BYOC, `deploy/byoc.sh replay apply-tidb`) and times the re-apply into TiDB, in changes per second |
| `make bench-produce` | Raw produce to the cluster: `RECORDS` (default 1,000,000) records of 1 KiB, `acks=all`, to the topic `bench.produce` (12 partitions, replication factor 3) |
| `make bench-drill` | BYOC only. Load at `LOAD_TPS` (1000) for `DRILL_SECONDS` (240); after 30 s it restarts `apply-tidb`, `cdc-aurora`, TiDB, `fanout-reporting` and `msk-ingest` in turn, then verifies every row |

Results, and how to read them, are in [BENCHMARKS.md](BENCHMARKS.md). After
a benchmark, `make byoc-up` gives a fresh start with the seed data.

## 4. Look around

### Grafana

```bash
make tunnel
```

Open http://localhost:3000. Grafana is anonymous read-only and reachable only
through this SSH tunnel. Ctrl-C closes it. (The tunnel also forwards 8080 for
Redpanda Console, which runs only in self-managed mode.)

In BYOC mode, Prometheus scrapes only the containers on the host. The TiDB,
TiKV, PD and TiCDC panels work. The pipeline and Redpanda broker panels are
empty, because those run on BYOC: their metrics are in Redpanda Cloud.

### Redpanda Cloud

The cluster's Connect page shows each pipeline's state and resources. The
topics and consumer groups (`apply-tidb`, `fanout-reporting`) are on the
cluster's topics and groups pages.

From your laptop:

| Command | What it does |
|---|---|
| `make byoc-status` | Name, state and CPU of each managed pipeline |
| `make byoc-logs` | The last 40 lines of all pipelines' logs, from the topic `__redpanda.connect.logs` |
| `make byoc-logs P=apply-tidb` | The same, for one pipeline. `LOG_TAIL=<n>` shows more lines. |
| `make byoc-restart P=apply-tidb` | Stops a pipeline, waits until it is stopped, starts it, waits until it runs. It resumes from its committed offsets (`cdc-aurora`: from its replication slot). |
| `make byoc-replay` | Stops `fanout-reporting`, rewinds its consumer group on BYOC to the start of every `tidb.ledger.*` topic, starts it. Reporting is re-applied idempotently. |

After a restart or a replay, run `make byoc-verify` (or `make verify` on the
host) to show nothing was lost.

### On the host

```bash
make ssh
```

This opens a shell on the host, in `~/tidb-cdc-redpanda-demo`. There:

| Command | What it does |
|---|---|
| `make verify` | Drain, then compare every row (as in step 3) |
| `make load` | Start load: pgbench on Aurora and card events on MSK. Defaults `LOAD_TPS=1000`, `LOAD_SECONDS=600`; `LOAD_TPS=2000 make load` overrides. |
| `make load-stop` | Stop the load generators |
| `make scoreboard` | Live per-row latency per hop. In BYOC mode its rates and lag are empty (they come from local pipeline metrics); the latency percentiles come from the rows and work. |
| `make mtls-proof` | Against real MSK: refused at the TLS handshake without the client certificate, accepted with it |
| `make verify-negative` | Changes one TiDB balance by one cent behind the pipeline's back and shows the verifier catches it. Run it with the load stopped. |
| `make sql-tidb` | SQL shell on TiDB |
| `make sql-reporting` | SQL shell on reporting PostgreSQL |
| `make sql-aurora` | SQL shell on Aurora |

`make test`, `make demo`, `make chaos`, `make scale`, `make logs`,
`make replay-reporting` and `make reset` refuse in BYOC mode, with a pointer
to the BYOC command. They stop and start pipelines in Docker, which do not
run here. The presenter flow for BYOC is in [DEMO.md](DEMO.md).

## 5. Operate it

**Copy code changes to the host.**

```bash
make aws-sync
```

This is `deploy/push.sh --sync`. It copies the checkout (rsync with
`--delete`, same exclusions as above), rewrites the host's `.env` and keeps
the host's mode. It restarts nothing. Changes to the host stack take effect
at the next `make up` on the host (`deploy/up-aws.sh`, safe to re-run) or at
the next `make byoc-up`.

**Change a pipeline.** Edit `connect/*.yaml` or
`connect/templates/cdc-aurora.yaml.tmpl`, then:

```bash
make lint test-pipelines          # optional, needs Docker on the laptop
make aws-sync
make byoc-up                      # re-renders, re-creates the pipelines, fresh data
```

**Fresh start.** `make byoc-up` again. It deletes the managed pipelines,
resets Aurora, MSK, the BYOC topics and the host, and deploys again.

**Credentials and access that expire.**

| What | Symptom | Fix |
|---|---|---|
| AWS SSO or temporary credentials | Terraform fails with an expired-token error | `aws sso login --profile <profile>`, or export new credentials. Only `make aws-up` and `make aws-down` need them. |
| The rpk Cloud token (a few hours) | `the Redpanda Cloud token has expired: run rpk cloud login` | `rpk cloud login` |
| Your public IP | SSH times out or resets; `push.sh` waits at `waiting for the host to finish bootstrapping` | Set `admin_cidr` to your new IP, then `terraform -chdir=terraform apply` |
| A slept laptop | SSH sessions and `make tunnel` died | Run the command again |
| The MSK client certificate (90 days) | `make mtls-proof` warns 30 days ahead | `terraform -chdir=terraform apply -replace=aws_acmpca_certificate.client`, then `make aws-sync` and `make byoc-up` |

**Terraform state** is local, in `terraform/` (git-ignored). It contains the
database passwords and the MSK client key. Keep it safe, or move it to a
remote backend.

## 6. Alternative: self-managed Redpanda on the same host

The same host can run three Redpanda brokers, Redpanda Console and the four
pipelines in Docker (`DEMO_MODE=aws`), against the same Aurora and MSK. This
mode supports the full eight-act automated walkthrough, including the failure
drills that kill local brokers and pipelines, the 200-table scale act and the
replay. It needs `license/redpanda.license` on your laptop
([SETUP.md](SETUP.md#7-redpanda-license-self-managed-mode-only)).

```bash
make byoc-delete          # delete the managed pipelines; the host leaves BYOC mode
make aws-self-managed     # deploy/push.sh: sync with the license, start brokers and pipelines
make ssh
make reset                # on the host: fresh start in self-managed mode
make test                 # on the host: every act, unattended, with assertions
```

- Run `make byoc-delete` first. Without it, `deploy/push.sh` keeps the host
  in BYOC mode, and the managed `cdc-aurora` keeps the replication slot.
- `make reset` on the host runs `deploy/reset-aws.sh` in self-managed mode.
  It clears what BYOC mode left on the host, including the TiCDC changefeed
  that points at the BYOC brokers.
- On the host, `make demo` runs the acts one at a time, and `make chaos`,
  `make scale` and `make replay-reporting` run on their own. `make tunnel`
  also gives Redpanda Console on http://localhost:8080. The talk track is
  [DEMO-SELF-MANAGED.md](DEMO-SELF-MANAGED.md).

Verified on the EC2 host before the repository was restructured: Acts 2 to 8
of `make test` passed, including the failure drills; 206 tables and 6.39M
rows were verified after adding 200 tables; `make mtls-proof` against real
MSK was refused at the TLS handshake without a client certificate and
accepted with it.

To go back to BYOC, run `make byoc-up` from your laptop. It is a fresh start
and stops the Docker pipelines as part of the reset.

## 7. Tear down

Tear down in this order: the demo stack first, then the BYOC cluster.
Terraform looks the Redpanda VPC up by its tag and removes the routes it
added to the Redpanda route tables, so the cluster must still exist.

1. Make sure the Cloud token is fresh (`make aws-down` deletes the managed
   pipelines first, through the Data Plane API):

   ```bash
   rpk cloud login
   ```

2. Destroy the demo stack. Terraform asks you to type `yes`.

   ```bash
   make aws-down
   ```

   With `byoc_cluster_id` set, it first runs `deploy/byoc.sh delete`, which
   deletes the four managed pipelines and waits until they are gone. That
   releases the Aurora replication slot. Then `terraform destroy` removes
   every AWS resource of the stack, including the peering connection and its
   routes in the Redpanda route tables.

3. Delete the BYOC cluster in Redpanda Cloud. Then remove its AWS resources
   with the command the Cloud UI shows when you delete it, with AWS
   credentials for the same account:

   ```bash
   rpk cloud byoc aws destroy --redpanda-id=<cluster-id>
   ```

4. The AWS Private CA enters a 7-day deletion window
   (`permanent_deletion_time_in_days`) and is not billed during it.

If you keep the BYOC cluster, these stay on it until you delete them in
Redpanda Cloud: the Kafka user `tidb-cdc` and its ACLs, the 12 pipeline
secrets, the `aurora.ledger.*`, `tidb.ledger.*` and `bench.*` topics and
their consumer groups.

On your laptop, `terraform/terraform.tfstate*` and
`certs/generated/byoc.env` hold credentials of the deleted stack. Delete
them when you no longer need them.

## Costs

Approximate on-demand list prices in `us-east-2`, per day. Check the AWS
pricing pages before you rely on them.

| Item | Per day |
|---|---|
| EC2 `m7g.4xlarge` | about $16 |
| Aurora `db.r7g.large` writer (plus storage and I/O) | about $7 |
| MSK 3 x `kafka.t3.small` (plus storage) | about $4 |
| AWS Private CA, general-purpose mode ($400 per month, prorated; the first CA in an account may be in a free trial) | about $13 |
| EBS gp3, 300 GiB with extra IOPS and throughput | about $2 |
| **Demo stack total** | **about $42** |

The BYOC cluster's own AWS resources in the account (brokers, Connect and
utility nodes, load balancers, EKS) add roughly $20 to $25 per day, estimated
from list prices for the smallest tier. Redpanda's charges come on top.

## Network and ports reference

```mermaid
flowchart LR
  LAPTOP["Your laptop<br/>make, terraform, rpk"]
  CLOUD["Redpanda Cloud API<br/>api.redpanda.com"]
  subgraph ACCT["Your AWS account, one region"]
    subgraph DEMO["Demo VPC 10.60.0.0/16"]
      HOST["EC2 host, public subnet<br/>TiDB, TiCDC, reporting,<br/>Prometheus, Grafana, load, tools"]
      AUR[("Aurora PostgreSQL<br/>private subnets")]
      MSK["Amazon MSK<br/>private subnets"]
    end
    subgraph RPVPC["Redpanda BYOC VPC, your CIDR"]
      DP["Data Plane API"]
      BR["Redpanda brokers"]
      PL["Four managed pipelines"]
    end
  end
  LAPTOP -- "SSH 22, from admin_cidr" --> HOST
  LAPTOP -- "HTTPS" --> CLOUD
  LAPTOP -- "HTTPS, or an SSH tunnel through the host" --> DP
  HOST -- "5432 TLS" --> AUR
  HOST -- "9094 mutual TLS" --> MSK
  HOST -- "SASL over TLS" --> BR
  PL -- "5432 TLS" --> AUR
  PL -- "9094 mutual TLS" --> MSK
  PL -- "TiDB 4000, reporting 15433" --> HOST
  PL --- BR
  DEMO ===|"VPC peering"| RPVPC
```

### Security groups

| Group | Inbound | From |
|---|---|---|
| Host | 22/tcp (SSH) | `admin_cidr` only |
| Host | 4000/tcp (TiDB), 15433/tcp (reporting) | The BYOC VPC CIDR (only with `byoc_network_id`) |
| Aurora | 5432/tcp | The host's security group; the BYOC VPC CIDR |
| MSK | 9094/tcp (TLS with client authentication) | The host's security group; the BYOC VPC CIDR |

The host may connect out anywhere (image pulls, apt). The private subnets
have no route to the internet.

### Routes

| Route table | Destination | Target |
|---|---|---|
| Demo public (the host's subnet) | `0.0.0.0/0` | Internet gateway |
| Demo public | BYOC VPC CIDR | Peering connection |
| Demo main (the private subnets) | BYOC VPC CIDR | Peering connection |
| Every Redpanda route table tagged `Name=network-<network-id>` | Demo VPC CIDR | Peering connection |

### What listens where

On the host (all in Docker):

| Port | Service | Bound to |
|---|---|---|
| 22 | SSH | Public IP, open to `admin_cidr` only |
| 4000 | TiDB SQL | 127.0.0.1; in BYOC mode also the host's private IP |
| 15433 | Reporting PostgreSQL | 127.0.0.1; in BYOC mode also the host's private IP |
| 3000 | Grafana | 127.0.0.1 (use `make tunnel`) |
| 9090 | Prometheus | 127.0.0.1 |
| 10080 | TiDB status | 127.0.0.1 |
| 8300 | TiCDC API | 127.0.0.1 |
| 4199 | `legacy-producer` HTTP (metrics), while load runs | 127.0.0.1 |
| 8080 | Redpanda Console | 127.0.0.1, self-managed mode only |
| 19092, 19644 | Redpanda Kafka API and Admin API (`redpanda-0`) | 127.0.0.1, self-managed mode only |
| 4195 to 4198 | Pipeline HTTP (metrics, readiness) | 127.0.0.1, self-managed mode only |

Elsewhere:

| Endpoint | Port | Notes |
|---|---|---|
| Aurora writer endpoint | 5432 | `sslmode=require` |
| MSK bootstrap brokers | 9094 | TLS; the client certificate `CN=tidb-cdc-connect` is required |
| BYOC Kafka API | from the Cloud API (`seed_brokers`) | SASL SCRAM-SHA-256 over TLS. The brokers advertise port 30092. |
| BYOC Data Plane API | 443 | HTTPS, with the rpk Cloud token |

### Who reaches what

| From | To | Used by |
|---|---|---|
| Laptop | Host, SSH 22 | `deploy/push.sh`, `deploy/byoc.sh`, `make ssh`, `make tunnel` |
| Laptop | Redpanda Cloud API, 443 | `deploy/byoc.sh`: the cluster, its state, brokers and Data Plane API URL |
| Laptop | Data Plane API, 443 | `deploy/byoc.sh`: user, ACLs, secrets, pipelines. Through an SSH tunnel to the host when the laptop cannot reach it. |
| Host | Aurora 5432 | `loadgen`, `tools`, `deploy/up-aws.sh`, `deploy/reset-aws.sh`, `make sql-aurora` |
| Host | MSK 9094 | `legacy-producer`, `verify.py`, `make mtls-proof`, the Kafka CLI in the up and reset scripts |
| Host | BYOC brokers | The TiCDC changefeed, topic creation, `verify.py`, rpk for replay, logs and reset |
| BYOC pipelines | Aurora 5432 | `cdc-aurora`, as `cdc_reader` |
| BYOC pipelines | MSK 9094 | `msk-ingest`, with the client certificate |
| BYOC pipelines | Host private IP 4000 | `apply-tidb`, `msk-ingest`, as `connect_apply` |
| BYOC pipelines | Host private IP 15433 | `fanout-reporting`, as `reporting_writer` |

## Security limitations of this demo

- TiDB's `root` user has no password. In BYOC mode TiDB's port 4000 is open
  to the BYOC VPC CIDR only, and the managed pipelines use `connect_apply`.
  Set a root password before loading anything but demo data.
- Reporting PostgreSQL is reached without TLS over the peering.
- In the TiCDC changefeed's sink URI, the SASL password is part of the URI.
  It stays inside the host.
- Grafana allows anonymous read access. It is reached only through the SSH
  tunnel.
- SSH is open to `admin_cidr` only.
- Terraform state is local and contains secrets.

## If something fails

| Symptom | Cause and fix |
|---|---|
| `push.sh` waits at `waiting for the host to finish bootstrapping` for more than a few minutes | SSH cannot reach the host: `admin_cidr` does not match your public IP. Update it and run `terraform -chdir=terraform apply`. |
| `cluster <id> is <state>; wait for STATE_READY` | The BYOC cluster is still being created or changed. Wait and run `make byoc-up` again. |
| `no BYOC cluster: set byoc_cluster_id ...` | `byoc_cluster_id` is empty. Set it and run `make aws-up` again. |
| Dial timeouts to the BYOC brokers' advertised port 30092 from the host | A route is missing in one of the Redpanda route tables. `terraform/byoc.tf` adds one to every table tagged `Name=network-<network-id>`; run `make aws-up` again and check the network ID. |
| `pipeline error for a minute` | `make byoc-logs P=<pipeline>` shows why. |
| `replication slot tidbcdc_ingest is still in use` | A managed `cdc-aurora` still reads the slot. `make byoc-delete`, then retry. |

More problems and their fixes: [TROUBLESHOOTING.md](TROUBLESHOOTING.md).

## Related documents

- [SETUP.md](SETUP.md): the one-time prerequisites.
- [DEMO.md](DEMO.md): presenting the demo on BYOC.
- [BENCHMARKS.md](BENCHMARKS.md): measurements on AWS.
- [TROUBLESHOOTING.md](TROUBLESHOOTING.md): problems and fixes.
- [FAQ.md](FAQ.md): questions about deployment options, networking and
  support.
- [ARCHITECTURE.md](ARCHITECTURE.md): each hop and its delivery rules.
- [DEMO-SELF-MANAGED.md](DEMO-SELF-MANAGED.md): the eight-act talk track for
  the self-managed mode.
