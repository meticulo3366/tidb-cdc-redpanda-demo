# CLAUDE.md

Notes for Claude Code, and for any new maintainer, picking up this project.
Read [README.md](README.md) first, then [docs/DESIGN.md](docs/DESIGN.md) (the
fixed names) and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (the delivery
rules).

## What this is

A continuous change data capture demo on AWS. Aurora PostgreSQL and an
existing Amazon MSK topic feed TiDB, and TiDB feeds a reporting PostgreSQL
database. Four Redpanda Connect pipelines (`cdc-aurora`, `apply-tidb`,
`msk-ingest`, `fanout-reporting`) and TiDB's TiCDC changefeed carry the
changes, with Redpanda as the log in between. On the main path the pipelines
run as managed pipelines on a Redpanda BYOC cluster in the same AWS account.
One EC2 host runs TiDB, TiCDC, reporting, Prometheus and Grafana, the load
generators and the tools. `tools/verify.py` proves that every row matches
across all databases.

## Modes and how .env selects them

The repository-root `.env` of a checkout sets `DEMO_MODE`, and `COMPOSE_FILE`
for Docker Compose. `scripts/lib.sh` loads it, and `require_mode` stops a
script that does not fit the mode. The Makefile reads `DEMO_MODE` too.

| `DEMO_MODE` | Written by | `COMPOSE_FILE` | Where it runs |
|---|---|---|---|
| `byoc` (main) | `deploy/byoc.sh`, which writes `.env.byoc` on the host and merges it into `.env` | `docker-compose.yml:deploy/docker-compose.byoc.yml` | EC2 host; Redpanda and the pipelines on BYOC |
| `aws` | `deploy/push.sh` (no flag) | `docker-compose.yml` | EC2 host; three brokers and the pipelines in Docker; needs the license |
| `local` | `local/up.sh` | `docker-compose.yml:local/docker-compose.local.yml` | Laptop; Aurora and MSK stand-ins in Docker; needs the license |

- The laptop checkout on the main path has no `.env`. Laptop-side targets
  read Terraform outputs instead.
- `deploy/push.sh` rewrites the host `.env` on every run, then re-applies
  `.env.byoc` if it exists, so a BYOC host stays in BYOC mode.
  `deploy/byoc.sh delete` removes `.env.byoc`, so the next `deploy/push.sh`
  goes to `aws` mode.
- `deploy/docker-compose.byoc.yml` scales the local brokers, Console and the
  four local pipelines to 0, publishes TiDB 4000 and reporting 15433 on the
  host's private IP, and points `redpanda-init`, the TiCDC sink and the tools
  at the BYOC brokers (SCRAM-SHA-256 over TLS).
- `local/up.sh` refuses to run where `.env` says `aws` or `byoc`.
- Laptop mode was verified on 2026-12-16, before the files moved into
  `local/`. It has not been re-run since.

## Layout: where to change what

| To change | Edit |
|---|---|
| AWS resources, ports, security groups, peering | `terraform/*.tf` (`byoc.tf` for the BYOC peering and routes, `network.tf` for security groups) |
| What gets copied to the host, the host `.env`, MSK trust | `deploy/push.sh` |
| BYOC user, ACLs, secrets, pipeline creation, CPU requests | `deploy/byoc.sh` |
| How local pipelines become Redpanda Cloud pipelines | `deploy/render-pipelines.sh` and `deploy/render-pipelines.awk` |
| Host bring-up and fresh start on AWS | `deploy/up-aws.sh`, `deploy/reset-aws.sh` |
| BYOC-mode compose overrides | `deploy/docker-compose.byoc.yml` |
| Services, images, resource limits, pipeline environment | `docker-compose.yml` |
| A pipeline | `connect/<name>.yaml`; for `cdc-aurora`, `connect/templates/cdc-aurora.yaml.tmpl` (`connect/generated/` is output) |
| Pipeline unit tests | `connect/tests/` |
| Table discovery, topics list, scale tables | `tools/factory.py` |
| The zero-loss check | `tools/verify.py` |
| The live view | `tools/scoreboard.py` |
| Walkthrough, chaos, scale, mTLS proof, benchmarks | `scripts/demo.sh`, `chaos.sh`, `scale.sh`, `mtls-proof.sh`, `bench.sh` (laptop wrapper: `deploy/bench.sh`) |
| Topic creation, the TiCDC changefeed | `scripts/create-topics.sh`, `scripts/create-changefeed.sh`, `config/ticdc/changefeed.toml` |
| Schemas and seed | `sql/aurora/`, `sql/tidb/`, `sql/reporting/` |
| Aurora load | `load/run.sh` and `load/*.sql` |
| TiDB, Prometheus, Grafana configuration | `config/tidb/`, `config/prometheus/`, `config/grafana/` |
| Laptop mode | `local/` |
| Settings and defaults | `.env.example` |
| CI | `.github/workflows/ci.yml` |

## Everyday commands

On the laptop, from the repository root (they use Terraform outputs and SSH):

| Command | Does |
|---|---|
| `make aws-up` | `terraform apply`, then `deploy/push.sh --sync` |
| `make aws-sync` | Copy code changes to the host; keeps its mode |
| `make byoc-up` | Fresh start on BYOC: user and ACLs, reset, secrets, four managed pipelines |
| `make byoc-verify` | `LOAD_SECONDS` (120) of load at `LOAD_TPS` (1000), then `make verify` on the host |
| `make byoc-status` | Managed pipeline states |
| `make byoc-restart P=<pipeline>` | Stop and start one managed pipeline |
| `make byoc-replay` | Stop `fanout-reporting`, rewind its group on BYOC, start it |
| `make byoc-logs [P=<pipeline>]` | Recent managed-pipeline logs |
| `make byoc-delete` | Delete the managed pipelines and remove `.env.byoc`; the next `deploy/push.sh` puts the host in `aws` mode |
| `make bench`, `make bench-cdc`, `make bench-backfill`, `make bench-produce` | Cloud benchmarks ([docs/BENCHMARKS.md](docs/BENCHMARKS.md)) |
| `make bench-drill` | BYOC failure drill: restart every managed pipeline and TiDB under load, then verify |
| `make aws-self-managed` | Switch the host to self-managed mode (`deploy/push.sh`) |
| `make ssh`, `make tunnel` | Shell on the host; Grafana on :3000 (Console on :8080 in self-managed mode) |
| `make aws-down` | Delete the managed pipelines, then `terraform destroy` |

On the host (`make ssh`), in `~/tidb-cdc-redpanda-demo`:

| Command | Does |
|---|---|
| `make verify`, `make verify-negative` | Zero-loss check; negative control (run with the load stopped) |
| `make load`, `make load-stop` | Load on Aurora (pgbench) and MSK (`legacy-producer`) |
| `make mtls-proof` | MSK refuses a client without a certificate, accepts one with it |
| `make sql-tidb`, `make sql-aurora`, `make sql-reporting` | SQL shells |
| `make scoreboard` | Live view. In BYOC mode only its latency percentiles work; rates and lag read local pipeline metrics |
| `make test`, `make demo`, `make chaos`, `make scale` | Self-managed mode only (they need the pipelines in Docker) |

In BYOC mode, `make test`, `make demo`, `make chaos`, `make scale`, `make
logs`, `make replay-reporting` and `make reset` refuse with a pointer to the
laptop-side command. Grafana's pipeline panels are empty in BYOC mode; the
managed pipelines' metrics are in Redpanda Cloud.

Switching modes: `make byoc-delete`, then `make aws-self-managed`, then
`make reset` on the host (it clears the TiCDC changefeed that still points
at BYOC); `make byoc-up` goes back to BYOC from a fresh start. After
changing a pipeline in `connect/`, run `make aws-sync`, then `make byoc-up`.

## How to check a change before committing

These are the CI checks. None of them touches AWS or Redpanda Cloud.

```bash
for f in scripts/*.sh local/*.sh deploy/*.sh load/*.sh sql/*/*.sh; do bash -n "$f"; done
python3 -m py_compile tools/*.py

# Compose configuration for each mode, with the placeholder values CI uses
export AURORA_HOST=aurora.example.internal MSK_BROKERS=b-1.msk.example.internal:9094
docker compose -f docker-compose.yml config --quiet
docker compose -f docker-compose.yml -f local/docker-compose.local.yml config --quiet
HOST_PRIVATE_IP=10.60.0.10 BYOC_BROKERS=seed.example:9092 BYOC_USER=u BYOC_PASSWORD=p \
  docker compose -f docker-compose.yml -f deploy/docker-compose.byoc.yml config --quiet

make lint                          # every Connect pipeline (Docker)
make test-pipelines                # pipeline unit tests (Docker)
deploy/render-pipelines.sh --lint  # render for Redpanda Cloud, then lint the output

terraform -chdir=terraform fmt -check -recursive
terraform -chdir=terraform init -backend=false -input=false
terraform -chdir=terraform validate

# No secret material tracked (must print nothing)
git ls-files | grep -E '(\.license$|\.pem$|\.key$|\.crt$|^\.env$|^\.env\.byoc$|tfstate|terraform\.tfvars$|^license/[^R])'
```

- `make lint` and `deploy/render-pipelines.sh` include `cdc-aurora` only when
  `connect/generated/cdc-aurora.yaml` exists. CI renders it from the template
  with `sed` first; copy that step from `.github/workflows/ci.yml`.
- For a change in behaviour, the real check is a live run: `make byoc-up`,
  then `make byoc-verify`, on a deployment you have been told you may use.

## Rules

- **This repository is public.** Never write an end customer's name, AWS
  account IDs, IP addresses or hostnames of a live deployment, Redpanda
  cluster or network IDs, tokens or passwords. Use placeholders such as
  `<cluster-id>` and `<network-id>`. No deal framing, no internal Redpanda
  facts such as pricing or support staffing, no emoji.
- **Never commit** a license, certificates or keys, `.env`, `.env.byoc`,
  `certs/generated/`, Terraform state or `terraform.tfvars`. `git status`
  before every commit.
- **Credentials stay in environment variables or git-ignored files.** Never
  put one on a command line, in a log line or in a script's output. Follow
  the pattern in the scripts: files for `curl` (`-H @file`, `--data @file`)
  and `scp`, `-e NAME` without a value for `docker run`, `PGPASSWORD` for
  `psql`.
- **The Redpanda Cloud token never goes to the host.** `deploy/byoc.sh` reads
  it from rpk's configuration and calls the Cloud and Data Plane APIs from the
  laptop (through an SSH tunnel when the Data Plane API is private).
- **Ask before anything that changes cloud resources.** `make aws-up`,
  `make aws-down`, `make byoc-*`, `make bench*`, `make aws-sync`, `make
  aws-self-managed`, any `deploy/*.sh`, `terraform apply` or `destroy`, and
  commands on the host all change real resources or cost money. Run them only
  with the user's go-ahead. Reading code, `bash -n`, `make help` and the
  checks above are fine.
- **Never point the demo's lifecycle commands at a real system.** `make
  byoc-up` runs `deploy/reset-aws.sh`, which drops Aurora's `public` schema,
  the slot, the publication and the CDC role, and deletes MSK and BYOC
  topics. `make load` deletes rows. A proof of concept on someone's own
  Aurora, TiDB and MSK is built by hand, as in
  [docs/PROOF-OF-CONCEPT.md](docs/PROOF-OF-CONCEPT.md); keep that guide in
  step when a pipeline, a column convention or a secret name changes.
- **Keep pipeline variable names in step with `deploy/render-pipelines.sh`.**
  Connection variables (`AURORA_DSN`, `TIDB_DSN`, `REPORTING_DSN`,
  `MSK_BROKERS`, `MSK_CA_PEM`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM`)
  are listed in `SECRET_VARS` and become `${secrets.NAME}`. A new one must be
  added there, given a value in `deploy/byoc.sh` (it stops with `no value for
  secret`), added to `LINT_ENV` in the Makefile, and passed in
  `docker-compose.yml`. Any other `${NAME:default}` becomes its default when
  rendered; a `${NAME}` with no default is an error.
- Tuning values in `.env` (for example `APPLY_BATCH_COUNT`) do not reach the
  managed pipelines: rendering keeps the defaults written in the YAML. To tune
  a managed pipeline, change the default in `connect/`, then `make aws-sync`
  and `make byoc-up`.

## Where state lives

| State | Location |
|---|---|
| Terraform state, with Aurora passwords and the MSK client key | `terraform/terraform.tfstate` on the laptop (local backend) |
| Terraform variables | `terraform/terraform.tfvars` on the laptop |
| Generated BYOC passwords (`tidb-cdc` Kafka user, TiDB `connect_apply`, reporting users) | `certs/generated/byoc.env` on the laptop; created once, reused by every `make byoc-up` |
| Host settings | `~/tidb-cdc-redpanda-demo/.env` (600) and `.env.byoc` on the host |
| MSK client certificate and trust roots | `certs/generated/` on the host, written by `deploy/push.sh` |
| Pipeline credentials | The BYOC cluster's secrets store (scope Redpanda Connect), written by `deploy/byoc.sh` |
| Managed pipelines, Kafka user, ACLs, topics, consumer groups | The BYOC cluster |
| Replication slot `tidbcdc_ingest`, publication `pglog_stream_tidbcdc_ingest` | Aurora |
| TiCDC changefeed `ledger-to-redpanda` and all host data | Docker volumes on the host |
| Redpanda Cloud token | rpk's configuration on the laptop |
| Rendered pipelines | `deploy/rendered/` (git-ignored), on the host when `deploy/byoc.sh` renders them |

## Gotchas

Details and more fixes: [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md).

- Containers run as non-root users. On Linux, bind-mounted files and
  directories must be readable: `deploy/push.sh` sets 755 on
  `certs/generated` and 644 on its files and the license; only `.env` is 600.
  macOS Docker Desktop hides this.
- The full system CA bundle (about 170 KB) is too large for one environment
  variable. MSK trust uses only the Amazon and Starfield roots.
- The RDS master user is not a superuser: `deploy/reset-aws.sh` grants itself
  `cdc_reader` before `DROP OWNED BY`.
- The replication slot keeps WAL until `cdc-aurora` confirms it. Delete the
  managed pipelines before tearing down (`make aws-down` does), or the slot
  holds Aurora storage. `deploy/reset-aws.sh` refuses while the slot is
  active.
- TiCDC replicates DDL one statement at a time behind a barrier: 200 `CREATE
  TABLE` statements take about 7 minutes, and consumer lag reads 0 meanwhile.
  `scripts/scale.sh` waits (`changefeed_catch_up` in `scripts/lib.sh`) and
  restarts a changefeed whose checkpoint stops for 60 s. `verify.py` counts a
  hop as drained only after the TiCDC checkpoint passes the start of the
  check, and retries transient Kafka errors such as
  `NOT_LEADER_FOR_PARTITION`.
- TiCDC cannot create topics on Redpanda. Topics are pre-created from
  `config/generated/topics.txt`.
- A dial timeout from the demo VPC to the BYOC brokers' advertised port 30092
  means a route is missing in one of the Redpanda route tables.
  `terraform/byoc.tf` routes all of them; the brokers answer from subnets on
  the VPC's main route table.
- AWS SSO credentials expire: export new ones. The rpk cloud token lasts a
  few hours: `deploy/byoc.sh` says `run rpk cloud login`.
- SSH `connection reset` or timeouts: `admin_cidr` no longer matches your
  public IP (update `terraform.tfvars`, then `terraform apply`), or the laptop
  slept and the sessions died.
- A new managed pipeline can show `STATE_ERROR` briefly while it is
  scheduled. `make byoc-logs P=<name>` reads its logs from the cluster topic
  `__redpanda.connect.logs`.
- In BYOC mode the TiCDC sink URI contains the SASL password. It stays inside
  the host; do not print the changefeed configuration in shared output.

## Conventions

The delivery rules are explained in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Keep them when you change a
pipeline.

- **Pipeline YAML style.** A header comment states the hop, how it works and
  its delivery guarantee. Connection settings come from environment
  variables; tuning values are `${NAME:default}`. Comments explain why a
  setting has its value. Lint with Redpanda Connect 4.123.0.
- **One message per batch.** `apply-tidb` and `fanout-reporting` turn each
  input batch into one message and one SQL request, so a batch is
  acknowledged all or nothing.
- **Reject, never skip.** A batch that fails to translate or write is
  rejected, so its partitions stop and retry in order. No dead-letter topic
  that moves past a change, and an empty statement is an error.
- **Idempotent writes.** Every write is an upsert or a delete by primary key,
  with the last change per key inside a batch, so an at-least-once replay
  converges. No writes such as `balance = balance + x`.
- **Order per key.** Keys map to one partition; do not enable
  `unordered_processing` or add partitions to a topic with unconsumed
  changes.
- **Docs.** Plain, direct technical English, short sentences, sentence-case
  headings, relative links. Every command and path in a doc must exist in the
  code.
