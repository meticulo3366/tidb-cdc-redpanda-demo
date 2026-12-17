# TiDB CDC with Redpanda BYOC on AWS

An Aurora PostgreSQL ledger and existing Amazon MSK event streams feed TiDB
continuously, and TiDB feeds a downstream reporting database. Every hop is a
declarative Redpanda Connect pipeline or TiDB's own TiCDC changefeed, with
Redpanda as the durable, replayable log between them. The pipelines run as
managed Redpanda Connect pipelines on Redpanda BYOC, in your own AWS account,
next to the real Aurora and MSK services.

## What it proves

| Claim | How it is shown | Verified on AWS, 2026-12-17 |
|---|---|---|
| Zero loss | `make verify` counts every row in Aurora, the MSK topic, TiDB and reporting, compares content fingerprints computed inside each database, and checks the masking rules. `make verify-negative` shows it catches a one-cent change made behind the pipelines' back. | BYOC: PASS after 120 s of load at 1,000 TPS. 5,968,473 rows fingerprinted across Aurora/MSK, TiDB and reporting; nothing lost, duplicated or altered. |
| Measured per-row latency | Every row carries its source commit time and the time each database applied it. Percentiles come from the rows, not from estimates. | BYOC, Aurora to TiDB under load: p50 182 ms, p99 313 ms (27,621 transactions in a 30 s window). |
| Bulk load, then streaming | `cdc-aurora` snapshots the 1.62M-row seed, then streams from the replication slot. | BYOC: 1.62M rows into TiDB in 68 s (23.7k rows/s). |
| Cloud throughput and latency | `make bench` times the snapshot, runs sustained CDC with per-hop latency from the rows, times a re-apply into TiDB from offset 0 and measures raw produce on the BYOC cluster. | BYOC: 7,062 row changes/s sustained, all the 2-vCPU Aurora writer could commit, at p99 618 ms Aurora to TiDB; 3.8M changes re-applied into TiDB at 22.7k changes/s; produce p99 10 ms at the tier's rated 20 MB/s and 68 MB/s from one producer, `acks=all`. [docs/BENCHMARKS.md](docs/BENCHMARKS.md) |
| Pipelines scale with sources, not tables | The CDC pipeline is generated from the Aurora catalog. The apply and fanout pipelines route by message headers, so new tables add topics, not pipelines. | Self-managed on the EC2 host: after adding 200 tables, 206 tables and 6.39M rows verified, still four pipelines. |
| Failure drills | Self-managed: `make chaos` kills pipelines, a broker and TiDB under load, then verifies. BYOC: `make bench-drill` restarts every managed pipeline and TiDB under load, then verifies; `make byoc-restart` stops and starts one managed pipeline; `make byoc-replay` rewinds and re-applies reporting. | BYOC drill: PASS, 11,913,099 rows fingerprinted after every managed pipeline and TiDB were restarted under load. Self-managed on the EC2 host: Acts 2 to 8 of `make test` passed, failure drills included. |
| Mutual TLS to existing MSK | `make mtls-proof` connects without and with the client certificate. | Against Amazon MSK: refused at the TLS handshake without a client certificate, accepted with it. |

The BYOC figures came from the smallest BYOC tier on AWS Graviton (three
brokers), one `m7g.4xlarge` EC2 host, an Aurora `db.r7g.large` writer and MSK
on 3 x `kafka.t3.small`. Per-row latency across systems includes any clock
skew between Aurora and the host. The cloud benchmark results (snapshot
rate, sustained CDC throughput and per-hop latency, backfill, raw produce,
the BYOC failure drill) and how to reproduce them are in
[docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Architecture

```mermaid
flowchart LR
  subgraph CLOUD["Redpanda Cloud control plane"]
    CP["Cluster, Connect page,<br/>secrets, pipeline logs and metrics"]
  end
  subgraph ACCT["Your AWS account, one region"]
    subgraph BYOC["Redpanda BYOC VPC"]
      subgraph RP["Redpanda brokers"]
        TA["aurora.ledger.*"]
        TT["tidb.ledger.*"]
      end
      CDC["cdc-aurora"]
      APPLY["apply-tidb"]
      INGEST["msk-ingest"]
      FAN["fanout-reporting"]
    end
    subgraph DEMO["Demo VPC 10.60.0.0/16"]
      AUR[("Aurora PostgreSQL")]
      MSK["Amazon MSK<br/>mutual TLS"]
      subgraph HOST["EC2 host, Docker"]
        LOAD["pgbench loadgen,<br/>legacy-producer"]
        TIDB[("TiDB<br/>PD, TiKV, TiDB")]
        TICDC["TiCDC changefeed"]
        REP[("Reporting PostgreSQL")]
        OBS["Prometheus, Grafana,<br/>verify, scoreboard"]
      end
    end
  end
  LOAD --> AUR
  LOAD --> MSK
  AUR -- "logical replication" --> CDC --> TA --> APPLY -- "upsert and delete" --> TIDB
  MSK -- "client certificate" --> INGEST -- "insert or ignore" --> TIDB
  TIDB --> TICDC -- "SASL over TLS" --> TT --> FAN -- "PII masked" --> REP
  CP -. "manages" .-> BYOC
  DEMO <-. "VPC peering" .-> BYOC
```

- **Aurora PostgreSQL and Amazon MSK** are real AWS services, created by
  Terraform in a demo VPC.
- **Redpanda BYOC** runs the brokers and the four pipelines in its own VPC in
  the same account. The pipelines appear in Redpanda Cloud on the cluster's
  Connect page. Their credentials come from the cluster's secrets store.
- **One EC2 host** runs TiDB (PD, TiKV, TiDB, TiCDC), the reporting
  PostgreSQL database, Prometheus and Grafana, the load generators and the
  tools (`factory.py`, `verify.py`, `scoreboard.py`).
- **VPC peering** joins the two VPCs. The managed pipelines reach Aurora
  (5432), MSK (9094), TiDB (4000) and reporting (15433) over it. TiCDC on the
  host writes its changefeed to the BYOC brokers with SCRAM-SHA-256 over TLS.

How each hop works, and why its delivery rules give correct target tables, is
in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Fixed names (services,
topics, tables, variables) are in [docs/DESIGN.md](docs/DESIGN.md).

## Ways to run it

The `.env` of a checkout selects the mode: it sets `DEMO_MODE`, and
`COMPOSE_FILE` for Docker Compose. On the main path your laptop checkout needs
no `.env`; `deploy/push.sh` and `deploy/byoc.sh` write the host's.

| Mode | Redpanda and the pipelines | Sources | Use it to | Start with |
|---|---|---|---|---|
| `byoc` (main) | Managed pipelines on your Redpanda BYOC cluster | Aurora and MSK on AWS | Run the production shape: managed pipelines in your account against real AWS services. Measure cloud performance. | `make aws-up`, then `make byoc-up` |
| `aws` (self-managed) | Three brokers and the four pipelines in Docker on the EC2 host; needs `license/redpanda.license` | Aurora and MSK on AWS | Run the full automated walkthrough (`make test`), including the chaos drills that kill local brokers and pipelines, the 200-table scale act and replay. | `make aws-up`, then `make aws-self-managed` |
| `local` | Everything in Docker on a laptop; needs the license | Containers standing in for Aurora (`postgres:17`) and MSK (`apache/kafka:4.1.1` with mutual TLS) | Change and test pipelines without cloud resources. Not for performance figures. | `make local` ([local/README.md](local/README.md)) |

## Quick start

From the repository root on your laptop. First do the one-time setup in
[docs/SETUP.md](docs/SETUP.md): tools, AWS credentials, the SSH key
`~/.ssh/tidb-cdc-demo`, a Redpanda BYOC cluster in the same AWS account and
region, and `terraform/terraform.tfvars`.

```bash
make aws-up        # terraform apply (asks to confirm), then copy the repo to the EC2 host
make byoc-up       # Kafka user and ACLs, fresh data, secrets, the four managed pipelines
make byoc-verify   # 120 s of load at 1,000 TPS, then verify every row
make byoc-status   # states of the managed pipelines
make tunnel        # Grafana on http://localhost:3000 (Ctrl-C to close)
make aws-down      # delete the managed pipelines, then terraform destroy
```

- `make aws-up` creates the VPC, Aurora, MSK, an AWS Private CA for the MSK
  client certificate, the EC2 host and the peering to the BYOC VPC. MSK takes
  25 to 35 minutes.
- `make byoc-up` takes about 6 to 8 minutes. It resets the demo data each
  time it runs.
- `make aws-down` leaves the BYOC cluster in place. Delete it in Redpanda
  Cloud, then run the `rpk cloud byoc aws destroy --redpanda-id=<cluster-id>`
  command that Redpanda Cloud shows, to remove its AWS resources.

The demo stack costs about $42 per day at AWS list prices. The BYOC cluster's
own AWS resources add roughly $20 to $25 per day by estimate, plus Redpanda's charges.
The full walkthrough, every command and the teardown are in
[docs/DEPLOY.md](docs/DEPLOY.md). What to show and say is in
[docs/DEMO.md](docs/DEMO.md). To run a proof of concept against your own
Aurora, TiDB and MSK, follow
[docs/PROOF-OF-CONCEPT.md](docs/PROOF-OF-CONCEPT.md): the commands above
build and reset a demo stack, and must never point at real systems.

## Documentation map

| Document | What it covers |
|---|---|
| [docs/SETUP.md](docs/SETUP.md) | One-time setup: tools, AWS credentials, SSH key, the BYOC cluster, Terraform variables |
| [docs/DEPLOY.md](docs/DEPLOY.md) | Deploying, verifying, running the benchmarks, operating, switching modes and tearing down on AWS, with costs |
| [docs/DEMO.md](docs/DEMO.md) | The demo on Redpanda BYOC: what to show, what to run, what to say |
| [docs/PROOF-OF-CONCEPT.md](docs/PROOF-OF-CONCEPT.md) | A proof of concept with your platform team and PingCAP: who does what, the setup on your own Aurora, TiDB and MSK, success criteria, and what never to run against real systems |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | Cloud benchmark results and how to reproduce them |
| [docs/TROUBLESHOOTING.md](docs/TROUBLESHOOTING.md) | Symptoms and fixes, from Terraform to managed pipelines |
| [docs/FAQ.md](docs/FAQ.md) | Questions about networking, mutual TLS to MSK, secrets, sizing and deployment options |
| [docs/VERIFICATION.md](docs/VERIFICATION.md) | How `verify.py` proves zero loss, and how latency is measured |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Each hop, its configuration, and the ordering and delivery rules |
| [docs/DESIGN.md](docs/DESIGN.md) | The design contract: services, ports, topics, tables, variables |
| [docs/DEMO-SELF-MANAGED.md](docs/DEMO-SELF-MANAGED.md) | The 8-act walkthrough for self-managed and laptop modes (`make demo`, `make test`) |
| [local/README.md](local/README.md) | Laptop mode: everything in Docker with Aurora and MSK stand-ins |
| [license/README.md](license/README.md) | Getting and placing the Redpanda license for self-managed and laptop modes |
| [CLAUDE.md](CLAUDE.md) | Notes for maintainers and coding agents: layout, checks, rules, gotchas |

## Project layout

```
.
├── Makefile                     every command (make help); laptop targets drive AWS and BYOC
├── docker-compose.yml           the host stack, compose project tidbcdc
├── .env.example                 settings and their defaults; .env selects the mode
├── terraform/                   AWS stack: VPC, Aurora, MSK, Private CA, EC2 host; byoc.tf peers the BYOC VPC
├── deploy/
│   ├── push.sh                  laptop: copy the repo to the host, build the MSK client certificate, write the host .env
│   ├── byoc.sh                  laptop: Kafka user, ACLs, secrets and the managed pipelines on BYOC
│   ├── bench.sh                 laptop: run the cloud benchmarks on the host
│   ├── render-pipelines.sh      render connect/*.yaml for Redpanda Cloud (with render-pipelines.awk)
│   ├── docker-compose.byoc.yml  host override for BYOC mode
│   ├── up-aws.sh                host: bring the stack up against Aurora and MSK
│   └── reset-aws.sh             host: fresh start, including Aurora, MSK and the BYOC topics
├── connect/                     Redpanda Connect pipelines, the cdc-aurora template, unit tests
├── tools/                       factory.py, verify.py, scoreboard.py and their image
├── scripts/                     walkthrough, chaos, scale, benchmarks, mTLS proof, topic and changefeed setup
├── sql/                         Aurora, TiDB and reporting schemas; the Aurora seed
├── load/                        pgbench scripts for the Aurora load
├── config/                      TiDB, TiCDC, Prometheus and Grafana configuration; generated/ is factory output
├── docs/                        guides and reference (see the documentation map)
├── local/                       laptop mode: Aurora and MSK stand-ins, up.sh, gen-certs.sh
├── license/                     README.md; your Redpanda license goes here (git-ignored)
├── certs/generated/             MSK client certificate material and generated BYOC passwords (git-ignored)
└── .github/workflows/ci.yml     pipeline lint and tests, script and compose checks, secret check, Terraform validate
```

## Secrets and state

Nothing secret is committed. The files below are git-ignored, and the rest
live outside the repository. CI fails if a license, certificate, key,
`.env`, `.env.byoc`, Terraform state or `terraform.tfvars` is tracked.

| What | Where | Holds |
|---|---|---|
| Terraform state | `terraform/terraform.tfstate` on your laptop | Aurora passwords and the MSK client private key. Keep it safe, or move it to a remote backend. |
| Terraform variables | `terraform/terraform.tfvars` | Your public IP, the BYOC cluster and network IDs |
| Generated BYOC passwords | `certs/generated/byoc.env` on your laptop | The `tidb-cdc` Kafka user, the TiDB `connect_apply` user and the reporting users |
| Host settings | `.env` (mode 600) and `.env.byoc` on the EC2 host | Endpoints and passwords for that host's mode |
| MSK client certificate | `certs/generated/` on the host | Built by `deploy/push.sh` from Terraform outputs |
| Pipeline credentials | The BYOC cluster's secrets store, scope Redpanda Connect | Referenced from the pipelines as `${secrets.NAME}` |
| Redpanda Cloud token | rpk's configuration on your laptop (`rpk cloud login`) | Never copied to the host |
| Redpanda license | `license/redpanda.license` | Self-managed and laptop modes only; BYOC needs no file |

Rendered and generated files (`connect/generated/`, `config/generated/`,
`deploy/rendered/`) are git-ignored too.

## Demo versus production

| In this demo | In production |
|---|---|
| One PD, one TiKV with one replica, one TiDB server and one TiCDC node on one EC2 host | A production TiDB topology, or TiDB Cloud, sized with PingCAP |
| Reporting is PostgreSQL in a container, reached without TLS over the peering | RDS PostgreSQL or Redshift, with TLS |
| TiDB `root` has no password; in BYOC mode port 4000 is open to the BYOC VPC CIDR only, and the managed pipelines use `connect_apply` | Authentication and least-privilege users on every database |
| One Aurora writer, MSK on 3 x `kafka.t3.small`, the smallest BYOC tier | Each service sized for the workload |
| Topics keep 24 hours, so a replay re-applies at most the last 24 hours | Retention, or Tiered Storage, that covers how far back you need to rebuild |
| Grafana with anonymous read access through an SSH tunnel, no alerting | Alerts on consumer lag, replication slot lag, TiCDC checkpoint lag and stalled partitions |
| MSK client certificate issued once by Terraform, valid 90 days | Automated certificate rotation |
| Terraform state in a local file | A remote, encrypted backend with locking |
| Schema changes need a factory run and hand-applied target DDL | A schema-change runbook for each source and target |

## License

No license has been chosen yet for the code in this repository. The container
images it runs are under their own licenses. Self-managed and laptop modes
need a Redpanda Enterprise license that includes Redpanda Connect, because
`postgres_cdc` is an Enterprise component. That license is never stored in
this repository; see [license/README.md](license/README.md).
