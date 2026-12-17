# Questions teams ask about running this on AWS with Redpanda BYOC

This document answers the questions teams usually ask before they run change
data capture into and out of TiDB on AWS with Redpanda BYOC. It describes the
deployment in this repository: Aurora PostgreSQL and Amazon MSK as real AWS
services, the four pipelines as managed Redpanda Connect pipelines on a BYOC
cluster in the same account, and TiDB on one EC2 host. To set it up and run
it, see [SETUP.md](SETUP.md) and [DEPLOY.md](DEPLOY.md). Names of services,
topics, tables and variables follow [DESIGN.md](DESIGN.md).

Facts about Redpanda, AWS and PingCAP were checked against their
documentation on 2026-12-16. Facts about this deployment were observed on a
running deployment on 2026-12-17. Anything that could not be confirmed is
marked "confirm with your Redpanda team" (or with PingCAP, for TiDB Cloud).

## Common questions

**1. Can it connect to Amazon MSK with mTLS client certificates?**
Yes, and this deployment does. The managed `msk-ingest` pipeline reads MSK
with the `redpanda` input and presents a TLS client certificate
(`tls.client_certs`). The certificate and key are stored in the cluster's
Redpanda Cloud secrets store and referenced as
`${secrets.MSK_CLIENT_CERT_PEM}` and `${secrets.MSK_CLIENT_KEY_PEM}`. MSK
needs a provisioned cluster with TLS client authentication through AWS
Private CA (MSK Serverless supports IAM authentication only). The pipeline
needs a network path to the brokers on port 9094; here that is the VPC
peering in `terraform/byoc.tf`. See [mTLS to Amazon MSK](#mtls-to-amazon-msk).

**2. Which AWS account does it run in?**
The one you choose. A Redpanda BYOC cluster runs its data plane (brokers and
Connect pipelines) inside whichever AWS account you deploy it to. That can be
your account, or a service provider's account when a provider hosts it for
you. Redpanda's control plane manages the cluster from outside; streaming
data stays in that account. With BYOVPC, the account owner also creates and
owns the VPC, subnets and IAM roles the cluster uses. Self-managed Redpanda
Connect, run on your own compute, is the fallback when a managed data plane
is not acceptable. In this repository the BYOC cluster and the Terraform
stack are in the same account and region.

**3. Who supports it in production?**
Redpanda operates and supports BYOC and BYOVPC clusters and the managed
Redpanda Connect pipelines that run on them: provisioning, upgrades,
hotfixes, monitoring and incident response for the data plane. BYOVPC
requires Redpanda Premium support. PingCAP supports TiDB, TiCDC and TiDB
Cloud changefeeds. The AWS account owner supports Amazon MSK, Aurora and its
own VPC and IAM. See [Who supports what](#who-supports-what).

**4. How do I deploy it?**
[SETUP.md](SETUP.md) covers the one-time setup (tools, AWS credentials, the
BYOC cluster, Terraform variables); [DEPLOY.md](DEPLOY.md) covers `make
aws-up`, `make byoc-up`, `make byoc-verify`, switching modes and teardown.

## What runs where

```mermaid
flowchart LR
  subgraph CP["Redpanda Cloud control plane"]
    CTL["Cluster lifecycle, upgrades, monitoring"]
  end
  subgraph ACCT["Your AWS account, one region"]
    subgraph RPVPC["Redpanda BYOC VPC, managed by Redpanda"]
      BR["Redpanda brokers<br/>aurora.ledger.* and tidb.ledger.*"]
      P1["cdc-aurora"]
      P2["apply-tidb"]
      P3["msk-ingest"]
      P4["fanout-reporting"]
    end
    subgraph DEMO["Demo VPC, 10.60.0.0/16"]
      AUR[("Aurora PostgreSQL<br/>logical replication")]
      MSK["Amazon MSK<br/>mTLS on 9094"]
      subgraph HOST["EC2 host, Docker"]
        TIDB[("TiDB<br/>PD, TiKV, TiDB")]
        TICDC["TiCDC"]
        REP[("Reporting PostgreSQL")]
        LOAD["Load generators, verifier"]
      end
    end
  end
  AUR -- "pgoutput over TLS" --> P1 --> BR
  BR --> P2 -- "batched upsert and delete, port 4000" --> TIDB
  MSK -- "TLS client certificate" --> P3 --> TIDB
  TIDB --> TICDC -- "canal-json, TLS and SCRAM" --> BR
  BR --> P4 -- "upsert and delete, PII masked, port 15433" --> REP
  CTL -. "control and metadata only" .-> BR
  RPVPC ===|"VPC peering"| DEMO
```

| Piece | Where it runs | Created by |
|---|---|---|
| Aurora PostgreSQL 17, one `db.r7g.large` writer, `rds.logical_replication` on | Demo VPC, private subnets | `terraform/aurora.tf` |
| Amazon MSK 3.9.x, 3 x `kafka.t3.small`, TLS client authentication through AWS Private CA | Demo VPC, private subnets | `terraform/msk.tf` |
| Redpanda brokers | BYOC VPC | You, in Redpanda Cloud ([SETUP.md](SETUP.md)) |
| `cdc-aurora`, `apply-tidb`, `msk-ingest`, `fanout-reporting` | Managed Redpanda Connect pipelines on the BYOC cluster | `deploy/byoc.sh` (`make byoc-up`) |
| TiDB (PD, TiKV, TiDB), TiCDC, reporting PostgreSQL, Prometheus and Grafana, the load generators, the tools | Docker on one EC2 host in the demo VPC's public subnet | `terraform/host.tf`, `deploy/push.sh`, `deploy/up-aws.sh` |
| VPC peering, routes, security group rules for the BYOC CIDR | Both VPCs | `terraform/byoc.tf`, `terraform/network.tf` |

One pipeline serves each source or target, never each table. The pipelines
are the same YAML files the self-managed modes run, rendered for Redpanda
Cloud (see
[Rendering the pipelines](#rendering-the-pipelines-for-redpanda-cloud)).

## Deployment options

| | Redpanda BYOC | Redpanda BYOVPC | Self-managed Redpanda Connect |
|---|---|---|---|
| Who creates the VPC, subnets, routing, firewall | Redpanda, in your account, from a CIDR you choose | You, in advance (Redpanda's subnet and CIDR requirements apply; Redpanda provides Terraform modules) | You |
| Who creates the IAM roles | Redpanda's agent, one role per workload, scoped by published policies | You supply the agent identity and manage its permissions | You |
| Tiered Storage bucket | Redpanda | You | Not applicable (your Kafka cluster) |
| Who operates the cluster and pipelines | Redpanda: deployment, upgrades, hotfixes | Redpanda: deployment, upgrades, hotfixes | You |
| Who supports it in production | Redpanda | Redpanda (requires Premium support) | You run it; confirm the support scope of your Redpanda Enterprise subscription with your Redpanda team |
| Where the data lives | Your AWS account | Your AWS account and VPC | Wherever you run it |
| Change later | The variant cannot be changed after the cluster is created | The VPC cannot be changed after creation | |

Standard BYOC is Redpanda's default recommendation. Choose BYOVPC when
policy requires the cluster to run in a VPC your organization creates (for
example an existing landing zone) or requires Redpanda to hold fewer
permissions. Redpanda documents that the control plane exchanges only
metadata (endpoints, readiness, status) and control messages with the data
plane, and that Redpanda does not move customer data out of the data plane.

Self-managed Redpanda Connect (the `redpanda-connect` binary or the
`redpandadata/connect` container on EKS, ECS or EC2) runs the same pipeline
files. `postgres_cdc` is an Enterprise component, so it needs a Redpanda
Enterprise license; in Redpanda Cloud the license is included.

This repository runs standard BYOC (`DEMO_MODE=byoc`, the main path). Its
self-managed alternative (`DEMO_MODE=aws`, `make aws-self-managed`) runs
three Redpanda brokers and the four pipelines in Docker on the EC2 host, with
a license at `license/redpanda.license`. [DEPLOY.md](DEPLOY.md) explains how
to switch between them.

## Who supports what

| Component | Operates | Supports in production |
|---|---|---|
| Redpanda BYOC or BYOVPC cluster: brokers, Console, upgrades, monitoring | Redpanda | Redpanda (BYOVPC requires Premium support) |
| Redpanda Connect pipelines on the cluster: runtime, connectors, scaling | Redpanda | Redpanda |
| Pipeline configuration (the YAML in `connect/`) | Whoever authors it | The author; Redpanda supports the engine and connectors it runs (confirm the scope for custom Bloblang with your Redpanda team) |
| TiDB, TiCDC, TiDB Cloud Dedicated and its changefeeds | PingCAP (or the TiDB operator) | PingCAP |
| Amazon MSK and AWS Private CA | The account owner | The account owner, with AWS |
| Aurora, the reporting database, the demo VPC, the peering connection, routes, security groups, IAM | The account owner | The account owner, with AWS |

In Redpanda's shared responsibility model for BYOC, VPC peering and the
consumer side of PrivateLink are customer responsibilities; the Redpanda VPC,
compute, storage, upgrades, observability and incident response are
Redpanda's. Here the peering and its routes are Terraform in your account
(`terraform/byoc.tf`).

## Networking

### VPC peering (what this demo uses)

Redpanda's guide for BYOC on AWS has you create the peering connection and
the routes on both sides, because the cluster runs in your account.
`terraform/byoc.tf` does this when `byoc_network_id` is set:

- The Redpanda VPC is tagged `Name=network-<network-id>`. Terraform looks it
  up by that tag and requests the peering from the Redpanda VPC to the demo
  VPC; in the same account and region it is accepted at once.
- **Routes go in every route table of the Redpanda network**, not only the
  private ones. Redpanda's guide names the route tables tagged
  `purpose=private`, where the pipelines run. The brokers answer from subnets
  that use the VPC's main route table, so with routes only in the
  `purpose=private` tables the brokers' replies to the demo VPC leave by the
  internet gateway. The symptom is a dial timeout from the demo VPC to the
  advertised broker port (30092 on the cluster used here). `terraform/byoc.tf`
  adds the demo CIDR to every route table tagged with the network's name.
- The demo VPC's route tables get a route to the Redpanda CIDR.
- The security groups admit the Redpanda CIDR on Aurora 5432, MSK 9094, TiDB
  4000 and reporting 15433. The host publishes TiDB and reporting on its
  private IP only (`deploy/docker-compose.byoc.yml`).
- DNS: cluster hostnames resolve through public DNS to private addresses in
  the Redpanda CIDR. No DNS configuration is needed in the client VPC.
- CIDRs must not overlap. The Redpanda network CIDR must be RFC 1918 and
  between /16 and /20, and cannot be changed later. Client VPCs must be in
  10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 or 100.64.0.0/10, which the
  cluster's security groups accept by default. The demo VPC is
  10.60.0.0/16; the default BYOC network CIDR, 10.0.0.0/16, does not overlap
  it.
- Peering is same-region only. Remove the peering and its routes before
  deleting the cluster: `make aws-down` runs `terraform destroy`, which also
  removes the routes it added to the Redpanda route tables, so run it before
  you delete the BYOC cluster.
- Cross-AZ traffic over peering is billed; same-AZ traffic is not. This demo
  does not align the two VPCs' zones.

### Transit Gateway

AWS Transit Gateway is available for BYOC and BYOVPC clusters and can
connect VPCs in different AWS accounts. Use it when the Redpanda cluster and
the sources (Aurora, MSK) are in different AWS accounts, or when many VPCs
need access. Redpanda publishes sample Terraform in its cloud-examples
repository. In Redpanda's Terraform provider, the `redpanda_network`
resource also accepts `egress_spec.aws.transit_gateway_id` for routing
cluster egress through a hub; confirm with your Redpanda team whether that
fits your topology.

### Egress from Connect pipelines

Pipelines on BYOC run behind a firewall in the data plane:

| Destination | Default |
|---|---|
| The Redpanda cluster (Kafka API, HTTP Proxy, Schema Registry) | Allowed |
| Public internet endpoints | Allowed |
| Private (RFC 1918) addresses outside the data plane VPC, such as a peered VPC | Allowed on any port; only a route is needed |
| Private addresses inside the data plane VPC | Blocked on most ports; needs an allowlist entry |
| Link-local addresses (including instance metadata), the Kubernetes API | Always blocked |

On AWS, a peered network that uses `172.20.0.0/16` (the EKS service range)
is treated like the data plane VPC and needs allowlist entries, so do not
use that range for the VPC the pipelines reach.

The egress allowlist is
`redpanda_cluster.redpanda_connect.allowed_destination_cidr_ports` in the
Terraform provider (2.1.1 or later): at most 16 entries of CIDR plus port or
port range. Changing it restarts the pipelines. This demo's databases sit in
a peered VPC, so it needs no allowlist entries; a route is enough. They
become required if the databases move into the data plane VPC (BYOVPC with
shared subnets).

### AWS PrivateLink

- **Into Redpanda.** Redpanda provides an AWS PrivateLink endpoint service
  for BYOC and Dedicated clusters (`redpanda_cluster.aws_private_link`).
  Each client VPC creates one interface endpoint; CIDRs may overlap; the
  allowed principals are controlled on the cluster. Redpanda notes that VPC
  peering is limited to 125 connections, while PrivateLink adds no
  connection limit beyond the tier's.
- **Out of Connect pipelines.** Outbound PrivateLink, for example to a
  private endpoint service in another account, is not documented for Connect
  pipelines; confirm with Redpanda. Reach private targets through peering or
  Transit Gateway. You may also create your own interface endpoint inside
  the Redpanda-managed VPC; Redpanda permits this but does not manage or
  support it. Each endpoint IP then needs a `/32` allowlist entry, and the
  endpoint must be deleted before the Redpanda network.

### TiDB Cloud Dedicated with Redpanda BYOC

This repository runs self-managed TiDB and TiCDC on the EC2 host. Moving to
TiDB Cloud Dedicated involves two connections.

**TiDB Cloud changefeed to Redpanda (Kafka sink).** TiDB Cloud Dedicated
changefeeds can sink to Apache Kafka and therefore to Redpanda's Kafka API
(at most 100 changefeeds per cluster, billed in TiCDC RCUs; Starter has no
changefeeds, Essential has them in preview on request). TiDB Cloud offers
three network paths for the sink:

| Path | What it needs on the Redpanda side | Status for Redpanda BYOC |
|---|---|---|
| Public IP | Public broker endpoints | TiDB Cloud does not recommend it for production |
| VPC peering | Peering from the TiDB Cloud VPC to the Redpanda VPC, routes, inbound rules for the TiDB Cloud CIDR; broker hostnames must resolve (Redpanda's resolve through public DNS) | Validate before relying on it |
| Private Connect (AWS PrivateLink) | TiDB Cloud documents it for self-hosted Kafka only, with its own broker-to-port and advertised-listener scheme; for managed Kafka it suggests a kafka-proxy | Not validated with Redpanda BYOC; treat as an open item |

Authentication is username and password with a TLS toggle; TiDB Cloud does
not accept self-signed certificates (Redpanda Cloud brokers use Let's
Encrypt certificates). TiDB Cloud changefeeds create topics automatically,
but TiCDC v8.5.8 cannot create topics on Redpanda (it looks for the broker
setting `message.max.bytes`, see pingcap/tiflow issue 9186), so this
repository pre-creates them from `config/generated/topics.txt`. Whether a
TiDB Cloud changefeed accepts pre-created topics has not been verified;
validate it with PingCAP. Give the sink its own SCRAM user with write access
to `tidb.ledger.*`.

**Pipelines to TiDB Cloud (SQL on 4000).** TiDB Cloud Dedicated offers
private endpoints over AWS PrivateLink: you create an interface endpoint in
your own VPC with private DNS. The private DNS name resolves only in that
VPC, so pipelines in the peered Redpanda VPC need a Route 53 private hosted
zone for the same name associated with the Redpanda VPC, or another
validated resolution path. Validate DNS and TLS for this path before relying
on it.

For these reasons this demo runs self-managed TiDB and TiCDC on EC2 in the
demo VPC, which needs only the peering above.

## mTLS to Amazon MSK

The `msk-ingest` pipeline reads `payments.card-authorizations` with the
`redpanda` input. Rendered for Redpanda Cloud, its input is (timeout
settings left out):

```yaml
input:
  label: msk
  redpanda:
    seed_brokers: [ "${secrets.MSK_BROKERS}" ]
    topics: [ "payments.card-authorizations" ]
    consumer_group: tidb-card-authorizations
    start_offset: earliest
    tls:
      enabled: true
      client_certs:
        - cert: "${secrets.MSK_CLIENT_CERT_PEM}"
          key: "${secrets.MSK_CLIENT_KEY_PEM}"
```

- **Server trust.** MSK brokers use public AWS Certificate Manager
  certificates, so any trust store that trusts Amazon Trust Services trusts
  them; the system roots in the Connect runtime do. The managed pipeline
  needs no `root_cas`. The laptop stand-in uses a self-signed CA, so the
  source file sets `root_cas: "${MSK_CA_PEM}"`, and
  `deploy/render-pipelines.sh` drops that line for Cloud. In self-managed
  mode on the EC2 host, `deploy/push.sh` writes only the Amazon and Starfield
  roots to `certs/generated/ca.crt`: the full system bundle (about 170 KB) is
  too large to pass to a pipeline as one environment variable. For a broker
  signed by a private CA, keep `root_cas: "${secrets.MSK_CA_PEM}"`
  (`RENDER_MSK_ROOT_CAS=secret`).
- **Client identity.** `terraform/msk.tf` creates a root AWS Private CA and
  issues the client certificate from a CSR with `CN=tidb-cdc-connect`, valid
  90 days; MSK sees the principal `User:CN=tidb-cdc-connect`. Terraform
  generates the private key, so it is in the Terraform state. The demo grants
  no MSK ACLs. In production set `allow.everyone.if.no.acl.found=false` in
  the MSK configuration, grant that principal READ on the topic and READ on
  the consumer group, and plan certificate rotation before expiry.
- **Quotes matter.** Redpanda Connect escapes line breaks in substituted
  values as `\n`, so multi-line PEM values must be inside double-quoted
  YAML strings, as shown.
- **MSK side.** A provisioned cluster with `client_authentication.tls`
  listing the Private CA ARN, unauthenticated access off, and
  `encryption_in_transit.client_broker = "TLS"`. The TLS listener is port
  9094 inside AWS (9194 for public access). MSK Serverless supports IAM
  authentication only. This demo also turns off automatic topic creation.
- **Network.** The pipeline runs in the Redpanda VPC and reaches MSK over the
  peering; the MSK security group allows 9094 from the Redpanda CIDR. When
  MSK is in another account, use Transit Gateway or cross-account peering.
- **Verified.** `make mtls-proof` on the EC2 host, against this MSK cluster:
  the same client is refused at the TLS handshake without a client
  certificate and accepted with it.

**Alternative: IAM authentication.** If the MSK cluster uses IAM instead, the
same input authenticates with SASL `AWS_MSK_IAM` on port 9098:

```yaml
    seed_brokers: [ "${secrets.MSK_BROKERS_IAM}" ]
    tls:
      enabled: true
    sasl:
      - mechanism: AWS_MSK_IAM
        aws:
          region: us-east-2
          credentials:
            id: "${secrets.MSK_IAM_ACCESS_KEY_ID}"
            secret: "${secrets.MSK_IAM_SECRET_ACCESS_KEY}"
```

The `credentials` block also accepts `role` and `role_external_id` for
assuming a role. Whether a BYOC pipeline can assume a role in another
account without static keys: confirm with your Redpanda team.

**Not for this case: Redpanda Shadowing.** Shadowing (replicating MSK topics
into Redpanda) needs SASL/SCRAM-SHA-512 on the MSK side and does not support
MSK IAM authentication or AWS Glue Schema Registry. For an mTLS-only or
IAM-only MSK cluster, use a Connect pipeline as above.

**Cost.** AWS Private CA is billed from creation: 400 USD per month in
general-purpose mode, 50 USD per month in short-lived certificate mode
(certificates valid at most 7 days), with a 30-day free trial for the first
CA in an account and region. Whether MSK accepts a short-lived-mode CA was
not confirmed; test it before relying on the cheaper mode. This demo uses
general-purpose mode, about 13 USD of the demo stack's roughly 42 USD per
day. After `terraform destroy` the CA enters a 7-day deletion window.

## Secrets

`make byoc-up` stores 12 secrets in the BYOC cluster's secrets store, scope
Redpanda Connect, through the Data Plane API:

| Secret | Value | Read by |
|---|---|---|
| `AURORA_DSN` | Role `cdc_reader` on Aurora, `sslmode=require` | `cdc-aurora` |
| `TIDB_DSN` | User `connect_apply` on TiDB, at the host's private IP, port 4000 | `apply-tidb`, `msk-ingest` |
| `REPORTING_DSN` | Role `reporting_writer` on reporting PostgreSQL, at the host's private IP, port 15433 | `fanout-reporting` |
| `MSK_BROKERS`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM` | MSK TLS bootstrap brokers, the client certificate with its chain, and its key (Terraform outputs) | `msk-ingest` |
| `RP_USER_<PIPELINE>`, `RP_PASSWORD_<PIPELINE>` for `CDC_AURORA`, `APPLY_TIDB`, `FANOUT_REPORTING` | The SCRAM user each pipeline uses on its own cluster | Those three pipelines |

- `deploy/byoc.sh` creates only the secrets the rendered pipelines reference
  (`POST /v1/secrets`, or `PUT /v1/secrets/{id}` when one exists). Values go
  to the API in files, never on a command line. The CLI equivalent is
  `rpk security secret create --name NAME --value VALUE --scopes redpanda_connect`.
  The Terraform resource `redpanda_secret` can manage them too; its
  `secret_data` is a write-only attribute that needs Terraform 1.11 or later.
- Redpanda stores secrets in the cloud provider's secret manager and
  resolves them when a pipeline starts. Names must match
  `^[A-Z][A-Z0-9_]*$`. A changed value takes effect when the pipeline
  restarts (`make byoc-restart P=<pipeline>`).
- `TIDB_DSN` needs the same driver parameters as the laptop DSN:
  `interpolateParams=true&multiStatements=true` and the UTC `time_zone`.
  `apply-tidb` sends each batch as one multi-statement request, which TiDB
  refuses without them.
- Terraform generates the Aurora passwords and the MSK client key, so they
  are in the Terraform state, which stays local in `terraform/`
  (git-ignored). `deploy/byoc.sh` generates the Kafka user's, `connect_apply`'s
  and the reporting passwords once, in `certs/generated/byoc.env` on your
  laptop (git-ignored). For anything beyond a demo, keep the state in an
  encrypted remote backend with restricted access, or issue the client
  certificate from a CSR generated where the key is used.
- The demo uses one SCRAM-SHA-256 user, `tidb-cdc`, for the pipelines,
  TiCDC and the tools. Its ACLs cover topics prefixed `aurora.ledger.` and
  `tidb.ledger.` (and `bench.` for the benchmarks), all consumer groups,
  cluster describe, describe-configs and idempotent write, and read on
  `__redpanda.connect.logs`. In production give each client its own user
  with the least ACLs: `cdc-aurora` writes `aurora.ledger.*`, `apply-tidb`
  reads it, TiCDC writes `tidb.ledger.*`, `fanout-reporting` reads it. The
  pipelines already read per-pipeline secrets (`RP_USER_<PIPELINE>`), so
  this changes secret values, not pipeline files.
- In BYOC mode the TiCDC changefeed's sink URI carries that user's password.
  It stays on the EC2 host.
- The Redpanda Cloud token stays on your laptop; it is never copied to the
  host. `deploy/byoc.sh` reads it from rpk's configuration (`rpk cloud
  login`) and calls the Data Plane API directly, or through an SSH tunnel to
  the host when the API is not reachable from your laptop. The token lasts a
  few hours; when it expires, `deploy/byoc.sh` asks you to run `rpk cloud
  login` again.

## Rendering the pipelines for Redpanda Cloud

`deploy/render-pipelines.sh` turns the pipeline files in `connect/` into
Cloud pipelines in `deploy/rendered/`, which `deploy/byoc.sh` deploys.
`make byoc-up` runs it on the EC2 host, right after the factory has
generated `cdc-aurora` from the Aurora catalog.

| In `connect/` | Rendered for Redpanda Cloud | Why |
|---|---|---|
| `${AURORA_DSN}` and the other DESIGN.md connection variables | `${secrets.AURORA_DSN}` | Cloud pipelines read credentials from the secrets store |
| `${REDPANDA_BROKERS}` | unchanged | A Cloud contextual variable: the cluster's bootstrap servers |
| `${APPLY_BATCH_COUNT:2000}` and other variables with defaults | `2000` | Cloud pipelines have no environment of their own; override with `RENDER_SET_<NAME>=value` |
| `redpanda` blocks that use `${REDPANDA_BROKERS}` | add `tls.enabled: true` and a `SCRAM-SHA-256` `sasl` entry from `${secrets.RP_USER_<PIPELINE>}` | Redpanda Cloud requires TLS and SASL |
| `root_cas: "${MSK_CA_PEM}"` | removed | MSK broker certificates verify against the system roots |
| top-level `http` and `logger` | removed | Redpanda Cloud runs the HTTP endpoint and collects logs |
| top-level `metrics` with `prometheus` | kept | `prometheus`, `none` and `open_telemetry_collector` are the exporters in the Cloud build; others are dropped |

The script also warns about things Cloud cannot run: impure Bloblang
functions (`env()`, `file()`, `file_rel()`, `hostname()`; Cloud allows only
pure functions), fields that read local files, and deprecated fields.
`deploy/render-pipelines.sh --lint` lints the result with the Redpanda
Connect 4.123.0 image; CI runs it on every push. After you change a file in
`connect/`, `make aws-sync` then `make byoc-up` deploys it. Redpanda exports
pipeline metrics to the cluster's Prometheus endpoint without configuration;
whether a pipeline's own `metrics` block is honored or replaced in Cloud:
confirm with your Redpanda team.

## Observing the managed pipelines

- The four pipelines are on the cluster's Connect page in Redpanda Cloud,
  each with a description. `make byoc-status` lists their states from your
  laptop. A new pipeline can show `STATE_ERROR` briefly while it is
  scheduled.
- `make byoc-logs` shows recent log lines (`P=<pipeline>` for one). They
  come from the cluster topic `__redpanda.connect.logs`.
- Their metrics are in Redpanda Cloud. Grafana on the EC2 host (`make
  tunnel`) shows TiDB, TiKV, PD and TiCDC; its pipeline and Redpanda broker
  panels read the metrics of local pipelines and brokers, so in BYOC mode
  they are empty or read 0.
- `make verify` and the per-row latency work in BYOC mode; the scoreboard's
  rates and lag do not. [VERIFICATION.md](VERIFICATION.md) lists what works
  in each mode.

## Sizing

**Pipelines.** Redpanda Cloud sizes pipelines in compute units. One compute
unit is 0.1 CPU (`100m`) and 400 MB (`400M`) and is sized at about 1 MB/s,
though throughput depends on what the pipeline does. A pipeline takes 1 to 15
compute units in steps of one, then 33 or 72 (the maximum). At the CPU limit
a pipeline is throttled; at the memory limit it restarts. CDC and database
writers are often bound by database round trips rather than CPU, so measure
with your workload (the `benchmark` processor, or `make bench`) before
scaling.

This deployment requests CPU per pipeline: `cdc-aurora` 1, `apply-tidb` 2,
`msk-ingest` 0.5, `fanout-reporting` 2. Redpanda Cloud reserves 400 MB of
memory per 0.1 CPU and may adjust the allocation. On the smallest BYOC tier
on AWS Graviton, these settings carried the 1.62M-row initial snapshot into
TiDB and reporting in about two minutes, and 1,000 TPS of pgbench load with
Aurora to TiDB per-row latency of p50 182 ms and p99 313 ms. Results at
higher rates, a full re-apply from the log and raw produce throughput are in
[BENCHMARKS.md](BENCHMARKS.md). In the self-managed modes each Connect
container has 3 GiB with `GOMEMLIMIT=2400MiB`, and catching up a backlog of
millions of messages needed that memory setting; confirm with your Redpanda
team how a Cloud pipeline's Go memory limit is set.

**Retention.** Every topic keeps 24 hours (`retention.ms=86400000`, set by
`scripts/create-topics.sh`), on BYOC too. A pipeline rewound to the start of
its topics (`make byoc-replay`) re-applies only what is retained: enough to
bring an existing target back in line, not to rebuild an empty one once the
snapshot is older than that. Raise retention, or use Tiered Storage, to
cover the history you need to rebuild.

**Cluster.** BYOC tiers set tested maximums (pre-replication partitions,
replication factor 3):

| Tier | Ingress | Egress | Partitions | Connections |
|---|---|---|---|---|
| 1 | 20 MBps | 60 MBps | 2,000 | 9,000 |
| 2 | 50 MBps | 150 MBps | 5,600 | 22,500 |
| 3 | 100 MBps | 200 MBps | 11,200 | 45,000 |
| 4 | 200 MBps | 400 MBps | 22,600 | 90,000 |
| 5 | 400 MBps | 800 MBps | 45,600 | 180,000 |

Tiers 6 to 9 go up to 2,000 MBps ingress. The cluster used for verification
was the smallest BYOC tier on AWS Graviton, with three brokers. The core
topics hold 133 partitions (11 topics of 12 plus the TiCDC default topic).
Each table added in the scale act adds two 1-partition topics, so table
count, through partitions, is what moves a deployment up a tier, not
pipeline count. Organizations on usage-based billing size by workload in the
Redpanda Cloud sizing calculator instead of picking a tier.

**EC2 host.** One `m7g.4xlarge` (Graviton, 16 vCPU, 64 GiB) with a 300 GiB
gp3 volume runs a single-replica TiDB cluster, TiCDC, reporting PostgreSQL,
observability and the load generators; in self-managed mode, also three
Redpanda brokers and the pipelines. It is not a production topology; size
production TiDB and TiCDC with PingCAP.

**Aurora and MSK.** One `db.r7g.large` writer and 3 x `kafka.t3.small` are
demo sizes. Size them for your workload.

## How many pipelines

- Redpanda Cloud clusters can create up to 100 pipelines by default; for
  more, contact Redpanda support. Saved drafts count against the limit.
- Design pipelines per source and per target, not per table. This
  deployment runs four managed pipelines whatever the table count: one CDC
  pipeline per source database, one apply pipeline per target database, one
  per external Kafka source. The load generators run on the EC2 host. Table
  name, operation and primary key travel in message headers, so `apply-tidb`
  and `fanout-reporting` handle any number of tables, and `cdc-aurora` is
  generated from the database catalog (`tools/factory.py`). Adding 500
  tables adds topics, not pipelines.
- Split a pipeline when one database's change volume needs more than one
  pipeline's compute, or when tables need different delivery settings; split
  by table group, not by table.
- TiDB Cloud allows up to 100 changefeeds per cluster; one changefeed with a
  topic dispatcher (`tidb.{schema}.{table}`) covers every table here.

## What it costs

At approximate list prices in us-east-2, the demo stack costs about 42 USD
per day: the EC2 host about 16, AWS Private CA about 13, Aurora about 7, MSK
about 4 and EBS about 2. The BYOC cluster's own AWS resources in the account
(brokers, Connect and utility nodes, load balancers, EKS) add roughly 20 to
25 USD per day, an estimate from list prices, plus Redpanda's charges.
Details are in [DEPLOY.md, Costs](DEPLOY.md#costs); teardown is in
[DEPLOY.md](DEPLOY.md).

## Before production

Open items to confirm:

- TiDB Cloud changefeed to Redpanda BYOC over VPC peering or Private Connect,
  and whether a TiDB Cloud changefeed accepts pre-created topics (PingCAP).
- DNS and TLS for pipelines reaching a TiDB Cloud private endpoint from the
  Redpanda VPC.
- Whether MSK accepts a short-lived-mode Private CA.
- Outbound PrivateLink for Connect pipelines, and role-based AWS
  credentials for `AWS_MSK_IAM` from BYOC pipelines (Redpanda).
- Whether a pipeline's own `metrics` block is used in Cloud (Redpanda).
- Compute units, and the Go memory limit, that let the apply pipelines catch
  up your initial snapshot and a full replay without restarts (Redpanda).
- Support scope for custom pipeline logic, and for self-managed Connect under
  an Enterprise subscription (Redpanda).

What this demo leaves open, on purpose:

- TiDB `root` has no password. In BYOC mode TiDB's port 4000 is open to the
  BYOC VPC's CIDR only, and the managed pipelines use `connect_apply`.
- Reporting PostgreSQL is reached without TLS over the peering.
- Grafana allows anonymous read and is reached only through the SSH tunnel.
- SSH to the host is allowed from `admin_cidr` only.
- The Terraform state is local in `terraform/` (git-ignored) and contains
  secrets.
- One SCRAM user for every client, and no MSK ACLs.

Production changes from the demo: TLS and least-privilege users on every
connection; one SCRAM user per client; MSK ACLs with
`allow.everyone.if.no.acl.found=false`; client certificate rotation; Aurora
with a reader in another zone, deletion protection and final snapshots;
Terraform state in an encrypted remote backend; a production TiDB topology;
and alerts on consumer lag, replication slot lag, TiCDC checkpoint lag and
stalled partitions. The replication slot keeps WAL until `cdc-aurora`
confirms it, so a stopped or deleted CDC pipeline must not leave its slot
behind: drop the slot when you retire the pipeline. `make aws-down` deletes
the managed pipelines before it destroys Aurora, so nothing still reads the
slot or the databases.

## References

- Redpanda: [Choose between BYOC and BYOVPC](https://docs.redpanda.com/cloud-data-platform/get-started/cluster-types/byoc/choose-byoc-or-byovpc/),
  [shared responsibility model](https://docs.redpanda.com/cloud-data-platform/get-started/cloud-overview/),
  [Redpanda access to your environment](https://docs.redpanda.com/cloud-data-platform/security/redpanda-access/),
  [BYOC VPC peering on AWS](https://docs.redpanda.com/cloud-data-platform/networking/byoc/aws/vpc-peering-aws/),
  [Transit Gateway](https://docs.redpanda.com/cloud-data-platform/networking/byoc/aws/transit-gateway/),
  [AWS PrivateLink](https://docs.redpanda.com/cloud-data-platform/networking/aws-privatelink/),
  [CIDR ranges](https://docs.redpanda.com/cloud-data-platform/networking/cidr-ranges/),
  [Connect egress](https://docs.redpanda.com/cloud-data-platform/networking/connect-egress-allowlist/),
  [pipeline resources](https://docs.redpanda.com/cloud-data-platform/develop/connect/configuration/resource-management/),
  [secrets](https://docs.redpanda.com/cloud-data-platform/develop/connect/configuration/secret-management/),
  [contextual variables](https://docs.redpanda.com/cloud-data-platform/develop/connect/configuration/contextual-variables/),
  [Connect quickstart](https://docs.redpanda.com/cloud-data-platform/develop/connect/connect-quickstart/),
  [BYOC tiers](https://docs.redpanda.com/cloud-data-platform/reference/tiers/byoc-tiers/),
  [Terraform provider](https://registry.terraform.io/providers/redpanda-data/redpanda/2.7.0).
- AWS: [MSK encryption](https://docs.aws.amazon.com/msk/latest/developerguide/msk-encryption.html),
  [MSK mutual TLS](https://docs.aws.amazon.com/msk/latest/developerguide/msk-authentication-cluster.html),
  [MSK ports](https://docs.aws.amazon.com/msk/latest/developerguide/port-info.html),
  [MSK Kafka versions](https://docs.aws.amazon.com/msk/latest/developerguide/supported-kafka-versions.html),
  [AWS Private CA pricing](https://aws.amazon.com/private-ca/pricing/),
  [Aurora PostgreSQL logical replication](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/AuroraPostgreSQL.Replication.Logical.Configure.html).
- PingCAP: [TiDB Cloud sink to Apache Kafka](https://docs.pingcap.com/tidbcloud/changefeed-sink-to-apache-kafka/),
  [TiDB Cloud private endpoints](https://docs.pingcap.com/tidbcloud/set-up-private-endpoint-connections/),
  [self-hosted Kafka Private Link service](https://docs.pingcap.com/tidbcloud/setup-aws-self-hosted-kafka-private-link-service/),
  [TiCDC Kafka sink (v8.5)](https://docs.pingcap.com/tidb/v8.5/ticdc-sink-to-kafka/),
  [TiCDC RCU billing](https://docs.pingcap.com/tidbcloud/tidb-cloud-billing-ticdc-rcu/),
  [tiflow issue 9186](https://github.com/pingcap/tiflow/issues/9186).
