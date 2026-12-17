# Running the TiDB CDC demo on AWS with Redpanda BYOC

This document describes how the demo in this repository runs on AWS, and
answers the questions teams running Redpanda as the CDC and streaming layer
usually ask first. The deployment code is in
[`deploy/aws/`](../deploy/aws). Names of services, topics, tables and
variables follow [DESIGN.md](DESIGN.md).

Facts were checked against the Redpanda, AWS and PingCAP documentation and
the published Terraform provider schemas on 2026-12-16. Anything that could
not be confirmed is marked "confirm with your Redpanda team" (or with
PingCAP, for TiDB Cloud).

## Common questions

**1. Can it connect to Amazon MSK with mTLS client certificates?**
Yes. A Redpanda Connect pipeline reads from MSK with the `redpanda` input
and presents a TLS client certificate (`tls.client_certs`). The certificate
and key are stored in the Redpanda Cloud secrets store and referenced as
`${secrets.MSK_CLIENT_CERT_PEM}` and `${secrets.MSK_CLIENT_KEY_PEM}`. MSK
needs a provisioned cluster with TLS client authentication through AWS
Private CA (MSK Serverless supports IAM authentication only). The pipeline
needs a network path to the brokers on port 9094. This repository builds
exactly that when `enable_msk = true`; see [mTLS to Amazon
MSK](#mtls-to-amazon-msk).

**2. Which AWS account does it run in?**
The one you choose. A Redpanda BYOC cluster runs its data plane (brokers and
Connect pipelines) inside whichever AWS account you deploy it to. That can be
your account, or a service provider's account when a provider hosts it for
you. Redpanda's control plane manages the cluster
from outside; streaming data stays in that account. With BYOVPC, the
account owner also creates and owns the VPC, subnets and IAM roles the
cluster uses. Self-managed Redpanda Connect, run on your own compute, is the
fallback when a managed data plane is not acceptable.

**3. Who supports it in production?**
Redpanda operates and supports BYOC and BYOVPC clusters and the managed
Redpanda Connect pipelines that run on them: provisioning, upgrades,
hotfixes, monitoring and incident response for the data plane. BYOVPC
requires Redpanda Premium support. PingCAP supports TiDB, TiCDC and TiDB
Cloud changefeeds. The AWS account owner supports Amazon MSK and its own VPC
and IAM.
See [Who supports what](#who-supports-what).

## Architecture

```mermaid
flowchart LR
  subgraph CP["Redpanda Cloud control plane (Redpanda's environment)"]
    CTL["Cluster lifecycle, upgrades, monitoring"]
  end
  subgraph ACCT["Your AWS account"]
    subgraph RPVPC["Redpanda BYOC VPC, 10.100.0.0/20, managed by Redpanda"]
      BR["Redpanda brokers<br/>aurora.ledger.* and tidb.ledger.*"]
      P1["cdc-aurora"]
      P2["apply-tidb"]
      P3["msk-ingest"]
      P4["fanout-reporting"]
    end
    subgraph APP["App VPC, 10.40.0.0/16"]
      AUR[("Aurora PostgreSQL<br/>logical replication")]
      TIDB[("TiDB on EC2<br/>PD, TiKV, TiDB, TiCDC")]
      REP[("RDS PostgreSQL<br/>reporting")]
      MSK["Amazon MSK<br/>mTLS on 9094, optional"]
    end
  end
  AUR -- "pgoutput" --> P1 --> BR
  BR --> P2 -- "batched upsert and delete" --> TIDB
  MSK -- "TLS client certificate" --> P3 --> TIDB
  TIDB -- "TiCDC canal-json, TLS and SCRAM" --> BR
  BR --> P4 -- "upsert and delete, PII masked" --> REP
  CTL -. "control and metadata only" .-> BR
  RPVPC ===|"VPC peering"| APP
```

| Local service (DESIGN.md) | On AWS | Terraform file |
|---|---|---|
| aurora | Aurora PostgreSQL 17, cluster parameter `rds.logical_replication=1` | `aurora.tf` |
| reporting | RDS for PostgreSQL 17, Single-AZ | `reporting.tf` |
| msk | Amazon MSK provisioned, TLS client authentication through AWS Private CA (`enable_msk`) | `msk.tf` |
| redpanda-0/1/2, console | Redpanda BYOC cluster, private connectivity, three zones | `redpanda.tf` |
| cdc-aurora, apply-tidb, msk-ingest, fanout-reporting, legacy-producer | Redpanda Connect pipelines on the cluster (`redpanda_pipeline`) | `pipelines.tf` |
| pd, tikv, tidb, ticdc | Self-managed TiDB v8.5.8 in Docker on one EC2 host (default), or TiDB Cloud Dedicated | `tidb.tf` |
| tools, loadgen | The same EC2 host loads schemas and seed data and runs pgbench | `tidb.tf`, `deploy/aws/host/` |

Every hop is the same as in the local stack. One pipeline serves each source
or target, never each table, and the pipelines are the same YAML files as
locally, rendered for Redpanda Cloud (see [Rendering](#rendering-the-pipelines-for-redpanda-cloud)).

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

## Who supports what

| Component | Operates | Supports in production |
|---|---|---|
| Redpanda BYOC or BYOVPC cluster: brokers, Console, upgrades, monitoring | Redpanda | Redpanda (BYOVPC requires Premium support) |
| Redpanda Connect pipelines on the cluster: runtime, connectors, scaling | Redpanda | Redpanda |
| Pipeline configuration (the YAML in `connect/`) | Whoever authors it | The author; Redpanda supports the engine and connectors it runs (confirm the scope for custom Bloblang with your Redpanda team) |
| TiDB, TiCDC, TiDB Cloud Dedicated and its changefeeds | PingCAP (or the TiDB operator) | PingCAP |
| Amazon MSK and AWS Private CA | The account owner | The account owner, with AWS |
| Aurora, RDS, the app VPC, peering connections, routes, security groups, IAM | The account owner | The account owner, with AWS |

In Redpanda's shared responsibility model for BYOC, VPC peering and the
consumer side of PrivateLink are customer responsibilities; the Redpanda VPC,
compute, storage, upgrades, observability and incident response are
Redpanda's.

## Networking

### VPC peering (what this demo uses)

Redpanda's guide for BYOC on AWS has you create the peering connection and
the routes on both sides, because the cluster runs in your account:

- The Redpanda VPC is tagged `Name=network-<redpanda-network-id>`; its
  private route tables are tagged `purpose=private`. The Terraform provider
  does not output the VPC ID, so `peering.tf` looks it up by that tag.
- Routes: the app VPC CIDR in each Redpanda private route table, and the
  Redpanda CIDR in each app route table.
- DNS: cluster hostnames resolve through public DNS to private addresses in
  the Redpanda CIDR. No DNS configuration is needed in the client VPC.
- CIDRs must not overlap. The Redpanda network CIDR must be RFC 1918 and
  between /16 and /20, and cannot be changed later. Client VPCs must be in
  10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16 or 100.64.0.0/10, which the
  cluster's security groups accept by default.
- Peering is same-region only. Delete the peering and its routes before
  deleting the cluster (Terraform's dependency order does this).
- The demo uses the same zone IDs for both VPCs (`zone_ids`), so peered
  traffic stays within a zone where possible. Cross-AZ traffic over peering
  is billed; same-AZ traffic is not.

### Transit Gateway

AWS Transit Gateway is available for BYOC and BYOVPC clusters and can
connect VPCs in different AWS accounts. Use it when the Redpanda cluster and
the sources (Aurora, MSK) are in different AWS accounts, or when many VPCs
need access. Redpanda publishes
sample Terraform in its cloud-examples repository. The `redpanda_network`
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
is treated like the data plane VPC and needs allowlist entries, so this demo
rejects that CIDR for the app VPC.

The egress allowlist is `redpanda_cluster.redpanda_connect.allowed_destination_cidr_ports`
(Terraform provider 2.1.1 or later): at most 16 entries of CIDR plus port or
port range. Changing it restarts the pipelines. Because the demo databases
sit in a peered VPC, the entries for the app VPC on 5432, 4000 and 9094 are
not required; they are set anyway (`connect_egress_allowlist`) so the
intended egress is reviewable, and they become required if the databases
move into the data plane VPC (BYOVPC with shared subnets).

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
  Transit Gateway. You may
  also create your own interface endpoint inside the Redpanda-managed VPC;
  Redpanda permits this but does not manage or support it. Each endpoint IP
  then needs a `/32` allowlist entry, and the endpoint must be deleted before
  the Redpanda network.

### TiDB Cloud Dedicated with Redpanda BYOC

`tidb_mode = "tidb_cloud"` points the pipelines at a TiDB Cloud Dedicated
cluster instead of TiDB on EC2. Two connections are involved.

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
setting `message.max.bytes`, see pingcap/tiflow issue 9186), so the topics
are pre-created here. Whether a TiDB Cloud changefeed accepts pre-created
topics has not been verified; validate it with PingCAP. Terraform outputs a
dedicated SCRAM user for the sink (`terraform output ticdc_kafka_credentials`).

**Pipelines to TiDB Cloud (SQL on 4000).** TiDB Cloud Dedicated offers private
endpoints over AWS PrivateLink: you create an interface endpoint in your own
VPC (`tidb_cloud_endpoint_service_name` creates it in the app VPC) with
private DNS. The private DNS name resolves only in that VPC, so pipelines in
the peered Redpanda VPC need a Route 53 private hosted zone for the same name
associated with the Redpanda VPC, or another validated resolution path.
Validate DNS and TLS for this path before relying on it.

For these reasons the default AWS demo runs self-managed TiDB and TiCDC on
EC2 in the app VPC, which needs only the peering above.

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
  them; the system roots in the Connect runtime do. No `root_cas` is needed.
  The local stand-in uses a self-signed CA, so the local file sets
  `root_cas: "${MSK_CA_PEM}"`; the render script drops that line for Cloud.
  For a broker signed by a private CA, keep it as
  `root_cas: "${secrets.MSK_CA_PEM}"` (`RENDER_MSK_ROOT_CAS=secret`).
- **Client identity.** The client certificate is issued by AWS Private CA
  from a CSR with `CN=tidb-cdc-connect`; MSK sees the principal
  `User:CN=tidb-cdc-connect`. The demo sets
  `allow.everyone.if.no.acl.found=true`; in production set it to `false` and
  grant that principal READ on the topic and READ on the consumer group.
- **Quotes matter.** Redpanda Connect escapes line breaks in substituted
  values as `\n`, so multi-line PEM values must be inside double-quoted
  YAML strings, as shown.
- **MSK side.** A provisioned cluster with `client_authentication.tls` listing
  the Private CA ARN and `encryption_in_transit.client_broker = "TLS"`. The
  TLS listener is port 9094 inside AWS (9194 for public access). MSK
  Serverless supports IAM authentication only.
- **Network.** The pipeline runs in the Redpanda VPC and reaches MSK over the
  peering; the MSK security group allows 9094 from the Redpanda CIDR. When
  MSK is in another account, use Transit Gateway or cross-account peering.

**Alternative: IAM authentication.** If the MSK cluster uses IAM instead, the
same input authenticates with SASL `AWS_MSK_IAM` on port 9098:

```yaml
    seed_brokers: [ "${secrets.MSK_BROKERS_IAM}" ]
    tls:
      enabled: true
    sasl:
      - mechanism: AWS_MSK_IAM
        aws:
          region: us-east-1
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
not confirmed; test it before relying on the cheaper mode. This is why
`enable_msk` defaults to `false`.

## Secrets

| Secret | Where it is kept | Who reads it |
|---|---|---|
| `AURORA_DSN`, `TIDB_DSN`, `REPORTING_DSN`, `MSK_BROKERS`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM` | Redpanda Cloud secrets store of the cluster, scope Redpanda Connect | Pipelines, as `${secrets.NAME}` |
| `RP_USER_<PIPELINE>`, `RP_PASSWORD_<PIPELINE>` (SCRAM users of cdc-aurora, apply-tidb, fanout-reporting) | Same | Pipelines, for their own Redpanda cluster |
| Aurora and RDS master passwords | AWS Secrets Manager, managed by RDS (`manage_master_user_password`) | The demo host, to create users and load data |
| Application passwords (cdc_reader, reporting_writer, TiDB users) and the TiCDC sink credentials | AWS Secrets Manager | The demo host |

- `TIDB_DSN` needs the same driver parameters as the local DSN:
  `interpolateParams=true&multiStatements=true` and the UTC `time_zone`.
  `apply-tidb` sends each batch as one multi-statement request, which TiDB
  refuses without them. Terraform builds the value from `tidb_dsn_params` in
  `credentials.tf` (plus `tidb_cloud_dsn_params` in `tidb_cloud` mode).
- Redpanda stores secrets in the cloud provider's secret manager and
  resolves them when a pipeline starts. Names must match
  `^[A-Z][A-Z0-9_]*$`. A changed value takes effect when the pipeline
  restarts.
- `deploy/aws/create-secrets.sh` writes the pipeline secrets through the Data
  Plane API (`POST /v1/secrets`, `PUT /v1/secrets/{id}`). The Terraform
  resource `redpanda_secret` exists, but its `secret_data` is a write-only
  attribute that needs Terraform 1.11 or later; on 1.11+ you can replace the
  script with that resource. The CLI equivalent is
  `rpk security secret create --name NAME --value VALUE --scopes redpanda_connect`.
- Terraform generates the application and SCRAM passwords, so they are in
  the Terraform state, as is the MSK client private key. Keep the state in an
  encrypted remote backend with restricted access for anything beyond a
  demo, or issue the client certificate from a CSR generated where the key is
  used.
- Each Kafka client has its own SCRAM user with prefixed ACLs:
  `cdc-aurora` writes `aurora.ledger.*`; `apply-tidb` reads it;
  `fanout-reporting` reads `tidb.ledger.*`; `ticdc` writes `tidb.ledger.*`.

## Rendering the pipelines for Redpanda Cloud

`deploy/aws/render-pipelines.sh` turns the local pipeline files into Cloud
pipelines in `deploy/aws/rendered/`, which `pipelines.tf` deploys:

| Local | Rendered for Redpanda Cloud | Why |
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
`make -C deploy/aws lint` lints the result with the Redpanda Connect 4.123.0
image. Redpanda exports pipeline metrics to the cluster's Prometheus
endpoint without configuration; whether a pipeline's own `metrics` block is
honored or replaced in Cloud: confirm with your Redpanda team.

## Sizing

**Pipelines.** Redpanda Cloud sizes pipelines in compute units. One compute
unit is 0.1 CPU (`100m`) and 400 MB (`400M`) and is sized at about 1 MB/s,
though throughput depends on what the pipeline does. A pipeline takes 1 to 15
compute units in steps of one, then 33 or 72 (the maximum). At the CPU limit
a pipeline is throttled; at the memory limit it restarts. CDC and database
writers are often bound by database round trips rather than CPU, so measure
with the `benchmark` processor before scaling. The demo starts each pipeline
at 1 or 2 compute units (`pipeline_compute_units`); `apply-tidb` gets 2, which
is 800 MB. Locally each Connect container has 3 GiB with
`GOMEMLIMIT=2400MiB`, and catching up a backlog of millions of messages
across 60 partitions needed that memory setting. Those compute-unit defaults
were not tested against an initial snapshot or a full replay; size
`cdc-aurora`, `apply-tidb` and `fanout-reporting` up for those, and confirm
with your Redpanda team how a Cloud pipeline's Go memory limit is set.

**Retention.** Every topic keeps `topic_retention_ms`, 24 hours by default. A
pipeline rewound to the start of its topics re-applies only what is retained:
enough to bring an existing target back in line, not to rebuild an empty one
once the snapshot is older than that. Raise retention, or use Tiered Storage,
to cover the history you need to rebuild.

**Cluster.** BYOC tiers set tested maximums (pre-replication partitions,
replication factor 3):

| Tier | Ingress | Egress | Partitions | Connections |
|---|---|---|---|---|
| 1 | 20 MBps | 60 MBps | 2,000 | 9,000 |
| 2 | 50 MBps | 150 MBps | 5,600 | 22,500 |
| 3 | 100 MBps | 200 MBps | 11,200 | 45,000 |
| 4 | 200 MBps | 400 MBps | 22,600 | 90,000 |
| 5 | 400 MBps | 800 MBps | 45,600 | 180,000 |

Tiers 6 to 9 go up to 2,000 MBps ingress. The demo uses Tier 1
(`tier-1-aws-v2-arm`, Graviton); Terraform checks the tier name against the
tiers your organization offers. Its core topics hold 133 partitions (11
topics of 12 plus the TiCDC default topic). Each scale-act table adds two
1-partition topics, so table count, through partitions, is what moves a
deployment up a tier, not pipeline count. Organizations on usage-based
billing size by workload in the Redpanda Cloud sizing calculator instead of
picking a tier.

**TiDB host.** One `m7i.2xlarge` (8 vCPU, 32 GiB) with a 200 GiB gp3 volume
runs a single-replica TiDB cluster for the demo. It is not a production
topology; size production TiDB and TiCDC with PingCAP.

## How many pipelines

- Redpanda Cloud clusters can create up to 100 pipelines by default; for
  more, contact Redpanda support. Saved drafts count against the limit.
- Design pipelines per source and per target, not per table. This demo has
  four (plus a load generator) whatever the table count: one CDC pipeline per
  source database, one apply pipeline per target database, one per external
  Kafka source. Table name, operation and primary key travel in message
  headers, so `apply-tidb` and `fanout-reporting` handle any number of
  tables, and `cdc-aurora` is generated from the database catalog
  (`tools/factory.py`). Adding 500 tables adds topics, not pipelines.
- Split a pipeline when one database's change volume needs more than one
  pipeline's compute, or when tables need different delivery settings; split
  by table group, not by table.
- TiDB Cloud allows up to 100 changefeeds per cluster; one changefeed with a
  topic dispatcher (`tidb.{schema}.{table}`) covers every table here.

## Deploy

### Prerequisites

- Terraform 1.5 or later, the AWS CLI v2, `jq`, `curl`, Docker (for
  `make lint` only). On 2026-12-16, `terraform validate` passed with
  Terraform 1.5.7, and the rendered pipelines passed
  `make -C deploy/aws lint`.
- A Redpanda Cloud organization with BYOC enabled and a service account:
  export `REDPANDA_CLIENT_ID` and `REDPANDA_CLIENT_SECRET`.
- AWS credentials for the target account with permissions to create the
  BYOC infrastructure (Redpanda publishes the IAM policies) and the demo
  resources. The Redpanda provider runs the BYOC agent with
  `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN`;
  `apply.sh` exports them from `AWS_PROFILE` (for example after
  `aws sso login`) when they are not set.
  Alternatively, `redpanda_cloud_provider_access` lets Redpanda assume an
  IAM role in the account so that no local AWS credentials run the agent;
  this configuration does not use it.
- `connect/generated/cdc-aurora.yaml`, generated by `make factory` on the
  local stack (the AWS schema is the same).

### Steps

```bash
cp deploy/aws/terraform/terraform.tfvars.example deploy/aws/terraform/terraform.tfvars
# edit owner, ttl, region, zone_ids; set enable_msk = true to include MSK

make -C deploy/aws aws-init      # terraform init
make -C deploy/aws aws-cost      # rough monthly cost for these settings
make -C deploy/aws aws-plan      # renders pipelines, prints cost, plans
make -C deploy/aws aws-apply     # renders, prints cost, applies in phases
```

`aws-apply` runs `deploy/aws/apply.sh`, which applies in three phases and is
safe to re-run:

1. While the cluster is not yet in state: the app VPC, Aurora, RDS, the TiDB
   host, MSK (if enabled), the Redpanda resource group, network and BYOC
   cluster, topics, users and ACLs. BYOC cluster creation takes a while.
2. `create-secrets.sh`: the pipeline secrets into the cluster's secrets store.
3. The full configuration: the VPC peering and routes, then the pipelines
   (state `running`).

The demo host bootstraps itself: it starts TiDB, loads the Aurora, TiDB and
reporting schemas and seed data from `sql/` (Aurora specifics: `cdc_reader`
gets `rds_replication`, and the publication `pglog_stream_tidbcdc_ingest` is
created by the master user), and creates the TiCDC changefeed as soon as
the brokers are reachable over the peering. Follow it with
`make -C deploy/aws aws-shell`, then
`sudo tail -f /var/log/tidbcdc-setup.log` or
`journalctl -u tidbcdc-changefeed -f`.

### Check and run

```bash
make -C deploy/aws aws-output     # endpoints, pipeline states, Console URL
make -C deploy/aws aws-load       # pgbench against Aurora (LOAD_TPS, LOAD_SECONDS)
```

The pipelines' logs and metrics are on the cluster's Connect page in
Redpanda Cloud. Running the local `verify` and `scoreboard` tools against
the AWS endpoints from the demo host is not automated here.

### Manual steps

- **Scale act.** Creating the `evt_NNNN` tables in Aurora is done by
  `tools/factory.py`. Run it against the Aurora endpoint from the demo host,
  then set `scale_tables` and re-apply so the topics exist.
- **TiDB Cloud mode.** Create the TiDB Cloud cluster, its private endpoint
  and the Kafka changefeed (sink: the `ticdc_kafka_credentials` output,
  canal-json with the TiDB extension, one topic per table named
  `tidb.ledger.<table>`, partition by primary key) in the TiDB Cloud
  console, and validate the open items listed above.
- **Private API Gateway.** With
  `redpanda_api_gateway_access = "NETWORK_ACCESS_MODE_PRIVATE"`, Terraform
  must run from a network that reaches the Redpanda VPC, because topics,
  users, ACLs, pipelines and secrets go through the Data Plane API.

## Teardown

```bash
make -C deploy/aws aws-destroy
```

This destroys everything, including the Redpanda BYOC cluster and its data
(`redpanda_allow_deletion = true`). Terraform removes the pipelines, the
peering and its routes before the cluster. Notes:

- Aurora and RDS are deleted without a final snapshot.
- The Private CA is scheduled for deletion after 7 days
  (`permanent_deletion_time_in_days`).
- Destroying the BYOC cluster runs the agent again, so the same AWS and
  Redpanda credentials are needed.
- If you created your own interface endpoints or Route 53 zone associations
  in the Redpanda VPC, delete them first, or deleting the network fails.
- If the Redpanda VPC is already gone (for example the cluster was deleted in
  Redpanda Cloud), the peering lookup fails; destroy with
  `terraform -chdir=deploy/aws/terraform destroy -var-file=terraform.tfvars -var enable_byoc_peering=false`.

## Cost

`make -C deploy/aws aws-cost` prints the estimate for your settings. With
the defaults in us-east-1 (on-demand list prices, 730 hours):

| Component | USD per month | Basis |
|---|---|---|
| Aurora PostgreSQL, 1 x db.r7g.large | 201.48 | 0.276 USD/hour, Aurora Standard |
| Aurora storage and I/O | usage | 0.10 USD/GB-month, 0.20 USD per million I/O requests |
| RDS PostgreSQL reporting, db.t4g.medium, 50 GB gp3 | 53.20 | 0.065 USD/hour, 0.115 USD/GB-month |
| EC2 TiDB host, m7i.2xlarge, 200 GB gp3 | 310.34 | 0.4032 USD/hour, 0.08 USD/GB-month |
| NAT gateway and its public IPv4 address | 36.50 | 0.045 + 0.005 USD/hour, plus 0.045 USD/GB processed |
| Secrets Manager, 4 secrets | 1.60 | 0.40 USD/secret-month |
| Amazon MSK, 3 x kafka.m7g.large, 3 x 100 GB (only with `enable_msk`) | 476.76 | 0.204 USD/broker-hour, 0.10 USD/GB-month |
| AWS Private CA (only with `enable_msk`) | 400 or 50 | general-purpose or short-lived mode; first CA free for 30 days |
| Redpanda BYOC cluster | contact Redpanda | |
| AWS resources the BYOC data plane runs in the account | contact Redpanda | brokers, EKS, NAT and S3 are billed by AWS to the account; size depends on the tier |
| TiDB Cloud Dedicated (tidb_cloud mode) | contact PingCAP | changefeeds billed in TiCDC RCUs |
| Data transfer | usage | cross-AZ 0.01 USD/GB each way; same-AZ peering is free |

The priced lines total about 604 USD per month without MSK and about 1,481
USD per month with MSK and a general-purpose Private CA, before Redpanda,
usage-based charges and the BYOC data plane's own AWS resources.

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
  up an initial snapshot or a full replay without restarts (Redpanda).
- Support scope for custom pipeline logic, and for self-managed Connect under
  an Enterprise subscription (Redpanda).

Production changes from the demo: a NAT gateway per zone; Aurora with a
reader in another zone and deletion protection; MSK ACLs instead of
`allow.everyone.if.no.acl.found=true`; Terraform state in an encrypted
remote backend; a production TiDB topology; and a private API Gateway with
Terraform running inside the network.

## Files

| Path | Purpose |
|---|---|
| `deploy/aws/terraform/` | Terraform: `network.tf`, `aurora.tf`, `reporting.tf`, `msk.tf`, `tidb.tf`, `redpanda.tf`, `peering.tf`, `pipelines.tf`, `credentials.tf`, `outputs.tf` |
| `deploy/aws/host/` | Demo host: TiDB compose file, bootstrap, changefeed and load scripts |
| `deploy/aws/render-pipelines.sh`, `render-pipelines.awk` | Render `connect/` for Redpanda Cloud |
| `deploy/aws/create-secrets.sh` | Pipeline secrets through the Data Plane API |
| `deploy/aws/apply.sh`, `Makefile` | Phased plan, apply and destroy |
| `deploy/aws/cost-estimate.sh` | Monthly cost estimate |

Provider versions: `hashicorp/aws ~> 5.100`, `redpanda-data/redpanda ~> 2.7`
(2.7.0 is the latest release), `hashicorp/random`, `hashicorp/tls`.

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
