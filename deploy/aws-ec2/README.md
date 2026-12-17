# AWS: Aurora PostgreSQL and Amazon MSK, for real

This path runs the demo on AWS against the real managed sources:

| Local stand-in | On AWS |
|---|---|
| `aurora` (Postgres 17 container) | Amazon Aurora PostgreSQL 17, `rds.logical_replication=1` |
| `msk` (Kafka with client auth) | Amazon MSK 3.9, TLS client authentication through AWS Private CA |
| everything else | one EC2 host (Graviton, `m7g.4xlarge`) running the same compose stack |

The pipelines, verifier, failure tests and walkthrough are unchanged. On the
host, `.env` sets `COMPOSE_FILE` to add `docker-compose.aws.yml`, which turns
the two stand-ins off and points the pipelines, load generator and tools at
the Aurora endpoint and the MSK TLS brokers. Every `make` target works as it
does on a laptop.

The same deployment can also run its four pipelines as managed Redpanda
Connect pipelines on a Redpanda BYOC cluster in the same account: see [Run
the pipelines on Redpanda BYOC](#run-the-pipelines-on-redpanda-byoc). For a
BYOC deployment built from scratch with the Redpanda Terraform provider, see
[deploy/aws](../aws/) and [docs/AWS.md](../../docs/AWS.md).

## What it creates

| Resource | Notes |
|---|---|
| VPC `10.60.0.0/16` | one public subnet for the host, three private subnets for Aurora and MSK, no NAT |
| Security groups | SSH to the host from `admin_cidr` only; Aurora 5432 and MSK 9094 from the host only (and from a peered BYOC VPC, if set) |
| Aurora PostgreSQL | one `db.r7g.large` writer, encrypted, logical replication on |
| AWS Private CA | root CA that issues the MSK client certificate (`CN=tidb-cdc-connect`, 90 days) |
| Amazon MSK | 3 x `kafka.t3.small`, TLS in transit, TLS client authentication, auto topic creation off |
| EC2 host | Ubuntu 24.04 arm64, 300 GiB gp3, Docker; IMDSv2 required |

Grafana and Redpanda Console are not exposed. Reach them through an SSH
tunnel.

## Run it

Prerequisites: Terraform 1.5+, AWS credentials for the target account
(`aws sts get-caller-identity` shows the right account), an SSH key at
`~/.ssh/tidb-cdc-demo` (`ssh-keygen -t ed25519 -f ~/.ssh/tidb-cdc-demo`),
and the Redpanda license at `license/redpanda.license`.

```bash
cd deploy/aws-ec2/terraform
cp terraform.tfvars.example terraform.tfvars   # set owner, ttl, admin_cidr
terraform init && terraform apply              # MSK takes 25-35 minutes
cd ../../..
deploy/aws-ec2/push.sh                         # sync, write the host .env, bring the stack up
```

`push.sh` copies the repository, the license and the MSK client certificate
(from Terraform outputs) to the host, writes the host's `.env` (mode 600),
and runs `deploy/aws-ec2/up-aws.sh` there. It initialises Aurora (schema,
a `cdc_reader` role with `rds_replication`, seed data), creates the MSK topic
over mutual TLS, and starts the pipelines.

Then:

```bash
terraform -chdir=deploy/aws-ec2/terraform output -raw tunnel | sh   # Grafana :3000, Console :8080
ssh -i ~/.ssh/tidb-cdc-demo ubuntu@$(terraform -chdir=deploy/aws-ec2/terraform output -raw host_public_ip)
cd tidb-cdc-redpanda-demo && make test      # or make demo
```

`make reset` on the host is a fresh start for AWS mode
(`deploy/aws-ec2/reset-aws.sh`): besides the host's containers and volumes it
drops the Aurora replication slot, publication, schema and CDC role, and the
MSK topic and consumer group, then runs `up-aws.sh` again.

## Differences from the laptop stack

- Aurora is a managed cluster: `REPLICATION` is granted through
  `rds_replication`, and the CDC role connects with `sslmode=require`.
- MSK brokers present public ACM certificates, so clients trust the Amazon
  and Starfield roots (`certs/generated/ca.crt`, copied from the host's
  trust store). Only the client certificate comes from AWS Private CA.
- `make mtls-proof` runs against MSK itself: without the client certificate
  the TLS handshake fails; with it the broker answers at the Kafka layer.
- Aurora failover is not part of `make chaos`.

## Run the pipelines on Redpanda BYOC

With a Redpanda BYOC cluster in the same AWS account and region, `byoc.sh`
moves the four pipelines onto it as managed Redpanda Connect pipelines.
Aurora and MSK stay where they are. TiDB, TiCDC, reporting PostgreSQL and the
load generators stay on the host, and TiCDC writes its changefeed to the
BYOC cluster.

```bash
rpk cloud login
rpk cloud cluster describe <redpanda-id>        # note the network ID
# terraform.tfvars: byoc_network_id = "<network-id>"
terraform -chdir=deploy/aws-ec2/terraform apply # peers the VPCs, opens the ports
deploy/aws-ec2/byoc.sh up <redpanda-id>         # fresh start on BYOC
deploy/aws-ec2/byoc.sh verify <redpanda-id>     # load, then verify every row
```

| Piece | What it does |
|---|---|
| `terraform/byoc.tf` | Peers the BYOC VPC (requested from the Redpanda side, as Redpanda documents) with the demo VPC, adds routes on both sides, and lets the BYOC CIDR reach Aurora 5432, MSK 9094, TiDB 4000 and reporting 15433. Off unless `byoc_network_id` is set. |
| `docker-compose.byoc.yml` | On the host: the four local pipelines are off (`scale: 0`), TiDB and reporting are published on the host's private IP, and topics, the TiCDC sink and the tools point at the BYOC brokers with SCRAM over TLS. |
| `byoc.sh up` | Creates a Kafka user and ACLs (topics `aurora.ledger.*` and `tidb.ledger.*`), switches the host to BYOC mode and resets the data, creates a `connect_apply` TiDB user, renders the pipelines with `deploy/aws/render-pipelines.sh`, stores their connection settings as Redpanda Connect secrets, and creates the pipelines. |
| `byoc.sh status` / `delete` | Pipeline states; delete the managed pipelines. |

The brokers are private: TiCDC and the tools reach them over the peering.
`byoc.sh` calls the Data Plane API directly, or through an SSH tunnel to the
host if your machine cannot reach it. The Redpanda Cloud token is read from
rpk's configuration and stays on your machine. Generated passwords are kept in
`certs/generated/byoc.env` (git-ignored).

In BYOC mode, use `byoc.sh verify` rather than `make test`: the walkthrough's
failure drills stop local containers, and on BYOC Redpanda operates the
brokers and pipelines. Limitations of this demo setup:

- TiDB's `root` user has no password, as on a laptop. In BYOC mode TiDB's
  port is open to the BYOC VPC's CIDR only; set a root password before
  loading anything but demo data.
- Reporting PostgreSQL is reached without TLS over the peering.
- Grafana's pipeline panels show the local pipelines only; the managed
  pipelines' metrics are in Redpanda Cloud.

## Cost and teardown

Rough on-demand list prices in us-east-2; check the AWS pricing pages before
you rely on them.

| Item | Approx. per day |
|---|---|
| EC2 `m7g.4xlarge` | $16 |
| Aurora `db.r7g.large` writer (plus storage and I/O) | $7 |
| MSK 3 x `kafka.t3.small` (plus storage) | $4 |
| AWS Private CA, general-purpose mode ($400 per month, prorated; the first CA in an account may be in a free trial) | $13 |
| EBS gp3 300 GiB with extra IOPS and throughput | $2 |
| **Total** | **about $42** |

A BYOC cluster is billed by Redpanda separately, and its cloud resources run
in the same account.

Everything is tagged `purpose=tidb-cdc-demo` with an `owner` and a `ttl`.
Tear it down when you are done (in BYOC mode, delete the managed pipelines
first, so the Aurora replication slot is released):

```bash
deploy/aws-ec2/byoc.sh delete <redpanda-id>     # BYOC mode only
terraform -chdir=deploy/aws-ec2/terraform destroy
```

The Private CA enters a 7-day deletion window (`permanent_deletion_time_in_days`),
during which it is not billed.
