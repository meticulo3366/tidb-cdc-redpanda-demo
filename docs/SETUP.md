# One-time setup

This guide takes a fresh laptop to the point where you can deploy: the tools
installed, AWS credentials working, an SSH key, `rpk` logged in to Redpanda
Cloud, a ready Redpanda BYOC cluster, and a filled-in
`terraform/terraform.tfvars`. Then follow [DEPLOY.md](DEPLOY.md).

Most steps take minutes. Creating the BYOC cluster takes about 40 minutes.

| Step | What you end up with |
|---|---|
| [1. Install the tools](#1-install-the-tools) | Terraform, AWS CLI, rpk and the helpers the scripts call |
| [2. AWS account access](#2-aws-account-access) | Credentials for the target account, and a region |
| [3. SSH key](#3-ssh-key) | `~/.ssh/tidb-cdc-demo` and its `.pub` |
| [4. Redpanda Cloud access](#4-redpanda-cloud-access) | `rpk cloud login` done, in the organization that will own the cluster |
| [5. Create the BYOC cluster](#5-create-the-byoc-cluster) | A ready BYOC cluster in the same account and region; its cluster ID and network ID |
| [6. Fill in terraform.tfvars](#6-fill-in-terraformtfvars) | `terraform/terraform.tfvars` |
| [7. Redpanda license (self-managed only)](#7-redpanda-license-self-managed-mode-only) | Only if you will run the self-managed alternative |
| [8. Checklist](#8-checklist) | Everything checked before `make aws-up` |

## 1. Install the tools

Everything runs from your laptop. The EC2 host installs its own software
(Docker, psql, make) when it boots.

| Tool | Minimum | Used for | Check |
|---|---|---|---|
| Terraform | 1.5 (`terraform/versions.tf`) | Creates the AWS stack. `deploy/push.sh` and `deploy/byoc.sh` read its outputs. | `terraform version` |
| AWS CLI | v2 | SSO login and checking credentials | `aws --version` |
| rpk | used with v26.2.1 | `rpk cloud login`; `rpk cloud byoc aws apply` creates the BYOC cluster's agent | `rpk version` |
| jq | 1.6 (`--rawfile`) | `deploy/byoc.sh` builds and reads Cloud API requests | `jq --version` |
| curl | any | Redpanda Cloud API and Data Plane API calls | `curl --version` |
| ruby, with its standard `yaml` library | any (the macOS system Ruby works) | `deploy/byoc.sh` reads the Cloud token from rpk's config file | `ruby -ryaml -e 'puts :ok'` |
| openssl | any | Converts the MSK client key; generates passwords | `openssl version` |
| rsync | any | `deploy/push.sh` copies the repository to the host | `rsync --version` |
| ssh, scp | any OpenSSH | All access to the host | `ssh -V` |
| make | GNU make 3.81 | The entry points (`make help`) | `make --version` |
| git | any | Cloning the repository | `git --version` |
| Docker | optional | Only for `make lint`, `make test-pipelines` and laptop mode | `docker version` |

On macOS with Homebrew:

```bash
brew install hashicorp/tap/terraform awscli redpanda-data/tap/redpanda jq rsync
```

Then clone the repository and list the targets:

```bash
git clone https://github.com/meticulo3366/tidb-cdc-redpanda-demo.git
cd tidb-cdc-redpanda-demo
make help
```

`make help` ends with `This checkout: DEMO_MODE=none`. That is expected on
your laptop: the mode lives in the EC2 host's `.env`, which the deploy
scripts write.

## 2. AWS account access

You need one AWS account for everything: the demo stack and the BYOC
cluster. Terraform creates a VPC, EC2, Aurora, MSK, AWS Private CA, a VPC
peering connection and routes in the Redpanda VPC's route tables.
`rpk cloud byoc aws apply` creates the BYOC agent and its resources. Use a
role with broad rights in a sandbox account.

Get credentials in one of two ways.

**AWS IAM Identity Center (SSO) profile.** Configure the profile once, then
log in when its session expires:

```bash
aws configure sso                      # once: start URL, account, role, profile name
aws sso login --profile <profile>
export AWS_PROFILE=<profile>
```

**Temporary credentials in the environment.** Paste them from your
identity provider's console:

```bash
export AWS_ACCESS_KEY_ID=<access-key-id>
export AWS_SECRET_ACCESS_KEY=<secret-access-key>
export AWS_SESSION_TOKEN=<session-token>
```

Check that the account is the one you mean:

```bash
aws sts get-caller-identity            # the Account field is the target account
```

**Region.** The stack goes in `us-east-2` unless you set `region` in
`terraform.tfvars`. Terraform takes the region from that variable, not from
your environment. Pick a region with at least three Availability Zones
(`terraform/network.tf` spreads the private subnets over three) and create
the BYOC cluster in the same region. Set the AWS CLI to match:

```bash
export AWS_REGION=us-east-2
```

Temporary credentials expire. Of the deploy commands, only Terraform
(`make aws-up`, `make aws-down`) and `rpk cloud byoc aws apply` / `destroy`
call AWS; renew the credentials before you run them. The other targets read
Terraform's local state and use SSH and the Redpanda Cloud API.

## 3. SSH key

The scripts reach the EC2 host as `ubuntu` with one key:

```bash
ssh-keygen -t ed25519 -f ~/.ssh/tidb-cdc-demo -C tidb-cdc-demo
```

- Terraform uploads `~/.ssh/tidb-cdc-demo.pub` as the host's key pair
  (variable `ssh_public_key_path`).
- `deploy/push.sh`, `deploy/byoc.sh`, `make ssh` and `make tunnel` use
  `~/.ssh/tidb-cdc-demo`. `SSH_KEY=<path>` overrides it for the scripts and
  `make ssh`; the `ssh` and `tunnel` Terraform outputs always name the
  default path. Keep the default.
- The scripts open many SSH sessions. Use an empty passphrase, or load the
  key into your agent: `ssh-add ~/.ssh/tidb-cdc-demo`.

## 4. Redpanda Cloud access

You need a Redpanda Cloud organization where you can create BYOC clusters.

Log in with rpk. It opens a browser for single sign-on
(`--no-browser` prints a URL instead):

```bash
rpk cloud login
```

- rpk stores the token in its config file: on macOS
  `~/Library/Application Support/rpk/rpk.yaml`, on Linux
  `~/.config/rpk/rpk.yaml`. `deploy/byoc.sh` reads it from there
  (`RPK_CONFIG=<path>` points it elsewhere). The token never leaves your
  laptop.
- `deploy/byoc.sh` uses the organization rpk is currently logged in to. It
  must be the organization that owns the BYOC cluster.
- The token lasts a few hours. When it expires, `deploy/byoc.sh` stops with
  `the Redpanda Cloud token has expired: run rpk cloud login`.

The BYOC commands come from an rpk plugin. If rpk asks for it, install it:

```bash
rpk cloud byoc install
```

## 5. Create the BYOC cluster

The demo stack peers its VPC with the BYOC cluster's VPC, so the cluster
must satisfy these rules:

| Setting | Value | Why |
|---|---|---|
| Cluster type | BYOC on AWS | The pipelines run in your account, next to Aurora and MSK |
| AWS account | The same account as the Terraform stack | `terraform/byoc.tf` creates the peering with `auto_accept`, which works within one account |
| Region | The same region as `region` in `terraform.tfvars` (default `us-east-2`) | VPC peering here is same-region |
| Connectivity | Private | The brokers are reached over the peering, not the internet |
| Network CIDR | Must not overlap the demo VPC, `10.60.0.0/16`. The default `10.0.0.0/16` is fine. | Peered VPCs cannot overlap. The CIDR cannot be changed after the cluster is created. |
| Tier | Any. Verification used the smallest BYOC tier on AWS Graviton (three brokers). | The demo load fits the smallest tier |

Steps:

1. In Redpanda Cloud, create a cluster: type BYOC, cloud provider AWS, the
   region above, private connectivity, and a network CIDR that follows the
   rule above.
2. Redpanda Cloud then shows a command to run. It looks like this:

   ```bash
   rpk cloud byoc aws apply --redpanda-id=<cluster-id>
   ```

   Run it on your laptop with AWS credentials for the same account. Check
   first with `aws sts get-caller-identity`. The command deploys the BYOC
   agent into the account, and the agent builds the network and the
   cluster. Allow about 40 minutes. You can create the AWS stack meanwhile:
   see "Saving time" in [DEPLOY.md](DEPLOY.md#1-create-the-aws-stack-make-aws-up).
3. Wait until the cluster is ready. Redpanda Cloud shows its state on the
   cluster's overview page. `make byoc-up` checks too: it refuses to start
   until the Cloud API reports the cluster as `STATE_READY`.
4. Note two IDs:

   | ID | Where to find it | Goes into |
   |---|---|---|
   | Cluster ID | Redpanda Cloud, the cluster's overview page (it is also the `--redpanda-id` above) | `byoc_cluster_id` |
   | Network ID | Redpanda Cloud, Networks, the network the cluster uses | `byoc_network_id` |

   `BYOC_CLUSTER_ID=<cluster-id> deploy/byoc.sh info` also shows the network ID, in
   rpk versions that have that command. rpk v26.2.1 has only
   `rpk cloud cluster select`.

You can confirm the network ID and its CIDR from the AWS side. Terraform
finds the Redpanda VPC by its `Name` tag, `network-<network-id>`:

```bash
aws ec2 describe-vpcs --filters 'Name=tag:Name,Values=network-*' \
  --query "Vpcs[].[Tags[?Key=='Name'].Value | [0], CidrBlock]" --output table
```

The CIDR it prints must not overlap `10.60.0.0/16` (or your `vpc_cidr`).

## 6. Fill in terraform.tfvars

```bash
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
```

`terraform.tfvars` is git-ignored, and `deploy/push.sh` does not copy it to
the host. A filled-in file looks like this:

```hcl
owner           = "<your-name>"
ttl             = "72h"
admin_cidr      = "<your-public-ip>/32"
region          = "us-east-2"
byoc_cluster_id = "<cluster-id>"
byoc_network_id = "<network-id>"
```

Every variable, from `terraform/variables.tf`:

| Variable | Default | What to put |
|---|---|---|
| `owner` | none (required) | Your name or team alias. A tag on every resource: who to ask before deleting anything. |
| `ttl` | `72h` | A tag saying when the stack may be torn down (a date or a duration). Nothing deletes the stack for you. |
| `admin_cidr` | none (required) | Your public IP as a `/32`: `curl -s https://checkip.amazonaws.com`. Only this CIDR may SSH to the host. If your IP changes, update it and `terraform -chdir=terraform apply` again. |
| `byoc_cluster_id` | `""` | The cluster ID from step 5. No resource uses it; `deploy/byoc.sh` and `make aws-down` read it from the `byoc_cluster_id` output. |
| `byoc_network_id` | `""` | The network ID from step 5. When set, `terraform/byoc.tf` peers the VPCs, adds the routes and opens Aurora, MSK, TiDB and reporting to the BYOC CIDR. Empty means no peering. |
| `region` | `us-east-2` | The BYOC cluster's region. |
| `name` | `tidb-cdc-demo` | Prefix for every resource name. |
| `ssh_public_key_path` | `~/.ssh/tidb-cdc-demo.pub` | The public half of the key from step 3. |
| `vpc_cidr` | `10.60.0.0/16` | The demo VPC. Change it only if it overlaps the BYOC CIDR. Avoid `172.20.0.0/16`: BYOC treats that range as its own EKS service range. |
| `host_instance_type` | `m7g.4xlarge` | The EC2 host. It must be an arm64 (Graviton) type: the AMI is Ubuntu 24.04 arm64. |
| `aurora_engine_version` | `17.12` | Aurora PostgreSQL version. |
| `aurora_instance_class` | `db.r7g.large` | The Aurora writer. |
| `msk_kafka_version` | `3.9.x` | Amazon MSK Kafka version. |
| `msk_broker_instance_type` | `kafka.t3.small` | The three MSK brokers. |

A second stack in the same account needs its own checkout (the Terraform
state is local), a different `name`, and its own BYOC cluster:
`deploy/byoc.sh` and `deploy/reset-aws.sh` delete and recreate the
pipelines, topics and consumer groups by fixed names on the cluster they
use, so two stacks on one cluster would delete each other's.

## 7. Redpanda license (self-managed mode only)

The main path does not need a license file: on Redpanda BYOC the
`postgres_cdc` component used by `cdc-aurora` is included.

You need one only for the self-managed alternative (`make aws-self-managed`
in [DEPLOY.md](DEPLOY.md#6-alternative-self-managed-redpanda-on-the-same-host))
and for laptop mode (`local/`). There `cdc-aurora` runs in Docker, and
`postgres_cdc` is an Enterprise component. Put the license at
`license/redpanda.license`; `deploy/push.sh` copies it to the host when it
is present. [license/README.md](../license/README.md) explains how to get a
trial license and how it stays out of git.

## 8. Checklist

- [ ] `terraform version` shows 1.5 or later; `aws`, `rpk`, `jq`, `curl`,
      `ruby`, `openssl`, `rsync`, `ssh` and `make` are on your `PATH`.
- [ ] `aws sts get-caller-identity` shows the target account.
- [ ] `~/.ssh/tidb-cdc-demo` and `~/.ssh/tidb-cdc-demo.pub` exist.
- [ ] `rpk cloud login` succeeded, in the organization that owns the cluster.
- [ ] The BYOC cluster is ready, in the same account and region, with private
      connectivity and a CIDR that does not overlap `10.60.0.0/16`. (With
      "Saving time" in DEPLOY.md, it only has to be ready before the second
      `make aws-up`.)
- [ ] `terraform/terraform.tfvars` has `owner`, `admin_cidr` (your current
      public IP), `region`, `byoc_cluster_id` and `byoc_network_id`.
- [ ] For the self-managed alternative only: `license/redpanda.license`.

Next: [DEPLOY.md](DEPLOY.md).
