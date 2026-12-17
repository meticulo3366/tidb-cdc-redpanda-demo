# Troubleshooting

Symptoms, causes and fixes for the AWS deployment, grouped by where the
problem shows up. Most entries are about BYOC mode, the main path; the host
stack, TiCDC and verification entries also apply to self-managed mode.
Setup is in [SETUP.md](SETUP.md) and the live walkthrough in
[DEMO.md](DEMO.md).

"Laptop" means the repository root on your laptop. "Host" means a shell on the
EC2 host from `make ssh`, which lands in the repository there.

## First checks

1. Which mode is this checkout in? `make help` ends with `This checkout:
   DEMO_MODE=...`. On the host it should say `byoc` (or `aws` in self-managed
   mode). On your laptop it says `none` unless you also run laptop mode there.
2. Are you on the right machine? The `make byoc-*`, `aws-*`, `bench*`, `ssh`
   and `tunnel` targets run on the laptop. `make verify`, `verify-negative`,
   `load`, `load-stop`, `mtls-proof`, `scoreboard` and the `sql-*` targets run
   on the host.
3. Are your credentials fresh? `aws sts get-caller-identity` shows the demo
   account, and `make byoc-status` does not ask you to run `rpk cloud login`.
4. Can you reach the host? `make ssh` opens a shell.

## AWS and Terraform

| Symptom | Cause | Fix |
|---|---|---|
| `terraform apply` fails with `ExpiredToken` or `The security token included in the request is expired` | AWS SSO or temporary credentials expired. MSK alone takes 25 to 35 minutes, so a long apply can outlive short credentials. | Get fresh credentials (`aws sso login`, or export new temporary credentials), check `aws sts get-caller-identity`, and run `make aws-up` again; Terraform continues from its state. |
| After an interrupted apply, Terraform plans to replace the MSK cluster | Terraform marks a resource tainted when its creation reports an error, even if AWS finished creating it. | If the cluster is `ACTIVE` in the MSK console, `terraform -chdir=terraform untaint aws_msk_cluster.this`, then apply again. |
| `terraform apply` seems stuck on `aws_msk_cluster.this` | MSK takes 25 to 35 minutes to create. | Wait. |
| `Error: no matching EC2 VPC found` (`data.aws_vpc.byoc`) | `byoc_network_id` is not the network of a BYOC cluster in this account and region. Common mistakes: the cluster ID instead of the network ID, `region` different from the cluster's region, or AWS credentials for another account. | Take the network ID from Redpanda Cloud (Networks, the network the cluster uses) or `BYOC_CLUSTER_ID=<cluster-id> deploy/byoc.sh info`. Set `region` to the cluster's region. |
| The peering is created but stays `failed`, or a route is rejected | The BYOC network CIDR overlaps the demo VPC (`10.60.0.0/16`). | Create the BYOC network with a CIDR that does not overlap `10.60.0.0/16` (the default `10.0.0.0/16` is fine), or, before the first apply, set `vpc_cidr` in `terraform/terraform.tfvars` to a /16 that does not overlap the BYOC network. |
| `make aws-up` (or `make aws-sync`) waits at `waiting for the host to finish bootstrapping` | SSH to the host fails (`push.sh` retries silently), or the first-boot script has not finished. | Try `make ssh`. If SSH fails, see [Credentials and access](#credentials-and-access). If it works, read `/var/log/cloud-init-output.log` on the host; the script writes `/var/tmp/bootstrap-done` when it is done. |
| `make aws-down` stops with `run rpk cloud login` | It deletes the managed pipelines before `terraform destroy`, which needs a valid Redpanda Cloud token. | `rpk cloud login`, then `make aws-down` again. |
| `make aws-down` stops with `cannot read cluster ... HTTP 404`, or destroy fails on `data.aws_vpc.byoc` | The BYOC cluster, or its network, was deleted before the demo stack. | Its pipelines are gone with it. Set `byoc_network_id = ""` in `terraform/terraform.tfvars` and run `terraform -chdir=terraform destroy`. If Terraform still fails on a peering resource, remove it from state (`terraform -chdir=terraform state rm <address>`) and destroy again. Next time, run `make aws-down` before deleting the cluster. |
| After `terraform destroy`, the Private CA is still listed | AWS Private CA keeps a deleted CA in a 7-day deletion window (`permanent_deletion_time_in_days = 7`). | Expected. |
| Terraform cannot find resources you know exist, or plans to create everything again | The local state in `terraform/` (`terraform.tfstate`, git-ignored) was lost or is from another checkout. | Run Terraform from the checkout that created the stack. Without its state, find the resources by their tags (`purpose=tidb-cdc-demo`, `owner`, `ttl`) and delete them by hand. Keep the state safe, or move it to a remote backend: it contains secrets. |

## Credentials and access

| Symptom | Cause | Fix |
|---|---|---|
| `the Redpanda Cloud token has expired: run rpk cloud login` | The rpk cloud token lasts a few hours. | `rpk cloud login`, then run the command again. |
| `no rpk configuration: run rpk cloud login`, or `no rpk cloud login` | `deploy/byoc.sh` reads the token from rpk's configuration (`~/Library/Application Support/rpk/rpk.yaml` on macOS, `~/.config/rpk/rpk.yaml` elsewhere) and found no login for the current organization. | `rpk cloud login`. For a configuration file elsewhere, set `RPK_CONFIG` to its path. |
| `cannot read cluster <id> from the Cloud API: HTTP 403` or `HTTP 404` | The cluster ID is wrong, or rpk is logged in to an organization that does not own the cluster. | `deploy/byoc.sh info` shows the clusters of the current organization. Fix `byoc_cluster_id` in `terraform/terraform.tfvars` and `terraform -chdir=terraform apply`, or export `BYOC_CLUSTER_ID`. |
| `missing: ruby` (or `jq`, `curl`, `terraform`, `openssl`) | `deploy/byoc.sh` needs these on the laptop. Ruby reads rpk's YAML configuration. | Install the tool. |
| `aws sts get-caller-identity` shows another account | The shell's default profile or credentials point elsewhere. | Set `AWS_PROFILE`, or export the demo account's credentials, in every terminal you use. |
| `make ssh` or `make tunnel` times out, or says `Connection reset` | Your public IP no longer matches `admin_cidr`, or the laptop slept and the session died. | Check `curl -s https://checkip.amazonaws.com`. If it changed, update `admin_cidr` in `terraform/terraform.tfvars` and run `terraform -chdir=terraform apply`. Otherwise reconnect. |
| `REMOTE HOST IDENTIFICATION HAS CHANGED` | The host was recreated with the same IP; the scripts accept new host keys but refuse changed ones. | `ssh-keygen -R <host-ip>`, then reconnect. `terraform -chdir=terraform output -raw host_public_ip` prints the IP. |
| `Permission denied (publickey)` | The key is not `~/.ssh/tidb-cdc-demo`, the key whose `.pub` Terraform installed on the host. | Use that key, or set `SSH_KEY` to the private key's path: `make ssh`, `deploy/*.sh` and the `make byoc-*` targets read it. `make tunnel` runs the Terraform `tunnel` output, which always uses `~/.ssh/tidb-cdc-demo`. |
| `make mtls-proof` warns that the client certificate expires within 30 days, or says `the broker did not accept the client certificate` | The MSK client certificate from AWS Private CA is valid for 90 days. (The warning's hint, `scripts/gen-certs.sh --force`, is for laptop mode, where the script is now `local/gen-certs.sh`; on AWS the certificate comes from Terraform.) | `terraform -chdir=terraform apply -replace=aws_acmpca_certificate.client`, then `make aws-sync` (new certificate on the host) and `make byoc-up` (new secrets for the managed pipelines; a fresh start). |

## BYOC cluster and networking

| Symptom | Cause | Fix |
|---|---|---|
| `rpk cloud byoc aws apply --redpanda-id=<cluster-id>` runs for a long time | It deploys the BYOC agent, then the cluster. It took about 40 minutes when this demo was verified. | Wait. Run it with AWS credentials for the same account as the Terraform stack. |
| `cluster <id> is STATE_CREATING; wait for STATE_READY` (or another state) | The cluster is not ready yet. | Wait until `deploy/byoc.sh info`, or the Cloud UI, shows it ready. |
| `no BYOC cluster: set byoc_cluster_id in terraform/terraform.tfvars and terraform apply, or export BYOC_CLUSTER_ID` | `deploy/byoc.sh` reads the cluster ID from the Terraform output `byoc_cluster_id`. | Set it and `terraform -chdir=terraform apply`, or export `BYOC_CLUSTER_ID`. |
| On the host, rpk, TiCDC or the verifier time out dialing a broker on port 30092 (the advertised broker port) | A route back to the demo VPC is missing in one of the Redpanda network's route tables. The brokers answer from subnets on the VPC's main route table, not only the `purpose=private` ones; without the route their replies leave by the internet gateway. | `terraform/byoc.tf` adds the route to every route table tagged `Name=network-<network-id>`. Run `terraform -chdir=terraform apply` again (for example if the network's route tables changed after your apply), then check them with the route table command in [Diagnostic commands](#diagnostic-commands). |
| Nothing in the BYOC VPC reaches the demo VPC at all | The peering is not `active`, or Terraform ran without `byoc_network_id`. | Check the peering status (see [Diagnostic commands](#diagnostic-commands)). Set `byoc_network_id` and `terraform -chdir=terraform apply`: it creates the peering, the routes on both sides, and the security group rules. |
| A managed pipeline logs `connection refused` to the host's private IP on 4000 (TiDB) or 15433 (reporting) | TiDB and reporting are published on the host's private IP only in BYOC mode (`deploy/docker-compose.byoc.yml`), or the container is down. | Host: `grep DEMO_MODE .env` should print `DEMO_MODE=byoc`; `docker compose ps tidb reporting`. If the host is not in BYOC mode, `make byoc-up` from the laptop. If a container is down, `make up` on the host. |
| A managed pipeline times out reaching Aurora 5432, MSK 9094, TiDB 4000 or reporting 15433 | The security groups admit the BYOC CIDR only when `byoc_network_id` was set at apply time, or a route is missing. | `terraform -chdir=terraform apply` with `byoc_network_id` set. |
| `Data Plane API answered HTTP <code>` | `deploy/byoc.sh` calls the cluster's Data Plane API directly, or through an SSH tunnel to the host when the laptop cannot reach it. A 401 is an expired token. | `rpk cloud login` for a 401. If the tunnel is in use, SSH to the host must work: see [Credentials and access](#credentials-and-access). |

## Managed pipelines

| Symptom | Cause | Fix |
|---|---|---|
| A new pipeline shows `STATE_ERROR` for a few seconds | Normal while Redpanda Cloud schedules it. `make byoc-up` fails only if the error lasts a minute. | Wait. |
| `pipeline error for a minute: <names>` | The pipeline cannot start or connect. | `make byoc-logs P=<name>`. Look for connection errors (see [BYOC cluster and networking](#byoc-cluster-and-networking)), authentication errors (a secret value), or a missing TiDB user (`make byoc-up` creates `connect_apply`). |
| You need a pipeline's logs | Managed pipelines log to the cluster topic `__redpanda.connect.logs`. | `make byoc-logs P=<name>`, or `make byoc-logs` for all four. `LOG_TAIL=200` shows more lines; `LOG_LINES` sets how many records are read from the topic (default 2000). |
| `pipeline <id> is <state>, not STATE_STOPPED, after 120 s` (or `not STATE_RUNNING, after 180 s`) | A stop or start from `make byoc-restart` or `make byoc-replay` took longer than the wait. | `make byoc-status`. If the pipeline stayed stopped, start it from the cluster's Connect page in Redpanda Cloud or run the command again. |
| `pipelines still present after 5 minutes` | A delete has not finished. | Check the Connect page in Redpanda Cloud, delete what is left there, and run the command again. |
| `no pipeline named <name> (one of: cdc-aurora apply-tidb msk-ingest fanout-reporting)` | A typo in `P=`, or the pipelines were deleted. | Use one of the four names; `make byoc-up` creates them. |
| `no value for secret <NAME>` | A rendered pipeline references a connection variable that `deploy/byoc.sh` has no value for. It supplies 12: `AURORA_DSN`, `TIDB_DSN`, `REPORTING_DSN`, `MSK_BROKERS`, `MSK_CLIENT_CERT_PEM`, `MSK_CLIENT_KEY_PEM`, and `RP_USER_<PIPELINE>` and `RP_PASSWORD_<PIPELINE>` for `cdc-aurora`, `apply-tidb` and `fanout-reporting`. | Keep new connection settings to these names, or add the value to `deploy/byoc.sh`. Rendering on the host with `RENDER_MSK_ROOT_CAS=secret` needs `MSK_CA_PEM`, which it does not supply. |
| A change to `connect/*.yaml` does not show up in Redpanda Cloud | `make byoc-up` renders the pipelines from the host's copy of the repository. | `make aws-sync`, then `make byoc-up` (a fresh start). |
| `make byoc-status` shows a different CPU than requested | Requested CPU: `cdc-aurora` 1, `apply-tidb` 2, `msk-ingest` 0.5, `fanout-reporting` 2. Redpanda Cloud reserves 400 MB of memory per 0.1 CPU and may adjust the allocation. | Expected. |
| `cdc-aurora` takes the whole snapshot again after a restart | `postgres_cdc` creates its replication slot only once the snapshot is acknowledged, so a restart during the snapshot starts it over. | Expected. The re-applied rows are idempotent upserts. Avoid restarting it in the first minutes after `make byoc-up`. |
| A pipeline is running but one table or partition stops moving; logs show `apply-tidb could not translate a batch`, `fanout-reporting could not translate a batch` or `msk-ingest could not read the event at partition N offset M` | By design a pipeline stops a partition on a change it cannot apply, and never skips it. | Fix the cause in the logged error (a schema difference, a bad event), then `make byoc-restart P=<name>`. See [ARCHITECTURE.md](ARCHITECTURE.md#reject-never-skip). |
| Grafana's pipeline panels are empty, "Pipeline connections" and "Redpanda brokers up" read 0, and `make scoreboard` shows `-` for rows/s and `0` for message backlog | They read the metrics of local pipelines and brokers, which do not run in BYOC mode. | Expected. The managed pipelines' and brokers' metrics are in Redpanda Cloud. The scoreboard's latency percentiles, slot backlog and TiCDC lag, and Grafana's TiDB, TiKV and TiCDC panels, are valid. |

## The host stack

| Symptom | Cause | Fix |
|---|---|---|
| `make test`, `demo`, `chaos` or `scale` says `this runs where the pipelines run in Docker (modes: local aws); on Redpanda BYOC use deploy/byoc.sh from your laptop` | They stop and start local brokers and pipeline containers, which do not exist in BYOC mode. | Use [DEMO.md](DEMO.md). For an unattended failure drill on BYOC, `make bench-drill` on the laptop. For the other acts, switch to self-managed mode: `make byoc-delete`, then `make aws-self-managed`. |
| `make logs`, `make replay-reporting` or `make reset` refuses in BYOC mode | The pipelines are managed. | On the laptop: `make byoc-logs`, `make byoc-replay`, `make byoc-up`. |
| `no DEMO_MODE in .env`, or `required variable AURORA_HOST is missing a value: set by deploy/push.sh or local/up.sh` | The target runs on the host, and you ran it on the laptop (which has no `.env` unless it runs laptop mode). | `make ssh`, then run it there. |
| `network tidbcdc_default not found` (from `make sql-tidb` or `make mtls-proof`), or SQL shells cannot connect | The host stack is not running, for example after a reboot. | Host: `make up`. In BYOC mode it starts TiDB, TiCDC, reporting and observability again and resumes the changefeed; it resets nothing. The managed pipelines catch up from their positions. |
| A container logs `permission denied` reading `/certs/...`, the license or a mounted file | The containers run as non-root users. On Linux, bind-mounted files and directories must be readable by them; macOS Docker Desktop hides this. | `make aws-sync`: `push.sh` sets 755 on `certs/generated`, 644 on its files and on the license, and 600 on `.env` only. If you copy files by hand, set the same modes. |
| `legacy-producer` (`make load`) or `make mtls-proof` fails to start with `Argument list too long` | `certs/generated/ca.crt` holds the full system CA bundle (about 170 KB), which is too large for one environment variable. | `make aws-sync` rewrites it with only the Amazon and Starfield roots that MSK's broker certificates chain to. |
| `no MSK client certificate in certs/generated: run deploy/push.sh from your laptop` | The host has no MSK client material. | `make aws-sync`. |
| `make load` stops by itself after 10 minutes | `LOAD_SECONDS` defaults to 600. | `LOAD_SECONDS=1200 make load`; `LOAD_TPS` sets the rate (default 1000). `make load-stop` ends it early. |
| `make tunnel` prints `bind ... Address already in use` | Another tunnel or a local process holds port 3000 (or 8080, which the tunnel also forwards). | Stop the other process or tunnel. In BYOC mode only Grafana on 3000 matters. |
| `make byoc-up` stops in `deploy/reset-aws.sh` with `replication slot tidbcdc_ingest is still in use; stop whatever reads it (a managed cdc-aurora pipeline?) and rerun` | Something still reads the slot: a `cdc-aurora` pipeline that `byoc.sh` did not delete (another name, or another cluster), or a self-managed one on the host. | Find it with the slot query in [Diagnostic commands](#diagnostic-commands) (`active_pid`), stop it, and run `make byoc-up` again. |
| Aurora storage keeps growing after a session | The replication slot keeps WAL until `cdc-aurora` confirms it. A running `cdc-aurora` confirms it continuously; a stopped or deleted one leaves the slot holding WAL indefinitely. `make byoc-delete` deletes the pipelines but not the slot. | Keep `cdc-aurora` running, or tear the stack down (`make aws-down`, which also deletes the pipelines first). If no pipeline will read the slot again, drop it: `SELECT pg_drop_replication_slot('tidbcdc_ingest');` in `make sql-aurora` on the host. `make byoc-up` creates it again. See [ARCHITECTURE.md](ARCHITECTURE.md#replication-slot-and-wal-retention). |
| By hand, `DROP OWNED BY cdc_reader` on Aurora fails with `permission denied to drop objects` | The RDS master user is not a superuser. | `GRANT cdc_reader TO ledger_admin;` first, as `deploy/reset-aws.sh` does, then `DROP OWNED BY cdc_reader;` and `DROP ROLE cdc_reader;`. |
| `rds.logical_replication is off on Aurora` | The cluster parameter group was changed, or the writer was not restarted after a change. | `terraform -chdir=terraform apply` restores the parameter group (`rds.logical_replication = 1`); reboot the writer if the parameter is pending. |

## TiCDC

| Symptom | Cause | Fix |
|---|---|---|
| The changefeed is not `normal` | TiCDC stopped or failed the changefeed, for example after the brokers were unreachable for a long time. | Host: `curl -s http://127.0.0.1:8300/api/v2/changefeeds` shows the state. `docker compose --profile init run --rm ticdc-changefeed` resumes a stopped or failed changefeed. |
| The changefeed checkpoint stops moving | A stalled changefeed. | Pause and resume it, which restarts it from its checkpoint (at-least-once; the fanout re-applies idempotently): `docker compose exec -T ticdc /cdc cli changefeed pause --server=http://127.0.0.1:8300 --changefeed-id=ledger-to-redpanda`, then the same with `resume`. |
| After many `CREATE TABLE` statements, reporting lags TiDB for minutes while consumer lag reads 0 | TiCDC replicates DDL one statement at a time, each behind a barrier that flushes every table first. 200 `CREATE TABLE` statements took about 7 minutes. | Wait. In self-managed mode `scripts/scale.sh` waits for the changefeed to catch up and restarts it if its checkpoint does not move for 60 s; the verifier counts the hop as drained only once the checkpoint passes the start of the check. |
| The changefeed reports an error about `message.max.bytes`, or a missing topic | TiCDC cannot create topics on Redpanda: it looks for that broker setting, which Redpanda does not report. Topics are pre-created from `config/generated/topics.txt`. | Host: `docker compose --profile init run --rm -T redpanda-init` creates every listed topic; in BYOC mode it targets the BYOC brokers. A new table also needs `make factory` first, which writes the list. |
| The output of `cdc cli changefeed query` shows a password | In BYOC mode the SASL password is part of the sink URI (`deploy/docker-compose.byoc.yml`). It stays on the host. | Do not paste that output anywhere or show it on a shared screen. `curl -s http://127.0.0.1:8300/api/v2/changefeeds` shows the state without the URI. |

## Verification

| Symptom | Cause | Fix |
|---|---|---|
| `Pipelines did not drain within Ns. Is load still running? Run make load-stop.` | The verifier compares only after every hop drains, and load keeps the hops busy. | `make load-stop`, then `make verify`. |
| Drain lines show `lag unavailable (NOT_LEADER_FOR_PARTITION); retrying` | Partition leadership moves right after topics are created or a broker restarts. | Expected; the verifier retries transient Kafka errors. |
| Drain lines show `ticdc Ns behind` | The verifier waits until the TiCDC checkpoint passes the start of the check, because consumer lag alone cannot see a stalled changefeed. | Wait. If the number keeps growing, see [TiCDC](#ticdc). |
| `not converged yet (a replay or retry may still be applying); checking again` | A difference that is still being applied. The verifier re-checks until its timeout (600 s). | Wait. |
| `make verify` FAILs right after `make byoc-replay` | The replay had not finished within the timeout. | Run `make verify` again, or give it longer: `docker compose --profile tools run --rm -T tools tools/verify.py --timeout 1200` on the host. |
| `make verify` FAILs at any other time, with `DIFF` on a table | A change has not been applied: a pipeline stopped a partition on an error, or was not running. | `make byoc-status`, then `make byoc-logs P=<name>` for the hop that differs: TiDB differs from Aurora, `apply-tidb` (or `cdc-aurora`); `card_authorizations` differs between MSK and TiDB, `msk-ingest`; only reporting differs, `fanout-reporting` or the TiCDC changefeed. Fix the cause, let it drain, and verify again. |
| You want to show the verifier catches real differences | | Host: `make verify-negative` changes one TiDB balance by one cent outside any pipeline, shows the fingerprints differ, then repairs the row from Aurora. |
| Per-row latency looks higher than expected | Latency is the applying database's clock minus Aurora's commit time; it includes any clock skew between them. Rows applied after a pipeline restart also include the time it was stopped. | Read latency under steady load. Measured figures are in [BENCHMARKS.md](BENCHMARKS.md). |

## Known limitations of this demo

These are deliberate simplifications, not faults. Address them before loading
anything but demo data.

| Limitation | Where it matters |
|---|---|
| TiDB's `root` user has no password. | In BYOC mode TiDB's port 4000 is open to the BYOC VPC's CIDR only; the managed pipelines use the `connect_apply` user (SELECT, INSERT, UPDATE, DELETE on `ledger.*`). |
| Reporting PostgreSQL is reached without TLS. | Over the VPC peering. |
| Grafana is anonymous-read. | It is reached only through the SSH tunnel (`make tunnel`). |
| SSH is the only way in. | Only from `admin_cidr`. |
| Terraform state is local in `terraform/` (git-ignored) and contains secrets. | Keep it safe, or move it to a remote backend. |
| Generated passwords for BYOC mode live in `certs/generated/byoc.env` on the laptop (git-ignored). | Delete that file only together with a `make byoc-up`, which sets new ones everywhere. |

## Diagnostic commands

### On the laptop

```bash
make byoc-status                         # pipeline states and CPU
make byoc-logs P=apply-tidb              # one pipeline's recent logs (or deploy/byoc.sh logs apply-tidb)
LOG_TAIL=200 make byoc-logs              # more lines, all pipelines
terraform -chdir=terraform output        # host IPs, endpoints, byoc_cluster_id, byoc_peering_id
terraform -chdir=terraform output -raw ssh
aws sts get-caller-identity              # which AWS account these credentials are for
BYOC_CLUSTER_ID=<cluster-id> deploy/byoc.sh info   # state, region, tier, network ID and CIDR (Cloud API)
curl -s https://checkip.amazonaws.com    # your public IP, to compare with admin_cidr
```

Peering status, and the route back to the demo VPC in every route table of
the Redpanda network (each table should list one `active` route; an empty
list is a missing route):

```bash
aws ec2 describe-vpc-peering-connections --region <region> \
  --vpc-peering-connection-ids "$(terraform -chdir=terraform output -raw byoc_peering_id)" \
  --query 'VpcPeeringConnections[0].Status.Code' --output text

aws ec2 describe-route-tables --region <region> \
  --filters Name=tag:Name,Values=network-<network-id> \
  --query 'RouteTables[].{table: RouteTableId, to_demo: Routes[?DestinationCidrBlock==`10.60.0.0/16`].State}'
```

### On the host

```bash
grep DEMO_MODE .env                      # byoc, or aws in self-managed mode
docker compose ps                        # what runs, and its health
docker compose logs --tail 100 ticdc     # or tidb, tikv, pd, reporting, grafana
curl -s http://127.0.0.1:8300/api/v2/changefeeds
docker compose exec -T ticdc /cdc cli changefeed query \
  --server=http://127.0.0.1:8300 --changefeed-id=ledger-to-redpanda   # shows the SASL password in BYOC mode
```

rpk against the BYOC brokers, with the demo's Kafka user, as `deploy/byoc.sh`
runs it (`HOST_RPK`). The password reaches the container through the
environment. Define the function once per shell, in the repository:

```bash
byoc_rpk() (
  set -a && . ./.env && set +a
  RPK_BROKERS="$BYOC_BROKERS" RPK_USER="$BYOC_USER" RPK_PASS="$BYOC_PASSWORD" \
    docker run --rm -e RPK_BROKERS -e RPK_USER -e RPK_PASS \
    -e RPK_SASL_MECHANISM=SCRAM-SHA-256 -e RPK_TLS_ENABLED=true \
    --entrypoint rpk "redpandadata/redpanda:${REDPANDA_VERSION:-v26.3.2}" "$@"
)
byoc_rpk cluster info
byoc_rpk topic list
byoc_rpk group describe apply-tidb          # or fanout-reporting: lag per partition
```

The user's ACLs cover topics prefixed `aurora.ledger.`, `tidb.ledger.` and
`bench.`, all consumer groups, cluster describe, describe-configs and
idempotent write, and reading `__redpanda.connect.logs`, so other topics do
not appear.

A broker that does not answer (take the address from the error message):

```bash
timeout 5 bash -c '</dev/tcp/<broker-host>/30092' && echo reachable || echo "no answer: check the routes"
```

The Aurora replication slot (in `make sql-aurora`):

```sql
SELECT slot_name, active, active_pid,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS behind
FROM pg_replication_slots;
```

## Laptop mode

Laptop mode runs everything in Docker with stand-ins for Aurora and MSK. Its
setup and problems are in [local/README.md](../local/README.md).
