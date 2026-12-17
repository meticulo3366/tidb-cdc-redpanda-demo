SHELL := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help aws-up aws-sync aws-self-managed byoc-info byoc-up byoc-verify byoc-status byoc-restart byoc-replay byoc-logs byoc-delete bench bench-cdc bench-backfill bench-produce bench-drill \
        ssh tunnel aws-down local up demo test load load-stop scoreboard verify verify-negative chaos scale mtls-proof \
        replay-reporting factory test-pipelines lint logs sql-tidb sql-aurora sql-reporting down clean reset
DC := docker compose
TF := terraform -chdir=terraform
CONNECT_IMAGE := redpandadata/connect:4.123.0
LINT_ENV := -e REDPANDA_BROKERS=x -e TIDB_DSN=x -e REPORTING_DSN=x -e AURORA_DSN=x \
            -e MSK_BROKERS=x -e MSK_CA_PEM=x -e MSK_CLIENT_CERT_PEM=x -e MSK_CLIENT_KEY_PEM=x
# The mode of this checkout (local, aws or byoc), from .env; see .env.example.
MODE := $(shell sed -n 's/^DEMO_MODE=//p' .env 2>/dev/null | tail -1)
HOST = $(shell $(TF) output -raw host_public_ip 2>/dev/null)
SSH_KEY ?= $(HOME)/.ssh/tidb-cdc-demo

help: ## Show targets
	@awk 'BEGIN {FS = ":.*## "} /^##@/ {printf "\n%s\n", substr($$0, 5)} /^[a-z0-9-]+:.*## / {printf "  make %-18s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@echo; echo "  This checkout: DEMO_MODE=$(or $(MODE),none)"

##@ On your laptop: AWS and Redpanda BYOC (docs/DEPLOY.md)
aws-up: ## Create the AWS stack (terraform apply), then copy this repo to the EC2 host
	@$(TF) init -input=false >/dev/null && $(TF) apply
	@deploy/push.sh --sync

aws-sync: ## Copy local changes to the host (keeps its mode)
	@deploy/push.sh --sync

byoc-up: ## Run the four pipelines on your BYOC cluster, from a fresh start
	@deploy/byoc.sh up

byoc-verify: ## Load for LOAD_SECONDS (120), then verify every row on BYOC
	@deploy/byoc.sh verify

byoc-status: ## States of the managed pipelines
	@deploy/byoc.sh status

byoc-restart: ## Stop and start one managed pipeline: make byoc-restart P=apply-tidb
	@deploy/byoc.sh restart $(P)

byoc-info: ## The BYOC cluster: state, region, tier, network ID (BYOC_CLUSTER_ID=<id> before aws-up)
	@deploy/byoc.sh info

byoc-replay: ## Rewind a pipeline and re-apply from the log: P=fanout-reporting (default) or P=apply-tidb
	@deploy/byoc.sh replay $(P)

byoc-logs: ## Recent managed-pipeline logs (P=<pipeline> for one)
	@deploy/byoc.sh logs $(P)

byoc-delete: ## Delete the managed pipelines (before aws-down or aws-self-managed)
	@deploy/byoc.sh delete

bench: ## Cloud benchmarks: snapshot, CDC at TPS (3000), backfill, raw produce; then verify (docs/BENCHMARKS.md)
	@TPS=$(or $(TPS),3000) deploy/bench.sh all

bench-cdc: ## Sustained CDC benchmark: make bench-cdc TPS=3000 DURATION=180
	@deploy/bench.sh cdc $(or $(TPS),3000) $(or $(DURATION),180)

bench-backfill: ## Rewind apply-tidb to offset 0 and time the re-apply into TiDB
	@deploy/bench.sh backfill

bench-produce: ## Raw Redpanda produce: RECORDS (1000000) x 1 KiB at RATE records/s (-1 = unlimited)
	@deploy/bench.sh produce $(or $(RECORDS),1000000) $(or $(RATE),-1)

bench-drill: ## BYOC failure drill: restart every managed pipeline and TiDB under load, then verify
	@deploy/bench.sh drill

aws-self-managed: ## Alternative: Redpanda and the pipelines in Docker on the host (needs the license)
	@deploy/push.sh

ssh: ## Open a shell on the EC2 host, in the repo
	@ssh -i $(SSH_KEY) -t ubuntu@$(HOST) 'cd tidb-cdc-redpanda-demo && exec bash -l'

tunnel: ## Forward Grafana (:3000) and, in self-managed mode, Redpanda Console (:8080)
	@echo "Grafana http://localhost:3000   Console http://localhost:8080 (self-managed mode)   Ctrl-C to close"
	@$(TF) output -raw tunnel | sh

aws-down: ## Delete the managed pipelines, then destroy the AWS stack (the BYOC cluster stays)
	@if [ -n "$$($(TF) output -raw byoc_cluster_id 2>/dev/null)" ]; then deploy/byoc.sh delete; fi
	@$(TF) destroy

##@ In a checkout of the stack: the EC2 host, or a laptop (make local)
local: ## Laptop: everything in Docker, with Aurora and MSK stand-ins (local/README.md)
	@local/up.sh

up: ## Start the stack for this checkout's mode
	@case "$(MODE)" in \
	  local) local/up.sh ;; \
	  aws|byoc) deploy/up-aws.sh ;; \
	  *) echo "no DEMO_MODE in .env: on a laptop run make local; for AWS see docs/DEPLOY.md" >&2; exit 1 ;; \
	esac

demo: ## Guided walkthrough, one act at a time (local and aws modes; BYOC: docs/DEMO.md)
	@scripts/demo.sh

test: ## Unattended walkthrough with assertions (local and aws modes; exit 0 = safe to present)
	@AUTO=1 scripts/demo.sh

load: ## Start OLTP load on Aurora and event load on MSK (LOAD_TPS, LOAD_SECONDS)
	@$(DC) --profile load up -d loadgen legacy-producer

load-stop: ## Stop the load generators
	@$(DC) --profile load stop loadgen legacy-producer

scoreboard: ## Live view: throughput, per-row latency and lag per hop (local and aws modes)
	@$(DC) --profile tools run --rm tools tools/scoreboard.py

verify: ## Prove zero loss: counts and content fingerprints across all databases
	@$(DC) --profile tools run --rm -T tools tools/verify.py

verify-negative: ## Show the verifier catches a one-cent change made behind the pipeline's back
	@$(DC) --profile tools run --rm -T tools tools/verify.py --negative-control

chaos: ## Kill pipelines, a broker and TiDB under load, then verify (local and aws modes)
	@scripts/chaos.sh

scale: ## Add TABLES=200 tables to Aurora; the pipeline count does not change (local and aws modes)
	@scripts/scale.sh $(or $(TABLES),200)

mtls-proof: ## Show MSK mutual TLS: refused without a client certificate, accepted with one
	@scripts/mtls-proof.sh

replay-reporting: ## Re-apply reporting from the TiDB changefeed in Redpanda (BYOC: make byoc-replay)
	@if [ "$(MODE)" = byoc ]; then echo "BYOC mode: run make byoc-replay on your laptop" >&2; exit 1; fi
	@$(DC) --profile pipelines stop fanout-reporting
	@$(DC) exec -T redpanda-0 rpk group seek fanout-reporting --to start >/dev/null
	@$(DC) --profile pipelines start fanout-reporting
	@echo "fanout-reporting rewound to the start of every tidb.ledger.* topic; it re-applies idempotently (make verify when its lag reaches 0)"

sql-tidb: ## Open a SQL shell on TiDB
	@docker run --rm -it --network tidbcdc_default mysql:8.4 mysql -h tidb -P 4000 -u root ledger

sql-aurora: ## Open a SQL shell on Aurora (or its stand-in)
	@if [ "$(MODE)" = local ]; then $(DC) exec aurora psql -U ledger_admin -d ledger; \
	else set -a && . ./.env && set +a && PGPASSWORD="$$AURORA_PASSWORD" psql "host=$$AURORA_HOST user=ledger_admin dbname=ledger sslmode=require"; fi

sql-reporting: ## Open a SQL shell on the reporting database
	@$(DC) exec -e PGOPTIONS='-c search_path=ledger' reporting psql -U analytics_admin -d analytics

factory: ## Re-render the CDC pipeline and topics from the Aurora catalog
	@$(DC) --profile tools run --rm -T tools tools/factory.py

logs: ## Follow the pipelines' logs (local and aws modes; BYOC: make byoc-logs)
	@if [ "$(MODE)" = byoc ]; then echo "BYOC mode: run make byoc-logs on your laptop" >&2; exit 1; fi
	@$(DC) --profile pipelines logs -f --tail 20 cdc-aurora apply-tidb msk-ingest fanout-reporting

down: ## Stop everything, keep data
	@$(DC) --profile pipelines --profile load --profile tools --profile init down

clean: ## Stop everything and delete all data volumes and generated files
	@$(DC) --profile pipelines --profile load --profile tools --profile init down -v --remove-orphans
	@find connect/generated config/generated -type f ! -name .gitkeep -delete

reset: ## Fresh start (aws: also resets Aurora and MSK; byoc: make byoc-up on your laptop)
	@case "$(MODE)" in \
	  local) $(MAKE) --no-print-directory clean && local/up.sh ;; \
	  aws) deploy/reset-aws.sh ;; \
	  byoc) echo "BYOC mode: run make byoc-up on your laptop (it stops the managed pipelines, then resets)" >&2; exit 1 ;; \
	  *) echo "no DEMO_MODE in .env: on a laptop run make local; for AWS see docs/DEPLOY.md" >&2; exit 1 ;; \
	esac

##@ No stack needed
test-pipelines: ## Unit-test the Connect pipelines
	@docker run --rm -v $(CURDIR)/connect:/connect $(LINT_ENV) $(CONNECT_IMAGE) test /connect/tests/...

lint: ## Lint every Connect pipeline
	@docker run --rm -v $(CURDIR)/connect:/connect $(LINT_ENV) $(CONNECT_IMAGE) lint \
	  /connect/apply-tidb.yaml /connect/fanout-reporting.yaml /connect/msk-ingest.yaml \
	  /connect/legacy-producer.yaml $(addprefix /,$(wildcard connect/generated/*.yaml))
