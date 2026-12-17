SHELL := /bin/bash
.DEFAULT_GOAL := help
.PHONY: help up demo test load load-stop scoreboard verify verify-negative chaos scale mtls-proof replay-reporting factory test-pipelines lint logs sql-tidb sql-aurora sql-reporting down clean reset
DC := docker compose
CONNECT_IMAGE := redpandadata/connect:4.123.0
LINT_ENV := -e REDPANDA_BROKERS=x -e TIDB_DSN=x -e REPORTING_DSN=x -e AURORA_DSN=x \
            -e MSK_BROKERS=x -e MSK_CA_PEM=x -e MSK_CLIENT_CERT_PEM=x -e MSK_CLIENT_KEY_PEM=x

help: ## Show targets
	@grep -E '^[a-z0-9-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-16s %s\n", $$1, $$2}'

up: ## Start everything: infrastructure, factory, topics, changefeed, pipelines
	@scripts/up.sh

demo: ## Guided walkthrough, one act at a time (press Enter to advance)
	@scripts/demo.sh

test: ## Unattended run of the whole walkthrough with assertions (exit 0 = safe to present)
	@AUTO=1 scripts/demo.sh

load: ## Start OLTP load on Aurora and event load on MSK (LOAD_TPS, LOAD_SECONDS)
	@$(DC) --profile load up -d loadgen legacy-producer

load-stop: ## Stop the load generators
	@$(DC) --profile load stop loadgen legacy-producer

scoreboard: ## Live view: throughput, per-row latency and lag per hop
	@$(DC) --profile tools run --rm tools tools/scoreboard.py

verify: ## Prove zero loss: counts and content fingerprints across all databases
	@$(DC) --profile tools run --rm -T tools tools/verify.py

verify-negative: ## Show the verifier catches a one-cent change made behind the pipeline's back
	@$(DC) --profile tools run --rm -T tools tools/verify.py --negative-control

chaos: ## Kill pipelines, a broker and TiDB under load, then verify every row
	@scripts/chaos.sh

scale: ## Add TABLES=200 tables to Aurora; the pipeline count does not change
	@scripts/scale.sh $(or $(TABLES),200)

mtls-proof: ## Show MSK mutual TLS: refused without a client certificate, accepted with one
	@scripts/mtls-proof.sh

replay-reporting: ## Re-apply the reporting database from the TiDB changefeed kept in Redpanda
	@$(DC) --profile pipelines stop fanout-reporting
	@$(DC) exec -T redpanda-0 rpk group seek fanout-reporting --to start >/dev/null
	@$(DC) --profile pipelines start fanout-reporting
	@echo "fanout-reporting rewound to the start of every tidb.ledger.* topic; it re-applies idempotently (make verify when its lag reaches 0)"

sql-tidb: ## Open a SQL shell on TiDB
	@docker run --rm -it --network tidbcdc_default mysql:8.4 mysql -h tidb -P 4000 -u root ledger

sql-aurora: ## Open a SQL shell on the Aurora stand-in
	@$(DC) exec aurora psql -U ledger_admin -d ledger

sql-reporting: ## Open a SQL shell on the reporting database
	@$(DC) exec -e PGOPTIONS='-c search_path=ledger' reporting psql -U analytics_admin -d analytics

factory: ## Re-render the CDC pipeline and topics from the Aurora catalog
	@$(DC) --profile tools run --rm -T tools tools/factory.py

test-pipelines: ## Unit-test the Connect pipelines (no stack needed)
	@docker run --rm -v $(CURDIR)/connect:/connect $(LINT_ENV) $(CONNECT_IMAGE) test /connect/tests/...

lint: ## Lint every Connect pipeline (no stack needed)
	@docker run --rm -v $(CURDIR)/connect:/connect $(LINT_ENV) $(CONNECT_IMAGE) lint \
	  /connect/apply-tidb.yaml /connect/fanout-reporting.yaml /connect/msk-ingest.yaml \
	  /connect/legacy-producer.yaml $(addprefix /,$(wildcard connect/generated/*.yaml))

logs: ## Follow pipeline logs
	@$(DC) --profile pipelines logs -f --tail 20 cdc-aurora apply-tidb msk-ingest fanout-reporting

down: ## Stop everything, keep data
	@$(DC) --profile pipelines --profile load --profile tools --profile init down

clean: ## Stop everything and delete all data volumes and generated files
	@$(DC) --profile pipelines --profile load --profile tools --profile init down -v --remove-orphans
	@find connect/generated config/generated -type f ! -name .gitkeep -delete

reset: ## Fresh start: clean, then up (AWS mode: also resets Aurora and MSK)
	@if grep -qs '^AURORA_HOST=' .env; then deploy/aws-ec2/reset-aws.sh; else $(MAKE) --no-print-directory clean up; fi
