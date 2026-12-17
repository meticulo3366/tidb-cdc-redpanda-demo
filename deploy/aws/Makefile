# AWS deployment of the TiDB CDC demo. Run from the repo root with
# make -C deploy/aws <target>, or from this directory. See docs/AWS.md.
SHELL := /bin/bash
.DEFAULT_GOAL := help

TF_DIR := terraform
TF     := terraform -chdir=$(TF_DIR)
TFVARS ?= $(CURDIR)/$(TF_DIR)/terraform.tfvars
export TFVARS

.PHONY: help render lint aws-init aws-validate aws-cost aws-plan aws-apply \
        aws-secrets aws-destroy aws-output aws-shell aws-load

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | sed 's/:.*## /\t/' | expand -t 16

render: ## Render connect/*.yaml for Redpanda Cloud into rendered/
	./render-pipelines.sh

lint: ## Render, then lint the result with the Redpanda Connect image (Docker)
	./render-pipelines.sh --lint

aws-init: ## terraform init
	$(TF) init

aws-validate: ## terraform fmt -check and validate (no cloud access)
	$(TF) fmt -check -recursive
	$(TF) validate

aws-cost: ## Print the rough monthly cost for the current tfvars
	./cost-estimate.sh "$(TFVARS)"

aws-plan: render aws-cost ## Plan (phase 1 until the cluster exists)
	./apply.sh --plan

aws-apply: render aws-cost ## Apply in phases: infrastructure and cluster, secrets, peering and pipelines
	./apply.sh

aws-secrets: ## Create or update the pipeline secrets in Redpanda Cloud
	./create-secrets.sh

aws-destroy: ## Destroy everything, including the Redpanda BYOC cluster
	./apply.sh --destroy

aws-output: ## Show Terraform outputs
	$(TF) output

aws-shell: ## Open an SSM session on the demo host
	aws ssm start-session --target "$$($(TF) output -raw host_instance_id)"

aws-load: ## Run the pgbench load against Aurora on the demo host (LOAD_TPS, LOAD_SECONDS)
	aws ssm send-command --instance-ids "$$($(TF) output -raw host_instance_id)" \
	  --document-name AWS-RunShellScript --comment "tidbcdc load" \
	  --parameters 'commands=["sudo LOAD_TPS=$(or $(LOAD_TPS),1000) LOAD_SECONDS=$(or $(LOAD_SECONDS),600) /opt/tidbcdc/host/run-load.sh"]' \
	  --query 'Command.CommandId' --output text
