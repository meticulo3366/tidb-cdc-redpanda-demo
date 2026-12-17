#!/usr/bin/env bash
# Scale act: add N tables to Aurora and show that the pipeline count does not
# change. The factory reads the catalog, adds the tables to the one CDC
# pipeline, creates their topics and target DDL; TiCDC picks the new TiDB
# tables up by its filter; the apply and fanout pipelines route by header.
#
#   scripts/scale.sh 200
source "$(dirname "$0")/lib.sh"
require_mode local aws
N="${1:-${SCALE_TABLES:-200}}"

log "adding $N tables to Aurora and re-rendering from the catalog"
SCALE_TABLES="$N" docker compose --profile tools run --rm -T -e SCALE_TABLES="$N" tools tools/factory.py

log "creating topics for the new tables"
dc --profile init run --rm -T redpanda-init

log "creating the tables in TiDB and reporting"
dc --profile init run --rm -T tidb-schema
reporting_sql -q -v ON_ERROR_STOP=1 -f /generated/reporting-scale.sql >/dev/null
ok "target tables ready"

log "reloading cdc-aurora with the new table list (same pipeline, resumes from its slot)"
dc --profile pipelines up -d --force-recreate cdc-aurora >/dev/null 2>&1
wait_for "cdc-aurora ready" 120 curl -sf http://127.0.0.1:4195/ready

log "waiting for TiCDC to replicate the new tables' DDL (one statement at a time: a few minutes for 200)"
changefeed_catch_up 900 || die "the TiCDC changefeed has not caught up after 900 s (cdc cli changefeed query)"
ok "changefeed caught up"

tables=$(python3 -c "import json;print(len(json.load(open('config/generated/catalog.json'))['tables']))")
topics=$(wc -l < config/generated/topics.txt | tr -d ' ')
pipelines=$(dc --profile pipelines ps --services --status running | grep -cE '^(cdc-aurora|apply-tidb|msk-ingest|fanout-reporting)$')
cat <<MSG

${B}Captured tables: ${tables}   topics: ${topics}   pipelines: ${pipelines}${X}
Pipelines scale with sources and targets, not with tables.
Run load with the scale tables included:  SCALE_TABLES=${N} make load
MSG
