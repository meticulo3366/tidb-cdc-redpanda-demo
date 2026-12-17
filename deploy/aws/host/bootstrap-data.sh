#!/usr/bin/env bash
# Loads the demo schemas, users and seed data into Aurora, reporting and TiDB
# from the shared files in sql/ (synced to /opt/tidbcdc/repo). Idempotent:
# existing schemas are kept and only passwords and grants are re-applied.
#
# Differences from the local stack, all Aurora/RDS-specific:
#   - Aurora cannot create a role WITH REPLICATION; cdc_reader is created
#     WITH LOGIN and granted rds_replication instead.
#   - The logical-replication publication pglog_stream_tidbcdc_ingest is
#     created here by the master user (locally tools/factory.py does it), so
#     cdc_reader needs no table ownership.
#   - Connections use sslmode=require.
# Secrets come from AWS Secrets Manager and are passed to containers through
# the environment, never on a command line.
set -euo pipefail
set -a
# shellcheck source=/dev/null
. /etc/tidbcdc.env
set +a
REPO=/opt/tidbcdc/repo
WORK=$(mktemp -d)
chmod 0700 "$WORK"
trap 'rm -rf "$WORK"' EXIT
log() { echo "[bootstrap $(date -u +%T)] $*"; }

secret() {
  aws secretsmanager get-secret-value --region "$AWS_REGION" --secret-id "$1" \
    --query SecretString --output text
}
APP_JSON=$(secret "$APP_SECRET_ARN")
AURORA_JSON=$(secret "$AURORA_MASTER_SECRET_ARN")
REPORTING_JSON=$(secret "$REPORTING_MASTER_SECRET_ARN")
field() { jq -r "$2" <<<"$1"; }

export CDC_PASSWORD WRITER_PASSWORD
CDC_PASSWORD=$(field "$APP_JSON" .cdc_reader_password)
WRITER_PASSWORD=$(field "$APP_JSON" .reporting_writer_password)

# psql in a postgres:17 container. PGPASSWORD must be exported by the caller.
psql_in() { # host user db [psql args...]
  local host=$1 user=$2 db=$3
  shift 3
  docker run --rm -i --network host \
    -e PGPASSWORD -e PGSSLMODE=require -e CDC_PASSWORD -e WRITER_PASSWORD \
    -v "$REPO:/repo:ro" -v "$WORK:/work:ro" \
    postgres:17 psql -X -q -v ON_ERROR_STOP=1 -h "$host" -U "$user" -d "$db" "$@"
}

wait_pg() { # host user db
  for _ in $(seq 1 60); do
    psql_in "$1" "$2" "$3" -tAc 'select 1' >/dev/null 2>&1 && return 0
    sleep 10
  done
  log "cannot reach PostgreSQL at $1"
  return 1
}

# ---------------------------------------------------------------- Aurora

aurora() {
  local user
  user=$(field "$AURORA_JSON" .username)
  PGPASSWORD=$(field "$AURORA_JSON" .password)
  export PGPASSWORD
  wait_pg "$AURORA_HOST" "$user" ledger

  if [[ "$(psql_in "$AURORA_HOST" "$user" ledger -tAc "select to_regclass('public.customers') is not null")" != "t" ]]; then
    [[ -f "$REPO/sql/aurora/01-schema.sql" ]] || { log "missing sql/aurora/01-schema.sql"; return 1; }
    sed -e 's/WITH LOGIN REPLICATION PASSWORD/WITH LOGIN PASSWORD/' \
      "$REPO/sql/aurora/01-schema.sql" >"$WORK/aurora-schema.sql"
    printf '%s\n' '\getenv cdc_password CDC_PASSWORD' '\i /work/aurora-schema.sql' \
      >"$WORK/aurora-init.sql"
    chmod 0644 "$WORK"/*.sql
    log "Aurora: schema"
    psql_in "$AURORA_HOST" "$user" ledger -f /work/aurora-init.sql
    if [[ -f "$REPO/sql/aurora/02-seed.sql" ]]; then
      log "Aurora: seed (${SEED_CUSTOMERS} customers, ${SEED_ACCOUNTS} accounts, ${SEED_TRANSACTIONS} transactions)"
      psql_in "$AURORA_HOST" "$user" ledger \
        -v customers="$SEED_CUSTOMERS" -v accounts="$SEED_ACCOUNTS" \
        -v transactions="$SEED_TRANSACTIONS" -f /repo/sql/aurora/02-seed.sql
    fi
  else
    log "Aurora: schema exists; refreshing cdc_reader password"
    printf '%s\n' '\getenv cdc_password CDC_PASSWORD' \
      "ALTER ROLE cdc_reader WITH LOGIN PASSWORD :'cdc_password';" >"$WORK/aurora-pw.sql"
    chmod 0644 "$WORK/aurora-pw.sql"
    psql_in "$AURORA_HOST" "$user" ledger -f /work/aurora-pw.sql
  fi

  log "Aurora: rds_replication grant and publication"
  psql_in "$AURORA_HOST" "$user" ledger <<'SQL'
GRANT rds_replication TO cdc_reader;
DO $$
DECLARE
  pub  constant text := 'pglog_stream_tidbcdc_ingest';
  tbls text;
BEGIN
  -- Every public table with a primary key, as tools/factory.py selects them.
  SELECT string_agg(format('public.%I', c.relname), ', ' ORDER BY c.relname) INTO tbls
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'public'
  JOIN pg_constraint k ON k.conrelid = c.oid AND k.contype = 'p'
  WHERE c.relkind = 'r'
    AND NOT EXISTS (SELECT 1 FROM pg_publication_tables p
                    WHERE p.pubname = pub AND p.schemaname = 'public' AND p.tablename = c.relname);
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = pub) THEN
    IF tbls IS NULL THEN
      RAISE EXCEPTION 'no public table with a primary key to publish';
    END IF;
    EXECUTE format('CREATE PUBLICATION %I FOR TABLE %s', pub, tbls);
  ELSIF tbls IS NOT NULL THEN
    EXECUTE format('ALTER PUBLICATION %I ADD TABLE %s', pub, tbls);
  END IF;
END $$;
SQL
}

# ---------------------------------------------------------------- reporting

reporting() {
  local user
  user=$(field "$REPORTING_JSON" .username)
  PGPASSWORD=$(field "$REPORTING_JSON" .password)
  export PGPASSWORD
  wait_pg "$REPORTING_HOST" "$user" analytics

  if [[ "$(psql_in "$REPORTING_HOST" "$user" analytics -tAc "select to_regnamespace('ledger') is not null")" != "t" ]]; then
    [[ -f "$REPO/sql/reporting/01-schema.sql" ]] || { log "missing sql/reporting/01-schema.sql"; return 1; }
    printf '%s\n' '\getenv writer_password WRITER_PASSWORD' '\i /repo/sql/reporting/01-schema.sql' \
      >"$WORK/reporting-init.sql"
    chmod 0644 "$WORK/reporting-init.sql"
    log "reporting: schema"
    psql_in "$REPORTING_HOST" "$user" analytics -f /work/reporting-init.sql
  else
    log "reporting: schema exists; refreshing reporting_writer password"
    printf '%s\n' '\getenv writer_password WRITER_PASSWORD' \
      "ALTER ROLE reporting_writer WITH LOGIN PASSWORD :'writer_password';" >"$WORK/reporting-pw.sql"
    chmod 0644 "$WORK/reporting-pw.sql"
    psql_in "$REPORTING_HOST" "$user" analytics -f /work/reporting-pw.sql
  fi
  if [[ -s "$REPO/config/generated/reporting-scale.sql" ]]; then
    log "reporting: scale tables"
    psql_in "$REPORTING_HOST" "$user" analytics -f /repo/config/generated/reporting-scale.sql
  fi
}

# ---------------------------------------------------------------- TiDB

mysql_in() { # host port user [mysql args...]; MYSQL_PWD must be exported (may be empty)
  local host=$1 port=$2 user=$3
  shift 3
  docker run --rm -i --network host -e MYSQL_PWD \
    -v "$REPO:/repo:ro" \
    mysql:8.4 mysql -h "$host" -P "$port" -u "$user" "$@"
}

tidb_self_managed() {
  local root_pw connect_pw
  root_pw=$(field "$APP_JSON" .tidb_root_password)
  connect_pw=$(field "$APP_JSON" .tidb_connect_password)

  # A fresh TiDB has root without a password: set it once.
  export MYSQL_PWD=""
  if mysql_in 127.0.0.1 "$TIDB_PORT" root -e 'select 1' >/dev/null 2>&1; then
    log "TiDB: setting the root password"
    printf "ALTER USER 'root'@'%%' IDENTIFIED BY '%s';\n" "$root_pw" |
      mysql_in 127.0.0.1 "$TIDB_PORT" root
  fi
  export MYSQL_PWD="$root_pw"

  if [[ -f "$REPO/sql/tidb/01-schema.sql" ]]; then
    log "TiDB: schema"
    mysql_in 127.0.0.1 "$TIDB_PORT" root <"$REPO/sql/tidb/01-schema.sql"
  else
    log "missing sql/tidb/01-schema.sql"
    return 1
  fi
  if [[ -s "$REPO/config/generated/tidb-scale.sql" ]]; then
    log "TiDB: scale tables"
    mysql_in 127.0.0.1 "$TIDB_PORT" root ledger <"$REPO/config/generated/tidb-scale.sql"
  fi

  log "TiDB: connect_writer user"
  printf "%s\n" \
    "CREATE USER IF NOT EXISTS 'connect_writer'@'%' IDENTIFIED BY '${connect_pw}';" \
    "ALTER USER 'connect_writer'@'%' IDENTIFIED BY '${connect_pw}';" \
    "GRANT SELECT, INSERT, UPDATE, DELETE ON ledger.* TO 'connect_writer'@'%';" |
    mysql_in 127.0.0.1 "$TIDB_PORT" root
}

tidb_cloud() {
  local user
  user=$(field "$APP_JSON" .tidb_cloud_user)
  if [[ -z "$user" || -z "$TIDB_HOST" ]]; then
    log "TiDB Cloud: tidb_cloud_user or tidb_host not set; load sql/tidb/01-schema.sql yourself"
    return 0
  fi
  MYSQL_PWD=$(field "$APP_JSON" .tidb_cloud_password)
  export MYSQL_PWD
  log "TiDB Cloud: schema on ${TIDB_HOST}"
  mysql_in "$TIDB_HOST" "$TIDB_PORT" "$user" --ssl-mode=REQUIRED <"$REPO/sql/tidb/01-schema.sql"
  if [[ -s "$REPO/config/generated/tidb-scale.sql" ]]; then
    mysql_in "$TIDB_HOST" "$TIDB_PORT" "$user" --ssl-mode=REQUIRED ledger <"$REPO/config/generated/tidb-scale.sql"
  fi
}

aurora
reporting
if [[ "$TIDB_MODE" == "ec2" ]]; then tidb_self_managed; else tidb_cloud; fi
log "bootstrap complete"
