#!/usr/bin/env bash
# Runs once when the aurora container initialises its data directory.
set -euo pipefail
psql=(psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB")
"${psql[@]}" -v cdc_password="$CDC_PASSWORD" -f /sql/01-schema.sql
"${psql[@]}" \
  -v customers="${SEED_CUSTOMERS:-20000}" \
  -v accounts="${SEED_ACCOUNTS:-50000}" \
  -v transactions="${SEED_TRANSACTIONS:-500000}" \
  -f /sql/02-seed.sql
echo "aurora seed complete"
