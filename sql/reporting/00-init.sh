#!/usr/bin/env bash
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  -v writer_password="$WRITER_PASSWORD" -f /sql/01-schema.sql
echo "reporting schema complete"
