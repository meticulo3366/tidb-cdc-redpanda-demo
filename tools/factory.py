#!/usr/bin/env python3
"""Pipeline factory: render CDC pipelines and topics from the Aurora catalog.

The point for the audience: pipelines are generated from the source database
catalog, not written by hand. Adding tables changes no pipeline code and adds
no pipelines; it adds topics and a line in a generated table list.

What it does, idempotently:
  1. Optionally creates SCALE_TABLES extra tables evt_0001..evt_NNNN in Aurora
     (the scale act) plus their TiDB and reporting DDL.
  2. Reads every table in Aurora schema `public` and its primary key columns.
  3. Owns the logical-replication publication used by cdc-aurora, so the
     replication role needs no table ownership (DBA-owned publication).
  4. Renders connect/generated/cdc-aurora.yaml from connect/templates/.
  5. Writes config/generated/topics.txt for redpanda-init.
"""
import argparse
import datetime as dt
import json
import os
import pathlib
import sys

import psycopg

ROOT = pathlib.Path(os.environ.get("DEMO_ROOT", "/demo"))
TEMPLATE = ROOT / "connect/templates/cdc-aurora.yaml.tmpl"
OUT_PIPELINE = ROOT / "connect/generated/cdc-aurora.yaml"
OUT_TOPICS = ROOT / "config/generated/topics.txt"
OUT_TIDB_SQL = ROOT / "config/generated/tidb-scale.sql"
OUT_REPORTING_SQL = ROOT / "config/generated/reporting-scale.sql"
OUT_CATALOG = ROOT / "config/generated/catalog.json"

SLOT = os.environ.get("CDC_SLOT", "tidbcdc_ingest")
PUBLICATION = f"pglog_stream_{SLOT}"
CORE_PARTITIONS = int(os.environ.get("CORE_PARTITIONS", "12"))
SCALE_PARTITIONS = int(os.environ.get("SCALE_PARTITIONS", "1"))
# Tables that exist only downstream of TiDB (fed from MSK, not Aurora).
TIDB_ONLY_TABLES = ["card_authorizations"]

SCALE_AURORA_DDL = """
CREATE TABLE IF NOT EXISTS {t} (
  event_id    bigserial PRIMARY KEY,
  account_id  bigint        NOT NULL,
  kind        text          NOT NULL,
  amount      numeric(18,2) NOT NULL,
  created_at  timestamptz   NOT NULL DEFAULT clock_timestamp()
)"""

SCALE_TIDB_DDL = """CREATE TABLE IF NOT EXISTS ledger.{t} (
  event_id       BIGINT        NOT NULL,
  account_id     BIGINT        NOT NULL,
  kind           VARCHAR(32)   NOT NULL,
  amount         DECIMAL(18,2) NOT NULL,
  created_at     TIMESTAMP(6)  NOT NULL,
  _src_lsn       VARCHAR(32)   NULL,
  _src_commit_ms BIGINT        NULL,
  _applied_at    TIMESTAMP(6)  NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  PRIMARY KEY (event_id) CLUSTERED
);"""

SCALE_REPORTING_DDL = """CREATE TABLE IF NOT EXISTS ledger.{t} (
  event_id         bigint PRIMARY KEY,
  account_id       bigint        NOT NULL,
  kind             text          NOT NULL,
  amount           numeric(18,2) NOT NULL,
  created_at       timestamptz   NOT NULL,
  _src_lsn         text,
  _src_commit_ms   bigint,
  _tidb_applied_at timestamptz,
  _tidb_commit_ms  bigint,
  _reported_at     timestamptz   NOT NULL DEFAULT clock_timestamp()
);
GRANT SELECT, INSERT, UPDATE, DELETE ON ledger.{t} TO reporting_writer;"""


def scale_table_names(n):
    return [f"evt_{i:04d}" for i in range(1, n + 1)]


def read_catalog(conn):
    rows = conn.execute(
        """
        SELECT tc.table_name, kcu.column_name
        FROM information_schema.table_constraints tc
        JOIN information_schema.key_column_usage kcu
          ON kcu.constraint_name = tc.constraint_name
         AND kcu.table_schema = tc.table_schema
         AND kcu.table_name = tc.table_name
        WHERE tc.table_schema = 'public' AND tc.constraint_type = 'PRIMARY KEY'
        ORDER BY tc.table_name, kcu.ordinal_position
        """
    ).fetchall()
    catalog = {}
    for table, column in rows:
        catalog.setdefault(table, []).append(column)
    no_pk = conn.execute(
        """
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
          AND table_name NOT IN (
            SELECT table_name FROM information_schema.table_constraints
            WHERE table_schema = 'public' AND constraint_type = 'PRIMARY KEY')
        """
    ).fetchall()
    for (t,) in no_pk:
        print(f"  skipping {t}: no primary key (CDC upserts need one)", file=sys.stderr)
    return catalog


def ensure_publication(conn, tables):
    exists = conn.execute(
        "SELECT 1 FROM pg_publication WHERE pubname = %s", (PUBLICATION,)
    ).fetchone()
    quoted = ", ".join(f'public."{t}"' for t in tables)
    if not exists:
        conn.execute(f'CREATE PUBLICATION "{PUBLICATION}" FOR TABLE {quoted}')
        return "created"
    current = {
        r[0]
        for r in conn.execute(
            "SELECT tablename FROM pg_publication_tables WHERE pubname = %s AND schemaname = 'public'",
            (PUBLICATION,),
        ).fetchall()
    }
    missing = [t for t in tables if t not in current]
    if missing:
        add = ", ".join(f'public."{t}"' for t in missing)
        conn.execute(f'ALTER PUBLICATION "{PUBLICATION}" ADD TABLE {add}')
        return f"added {len(missing)} tables"
    return "up to date"


def render(catalog, scale):
    tables = sorted(catalog)
    tables_yaml = "\n".join(f"      - {t}" for t in tables)
    pk_map = json.dumps(catalog, sort_keys=True, separators=(",", ":"))
    text = TEMPLATE.read_text()
    text = (
        text.replace("@@TABLES_YAML@@", tables_yaml)
        .replace("@@PK_MAP@@", pk_map)
        .replace("@@TABLE_COUNT@@", str(len(tables)))
        .replace("@@GENERATED_AT@@", dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d %H:%M UTC"))
    )
    OUT_PIPELINE.parent.mkdir(parents=True, exist_ok=True)
    OUT_PIPELINE.write_text(text)

    scale_set = set(scale_table_names(scale))
    lines = []
    for t in tables:
        parts = SCALE_PARTITIONS if t in scale_set else CORE_PARTITIONS
        lines.append(f"aurora.ledger.{t} {parts}")
    for t in tables + TIDB_ONLY_TABLES:
        parts = SCALE_PARTITIONS if t in scale_set else CORE_PARTITIONS
        lines.append(f"tidb.ledger.{t} {parts}")
    lines.append("tidb.ledger._default 1")
    OUT_TOPICS.parent.mkdir(parents=True, exist_ok=True)
    OUT_TOPICS.write_text("\n".join(lines) + "\n")

    names = sorted(scale_set)
    OUT_TIDB_SQL.write_text("".join(SCALE_TIDB_DDL.format(t=t) + "\n" for t in names))
    OUT_REPORTING_SQL.write_text("".join(SCALE_REPORTING_DDL.format(t=t) + "\n" for t in names))
    OUT_CATALOG.write_text(json.dumps({"tables": catalog, "scale_tables": names}, indent=2) + "\n")
    return tables


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--scale-tables", type=int, default=int(os.environ.get("SCALE_TABLES", "0")))
    args = ap.parse_args()

    dsn = os.environ["AURORA_ADMIN_DSN"]
    with psycopg.connect(dsn, autocommit=True) as conn:
        if args.scale_tables:
            for t in scale_table_names(args.scale_tables):
                conn.execute(SCALE_AURORA_DDL.format(t=t))
            conn.execute("GRANT SELECT ON ALL TABLES IN SCHEMA public TO cdc_reader")
        catalog = read_catalog(conn)
        # Keep scale tables already created by an earlier, larger run.
        existing_scale = sum(1 for t in catalog if t.startswith("evt_"))
        scale = max(args.scale_tables, existing_scale)
        pub = ensure_publication(conn, sorted(catalog))
    tables = render(catalog, scale)
    print(f"factory: {len(tables)} source tables ({scale} scale tables), publication {pub}")
    print(f"  pipeline  {OUT_PIPELINE.relative_to(ROOT)}  (1 pipeline for all {len(tables)} tables)")
    print(f"  topics    {OUT_TOPICS.relative_to(ROOT)}  ({len(OUT_TOPICS.read_text().splitlines())} topics)")


if __name__ == "__main__":
    main()
