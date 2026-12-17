#!/usr/bin/env python3
"""Live scoreboard: throughput, per-row latency and lag on every hop.

Throughput comes from the pipelines' Prometheus metrics. Latency is measured
from the data itself: every row carries the time its source committed and the
time each database applied it, so the percentiles below are per-row facts,
not estimates.

  hop                     source of the numbers
  Aurora -> TiDB          TiDB _applied_at - _src_commit_ms
  MSK -> TiDB             TiDB _applied_at - event_ms
  TiDB -> reporting       reporting _reported_at - _tidb_commit_ms
  Aurora -> reporting     reporting _reported_at - _src_commit_ms (end to end)
"""
import json
import os
import statistics
import sys
import time
import urllib.parse
import urllib.request

import psycopg
import pymysql

PROM = os.environ.get("PROMETHEUS_URL", "http://prometheus:9090")
WINDOW_S = int(os.environ.get("SCOREBOARD_WINDOW", "15"))
B, D, G, Y, R, X = ("\033[1m", "\033[2m", "\033[32m", "\033[33m", "\033[31m", "\033[0m")
LATENCY_TABLES = ["transactions", "ledger_entries", "accounts", "risk_scores"]


def prom(query):
    url = f"{PROM}/api/v1/query?" + urllib.parse.urlencode({"query": query})
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            data = json.load(r)["data"]["result"]
        return {tuple(sorted(x["metric"].items())): float(x["value"][1]) for x in data}
    except Exception:
        return {}


def prom_scalar(query):
    v = prom(query)
    return sum(v.values()) if v else None


def pct(values, p):
    if not values:
        return None
    values = sorted(values)
    k = max(0, min(len(values) - 1, int(round(p / 100 * (len(values) - 1)))))
    return values[k]


def fmt_ms(v):
    if v is None:
        return f"{D}{'-':>7}{X}"
    col = G if v < 1000 else Y if v < 5000 else R
    return f"{col}{v:>7,.0f}{X}"


def fmt_rate(v):
    return f"{D}{'-':>10}{X}" if v is None else f"{v:>10,.0f}"


def tidb_latencies(conn):
    out = []
    with conn.cursor() as c:
        for t in LATENCY_TABLES:
            c.execute(
                f"SELECT unix_timestamp(_applied_at) * 1000 - _src_commit_ms FROM ledger.{t} "
                f"WHERE _applied_at > now() - INTERVAL {WINDOW_S} SECOND AND _src_commit_ms IS NOT NULL "
                f"LIMIT 5000"
            )
            out += [float(r[0]) for r in c.fetchall() if r[0] is not None]
    return out


def msk_latencies(conn):
    with conn.cursor() as c:
        c.execute(
            "SELECT unix_timestamp(_applied_at) * 1000 - event_ms FROM ledger.card_authorizations "
            f"WHERE _applied_at > now() - INTERVAL {WINDOW_S} SECOND LIMIT 5000"
        )
        return [float(r[0]) for r in c.fetchall() if r[0] is not None]


def reporting_latencies(conn):
    hop, e2e = [], []
    for t in LATENCY_TABLES:
        rows = conn.execute(
            f"SELECT extract(epoch from _reported_at) * 1000 - _tidb_commit_ms, "
            f"extract(epoch from _reported_at) * 1000 - _src_commit_ms FROM ledger.{t} "
            f"WHERE _reported_at > clock_timestamp() - interval '{WINDOW_S} seconds' LIMIT 5000"
        ).fetchall()
        hop += [float(a) for a, _ in rows if a is not None]
        e2e += [float(b) for _, b in rows if b is not None]
    return hop, e2e


def slot_lag(conn):
    row = conn.execute(
        "SELECT coalesce(max(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)), 0) "
        "FROM pg_replication_slots WHERE slot_name = %s", (os.environ.get("CDC_SLOT", "tidbcdc_ingest"),)
    ).fetchone()
    return int(row[0]) if row else None


def main():
    aurora = psycopg.connect(os.environ["AURORA_ADMIN_DSN"], autocommit=True)
    reporting = psycopg.connect(os.environ["REPORTING_ADMIN_DSN"], autocommit=True)
    tidb = pymysql.connect(host=os.environ.get("TIDB_HOST", "tidb"), port=4000, user="root",
                           database="ledger", autocommit=True)
    with tidb.cursor() as c:
        c.execute("SET time_zone = '+00:00'")
    once = "--once" in sys.argv
    while True:
        w = f"[{WINDOW_S}s]"
        captured = prom_scalar(f"sum(rate(cdc_changes_captured[{w[1:-1]}]))")
        to_tidb = prom_scalar(f'sum(rate(cdc_rows_submitted{{target="tidb"}}[{w[1:-1]}]))')
        msk_rows = prom_scalar(f'sum(rate(output_sent{{pipeline="msk-ingest"}}[{w[1:-1]}]))')
        to_rep = prom_scalar(f'sum(rate(cdc_rows_submitted{{target="reporting"}}[{w[1:-1]}]))')
        lag = prom('sum by (pipeline) (redpanda_lag)')
        lag_by = {dict(k).get("pipeline"): v for k, v in lag.items()}
        ticdc_lag = prom_scalar("max(ticdc_owner_checkpoint_ts_lag)")

        t_lat = tidb_latencies(tidb)
        m_lat = msk_latencies(tidb)
        r_hop, r_e2e = reporting_latencies(reporting)
        slot = slot_lag(aurora)

        lines = [
            f"{B}TiDB CDC scoreboard{X}  {D}{time.strftime('%H:%M:%S')}  window {WINDOW_S}s  (Ctrl-C to exit){X}",
            "",
            f"{B}{'hop':<26}{'rows/s':>10}{'p50 ms':>9}{'p95 ms':>9}{'p99 ms':>9}{'rows':>8}   backlog{X}",
            f"{'Aurora -> Redpanda':<26}{fmt_rate(captured)}{'':>27}{'':>8}   slot {slot or 0:,} bytes",
            f"{'Aurora -> TiDB':<26}{fmt_rate(to_tidb)}  {fmt_ms(pct(t_lat, 50))}  {fmt_ms(pct(t_lat, 95))}  {fmt_ms(pct(t_lat, 99))}{len(t_lat):>8}   {int(lag_by.get('apply-tidb', 0)):,} msgs",
            f"{'MSK (mTLS) -> TiDB':<26}{fmt_rate(msk_rows)}  {fmt_ms(pct(m_lat, 50))}  {fmt_ms(pct(m_lat, 95))}  {fmt_ms(pct(m_lat, 99))}{len(m_lat):>8}   {int(lag_by.get('msk-ingest', 0)):,} msgs",
            f"{'TiDB -> reporting':<26}{fmt_rate(to_rep)}  {fmt_ms(pct(r_hop, 50))}  {fmt_ms(pct(r_hop, 95))}  {fmt_ms(pct(r_hop, 99))}{len(r_hop):>8}   {int(lag_by.get('fanout-reporting', 0)):,} msgs, TiCDC {'-' if ticdc_lag is None else f'{ticdc_lag:.1f}s'}",
            f"{B}{'Aurora -> reporting (e2e)':<26}{X}{'':>10}  {fmt_ms(pct(r_e2e, 50))}  {fmt_ms(pct(r_e2e, 95))}  {fmt_ms(pct(r_e2e, 99))}{len(r_e2e):>8}",
            "",
            f"{D}Latency is per row: source commit time vs the time each database applied the row.{X}",
            f"{D}rows/s from the pipelines' metrics: changes captured from Aurora, rows submitted to each database.{X}",
        ]
        if once:
            print("\n".join(lines))
            return
        sys.stdout.write("\033[H\033[2J" + "\n".join(lines) + "\n")
        sys.stdout.flush()
        time.sleep(2)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
