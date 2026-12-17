#!/usr/bin/env python3
"""Prove that nothing was lost, duplicated or changed between the databases.

For every table it compares Aurora (source), TiDB (hub) and reporting
(downstream) on:
  - row count
  - an order-independent content fingerprint: the sum over all rows of the
    first 60 bits of md5(canonical row text), computed inside each database
    with equivalent SQL, so the check reads every row and every column
For card_authorizations it reads every record on MSK and compares the set of
auth_ids with TiDB and reporting the same way.

Columns that are transformed downstream are compared after applying the same
rule in SQL (customers.email -> sha256, tax_id -> last 4 digits), so the check
also proves the masking rule ran on every row.

Run it after `make load-stop`: it waits until the pipelines drain (no lag on
apply-tidb and MSK, the fanout within its watermark allowance, row counts
stable), then compares, and keeps re-checking a difference until --timeout. Exit code 0 means every check passed.

  --negative-control  corrupts one TiDB balance by one cent, shows the
                      verifier catches it, then repairs it from Aurora.
"""
import argparse
import json
import os
import pathlib
import sys
import time

import psycopg
import pymysql

ROOT = pathlib.Path(os.environ.get("DEMO_ROOT", "/demo"))
CATALOG = ROOT / "config/generated/catalog.json"
CERTS = ROOT / "certs/generated"
MSK_TOPIC = os.environ.get("MSK_TOPIC", "payments.card-authorizations")

GREEN, RED, BOLD, DIM, RESET = ("\033[32m", "\033[31m", "\033[1m", "\033[2m", "\033[0m") if sys.stdout.isatty() else ("",) * 5
NULL = "~"


def pg(dsn):
    return psycopg.connect(dsn, autocommit=True)


def tidb():
    conn = pymysql.connect(host=os.environ.get("TIDB_HOST", "tidb"), port=4000, user="root",
                           database="ledger", autocommit=True)
    with conn.cursor() as c:
        c.execute("SET time_zone = '+00:00'")
    return conn


def q1(conn, sql, args=None):
    if isinstance(conn, pymysql.connections.Connection):
        with conn.cursor() as c:
            c.execute(sql, args)
            return c.fetchone()
    return conn.execute(sql, args).fetchone()


def aurora_columns(conn, table):
    rows = conn.execute(
        """SELECT column_name, data_type FROM information_schema.columns
           WHERE table_schema = 'public' AND table_name = %s ORDER BY column_name""",
        (table,),
    ).fetchall()
    return [(r[0], r[1]) for r in rows]


# Canonical text of one column, per database. Every database must render the
# same value as the same string.
def canon_pg(col, typ):
    if typ.startswith("timestamp"):
        return f"coalesce(((extract(epoch from {col}) * 1000000)::bigint)::text, '{NULL}')"
    return f"coalesce({col}::text, '{NULL}')"


def canon_tidb(col, typ):
    if typ.startswith("timestamp"):
        return f"coalesce(cast(cast(unix_timestamp({col}) * 1000000 as signed) as char), '{NULL}')"
    return f"coalesce(cast({col} as char), '{NULL}')"


# Downstream transforms, expressed in each dialect: (aurora/pg, tidb, reporting column)
TRANSFORMS = {
    "customers": {
        "email": ("encode(sha256(convert_to(email, 'UTF8')), 'hex')", "sha2(email, 256)", "email_sha256"),
        "tax_id": ("right(tax_id, 4)", "right(tax_id, 4)", "tax_id_last4"),
    }
}


def fingerprint_sql(exprs, dialect):
    row = ", ".join(exprs)
    if dialect == "tidb":
        return f"cast(sum(cast(conv(substr(md5(concat_ws('|', {row})), 1, 15), 16, 10) as unsigned)) as char)"
    return f"coalesce(sum(('x' || substr(md5(concat_ws('|', {row})), 1, 15))::bit(60)::bigint), 0)::text"


def table_queries(table, cols):
    """Return (aurora_sql, tidb_sql, reporting_sql) computing count + fingerprint."""
    a, t, r = [], [], []
    tf = TRANSFORMS.get(table, {})
    for col, typ in cols:
        if col in tf:
            pg_expr, tidb_expr, rep_col = tf[col]
            a.append(f"coalesce({pg_expr}, '{NULL}')")
            t.append(f"coalesce({tidb_expr}, '{NULL}')")
            r.append(f"coalesce({rep_col}::text, '{NULL}')")
        else:
            a.append(canon_pg(col, typ))
            t.append(canon_tidb(col, typ))
            r.append(canon_pg(col, typ))
    return (
        f"SELECT count(*), {fingerprint_sql(a, 'pg')} FROM public.{table}",
        f"SELECT count(*), coalesce({fingerprint_sql(t, 'tidb')}, '0') FROM ledger.{table}",
        f"SELECT count(*), {fingerprint_sql(r, 'pg')} FROM ledger.{table}",
    )


def counts(conns, tables):
    a, t, r = conns
    out = {}
    for table in tables:
        out[table] = (
            q1(a, f"SELECT count(*) FROM public.{table}")[0] if table != "card_authorizations" else None,
            q1(t, f"SELECT count(*) FROM ledger.{table}")[0],
            q1(r, f"SELECT count(*) FROM ledger.{table}")[0],
        )
    return out


def msk_fingerprint():
    """Read every record on MSK (mTLS) and fingerprint the distinct auth_ids."""
    import hashlib
    from confluent_kafka import Consumer, TopicPartition

    conf = {
        "bootstrap.servers": os.environ.get("MSK_BROKERS", "msk:9094"),
        "security.protocol": "SSL",
        "ssl.ca.location": str(CERTS / "ca.crt"),
        "ssl.certificate.location": str(CERTS / "client.crt"),
        "ssl.key.location": str(CERTS / "client.key"),
        "group.id": f"verify-{int(time.time())}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    }
    c = Consumer(conf)
    md = c.list_topics(MSK_TOPIC, timeout=10)
    parts = list(md.topics[MSK_TOPIC].partitions)
    ends = {}
    for p in parts:
        lo, hi = c.get_watermark_offsets(TopicPartition(MSK_TOPIC, p), timeout=10)
        ends[p] = (lo, hi)
    total = sum(hi - lo for lo, hi in ends.values())
    c.assign([TopicPartition(MSK_TOPIC, p, ends[p][0]) for p in parts])
    seen, records, done = set(), 0, {p for p in parts if ends[p][1] <= ends[p][0]}
    deadline = time.time() + 300
    while len(done) < len(parts) and time.time() < deadline:
        for m in c.consume(10000, timeout=1):
            if m.error():
                continue
            records += 1
            e = json.loads(m.value())
            # Canonical text of every column the pipeline writes.
            seen.add("|".join(str(e[k]) for k in MSK_COLUMNS))
            if m.offset() >= ends[m.partition()][1] - 1:
                done.add(m.partition())
    c.close()
    fp = sum(int(hashlib.md5(a.encode()).hexdigest()[:15], 16) for a in seen)
    return records, len(seen), str(fp)


MSK_COLUMNS = ["auth_id", "account_id", "amount", "merchant", "mcc", "decision", "event_ms"]


def _kafka_conf(cluster, group):
    if cluster == "msk":
        return {
            "bootstrap.servers": os.environ.get("MSK_BROKERS", "msk:9094"),
            "security.protocol": "SSL",
            "ssl.ca.location": str(CERTS / "ca.crt"),
            "ssl.certificate.location": str(CERTS / "client.crt"),
            "ssl.key.location": str(CERTS / "client.key"),
            "group.id": group, "enable.auto.commit": False,
        }
    conf = {"bootstrap.servers": os.environ.get("REDPANDA_BROKERS", "redpanda-0:9092"),
            "group.id": group, "enable.auto.commit": False}
    if os.environ.get("REDPANDA_SASL_USER"):
        # A Redpanda Cloud cluster (BYOC mode): TLS with public certificates
        # and SCRAM. Read-only: backlog() fetches committed offsets only.
        conf.update({"security.protocol": "SASL_SSL", "sasl.mechanism": "SCRAM-SHA-256",
                     "sasl.username": os.environ["REDPANDA_SASL_USER"],
                     "sasl.password": os.environ["REDPANDA_SASL_PASSWORD"],
                     "ssl.ca.location": os.environ.get("REDPANDA_CA_LOCATION", "/etc/ssl/certs/ca-certificates.crt")})
    return conf


# (cluster, consumer group, topic prefix) for every consumer in the flow
GROUPS = [
    ("redpanda", "apply-tidb", "aurora.ledger."),
    ("redpanda", "fanout-reporting", "tidb.ledger."),
    ("msk", "tidb-card-authorizations", MSK_TOPIC),
]


def backlog():
    """Total uncommitted messages per consumer group, and the topics' end offsets.

    Reads committed offsets only (OffsetFetch); it never joins or commits."""
    from confluent_kafka import Consumer, TopicPartition
    lags, ends_total = {}, 0
    backlog.tidb_partitions = 0
    for cluster, group, prefix in GROUPS:
        c = Consumer(_kafka_conf(cluster, group))
        try:
            md = c.list_topics(timeout=10)
            tps = [TopicPartition(t, p) for t, tm in md.topics.items()
                   if (t.startswith(prefix) if prefix.endswith(".") else t == prefix)
                   for p in tm.partitions]
            committed = {(x.topic, x.partition): x.offset for x in c.committed(tps, timeout=10)}
            lag = 0
            for tp in tps:
                lo, hi = c.get_watermark_offsets(tp, timeout=10)
                ends_total += hi
                done = committed.get((tp.topic, tp.partition), -1)
                lag += hi - (done if done >= 0 else lo)
            lags[group] = lag
            if group == "fanout-reporting":
                backlog.tidb_partitions = len(tps)
        finally:
            c.close()
    return lags, ends_total


# TiCDC writes a watermark to every partition about once a second; the
# fanout drops them, so a few hundred watermarks are always in flight.
WATERMARK_SLACK = int(os.environ.get("VERIFY_WATERMARK_SLACK", "0"))  # 0 = derive from partitions


TICDC_URL = os.environ.get("TICDC_URL", "http://ticdc:8300")
CHANGEFEED = os.environ.get("CHANGEFEED_ID", "ledger-to-redpanda")


def changefeed_checkpoint_ms():
    """The TiCDC changefeed's checkpoint in ms since the epoch, or None.

    Consumer lag alone cannot see a stalled changefeed: if TiCDC stops
    emitting, the tidb.ledger.* topics stop growing and the fanout's lag is 0
    while reporting falls behind TiDB."""
    import urllib.request
    try:
        with urllib.request.urlopen(f"{TICDC_URL}/api/v2/changefeeds/{CHANGEFEED}/status", timeout=5) as r:
            return int(json.load(r)["checkpoint_ts"]) >> 18
    except Exception:
        return None


def wait_for_drain(conns, tables, timeout):
    print(f"{BOLD}Waiting for every hop to drain{RESET} (consumer lag at 0, changefeed caught up, row counts stable)")
    start, prev, stable = time.time(), None, 0
    while time.time() - start < timeout:
        cur = counts(conns, tables)
        try:
            lags, _ = backlog()
        except Exception as e:  # confluent_kafka.KafkaException
            # Leadership moves right after topics are created or a broker
            # restarts (NOT_LEADER_FOR_PARTITION): not drained yet, read again.
            err = e.args[0].str() if e.args and hasattr(e.args[0], "str") else str(e)
            print(f"  {int(time.time() - start):>4}s  lag unavailable ({err}); retrying", flush=True)
            prev, stable = None, 0
            time.sleep(3)
            continue
        cp = changefeed_checkpoint_ms()
        # Every TiDB change committed before this check started has been emitted.
        cdc_behind = max(0, start - cp / 1000) if cp is not None else 0
        slack = WATERMARK_SLACK or 2 * max(1, backlog.tidb_partitions)
        drained = (lags.get("apply-tidb", 1) == 0 and lags.get("tidb-card-authorizations", 1) == 0
                   and lags.get("fanout-reporting", slack + 1) <= slack and cdc_behind == 0)
        stable = stable + 1 if (cur == prev and drained) else 0
        tot = [sum(v[i] or 0 for v in cur.values()) for i in range(3)]
        lag_txt = "  ".join(f"{g} {v:,}" for g, v in lags.items())
        if cdc_behind:
            lag_txt += f"  ticdc {int(cdc_behind)}s behind"
        print(f"  {int(time.time() - start):>4}s  aurora {tot[0]:>11,}  tidb {tot[1]:>11,}  reporting {tot[2]:>11,}   lag: {lag_txt}", flush=True)
        if stable >= 2:
            return True
        prev = cur
        time.sleep(3)
    return False


def run(args):
    a = pg(os.environ["AURORA_ADMIN_DSN"])
    t = tidb()
    r = pg(os.environ["REPORTING_ADMIN_DSN"])
    catalog = json.loads(CATALOG.read_text())
    source_tables = sorted(catalog["tables"])
    tables = source_tables + ["card_authorizations"]

    deadline = time.time() + args.timeout
    while True:
        if not wait_for_drain((a, t, r), tables, max(10, deadline - time.time())):
            print(f"{RED}Pipelines did not drain within {args.timeout}s. Is load still running? Run make load-stop.{RESET}")
            return 2
        result, report = compare(a, t, r, source_tables, tables, args)
        if result == 0 or time.time() > deadline:
            break
        print(f"{DIM}  not converged yet (a replay or retry may still be applying); checking again{RESET}")
        time.sleep(5)
    print("\n".join(report))
    return result


def compare(a, t, r, source_tables, tables, args):
    """Returns (exit code, report lines)."""
    lines = []
    out = lambda msg="": lines.append(msg)

    out(f"\n{BOLD}{'table':<22}{'aurora':>12}{'tidb':>12}{'reporting':>12}   count   content{RESET}")
    failures = []
    checked_rows = 0
    for table in source_tables:
        cols = aurora_columns(a, table)
        qa, qt, qr = table_queries(table, cols)
        ca, fa = q1(a, qa)
        ct, ft = q1(t, qt)
        cr, fr = q1(r, qr)
        count_ok = ca == ct == cr
        content_ok = str(fa) == str(ft) == str(fr)
        checked_rows += ca + ct + cr
        if not (count_ok and content_ok):
            failures.append(table)
        if args.quiet_scale and table.startswith("evt_") and count_ok and content_ok:
            continue
        mark = lambda b: f"{GREEN}  match{RESET}" if b else f"{RED}  DIFF {RESET}"
        out(f"{table:<22}{ca:>12,}{ct:>12,}{cr:>12,} {mark(count_ok)} {mark(content_ok)}")
        if not content_ok:
            out(f"{DIM}  fingerprints: aurora {fa}  tidb {ft}  reporting {fr}{RESET}")
    scale = [x for x in source_tables if x.startswith("evt_")]
    if args.quiet_scale and scale:
        bad = [x for x in scale if x in failures]
        out(f"{'evt_* scale tables':<22}{len(scale):>12} tables{'':>13} {GREEN if not bad else RED}  {'all match' if not bad else str(len(bad)) + ' differ'}{RESET}")

    # Derived column: every reporting transaction carries the right band.
    bad_band = q1(r, """SELECT count(*) FROM ledger.transactions WHERE amount_band IS DISTINCT FROM
        CASE WHEN amount >= 1000 THEN 'large' WHEN amount >= 100 THEN 'medium' ELSE 'small' END""")[0]
    if bad_band:
        failures.append("transactions.amount_band")
        out(f"{RED}  {bad_band:,} reporting transactions have the wrong amount_band{RESET}")

    # MSK -> TiDB -> reporting
    records, distinct, fm = msk_fingerprint()
    row_t = "concat_ws('|', auth_id, cast(account_id as char), cast(amount as char), merchant, mcc, decision, cast(event_ms as char))"
    row_r = "concat_ws('|', auth_id, account_id::text, amount::text, merchant, mcc, decision, event_ms::text)"
    aq = f"SELECT count(*), coalesce(cast(sum(cast(conv(substr(md5({row_t}), 1, 15), 16, 10) as unsigned)) as char), '0') FROM ledger.card_authorizations"
    rq = f"SELECT count(*), coalesce(sum(('x' || substr(md5({row_r}), 1, 15))::bit(60)::bigint), 0)::text FROM ledger.card_authorizations"
    ct, ft = q1(t, aq)
    cr, fr = q1(r, rq)
    ok_c, ok_f = distinct == ct == cr, fm == str(ft) == str(fr)
    if not (ok_c and ok_f):
        failures.append("card_authorizations")
    mark = lambda b: f"{GREEN}  match{RESET}" if b else f"{RED}  DIFF {RESET}"
    out(f"{'card_authorizations':<22}{distinct:>12,}{ct:>12,}{cr:>12,} {mark(ok_c)} {mark(ok_f)}   {DIM}(source: {records:,} MSK records){RESET}")
    checked_rows += distinct + ct + cr

    out()
    if failures:
        out(f"{RED}{BOLD}FAIL{RESET} {len(failures)} table(s) differ: {', '.join(failures)}")
        return 1, lines
    out(f"{GREEN}{BOLD}PASS{RESET} {len(tables)} tables, {checked_rows:,} rows read and fingerprinted across Aurora/MSK, TiDB and reporting. Nothing lost, duplicated or altered.")
    return 0, lines


def negative_control(args):
    a = pg(os.environ["AURORA_ADMIN_DSN"])
    t = tidb()
    r = pg(os.environ["REPORTING_ADMIN_DSN"])
    tables = sorted(json.loads(CATALOG.read_text())["tables"]) + ["card_authorizations"]
    if not wait_for_drain((a, t, r), tables, args.timeout):
        print(f"{RED}Pipelines did not drain; stop the load (make load-stop) before the negative control.{RESET}")
        return 2
    acct = q1(a, "SELECT min(account_id) FROM accounts")[0]
    print(f"{BOLD}Negative control:{RESET} changing account {acct} in TiDB by one cent, outside any pipeline")
    with t.cursor() as c:
        c.execute("UPDATE accounts SET balance = balance + 0.01 WHERE account_id = %s", (acct,))
    cols = aurora_columns(a, "accounts")
    qa, qt, _ = table_queries("accounts", cols)
    time.sleep(1)
    ca, fa = q1(a, qa)
    ct, ft = q1(t, qt)
    caught = ca == ct and str(fa) != str(ft)
    print(f"  counts equal ({ca:,} = {ct:,}), fingerprints {'differ: the verifier caught it' if caught else 'match: NOT caught'}")
    bal = q1(a, "SELECT balance FROM accounts WHERE account_id = %s", (acct,))[0]
    with t.cursor() as c:
        c.execute("UPDATE accounts SET balance = %s WHERE account_id = %s", (bal, acct))
    ct2, ft2 = q1(t, qt)
    healed = str(ft2) == str(fa)
    print(f"  repaired account {acct} in TiDB from the current Aurora value (balance {bal}); fingerprints {'match again' if healed else 'still differ'}")
    return 0 if caught and healed else 1


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Verify zero data loss across Aurora, MSK, TiDB and reporting")
    ap.add_argument("--timeout", type=int, default=600)
    ap.add_argument("--negative-control", action="store_true")
    ap.add_argument("--quiet-scale", action="store_true", default=True)
    args = ap.parse_args()
    sys.exit(negative_control(args) if args.negative_control else run(args))
