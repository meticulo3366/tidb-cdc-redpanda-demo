# Benchmarks on AWS with Redpanda BYOC

Measured on 2026-12-17 on the deployment this repository builds (main path,
BYOC mode). Every figure comes from the data itself: per-row latency from the
commit and apply timestamps each row carries, change rates from topic
offsets, and zero loss from `make verify`, which fingerprints every row in
every database. Rerun them with `make bench` (and the targets below) from
your laptop.

These are results on a small, cost-conscious test bed, not sizing claims.
Size production on Redpanda BYOC tiers with your Redpanda team.

## Test bed

| Component | What ran |
|---|---|
| Redpanda | A Redpanda BYOC cluster on AWS, the smallest throughput tier (published rating: 20 MBps ingress, 60 MBps egress), three brokers on Graviton, in the same account and region as everything else |
| Pipelines | The four managed Redpanda Connect pipelines (`cdc-aurora`, `apply-tidb`, `msk-ingest`, `fanout-reporting`), CPU requests 1, 2, 0.5 and 2 |
| Source | Amazon Aurora PostgreSQL 17, one `db.r7g.large` writer (2 vCPU), logical replication |
| Existing streams | Amazon MSK 3.9, three `kafka.t3.small` brokers, TLS client authentication |
| TiDB | PD, TiKV, TiDB and TiCDC v8.5.8, one of each, on one `m7g.4xlarge` EC2 host, which also runs reporting PostgreSQL, the load generators and the benchmark clients |
| Network | The BYOC VPC peered with the demo VPC; the pipelines reach Aurora, MSK, TiDB and reporting over the peering |

## Results

| Benchmark | Result |
|---|---|
| Initial snapshot (`make bench`, snapshot step) | 1,620,000 rows from Aurora through Redpanda into TiDB in 68.3 s, first row applied to last: 23,714 rows/s. Reporting (through TiCDC and Redpanda) had its last row 127 s after its first. |
| Sustained CDC, 16 pgbench clients (`make bench-cdc TPS=3000`) | Aurora sustained 1,331 TPS: 4,941 row changes/s captured. Aurora commit to TiDB: p50 256 ms, p95 419 ms, p99 500 ms. |
| Sustained CDC, 64 pgbench clients (`deploy/bench.sh cdc 10000 180 64`) | Aurora sustained 1,909 TPS, the most its 2-vCPU writer committed: 7,062 row changes/s captured. Aurora commit to TiDB: p50 375 ms, p95 550 ms, p99 618 ms. MSK event to TiDB: p50 74 ms, p99 114 ms. |
| Backfill (`make bench-backfill`) | `apply-tidb` rewound to offset 0 re-applied every retained change, 3,795,283, into TiDB in 167 s: 22,724 changes/s. |
| Raw produce at the tier's rated ingress (`make bench-produce RECORDS=2400000 RATE=20000`) | 19.5 MB/s for 120 s, 1 KiB records, `acks=all`, replication factor 3, 12 partitions, SASL over TLS: p50 5 ms, p95 8 ms, p99 10 ms, p99.9 355 ms. |
| Raw produce, as fast as one producer goes (`make bench-produce RECORDS=2000000`) | 69,628 records/s, 68.0 MB/s, `acks=all`, about 3.4 times the tier's rated ingress. Latency at saturation is queueing (p99 712 ms), not the broker's. |
| Failure drill (`make bench-drill`) | Under load at 1,000 TPS: each managed pipeline stopped and started (`apply-tidb`, `cdc-aurora`, `fanout-reporting`, `msk-ingest`) and TiDB restarted, then `make verify`: PASS, 11,913,099 rows read and fingerprinted across Aurora/MSK, TiDB and reporting. Nothing lost, duplicated or altered. |
| Zero loss after load (`make byoc-verify`) | PASS, 5,968,473 rows fingerprinted after 120 s at 1,000 TPS; Aurora commit to TiDB p50 182 ms, p99 313 ms in that run. |

## What limits what

- **Sustained CDC is bounded by the source.** With 64 pgbench clients the
  2-vCPU Aurora writer reached 1,909 TPS while the pipelines kept per-row
  latency under a second at p99. A larger Aurora instance raises the rate;
  the pipelines can be given more CPU each (up to 72 compute units).
- **The backfill is bounded by TiDB on one host.** 22.7k changes/s is what
  one TiKV accepted from `apply-tidb`'s multi-statement batches.
- **TiDB to reporting adds about 2 seconds.** That hop is TiCDC: it emits a
  change once TiKV's resolved timestamp passes it. Measured TiDB commit to
  reporting: p50 2.07 s and p99 2.67 s at 4,941 changes/s; p50 2.28 s and
  p99 5.54 s at 7,062 changes/s. Tune with PingCAP for a lower figure.
- **Produce latency at saturation is client queueing.** Quote the fixed-rate
  run for latency and the unlimited run for throughput.

## Reproduce

From your laptop, with the deployment up in BYOC mode (`make byoc-up`):

```bash
make bench                                     # snapshot, CDC at 3,000 TPS, backfill, produce, then verify
make bench-cdc TPS=3000 DURATION=180           # sustained CDC (16 pgbench clients)
deploy/bench.sh cdc 10000 180 64               # sustained CDC with 64 clients
make bench-backfill                            # rewind apply-tidb to offset 0, time the re-apply
make bench-produce RECORDS=2400000 RATE=20000  # produce latency at a fixed rate
make bench-produce RECORDS=2000000             # produce throughput, unlimited
make bench-drill                               # failure drill on BYOC, then verify
```

The measurements run on the host (`scripts/bench.sh`); `deploy/bench.sh`
adds the steps that call the Redpanda Cloud API. The produce benchmark writes
to the topic `bench.produce` (one-hour retention), which the demo user may
create through its `bench.` ACL. Each run's output is a table you can paste
into this file.
