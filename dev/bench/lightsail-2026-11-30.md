# Yo hub on Murmur: Lightsail scaling, 2026-11-30

AWS Lightsail eu-north-1, `small_3_0` (2 vCPU burstable, 2 GB, Ubuntu 24.04), one hub per instance, hubs and load
host in one zone over private addresses. Load: closed-loop POSTs (`rawload`, route `mixed`: senders post through
every hub), 32 connections per hub, constant load per hub. Nobody fetches, so stored Yos pile up. Raw per-step data,
per-second rates and parity-backlog samples are in `lightsail-2026-11-30.jsonl`.

The planned 40-hub run did not happen: the account's Lightsail quota is 8 instances in eu-north-1, and other regions
are denied. The largest run was 7 hubs + 1 load host.

Yos/s = accepted POSTs (202) per second after the first 2 s. "2nd half" = the last 60 s of a 120 s step.
Efficiency = per-hub rate / per-hub rate at k=1. Valid = steal ≤ 5%, errors ≤ 1%, load host ≤ 85% busy.

## Series A: one mesh grown by joins, Yos kept (120 s steps, 128 accounts per hub)

| hubs | Yos/s | per hub | eff. | 2nd half per hub | p50 ms | p99 ms | hub CPU % | steal % | join rebalance s | valid |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | 1333 | 1333 | 1.00 | 1226 | 21.5 | 76.6 | 181 | 0.2 | n/a | yes |
| 2 | 3216 | 1608 | 1.21 | 1486 | 17.7 | 51.8 | 170 | 1.0 | 14 | yes |
| 3 | 3120 | 1040 | 0.78 | 1437 | 16.1 | 443.6 | 111 | 0.7 | 107 | disk-bound* |
| 4 | 1553 | 388 | 0.29 | 525 | 16.1 | 796.6 | 41 | 0.9 | 205 | disk-bound* |

\* No flag fired (no steal, no errors), but the hubs were not CPU-bound: about 1.8 GB of `stray.db` (plus app and
synced DBs) had outgrown the 2 GB host's page cache, with 17% iowait and reads from disk. At k=3 the first ~38 s
ran at ~650 Yos/s in total (POSTs ~150-450 ms) before reaching ~4,500-5,500 Yos/s. At k=4 the rate held at
exactly 1024 Yos/s (sometimes 512) for ~100 s, i.e. 256 rows (one stray-writer batch) per hub per second, then
reached ~6,000 Yos/s.

## Series B: a new mesh per step (120 s, 128 accounts per hub), after ~1 h of load

| hubs | Yos/s | per hub | eff. | p50 ms | p99 ms | hub CPU % | steal % | valid |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | 1320 | 1320 | 1.00 | 22.6 | 76.6 | 181 | 0.1 | yes |
| 2 | 2229 | 1115 | 0.84 | 16.9 | 224.0 | 133 | 28.1 | no: burst exhausted |
| 3 | 1574 | 525 | 0.40 | 13.9 | 331.0 | 82 | 53.2 | no: burst exhausted |

The two instances loaded for an hour were throttled to their baseline (steal 6-28% at k=2, 53% at k=3). The burst
metric was 0% on the busy hubs throughout and accrues only about 1% per 15 min, so these instances cannot hold
full CPU for long.

## Smoke (60 s steps, 32 accounts per hub, 3 hubs, fresh instances)

| hubs | Yos/s | per hub | eff. | p50 ms | p99 ms | hub CPU % | steal % | valid |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 1 | 1353 | 1353 | 1.00 | 22.6 | 57.2 | 184 | 0.0 | yes |
| 2 | 2774 | 1387 | 1.03 | 16.1 | 102.6 | 152 | 8.2 | steal 8% (just over the limit) |
| 3 | 4332 | 1444 | 1.07 | 15.3 | 102.6 | 158 | 1.9 | yes |

## Local comparison: RAM disk, one machine, 2 cores per hub (last scale run, 2026-11-30 07:16 UTC)

Peak delivered Yos/s from a connection ramp (a different method from the constant-load runs above):

| hubs | peak Yos/s | per hub | speedup | eff. |
|---:|---:|---:|---:|---:|
| 1 | 3523 | 3523 | 1.00 | 1.00 |
| 2 | 7610 | 3805 | 2.16 | 1.08 |
| 4 | 13742 | 3436 | 3.90 | 0.98 |
| 8 | 21064 | 2633 | 5.98 | 0.75 |

## Findings

- While the data fits in RAM and the CPU is not throttled, the mesh scales linearly or better: 1.0-1.2 per-hub
  efficiency from 1 to 3 hubs (smoke, series A at k=2, and series A's second half at k=3).
- A join re-checks every stored record. Any roster change starts a full sweep (`queue_repairs(vec![None])`):
  every slot goes into `spread`, and `apply_parity` sends each record to all of its holders again, not only the ~1/k
  whose placement moved. Measured: 14 s, 107 s and 205 s to join hub 2, 3 and 4, with ~490k queued copies per hub.
- Parity lag (`pending_parity_copies` back to 0 after a step): 0-1 s once no join is pending.
- Errors: none in valid steps. Earlier attempts hit the hub's per-device inbox cap (`507`, 5000 waiting Yos;
  fixed in the bench with more accounts) and a `503` on registration while a follower's synced write timed out
  at the busy leader (the generator now retries).
- On `small_3_0` the limit is the instance, not the mesh: burst credit for minutes, then baseline; and 2 GB of
  page cache for the stores. For a real 40-hub run, use non-burstable instances with more RAM (or a fetching
  workload that keeps the stores small), and a quota of at least 50.
