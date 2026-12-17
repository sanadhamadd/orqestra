# The fleet read at scale (X1-4)

Recorded 2026-12-16T20:59:50+00:00 at commit `b2b07b7acd44`, by `python -m benchmarks.fleet_read`.
The figures depend on this machine and server: they are recorded, never asserted.

## Where it ran

- **Machine:** Apple M3, 8 cores, 8589934592 bytes of memory; macOS-26.4-arm64-arm-64bit.
- **PostgreSQL:** PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit.
- **Settings:** shared_buffers 128MB, effective_cache_size 4GB, work_mem 4MB, random_page_cost 4, max_parallel_workers_per_gather 2, jit on, fsync on.
- **Server:** container `orqestra-bench-x1-4`, image `postgres:16.15`, Docker VM 8 CPUs and 4108828672 bytes of memory.

## How it was measured

- Each statement of the read ran alone in the read's own transaction (REPEATABLE READ, READ ONLY, local timeout, one bound instant), timed by the client. The whole read is `read_fleet_snapshot`, timed the same way.
- **Warm:** warm-up runs discarded: 3; then 30 timed runs: p50, p99 (nearest rank) and max.
- **Cold:** server restart. The bench container was restarted before each cold run, which empties PostgreSQL's shared_buffers but not the operating system's page cache. Each statement's cold run is timed by the client; a second restart then gives its cold `EXPLAIN (ANALYZE, BUFFERS)`, whose shared read and hit blocks say how much PostgreSQL read from outside its own cache.
- **The read's arguments:** window 3600 s, claim look-back 900 s, deadline margin share 0.1, statement timeout 300 s, 8 kinds.
- **The fill:** 10% queued (a quarter of the plain ones not yet eligible), 3% blocked in staged jobs, 2% running, 10% finished in the window, the rest finished 1 h to 71 h before; every seventh finished task took two attempts. After each read was measured, one more read was checked against the fill's own figures.
- **The stop rule:** at 1,000,000 tasks or more, a statement whose cold run or warm p50 is over 1000 ms is over budget.

## 10,000 tasks

- **Rows:** tasks 10,000 (2.2 MiB), attempts 9,914 (2.2 MiB), jobs 108 (0.1 MiB), job_stages 300 (0.1 MiB).
- **Fill:** 0.6 s. **Load average** (1, 5, 15 min): [3.67, 3.43, 3.44] before, [3.18, 3.33, 3.41] after.
- **The read's figures, checked against the fill:** queued 1000 (775 eligible), blocked 300, running 200 (20 near deadline, 20 expired), finished in the window 1143 (succeeded 700, failed 293, revoked 100, cancelled 50).
- **Over budget:** none.

| Statement | Cold ms | Cold EXPLAIN ms | Cold blocks read / hit | Warm p50 ms | Warm p99 ms | Warm max ms | Warm EXPLAIN ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| now | 0.4 | 0.0 | 0 / 0 | 0.2 | 0.5 | 0.5 | 0.0 |
| queued | 22.4 | 1.3 | 26 / 3 | 0.5 | 0.7 | 0.7 | 0.3 |
| blocked | 4.5 | 1.1 | 4 / 1 | 0.3 | 1.3 | 1.3 | 0.1 |
| running | 15.8 | 4.5 | 171 / 5 | 0.7 | 2.2 | 2.2 | 0.9 |
| window | 16.8 | 9.2 | 334 / 7 | 1.6 | 1.8 | 1.8 | 1.7 |
| claims | 15.0 | 5.6 | 334 / 7 | 1.4 | 1.7 | 1.7 | 1.7 |
| workers | 13.5 | 5.3 | 169 / 3 | 1.3 | 1.9 | 1.9 | 1.1 |
| **whole read** | 39.3 |  |  | 8.2 | 25.7 | 25.7 |  |

Plans (warm), node by node:

- **now:** Result
- **queued:** Aggregate → Hash Join → Bitmap Heap Scan on tasks → Bitmap Index Scan using tasks_claim_order → Hash → Seq Scan on jobs
- **blocked:** Aggregate → Hash Join → Seq Scan on job_stages → Hash → Seq Scan on jobs
- **running:** Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Bitmap Heap Scan on attempts → Bitmap Index Scan using attempts_one_running_per_task → Hash → Seq Scan on jobs
- **window:** Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Seq Scan on attempts → Hash → Seq Scan on jobs
- **claims:** Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Seq Scan on attempts → Hash → Seq Scan on jobs
- **workers:** Aggregate → Sort → Seq Scan on attempts

## 100,000 tasks

- **Rows:** tasks 100,000 (21.5 MiB), attempts 99,143 (21.9 MiB), jobs 1,008 (0.2 MiB), job_stages 3,000 (0.4 MiB).
- **Fill:** 6.6 s. **Load average** (1, 5, 15 min): [3.18, 3.33, 3.41] before, [3.12, 3.3, 3.39] after.
- **The read's figures, checked against the fill:** queued 10000 (7750 eligible), blocked 3000, running 2000 (200 near deadline, 200 expired), finished in the window 11429 (succeeded 7000, failed 2929, revoked 1000, cancelled 500).
- **Over budget:** none.

| Statement | Cold ms | Cold EXPLAIN ms | Cold blocks read / hit | Warm p50 ms | Warm p99 ms | Warm max ms | Warm EXPLAIN ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| now | 0.3 | 0.0 | 0 / 0 | 0.2 | 1.5 | 1.5 | 0.0 |
| queued | 24.4 | 7.7 | 264 / 4 | 2.4 | 3.9 | 3.9 | 2.8 |
| blocked | 5.9 | 2.3 | 30 / 4 | 0.7 | 1.8 | 1.8 | 0.6 |
| running | 87.2 | 45.5 | 1745 / 6 | 6.6 | 9.0 | 9.0 | 12.2 |
| window | 53.2 | 67.1 | 3386 / 33 | 10.7 | 13.1 | 13.1 | 13.2 |
| claims | 46.2 | 74.7 | 3386 / 51 | 9.7 | 11.1 | 11.1 | 15.7 |
| workers | 42.2 | 40.6 | 1682 / 3 | 11.5 | 16.9 | 16.9 | 11.6 |
| **whole read** | 113.8 |  |  | 44.1 | 46.6 | 46.6 |  |

Plans (warm), node by node:

- **now:** Result
- **queued:** Aggregate → Hash Join → Bitmap Heap Scan on tasks → Bitmap Index Scan using tasks_claim_order → Hash → Seq Scan on jobs
- **blocked:** Aggregate → Hash Join → Seq Scan on job_stages → Hash → Seq Scan on jobs
- **running:** Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Bitmap Heap Scan on attempts → Bitmap Index Scan using attempts_one_running_per_task → Hash → Seq Scan on jobs
- **window:** Aggregate → Gather → Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Seq Scan on attempts → Hash → Seq Scan on jobs
- **claims:** Unique → Sort → Gather → Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Seq Scan on attempts → Hash → Seq Scan on jobs
- **workers:** Aggregate → Sort → Seq Scan on attempts

## 1,000,000 tasks

- **Rows:** tasks 1,000,000 (214.4 MiB), attempts 991,429 (218.2 MiB), jobs 10,008 (1.9 MiB), job_stages 30,000 (3.3 MiB).
- **Fill:** 127.2 s. **Load average** (1, 5, 15 min): [3.12, 3.3, 3.39] before, [4.16, 3.57, 3.48] after.
- **The read's figures, checked against the fill:** queued 100000 (77500 eligible), blocked 30000, running 20000 (2000 near deadline, 2000 expired), finished in the window 114286 (succeeded 70000, failed 29286, revoked 10000, cancelled 5000).
- **Over budget:** none.

| Statement | Cold ms | Cold EXPLAIN ms | Cold blocks read / hit | Warm p50 ms | Warm p99 ms | Warm max ms | Warm EXPLAIN ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| now | 0.6 | 0.0 | 0 / 0 | 0.2 | 0.3 | 0.3 | 0.0 |
| queued | 60.3 | 35.3 | 2637 / 256 | 12.0 | 14.7 | 14.7 | 14.5 |
| blocked | 23.6 | 17.0 | 321 / 4 | 4.4 | 6.7 | 6.7 | 5.8 |
| running | 111.9 | 73.2 | 17477 / 258 | 32.6 | 42.8 | 42.8 | 53.8 |
| window | 203.4 | 152.9 | 33929 / 260 | 83.5 | 179.4 | 179.4 | 95.7 |
| claims | 183.9 | 177.2 | 33929 / 277 | 72.8 | 84.2 | 84.2 | 102.2 |
| workers | 87.7 | 121.9 | 16819 / 74 | 55.5 | 79.1 | 79.1 | 61.9 |
| **whole read** | 431.4 |  |  | 285.0 | 366.5 | 366.5 |  |

Plans (warm), node by node:

- **now:** Result
- **queued:** Aggregate → Gather Merge → Sort → Aggregate → Hash Join → Bitmap Heap Scan on tasks → Bitmap Index Scan using tasks_claim_order → Hash → Seq Scan on jobs
- **blocked:** Aggregate → Hash Join → Seq Scan on job_stages → Hash → Seq Scan on jobs
- **running:** Aggregate → Gather Merge → Sort → Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Bitmap Heap Scan on attempts → Bitmap Index Scan using attempts_one_running_per_task → Hash → Seq Scan on jobs
- **window:** Aggregate → Gather Merge → Sort → Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Seq Scan on attempts → Hash → Seq Scan on jobs
- **claims:** Unique → Sort → Gather → Aggregate → Hash Join → Hash Join → Seq Scan on tasks → Hash → Seq Scan on attempts → Hash → Seq Scan on jobs
- **workers:** Aggregate → Gather Merge → Sort → Seq Scan on attempts

## A first run, not used

An identical run 26 minutes earlier gave the same plans at every size, warm statement p50s within 20% of the ones
above at 10,000 and 100,000 tasks, and no statement over budget. At 1,000,000 tasks its warm p50s were 6% to 66%
higher (`claims` 121 ms, `window` 131 ms), and its whole read was slower than its own statements together: warm
p50 723 ms and p99 1,238 ms, against 380 ms for the seven statements' warm p50s. The 1-minute load average rose from
3.5 to 9.6 during that size, and another test container was running. The run above was made to check this: its load
stayed near 4, and its whole read (warm p50 285 ms) agrees with its statements (261 ms together). Both runs' JSON
records were kept outside the repository.

<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->
