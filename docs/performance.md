# Performance

This page reports what the benchmark harness (`benchmarks/`) measured on one machine, and what
the measurements show. The tables are generated from the committed result files under
`benchmarks/results/`. The analysis cites the files and the metrics behind each statement.
Values computed from measurements are labelled as derived, with their formula. How to run the
harness is in [Running the benchmarks](usage.md#running-the-benchmarks).

## What was measured and how

The workloads are synthetic.
- **`invoice`:** the invoice verification workload, with tasks of 10, 100 or 1,000 invoices. It
  runs on an offline provider double, so nothing in these tables outside the Real-provider runs
  section measures a real provider's latency, cost or reliability. The run against a real model
  (DEC-072) is reported separately, in [Real-model benchmark](#real-model-benchmark).
- **`echo`:** a task that returns its payload, so a cell measures the engine alone.
- **`wait`:** a task that sleeps 50 ms, so a cell is handler-bound.

Everything ran on one Apple M3 Mac with 8 cores and 8 GiB of memory. PostgreSQL 16.15 ran in
Docker, from the pinned image digest, on a dedicated Compose project (`orqestra-bench`) with a
fresh volume and its own database, reached over loopback. Nothing else used the machine. The
server settings and the Docker VM's size are recorded in each result and shown above each table.
The worker settings are measurement values, not recommendations (DEC-034); they are recorded in
each result file too.

Each ladder interleaves its repetitions by worker count. Every figure in the tables is the
median of three repetitions, with the minimum and maximum. The warm-up and the 50,000-invoice
rung ran once each, the second by the maintainer's decision. The campaign's results were measured
on commit `c410ac6` from a clean tree. Every cell and drill ended `complete`; none was re-run.

**The claim index (DEC-069), measured later.** On 2026-11-09, in one session on a fresh
`orqestra-bench` server, the claim cost and the `overhead` ladder were measured twice:
- on `457eef3`, main just before the index (a clean checkout, the baseline);
- on `eac0c04`, the same code plus migration 0006 and the literal discovery statement.

The order was the baseline's claim cost, then `eac0c04`'s, then the baseline's ladder, then
`eac0c04`'s. Each run used a clean tree, and every cell ended `complete`. These two commits
are compared with each other only. The campaign's `c410ac6` files are an older commit, kept as
context. The analysis is in [The claim index: with and without](#the-claim-index-with-and-without).

**Staged jobs (P1-7), measured later.** On 2026-12-16, in one session, on one PostgreSQL 16.15
container from the same image with default settings, reached over loopback. This server was a plain
`docker run` container, not the `orqestra-bench` Compose project, and the machine was shared: its
1-minute load was 3.5 to 16 while the figures were taken. Each staged-figures file records the load
at its start and end.
Every run used a clean tree:
- `staged-figures` on `5742f76`;
- drill `d5` on `5742f76`;
- the `overhead` ladder on `5742f76`, then on `46f5bc7`, the integration head just before migration
  0007 (the stage guard), as N4's baseline.

The analysis is in [Staged jobs: what the figures show](#staged-jobs-what-the-figures-show).

```bash
uv run python -m benchmarks.run staged-figures
uv run python -m benchmarks.drills d5 --batch 50 --delay 0.1 --seed 20261216
uv run python -m benchmarks.ladder overhead --db-container orqestra-bench-d   # on 5742f76, then 46f5bc7
```

What each figure covers:
- **Database CPU and lock waits** are sampled from the submission to the end of the wait for the
  job, and each summary records its window (`resources.database.window_s`,
  `contention.window_s`). The lock-wait samples leave out the harness's own connections.
- **Commits per task** is an estimate: the `xact_commit` delta over the job, less the workers'
  idle claims before and after it at the idle claim rate measured after the job. It includes the
  submit command's own few commits. Each end can be off by about one second of idle claims,
  because PostgreSQL publishes its counters at most once a second. The method is stored in each
  file (`database_stats.commits.method`).
- **Claim cost** is measured on a table rewritten by `VACUUM (FULL, ANALYZE)` for every variant,
  and each measurement records the table's size in pages (`heap_pages`).

The steps, in the order they ran, each with `ORQESTRA_BENCH_DATABASE_URL` set to the dedicated
database:

```bash
uv run python -m benchmarks.ladder warm-up --db-container orqestra-bench-postgres-1
uv run python -m benchmarks.ladder scale --db-container orqestra-bench-postgres-1
uv run python -m benchmarks.ladder overhead --db-container orqestra-bench-postgres-1
uv run python -m benchmarks.ladder handler-bound --db-container orqestra-bench-postgres-1
uv run python -m benchmarks.ladder batch --db-container orqestra-bench-postgres-1
uv run python -m benchmarks.claims --out benchmarks/results/claims/20261109T011052Z-c410ac6-claims.json
uv run python -m benchmarks.drills d1   # then d2, d3a, d4, and last: d3b --allow-db-restart
uv run python -m benchmarks.ladder large --workers 8 --repetitions 1 --db-container orqestra-bench-postgres-1
```

<!-- BEGIN GENERATED: python -m benchmarks.report -->
Generated by `python -m benchmarks.report` from the result files under `benchmarks/results/`. Do not edit by hand: regenerate with `--write`.

Each figure is the median over a cell's repetitions, with the minimum and maximum in brackets.

## Performance results

### Ladder `scale`

Commit `c410ac6141c4` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| invoice 1000 b100 w1 | 3 | 0.322 [0.296, 0.349] | 3110.3 [2864.2, 3379.9] | 3792.1 [3681.5, 3877.8] | 3713.2 [3652.9, 3958.1] | 0.305 [0.279, 0.332] | 0.017 [0.017, 0.018] | 0.322 [0.296, 0.349] | 0.008 [0.008, 0.009] | 1.64 [1.61, 1.84] | 14.62 [14.36, 14.95] | `20261109T004949Z-c410ac6-invoice-1000-b100-w1-r1.json`, `20261109T005018Z-c410ac6-invoice-1000-b100-w1-r2.json`, `20261109T005045Z-c410ac6-invoice-1000-b100-w1-r3.json` |
| invoice 1000 b100 w2 | 3 | 0.259 [0.248, 0.276] | 3866.2 [3616.8, 4029.3] | 5251.7 [4682.4, 5320.2] | 4317.3 [4132.0, 4839.5] | 0.222 [0.222, 0.251] | 0.025 [0.024, 0.029] | 0.259 [0.248, 0.276] | 0.012 [0.012, 0.012] | 2.02 [1.83, 2.30] | 10.20 [8.67, 15.97] | `20261109T004956Z-c410ac6-invoice-1000-b100-w2-r1.json`, `20261109T005024Z-c410ac6-invoice-1000-b100-w2-r2.json`, `20261109T005054Z-c410ac6-invoice-1000-b100-w2-r3.json` |
| invoice 1000 b100 w4 | 3 | 0.178 [0.154, 0.194] | 5628.6 [5147.8, 6504.1] | 7777.9 [6664.7, 7788.3] | 8183.4 [7167.1, 8411.3] | 0.153 [0.131, 0.173] | 0.033 [0.032, 0.039] | 0.178 [0.154, 0.194] | 0.015 [0.014, 0.016] | 2.94 [2.69, 3.49] | 16.00 [9.10, 16.10] | `20261109T005004Z-c410ac6-invoice-1000-b100-w4-r1.json`, `20261109T005031Z-c410ac6-invoice-1000-b100-w4-r2.json`, `20261109T005100Z-c410ac6-invoice-1000-b100-w4-r3.json` |
| invoice 1000 b100 w8 | 3 | 0.165 [0.148, 0.171] | 6061.6 [5840.9, 6765.4] | 9113.8 [8469.2, 9808.6] | 13231.5 [12233.9, 15164.0] | 0.131 [0.114, 0.134] | 0.052 [0.050, 0.053] | 0.165 [0.148, 0.171] | 0.020 [0.013, 0.024] | 3.85 [3.67, 4.12] | 8.90 [5.50, 14.65] | `20261109T005011Z-c410ac6-invoice-1000-b100-w8-r1.json`, `20261109T005038Z-c410ac6-invoice-1000-b100-w8-r2.json`, `20261109T005107Z-c410ac6-invoice-1000-b100-w8-r3.json` |
| invoice 5000 b100 w1 | 3 | 1.403 [1.350, 1.439] | 3563.0 [3475.1, 3704.1] | 3999.0 [3952.3, 4133.9] | 4033.4 [4010.7, 4176.1] | 1.339 [1.278, 1.378] | 0.017 [0.016, 0.017] | 1.356 [1.299, 1.394] | 0.007 [0.007, 0.007] | 0.64 [0.63, 0.65] | 14.14 [14.06, 14.18] | `20261109T005116Z-c410ac6-invoice-5000-b100-w1-r1.json`, `20261109T005146Z-c410ac6-invoice-5000-b100-w1-r2.json`, `20261109T005214Z-c410ac6-invoice-5000-b100-w1-r3.json` |
| invoice 5000 b100 w2 | 3 | 0.943 [0.875, 1.034] | 5304.5 [4837.1, 5711.1] | 6405.1 [5759.6, 6541.5] | 6248.3 [5425.6, 6479.6] | 0.894 [0.824, 0.985] | 0.021 [0.021, 0.023] | 0.917 [0.846, 1.007] | 0.009 [0.009, 0.010] | 0.69 [0.67, 0.75] | 14.05 [13.72, 14.42] | `20261109T005123Z-c410ac6-invoice-5000-b100-w2-r1.json`, `20261109T005153Z-c410ac6-invoice-5000-b100-w2-r2.json`, `20261109T005220Z-c410ac6-invoice-5000-b100-w2-r3.json` |
| invoice 5000 b100 w4 | 3 | 0.718 [0.707, 0.757] | 6964.3 [6607.8, 7067.4] | 8482.1 [8458.8, 8685.9] | 8495.1 [8466.8, 8729.2] | 0.658 [0.650, 0.700] | 0.032 [0.031, 0.032] | 0.690 [0.678, 0.728] | 0.013 [0.012, 0.014] | 0.83 [0.80, 0.86] | 13.80 [13.37, 15.47] | `20261109T005130Z-c410ac6-invoice-5000-b100-w4-r1.json`, `20261109T005159Z-c410ac6-invoice-5000-b100-w4-r2.json`, `20261109T005227Z-c410ac6-invoice-5000-b100-w4-r3.json` |
| invoice 5000 b100 w8 | 3 | 0.592 [0.551, 0.618] | 8452.9 [8090.6, 9073.8] | 11915.5 [10775.7, 12102.5] | 12749.0 [12455.0, 12972.6] | 0.516 [0.475, 0.543] | 0.043 [0.043, 0.043] | 0.560 [0.514, 0.590] | 0.017 [0.016, 0.019] | 1.13 [1.10, 1.23] | 14.12 [13.36, 14.85] | `20261109T005137Z-c410ac6-invoice-5000-b100-w8-r1.json`, `20261109T005206Z-c410ac6-invoice-5000-b100-w8-r2.json`, `20261109T005234Z-c410ac6-invoice-5000-b100-w8-r3.json` |
| invoice 10000 b100 w1 | 3 | 2.563 [2.549, 2.979] | 3901.5 [3357.0, 3922.9] | 4296.3 [3684.4, 4315.3] | 4344.9 [3827.5, 4386.1] | 2.424 [2.418, 2.778] | 0.016 [0.016, 0.018] | 2.441 [2.437, 2.803] | 0.006 [0.006, 0.007] | 0.47 [0.47, 0.50] | 14.03 [14.03, 14.06] | `20261109T005243Z-c410ac6-invoice-10000-b100-w1-r1.json`, `20261109T005317Z-c410ac6-invoice-10000-b100-w1-r2.json`, `20261109T005350Z-c410ac6-invoice-10000-b100-w1-r3.json` |
| invoice 10000 b100 w2 | 3 | 1.770 [1.718, 1.772] | 5650.8 [5643.9, 5820.5] | 6894.6 [6623.2, 6962.3] | 7026.3 [6891.2, 7047.1] | 1.697 [1.638, 1.697] | 0.020 [0.020, 0.021] | 1.717 [1.658, 1.717] | 0.008 [0.007, 0.008] | 0.51 [0.50, 0.53] | 13.79 [13.47, 13.90] | `20261109T005252Z-c410ac6-invoice-10000-b100-w2-r1.json`, `20261109T005326Z-c410ac6-invoice-10000-b100-w2-r2.json`, `20261109T005400Z-c410ac6-invoice-10000-b100-w2-r3.json` |
| invoice 10000 b100 w4 | 3 | 1.321 [1.314, 1.345] | 7567.6 [7432.4, 7608.5] | 9097.0 [8956.5, 9176.3] | 9142.0 [9113.5, 9157.8] | 1.244 [1.243, 1.270] | 0.030 [0.030, 0.030] | 1.279 [1.271, 1.303] | 0.012 [0.012, 0.013] | 0.58 [0.54, 0.58] | 13.35 [12.96, 14.31] | `20261109T005301Z-c410ac6-invoice-10000-b100-w4-r1.json`, `20261109T005334Z-c410ac6-invoice-10000-b100-w4-r2.json`, `20261109T005409Z-c410ac6-invoice-10000-b100-w4-r3.json` |
| invoice 10000 b100 w8 | 3 | 1.001 [0.979, 1.027] | 9988.9 [9740.0, 10213.3] | 12779.1 [12522.7, 13092.6] | 13263.0 [12811.3, 13391.6] | 0.928 [0.896, 0.971] | 0.043 [0.041, 0.044] | 0.969 [0.935, 1.010] | 0.016 [0.015, 0.019] | 0.74 [0.72, 0.76] | 13.70 [13.14, 13.82] | `20261109T005308Z-c410ac6-invoice-10000-b100-w8-r1.json`, `20261109T005341Z-c410ac6-invoice-10000-b100-w8-r2.json`, `20261109T005416Z-c410ac6-invoice-10000-b100-w8-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| invoice 1000 b100 w1 | 1.00 | 1.00 | 0.015 | `20261109T004949Z-c410ac6-invoice-1000-b100-w1-r1.json`, `20261109T005018Z-c410ac6-invoice-1000-b100-w1-r2.json`, `20261109T005045Z-c410ac6-invoice-1000-b100-w1-r3.json` |
| invoice 1000 b100 w2 | 1.24 | 0.62 | 0.027 | `20261109T004949Z-c410ac6-invoice-1000-b100-w1-r1.json`, `20261109T004956Z-c410ac6-invoice-1000-b100-w2-r1.json`, `20261109T005018Z-c410ac6-invoice-1000-b100-w1-r2.json`, `20261109T005024Z-c410ac6-invoice-1000-b100-w2-r2.json`, `20261109T005045Z-c410ac6-invoice-1000-b100-w1-r3.json`, `20261109T005054Z-c410ac6-invoice-1000-b100-w2-r3.json` |
| invoice 1000 b100 w4 | 1.81 | 0.45 | 0.038 | `20261109T004949Z-c410ac6-invoice-1000-b100-w1-r1.json`, `20261109T005004Z-c410ac6-invoice-1000-b100-w4-r1.json`, `20261109T005018Z-c410ac6-invoice-1000-b100-w1-r2.json`, `20261109T005031Z-c410ac6-invoice-1000-b100-w4-r2.json`, `20261109T005045Z-c410ac6-invoice-1000-b100-w1-r3.json`, `20261109T005100Z-c410ac6-invoice-1000-b100-w4-r3.json` |
| invoice 1000 b100 w8 | 1.95 | 0.24 | 0.080 | `20261109T004949Z-c410ac6-invoice-1000-b100-w1-r1.json`, `20261109T005011Z-c410ac6-invoice-1000-b100-w8-r1.json`, `20261109T005018Z-c410ac6-invoice-1000-b100-w1-r2.json`, `20261109T005038Z-c410ac6-invoice-1000-b100-w8-r2.json`, `20261109T005045Z-c410ac6-invoice-1000-b100-w1-r3.json`, `20261109T005107Z-c410ac6-invoice-1000-b100-w8-r3.json` |
| invoice 5000 b100 w1 | 1.00 | 1.00 | 0.011 | `20261109T005116Z-c410ac6-invoice-5000-b100-w1-r1.json`, `20261109T005146Z-c410ac6-invoice-5000-b100-w1-r2.json`, `20261109T005214Z-c410ac6-invoice-5000-b100-w1-r3.json` |
| invoice 5000 b100 w2 | 1.49 | 0.74 | 0.016 | `20261109T005116Z-c410ac6-invoice-5000-b100-w1-r1.json`, `20261109T005123Z-c410ac6-invoice-5000-b100-w2-r1.json`, `20261109T005146Z-c410ac6-invoice-5000-b100-w1-r2.json`, `20261109T005153Z-c410ac6-invoice-5000-b100-w2-r2.json`, `20261109T005214Z-c410ac6-invoice-5000-b100-w1-r3.json`, `20261109T005220Z-c410ac6-invoice-5000-b100-w2-r3.json` |
| invoice 5000 b100 w4 | 1.95 | 0.49 | 0.025 | `20261109T005116Z-c410ac6-invoice-5000-b100-w1-r1.json`, `20261109T005130Z-c410ac6-invoice-5000-b100-w4-r1.json`, `20261109T005146Z-c410ac6-invoice-5000-b100-w1-r2.json`, `20261109T005159Z-c410ac6-invoice-5000-b100-w4-r2.json`, `20261109T005214Z-c410ac6-invoice-5000-b100-w1-r3.json`, `20261109T005227Z-c410ac6-invoice-5000-b100-w4-r3.json` |
| invoice 5000 b100 w8 | 2.37 | 0.30 | 0.052 | `20261109T005116Z-c410ac6-invoice-5000-b100-w1-r1.json`, `20261109T005137Z-c410ac6-invoice-5000-b100-w8-r1.json`, `20261109T005146Z-c410ac6-invoice-5000-b100-w1-r2.json`, `20261109T005206Z-c410ac6-invoice-5000-b100-w8-r2.json`, `20261109T005214Z-c410ac6-invoice-5000-b100-w1-r3.json`, `20261109T005234Z-c410ac6-invoice-5000-b100-w8-r3.json` |
| invoice 10000 b100 w1 | 1.00 | 1.00 | 0.010 | `20261109T005243Z-c410ac6-invoice-10000-b100-w1-r1.json`, `20261109T005317Z-c410ac6-invoice-10000-b100-w1-r2.json`, `20261109T005350Z-c410ac6-invoice-10000-b100-w1-r3.json` |
| invoice 10000 b100 w2 | 1.45 | 0.72 | 0.015 | `20261109T005243Z-c410ac6-invoice-10000-b100-w1-r1.json`, `20261109T005252Z-c410ac6-invoice-10000-b100-w2-r1.json`, `20261109T005317Z-c410ac6-invoice-10000-b100-w1-r2.json`, `20261109T005326Z-c410ac6-invoice-10000-b100-w2-r2.json`, `20261109T005350Z-c410ac6-invoice-10000-b100-w1-r3.json`, `20261109T005400Z-c410ac6-invoice-10000-b100-w2-r3.json` |
| invoice 10000 b100 w4 | 1.94 | 0.48 | 0.023 | `20261109T005243Z-c410ac6-invoice-10000-b100-w1-r1.json`, `20261109T005301Z-c410ac6-invoice-10000-b100-w4-r1.json`, `20261109T005317Z-c410ac6-invoice-10000-b100-w1-r2.json`, `20261109T005334Z-c410ac6-invoice-10000-b100-w4-r2.json`, `20261109T005350Z-c410ac6-invoice-10000-b100-w1-r3.json`, `20261109T005409Z-c410ac6-invoice-10000-b100-w4-r3.json` |
| invoice 10000 b100 w8 | 2.56 | 0.32 | 0.037 | `20261109T005243Z-c410ac6-invoice-10000-b100-w1-r1.json`, `20261109T005308Z-c410ac6-invoice-10000-b100-w8-r1.json`, `20261109T005317Z-c410ac6-invoice-10000-b100-w1-r2.json`, `20261109T005341Z-c410ac6-invoice-10000-b100-w8-r2.json`, `20261109T005350Z-c410ac6-invoice-10000-b100-w1-r3.json`, `20261109T005416Z-c410ac6-invoice-10000-b100-w8-r3.json` |

### Ladder `overhead`

Commit `457eef305deb` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| echo 10000 w1 | 3 | 85.879 [84.171, 91.469] | 116.4 [109.3, 118.8] | 116.8 [109.6, 119.2] | 116.0 [109.8, 119.6] | 83.350 [81.444, 88.734] | 0.002 [0.002, 0.002] | 83.352 [81.446, 88.736] | 0.007 [0.006, 0.007] | 0.30 [0.26, 0.31] | 4.01 [4.01, 4.01] | `20261109T080940Z-457eef3-echo-10000-b0-w1-r1.json`, `20261109T081322Z-457eef3-echo-10000-b0-w1-r2.json`, `20261109T081649Z-457eef3-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 3 | 44.834 [44.409, 45.363] | 223.0 [220.4, 225.2] | 224.1 [221.8, 226.4] | 226.2 [223.6, 229.2] | 43.273 [42.952, 43.345] | 0.002 [0.002, 0.002] | 43.275 [42.956, 43.347] | 0.007 [0.006, 0.007] | 0.19 [0.19, 0.20] | 4.01 [4.01, 4.02] | `20261109T081032Z-457eef3-echo-10000-b0-w2-r1.json`, `20261109T081414Z-457eef3-echo-10000-b0-w2-r2.json`, `20261109T081742Z-457eef3-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 3 | 29.266 [28.767, 33.738] | 341.7 [296.4, 347.6] | 345.4 [299.5, 350.6] | 350.7 [301.6, 353.4] | 28.178 [27.716, 32.677] | 0.003 [0.002, 0.003] | 28.181 [27.718, 32.680] | 0.009 [0.008, 0.010] | 0.17 [0.16, 0.18] | 4.01 [4.00, 4.01] | `20261109T081114Z-457eef3-echo-10000-b0-w4-r1.json`, `20261109T081450Z-457eef3-echo-10000-b0-w4-r2.json`, `20261109T081818Z-457eef3-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 3 | 23.545 [19.596, 26.595] | 424.7 [376.0, 510.3] | 430.0 [380.3, 515.2] | 427.9 [378.7, 518.9] | 22.767 [18.868, 25.811] | 0.004 [0.004, 0.004] | 22.769 [18.871, 25.814] | 0.013 [0.011, 0.016] | 0.14 [0.13, 0.16] | 4.01 [4.00, 4.01] | `20261109T081149Z-457eef3-echo-10000-b0-w8-r1.json`, `20261109T081517Z-457eef3-echo-10000-b0-w8-r2.json`, `20261109T081850Z-457eef3-echo-10000-b0-w8-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| echo 10000 w1 | 1.00 | 1.00 | 0.007 | `20261109T080940Z-457eef3-echo-10000-b0-w1-r1.json`, `20261109T081322Z-457eef3-echo-10000-b0-w1-r2.json`, `20261109T081649Z-457eef3-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 1.92 | 0.96 | 0.007 | `20261109T080940Z-457eef3-echo-10000-b0-w1-r1.json`, `20261109T081032Z-457eef3-echo-10000-b0-w2-r1.json`, `20261109T081322Z-457eef3-echo-10000-b0-w1-r2.json`, `20261109T081414Z-457eef3-echo-10000-b0-w2-r2.json`, `20261109T081649Z-457eef3-echo-10000-b0-w1-r3.json`, `20261109T081742Z-457eef3-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 2.93 | 0.73 | 0.009 | `20261109T080940Z-457eef3-echo-10000-b0-w1-r1.json`, `20261109T081114Z-457eef3-echo-10000-b0-w4-r1.json`, `20261109T081322Z-457eef3-echo-10000-b0-w1-r2.json`, `20261109T081450Z-457eef3-echo-10000-b0-w4-r2.json`, `20261109T081649Z-457eef3-echo-10000-b0-w1-r3.json`, `20261109T081818Z-457eef3-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 3.65 | 0.46 | 0.015 | `20261109T080940Z-457eef3-echo-10000-b0-w1-r1.json`, `20261109T081149Z-457eef3-echo-10000-b0-w8-r1.json`, `20261109T081322Z-457eef3-echo-10000-b0-w1-r2.json`, `20261109T081517Z-457eef3-echo-10000-b0-w8-r2.json`, `20261109T081649Z-457eef3-echo-10000-b0-w1-r3.json`, `20261109T081850Z-457eef3-echo-10000-b0-w8-r3.json` |

### Ladder `overhead`

Commit `46f5bc71c795` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| echo 10000 w1 | 3 | 76.473 [55.788, 79.359] | 130.8 [126.0, 179.3] | 131.2 [126.7, 180.8] | 146.7 [137.6, 210.6] | 73.841 [53.863, 76.240] | 0.002 [0.001, 0.002] | 73.842 [53.865, 76.241] | 0.003 [0.002, 0.003] | 0.27 [0.22, 0.29] | 4.01 [4.01, 4.01] | `20261216T151059Z-46f5bc7-echo-10000-b0-w1-r1.json`, `20261216T151528Z-46f5bc7-echo-10000-b0-w1-r2.json`, `20261216T151927Z-46f5bc7-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 3 | 45.765 [42.196, 51.187] | 218.5 [195.4, 237.0] | 219.8 [196.8, 238.5] | 248.1 [220.5, 254.1] | 43.389 [40.725, 48.313] | 0.003 [0.002, 0.003] | 43.391 [40.729, 48.319] | 0.005 [0.004, 0.006] | 0.23 [0.18, 0.23] | 4.01 [4.01, 4.02] | `20261216T151150Z-46f5bc7-echo-10000-b0-w2-r1.json`, `20261216T151623Z-46f5bc7-echo-10000-b0-w2-r2.json`, `20261216T152026Z-46f5bc7-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 3 | 39.750 [36.653, 70.256] | 251.6 [142.3, 272.8] | 253.8 [142.9, 275.4] | 282.4 [132.7, 316.6] | 38.355 [35.175, 68.023] | 0.004 [0.004, 0.006] | 38.358 [35.179, 68.027] | 0.008 [0.008, 0.017] | 0.17 [0.15, 0.17] | 4.01 [4.01, 4.02] | `20261216T151309Z-46f5bc7-echo-10000-b0-w4-r1.json`, `20261216T151712Z-46f5bc7-echo-10000-b0-w4-r2.json`, `20261216T152111Z-46f5bc7-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 3 | 46.495 [40.913, 53.024] | 215.1 [188.6, 244.4] | 217.5 [190.0, 246.4] | 255.0 [215.9, 274.5] | 44.947 [39.423, 50.104] | 0.007 [0.006, 0.008] | 44.953 [39.429, 50.126] | 0.014 [0.013, 0.019] | 0.12 [0.11, 0.13] | 4.02 [4.02, 4.03] | `20261216T151404Z-46f5bc7-echo-10000-b0-w8-r1.json`, `20261216T151801Z-46f5bc7-echo-10000-b0-w8-r2.json`, `20261216T152211Z-46f5bc7-echo-10000-b0-w8-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| echo 10000 w1 | 1.00 | 1.00 | 0.006 | `20261216T151059Z-46f5bc7-echo-10000-b0-w1-r1.json`, `20261216T151528Z-46f5bc7-echo-10000-b0-w1-r2.json`, `20261216T151927Z-46f5bc7-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 1.67 | 0.84 | 0.007 | `20261216T151059Z-46f5bc7-echo-10000-b0-w1-r1.json`, `20261216T151150Z-46f5bc7-echo-10000-b0-w2-r1.json`, `20261216T151528Z-46f5bc7-echo-10000-b0-w1-r2.json`, `20261216T151623Z-46f5bc7-echo-10000-b0-w2-r2.json`, `20261216T151927Z-46f5bc7-echo-10000-b0-w1-r3.json`, `20261216T152026Z-46f5bc7-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 1.92 | 0.48 | 0.012 | `20261216T151059Z-46f5bc7-echo-10000-b0-w1-r1.json`, `20261216T151309Z-46f5bc7-echo-10000-b0-w4-r1.json`, `20261216T151528Z-46f5bc7-echo-10000-b0-w1-r2.json`, `20261216T151712Z-46f5bc7-echo-10000-b0-w4-r2.json`, `20261216T151927Z-46f5bc7-echo-10000-b0-w1-r3.json`, `20261216T152111Z-46f5bc7-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 1.64 | 0.21 | 0.030 | `20261216T151059Z-46f5bc7-echo-10000-b0-w1-r1.json`, `20261216T151404Z-46f5bc7-echo-10000-b0-w8-r1.json`, `20261216T151528Z-46f5bc7-echo-10000-b0-w1-r2.json`, `20261216T151801Z-46f5bc7-echo-10000-b0-w8-r2.json`, `20261216T151927Z-46f5bc7-echo-10000-b0-w1-r3.json`, `20261216T152211Z-46f5bc7-echo-10000-b0-w8-r3.json` |

### Ladder `overhead`

Commit `5742f7689e56` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| echo 10000 w1 | 3 | 80.793 [50.787, 105.349] | 123.8 [94.9, 196.9] | 124.3 [95.2, 198.7] | 127.3 [91.9, 229.0] | 77.776 [48.770, 102.252] | 0.002 [0.001, 0.003] | 77.777 [48.771, 102.254] | 0.004 [0.002, 0.006] | 0.30 [0.24, 0.30] | 4.01 [4.01, 4.01] | `20261216T152517Z-5742f76-echo-10000-b0-w1-r1.json`, `20261216T152904Z-5742f76-echo-10000-b0-w1-r2.json`, `20261216T153315Z-5742f76-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 3 | 48.272 [38.803, 56.291] | 207.2 [177.6, 257.7] | 208.6 [178.7, 261.7] | 213.8 [177.8, 275.4] | 46.339 [37.209, 54.137] | 0.002 [0.002, 0.003] | 46.342 [37.211, 54.140] | 0.005 [0.004, 0.008] | 0.22 [0.19, 0.22] | 4.01 [4.01, 4.01] | `20261216T152604Z-5742f76-echo-10000-b0-w2-r1.json`, `20261216T153008Z-5742f76-echo-10000-b0-w2-r2.json`, `20261216T153410Z-5742f76-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 3 | 43.123 [31.318, 45.930] | 231.9 [217.7, 319.3] | 233.7 [219.6, 324.2] | 233.4 [221.5, 323.2] | 41.656 [30.160, 44.355] | 0.004 [0.003, 0.004] | 41.658 [30.162, 44.359] | 0.012 [0.009, 0.012] | 0.16 [0.16, 0.17] | 4.01 [4.00, 4.02] | `20261216T152642Z-5742f76-echo-10000-b0-w4-r1.json`, `20261216T153058Z-5742f76-echo-10000-b0-w4-r2.json`, `20261216T153502Z-5742f76-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 3 | 41.354 [23.184, 43.237] | 241.8 [231.3, 431.3] | 245.1 [233.1, 437.7] | 241.4 [234.0, 429.1] | 40.197 [22.403, 42.056] | 0.007 [0.004, 0.007] | 40.204 [22.407, 42.062] | 0.022 [0.013, 0.023] | 0.13 [0.13, 0.13] | 4.02 [4.00, 4.02] | `20261216T152712Z-5742f76-echo-10000-b0-w8-r1.json`, `20261216T153147Z-5742f76-echo-10000-b0-w8-r2.json`, `20261216T153553Z-5742f76-echo-10000-b0-w8-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| echo 10000 w1 | 1.00 | 1.00 | 0.006 | `20261216T152517Z-5742f76-echo-10000-b0-w1-r1.json`, `20261216T152904Z-5742f76-echo-10000-b0-w1-r2.json`, `20261216T153315Z-5742f76-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 1.67 | 0.84 | 0.007 | `20261216T152517Z-5742f76-echo-10000-b0-w1-r1.json`, `20261216T152604Z-5742f76-echo-10000-b0-w2-r1.json`, `20261216T152904Z-5742f76-echo-10000-b0-w1-r2.json`, `20261216T153008Z-5742f76-echo-10000-b0-w2-r2.json`, `20261216T153315Z-5742f76-echo-10000-b0-w1-r3.json`, `20261216T153410Z-5742f76-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 1.87 | 0.47 | 0.013 | `20261216T152517Z-5742f76-echo-10000-b0-w1-r1.json`, `20261216T152642Z-5742f76-echo-10000-b0-w4-r1.json`, `20261216T152904Z-5742f76-echo-10000-b0-w1-r2.json`, `20261216T153058Z-5742f76-echo-10000-b0-w4-r2.json`, `20261216T153315Z-5742f76-echo-10000-b0-w1-r3.json`, `20261216T153502Z-5742f76-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 1.95 | 0.24 | 0.026 | `20261216T152517Z-5742f76-echo-10000-b0-w1-r1.json`, `20261216T152712Z-5742f76-echo-10000-b0-w8-r1.json`, `20261216T152904Z-5742f76-echo-10000-b0-w1-r2.json`, `20261216T153147Z-5742f76-echo-10000-b0-w8-r2.json`, `20261216T153315Z-5742f76-echo-10000-b0-w1-r3.json`, `20261216T153553Z-5742f76-echo-10000-b0-w8-r3.json` |

### Ladder `overhead`

Commit `c410ac6141c4` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| echo 10000 w1 | 3 | 85.668 [84.776, 88.476] | 116.7 [113.0, 118.0] | 117.0 [113.3, 118.2] | 117.8 [113.5, 117.9] | 83.041 [82.007, 85.629] | 0.002 [0.002, 0.002] | 83.042 [82.009, 85.631] | 0.006 [0.006, 0.006] | 0.32 [0.31, 0.33] | 4.01 [4.01, 4.01] | `20261109T005552Z-c410ac6-echo-10000-b0-w1-r1.json`, `20261109T005923Z-c410ac6-echo-10000-b0-w1-r2.json`, `20261109T010255Z-c410ac6-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 3 | 47.044 [43.995, 47.967] | 212.6 [208.5, 227.3] | 213.8 [209.6, 228.3] | 214.1 [207.7, 228.2] | 45.439 [42.445, 46.436] | 0.002 [0.002, 0.002] | 45.440 [42.447, 46.437] | 0.007 [0.007, 0.007] | 0.21 [0.21, 0.23] | 4.01 [4.00, 4.01] | `20261109T005646Z-c410ac6-echo-10000-b0-w2-r1.json`, `20261109T010018Z-c410ac6-echo-10000-b0-w2-r2.json`, `20261109T010347Z-c410ac6-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 3 | 29.816 [28.655, 30.271] | 335.4 [330.3, 349.0] | 338.3 [332.8, 351.4] | 340.9 [332.9, 351.2] | 28.647 [27.510, 29.124] | 0.003 [0.003, 0.003] | 28.650 [27.512, 29.126] | 0.009 [0.008, 0.009] | 0.19 [0.18, 0.19] | 4.01 [4.00, 4.01] | `20261109T005722Z-c410ac6-echo-10000-b0-w4-r1.json`, `20261109T010056Z-c410ac6-echo-10000-b0-w4-r2.json`, `20261109T010422Z-c410ac6-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 3 | 20.721 [20.552, 21.162] | 482.6 [472.6, 486.6] | 487.2 [480.0, 491.3] | 491.1 [480.8, 492.5] | 19.952 [19.795, 20.406] | 0.004 [0.004, 0.004] | 19.956 [19.799, 20.409] | 0.012 [0.012, 0.012] | 0.15 [0.15, 0.15] | 4.01 [4.01, 4.02] | `20261109T005750Z-c410ac6-echo-10000-b0-w8-r1.json`, `20261109T010124Z-c410ac6-echo-10000-b0-w8-r2.json`, `20261109T010450Z-c410ac6-echo-10000-b0-w8-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| echo 10000 w1 | 1.00 | 1.00 | 0.006 | `20261109T005552Z-c410ac6-echo-10000-b0-w1-r1.json`, `20261109T005923Z-c410ac6-echo-10000-b0-w1-r2.json`, `20261109T010255Z-c410ac6-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 1.82 | 0.91 | 0.008 | `20261109T005552Z-c410ac6-echo-10000-b0-w1-r1.json`, `20261109T005646Z-c410ac6-echo-10000-b0-w2-r1.json`, `20261109T005923Z-c410ac6-echo-10000-b0-w1-r2.json`, `20261109T010018Z-c410ac6-echo-10000-b0-w2-r2.json`, `20261109T010255Z-c410ac6-echo-10000-b0-w1-r3.json`, `20261109T010347Z-c410ac6-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 2.87 | 0.72 | 0.009 | `20261109T005552Z-c410ac6-echo-10000-b0-w1-r1.json`, `20261109T005722Z-c410ac6-echo-10000-b0-w4-r1.json`, `20261109T005923Z-c410ac6-echo-10000-b0-w1-r2.json`, `20261109T010056Z-c410ac6-echo-10000-b0-w4-r2.json`, `20261109T010255Z-c410ac6-echo-10000-b0-w1-r3.json`, `20261109T010422Z-c410ac6-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 4.13 | 0.52 | 0.013 | `20261109T005552Z-c410ac6-echo-10000-b0-w1-r1.json`, `20261109T005750Z-c410ac6-echo-10000-b0-w8-r1.json`, `20261109T005923Z-c410ac6-echo-10000-b0-w1-r2.json`, `20261109T010124Z-c410ac6-echo-10000-b0-w8-r2.json`, `20261109T010255Z-c410ac6-echo-10000-b0-w1-r3.json`, `20261109T010450Z-c410ac6-echo-10000-b0-w8-r3.json` |

### Ladder `overhead`

Commit `eac0c04164ea` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| echo 10000 w1 | 3 | 49.568 [33.651, 51.209] | 201.7 [195.3, 297.2] | 202.8 [196.2, 300.1] | 243.2 [231.1, 305.2] | 47.914 [32.007, 49.550] | 0.001 [0.001, 0.001] | 47.915 [32.008, 49.551] | 0.002 [0.002, 0.002] | 0.23 [0.23, 0.23] | 4.01 [4.01, 4.01] | `20261109T081933Z-eac0c04-echo-10000-b0-w1-r1.json`, `20261109T082227Z-eac0c04-echo-10000-b0-w1-r2.json`, `20261109T082525Z-eac0c04-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 3 | 40.720 [36.487, 42.170] | 245.6 [237.1, 274.1] | 247.6 [238.6, 276.0] | 260.1 [248.0, 296.0] | 39.477 [35.249, 40.857] | 0.002 [0.002, 0.002] | 39.479 [35.250, 40.859] | 0.004 [0.004, 0.005] | 0.18 [0.17, 0.18] | 4.01 [4.01, 4.01] | `20261109T082016Z-eac0c04-echo-10000-b0-w2-r1.json`, `20261109T082314Z-eac0c04-echo-10000-b0-w2-r2.json`, `20261109T082614Z-eac0c04-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 3 | 32.416 [27.854, 33.002] | 308.5 [303.0, 359.0] | 311.4 [305.9, 361.9] | 309.1 [305.9, 362.7] | 31.428 [26.837, 31.939] | 0.003 [0.003, 0.003] | 31.430 [26.842, 31.940] | 0.010 [0.008, 0.010] | 0.16 [0.16, 0.18] | 4.00 [4.00, 4.00] | `20261109T082056Z-eac0c04-echo-10000-b0-w4-r1.json`, `20261109T082354Z-eac0c04-echo-10000-b0-w4-r2.json`, `20261109T082650Z-eac0c04-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 3 | 25.400 [16.404, 25.438] | 393.7 [393.1, 609.6] | 399.1 [397.4, 619.6] | 394.6 [393.6, 669.5] | 24.718 [15.508, 24.727] | 0.004 [0.004, 0.004] | 24.722 [15.513, 24.730] | 0.015 [0.007, 0.016] | 0.13 [0.13, 0.18] | 4.01 [4.01, 4.02] | `20261109T082129Z-eac0c04-echo-10000-b0-w8-r1.json`, `20261109T082428Z-eac0c04-echo-10000-b0-w8-r2.json`, `20261109T082713Z-eac0c04-echo-10000-b0-w8-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| echo 10000 w1 | 1.00 | 1.00 | 0.004 | `20261109T081933Z-eac0c04-echo-10000-b0-w1-r1.json`, `20261109T082227Z-eac0c04-echo-10000-b0-w1-r2.json`, `20261109T082525Z-eac0c04-echo-10000-b0-w1-r3.json` |
| echo 10000 w2 | 1.22 | 0.61 | 0.006 | `20261109T081933Z-eac0c04-echo-10000-b0-w1-r1.json`, `20261109T082016Z-eac0c04-echo-10000-b0-w2-r1.json`, `20261109T082227Z-eac0c04-echo-10000-b0-w1-r2.json`, `20261109T082314Z-eac0c04-echo-10000-b0-w2-r2.json`, `20261109T082525Z-eac0c04-echo-10000-b0-w1-r3.json`, `20261109T082614Z-eac0c04-echo-10000-b0-w2-r3.json` |
| echo 10000 w4 | 1.53 | 0.38 | 0.010 | `20261109T081933Z-eac0c04-echo-10000-b0-w1-r1.json`, `20261109T082056Z-eac0c04-echo-10000-b0-w4-r1.json`, `20261109T082227Z-eac0c04-echo-10000-b0-w1-r2.json`, `20261109T082354Z-eac0c04-echo-10000-b0-w4-r2.json`, `20261109T082525Z-eac0c04-echo-10000-b0-w1-r3.json`, `20261109T082650Z-eac0c04-echo-10000-b0-w4-r3.json` |
| echo 10000 w8 | 1.95 | 0.24 | 0.016 | `20261109T081933Z-eac0c04-echo-10000-b0-w1-r1.json`, `20261109T082129Z-eac0c04-echo-10000-b0-w8-r1.json`, `20261109T082227Z-eac0c04-echo-10000-b0-w1-r2.json`, `20261109T082428Z-eac0c04-echo-10000-b0-w8-r2.json`, `20261109T082525Z-eac0c04-echo-10000-b0-w1-r3.json`, `20261109T082713Z-eac0c04-echo-10000-b0-w8-r3.json` |

### Ladder `handler-bound`

Commit `c410ac6141c4` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| wait 400 w1 | 3 | 31.569 [31.515, 32.036] | 12.7 [12.5, 12.7] | 12.7 [12.5, 12.7] | 12.7 [12.5, 12.7] | 29.948 [29.891, 30.410] | 0.064 [0.064, 0.064] | 30.016 [29.954, 30.474] | 0.016 [0.016, 0.016] | 0.09 [0.09, 0.09] | 4.12 [4.05, 4.15] | `20261109T010529Z-c410ac6-wait-400-b0-w1-r1.json`, `20261109T010657Z-c410ac6-wait-400-b0-w1-r2.json`, `20261109T010824Z-c410ac6-wait-400-b0-w1-r3.json` |
| wait 400 w2 | 3 | 15.629 [15.600, 15.652] | 25.6 [25.6, 25.6] | 25.6 [25.6, 25.7] | 25.7 [25.5, 25.8] | 14.787 [14.760, 14.833] | 0.063 [0.062, 0.063] | 14.845 [14.827, 14.895] | 0.017 [0.017, 0.017] | 0.10 [0.10, 0.10] | 4.18 [4.09, 4.24] | `20261109T010552Z-c410ac6-wait-400-b0-w2-r1.json`, `20261109T010720Z-c410ac6-wait-400-b0-w2-r2.json`, `20261109T010847Z-c410ac6-wait-400-b0-w2-r3.json` |
| wait 400 w4 | 3 | 7.738 [7.659, 7.777] | 51.7 [51.4, 52.2] | 51.9 [51.7, 52.5] | 52.4 [52.3, 53.4] | 7.270 [7.208, 7.313] | 0.061 [0.061, 0.062] | 7.334 [7.271, 7.375] | 0.015 [0.015, 0.017] | 0.13 [0.13, 0.13] | 4.02 [3.72, 4.19] | `20261109T010607Z-c410ac6-wait-400-b0-w4-r1.json`, `20261109T010735Z-c410ac6-wait-400-b0-w4-r2.json`, `20261109T010902Z-c410ac6-wait-400-b0-w4-r3.json` |
| wait 400 w8 | 3 | 3.611 [3.323, 3.631] | 110.8 [110.2, 120.4] | 112.2 [110.8, 121.3] | 113.2 [109.4, 121.6] | 3.414 [3.123, 3.439] | 0.059 [0.059, 0.060] | 3.476 [3.184, 3.495] | 0.010 [0.006, 0.011] | 0.24 [0.23, 0.24] | 4.20 [3.94, 4.23] | `20261109T010619Z-c410ac6-wait-400-b0-w8-r1.json`, `20261109T010745Z-c410ac6-wait-400-b0-w8-r2.json`, `20261109T010913Z-c410ac6-wait-400-b0-w8-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| wait 400 w1 | 1.00 | 1.00 | 0.015 | `20261109T010529Z-c410ac6-wait-400-b0-w1-r1.json`, `20261109T010657Z-c410ac6-wait-400-b0-w1-r2.json`, `20261109T010824Z-c410ac6-wait-400-b0-w1-r3.json` |
| wait 400 w2 | 2.02 | 1.01 | 0.016 | `20261109T010529Z-c410ac6-wait-400-b0-w1-r1.json`, `20261109T010552Z-c410ac6-wait-400-b0-w2-r1.json`, `20261109T010657Z-c410ac6-wait-400-b0-w1-r2.json`, `20261109T010720Z-c410ac6-wait-400-b0-w2-r2.json`, `20261109T010824Z-c410ac6-wait-400-b0-w1-r3.json`, `20261109T010847Z-c410ac6-wait-400-b0-w2-r3.json` |
| wait 400 w4 | 4.08 | 1.02 | 0.016 | `20261109T010529Z-c410ac6-wait-400-b0-w1-r1.json`, `20261109T010607Z-c410ac6-wait-400-b0-w4-r1.json`, `20261109T010657Z-c410ac6-wait-400-b0-w1-r2.json`, `20261109T010735Z-c410ac6-wait-400-b0-w4-r2.json`, `20261109T010824Z-c410ac6-wait-400-b0-w1-r3.json`, `20261109T010902Z-c410ac6-wait-400-b0-w4-r3.json` |
| wait 400 w8 | 8.74 | 1.09 | 0.013 | `20261109T010529Z-c410ac6-wait-400-b0-w1-r1.json`, `20261109T010619Z-c410ac6-wait-400-b0-w8-r1.json`, `20261109T010657Z-c410ac6-wait-400-b0-w1-r2.json`, `20261109T010745Z-c410ac6-wait-400-b0-w8-r2.json`, `20261109T010824Z-c410ac6-wait-400-b0-w1-r3.json`, `20261109T010913Z-c410ac6-wait-400-b0-w8-r3.json` |

### Ladder `batch`

Commit `c410ac6141c4` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| invoice 10000 b10 w4 | 3 | 3.728 [3.600, 3.975] | 2682.6 [2515.9, 2777.9] | 2969.8 [2909.8, 2980.2] | 3001.4 [2972.5, 3007.5] | 3.544 [3.432, 3.819] | 0.006 [0.005, 0.006] | 3.551 [3.441, 3.824] | 0.008 [0.008, 0.008] | 0.30 [0.27, 0.30] | 5.01 [4.98, 5.08] | `20261109T010925Z-c410ac6-invoice-10000-b10-w4-r1.json`, `20261109T010951Z-c410ac6-invoice-10000-b10-w4-r2.json`, `20261109T011019Z-c410ac6-invoice-10000-b10-w4-r3.json` |
| invoice 10000 b100 w4 | 3 | 1.288 [1.266, 1.318] | 7763.4 [7586.0, 7901.8] | 9314.6 [9199.0, 9684.9] | 9535.3 [9224.3, 9702.8] | 1.208 [1.197, 1.246] | 0.031 [0.028, 0.032] | 1.246 [1.228, 1.279] | 0.012 [0.011, 0.012] | 0.60 [0.56, 0.62] | 14.66 [14.36, 14.71] | `20261109T010933Z-c410ac6-invoice-10000-b100-w4-r1.json`, `20261109T011000Z-c410ac6-invoice-10000-b100-w4-r2.json`, `20261109T011029Z-c410ac6-invoice-10000-b100-w4-r3.json` |
| invoice 10000 b1000 w4 | 3 | 0.698 [0.664, 0.732] | 14332.0 [13661.6, 15065.9] | 22452.5 [22067.6, 22713.6] | 22503.7 [22144.7, 23022.8] | 0.617 [0.582, 0.642] | 0.123 [0.123, 0.128] | 0.698 [0.664, 0.732] | 0.053 [0.047, 0.053] | 0.90 [0.87, 0.94] | 34.22 [21.43, 35.23] | `20261109T010940Z-c410ac6-invoice-10000-b1000-w4-r1.json`, `20261109T011008Z-c410ac6-invoice-10000-b1000-w4-r2.json`, `20261109T011036Z-c410ac6-invoice-10000-b1000-w4-r3.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| invoice 10000 b10 w4 | — | — | 0.009 | `20261109T010925Z-c410ac6-invoice-10000-b10-w4-r1.json`, `20261109T010951Z-c410ac6-invoice-10000-b10-w4-r2.json`, `20261109T011019Z-c410ac6-invoice-10000-b10-w4-r3.json` |
| invoice 10000 b100 w4 | — | — | 0.021 | `20261109T010933Z-c410ac6-invoice-10000-b100-w4-r1.json`, `20261109T011000Z-c410ac6-invoice-10000-b100-w4-r2.json`, `20261109T011029Z-c410ac6-invoice-10000-b100-w4-r3.json` |
| invoice 10000 b1000 w4 | — | — | 0.156 | `20261109T010940Z-c410ac6-invoice-10000-b1000-w4-r1.json`, `20261109T011008Z-c410ac6-invoice-10000-b1000-w4-r2.json`, `20261109T011036Z-c410ac6-invoice-10000-b1000-w4-r3.json` |

### Ladder `large`

Commit `c410ac6141c4` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| invoice 50000 b100 w8 | 1 | 4.867 [4.867, 4.867] | 10273.1 [10273.1, 10273.1] | 13035.5 [13035.5, 13035.5] | 13398.0 [13398.0, 13398.0] | 4.655 [4.655, 4.655] | 0.044 [0.044, 0.044] | 4.699 [4.699, 4.699] | 0.015 [0.015, 0.015] | 0.29 [0.29, 0.29] | 14.07 [14.07, 14.07] | `20261109T011321Z-c410ac6-invoice-50000-b100-w8-r1.json` |

_Derived, not measured. S(W) = median items/s (makespan) at W workers / the median at 1 worker, for the same profile, size and batch; efficiency = S(W) / W; engine overhead per task = median makespan x W / tasks - the median of the repetitions' service time p50._

| Cell | S(W) | Efficiency | Engine overhead per task s | Files |
| --- | --- | --- | --- | --- |
| invoice 50000 b100 w8 | — | — | 0.034 | `20261109T011321Z-c410ac6-invoice-50000-b100-w8-r1.json` |

## Warm-up (recorded, excluded from the other tables)

Commit `c410ac6141c4` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: 8 CPUs, 3.8 GiB

| Cell | n | Makespan s | Items/s (makespan) | Items/s (processing) | Items/s (steady) | Queue wait p95 s | Service p50 s | End-to-end p95 s | Claim gap p50 s | Worker CPU | Commits/task | Files |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| invoice 1000 b100 w1 | 1 | 0.326 [0.326, 0.326] | 3072.0 [3072.0, 3072.0] | 3711.8 [3711.8, 3711.8] | 3782.1 [3782.1, 3782.1] | 0.307 [0.307, 0.307] | 0.018 [0.018, 0.018] | 0.326 [0.326, 0.326] | 0.008 [0.008, 0.008] | 1.66 [1.66, 1.66] | 14.80 [14.80, 14.80] | `20261109T004926Z-c410ac6-invoice-1000-b100-w1-r1.json` |

## Claim cost against queue depth

### Claim cost: `claims/20261109T011052Z-c410ac6-claims.json`

Commit `c410ac6141c4` · machine: macOS-26.4-arm64-arm-64bit, 8 CPUs · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB)

| Variant | Depth | Ready | Claims | Latency p50 ms | Latency p95 ms | Latency max ms | EXPLAIN execution p50 ms | Plan | Same plan every run |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ready | 1000 | 1000 | 200 | 1.875 | 3.173 | 4.205 | 0.526 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| ready | 10000 | 10000 | 200 | 6.403 | 7.502 | 8.089 | 5.054 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| ready | 50000 | 50000 | 200 | 28.497 | 30.853 | 64.531 | 30.781 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| ready | 100000 | 100000 | 200 | 54.677 | 60.922 | 123.898 | 58.881 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| unsupported | 1000 | 500 | 200 | 1.673 | 2.454 | 3.532 | 0.326 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| unsupported | 10000 | 5000 | 200 | 4.871 | 6.357 | 16.057 | 3.353 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| unsupported | 50000 | 25000 | 200 | 17.198 | 19.704 | 32.727 | 17.499 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| unsupported | 100000 | 50000 | 200 | 34.742 | 39.054 | 48.055 | 37.311 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| waiting | 1000 | 500 | 200 | 1.763 | 2.833 | 11.826 | 0.292 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| waiting | 10000 | 5000 | 200 | 4.383 | 5.545 | 6.348 | 3.051 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| waiting | 50000 | 25000 | 200 | 15.945 | 18.199 | 23.435 | 15.271 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| waiting | 100000 | 50000 | 200 | 32.218 | 34.074 | 39.209 | 33.243 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |

### Claim cost: `claims/20261109T080554Z-457eef3-claims.json`

Commit `457eef305deb` · machine: macOS-26.4-arm64-arm-64bit, 8 CPUs · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB)

| Variant | Depth | Ready | Claims | Latency p50 ms | Latency p95 ms | Latency max ms | EXPLAIN execution p50 ms | Plan | Same plan every run |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ready | 1000 | 1000 | 200 | 1.994 | 3.483 | 4.784 | 0.483 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| ready | 10000 | 10000 | 200 | 6.652 | 9.269 | 24.279 | 5.263 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| ready | 50000 | 50000 | 200 | 29.286 | 39.309 | 59.814 | 38.359 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| ready | 100000 | 100000 | 200 | 57.353 | 88.933 | 292.401 | 60.539 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| unsupported | 1000 | 500 | 200 | 2.165 | 3.738 | 10.791 | 0.331 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| unsupported | 10000 | 5000 | 200 | 5.032 | 6.902 | 15.541 | 3.440 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| unsupported | 50000 | 25000 | 200 | 17.959 | 21.275 | 34.096 | 19.287 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| unsupported | 100000 | 50000 | 200 | 37.664 | 45.780 | 69.233 | 41.477 | Limit > LockRows > Sort > Hash Join > Seq Scan on tasks > Hash > Seq Scan on jobs | yes |
| waiting | 1000 | 500 | 200 | 1.693 | 2.688 | 5.335 | 0.273 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| waiting | 10000 | 5000 | 200 | 4.598 | 5.613 | 18.227 | 2.944 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| waiting | 50000 | 25000 | 200 | 16.002 | 18.862 | 36.442 | 15.141 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |
| waiting | 100000 | 50000 | 200 | 34.804 | 45.878 | 136.708 | 39.153 | Limit > LockRows > Sort > Nested Loop > Seq Scan on jobs > Seq Scan on tasks | yes |

### Claim cost: `claims/20261109T080719Z-eac0c04-claims.json`

Commit `eac0c04164ea` · machine: macOS-26.4-arm64-arm-64bit, 8 CPUs · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB)

| Variant | Depth | Ready | Claims | Latency p50 ms | Latency p95 ms | Latency max ms | EXPLAIN execution p50 ms | Plan | Same plan every run |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ready | 1000 | 1000 | 200 | 1.200 | 2.443 | 7.826 | 0.013 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| ready | 10000 | 10000 | 200 | 1.157 | 2.649 | 16.827 | 0.011 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| ready | 50000 | 50000 | 200 | 1.307 | 3.025 | 24.331 | 0.011 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| ready | 100000 | 100000 | 200 | 1.361 | 2.631 | 4.484 | 0.012 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| unsupported | 1000 | 500 | 200 | 1.448 | 2.374 | 3.827 | 0.167 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| unsupported | 10000 | 5000 | 200 | 2.711 | 3.895 | 7.201 | 1.610 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| unsupported | 50000 | 25000 | 200 | 7.442 | 9.413 | 13.009 | 7.992 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| unsupported | 100000 | 50000 | 200 | 14.199 | 20.623 | 71.110 | 18.857 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| waiting | 1000 | 500 | 200 | 1.357 | 2.502 | 5.471 | 0.086 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| waiting | 10000 | 5000 | 200 | 2.752 | 4.954 | 22.141 | 0.777 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| waiting | 50000 | 25000 | 200 | 6.076 | 7.781 | 11.999 | 3.922 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |
| waiting | 100000 | 50000 | 200 | 10.420 | 13.590 | 20.903 | 9.554 | Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs | yes |

## Staged jobs

### Staged jobs: the measurements

Commit `5742f7689e56` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: not measured

Files: `staged/20261216T150620Z-5742f76-staged-figures.json`

#### Throughput, plain and staged (R12, N2)

| Parts | Job | Completions/s | Lock-timeout retries | Attempt (ms) | Runs |
| --- | --- | --- | --- | --- | --- |
| 100 | plain | 334.0 [285.2, 420.0] | 0 [0, 0] | 3.2 [3.0, 4.7] | 3 |
| 100 | staged | 298.4 [165.6, 321.5] | 0 [0, 0] | 3.8 [3.7, 5.2] | 3 |
| 100 | staged, snapshot held | 288.6 [267.6, 290.9] | 0 [0, 0] | 4.2 [3.8, 4.4] | 3 |
| 1,000 | plain | 337.7 [332.9, 415.5] | 0 [0, 0] | 3.7 [2.9, 3.7] | 3 |
| 1,000 | staged | 274.0 [259.4, 359.9] | 0 [0, 0] | 4.1 [3.2, 4.3] | 3 |
| 1,000 | staged, snapshot held | 276.9 [274.2, 336.0] | 0 [0, 0] | 4.1 [3.4, 4.2] | 3 |
| 10,000 | plain | 257.5 [184.0, 325.4] | 0 [0, 0] | 3.8 [2.8, 4.8] | 3 |
| 10,000 | staged | 185.7 [167.7, 245.7] | 0 [0, 0] | 4.7 [3.6, 5.1] | 3 |
| 10,000 | staged, snapshot held | 175.3 [173.4, 190.1] | 0 [0, 0] | 4.8 [4.7, 5.3] | 3 |

#### One release and one cascade (R16)

| Stage width | Job tasks | Release (ms) | Cascade (ms) | Runs |
| --- | --- | --- | --- | --- |
| 100 | 402 | 8.0 [6.3, 12.2] | 17.1 [14.7, 22.1] | 5 |
| 500 | 2,001 | 20.1 [16.4, 22.8] | 43.7 [37.5, 62.5] | 5 |
| 1,000 | 4,001 | 52.7 [40.1, 56.3] | 75.6 [72.6, 89.6] | 5 |

#### Finding a stage's blocked tasks (N8)

| Parts | Job tasks | Blocked found | Lookup (ms) | Plan | Buffers |
| --- | --- | --- | --- | --- | --- |
| 1,000 | 1,111 | 100 | 0.46 [0.43, 0.52] | LockRows → Sort → Bitmap Heap Scan → Bitmap Index Scan (tasks_job_task_key_unique) | 138 |
| 10,000 | 11,111 | 1,000 | 2.44 [2.08, 2.84] | LockRows → Sort → Bitmap Heap Scan → Bitmap Index Scan (tasks_job_task_key_unique) | 1363 |

#### Loading a combine task's inputs

| Inputs | Input bytes | Load (ms) |
| --- | --- | --- |
| 10 | 10,240 | 0.49 [0.42, 0.63] |
| 10 | 163,840 | 5.70 [2.71, 8.39] |
| 10 | 2,621,440 | 35.48 [26.82, 55.61] |
| 10 | 10,485,760 | 128.91 [101.04, 144.68] |

## Failure drills (never in the performance tables)

### Drills

Commit `50a0107fd41d` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: not measured

| Drill | Cell | Status | Gate | Worker exit codes | File |
| --- | --- | --- | --- | --- | --- |
| d6 | invoice 300 b50 w2 | complete | all passed | -9, 0, 0 | `drills/20261219T223128Z-50a0107-invoice-300-b50-w2-r1.json` |

### Drills

Commit `5742f7689e56` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: not measured

| Drill | Cell | Status | Gate | Worker exit codes | File |
| --- | --- | --- | --- | --- | --- |
| d5 | supplier_totals 2000 b50 w4 | complete | all passed | 0, 0, 0, 0 | `drills/20261216T150641Z-5742f76-supplier_totals-2000-b50-w4-r1.json` |
| d5 | supplier_totals 2000 b50 w4 | complete | all passed | -9, 0, -9, 0, 0, 0 | `drills/20261216T150751Z-5742f76-supplier_totals-2000-b50-w4-r1.json` |

### Drills

Commit `c410ac6141c4` · machine: Apple M3, 8 cores, 8.0 GiB memory · server: PostgreSQL 16.15 (Debian 16.15-1.pgdg13+2) (fsync on, max_connections 100, shared_buffers 128MB, synchronous_commit on, work_mem 4MB) · Docker VM: not measured

| Drill | Cell | Status | Gate | Worker exit codes | File |
| --- | --- | --- | --- | --- | --- |
| d1 | invoice 2000 b100 w4 | complete | all passed | -9, 0, 0, -9, 0, 0 | `drills/20261109T011220Z-c410ac6-invoice-2000-b100-w4-r1.json` |
| d2 | invoice 2000 b100 w4 | complete | all passed | 0, 0, 4, 0 | `drills/20261109T011234Z-c410ac6-invoice-2000-b100-w4-r1.json` |
| d3a | invoice 2000 b100 w4 | complete | all passed | 0, 0, 0, 0 | `drills/20261109T011247Z-c410ac6-invoice-2000-b100-w4-r1.json` |
| d3b | invoice 2000 b100 w4 | complete | all passed | 0, 0, 0, 0 | `drills/20261109T011255Z-c410ac6-invoice-2000-b100-w4-r1.json` |
| d4-payload | invoice 2000 b100 w4 | complete | all passed | 0, 0, 0, 0 | `drills/20261109T011249Z-c410ac6-invoice-2000-b100-w4-r1.json` |
| d4-retry | invoice 2000 b100 w4 | complete | all passed | 0, 0, 0, 0 | `drills/20261109T011251Z-c410ac6-invoice-2000-b100-w4-r1.json` |

## Real-provider runs

Each row is one result file, shown as written: nothing is pooled across files or recomputed. A dry run answered every call with canned responses and says nothing about a real provider. The model, the prices and the provider's own usage are in each file.

| File | Mode | Cell | Status | Calls | Call latency p50 / p95 / p99 (ms) | Provider share of handler time | Field accuracy | Needs review | Cost per 1,000 invoices | Retries | 429s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns/20261117T014319Z-63ade1a/20261117T014434Z-63ade1a-extract-100-b25-w4-r1.json` | live | extract 100 b25 w4 | complete | 100 | 2327 / 2932 / 3136 | 90.1 % | 1.000 | 2 | 0.3283 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T030547Z-63ade1a-extract-2000-b25-w4-r1.json` | live | extract 2000 b25 w4 | complete | 2000 | 2272 / 3053 / 3416 | 90.8 % | 1.000 | 40 | 0.3231 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T031637Z-63ade1a-extract-2000-b25-w8-r1.json` | live | extract 2000 b25 w8 | complete | 2000 | 2285 / 3146 / 3939 | 91.0 % | 1.000 | 40 | 0.3234 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T032206Z-63ade1a-extract-2000-b25-w16-r1.json` | live | extract 2000 b25 w16 | complete | 2000 | 2274 / 3084 / 3592 | 91.2 % | 1.000 | 40 | 0.3235 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T032409Z-63ade1a-extract-2000-b25-w32-r1.json` | live | extract 2000 b25 w32 | failed_correctness | 1286 | 2267 / 3086 / 3644 | 88.1 % | 0.326 | 12 | 0.1757 USD | 142 | 196 |
| `campaigns/20261117T014319Z-63ade1a/20261117T043125Z-63ade1a-extract-2000-b25-w4-r2.json` | live | extract 2000 b25 w4 | complete | 2000 | 2295 / 3061 / 3447 | 90.8 % | 1.000 | 40 | 0.3236 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T044215Z-63ade1a-extract-2000-b25-w8-r2.json` | live | extract 2000 b25 w8 | complete | 2000 | 2280 / 3187 / 3967 | 91.3 % | 1.000 | 40 | 0.3235 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T044752Z-63ade1a-extract-2000-b25-w16-r2.json` | live | extract 2000 b25 w16 | complete | 2000 | 2286 / 3068 / 3438 | 90.8 % | 0.999 | 41 | 0.3228 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T045005Z-63ade1a-extract-2000-b25-w32-r2.json` | live | extract 2000 b25 w32 | failed_correctness | 1363 | 2261 / 3077 / 3477 | 88.6 % | 0.339 | 16 | 0.1889 USD | 139 | 192 |
| `campaigns/20261117T014319Z-63ade1a/20261117T061222Z-63ade1a-extract-2000-b25-w4-r3.json` | live | extract 2000 b25 w4 | complete | 2000 | 2335 / 3169 / 3813 | 90.6 % | 1.000 | 40 | 0.3244 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T062312Z-63ade1a-extract-2000-b25-w8-r3.json` | live | extract 2000 b25 w8 | complete | 2000 | 2304 / 3103 / 3452 | 90.6 % | 0.999 | 41 | 0.3237 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T062848Z-63ade1a-extract-2000-b25-w16-r3.json` | live | extract 2000 b25 w16 | complete | 2000 | 2303 / 3093 / 3427 | 90.7 % | 0.999 | 41 | 0.3240 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T063118Z-63ade1a-extract-2000-b25-w32-r3.json` | live | extract 2000 b25 w32 | failed_correctness | 1419 | 2302 / 3113 / 3482 | 88.0 % | 0.323 | 17 | 0.1992 USD | 136 | 190 |
| `campaigns/20261117T014319Z-63ade1a/20261117T063642Z-63ade1a-extract-1000-b5-w8-r1.json` | live | extract 1000 b5 w8 | complete | 1000 | 2290 / 3096 / 3441 | 91.1 % | 1.000 | 20 | 0.3210 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T064208Z-63ade1a-extract-1000-b25-w8-r1.json` | live | extract 1000 b25 w8 | complete | 1000 | 2290 / 3036 / 3368 | 90.9 % | 1.000 | 20 | 0.3189 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T065038Z-63ade1a-extract-1000-b100-w8-r1.json` | live | extract 1000 b100 w8 | complete | 1000 | 2317 / 3093 / 3489 | 91.1 % | 1.000 | 20 | 0.3221 USD | 0 | 0 |
| `campaigns/20261117T014319Z-63ade1a/20261117T065058Z-63ade1a-invoice-2000-b25-w8-r1.json` | live | invoice 2000 b25 w8 | complete | 100 | — | — | — | — | — | — | — |
| `campaigns/20261117T014319Z-63ade1a/20261117T065118Z-63ade1a-invoice-2000-b25-w8-r2.json` | live | invoice 2000 b25 w8 | complete | 100 | — | — | — | — | — | — | — |
| `campaigns/20261117T014319Z-63ade1a/20261117T065138Z-63ade1a-invoice-2000-b25-w8-r3.json` | live | invoice 2000 b25 w8 | complete | 100 | — | — | — | — | — | — | — |
| `campaigns/20261117T014319Z-63ade1a/20261117T065249Z-63ade1a-invoice-10000-b100-w8-r1.json` | live | invoice 10000 b100 w8 | complete | 500 | — | — | — | — | — | — | — |
| `campaigns/20261117T014319Z-63ade1a/20261117T065742Z-63ade1a-extract-2000-b5-w32-r1.json` | live | extract 2000 b5 w32 | failed_correctness | 2360 | 2269 / 3098 / 3511 | 86.2 % | 0.503 | 21 | 0.2941 USD | 416 | 530 |
| `campaigns/20261117T014319Z-63ade1a/20261117T114003Z-63ade1a-extract-30150-b25-w16-r1.json` | live | extract 30150 b25 w16 | failed_correctness | 30201 | 2399 / 3220 / 3662 | 90.5 % | 1.000 | 607 | 0.3251 USD | 5 | 0 |
| `campaigns/recheck-98f6b7c/20261117T155510Z-98f6b7c-extract-2000-b25-w32-r1.json` | live | extract 2000 b25 w32 | complete | 2276 | 2427 / 3305 / 3797 | 48.5 % | 1.000 | 40 | 0.3745 USD | 48 | 6 |
| `campaigns/recheck-98f6b7c/20261117T155949Z-98f6b7c-extract-2000-b25-w32-r1.json` | live | extract 2000 b25 w32 | complete | 2342 | 2373 / 3185 / 3569 | 67.0 % | 1.000 | 40 | 0.3573 USD | 10 | 204 |

| File | Mode | Drill | Cell | Status | Gate | Kill to next attempt p50 (s) | Lost tasks | Duplicate calls | Calls repeated after recovery | Calls |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `campaigns/20261117T014319Z-63ade1a/20261117T065459Z-63ade1a-extract-2000-b25-w32-r1.json` | live | d1 | extract 2000 b25 w32 | failed_correctness | failed: terminal, failed_tasks, extraction_complete, no_lost_tasks | — | 56 | 0 | 101 | 1308 |

## Not in the tables

_None._
<!-- END GENERATED -->

## Analysis

The method is the agreed one: scaling, engine overhead per task, attribution, claim cost and
write amplification. Unless a paragraph names another file, the figures it gives are table
values (medians of three repetitions). Database CPU, lock waits and table counters are read
from the same result files, under `resources.database`, `contention` and `database_stats`, and
are given as the median over a cell's repetitions.

### Scaling

**Handler-bound work.** The hypothesis was that `wait` scales almost linearly, because each
task sleeps and uses no resource the workers share. The data confirm it.
- Derived: S(W) is 2.02, 4.08 and 8.74 at 2, 4 and 8 workers, an efficiency of 1.01 to 1.09.
- Files: `*-wait-400-b0-w{1,2,4,8}-r{1,2,3}.json`.

**Engine-bound work.** `echo` scales sub-linearly.
- Derived: S(W) is 1.82, 2.87 and 4.13, an efficiency of 0.91, 0.72 and 0.52.
- Files: `*-echo-10000-b0-w{1,2,4,8}-r{1,2,3}.json`.

**Invoices.** At batch 100, `invoice` scales least.
- Derived: at 10,000 invoices, S(8) is 2.56 with an efficiency of 0.32. The 1,000-invoice and
  5,000-invoice ladders give 1.95 and 2.37.
- Measured: median throughput at 10,000 invoices goes from 3,901.5 items/s at one worker to
  9,988.9 items/s at eight.
- Files: `*-invoice-10000-b100-w{1,2,4,8}-r{1,2,3}.json`.

### Engine overhead per task

The formula, derived: makespan × W ÷ tasks − median service time p50.

**`echo`.** This measures the engine almost alone.
- Derived: 0.006 s per task at one worker, rising to 0.013 s at eight.
- Measured: echo's service time p50 is 0.002 to 0.004 s.
- Files: the echo files above.

**Against invoice service time.** At 10,000 invoices on four workers:

| Batch | Tasks | Invoice service time p50 (measured) | Engine overhead per task (derived) | Throughput (measured) |
| --- | --- | --- | --- | --- |
| 10 | 1,000 | 0.006 s | 0.009 s | 2,682.6 items/s |
| 100 | 100 | 0.031 s | 0.021 s | 7,763.4 items/s |
| 1,000 | 10 | 0.123 s | 0.156 s | 14,332.0 items/s |

At batch 10, a task's service time is smaller than the engine's per-task overhead, so the
engine's fixed cost per task dominates. Larger batches spread that cost over more items, and
throughput rises at each step. Batching is the lever for this workload.

At batch 1,000 the derived overhead exceeds the service time. The formula charges every
worker's whole makespan to the tasks, idle time included. Hypothesis, not tested here: with 10
tasks on four workers, most of that is workers waiting for the last tasks, not a per-task cost.

Files: `*-invoice-10000-b{10,100,1000}-w4-r{1,2,3}.json`.

### Attribution

**`echo` is database-bound.**
- Measured: database container CPU p50 rises from 42.2 % at one worker to 81.2 %, 142.4 % and
  287.8 % at two, four and eight (docker stats, 100 % is one core; 11 to 44 samples per cell).
- Measured: the mean worker CPU utilisation falls from 0.32 of a core at one worker to 0.15 at
  eight.
- Measured: sampled `Lock` and `LWLock` waits stay small, with a mean of at most 0.333 sessions
  per sample (at eight workers) and none at one.
- Measured: the `tasks` table sees 1.02 to 1.04 sequential scans per task. That is about one scan
  per claim, which matches the claim plan below (`Seq Scan on tasks`).
- Files: the echo files above.

**`wait` is handler-bound by construction.**
- Measured: database CPU p50 is 7.8 % at one worker and 19.5 % at eight.
- Files: `*-wait-400-b0-w{1,8}-r{1,2,3}.json`.

**`invoice` at batch 100 is low on the worker side, and its database CPU is barely sampled.**
- Measured: the mean worker utilisation is 0.47 to 0.74 of a core at 10,000 invoices, and no
  `Lock` or `LWLock` wait was sampled.
- Measured: these jobs last about 1 to 3 s, so docker stats took only one or two samples per cell
  (`resources.database.samples`). The database CPU p50 values, 5.3 % to 76.7 %, rest on those
  samples and are not used for attribution here.
- Measured: service time p50 rises from 0.016 s at one worker to 0.043 s at eight, and the claim
  gap p50 from 0.006 s to 0.016 s.
- Measured: the `tasks` table sees 1.47 sequential scans per task at one worker and 4.18 at
  eight. Derived: more than one scan per task means claims that found no task scanned the table
  too.
- Hypothesis, not tested here: eight workers, the harness and the Docker VM share the same eight
  cores, and a 100-task job gives eight workers a short tail.

### Claim cost against queue depth

Claim latency grows roughly in proportion to the number of queued rows. Every depth and variant
scans `tasks` sequentially, then sorts, then locks the row (`LockRows`). The `ready` and
`waiting` variants join `jobs` with a nested loop; the `unsupported` variant uses a hash join.

| Variant | Claim latency p50 (measured) |
| --- | --- |
| All tasks eligible | 1.875 ms at 1,000 tasks; 6.403 ms at 10,000; 28.497 ms at 50,000; 54.677 ms at 100,000 |
| Half waiting on a later `available_at` | 32.218 ms at 100,000 |
| Half of a kind the claimant does not run | 34.742 ms at 100,000 |

The two half-eligible variants cost less because fewer rows are sorted, but every row is still
scanned. Every variant was measured on a table of the same size at each depth: 17, 164, 820 and
1,640 pages at 1,000 to 100,000 tasks (`heap_pages`). EXPLAIN execution time p50 tracks the
latency, at 58.881 ms for 100,000 eligible tasks.

File: `claims/20261109T011052Z-c410ac6-claims.json`.

### Write amplification

| Workload | Rows updated per task | Rows inserted per task | Commits per task (estimate) |
| --- | --- | --- | --- |
| `echo` | 3.00 to 3.01 | 2.00 | 4.01 |
| `invoice`, batch 100, 10,000 invoices | 3.00 | 17.35 | 13.35 to 14.03 |

- **Rows updated and inserted** are measured, over the whole database (`database_stats.database`).
  Derived: the 15.35 extra inserts per invoice task compared with `echo` come from the usage
  ledger, which only the `invoice` profile writes.
- **Commits per task** is the estimate described above. On the 1,000-invoice cells, a job of 10
  tasks, it ranges from 5.50 to 16.10 across repetitions. Derived: there, one second of idle
  claims at the measured idle claim rate (medians of 17.4 to 139.8 commits per second) is up to about 14
  commits per task, as large as the value itself, so those cells' estimates are not used.
  Derived: under the rule the harness now applies (`metrics.job_commits`: a figure is kept only
  when the estimate is at least twice its uncertainty bound), 3 of the 12 10,000-invoice cells
  at batch 100 would record their commits as not measured: every eight-worker cell
  (`20261109T005308Z`, `20261109T005341Z` and `20261109T005416Z`), whose estimates of 1,314 to
  1,382 commits fall below twice their bounds of 792 to 808. Their stored values are unchanged.
- **Dead tuples:** the growth of `n_dead_tup` over an echo cell, summed over the job tables, is
  between 5,604 and 12,580 (medians by worker count). Over a 10,000-invoice cell at batch 100 it
  is 119 to 123.

Files: the echo and invoice files above (`database_stats`, `idle_claim_rate`).

### Failure drills

Every drill passed every gate check. Each ran on 2,000 invoices at batch 100 with four workers.

**D1, workers killed.**
- Measured: two workers were killed (exit -9), and the harness started two more.
- Measured: a killed attempt's next attempt started 1.946 s (p50) after its lease ended, and the
  revocation came 1.598 s (p50) after it.
- File: `drills/20261109T011220Z-c410ac6-invoice-2000-b100-w4-r1.json`.

**D2, a worker frozen past its lease.**
- Measured: the worker was frozen for 12.0 s and thawed by the drill's own step
  (`thawed_by: drill`).
- Measured: its attempt was revoked as `lease_expired` 1.895 s after its lease ended, and the
  worker exited 4 (STALLED) without recording a stale completion.
- File: `drills/20261109T011234Z-c410ac6-invoice-2000-b100-w4-r1.json`.

**D3a, a 5 s connection outage.**
- Measured: the next completion came 1.078 s after the outage ended.
- File: `drills/20261109T011247Z-c410ac6-invoice-2000-b100-w4-r1.json`.

**D3b, a server restart.**
- Measured: the restart is proven. The server's start time moved from 00:49:07Z to 01:12:53Z.
- Measured: the harness reconnected 0.510 s after the restart began, and the next completion
  came 0.607 s after it.
- Measured: every worker exited 0.
- File: `drills/20261109T011255Z-c410ac6-invoice-2000-b100-w4-r1.json`.

**D4, faults in the provider double.**
- Measured: the payload job failed only its poison task (`poison-0`), once and as permanent.
- Measured: in the retry job, the always-failing batch (`batch-01`) failed after 3 attempts and
  the fail-once batch (`batch-02`) succeeded on its second. Each batch's last start came after
  its `available_at`.
- Files: `drills/20261109T011249Z-c410ac6-invoice-2000-b100-w4-r1.json` and
  `drills/20261109T011251Z-c410ac6-invoice-2000-b100-w4-r1.json`.

**D5, a staged job's workers killed (R7).** A `supplier_totals` job of 2,000 items in parts of
50, `fan_in` 4: 40 parts and 10 + 3 + 1 combine tasks, on four workers. The killed run's workers
waited 0.1 s per item and per input, so each kill found a running attempt. The uninterrupted run
did not wait.
- Measured: one worker was killed during a part (`batch-24`, stage 0), and one during a combine
  step (`combine-01-5`, stage 1). Victims were chosen with seed 20261216.
- Measured: both attempts were revoked as `lease_expired`, and their next attempts started 11.4 s
  (p50) after the kill, against a 10 s lease.
- Measured: every stage's `finished` and `succeeded` equal its task count; stage 0 was never
  marked released, and every stage above it was. No task was lost.
- Measured: the answer, 116,812 bytes of `result::text`, equals the uninterrupted run's byte for
  byte. It also equals the Python oracle's.
- Files: `drills/20261216T150641Z-5742f76-supplier_totals-2000-b50-w4-r1.json` (uninterrupted)
  and `drills/20261216T150751Z-5742f76-supplier_totals-2000-b50-w4-r1.json` (killed).
- The integration lane runs the same drill at 240 items on two workers
  (`tests/integration/test_bench_drill_live_pg.py`).

### Drill d6: a kill during a climb

**D6, a worker killed between a rung-1 intent and its result (P2c-6, DEC-095).** An invoice job
with a version 2 policy (ladder `[route-a, route-b]`, `escalate_on: [reply_unusable]`) in which
the provider double cuts off a marked share of rung-0 replies, so those items climb. Exactly one
rung-1 call per job is held until the drill has killed its worker (SIGKILL) and reaped it.
- Checked, beyond d1's: the victim attempt has exactly one unresolved intent, at rung 1,
  escalated from its item's rung-0 call on `reply_unusable` (`victim_one_unresolved_rung1`); it
  held the hold; recovery closes it as `incomplete`, read as `lower_bound`
  (`victim_lower_bound`); the task's next attempt records the item's rung-0 call and then its
  rung-1 call, both answered, and the task succeeds (`retry_rereads`); no task is lost and no
  call is duplicated; every route stays within its stored cap (`routes_within_bound`); and the
  usage report counts each climb once, the victim's retry included (`report_counts_climbs`).
- Measured, on `50a0107` with 300 invoices at batch 50 on two workers: one worker was killed
  (exit -9) while its attempt held one unresolved rung-1 call, with 2 ledger rows at the kill.
  Its attempt was revoked as `lease_expired` 0.011 s after its lease ended, and closed by
  recovery as `lower_bound`. The next attempt started 10.45 s after the kill, against a 10 s
  lease, and 0.48 s after the lease ended.
- Measured: no task was lost and no call was duplicated; the attempt that did not succeed had
  made 2 calls, repeated after recovery. The report counted 3 `reply_unusable` climbs, one for
  each of the 2 marked items and one more for the victim's retry, which climbs again. All 22
  gate checks passed.
- File: `drills/20261219T223128Z-50a0107-invoice-300-b50-w2-r1.json`
  ([record](../benchmarks/results/drills/20261219T223128Z-50a0107-invoice-300-b50-w2-r1.json)).
  Command: `uv run python -m benchmarks.drills d6 --invoices 300 --batch 50 --workers 2
  --stop-after 300`. The integration lane runs the same drill
  (`test_d6_kills_between_the_rung1_intent_and_its_result_and_loses_nothing`).

### The claim index: with and without

The baseline is `457eef3`; the other side is `eac0c04`, which adds migration 0006
(`tasks_claim_order ON tasks (created_at, id) WHERE state = 'queued'`) and writes the claim's
state as a literal. Same session, same server; figures are measured unless labelled.

**Claim cost.** Every variant at every depth now plans an index scan on `tasks`
(`Limit > LockRows > Nested Loop > Index Scan on tasks > Materialize > Seq Scan on jobs`).
Without the index each one plans `Seq Scan on tasks` and a sort.

| Variant | Depth | Latency p50 without (ms) | Latency p50 with (ms) |
| --- | --- | --- | --- |
| All tasks eligible | 1,000 | 1.994 | 1.200 |
| All tasks eligible | 10,000 | 6.652 | 1.157 |
| All tasks eligible | 50,000 | 29.286 | 1.307 |
| All tasks eligible | 100,000 | 57.353 | 1.361 |
| Half waiting on a later `available_at` | 100,000 | 34.804 | 10.420 |
| Half of a kind the claimant does not run | 100,000 | 37.664 | 14.199 |

- With every task eligible, a claim no longer depends on the depth: 1.157 to 1.361 ms from
  1,000 to 100,000 queued tasks.
- The two half-eligible variants still grow with depth, to 10.420 and 14.199 ms at 100,000.
  The ineligible rows come first in queue order, and the index scan steps over them.
- Files: `claims/20261109T080554Z-457eef3-claims.json` (without) and
  `claims/20261109T080719Z-eac0c04-claims.json` (with).

**Write cost: the `echo` ladder (10,000 tasks).** The index is maintained on every submission and
every state change of a queued task. Medians of three repetitions:

| Workers | Makespan without (s) | Makespan with (s) | Submission without (s) | Submission with (s) | Database CPU p50 without | Database CPU p50 with |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 85.879 | 49.568 | 0.659 | 0.619 | 44.53 % | 21.14 % |
| 2 | 44.834 | 40.720 | 0.671 | 0.593 | 85.27 % | 108.38 % |
| 4 | 29.266 | 32.416 | 0.740 | 0.604 | 143.32 % | 179.71 % |
| 8 | 23.545 | 25.400 | 0.705 | 0.623 | 298.87 % | 375.48 % |

- **Submission** (`timing.submission.seconds`) is not slower with the index: 0.593 to 0.623 s,
  against 0.659 to 0.740 s without it.
- **Makespan.** It is faster with the index at one and two workers. Derived: −42.3 % and −9.2 %.
  At four and eight workers it is slower. Derived: +10.8 % and +7.9 %.
  - At one worker the repetitions spread widely with the index: 33.651 to 51.209 s.
  - Every cell is `complete` with an exact result.
- **Database load.**
  - Commits per task are unchanged at 4.0.
  - Sequential scans of `tasks` per task fall from about 1.03 (1.018 to 1.061) to at most
    0.016, and to none in five of the six four- and eight-worker cells. Derived:
    `database_stats.tables.tasks.seq_scan` ÷ 10,000 tasks.
  - Database CPU p50 is higher with the index at two to eight workers, as above.
  - The growth of `n_dead_tup` over a cell is larger: 18,703 to 30,000 with the index, 7,008 to
    12,578 without.
- **Hypothesis, not tested here.** Each claim leaves the claimed row's old index entry behind
  until vacuum. Busy workers' later claims step over those entries, which would cost most where
  many workers claim quickly. Tested since: see "Why the claim index slows four and eight
  workers" below.
- Files: `*-457eef3-echo-10000-b0-w{1,2,4,8}-r{1,2,3}.json` and
  `*-eac0c04-echo-10000-b0-w{1,2,4,8}-r{1,2,3}.json`, under `resources.database` and
  `database_stats`.

### Why the claim index slows four and eight workers

**The question.** With the claim index, the `echo` ladder's makespan was 10.8 % longer at four
workers and 7.9 % at eight (derived, above). The hypothesis above blames the claimed rows' old
index entries, which later claims step over until vacuum removes them.

**The probe.** `python -m benchmarks.claims churn` claims a ready queue of 10,000 `echo` tasks
with 1, 4 or 8 concurrent clients. Each client calls the real `claim_next_attempt`, then
`complete_attempt`, until the queue is empty. Three conditions:
- `none`: the index dropped in the run's own schema;
- `index`: migration 0006 as it is, with default autovacuum;
- `index+vacuum`: as `index`, with `VACUUM tasks` after every 500 completed claims.

Each run records the index's own counters (`pg_stat_user_indexes`) and the table's. Three
repetitions, interleaved, on commit `738cbc7` and one fresh server.

**What the probe leaves out.** Its clients are threads in one Python process, not worker
processes. They do no idle polling between tasks (in the ladder, idle polls also scan the index)
and run no heartbeats, sweeps or poll interval. So a result here is about the claim path under
concurrent claiming, not about the ladder's makespan as a whole.

**Verdict rule, fixed before the run.** The precondition comes first: with `index`, elapsed time
and claim p50 at 4 and 8 clients must exceed `none`, with ranges not overlapping. If they do not,
the slowdown is **not reproduced by the probe**. Only then would entries read per claim and the
effect of `index+vacuum` decide between supported, refuted and inconclusive.

**Result.** Medians of three runs, with the minimum and maximum in brackets. Entries read per
claim and heap fetches per claim are derived: the counter's growth over the run divided by its
10,000 claims.

| Clients | Condition | Elapsed s | Claim p50 ms | Index entries read per claim | Heap fetches per claim |
| --- | --- | --- | --- | --- | --- |
| 1 | `none` | 74.277 [73.550, 78.455] | 4.672 [4.617, 4.733] | — | — |
| 1 | `index` | 32.649 [30.679, 32.776] | 1.209 [1.183, 1.293] | 2.005 [2.000, 2.006] | 1.000 [1.000, 1.000] |
| 1 | `index+vacuum` | 35.423 [28.412, 41.895] | 1.323 [1.144, 1.437] | 2.000 [2.000, 2.000] | 1.000 [1.000, 1.000] |
| 4 | `none` | 27.464 [26.504, 31.066] | 6.083 [6.040, 6.670] | — | — |
| 4 | `index` | 18.783 [16.595, 18.864] | 2.976 [2.940, 3.246] | 3.048 [2.978, 3.166] | 1.743 [1.739, 1.777] |
| 4 | `index+vacuum` | 21.608 [16.447, 22.433] | 3.311 [2.963, 3.667] | 3.113 [3.109, 3.333] | 1.764 [1.753, 1.853] |
| 8 | `none` | 19.952 [17.042, 22.006] | 8.804 [7.522, 8.865] | — | — |
| 8 | `index` | 16.324 [11.865, 17.698] | 4.772 [4.184, 4.990] | 4.739 [4.721, 4.816] | 2.829 [2.775, 2.839] |
| 8 | `index+vacuum` | 12.103 [11.373, 17.971] | 4.120 [4.113, 5.272] | 4.694 [4.661, 4.984] | 2.748 [2.740, 2.880] |

**Verdict: not reproduced by the probe.**
- The precondition fails. With the index, the medians of elapsed time and claim p50 are lower
  than without it at 4 and at 8 clients, not higher: elapsed 18.783 s against 27.464 s and 16.324 s
  against 19.952 s, and p50 2.976 ms against 6.083 ms and 4.772 ms against 8.804 ms.
- The ranges do not overlap for both p50s or for elapsed time at four clients. At eight clients
  the elapsed ranges overlap (11.865 to 17.698 s with the index, 17.042 to 22.006 s without), so
  there the probe shows no slowdown either way.
- So on the claim path alone, under concurrent claiming, the index is faster. The ladder's
  slowdown at four and eight workers must come from what the probe leaves out: worker processes,
  idle polling, heartbeats, sweeps or the poll interval.

**Also measured, not part of the verdict:**
- Index entries read per claim rise with concurrency, from 2.005 at one client to 3.048 at four
  and 4.739 at eight. Heap fetches per claim rise with them.
- A `VACUUM` every 500 claims leaves both where they are (3.113 and 4.694). The extra entries are
  therefore not old entries waiting for vacuum.
- Hypothesis, not tested here: they are the entries of rows other clients have just locked or
  claimed, which `FOR UPDATE SKIP LOCKED` visits and skips.
- With the index, none of the table's updates was HOT (`n_tup_hot_upd` 0 in every `index` and
  `index+vacuum` run), against 18,288 to 18,514 per run without it. `state` is in the index's
  predicate, so every claim and completion writes a new version that is not HOT.
- Hypothesis, not tested here: those updates, and the idle polls the probe does not make, may
  carry the ladder's slowdown. A test would need index counters in the ladder's own records
  (`benchmarks/metrics.py`).

File: `claim-churn/20261110T160432Z-738cbc7-churn.json`. The server ran default autovacuum
(`autovacuum_naptime` 60 s, scale factor 0.2, threshold 50), as recorded in the file.

### Observed limits

**The claim scan (at `c410ac6`, before the claim index).** Every claim scans the whole `tasks`
table, so claim cost grows with the number of queued rows. Migration 0006 adds the index that
DEC-069 decided on. Its effect is under [The claim index: with and without](#the-claim-index-with-and-without).
- Measured: 6.403 ms at 10,000 tasks and 54.677 ms at 100,000.
- Measured: in the `echo` ladder, that scan runs about once per task while database CPU rises
  with workers.
- Derived: claim latency at a depth of 10,000 is about as large as echo's whole per-task
  overhead at one worker, 0.006 s.
- This is what DEC-069 decides on.
- Files: `claims/20261109T011052Z-c410ac6-claims.json` and the echo files above.

**Engine cost per task.**
- Derived: at batch 10, the engine's per-task overhead is larger than the work (see Engine
  overhead per task).
- Files: the batch files above.

**Scaling at batch 100 on this machine.**
- Derived: an efficiency of 0.32 at eight workers.
- Measured: no lock waits were sampled, and per-task service time rises with the number of
  workers.
- Files: the invoice scale files above.

### 50,000 invoices

Demonstrated: the 50,000-invoice cell at eight workers is `complete`, and every gate check passed.
- Measured: makespan 4.867 s, or 10,273.1 items/s.
- The rung ran because its gate passed: every 10,000-invoice scale cell of this commit was
  complete. Eight workers had the highest median throughput at 10,000 invoices.
- File: `20261109T011321Z-c410ac6-invoice-50000-b100-w8-r1.json`.

### Staged jobs: what the figures show

Measured on `5742f76` (see the method above), on four workers with the benchmark worker settings
(`db_operation_timeout` 1 s, `lock_timeout` 0.5 s). File:
`staged/20261216T150620Z-5742f76-staged-figures.json`.

**Throughput against stage width (R12).** Each part is one item, and the plain job is a
`diagnostic.echo` job with the same task count and the same payloads, run by four
`--kind diagnostic.echo` workers. The figures are stage 0's completions per second (the parts, or
the plain tasks), with no slow motion.
- Measured: at 10,000 parts, 185.7 completions/s staged against 257.5 plain (72 %); at 1,000,
  274.0 against 337.7 (81 %); at 100, 298.4 against 334.0 (89 %).
- Measured: the median attempt time (`finished_at - started_at`, the handler and the completion
  write) rose from 3.8 to 4.7 ms at 10,000 parts.
- Measured: no completion was retried after `lock_timeout` (55P03) in any run, at any width. The
  stage's counter row did not make a worker wait 0.5 s.
- Not separated: the handlers differ. `echo` returns its payload, and a part computes its
  supplier's totals and a smaller result. A staged success also pays one extra read (the result's
  size, DEC-083) besides the counter update, so the gap is the barrier and that read together, not
  the counter alone.

**A snapshot held open across stage 0 (N2).** A second connection held a REPEATABLE READ
snapshot from before the first worker started until stage 0 had finished, up to 58 s.
- Measured: 175.3 completions/s at 10,000 parts, against 185.7 without it; 276.9 against 274.0 at
  1,000. Both are inside the runs' spread, and no completion was retried.
- So the counter's dead row versions did not slow a stage of 10,000 parts measurably here. That
  covers this machine and this duration, not a snapshot held for hours.

**Release and cascade against stage width (R16).** Each in-process, through `complete_attempt`,
on a plan from `plan_staged_job` with `fan_in` 2 (the widest stage 0 for each width), 5 times.
- Measured: releasing 1,000 tasks took 52.7 ms (max 56.3); cascading over the plan above
  (2,001 tasks) took 75.6 ms (max 89.6). At width 500: 20.1 and 43.7 ms; at 100: 8.0 and 17.1 ms.
- That is about 11 times inside the 1 s `db_operation_timeout` used here, on a loaded machine.
  DEC-080's idle figures were 19 and 43 ms.

**Finding a stage's blocked tasks (N8).** The release's own statement, on a submitted job.
- Measured: 2.44 ms to find 1,000 blocked tasks in a job of 11,111, and 0.46 ms for 100 in a job
  of 1,111. The plan is a bitmap scan of `tasks_job_task_key_unique`, reading 1,363 buffers.
- It is a small part of the release it serves, so no partial index on `(job_id, stage)` is
  proposed.

**Loading a combine task's inputs.** One `read_combine_inputs` statement for 10 inputs.
- Measured: 10 MiB of inputs in 128.9 ms (max 144.7); 2.5 MiB in 35.5 ms; 160 KiB in 5.7 ms.
- The time grows with the bytes, and 10 MiB stays far inside a `db_operation_timeout` of
  seconds. Larger inputs were not measured.

**Plain jobs after the stage guard (N4).** Since migration 0007, a plain task's state update also
evaluates the guard's `WHEN` clause. The `overhead` ladder (10,000 `echo` tasks; 1, 2, 4 and 8
workers; three repetitions) ran in the same session on `46f5bc7`, the head just before 0007, and then
on `5742f76`. Items/s (makespan), median [min, max]:

| Workers | `46f5bc7` (before 0007) | `5742f76` (with the guard) | Change of the median |
| --- | --- | --- | --- |
| 1 | 130.8 [126.0, 179.3] | 123.8 [94.9, 196.9] | −5 % |
| 2 | 218.5 [195.4, 237.0] | 207.2 [177.6, 257.7] | −5 % |
| 4 | 251.6 [142.3, 272.8] | 231.9 [217.7, 319.3] | −8 % |
| 8 | 215.1 [188.6, 244.4] | 241.8 [231.3, 431.3] | +12 % |

- Measured: the changes go both ways, from −8 % to +12 %, and each median lies inside the other
  commit's range. The guard's cost for plain jobs is smaller than what this session can resolve.
- The machine was shared: the 1-minute load was 3.5 to 16 while these ran. Both commits ran
  slower than the idle November runs (for example, 335.4 items/s at four workers on `c410ac6`), so
  only the two December commits compare with each other.

**What the figures decide** (DEC-084): `MAX_STAGE_WIDTH` stays 1,000; no partial index for N8; no
chunked outputs at these sizes.

### Shared job data: the load and the bound

Measured on `e9c1ec5` by `benchmarks/shared_load.py` (P1b-6), file `shared_load/shared_load.json`, before anything
submits shared data (PLAN-P1b S4). A worker whose kind accepts shared data reads a job's text once, in one supervisor
statement (`read_shared_text`) under the operation guard. A read slower than `db_operation_timeout` ends the worker
(exit 4), and since a failed load caches nothing, every worker that claims the job ends the same way.

**Method.**
- **The data:** each size was stored through `submit_job` at exactly its size as the schema measures it
  (`size_bytes`, the `jsonb` text). It is seeded pseudo-random strings shaped like a reference table, which TOAST
  compresses only to about 56% at 1 MiB (587,812 bytes on disk). A repetitive object would compress further and read
  faster.
- **The timings:** client-timed (`time.perf_counter`) on an autocommit connection, 30 timed runs after 3 discarded
  warm-ups. The cold reads are one each after 3 restarts of a dedicated `postgres:16.15` container (the pinned
  digest), which empties `shared_buffers` but not the operating system's page cache.
- **Where:** the same Apple M3 (8 cores, 8 GiB), with Docker's VM at 8 CPUs and 3.8 GiB, `shared_buffers` 128 MB.
  The 1-minute load was 3.15 to 4.82 during the run, so no size was noisy (above 8).

| Shared data | Stored on disk | Guarded read p50 (ms) | p99 | Cold reads (ms) | Miss p99 (ms) | Hit p50 (ms) | p99 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 KiB | 1,194 B | 0.36 | 1.80 | 7.85, 6.08, 6.39 | 0.89 | 0.01 | 0.01 |
| 64 KiB | 36,799 B | 1.75 | 7.93 | 6.03, 10.91, 7.11 | 5.32 | 0.62 | 3.12 |
| 256 KiB | 147,004 B | 2.43 | 16.26 | 9.41, 7.93, 8.39 | 25.41 | 1.29 | 1.40 |
| 1 MiB | 587,812 B | 10.20 | 19.46 | 47.19, 26.49, 40.39 | 67.27 | 5.42 | 5.89 |

*Guarded read* is the statement under the guard. *Miss* is a claim's cache miss: the read, `SharedCache.put`, which
checks the text with a parse, and `get`, the attempt's own parse. *Hit* is `get` alone, the parse every attempt pays.

**The bound: 1 MiB fits.**
- Measured: the worst guarded read at 1 MiB was 47.19 ms, a cold read. The warm p99 was 19.46 ms.
- Derived (3 x worst): 141.57 ms, against the 2,000 ms `db_operation_timeout` the check uses. That is also the
  smallest `db_operation_timeout` that keeps a 3x margin here; usage.md's example worker uses 800 ms.
- So the 1 MiB bound (`MAX_SHARED_DATA_BYTES`) stands, measured on this machine, no longer provisional. A server
  under heavier load, or a slower disk than this one's page cache, would narrow the margin, which is why the margin
  is three times.

**Reported, not judged.**
- **The miss path at 1 MiB** runs before the lease check, outside the guard: p99 67.27 ms, against usage.md's example
  lease of 4,000 ms. It happens once per job per worker; a hit costs one parse, 5.42 ms at 1 MiB (p50).
- **A combine step's memory:** a child process held 10 inputs totalling 10 MiB (P1-7's largest measured input load,
  not a limit), plus 1 MiB of shared data and its parsed copies. Its peak RSS was 92.7 MiB, 32.2 MiB above the same
  process after it had imported and connected.

## Real-model benchmark

**Method.** One campaign, `20261117T014319Z-63ade1a`, ran on 17 November 2026 from 01:43 to 11:40 UTC on commit
`63ade1a` (DEC-072), on the same Apple M3 Mac with 8 cores and PostgreSQL in Docker. The model was Claude Haiku 5.5
(`anthropic/claude-haiku-5.5`), called through OpenRouter at temperature 0 with a 1,024-token reply limit. In the
`extract` workload the model read each synthetic invoice and returned its fields as JSON. Each reply was parsed strictly
and checked against the generator's known-correct fields. 2% of the invoices were built with a missing field and 2%
with a wrong total, so the expected status of those is `needs_review` and `rejected`. A few `invoice` cells ran the
rules-first mix, where the model is asked only about ambiguous amounts. The campaign's files are under
`benchmarks/results/campaigns/20261117T014319Z-63ade1a/`: one record per run, `campaign.json`, the campaign log and
`billing-check.json`.

**Runs.** 32 runs made 76,001 live model calls (`billing-check.json`, `totals.calls`):
- 22 `extract` runs and 1 crash drill, listed in [Real-provider runs](#real-provider-runs) above, except the three
  partial runs below;
- 4 rules-first `invoice` runs, also in that table;
- 6 runs of a plain script with no queue, no durability and no recovery, given the same 2,000 invoices: a sequential
  loop, and a thread pool at 1, 4, 8, 16 and 32 threads. These are `*-baseline-*.json`. The report does not render
  them, so their figures are here:

| Plain script | Invoices/s | Exactly right | Throttled calls |
| --- | --- | --- | --- |
| loop, 1 | 0.42 | 1,999 / 2,000 | 0 |
| threads, 1 | 0.43 | 2,000 / 2,000 | 0 |
| threads, 4 | 1.67 | 1,999 / 2,000 | 0 |
| threads, 8 | 3.37 | 1,999 / 2,000 | 0 |
| threads, 16 | 6.75 | 2,000 / 2,000 | 0 |
| threads, 32 | 14.20 | 1,627 / 2,000 | 605 |

**The three partial 1-worker runs.** The 1-worker scaling runs (`partial/*-extract-2000-b25-w1-r{1,2,3}.json`) are kept
in `partial/` and left out of the tables. Each ran into the campaign's 60-minute cell limit before its 2,000 invoices
were done, and the second one's only worker also stopped itself (exit 4) after 46 minutes. Their files were written
before the extraction block counted processed invoices (DEC-073). Their `per_1000_invoices`, `accuracy.overall` and
`retries` therefore divide by all 2,000 invoices or all tasks, and `retries` is negative (−22, −36 and −23), which the
report's checks refuse. The figures are unchanged in the files, and `campaign.json`, `campaign-log.jsonl` and
`billing-check.json` still name them at their paths from before the move to `partial/`. Derived per processed invoice from the same files (the
statuses' total, `waited_s` and `cost.total`):

| Run | Processed | Seconds per invoice | Exactly right | Cost per 1,000 processed | Call latency p50 |
| --- | --- | --- | --- | --- | --- |
| w1-r1 | 1,425 in 3,600 s | 2.53 | 1,425 / 1,425 | $0.3264 | 2,294 ms |
| w1-r2 | 1,075 in 2,760 s | 2.57 | 1,074 / 1,075 | $0.3281 | 2,304 ms |
| w1-r3 | 1,400 in 3,600 s | 2.57 | 1,400 / 1,400 | $0.3244 | 2,332 ms |

**What the runs show.** Each figure comes from the table above or a named file.
- **Scaling, 2,000 invoices in batches of 25:** median 1.58, 3.11 and 6.09 invoices/s at 4, 8 and 16 workers, and
  about 0.40/s at 1 worker (derived: 1,425 / 3,600 s and 1,400 / 3,600 s). Derived: documents / `timing.makespan_s`.
  Orqestra was 5–10% slower than the plain thread pool at the same count (1.67, 3.37, 6.75), which is its cost for
  durable, recoverable work.
- **Accuracy:** every completed run got 99.90–100% of its invoices exactly right, and 99.92–100% of fields
  (`accuracy.overall`). In every completed run, each deliberately broken invoice got its expected status: 40
  `field_missing` and 40 `rejected` per 2,000. The few misses were replies cut off at the 1,024-token limit
  (`reply_incomplete`) and single misread fields.
- **The large run:** 30,150 invoices at 16 workers in 5,312.6 s (88.5 min), 30,141 exactly right (99.97%), field
  accuracy 99.98%, 30,143 with the expected status, and no invoice lost. 5 of the 16 workers stopped themselves (exit 4); their batches were run again
  by the others, which cost 51 extra calls. The cell is `failed_correctness` only because of those exits.
- **The crash drill was not a valid crash test.** The d1 drill at 32 workers
  (`20261117T065459Z-63ade1a-extract-2000-b25-w32-r1.json`) ran into the provider's throttling: 56 tasks failed after
  192 rate-limited calls, so the run failed on throttling, not on the kill. The large run above, in which 5 of 16
  workers stopped and no invoice was lost, served as the crash test instead.
- **Where the time goes:** the provider's share of handler time was 86–92% in every Orqestra `extract` run. With the
  model asked only about ambiguous amounts (100 calls per 2,000 invoices), the rules-first mix ran 2,000 invoices in
  about 13 s (about 153/s) and 10,000 in 65 s at 8 workers.
- **Cost:** $0.32–0.33 per 1,000 invoices in every completed run, and $9.80 for the large run. Output tokens were 81%
  of the cost.
- **Billing:** the provider reported $23.7464 for the campaign's window. Orqestra's own token count gives $23.7299, so
  they differ by $0.0164 (0.07%) (`billing-check.json`; the provider's figure is provider-reported, read from its
  dashboard).

**What it found, and what was fixed.**
- **At 32 workers the provider throttled** (HTTP 429) for tens of seconds, and about two thirds of the invoices
  failed. Each task had 3 attempts with at most about 1.5 s of backoff, and one refused call failed its whole batch,
  whose retry called the model again for invoices already answered. Fixed in DEC-073: a refused call is retried for
  its own invoice inside the attempt, calls can be paced across workers, and live cells get a longer retry budget.
- **Workers stopped themselves (exit 4)** when one database call outlived the benchmark's 1-second bound, without
  logging why. Fixed: roomier bounds for live cells, the reason line always written, dead workers replaced, and an
  idle worker now waits out a slow database (DEC-074).
- **Re-check after the fixes** (`benchmarks/results/campaigns/recheck-98f6b7c/`), at 32 workers on 2,000 invoices:
  - unpaced, all 2,000 invoices finished, 2,000 exactly right, at 7.57 invoices/s, with all 204 throttled calls
    absorbed;
  - paced at 10 calls/s, also 2,000 of 2,000, at 2.84 invoices/s: during a long database pause 60 worker processes
    stopped themselves (exit 4), and the cell finished on fewer workers.

<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->
