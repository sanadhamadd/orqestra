# Known limitations


- `orqestra worker run` is a command, not a service: nothing restarts, supervises or
  deploys it, and it can run only the built-in diagnostic handlers. A task whose worker dies is
  recovered only while some worker is running: any live worker sweeps, idle or busy.
  There is no guaranteed recovery delay: it depends on live workers, their sweep
  interval and batch limit, and the backlog of expired attempts. It is never shorter than
  the attempt's current lease: an attempt becomes revocable only when that lease ends
  (normally a full lease after its last renewal, sooner after a cancellation request's
  grace, DEC-040), and only a live worker's sweep revokes it. `orqestra fleet status` reports
  the lag (`recovery_lag_seconds`, and the `recovery_lagging` finding past 5 minutes,
  [docs/observability.md](observability.md)); nothing restarts a worker.
- Revoking an attempt ends its database ownership only, and does not cancel or un-bill an
  external provider call already made. Calls recorded in the usage ledger stay attributed to the
  revoked attempt through its `attempt_id`. Recovery closes an attempt's usage capture only
  for kinds given a tier in `usage_capture`; an unmapped kind with no recorded calls reads
  `not_captured`, never "zero", and an unrecorded call is not known to the ledger. A
  worker passes a closure and a tier map only for the kinds of its `UsageSink` (DEC-059).
- The OpenRouter adapter is wired only into the benchmark worker, behind an opt-in, and
  never into `orqestra worker run` (DEC-071). Its own limits are
  listed in [OpenRouter adapter](usage.md#openrouter-adapter-benchmark-opt-in-only).
- Invoice verification has no live provider and no packaged worker: `orqestra worker run`
  builds its worker without a `UsageSink`. Only unpackaged workers wire the ledger: the
  benchmark workers (`benchmarks/worker.py`, `benchmarks/faults.py`) register invoice
  verification behind a `UsageSink` at tier T3, and the process tests' worker
  (`tests/integration/worker_process.py`) does so for its `metered` test kind. With
  `InMemoryCallRecorder` calls stay in memory. The worker's `UsageSink` is durable, but nothing checks that a sink kind's
  handlers record every call through it (the T3 contract), or that every worker of a fleet
  uses the same tier map. The ledger, and so the usage report, holds only what is
  recorded through `orqestra.persistence.provider_usage`. The stored `routing` shows only
  which route was chosen. A provider error
  repeats the whole batch on retry, so billable calls could repeat (each attempt keeps
  its own cap); deterministic request ids would let a real adapter deduplicate them, and
  no exactly-once claim is made.
- A provider call can be left unresolved: an intent with no result. This happens when
  the provider raises something that is not a provider error, returns something that is
  not a `ProviderResponse`, the process is interrupted, or the result is not written (the
  worker's sink writes none for a reported amount outside the ledger's range). With
  another recorder, a recorder failure is a handler failure: an unclassified error that
  is not retried; with the worker's sink, a ledger failure ends the process instead. The
  cap is checked against the worker's execution timeout only by
  `check_provider_call_budget`, which nothing calls for you (DEC-059).
- The invoice job summary is read in process or with `orqestra job summary` (DEC-066), one
  job per call; no API exposes it. Its snapshot read grows with the number of tasks and the
  size of their stored results, and holds back vacuum while it lasts; the cost of the
  ordering, the effect of the fetch size and the behaviour under concurrent completions
  are measured by tests that no default lane runs, and no threshold or batch-size limit is
  decided. Counts are per-task tallies, not a final job tally unless `complete`.
- The provider usage report is read in process or with `orqestra job usage` (DEC-066), one
  job per call; no API exposes it. Its read
  grows with the number of tasks, attempts and ledger rows; it is measured at 50,000
  invoices by a test that no default lane runs, and no threshold is decided. Closure tiers
  are not totalled, and tokens are summed only per route, by `orqestra job usage --by-route`.
- Every integration test and benchmark run uses one machine and one local PostgreSQL server
  (in Docker for the Compose setup and in CI), reached over a Unix socket or the loopback
  network: the integration suite refuses any
  other target (`check_test_target` in `tests/integration/postgres.py`), and so does the
  benchmark database guard (`benchmarks/database.py`). There is no multi-host result.
- `orqestra worker run` runs the diagnostic handlers only (`KINDS` in
  `src/orqestra/worker/builtin.py`), so the shipped command never runs the invoice handler,
  and no invoice result says anything about it.
- The offline provider double for benchmarks, `SeparatorReader` (`benchmarks/provider.py`),
  answers at once and makes no network call, so nothing here measures a real provider's
  latency, cost or reliability.
- The demonstration's timings (`python -m benchmarks.demo`) describe one machine and one
  run; they are printed and recorded, never checked, and never enter the performance
  tables.
- There is no purchase-order matching: the invoice rules check each invoice on its own
  (`src/orqestra/workloads/invoice/verify.py`).
- Usage is totalled per exact unit that a provider reports, such as `tokens`, with no
  price, currency or money figure (DEC-062).
- The call budget check (`--max-provider-calls-per-attempt`, DEC-065) assumes that every
  worker of the job used that cap; for a job without a routing policy the cap is not
  stored, so nothing confirms it.
- **The escalation ladder** ([usage](usage.md#escalation-ladder-version-2-policies), DEC-095). Its limits:
  - **Only two handlers climb.** The invoice verification handler and the benchmark extraction handler read the
    ladder. A custom handler that makes provider calls must read `context.routing_policy.ladder` or refuse a
    version 2 policy; otherwise it reads at rung 0 only and the ladder is silently ignored.
  - **The benchmark worker cannot run a ladder.** `benchmarks/worker.py` refuses every policy job at claim in its
    extract workload and passes no `extractors`, so a ladder runs only in a handler a test or drill builds.
  - **The by-rung report covers verification jobs only.** `orqestra job usage --by-route`
    (`report_job_route_usage`) reads `invoice_verification` jobs, so an extraction job's rungs and climbs are not
    reported there.
  - **A stored policy that no longer reads back fails the report, with the wrong reason.** If a job's stored policy
    does not parse, or does not match its stored hash, `orqestra job usage --by-route` exits 1 rather than report
    the job as if it had no ladder, but its refusal says `job JOB_ID has no tasks`. `orqestra job routing JOB_ID`
    names the real cause, and `orqestra job usage` without `--by-route` still reports the job.
  - **No failover, and a short cap is review.** Transient failures never move an item to another route (DEC-055),
    and a rung whose worst case its route or the attempt cannot pay sends the item to review
    (`provider_call_cap_reached`).
  - **Output limits are not judged.** A cut-off reply climbs like any unusable one, even when the next route has
    the same output limit.
  - **The replay measures only what the recordings hold.** The rung-1 recording holds 18 of the replay's 100
    documents. The measured policies climb only within those 18: `python -m benchmarks.routing_eval` prints 0 not
    measurable, with 8 climbs when `field_missing` and `rule_failed` are opted in. A climb by any of the other 82
    is counted not measurable and never costed as zero; measuring those needs the paid recordings (owner question
    A5, not funded).
- **Routing policy, caps and reporting** ([usage](usage.md#routing-policy-caps-and-reporting),
  DEC-085 to DEC-090) changes no routing decision: the cheapest eligible route is still
  chosen, and a route whose cap is used up sends the invoice to review, never to another
  route. Its limits:
  - **Who serves a policy job.** Only a worker built with a `UsageSink` and a timeout per
    route (`Worker(..., usage=, route_timeouts=)`) serves one; today that is the benchmark
    and test workers. `orqestra worker run` builds no `UsageSink`, so it ignores a stored
    policy and runs only the diagnostic handlers, which make no provider call. A worker with
    a sink but no timeout for a route the policy names refuses the task
    (`route_unavailable`). A policy on a kind outside the worker's sink is stored and
    ignored, because that handler makes no provider call.
  - **The fleet check is at submission only, against a file.** Only `orqestra job submit`
    checks a policy against a fleet; a library caller of `submit_job` gets the policy's own
    validation and nothing else. It checks the `--routes` file, your statement of the fleet,
    never the running workers. The claim-time check (DEC-090) is the only check against a
    real worker.
  - **The cap is stored, and enforced by every worker at this version.** A worker on code
    from before 0008, or one without a `UsageSink`, ignores the stored policy, and its own
    cap applies; one with a sink but no timeout for a named route refuses the task
    (`route_unavailable`). The budget check of `orqestra job usage` reads the stored caps
    (`"cap_source": "job"`), and says nothing about which workers ran.
  - **`retries_per_call` is declared, not enforced.** A handler that retries a call more
    often than the policy says makes the cap bind sooner, and its invoices go to review;
    the cap still holds.
  - **The per-route bounds overcount uncapped routes.** Each route without its own cap is
    counted at the full attempt cap, in the call bounds and in the worst-case call time.
    This is conservative: it can refuse a policy that would fit, never accept one that
    does not.
  - **A policy's `prompt_version` is checked against the worker's statement, not the
    prompt.** At claim, a worker refuses a route whose policy sets a `prompt_version` its
    `UsageSink` does not record for that route (`route_unavailable`, "the prompt version
    differs"). What is checked is the version the worker says it uses, the one the ledger
    records. Nothing checks that the handler's prompt really is that version, and the
    refusal names neither version.
  - **Token sums may be partial.** A provider reply without usable usage data records no
    token counts. A route's token sums leave those calls out, and `answered_without_tokens`
    beside them counts them (`tokens_partial`), so a partial sum is never a full one.
  - **Rolling out migration 0008** (the stored policy). Stop all application processes,
    workers and submitters both, apply it with `orqestra migrate`, then start only code that
    includes migration 0008. It never locks `tasks`, but it fails at once, changing
    nothing, while any session writes `jobs`, such as a submission in progress; run it
    again once that session ends. A submitter from before 0008 can't store a policy, and a
    worker from before 0008 ignores stored policies (above).
- **The worker's local fence is limited.**
  - It cannot stop a handler that holds the GIL in native code: the watchdog thread then
    cannot run either.
  - It cannot stop processes a handler started and detached.
  - It assumes the local and database clocks run at the same rate, with `fence_margin`
    absorbing small differences. A step forward in the database clock can end the real
    lease before the local fence.
  - It has been shown under the tested conditions only: a stalled proxy, refused
    connections, a cancellation request, and a lease ended by the database.
- **Worker runtime limits.**
  - **Cancellation notice:** a handler is told of a request only at a heartbeat. With a
    grace period shorter than the time to the next heartbeat, or during a database
    outage, it is fenced without notice. Handlers that hold the GIL cannot react, and
    nothing interrupts a handler that ignores the signal before the fence.
  - **Unresolved completions:** a completion whose answer was lost, and which cannot be
    reconciled before the attempt's deadline (for example, the database stays
    unreachable), ends the process; recovery or the committed completion then decides.
    The worker does not renew the lease while reconciling, so a long outage can let
    recovery revoke the attempt first, discarding a finished outcome.
  - **Lost claims:** a claim whose answer was lost, or whose task could not then be
    read, is never started and is recovered when its lease expires, using one attempt
    of its budget. The worker claims nothing else until that lease has certainly ended
    (a full `lease` after a lost answer). So a worker process runs at most one handler at
    a time and never holds two attempts whose leases are both valid; but the abandoned
    attempt can still read `running` in the database, beside the worker's next one, until
    recovery revokes it.
  - **Shutdown timing is conditional.** From a signal, the process ends within about
    `db_operation_timeout + shutdown_timeout`, plus exit time, only while the
    watchdog and main threads can run: a handler holding the GIL delays the signal
    handler and the watchdog alike. SIGKILL, and an orchestrator whose kill grace is
    shorter than this, end the process like a crash. Processes a handler started and
    detached survive. The worker's wake pipe (`select.poll`) and the signal helper are
    POSIX only.
  - **Shutdown costs budget when it abandons work.** An attempt left by exit 9, or a
    claim that never started, uses one attempt and is recovered only after its lease
    ends, by a live worker. Handlers are not told about shutdown.
- Partitioning (DEC-052) has no production batch size and no size limits: a whole job,
  however many batches, is still one submission transaction, and replaying it compares
  every task. The large-scale benchmark has run
  ([docs/performance.md](performance.md)); no bound is decided from it yet.
- There are no default or maximum lease values: callers choose them. Operational bounds
  and per-job-kind policies are not decided yet. `WorkerSettings` requires every timing
  value and has no defaults.
- `run_handler` cannot interrupt a handler; the worker is single-slot.
- Handler results are checked more strictly than `jsonb` requires: only exact built-in
  types are accepted (a `tuple`, a `str` enum or a `dict` subclass is refused rather than
  converted), and nesting deeper than about 1,000 levels is refused. Results and failure
  messages have no size limit yet.
- **Lock and idle-transaction bounds (DEC-050) are bounds, not a recovery-time promise.**
  - They protect worker supervisor sessions only. Other clients (a cancellation request
    in progress, a migration, a person in `psql`) can still hold task or attempt locks
    for as long as their sessions allow; workers then retry, and a worker whose heartbeat
    cannot get its lock for longer than its lease fences itself.
  - `idle_in_transaction_session_timeout` ends any supervisor session paused between two
    statements of a transaction for `db_operation_timeout`, whatever the cause. A
    supervisor that is running cannot pause that long inside its transaction without its
    operation guard ending the process first; a paused process (SIGSTOP, a suspended VM
    or container, a debugger) loses its session and its transaction rolls back.
  - Timing still depends on scheduling and the network: the settings relationships do not
    guarantee that a delay cannot outlast the watchdog's deadline.
- A heartbeat proves the worker is alive, not that its work progresses: a stuck handler
  keeps renewing its lease until the deadline, and only then is revoked. `orqestra fleet
  status` shows it only in aggregate: many attempts near their deadline (`deadline_pressure`)
  or revoked at it (`revocations_rising`), never one stuck attempt.
- A database outage longer than the lease makes every live attempt revocable once the
  database returns, and each revocation uses one attempt of its task's budget.
- A retry delay is the earliest time a requeued task may run, not a schedule: it runs
  when a live worker supporting its kind next polls after that time, and behind any
  backlog. A retried task keeps its original `created_at`, so once eligible it is claimed
  ahead of newer tasks. Each claim reads the queued tasks in order through the partial
  index of migration 0006 (DEC-069), so with every task eligible its cost no longer grows
  with the queue. It still steps over queued tasks that are waiting out a delay or are of a
  kind the worker does not run, so a long run of those ahead of the eligible ones costs more,
  and the index adds a measured write cost; both are in
  [docs/performance.md](performance.md#the-claim-index-with-and-without).
  `None` from `claim_next_attempt` or `revoke_next_expired` means only that nothing was
  claimed or revoked by that call.
- Retry policy consistency is not enforced: each process uses its own settings, and a
  worker configured differently schedules different delays for the tasks it requeues.
  There are no production retry values (DEC-034), no per-job-kind policy, and the delay
  does not depend on the error (for example, a rate limit's `Retry-After`). A database
  outage longer than the lease still revokes every live attempt when it returns; their
  retries are spread by the jitter only.
- There is no rate limiting or backpressure: nothing limits how fast workers claim tasks or
  call a provider, or slows submission under load. The OpenRouter adapter maps a provider's
  `429` to the transient `rate_limited` code (DEC-060), but no worker uses that adapter yet; a
  transient provider error fails the batch, which is retried after the ordinary retry delay,
  which ignores `Retry-After`.
- A task whose job kind no claimant supports stays `queued` indefinitely: nothing expires it.
  `orqestra fleet status` reports it as `kind_unclaimed` once eligible work has waited 15
  minutes with no claim and nothing running, but only when someone runs the command, and it
  cannot tell a kind no worker supports from a fleet with no worker running. A kind whose only
  worker is busy on a long attempt reads as `queue_aging`, not unclaimed. Each claim now also reads the job of the queued tasks it considers; the
  claim cost of an unsupported backlog, and the plan PostgreSQL chooses for it, are measured in
  [docs/performance.md](performance.md) ("Claim cost against queue depth", the
  `unsupported` variant).
- Fleet health (`orqestra fleet status`, `orqestra fleet metrics`) is one snapshot per run,
  and nothing runs it on a schedule. Workers are seen only through their attempts, so an idle
  worker is invisible and an empty fleet reads like a stopped one. Figures "in the window" are
  gauges, not counters, and no history is kept. The finding thresholds are fixed defaults with
  no flags. As an indication, a read took about half a second at 1,000,000 tasks on one machine
  ([benchmarks/results/fleet_read.md](../benchmarks/results/fleet_read.md)). Details are in
  [docs/observability.md](observability.md#what-it-cannot-see).
- The claim reads a job's kind without locking the job, which relies on kinds never
  changing. No code path updates a job's kind, but the database does not forbid it.
- Cancellation is cooperative and bounded by the grace period. A worker learns of a
  committed request only when a heartbeat reports it; it then tells its handler through
  the read-only cancellation signal (DEC-048). Notice is not guaranteed before the grace
  period ends, for example during a database outage or when the grace is shorter than the
  time to the next heartbeat. Nothing can forcibly interrupt a handler that ignores the
  signal: the worker is fenced at the end of the grace period, and the attempt is revoked
  only when a live worker's recovery sweep runs. There are no default or maximum grace
  values, and the heartbeat interval must be shorter than any grace used for a worker to
  hear in time. There is no job-level cancellation.
- A request resets a valid lease to one grace period, so if the worker is already dead,
  recovery waits for the grace period instead of the lease it had left; a grace longer
  than that lease delays recovery.
- Execution is at-least-once only where workers are running. Running workers claim the
  kinds they support and recover expired attempts, and generation fencing records only
  the current generation's result. A task makes no progress while no running worker
  supports its kind or no worker is running at all, so eventual completion is not
  guaranteed. Neither execution nor external effects are exactly-once: a handler may run
  again after recovery.
- Migration 0002 needs a quiescent database: stop workers and claimers, let running
  attempts finish, migrate, then deploy. It refuses while any task or attempt is running,
  and fails at once while another transaction holds any lock on `attempts`, or a lock on
  `tasks` stronger than a plain read's (a write, or `SELECT … FOR UPDATE` or `FOR SHARE`);
  a transaction that has only read `tasks` does not stop it. Code from before 0002 cannot
  run against the new schema: it cannot read revoked attempts, and its claims are
  rejected.
- Migration 0003 is additive and may run while attempts are running, but it fails at once
  while any session uses `attempts`. Code from before 0003 must not run once the new code
  can write `cancellation_grace_expired`: it cannot read that reason, and its heartbeats
  ignore cancellation. Stop all application processes, apply 0003, then start only
  code that includes migration 0003; draining first is preferable. The database does not enforce this order.
- Migration 0004 is additive and may run while attempts are running, but it fails at once
  while any session uses `tasks`. Code from before 0004 ignores `available_at` and would
  retry requeued tasks at once. Stop all application processes, apply 0004, then start
  only code that includes migration 0004, with one shared retry policy. `orqestra worker run` refuses to start
  against any other migration history, but a worker already running is not stopped, and
  direct callers of the lifecycle functions are not checked.
- Migration 0007 (staged jobs, DEC-078) fails at once while any session uses `tasks` or
  writes `jobs`, and
  scans `tasks` under its lock (0.23 s on 1,000,000 cached tasks on one machine, DEC-078),
  which is downtime. Stop all application processes, apply 0007, then start only code that
  includes it. A worker already running is not stopped. It still runs plain jobs normally,
  but the database refuses any terminal write it makes to a staged job's task (the guard):
  a direct cancellation raises, and its sweep logs `sweep_failed` and retries. Its sweep
  takes the oldest expired attempt first, so once a staged attempt has expired every retry
  lands on that same attempt, and that worker recovers nothing behind it until a current
  worker revokes it. The guard trusts the session variable `orqestra.stage_barrier`: it
  stops code that does not know the rule, not someone who sets the variable by hand.
- A staged job is still one submission transaction (DEC-079): every task row, the
  `staged_jobs` row and every `job_stages` row are written together, so the size of a plan
  is bounded by that one transaction, as a plain job's is.
- A stage is released, or the stages above it are cancelled, in the transaction that finishes
  its last task (the stage barrier, DEC-080). That transaction touches up to
  `MAX_STAGE_WIDTH` task rows per stage, and a cascade up to the whole plan above, inside the
  supervisor's `db_operation_timeout`. One too slow for that bound ends each busy worker that
  tries it (exit 4), so the job stalls at that stage. That's why `MAX_STAGE_WIDTH` exists.
  Each stage's counter is one hot row: completions of one stage serialise on it, and a wait
  for it past `lock_timeout` is retried whole (DEC-081). Finding a stage's blocked tasks reads
  its job's tasks, parts included.
- A cancellation from the CLI runs without the worker's session bounds, so no `lock_timeout`
  ends its wait for a stage's counter. If a frozen worker holds that row, the cancellation
  waits until PostgreSQL ends the frozen session (`idle_in_transaction_session_timeout`, the
  worker's `db_operation_timeout`).
- When a part fails, only the blocked stages above it are cancelled; the failed part's
  siblings still run (and may make provider calls), and the job reads `running` until they
  end. A cascaded task carries `cancel_requested_at` although no caller asked (DEC-082).
- `orqestra job result` prints a staged job's answer only once the whole job has succeeded;
  a failed staged job has no partial answer, and is submitted again under a new idempotency
  key. No test measures how fairly released stages share workers with newer jobs (N3).
- A job kind is either staged or plain across a whole fleet (DEC-083). A worker that
  registers it the other way runs the refusing handler: the task fails for good
  (`StageHandlerMissing`), so the job fails and its blocked stages are cancelled.
- A combine task's inputs are read in one statement before its handler starts, inside the
  supervisor's `db_operation_timeout`: up to `max_combine_input_bytes` of results. A read
  slower than that ends the worker (exit 4), and every worker that claims the task again,
  so the job stalls at that stage. A broken input (missing, not succeeded, or over the
  bound) is a defect: it ends each worker that claims the task (exit 7), up to
  `max_attempts` workers, before recovery fails the task and the stages above are cancelled.
- **Shared job data** ([usage](usage.md#shared-data), DEC-093). Its limits:
  - **The bound is 1 MiB, fixed in the schema.** A job's shared data is at most 1,048,576
    bytes as PostgreSQL renders the stored `jsonb`. A larger object needs a new migration;
    there is no chunking, and data that does not fit must be split across jobs or kept out of
    Orqestra.
  - **Rolling out migration 0009 (S3).** A worker from before 0009 does not know the table: it
    would run a handler without the job's shared data, for any kind it registers. A current
    `orqestra worker run` refuses to start on an older schema, but a worker already running is
    not stopped. Stop every worker, apply 0009 with `orqestra migrate`, then start only code
    that includes it, before anything submits shared data; and register a kind in
    `uses_shared` only on current workers.
  - **A slow read is a poison job (S4).** A worker reads a job's shared data in one statement
    inside `db_operation_timeout`. A read slower than that ends the worker (exit 4) and caches
    nothing, so every worker that claims any task of that job ends the same way, until the
    tasks run out of attempts. On one machine at a 1-minute load of 3 to 5, the worst read of
    1 MiB took 47.19 ms, so a `db_operation_timeout` of at least 141.57 ms kept a 3x margin
    ([docs/performance.md](performance.md#shared-job-data-the-load-and-the-bound)). That figure
    holds for that machine only: on a busier or slower server, run `benchmarks/shared_load.py`
    against it and keep the margin.
  - **The packaged worker accepts none.** `orqestra worker run` lists no kind in `uses_shared`,
    so a job with shared data of its kinds (`supplier_totals`, the diagnostics) fails each
    task with `SharedDataNotAccepted`. Only an unpackaged worker can accept shared data today.
  - **Each attempt parses its own copy.** That costs time (5.42 ms at 1 MiB on the measured
    machine) and memory: a combine step holds its inputs, the shared data's text in the cache
    and the attempt's parsed copy at once.
- A staged task's success is measured before it is written, in one more bounded read; one
  over `max_result_bytes` fails for good as `ResultTooLarge`, and its handler's work is lost.
- The staged-job figures (DEC-084, `performance.md`) are measurements on one machine, not
  defaults or guarantees. There, with four workers and a 1 s `db_operation_timeout`: a release of
  a 1,000-task stage took at most 56 ms and a cascade over 2,001 tasks at most 90 ms; 10 MiB of
  combine inputs loaded in at most 145 ms; a 10,000-part stage ran at about 72 % of a plain job's
  completions per second, with no `lock_timeout` retry. Nothing above four workers on one stage,
  above 10 MiB of inputs, or with a snapshot held for hours was measured. A deployment that goes
  past those should measure its own bounds.
- A job whose started tasks were all requeued reads as `queued`; one failed task makes a
  whole job `failed` (the per-state counts give the detail).
- Idempotency keys are global (not scoped per job kind or client) and never expire.
  Keys match exactly, including case and whitespace. Payload equality follows `jsonb`:
  object key order is ignored, numbers compare by value (`1` equals `1.0`) and strings
  compare exactly, without Unicode normalisation.
  Replay detection relies on submission columns never being updated; no code path
  updates them, but the database does not forbid it.
- A submission is one transaction regardless of its size; each benchmark record times its
  submission (`timing.submission`), but no size limit is decided from it. Tasks are listed by `task_key` in code-point order; the order in which
  they were submitted is not stored.
- Cross-table invariants (for example, a running task has exactly one running attempt
  whose number equals `attempt_count`) are maintained by the lifecycle operations and
  checked by the integration tests, not enforced by the schema.
- Migrations are forward-only and transactional; statements that cannot run in a
  transaction, such as `CREATE INDEX CONCURRENTLY`, are rejected.

<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->
