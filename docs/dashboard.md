# The live dashboard

The dashboard runs the real engine in your browser: a job goes into PostgreSQL, real
`python -m benchmarks.worker` processes claim its tasks, and you can kill one, freeze one or cut their database
connections and watch the database recover the work. Everything it shows comes from one snapshot
(`benchmarks/dashboard/snapshot.py`), built from PostgreSQL rows and the real `orqestra job` commands; the page only
draws it.

**What is real and what is not.** The engine, the database, the worker processes and the signals are real. The
provider is an offline double unless you add your own key (below), so no model is called, and each invoice waits
0.2 s inside the handler so a run lasts long enough to watch. The line at the top of the page always says which, word
for word. Timings are "this machine, this run", not benchmark results.

## Starting it

- **In a Codespace:** it starts on its own and opens in a browser tab (port 8765, private to you). Never make a port
  public (docs/development.md, "Codespaces").
- **On your own machine,** with the benchmark database set up as in docs/usage.md, "Running the benchmarks":
  `make dashboard`. Ctrl+C stops the server and, through it, the workers: each frozen worker is released before every
  worker is asked to stop, so nothing is left running. While it stops, which can take the workers' shutdown bound plus
  10 s, the server no longer answers, and an open page says its connection is lost.
- **Just to look at the design:** serve the repository statically and open the page with a recorded snapshot. No
  server, database or worker is involved, and the buttons do nothing. An opened document's text comes from the
  committed sample (`benchmarks/dashboard/sample/sample.json`), the same text the server would send.

  ```sh
  python -m http.server --bind 127.0.0.1 --directory . 8000
  # http://127.0.0.1:8000/benchmarks/dashboard/static/index.html?fixture=idle      (step 1)
  # http://127.0.0.1:8000/benchmarks/dashboard/static/index.html?fixture=live      (step 2)
  # http://127.0.0.1:8000/benchmarks/dashboard/static/index.html?fixture=double    (step 3)
  # http://127.0.0.1:8000/benchmarks/dashboard/static/index.html?fixture=finished  (step 4)
  # add &doc=sample-018 to open one sample document
  # add &load=1 to press Load sample data, and &providers=none, replay or all for which options are available
  ```

## The guided tour

The page walks a visitor through one story in four steps: send in a company's invoices, break things while they are
processed, and see that nothing is lost. A header across the top (1 Start, 2 Watch, 3 Break it, 4 Result) shows where
you are, and each step has one obvious next action. The step is read from the snapshot itself (its phase, and whether
this run's events include a break yet), so the page never decides on its own what happened.

1. **Start.** One button, **Start the demo**, runs the server's default provider: the recorded answers on the
   fictional company's 100 invoices once the recordings are committed, otherwise the offline double on synthetic
   invoices. The line under the button says which.
2. **Watch.** The guide card says how many invoices are being read by how many workers, with a progress bar, and the
   live workers and batches appear below it. As soon as a worker is running, **Try to break it now** offers the three
   breaks, so even a short run leaves time to act.
3. **Break it.** Three cards, each with one plain sentence on what will happen: **Kill a worker** (like pulling the
   plug), **Freeze a worker** (like a laptop that hangs) and **Cut the database** (like losing Wi-Fi for 5 s). A button
   the server won't allow right now is greyed out with its reason. Each card is marked done once its break has
   happened.
4. **Result.** A card with the invoices read exactly right, and **0 lost** and **0 duplicated** only when the engine's
   own checks passed; a failed check says so and points to the full reports. The checks are listed as ticks, with the
   cost as the ledger records it. **Run it again** resets and starts a new run. If the run ended before anything was
   broken, the card says so and the button reads **Run it again and break something**.

**The narrator.** A line under the guide card puts the newest event into plain words, for example "Worker 3 is gone.
In about 6 s its lease runs out and another worker picks up its invoices. Watch for the tile marked ↻." The freeze's
endings are always the session's own measured sentence (below), never a prediction.

**Plain words.** The engine's terms (worker, lease, generation, fenced) are explained in "Words on this page" and on
hover, and the batches' legend reads waiting, being read, done, and handed back after a crash. The one-line summary at
the top opens **How this works**, which holds the full honesty line, word for word, as the server sends it.

Everything else is still there, folded away: **Advanced** holds the job's size, the provider choice, Start, Add worker,
Stop, Reset, the PostgreSQL panel and the event log; **See the full reports** holds the reports; and **The company's
invoices** and **Router preview** open below the tour.

## Under Advanced and the folded sections

**Run.** The job's size: invoices, batch size and the number of workers to start, within the limits the server
enforces (at most 200 tasks, so the grid shows every one). The buttons are enabled only when the action is possible
now; when one is not, the reason is written under it. Start, Stop and Reset; Kill a worker, Freeze a worker and Cut the
database (one drill at a time); Add worker; Read the reports.

**Load sample data.** Shows the fictional sample company and its 100 invoices (docs/sample-company.md) before
anything runs, with a box to run them and a choice of who reads them. All three options are always listed; one that
can't be used now is greyed out, with the server's reason beside it:
- **Recorded answers** (the default once the recordings are committed): real answers recorded earlier are replayed
  through the real engine, and no model is called (docs/demo-recordings.md).
- **Live, with your own key:** only with your own key set as a user-level Codespaces secret (below). Every call is
  counted and capped.
- **Offline double, made-up invoices:** always available, but it runs synthetic invoices, not the sample.

With neither the recordings nor a key, the sample can be previewed but not run, and the box says so. Run checks the
options again first, since live calls can run out, and shows the server's reason if it refuses. The line at the top of
the page always names the provider of the run in progress, or of the default before a run.

**PostgreSQL.** The run, the session's phase, the job's status, size and task counts by state, the provider call
ledger (intents written before a call, results after it) and the database clock, all read in one read-only snapshot.

**Workers.** One card per worker process the dashboard started: its PID, its state and the task and attempt it holds.
The orange bar is its lease: the time left before another worker may take its task back. It counts down between
snapshots and refills when the worker's heartbeat renews the lease. A card says why the drill chose it when it is a
victim. The states: running, idle, paused (every worker stops for at most 1.5 s, half the 3 s database bound, while
the kill picks a safe victim, and the event log shows the measured pause), frozen (SIGSTOP), killed (SIGKILL),
fenced (exit 3), stalled (exit 4), exited and stopped.

**Tasks.** One tile per task, in order. Queued tiles are outlined in grey, running ones in orange with the worker's
number, succeeded ones are solid orange, failed ones near-black, cancelled ones carry ×, and a task that went back to
the queue after its attempt was revoked has a dashed orange outline and ↻. The small number on each tile is its
generation: the number of times it has been claimed. Every write a worker makes is checked against that number, so a
worker that lost its task can no longer change it.

**Events.** What happened, newest first: the submission, each kill or freeze and the pause before it, the lease that
ran out, the revocation, the replacement attempt, the restarted worker, the job's end.

**Reports.** When the job ends, the dashboard runs the real `orqestra job status`, `orqestra job summary` and
`orqestra job usage` and shows them condensed, with the full JSON one click away, and checks them against what the
generated invoices must produce: no task lost, no result recorded twice, the summary and the usage as expected.
Read the reports runs them again. It is a POST like every other action, since it starts three commands.

A sample run is a different kind of job, `invoice_extraction`, and `orqestra job summary` and `orqestra job usage`
read invoice verification jobs only: for a sample run they refuse, and the panel shows each refusal in the CLI's own
words. Beneath it, the same figures read by the dashboard from the run's rows (the documents verified, rejected, sent
to review and malformed, processed and expected; the model calls made, answered, failed and unresolved), headed as
the dashboard's reading of this extraction job, not the CLI's. What only those commands could say (integrity,
finality and the call budget's verdict) reads "not available from the CLI for extraction jobs". No figure is ever
shown as empty: a report is the CLI's, or its refusal, or its refusal and the dashboard's reading.

**The sample company.** When a run uses the fictional sample company's documents (docs/sample-company.md), its card,
the number of documents and of deliberately broken ones, and one tile per document appear, under the notice that the
company is fictional. The tiles are grouped by what each kind of document tests: the deliberately broken ones first
(a missing field, a wrong total), then odd number formats, odd date formats, notes and noise, and the clean ones last.
Each broken document says why it is broken. Opening a document repeats the notice and fetches its full text, exactly
as the model reads it (`GET /api/sample/<id>`; the snapshot never carries the texts). If the server refuses, the
dialog says why. Once the document has been processed, the dialog also shows the value of every field the model
read beside the correct one, with ✓ or ✗, the status it got against the one expected, and its calls, latency and
cost. The line above the gallery counts the documents processed and exactly right, the model calls, and the run's
cost (docs/demo-recordings.md, "Costs, and BYOK"). Only a live run's calls are billed, so only a live run shows them
against their caps (100 a run, 300 a session). A replay shows "N replayed answers this run, no billed calls": it can
read a few documents again after a freeze or a kill, so N can pass 100, and no cap applies to answers that cost
nothing now.

## What the actions prove

**Kill a worker.** The drill picks a worker that holds a running task with no model call in flight, so the kill never
leaves a call unanswered, and sends it a real SIGKILL. Nothing tells the database: the worker's lease simply runs out
(at most 12 s), another worker's recovery sweep revokes the attempt (`lease_expired`) and puts the task back in the
queue, and it is claimed again at the next generation and completed. A replacement worker is started. No task is lost
and none is completed twice. The engine's own tests prove the parts:
`tests/integration/test_attempt_lifecycle.py::test_an_expired_lease_is_revoked_and_the_task_requeued`,
`::test_each_task_is_claimed_once_per_generation` and
`::test_a_stale_generation_cannot_complete_after_a_newer_one_starts`.

**Freeze a worker.** The drill stops a worker with SIGSTOP and holds it past its whole lease, then lets it go. While
it is frozen its task is recovered and completed by another worker. In the database its attempt is revoked and
exactly one later attempt succeeds; the frozen worker's result is never recorded. How the worker itself ends depends on
what it reaches first after it wakes, and all three endings have been measured:

- **Exit 3 (fenced).** It reaches its own ownership fence first: it checks its deadline and stops before writing
  anything.
- **Exit 4 (stalled).** A database call it had in flight when it was frozen outlives its bound, and it stops before
  writing.
- **Exit 0, with the run.** On a busy machine it can reach its completion before its fence check. It tries to record
  its stale result, the database refuses the write, and the worker goes on running until the run stops it.

The page says which happened, from the measured exit code and the rows, never a predicted one. For example: "The
frozen worker woke after its lease had run out. It checked its own deadline and stopped before writing (exit 3). The
database kept the replacement's result: attempt 1 revoked, attempt 2 succeeded." Or, for the third ending: "The frozen
worker woke after its lease had run out and went on running. Its result was never recorded: attempt 1 revoked,
attempt 2 succeeded. It stopped with the run (exit 0)."

In the third ending it is the database's generation check that refuses the stale write. The worker's log names it
(`StaleAttemptError`), but the page doesn't read worker logs, so it says only that the result was never recorded,
which the rows prove. That a stale worker cannot write is proven by
`tests/integration/test_attempt_lifecycle.py::test_a_stale_worker_cannot_write_while_the_task_waits_or_after_the_next_generation`,
`::test_a_revoked_worker_is_fenced_off_before_and_after_a_new_claim` and
`::test_a_stale_generation_cannot_complete_after_a_newer_one_starts`, and, with real processes, by
`tests/integration/test_bench_drills_pg.py::test_d2_a_frozen_worker_never_records_a_stale_completion` (a drill test run
by hand).

**Cut the database.** Every worker's database connection is cut and new connections are refused for about 5 s (the
d3a drill), while the dashboard keeps its own. The workers' calls fail, and they usually wait, reconnect and carry
on. A worker whose database call outlives its 3 s bound stops instead (exit 4), and the page reports any worker that
exits. The event log marks the cut, the moment connections are accepted again and the first task completed after it.

## Running with a real model

Without a key, a sample run replays the recorded Claude Haiku 5.5 answers once they are committed, and otherwise uses
the offline double. No model is called either way (docs/demo-recordings.md).

To have a real model read the sample company's documents there and then, use **your own** OpenRouter key:
- Add it as a **user-level** Codespaces secret named `ORQESTRA_OPENROUTER_API_KEY` (GitHub: Settings, Codespaces,
  Secrets, available to this repository), then restart the Codespace.
- **Never set a key as a repository-level secret.** Whoever has a shell in a Codespace can read its processes'
  environment, so a key set there is, in effect, that Codespace user's
  ([docs/demo-recordings.md](demo-recordings.md), "Live mode: your own key, in your own Codespace").

The page never asks for the key, shows it or sends it anywhere: the server reads it from its environment, and the page
only learns that live mode is available. Live runs are capped at 100 model calls a run and 300 a session, every call is
counted, and the page shows the cost the ledger records.

## The router preview: a planned feature

**Orqestra has no model router.** The page's "Router preview" section is labelled "Simulation of a planned feature"
and shows what one would have done. It answers one question: had a router sent the sample's 18 hard documents to
Claude Sonnet 5.5 and the 82 clean ones to Claude Haiku 5.5, instead of all 100 to Haiku, what would the model calls
have cost, how long would they have taken, and how many documents would have been read exactly right?

**How it is worked out.** Nothing runs: no worker, no engine job and no model call. The figures are arithmetic over the
two committed recordings (docs/demo-recordings.md) and the sample's known answers
(`python -m benchmarks.dashboard.router_preview --write`, kept in step by a test):
- **Each reply** is read and judged as the extraction workload does. A document is exactly right when its status is the
  expected one and every field is right, the same rule as the sample's results.
- **Cost** is the sum of the costs the recordings report.
- **Model time** is the sum of the recorded latencies. A real run overlaps calls across workers, so its wall-clock time
  would be shorter, for both runs alike.

**Its limit.** The simulation routes each document by its known kind: clean documents to Haiku, every other kind to
Sonnet. A real router would have to tell hard documents apart itself. The page says so beside the figures.

**Until the recordings are committed,** the section shows its label and why there are no figures, and nothing else. The
design can still be seen in fixture mode (`?fixture=live`), which shows figures worked out from made-up answers,
labelled "Fixture: made-up answers to show the design, not recordings". The real page never shows them.

## The look

The page follows the explainer film: four colours (background `#ECECEA`, orange `#F26207`, near-black `#1F1F1E` and
dark grey `#4A4A48` for lines), with orange only for shapes, never for text, and three typefaces: Newsreader for
headings, DM Sans for text and Source Code Pro for every number. The fonts are committed in
`benchmarks/dashboard/static/fonts/`, unmodified, with their SIL Open Font License texts, so the page loads nothing
from outside the Codespace. `tests/unit/test_bench_dashboard_static.py` holds the page to all of this.

<!-- Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE. -->
