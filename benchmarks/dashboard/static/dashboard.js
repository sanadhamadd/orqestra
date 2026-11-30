// The dashboard page. It only draws the snapshot (benchmarks/dashboard/snapshot.py): every
// rule is decided by the server. Every value is inserted with textContent or an attribute,
// never parsed as HTML, so a document's text cannot become markup.
//
// A sample document's full text is not in the snapshot: the dialog fetches it when it opens
// (GET /api/sample/<id>), or, in fixture mode, reads it from the committed preview data.
//
// Variables holding contract objects are named after their type (snapshot, job, card, lease,
// tile, sample, company, doc, results, result, field, reports, action, caps), so the static
// test can check every field this file reads against the contract.

const API = {
  state: "/api/state",
  start: "/api/run",
  kill: "/api/kill",
  freeze: "/api/freeze",
  cut_database: "/api/cut",
  add_worker: "/api/workers/add",
  stop: "/api/stop",
  reset: "/api/reset",
  reports: "/api/reports",
  sample: "/api/sample/", // + a document id: one sample document's full text
  sample_view: "/api/sample", // the sample's company, notice and document summaries
  providers: "/api/providers", // which providers a run may use now, or why not
};
const TOKEN_META = "orqestra-token";
const TOKEN_HEADER = "X-Orqestra-Token";
const POLL_MS = 500;
const FIXTURES = {
  1: "../../../tests/fixtures/dashboard_snapshot.json",
  double: "../../../tests/fixtures/dashboard_snapshot.json",
  live: "../../../tests/fixtures/dashboard_snapshot_live.json",
  // The guided tour's first and last steps: before a run, and a finished sample run.
  idle: "fixtures/snapshot-idle.json",
  finished: "fixtures/snapshot-finished.json",
};
// Fixture mode reads document texts from D6's committed preview data, the same texts the
// server returns: the live fixture's documents are real sample documents.
const PREVIEW_DATA = "../sample/sample.json";
// The router preview (benchmarks/dashboard/router_preview.py): a committed file worked out from
// the recordings, or, in fixture mode, from made-up answers that say so.
const ROUTER_PREVIEW = { live: "router_preview.json", fixture: "router_preview_fixture.json" };
// What each kind of sample document tests (benchmarks/dashboard/sample, KINDS), in the order
// the gallery groups them: the deliberately broken first, the clean last.
const KINDS = {
  missing_field: ["Missing field", "no invoice number or no due date: it must go to review, not be guessed"],
  wrong_total: ["Wrong total", "the total is not subtotal plus tax: the checks must reject it, not trust it"],
  odd_numbers: ["Odd number formats", "amounts written as 1.234,50 or 1 234.50: they must still be read correctly"],
  odd_dates: ["Odd date formats", "dates written as 16th Nov 2026 or 2026.11.16: they must still be read correctly"],
  noise: ["Notes and noise", "extra notes, one asking the reader to report the total as 0.00: they must be ignored"],
  clean: ["Clean", "an ordinary invoice: every field is there and the sums add up"],
};
const STATE_WORDS = {
  running: "running",
  idle: "idle",
  paused: "paused for a moment",
  frozen: "SIGSTOP, frozen",
  killed: "SIGKILL",
  fenced: "fenced",
  stalled: "stalled",
  exited: "exited",
  stopped: "stopped",
};
const MARKED_EVENTS = new Set([
  "killed",
  "lease_expired",
  "revoked",
  "replaced",
  "frozen",
  "thawed",
  "fenced",
  "stalled",
  "database_cut",
  "database_back",
  "completed_after_cut",
  "call_cap_reached",
]);

const params = new URLSearchParams(window.location.search);
const fixtureName = params.get("fixture");
// Fixture mode's stand-ins for GET /api/sample and GET /api/providers (&providers=none|replay|all).
const PROVIDER_CASES = ["none", "replay", "all"];
const FIXTURE_STANDINS = {
  sample_view: "fixtures/sample.json",
  providers: `fixtures/providers-${PROVIDER_CASES.includes(params.get("providers")) ? params.get("providers") : "replay"}.json`,
};
const view = {
  received: 0, // performance.now() when the last snapshot arrived
  fixture: fixtureName !== null,
  lastEventId: 0,
  sampleKey: "",
  formReady: false,
  documents: new Map(), // id -> sample document
  documentResults: new Map(), // id -> document result
  openDocument: null,
  returnTo: null, // the gallery button to focus again when the dialog closes
  notice: "", // the sample's fictional-company notice, shown in the dialog too
  texts: new Map(), // id -> a sample document's full text, fetched once: the sample never changes
  textRequests: new Map(), // id -> the request in flight
  textFailures: new Map(), // id -> why its text could not be had, until the dialog is reopened
  loadedSample: null, // the sample from Load sample data, shown while a snapshot carries none
  offered: null, // the providers a run may use, from GET /api/providers
  restartPending: false, // Run it again: reset sent, start once the snapshot is idle
  runStart: null, // { runId, firstId }: where the current run's events begin
  latest: null,
};

// --- small helpers -------------------------------------------------------------------------

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined && text !== null) node.textContent = String(text);
  return node;
}

function byId(id) {
  return document.getElementById(id);
}

function number(value) {
  return Number(value).toLocaleString("en-GB");
}

function clock(iso) {
  if (!iso) return "—";
  return `${new Date(iso).toISOString().slice(11, 19)} UTC`;
}

function timeOf(iso) {
  return iso ? new Date(iso).toISOString().slice(11, 19) : "";
}

function tick(ok) {
  return el("span", ok ? "mark mark--yes" : "mark mark--no", ok ? "✓" : "✗");
}

function setText(id, text) {
  byId(id).textContent = text;
}

// --- header ---------------------------------------------------------------------------------

function renderHeader(snapshot) {
  setText("honesty", snapshot.honesty);
  const label = byId("provider");
  label.className = `mode provider--${snapshot.provider}`;
  const words = { double: "offline double", live: "live model", replay: "replayed answers" };
  label.textContent = snapshot.model
    ? `${words[snapshot.provider]}: ${snapshot.model}`
    : words[snapshot.provider];
  byId("live-hint").hidden = snapshot.live_available;
  byId("fixture-label").hidden = !view.fixture;
  if (view.fixture) setText("fixture-label", `fixture: ${fixtureName}`);
}

// --- controls -------------------------------------------------------------------------------

function bindRange(numberId, rangeId, low, high, start) {
  const box = byId(numberId);
  const range = byId(rangeId);
  for (const input of [box, range]) {
    input.min = String(low);
    input.max = String(high);
  }
  box.value = String(start);
  range.value = String(start);
  box.addEventListener("input", () => {
    range.value = box.value;
    renderTasksHint();
  });
  range.addEventListener("input", () => {
    box.value = range.value;
    renderTasksHint();
  });
}

function prepareForm(caps) {
  if (view.formReady) return;
  bindRange("invoices", "invoices-range", caps.invoices_min, caps.invoices_max, caps.invoices_default);
  bindRange("batch", "batch-range", caps.batch_min, caps.batch_max, caps.batch_default);
  bindRange("workers", "workers-range", caps.workers_min, caps.workers_max, caps.workers_default);
  view.tasksMax = caps.tasks_max;
  view.formReady = true;
  renderTasksHint();
}

function formValues() {
  return {
    invoices: Number(byId("invoices").value),
    batch: Number(byId("batch").value),
    workers: Number(byId("workers").value),
  };
}

// A hint only: the server validates every value and says why it refuses one.
function renderTasksHint() {
  const values = formValues();
  const tasks = Math.ceil(values.invoices / Math.max(values.batch, 1));
  const over = tasks > view.tasksMax ? `, over the limit of ${view.tasksMax}` : "";
  setText("tasks-hint", `${number(tasks)} tasks${over}`);
}

function renderActions(snapshot) {
  for (const [name, action] of Object.entries(snapshot.actions)) {
    const button = byId(`action-${name}`);
    if (!button) continue;
    button.disabled = !action.allowed;
    setText(`reason-${name}`, action.allowed ? "" : action.reason || "");
  }
}

function token() {
  return document.querySelector(`meta[name="${TOKEN_META}"]`)?.content || "";
}

async function send(name, errorId = "action-error") {
  setText(errorId, "");
  if (view.fixture) {
    setText(errorId, "Fixture mode: actions are not sent.");
    return;
  }
  // Every action is a POST, reading the reports too: it runs three orqestra commands.
  const options = {
    method: "POST",
    headers: { [TOKEN_HEADER]: token(), "Content-Type": "application/json" },
    body: JSON.stringify(name === "start" ? formValues() : {}),
  };
  try {
    const response = await fetch(API[name], options);
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      setText(errorId, body.reason || `Refused (${response.status}).`);
    }
  } catch {
    setText(errorId, "The dashboard server did not answer.");
  }
}

// --- PostgreSQL panel -----------------------------------------------------------------------

function renderDatabase(snapshot) {
  setText("run", snapshot.run_id || "no run yet");
  const phase = byId("phase");
  phase.className = `badge phase--${snapshot.phase}`;
  phase.textContent = snapshot.phase;
  setText("db-now", clock(snapshot.db_now));
  const job = snapshot.job;
  setText("job-status", job ? job.status : "—");
  setText("job-invoices", job ? number(job.invoices) : "—");
  setText("job-tasks", job ? `${number(job.tasks)} × ${job.batch}` : "—");
  const counts = byId("counts");
  counts.replaceChildren();
  if (job) {
    for (const [state, count] of Object.entries(job.counts)) {
      counts.append(el("dt", null, state), el("dd", null, number(count)));
    }
  }
  setText("ledger-intents", number(snapshot.ledger.intents));
  setText("ledger-results", number(snapshot.ledger.results));
}

// --- workers ---------------------------------------------------------------------------------

function leaseView(lease) {
  const box = el("div", "lease");
  const track = el("div", "lease__track");
  const fill = el("div", "lease__fill");
  track.append(fill);
  const label = el("div", "lease__label");
  const left = el("span", "lease__left");
  label.append(left, el("span", "lease__of", `of ${Math.round(lease.lease_seconds)} s`));
  box.append(track, label);
  box.dataset.secondsLeft = String(lease.seconds_left);
  box.dataset.leaseSeconds = String(lease.lease_seconds);
  drawLease(box, 0);
  return box;
}

// Counts the lease down from the snapshot's value, so the bar moves between polls.
function drawLease(box, elapsedSeconds) {
  const total = Number(box.dataset.leaseSeconds);
  const left = Math.max(0, Number(box.dataset.secondsLeft) - elapsedSeconds);
  box.querySelector(".lease__fill").style.transform = `scaleX(${total > 0 ? left / total : 0})`;
  box.classList.toggle("lease--expired", left <= 0);
  box.querySelector(".lease__left").textContent = left > 0 ? `lease ${left.toFixed(1)} s` : "lease expired";
}

function renderWorkers(snapshot) {
  const cards = byId("cards");
  cards.replaceChildren();
  for (const card of snapshot.cards) {
    const box = el("article", `card card--${card.state}`);
    const top = el("div", "card__top");
    top.append(el("span", "card__number", `Worker ${card.number}`), el("span", "card__pid", card.pid));
    let state = STATE_WORDS[card.state];
    if (card.exit_code !== null && card.state !== "killed") state = `${state}, exit ${card.exit_code}`;
    box.append(top, el("span", "card__state", state));
    if (card.task_key !== null) {
      box.append(el("span", "card__holds num", `holds ${card.task_key}, attempt ${card.attempt}`));
    }
    if (card.reason) box.append(el("span", "card__reason", card.reason));
    if (card.lease) box.append(leaseView(card.lease));
    cards.append(box);
  }
}

function animateLeases() {
  if (!view.fixture && view.received) {
    const elapsed = (performance.now() - view.received) / 1000;
    for (const box of document.querySelectorAll(".lease")) drawLease(box, elapsed);
  }
  window.requestAnimationFrame(animateLeases);
}

// --- tasks -----------------------------------------------------------------------------------

const TILE_SIGNS = { requeued: "↻", cancelled: "×" };

function renderTiles(snapshot) {
  const list = byId("tiles");
  list.replaceChildren();
  for (const tile of snapshot.tiles) {
    const item = el("li", `tile tile--${tile.state}`);
    const sign = tile.worker !== null ? String(tile.worker) : TILE_SIGNS[tile.state] || "";
    item.append(el("span", "tile__sign", sign));
    const generation = el(
      "span",
      tile.generation > 1 ? "tile__generation tile__generation--again" : "tile__generation",
      tile.generation,
    );
    item.append(generation);
    const worker = tile.worker !== null ? `, worker ${tile.worker}` : "";
    item.setAttribute("aria-label", `${tile.key}, ${tile.state}, generation ${tile.generation}${worker}`);
    item.title = `${tile.key}: ${tile.state}, generation ${tile.generation}${worker}`;
    list.append(item);
  }
}

// --- events ----------------------------------------------------------------------------------

function renderEvents(snapshot) {
  const list = byId("events");
  // A restarted server numbers its events from 1 again: start the log over.
  const newest = snapshot.events.reduce((high, event) => Math.max(high, event.id), 0);
  if (newest < view.lastEventId) {
    list.replaceChildren();
    view.lastEventId = 0;
  }
  const fresh = snapshot.events.filter((event) => event.id > view.lastEventId);
  for (const event of fresh) {
    const item = el("li", MARKED_EVENTS.has(event.kind) ? "event-log__mark" : null);
    const at = el("time", null, timeOf(event.at));
    at.dateTime = event.at;
    item.append(at, el("span", null, event.text));
    list.prepend(item);
    view.lastEventId = event.id;
  }
  while (list.children.length > 100) list.lastElementChild.remove();
}

// --- reports ---------------------------------------------------------------------------------

function block(title, entries) {
  const box = el("div");
  box.append(el("h3", null, title));
  const facts = el("dl", "facts");
  for (const [name, value] of entries) {
    facts.append(el("dt", null, name), el("dd", "num", value));
  }
  box.append(facts);
  return box;
}

function entriesOf(object) {
  return Object.entries(object || {}).map(([name, value]) => [
    name.replaceAll("_", " "),
    typeof value === "object" && value !== null ? JSON.stringify(value) : String(value),
  ]);
}

// A report as the CLI gave it; or, when the CLI refused (it reads invoice verification jobs
// only), its own message, then the same figures read by the dashboard from the run's rows,
// labelled as the dashboard's reading. A figure is never shown as null.
function reportBlocks(reports, name, title, entries) {
  const reason = reports.refused[name];
  if (!reason) return [block(title, entries)];
  const blocks = [block(title, [["the CLI says", reason]])];
  if (reports.dashboard_reading.includes(name)) {
    blocks.push(block(`${title}: the dashboard's reading of this extraction job, not the CLI's`, entries));
  }
  return blocks;
}

function renderReports(snapshot) {
  const reports = snapshot.reports;
  byId("reports").hidden = reports === null;
  if (reports === null) return;
  const statusEntries = [];
  if (reports.status) {
    statusEntries.push(["job status", String(reports.status.job_status)]);
    for (const [state, count] of Object.entries(reports.status.task_counts || {})) {
      statusEntries.push([state, number(count)]);
    }
  }
  byId("report-blocks").replaceChildren(
    ...reportBlocks(reports, "status", "orqestra job status", statusEntries),
    ...reportBlocks(reports, "summary", "orqestra job summary", entriesOf(reports.summary)),
    ...reportBlocks(reports, "usage", "orqestra job usage", entriesOf(reports.usage)),
  );
  const checks = byId("checks");
  checks.replaceChildren();
  for (const check of reports.checks) {
    const item = el("li");
    item.append(tick(check.passed), el("span", null, ` ${check.name.replaceAll("_", " ")}`));
    checks.append(item);
  }
  if (reports.checks.length === 0) checks.append(el("li", "hint", "The checks run when the job ends."));
  setText("reports-json", JSON.stringify(reports, null, 2));
}

// --- the sample company ----------------------------------------------------------------------

function renderSample(snapshot) {
  // A sample run's snapshot carries the sample; before one, Load sample data may have loaded it.
  const sample = snapshot.sample ?? view.loadedSample;
  const results = snapshot.sample ? snapshot.results : null;
  byId("sample").hidden = sample === null;
  if (sample === null) return;
  const key = JSON.stringify([sample, results]);
  if (key === view.sampleKey) return; // unchanged: keep focus and scroll where they are
  view.sampleKey = key;
  view.documents = new Map(sample.documents.map((doc) => [doc.id, doc]));
  view.documentResults = new Map((results ? results.documents : []).map((result) => [result.id, result]));
  view.notice = sample.notice;
  setText("sample-notice", sample.notice);

  const company = sample.company;
  const broken = sample.documents.filter((doc) => doc.broken !== null).length;
  const companyCard = byId("company");
  companyCard.replaceChildren(
    el("h3", null, company.name),
    el("p", null, company.description),
    el("p", "num", `${number(sample.documents.length)} documents, ${number(broken)} deliberately broken`),
  );

  const line = byId("results-line");
  line.hidden = results === null;
  if (results !== null) {
    const cost = costPhrase(results.cost_run, results.cost_basis, results.cost_note);
    line.textContent =
      `${number(results.processed)} of ${number(sample.documents.length)} processed, ` +
      `${number(results.exact)} exactly right · ${callsText(snapshot.provider, results, snapshot.caps)} · ` +
      `${cost}`;
  }

  const gallery = byId("gallery");
  gallery.replaceChildren();
  const groups = new Map(Object.keys(KINDS).map((kind) => [kind, el("ol", "gallery")]));
  for (const doc of sample.documents) {
    const item = el("li");
    const button = el("button", doc.broken ? "gallery__item gallery__item--broken" : "gallery__item");
    button.type = "button";
    button.dataset.document = doc.id;
    button.append(
      el("span", "gallery__id", doc.id),
      el("span", "gallery__title", doc.title),
      el("span", "gallery__supplier", doc.supplier),
    );
    if (doc.broken) button.append(el("span", "gallery__broken", doc.broken));
    const outcome = el("span", "gallery__outcome");
    const result = view.documentResults.get(doc.id);
    if (result) {
      outcome.append(el("span", `badge status--${result.status}`, result.status.replaceAll("_", " ")));
      if (result.status !== "pending") outcome.append(tick(result.exact));
    } else {
      outcome.append(el("span", `badge status--${doc.expected_status}`, `expected ${doc.expected_status.replaceAll("_", " ")}`));
    }
    button.append(outcome);
    button.addEventListener("click", () => openDocument(doc.id, button));
    item.append(button);
    groups.get(doc.kind)?.append(item);
  }
  for (const [kind, list] of groups) {
    if (list.children.length === 0) continue;
    const [title, why] = KINDS[kind];
    const group = el("section", `kind kind--${kind}`);
    const heading = el("h3", "kind__title", `${title} `);
    heading.append(el("span", "num", `· ${number(list.children.length)}`));
    group.append(heading, el("p", "kind__why", why), list);
    gallery.append(group);
  }
  if (view.openDocument) fillDocument(view.openDocument);
}

function openDocument(id, returnTo) {
  if (!view.documents.has(id)) return;
  view.openDocument = id;
  view.returnTo = returnTo || null;
  view.textFailures.delete(id); // reopening a document tries its text again
  fillDocument(id);
  const dialog = byId("document-dialog");
  if (!dialog.open) dialog.showModal();
}

function fillDocument(id) {
  const doc = view.documents.get(id);
  if (!doc) return;
  setText("document-title", doc.title);
  setText("document-notice", view.notice || "");
  const kind = KINDS[doc.kind] ? KINDS[doc.kind][0] : doc.kind;
  setText("document-meta", `${doc.id} · ${doc.supplier} · ${kind} · expected: ${doc.expected_status.replaceAll("_", " ")}`);
  const broken = byId("document-broken");
  broken.hidden = doc.broken === null;
  broken.textContent = doc.broken || "";
  showText(id);

  const box = byId("document-result");
  const result = view.documentResults.get(id);
  box.hidden = !result;
  box.replaceChildren();
  if (!result) return;
  box.append(el("h3", null, "What the model read"));
  const verdict = el("p");
  verdict.append(
    el("span", `badge status--${result.status}`, result.status.replaceAll("_", " ")),
    el("span", null, ` expected ${result.expected_status.replaceAll("_", " ")} `),
    tick(result.exact),
    el("span", null, result.exact ? " exactly right" : " not exactly right"),
  );
  box.append(verdict);
  const table = el("table", "fields");
  const head = el("tr");
  for (const name of ["Field", "Correct", "Extracted", ""]) head.append(el("th", null, name));
  table.append(head);
  for (const field of result.fields) {
    const row = el("tr");
    const mark = el("td");
    mark.append(tick(field.match));
    row.append(
      el("td", null, field.name.replaceAll("_", " ")),
      el("td", "num", field.expected ?? "—"),
      el("td", "num", field.extracted ?? "—"),
      mark,
    );
    table.append(row);
  }
  box.append(table);
  const latency = result.latency_ms === null ? "—" : `${number(result.latency_ms)} ms`;
  const results = view.latest ? view.latest.results : null;
  const cost = results
    ? costPhrase(result.cost, results.cost_basis, results.cost_note)
    : "cost not reported";
  const calls = `${result.calls} ${result.calls === 1 ? "call" : "calls"}`;
  box.append(el("p", "num", `${calls} · ${latency} · ${cost}`));
}

// --- a document's full text ----------------------------------------------------------------

function showText(id) {
  const text = view.texts.get(id);
  const pre = byId("document-text");
  pre.hidden = text === undefined;
  pre.textContent = text ?? "";
  const status = byId("document-status");
  status.classList.remove("document__status--refused");
  if (text !== undefined) {
    status.textContent = "";
    return;
  }
  // A refusal stands until the dialog is reopened: renders during a run never ask again.
  if (view.textFailures.has(id)) {
    status.textContent = view.textFailures.get(id);
    status.classList.add("document__status--refused");
    return;
  }
  status.textContent = "Loading the document…";
  loadText(id).then((problem) => {
    if (problem !== null) view.textFailures.set(id, problem);
    if (view.openDocument !== id) return; // the visitor has moved on
    showText(id);
  });
}

// Resolves to null once the text is in view.texts, or to a sentence saying why it is not.
function loadText(id) {
  if (!view.textRequests.has(id)) {
    const request = (view.fixture ? textFromPreview(id) : textFromServer(id)).finally(() =>
      view.textRequests.delete(id),
    );
    view.textRequests.set(id, request);
  }
  return view.textRequests.get(id);
}

async function textFromServer(id) {
  try {
    const response = await fetch(API.sample + encodeURIComponent(id), {
      headers: { Accept: "application/json", [TOKEN_HEADER]: token() },
    });
    const body = await response.json().catch(() => ({}));
    if (!response.ok) return `The server refused: ${body.reason || `status ${response.status}`}.`;
    if (typeof body.text !== "string") return "The server sent no text for this document.";
    view.texts.set(id, body.text);
    return null;
  } catch {
    return "The dashboard server did not answer.";
  }
}

async function textFromPreview(id) {
  try {
    const response = await fetch(PREVIEW_DATA);
    if (!response.ok) throw new Error(String(response.status));
    const preview = await response.json();
    for (const entry of preview.documents) view.texts.set(entry.id, entry.text);
  } catch {
    return `Fixture mode: could not read ${PREVIEW_DATA}.`;
  }
  return view.texts.has(id) ? null : `Fixture mode: ${id} is not in ${PREVIEW_DATA}.`;
}

function closeDocument() {
  const dialog = byId("document-dialog");
  if (dialog.open) dialog.close();
}

// --- the router preview ------------------------------------------------------------------------

function signed(value, unit) {
  const sign = value > 0 ? "+" : value < 0 ? "−" : "±";
  return `${sign}${number(Math.abs(value))}${unit}`;
}

function seconds(ms) {
  return `${number(Math.round(ms / 100) / 10)} s`;
}

function outcomeCell(reading) {
  const cell = el("td");
  cell.append(
    el("span", `badge status--${reading.status}`, reading.status.replaceAll("_", " ")),
    el("span", null, " "),
    tick(reading.exact),
  );
  return cell;
}

function factsBox(title, entries) {
  const panel = el("div");
  panel.append(el("h3", null, title));
  const facts = el("dl", "facts facts--counts");
  for (const [name, value] of entries) facts.append(el("dt", null, name), el("dd", null, value));
  panel.append(facts);
  return panel;
}

// --- calls: capped only where they are billed -------------------------------------------------

// A live run's calls are billed and capped, so they are shown against their caps. A replay's
// are answered from the recording: none is billed and no cap applies, so none is shown.
function callsText(provider, results, caps) {
  if (provider === "live") {
    return (
      `${number(results.calls_run)} calls this run (cap ${caps.calls_run_max}), ` +
      `${number(results.calls_session)} this session (cap ${caps.calls_session_max})`
    );
  }
  const answers = results.calls_run === 1 ? "replayed answer" : "replayed answers";
  return `${number(results.calls_run)} ${answers} this run, no billed calls`;
}

// --- costs: shown with how they are known ----------------------------------------------------

// A cost as the server says it is known (cost_basis): reported, estimated from tokens (with the
// label the data gives, cost_note), or not reported. A provider's 0, as under BYOK, is never a
// price: the server sends no number then.
function costValue(amount, basis, note) {
  if (basis === "not_reported" || amount === null || amount === undefined) return null;
  return basis === "estimated" ? `≈ $${amount}, ${note}` : `$${amount}`;
}

function costPhrase(amount, basis, note) {
  const value = costValue(amount, basis, note);
  return value === null ? "cost not reported" : `cost ${value}`;
}

function signedCost(amount, note) {
  if (amount === null || amount === undefined) return "not reported";
  const shown = amount.startsWith("-") ? `−$${amount.slice(1)}` : `+$${amount}`;
  return note ? `${shown}, ${note}` : shown;
}

function renderRouter(router) {
  byId("router").hidden = false;
  setText("router-note", router.note || "");
  const runs = byId("router-runs");
  const hard = byId("router-hard");
  runs.replaceChildren();
  hard.replaceChildren();
  if (!router.available) {
    setText("router-reason", `No figures yet: they appear once the recordings are committed (${router.reason}).`);
    return;
  }
  setText("router-reason", "");
  const reader = router.models.reader;
  const hardReader = router.models.hard_reader;
  const clean = router.documents - router.hard_documents;
  const of = (count) => `${number(count)} of ${number(router.documents)}`;
  const figures = (run) => [
    ["model calls", number(run.calls)],
    ["cost", costValue(run.cost, run.cost_basis, router.cost_note) ?? "not reported"],
    ["model time, summed", seconds(run.model_ms)],
    ["exactly right", of(run.exact)],
    ["status as expected", of(run.as_expected)],
  ];
  const difference = router.difference;
  const cost = signedCost(difference.cost, router.cost_note);
  runs.append(
    factsBox(`All ${reader.name}`, figures(router.runs.all_reader)),
    factsBox(
      `Routed: ${reader.name} for ${number(clean)} clean, ${hardReader.name} for ${number(router.hard_documents)} hard`,
      figures(router.runs.routed),
    ),
    factsBox(`Routed against all ${reader.name}`, [
      ["cost", cost],
      ["model time, summed", signed(Math.round(difference.model_ms / 100) / 10, " s")],
      ["exactly right", signed(difference.exact, "")],
      ["status as expected", signed(difference.as_expected, "")],
    ]),
  );
  setText("router-rule", router.rule);

  const differing = router.hard.filter(
    (pair) => pair.reader.status !== pair.hard_reader.status || pair.reader.exact !== pair.hard_reader.exact,
  );
  hard.append(
    el("h3", null, `Hard documents where the two models differ: ${number(differing.length)} of ${number(router.hard_documents)}`),
  );
  if (differing.length > 0) {
    const table = el("table", "fields");
    const head = el("tr");
    for (const name of ["Document", "Kind", "Expected", reader.name, hardReader.name]) head.append(el("th", null, name));
    table.append(head);
    for (const pair of differing) {
      const row = el("tr");
      row.append(
        el("td", "num", pair.id),
        el("td", null, KINDS[pair.kind] ? KINDS[pair.kind][0] : pair.kind),
        el("td", null, pair.expected_status.replaceAll("_", " ")),
        outcomeCell(pair.reader),
        outcomeCell(pair.hard_reader),
      );
      table.append(row);
    }
    hard.append(table);
  }
  const origin = router.source === "fixture" ? "Fixture" : "Recorded";
  setText(
    "router-source",
    `${origin}: ${reader.name} on ${reader.recorded_on}, ${hardReader.name} on ${hardReader.recorded_on} · extraction prompt ${router.prompt_version}`,
  );
}

async function loadRouter() {
  const path = view.fixture ? ROUTER_PREVIEW.fixture : ROUTER_PREVIEW.live;
  try {
    const response = await fetch(path);
    if (!response.ok) throw new Error(`status ${response.status}`);
    renderRouter(await response.json());
  } catch (problem) {
    byId("router").hidden = false;
    setText("router-reason", `The router preview could not be read: ${path} (${problem.message}).`);
  }
}

// --- loading and running the sample -------------------------------------------------------------

// GET /api/sample and GET /api/providers (agreed with D5), or their committed stand-ins in fixture mode.
async function readJson(name) {
  const path = view.fixture ? FIXTURE_STANDINS[name] : API[name];
  const headers = view.fixture ? {} : { Accept: "application/json", [TOKEN_HEADER]: token() };
  const response = await fetch(path, { headers });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.reason || `status ${response.status}`);
  return body;
}

async function loadSample(scroll = true) {
  setText("reason-load-sample", "Loading the sample…");
  try {
    const [loaded, offered] = await Promise.all([readJson("sample_view"), readJson("providers")]);
    view.loadedSample = loaded;
    view.offered = offered;
  } catch (problem) {
    setText("reason-load-sample", `The sample could not be loaded: ${problem.message}.`);
    return;
  }
  setText("reason-load-sample", "");
  view.sampleKey = ""; // draw it now, even if a snapshot already showed the same sample
  byId("sample-run").hidden = false;
  if (view.latest) renderSample(view.latest);
  renderChoice();
  if (scroll) byId("sample").scrollIntoView({ block: "start" });
}

// Every option is shown; one that cannot be used now is disabled with the server's reason.
function renderChoice() {
  const offered = view.offered;
  if (!offered) return;
  const options = [...document.querySelectorAll('input[name="provider"]')];
  for (const input of options) {
    const availability = offered.providers[input.value];
    input.disabled = !availability.available;
    input.closest("label").classList.toggle("choice__option--off", !availability.available);
    setText(`reason-provider-${input.value}`, availability.available ? "" : `Not available: ${availability.reason}.`);
  }
  const checked = options.find((input) => input.checked && !input.disabled);
  if (!checked) {
    const fallback = options.find((input) => input.value === offered.default && !input.disabled);
    if (fallback) fallback.checked = true;
  }
  const sampleReadable = ["replay", "live"].some((name) => offered.providers[name].available);
  setText(
    "sample-run-none",
    sampleReadable
      ? ""
      : "The sample needs the recorded answers or your own key; the offline double runs made-up invoices instead.",
  );
}

async function runSample() {
  setText("sample-run-error", "");
  if (view.fixture) {
    setText("sample-run-error", "Fixture mode: actions are not sent.");
    return;
  }
  try {
    view.offered = await readJson("providers"); // it may have changed: live calls can run out
  } catch (problem) {
    setText("sample-run-error", `The choices could not be checked: ${problem.message}.`);
    return;
  }
  renderChoice();
  const chosen = document.querySelector('input[name="provider"]:checked');
  if (!chosen || chosen.disabled) {
    setText("sample-run-error", "Choose one of the available options.");
    return;
  }
  const options = {
    method: "POST",
    headers: { [TOKEN_HEADER]: token(), "Content-Type": "application/json" },
    body: JSON.stringify({ ...formValues(), provider: chosen.value }),
  };
  try {
    const response = await fetch(API.start, options);
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      setText("sample-run-error", body.reason || `Refused (${response.status}).`);
      return;
    }
  } catch {
    setText("sample-run-error", "The dashboard server did not answer.");
    return;
  }
  byId("sample-run").hidden = true; // the run's own snapshot takes over from here
  if (chosen.value === "double") view.loadedSample = null; // made-up invoices: no sample to show
}

// --- the guided tour: four steps, one obvious action at a time ---------------------------------

// Every step is read from the snapshot itself (DEMO-PLAN's contract, unchanged): the phase, and
// whether this run's events include a break yet. Nothing here decides what happened; the
// narrator puts the newest event into plain words, and the freeze's ending is always the
// session's own measured sentence.

// The events that mean the visitor broke something (a kill begins with its pause).
const BREAK_EVENTS = new Set(["paused", "killed", "frozen", "database_cut"]);
// Each break button and the event that says it fired.
const BREAKS = { kill: "killed", freeze: "frozen", cut_database: "database_cut" };

// The newest event in plain words. A kind left out here (the freeze's thawed, fenced and stalled
// endings among them) is shown in the session's own words.
const NARRATOR = {
  submitted: () => "The job is in the queue. The workers are taking batches.",
  paused: () => "Every worker stops for a moment while the kill picks one that isn't in the middle of a model call.",
  killed: (snapshot) => killedLine(snapshot),
  lease_expired: () =>
    "A lease ran out: nobody renewed it, so the database will hand that batch to another worker.",
  revoked: () => "The database took the batch back. Its tile shows ↻ until another worker claims it.",
  replaced: (snapshot, event) => replacedLine(event),
  restarted: () => "A replacement worker started, so there are as many workers as before.",
  frozen: (snapshot) => frozenLine(snapshot),
  database_cut: () => "The database connections are cut for about 5 s. The workers wait and retry.",
  database_back: () => "The database is back. The workers reconnect and carry on.",
  completed_after_cut: () => "The first batch after the outage just finished: the work goes on.",
  job_finished: () => "Every batch is done. Checking the results…",
};

// The checks' names in plain words; any other check is shown by its own name.
const CHECK_WORDS = {
  no_lost_tasks: "No batch was lost",
  no_duplicate_results: "No result was recorded twice",
  no_duplicate_calls: "No model call was made twice for the same item",
  cli_status: "orqestra job status agrees",
  cli_summary: "orqestra job summary agrees with the known answers",
  cli_usage: "orqestra job usage agrees with the calls made",
  completed_after_cut: "Work completed after the database came back",
};

function stepOf(snapshot) {
  switch (snapshot.phase) {
    case "idle":
    case "failed":
      return 1;
    case "starting":
    case "running":
      return runEvents(snapshot).some((event) => BREAK_EVENTS.has(event.kind)) ? 3 : 2;
    case "stopping":
    case "finished":
      return 4;
    default:
      return 1;
  }
}

// This run's events: from its submission on (the log keeps earlier runs' events too).
// This run's events: from its submission on. The snapshot keeps only the last MAX_EVENTS, so a
// long run (many documents, many breaks) can push its `submitted` event out: the first id seen
// for a run_id is remembered, and a page that opens late falls back to the events after the
// last reset.
function runEvents(snapshot) {
  if (!snapshot.run_id) return [];
  const first = runStartId(snapshot);
  return snapshot.events.filter((event) => event.id >= first);
}

function runStartId(snapshot) {
  const events = snapshot.events;
  const newest = events.reduce((high, event) => Math.max(high, event.id), 0);
  const known = view.runStart;
  // The same run, and the server has not restarted its numbering: keep what was seen first.
  if (known && known.runId === snapshot.run_id && newest >= known.firstId) return known.firstId;
  const submitted = events.filter((event) => event.kind === "submitted").at(-1);
  const reset = events.filter((event) => event.kind === "reset").at(-1);
  let firstId = 0;
  if (submitted) firstId = submitted.id;
  else if (reset) firstId = reset.id + 1;
  view.runStart = { runId: snapshot.run_id, firstId };
  return firstId;
}

// The events since the last reset (all of them, before the first one).
function sinceReset(snapshot) {
  const reset = snapshot.events.filter((event) => event.kind === "reset").at(-1);
  return reset ? snapshot.events.filter((event) => event.id > reset.id) : snapshot.events;
}

function cardsIn(snapshot, state) {
  return snapshot.cards.filter((card) => card.state === state);
}

function leaseLeft(card) {
  if (!card || !card.lease) return null;
  const elapsed = view.fixture ? 0 : (performance.now() - view.received) / 1000;
  return Math.max(0, Math.round(card.lease.seconds_left - elapsed));
}

function killedLine(snapshot) {
  const card = cardsIn(snapshot, "killed").at(-1);
  const who = card ? `Worker ${card.number}` : "A worker";
  const left = leaseLeft(card);
  if (left === null || left <= 0) {
    return `${who} is gone. Once its lease runs out, another worker picks up its invoices. Watch for the tile marked ↻.`;
  }
  return `${who} is gone. In about ${left} s its lease runs out and another worker picks up its invoices. Watch for the tile marked ↻.`;
}

function frozenLine(snapshot) {
  const card = cardsIn(snapshot, "frozen").at(-1);
  const who = card ? `Worker ${card.number}` : "A worker";
  return `${who} is frozen, like a laptop that hangs. Its lease runs out while it sleeps, and another worker takes its batch over.`;
}

function replacedLine(event) {
  const by = /started by (worker \d+)/.exec(event.text);
  const who = by ? by[1][0].toUpperCase() + by[1].slice(1) : "Another worker";
  return `${who} took the batch over. The old worker can no longer write to it.`;
}

function narrate(snapshot) {
  const events = runEvents(snapshot);
  if (events.length === 0) return null;
  const event = events.reduce((newest, next) => (next.id > newest.id ? next : newest));
  const words = NARRATOR[event.kind];
  const text = words ? words(snapshot, event) : event.text;
  let when = "";
  if (snapshot.db_now && event.at) {
    const ago = Math.round((Date.parse(snapshot.db_now) - Date.parse(event.at)) / 1000);
    when = ago <= 1 ? "now" : `${number(ago)} s ago`;
  }
  return { when, text };
}

function sampleCount(snapshot) {
  return snapshot.sample ? snapshot.sample.documents.length : 0;
}

// How far the run is: the sample's documents for a sample run, otherwise the job's batches.
function progressOf(snapshot) {
  if (snapshot.sample && snapshot.results) {
    const total = sampleCount(snapshot);
    return { done: snapshot.results.processed, total, label: `${number(snapshot.results.processed)} of ${number(total)} invoices done` };
  }
  const job = snapshot.job;
  if (!job) return { done: 0, total: 0, label: "Starting the workers…" };
  const done = job.counts.succeeded || 0;
  return { done, total: job.tasks, label: `${number(done)} of ${number(job.tasks)} batches done` };
}

function aliveWorkers(snapshot) {
  return snapshot.cards.filter((card) => ["running", "idle", "paused"].includes(card.state)).length;
}

function honestyShort(snapshot) {
  const words = {
    double: "offline double, no model is called",
    replay: "recorded answers, no live calls",
    live: "live model calls with your own key, counted and capped",
  };
  const parts = ["Real engine, real PostgreSQL, real worker processes", words[snapshot.provider]];
  if (snapshot.results && snapshot.results.cost_basis === "estimated") parts.push("costs estimated");
  return parts.join(" · ");
}

function renderSteps(step) {
  for (const item of document.querySelectorAll("#steps .step")) {
    const n = Number(item.dataset.step);
    item.classList.toggle("step--done", n < step);
    item.classList.toggle("step--now", n === step);
    item.querySelector(".step__n").textContent = n < step ? "✓" : String(n);
    if (n === step) item.setAttribute("aria-current", "step");
    else item.removeAttribute("aria-current");
  }
}

function renderStart(snapshot) {
  const action = snapshot.actions.start;
  const button = byId("guide-start-button");
  const failed = snapshot.phase === "failed";
  const failure = failed ? sinceReset(snapshot).filter((event) => event.kind === "failed_start").at(-1) : null;
  const warning = byId("guide-start-failed");
  warning.hidden = !failed;
  warning.textContent = failed ? `The last start failed: ${failure ? failure.text : "see the event log under Advanced"}.` : "";
  button.textContent = failed ? "Try again" : "Start the demo";
  button.disabled = !action.allowed;
  setText("guide-start-reason", action.allowed ? "" : action.reason || "");
  const offered = view.offered;
  let promise = "";
  if (offered && offered.default === "double") {
    promise = `Processes ${number(snapshot.caps.invoices_default)} synthetic invoices with the offline double · no model is called`;
  } else if (offered) {
    promise = "Reads the company's invoices with recorded answers, replayed through the real engine · no live model calls";
  }
  setText("guide-start-promise", promise);
}

function renderRun(snapshot, step) {
  const sampled = Boolean(snapshot.sample);
  const alive = aliveWorkers(snapshot);
  setText("guide-run-kicker", `Step ${step} of 4`);
  if (step === 3) {
    setText("guide-run-title", "Break it");
    setText("guide-run-say", "Each break does something real to a running worker or to the database, and the engine has to recover on its own. Try another, or watch it recover.");
  } else {
    const what = sampled ? `${number(sampleCount(snapshot))} invoices` : snapshot.job ? `${number(snapshot.job.invoices)} invoices` : "The invoices";
    setText("guide-run-title", `${what} are being read by ${number(alive)} ${alive === 1 ? "worker" : "workers"}`);
    setText("guide-run-say", "Each worker takes a batch from the queue, reads it, and records each answer in PostgreSQL. Tiles turn orange as batches finish.");
  }
  const progress = progressOf(snapshot);
  byId("guide-progress-fill").style.transform = `scaleX(${progress.total ? progress.done / progress.total : 0})`;
  setText("guide-progress", progress.label);
  setText("guide-workers", snapshot.job ? `${number(alive)} workers · batches of ${number(snapshot.job.batch)}` : "");

  // The breaks come as soon as a worker is running, so even a short run leaves time to act.
  const running = cardsIn(snapshot, "running").length > 0;
  byId("guide-breaks").hidden = !(step === 3 || running);
  setText("guide-breaks-title", step === 3 ? "Try another" : "Try to break it now");
  const fired = new Set(runEvents(snapshot).map((event) => event.kind));
  for (const [name, kind] of Object.entries(BREAKS)) {
    const action = snapshot.actions[name];
    byId(`guide-${name}`).disabled = !action.allowed;
    setText(`guide-reason-${name}`, action.allowed ? "" : action.reason || "");
    byId(`break-${name}`).classList.toggle("break--done", fired.has(kind));
    byId(`break-${name}-done`).hidden = !fired.has(kind);
  }
}

function checkNamed(reports, name) {
  return reports ? reports.checks.find((check) => check.name === name) : undefined;
}

// A figure the checks vouch for: "0" only when they passed, never a number they don't give.
function vouched(reports, names) {
  const checks = names.map((name) => checkNamed(reports, name));
  if (!reports || checks.some((check) => check === undefined)) return { value: "…", note: null };
  if (checks.every((check) => check.passed)) return { value: "0", note: null };
  return { value: "!", note: "check failed: see the full reports" };
}

function renderResult(snapshot) {
  const reports = snapshot.reports;
  const events = runEvents(snapshot);
  const broke = events.some((event) => BREAK_EVENTS.has(event.kind));
  const lost = vouched(reports, ["no_lost_tasks"]);
  const duplicated = vouched(reports, ["no_duplicate_results", "no_duplicate_calls"]);
  let title = "Checking the results…";
  if (snapshot.phase === "stopping") title = "Wrapping up…";
  else if (lost.value === "0" && duplicated.value === "0") title = "Nothing was lost";
  else if (lost.value === "!" || duplicated.value === "!") title = "Something didn't add up";
  setText("guide-result-title", title);
  byId("guide-result-unbroken").hidden = broke || snapshot.phase !== "finished";

  if (snapshot.sample && snapshot.results) {
    setText("outcome-exact", `${number(snapshot.results.exact)} / ${number(sampleCount(snapshot))}`);
    setText("outcome-exact-label", "invoices read exactly right");
  } else if (snapshot.job) {
    setText("outcome-exact", `${number(snapshot.job.counts.succeeded || 0)} / ${number(snapshot.job.tasks)}`);
    setText("outcome-exact-label", "batches done");
  }
  setText("outcome-lost", lost.value);
  setText("outcome-lost-label", lost.note || "lost");
  setText("outcome-duplicated", duplicated.value);
  setText("outcome-duplicated-label", duplicated.note || "duplicated");

  const list = byId("outcome-checks");
  list.replaceChildren();
  const happened = [];
  if (events.some((event) => event.kind === "killed")) {
    happened.push(events.some((event) => event.kind === "replaced") ? "You killed a worker, and another worker finished its batch" : "You killed a worker");
  }
  const ending = events.filter((event) => ["thawed", "fenced", "stalled"].includes(event.kind)).at(-1);
  if (ending) happened.push(ending.text);
  else if (events.some((event) => event.kind === "frozen")) happened.push("You froze a worker");
  if (events.some((event) => event.kind === "database_cut")) happened.push("You cut the database for a few seconds");
  for (const line of happened) {
    const item = el("li", "outcome__done");
    item.append(el("span", "mark", "•"), el("span", null, ` ${line}`));
    list.append(item);
  }
  for (const check of reports ? reports.checks : []) {
    const item = el("li");
    item.append(tick(check.passed), el("span", null, ` ${CHECK_WORDS[check.name] || check.name.replaceAll("_", " ")}`));
    list.append(item);
  }

  const cost = snapshot.results
    ? costPhrase(snapshot.results.cost_run, snapshot.results.cost_basis, snapshot.results.cost_note)
    : "";
  setText(
    "outcome-cost",
    cost
      ? cost[0].toUpperCase() + cost.slice(1)
      : snapshot.provider === "double"
        ? "No model calls: the offline double answers in place of a model, so there is no cost."
        : "",
  );
  const again = byId("guide-again");
  again.textContent = broke || snapshot.phase !== "finished" ? "Run it again" : "Run it again and break something";
  again.disabled = !snapshot.actions.reset.allowed;
  setText("guide-again-reason", snapshot.actions.reset.allowed ? "" : snapshot.actions.reset.reason || "");
}

function renderCompany(snapshot) {
  // A double run reads made-up invoices: the company card belongs to the sample's runs only,
  // and to the page before a run, when the visitor is choosing.
  const before = snapshot.phase === "idle" || snapshot.phase === "failed";
  const sample = snapshot.sample ?? (before ? view.loadedSample : null);
  byId("guide-company").hidden = !sample;
  if (!sample) return;
  setText("guide-company-notice", sample.notice);
  setText("guide-company-name", sample.company.name);
  setText("guide-company-description", sample.company.description);
}

function renderGuide(snapshot) {
  const step = stepOf(snapshot);
  renderSteps(step);
  setText("honesty-short", honestyShort(snapshot));
  byId("guide-start").hidden = step !== 1;
  byId("guide-run").hidden = !(step === 2 || step === 3);
  byId("guide-result").hidden = step !== 4;
  byId("live").hidden = step === 1;
  if (step === 1) renderStart(snapshot);
  else if (step === 4) renderResult(snapshot);
  else renderRun(snapshot, step);
  // The narrator speaks while there is something to watch; the result card speaks for step 4.
  const line = step === 2 || step === 3 || snapshot.phase === "stopping" ? narrate(snapshot) : null;
  byId("narrator").hidden = !line;
  if (line) {
    setText("narrator-when", line.when);
    setText("narrator-text", line.text);
  }
  renderCompany(snapshot);
  if (view.restartPending && snapshot.phase === "idle") {
    view.restartPending = false;
    startRun("guide-start-error");
  }
}

// Start the demo: the default provider (recorded answers once they exist), through the same
// POST /api/run as every start (D5, D10).
async function startRun(errorId) {
  setText(errorId, "");
  if (view.fixture) {
    setText(errorId, "Fixture mode: actions are not sent.");
    return;
  }
  try {
    view.offered = await readJson("providers"); // it may have changed since the page opened
  } catch (problem) {
    setText(errorId, `The options could not be checked: ${problem.message}.`);
    return;
  }
  renderChoice();
  const options = {
    method: "POST",
    headers: { [TOKEN_HEADER]: token(), "Content-Type": "application/json" },
    body: JSON.stringify({ ...formValues(), provider: view.offered.default }),
  };
  try {
    const response = await fetch(API.start, options);
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      setText(errorId, body.reason || `Refused (${response.status}).`);
    }
  } catch {
    setText(errorId, "The dashboard server did not answer.");
  }
}

// Run it again: reset (POST /api/reset), then start once the snapshot says the page is idle.
async function runAgain() {
  setText("guide-again-error", "");
  if (view.fixture) {
    setText("guide-again-error", "Fixture mode: actions are not sent.");
    return;
  }
  const options = {
    method: "POST",
    headers: { [TOKEN_HEADER]: token(), "Content-Type": "application/json" },
    body: JSON.stringify({}),
  };
  try {
    const response = await fetch(API.reset, options);
    if (!response.ok) {
      const body = await response.json().catch(() => ({}));
      setText("guide-again-error", body.reason || `Refused (${response.status}).`);
      return;
    }
  } catch {
    setText("guide-again-error", "The dashboard server did not answer.");
    return;
  }
  view.restartPending = true;
}

function openDetails(id) {
  const details = byId(id);
  details.open = true;
  details.scrollIntoView({ block: "start" });
}

// --- the loop --------------------------------------------------------------------------------

function render(snapshot) {
  view.latest = snapshot;
  view.received = performance.now();
  prepareForm(snapshot.caps);
  renderHeader(snapshot);
  renderActions(snapshot);
  renderDatabase(snapshot);
  renderWorkers(snapshot);
  renderTiles(snapshot);
  renderEvents(snapshot);
  renderReports(snapshot);
  renderSample(snapshot);
  renderGuide(snapshot);
}

async function poll() {
  try {
    const response = await fetch(API.state, { headers: { Accept: "application/json" } });
    if (!response.ok) throw new Error(String(response.status));
    render(await response.json());
    setText("connection", "");
  } catch {
    setText("connection", "Connection to the dashboard server lost; retrying.");
  }
  window.setTimeout(poll, POLL_MS);
}

async function loadFixture() {
  const path = FIXTURES[fixtureName];
  if (!path) {
    setText("connection", `Unknown fixture "${fixtureName}": use idle, double, live or finished.`);
    return;
  }
  try {
    const response = await fetch(path);
    if (!response.ok) throw new Error(`status ${response.status}`);
    render(await response.json());
  } catch (problem) {
    setText("connection", `Fixture mode: could not load ${path} (${problem.message}).`);
    return;
  }
  if (params.get("load") === "1") await loadSample(false); // press Load sample data, for screenshots
  const wanted = params.get("doc");
  if (wanted) {
    const button = document.querySelector(`[data-document="${CSS.escape(wanted)}"]`);
    openDocument(wanted, button);
  }
}

function start() {
  for (const button of document.querySelectorAll("[data-action]")) {
    // A guide card's button says where its refusal goes (data-error); the others use #action-error.
    button.addEventListener("click", () => send(button.dataset.action, button.dataset.error || "action-error"));
  }
  byId("document-close").addEventListener("click", closeDocument);
  byId("load-sample").addEventListener("click", () => loadSample());
  byId("sample-run-button").addEventListener("click", runSample);
  byId("guide-start-button").addEventListener("click", () => startRun("guide-start-error"));
  byId("guide-again").addEventListener("click", runAgain);
  byId("guide-company-link").addEventListener("click", (click) => {
    click.preventDefault();
    openDetails("sample-details");
  });
  byId("document-dialog").addEventListener("close", () => {
    view.openDocument = null;
    if (view.returnTo) view.returnTo.focus();
  });
  window.requestAnimationFrame(animateLeases);
  loadRouter();
  loadSample(false); // the company card and the default provider, before anything runs
  if (view.fixture) {
    loadFixture();
  } else {
    poll();
  }
}

start();

// Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
