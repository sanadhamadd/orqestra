"""Escalation policies replayed on recorded answers: ``python -m benchmarks.routing_eval``.

Nothing here calls a model, opens a socket, reads a key or touches a database. Each read
goes through the real OpenRouter adapter on ``ReplayTransport``, which answers from the
committed recordings (``benchmarks/dashboard/recordings``); the reply is then parsed and
judged by the extraction workload's own checks, and ``orqestra.calls.escalation`` decides
each next step. A ladder's routes are recording roles: ``reader`` first, ``hard_reader``
next.

What the figures are, and are not:
- **A replay of recorded answers on the 100-document synthetic sample,** labelled so. Each
  document was read once per role; a second read is not recorded, so a policy that reads
  twice at rung 0 (``reads_disagree``) is refused as not measurable.
- **A document the next rung's recording does not hold is not measurable.** It is counted
  as such, never scored and never costed as zero. The hard reader's recording holds only
  the 18 hard documents.
- **Costs are estimated** from each reply's tokens at the model's published price, with
  ``models.json``'s label, as the dashboard's router preview does. Without a price or a
  label, no cost is shown.
- **A comparison uses one set of documents.** The policy is run first; the rung-0-only
  baseline is then run on the documents the policy could measure, so every difference has
  one denominator, and the documents left out are reported (``dropped``).
- A document is exact when its final status is the expected one and every field of the
  last usable read is right, the dashboard's rule.
"""

import argparse
import json
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from benchmarks import extract
from benchmarks.dashboard.replay import (
    HARD_READER,
    READER,
    ROLES,
    Model,
    Recording,
    ReplayTransport,
    load_cost_label,
    load_models,
    load_recording,
    recording_path,
)
from benchmarks.dashboard.sample import document_id, sample_documents
from benchmarks.documents import Document
from benchmarks.live import DRY_RUN_CREDENTIAL
from orqestra.calls.escalation import (
    Accept,
    LadderPolicy,
    Read,
    Signal,
    Status,
    Verdict,
    parse_ladder_policy,
    run_item,
)
from orqestra.providers.openrouter import (
    ExtractionReport,
    ExtractionRequest,
    OpenRouterConfig,
    OpenRouterProvider,
)

LABEL = "Replay of recorded answers, synthetic sample of 100 documents"
CALL_TIMEOUT = timedelta(seconds=30)
REPLY_CAP = 9  # calls per route per document: never binding in a replay


class NotMeasurableError(ValueError):
    """The recordings cannot answer this question."""


class _NotRecorded(Exception):  # noqa: N818 - internal: one document, one rung
    pass


@dataclass(frozen=True, slots=True)
class _Call:
    role: str
    report: ExtractionReport


def _no_sleep(_seconds: float) -> None:
    return None


class RecordedLadder:
    """Reads one document at one rung from that rung's recording, through the real adapter."""

    def __init__(self, recordings: Mapping[str, Recording]) -> None:
        self._recordings = dict(recordings)
        self._providers = {
            role: OpenRouterProvider(
                OpenRouterConfig(
                    credential=SecretStr(DRY_RUN_CREDENTIAL),
                    route_models={role: recording.model},
                ),
                ReplayTransport(recording, sleep=_no_sleep),
            )
            for role, recording in self._recordings.items()
        }

    def read(self, role: str, document: Document, rung: int, calls: list[_Call]) -> Read:
        recording = self._recordings.get(role)
        if recording is None or document_id(document) not in recording.replies:
            raise _NotRecorded
        report = self._providers[role].extract(
            ExtractionRequest(route_id=role, document=document.text, timeout=CALL_TIMEOUT)
        )
        calls.append(_Call(role, report))
        return read_of(rung, report.content)


def read_of(rung: int, content: str | None) -> Read:
    """A reply as the extraction workload's checks see it, as an escalation ``Read``."""
    parsed = extract.parse_reply(content)
    judgement = extract.judge(parsed)
    verdict = Verdict(
        Status(judgement.status.value),
        None if judgement.reason is None else judgement.reason.value,
    )
    if isinstance(parsed, extract.Unusable):
        return Read(rung, frozenset({Signal.REPLY_UNUSABLE}), {}, verdict)
    signals: set[Signal] = set()
    if judgement.reason is extract.Reason.FIELD_MISSING:
        signals.add(Signal.FIELD_MISSING)
    if verdict.status is Status.REJECTED:
        signals.add(Signal.RULE_FAILED)
    fields = {name: json.dumps(value, sort_keys=True) for name, value in parsed.as_json().items()}
    return Read(rung, frozenset(signals), fields, verdict)


def _fields(read: Read) -> dict[str, Any] | None:
    if not read.usable:
        return None
    return {name: json.loads(text) for name, text in read.checked_fields.items()}


def evaluate(
    policy: LadderPolicy,
    recordings: Mapping[str, Recording],
    models: Mapping[str, Model],
    documents: Sequence[Document] | None = None,
    *,
    cost_label: str | None,
) -> dict[str, Any]:
    """``policy`` run over the documents on the recorded answers; see the module docstring."""
    return _evaluate(policy, recordings, models, documents, cost_label=cost_label)[0]


def _evaluate(
    policy: LadderPolicy,
    recordings: Mapping[str, Recording],
    models: Mapping[str, Model],
    documents: Sequence[Document] | None,
    *,
    cost_label: str | None,
) -> tuple[dict[str, Any], list[Document]]:
    """The figures, and the documents that were measurable."""
    if policy.second_read_on_rung0:
        msg = "a second read at rung 0 is not recorded: reads_disagree is not measurable"
        raise NotMeasurableError(msg)
    if not set(policy.ladder) <= set(ROLES):
        msg = "a ladder's routes must be recording roles"
        raise ValueError(msg)
    if not set(policy.ladder) <= set(models):
        msg = "every route of the ladder needs an entry in the models file"
        raise ValueError(msg)
    ladder = RecordedLadder({role: recordings[role] for role in policy.ladder})
    every = list(documents if documents is not None else sample_documents())
    escalations: Counter[str] = Counter()
    ends: Counter[str] = Counter()
    statuses: Counter[str] = Counter()
    calls: list[_Call] = []
    as_expected = exact = 0
    measured: list[Document] = []
    for document in every:
        made: list[_Call] = []

        def reader(
            rung: int, _n: int, document: Document = document, made: list[_Call] = made
        ) -> Read:
            return ladder.read(policy.ladder[rung], document, rung, made)

        try:
            run = run_item(policy, reader, dict.fromkeys(policy.ladder, REPLY_CAP))
        except _NotRecorded:
            continue
        measured.append(document)
        calls.extend(made)
        escalations.update(step.trigger.value for step in run.escalations)
        if isinstance(run.end, Accept):
            if run.end.verdict != run.reads[-1].verdict:  # pragma: no cover - next_step's rule
                msg = "an accepted verdict must be the latest read's"
                raise RuntimeError(msg)
            status = run.end.verdict.status.value
            ends["accepted"] += 1
        else:
            status = Status.NEEDS_REVIEW.value
            ends[run.end.reason.value] += 1
        statuses[status] += 1
        usable_reads = [read for read in run.reads if read.usable]
        scored = extract.score(
            document.expected, _fields(usable_reads[-1]) if usable_reads else None
        )
        as_expected += status == document.expected_status.value
        exact += status == document.expected_status.value and scored.exact_documents == 1
    costs = _costs(calls, models, cost_label)
    figures = {
        "label": LABEL,
        "policy": {
            "ladder": list(policy.ladder),
            "escalate_on": sorted(policy.escalate_on),
            "agreement_triggers": sorted(policy.agreement_triggers),
        },
        "documents": len(every),
        "measured": len(measured),
        "not_measurable": len(every) - len(measured),
        "escalations": dict(sorted(escalations.items())),
        "ends": dict(sorted(ends.items())),
        "statuses": dict(sorted(statuses.items())),
        "as_expected": as_expected,
        "exact": exact,
        "calls": dict(sorted(Counter(call.role for call in calls).items())),
        "cost": costs,
    }
    return figures, measured


def _costs(
    calls: Sequence[_Call], models: Mapping[str, Model], label: str | None
) -> dict[str, Any]:
    """Estimated cost per role and in total, as exact decimal text; None where unknown."""
    spent: dict[str, Decimal] = {}
    unknown: set[str] = set()
    for call in calls:
        price = models[call.role].price
        if label is None or price is None:
            unknown.add(call.role)
            continue
        cost = price.of(call.report.input_tokens, call.report.output_tokens)
        spent[call.role] = spent.get(call.role, Decimal(0)) + cost
    roles = sorted(set(spent) | unknown)
    total = None if unknown else sum(spent.values(), Decimal(0))
    return {
        "note": label,
        "by_role": {r: None if r in unknown else format(spent[r], "f") for r in roles},
        "total": None if total is None else format(total, "f"),
    }


def compare(
    policy: LadderPolicy,
    recordings: Mapping[str, Recording],
    models: Mapping[str, Model],
    documents: Sequence[Document] | None = None,
    *,
    cost_label: str | None,
) -> dict[str, Any]:
    """``policy`` against reading at rung 0 only, on the same recordings and documents.

    The baseline reads only the documents ``policy`` could measure, so both sides share one
    denominator; ``NotMeasurableError`` if the baseline cannot measure all of them.
    """
    alone = LadderPolicy(policy.ladder[:1], escalate_on=frozenset())
    run, measured = _evaluate(policy, recordings, models, documents, cost_label=cost_label)
    base = evaluate(alone, recordings, models, measured, cost_label=cost_label)
    if base["measured"] != len(measured):  # pragma: no cover - rung 0 is the same route
        msg = "the rung-0 baseline cannot measure every document the policy measured"
        raise NotMeasurableError(msg)
    extra = None
    if base["cost"]["total"] is not None and run["cost"]["total"] is not None:
        extra = format(Decimal(run["cost"]["total"]) - Decimal(base["cost"]["total"]), "f")
    return {
        "label": LABEL,
        "rung0_only": base,
        "policy": run,
        "documents": run["documents"],
        "dropped": run["not_measurable"],
        "difference": {
            "exact": run["exact"] - base["exact"],
            "as_expected": run["as_expected"] - base["as_expected"],
            "cost": extra,
        },
    }


def load_all() -> tuple[dict[str, Recording], dict[str, Model], str | None]:
    """The committed recordings, models and cost label; ``RecordingError`` if any is refused."""
    recordings = {
        role: load_recording(recording_path(role), role) for role in (READER, HARD_READER)
    }
    return recordings, load_models(), load_cost_label()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--policy",
        type=Path,
        help="a ladder policy as JSON (orqestra.calls.escalation); default: reply_unusable only",
    )
    args = parser.parse_args(argv)
    if args.policy is None:
        policy = LadderPolicy((READER, HARD_READER))
    else:
        policy = parse_ladder_policy(json.loads(args.policy.read_text(encoding="utf-8")))
    recordings, models, label = load_all()
    try:
        result = compare(policy, recordings, models, cost_label=label)
    except NotMeasurableError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    print(json.dumps(result, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())

# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
