"""The escalation replay over the committed recordings, and the R0 study's figures pinned.

Synthetic cases are built in the tests by editing a copy of a recording in memory; they are
never written to disk and never used for a figure.
"""

import dataclasses
import json
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from benchmarks import routing_eval
from benchmarks.dashboard.replay import HARD_READER, READER, Model, Recording
from benchmarks.dashboard.sample import document_id, sample_documents
from benchmarks.documents import Kind
from orqestra.calls.escalation import LadderPolicy, ReviewReason, Signal, Status

pytestmark = [pytest.mark.unit, pytest.mark.usefixtures("no_network")]

LADDER = (READER, HARD_READER)
AGREEMENT = frozenset({Signal.FIELD_MISSING, Signal.RULE_FAILED})
type Loaded = tuple[dict[str, Recording], dict[str, Model], str | None]


@pytest.fixture(scope="module")
def loaded() -> Loaded:
    return routing_eval.load_all()


def run(
    loaded: Loaded, policy: LadderPolicy, recordings: dict[str, Recording] | None = None
) -> Any:
    found, models, label = loaded
    return routing_eval.compare(policy, recordings or found, models, cost_label=label)


def edited(
    recording: Recording, key: str, change: Callable[[dict[str, Any]], dict[str, Any] | None]
) -> Recording:
    """A copy of ``recording`` whose reply for ``key`` has its content changed (None: cut off)."""
    reply = recording.replies[key]
    assert reply.content is not None
    content = change(json.loads(reply.content))
    replies = dict(recording.replies)
    replies[key] = dataclasses.replace(
        reply, content=None if content is None else json.dumps(content)
    )
    return dataclasses.replace(recording, replies=replies)


def hard_ids(kind: Kind) -> list[str]:
    return [document_id(d) for d in sample_documents() if d.kind is kind]


# --- the R0 figures, pinned -------------------------------------------------------------------


def test_the_reader_alone_is_exact_on_the_whole_sample(loaded: Loaded) -> None:
    base = run(loaded, LadderPolicy(LADDER))["rung0_only"]
    assert (base["documents"], base["exact"], base["as_expected"]) == (100, 100, 100)
    assert base["cost"]["total"] == "0.0332379"  # R0: $0.0332 for all 100
    assert base["label"] == routing_eval.LABEL
    assert routing_eval.LABEL == "Replay of recorded answers, synthetic sample of 100 documents"


def test_by_default_nothing_escalates_on_todays_recordings(loaded: Loaded) -> None:
    result = run(loaded, LadderPolicy(LADDER))
    assert result["policy"]["escalations"] == {}
    assert result["policy"]["calls"] == {READER: 100}
    assert result["difference"] == {"exact": 0, "as_expected": 0, "cost": "0.0000000"}


def test_agreement_triggers_reconfirm_the_eight_broken_documents_at_a_cost(
    loaded: Loaded,
) -> None:
    result = run(loaded, LadderPolicy(LADDER, agreement_triggers=AGREEMENT))
    policy = result["policy"]
    assert policy["escalations"] == {"field_missing": 4, "rule_failed": 4}
    assert policy["ends"] == {"accepted": 100}  # both rungs agree on every one
    assert policy["calls"] == {HARD_READER: 8, READER: 100}
    assert policy["not_measurable"] == 0
    # R0: $0.0230 + $0.0273 = $0.0503 from per-document figures rounded to 4 places.
    assert result["difference"] == {"exact": 0, "as_expected": 0, "cost": "0.0502700"}
    assert Decimal(result["difference"]["cost"]).quantize(Decimal("0.0001")) == Decimal("0.0503")


# --- what the recordings cannot answer --------------------------------------------------------


def test_a_second_read_at_rung0_is_not_measurable(loaded: Loaded) -> None:
    policy = LadderPolicy(
        LADDER, escalate_on=frozenset({Signal.READS_DISAGREE}), second_read_on_rung0=True
    )
    with pytest.raises(routing_eval.NotMeasurableError, match="not measurable"):
        run(loaded, policy)


def test_a_document_the_next_rung_never_read_is_not_measurable_not_free(loaded: Loaded) -> None:
    recordings = dict(loaded[0])
    clean = hard_ids(Kind.CLEAN)[0]  # the hard reader holds no clean document
    recordings[READER] = edited(recordings[READER], clean, lambda _fields: None)
    compared = run(loaded, LadderPolicy(LADDER), recordings)
    result = compared["policy"]
    assert result["not_measurable"] == 1
    assert result["measured"] == 99
    assert result["calls"] == {READER: 99}
    # The baseline reads the same 99, so the difference has one denominator.
    assert compared["dropped"] == 1
    assert compared["rung0_only"]["documents"] == compared["rung0_only"]["measured"] == 99
    assert compared["difference"]["cost"] == "0.0000000"


def test_a_ladder_route_without_a_model_entry_is_refused_up_front(loaded: Loaded) -> None:
    recordings, models, label = loaded
    without = {role: model for role, model in models.items() if role != HARD_READER}
    with pytest.raises(ValueError, match="models file"):
        routing_eval.compare(LadderPolicy(LADDER), recordings, without, cost_label=label)


# --- synthetic cases, built in memory ---------------------------------------------------------


def test_a_cut_off_reply_climbs_and_the_stronger_read_stands_alone(loaded: Loaded) -> None:
    recordings = dict(loaded[0])
    hard = hard_ids(Kind.ODD_NUMBERS)[0]
    recordings[READER] = edited(recordings[READER], hard, lambda _fields: None)
    result = run(loaded, LadderPolicy(LADDER), recordings)
    assert result["rung0_only"]["exact"] == 99  # the cut-off reply alone goes to review
    assert result["policy"]["escalations"] == {"reply_unusable": 1}
    assert result["policy"]["exact"] == 100
    assert result["difference"]["exact"] == 1


def test_a_stronger_misread_that_passes_the_rules_goes_to_review(loaded: Loaded) -> None:
    recordings = dict(loaded[0])
    broken = hard_ids(Kind.WRONG_TOTAL)[0]

    def make_it_add_up(fields: dict[str, Any]) -> dict[str, Any]:
        total = Decimal(fields["subtotal"]) + Decimal(fields["tax"])
        return {**fields, "total": format(total, ".2f")}

    recordings[HARD_READER] = edited(recordings[HARD_READER], broken, make_it_add_up)
    # The edit is what the test says it is: rung 0 reads the invoice as rejected, and the
    # stronger misread passes every rule.
    rung0 = routing_eval.read_of(0, recordings[READER].replies[broken].content)
    misread = routing_eval.read_of(1, recordings[HARD_READER].replies[broken].content)
    assert rung0.verdict.status is Status.REJECTED
    assert misread.usable
    assert misread.verdict.status is Status.VERIFIED
    result = run(loaded, LadderPolicy(LADDER, agreement_triggers=AGREEMENT), recordings)
    policy = result["policy"]
    assert policy["ends"] == {
        "accepted": 99,
        ReviewReason.READS_DISAGREE_AFTER_ESCALATION.value: 1,
    }
    # The rejected invoice goes to review; the later read never makes it verified.
    assert result["rung0_only"]["statuses"] == {"needs_review": 4, "rejected": 4, "verified": 92}
    assert policy["statuses"] == {"needs_review": 5, "rejected": 3, "verified": 92}
    # The invoice was expected rejected and now needs review: one fewer as expected.
    assert (policy["as_expected"], policy["exact"]) == (99, 99)
    assert result["difference"]["as_expected"] == -1
    assert result["difference"]["exact"] == -1


# --- costs that cannot be known --------------------------------------------------------------


def test_without_a_cost_label_no_cost_is_shown(loaded: Loaded) -> None:
    recordings, models, _label = loaded
    result = routing_eval.compare(
        LadderPolicy(LADDER, agreement_triggers=AGREEMENT), recordings, models, cost_label=None
    )
    for side in ("rung0_only", "policy"):
        cost = result[side]["cost"]
        assert cost["total"] is None
        assert all(value is None for value in cost["by_role"].values())
    assert result["policy"]["cost"]["by_role"] == {HARD_READER: None, READER: None}
    assert result["difference"]["cost"] is None


def test_a_role_without_a_price_is_unknown_never_free(loaded: Loaded) -> None:
    recordings, models, label = loaded
    unpriced = {**models, HARD_READER: dataclasses.replace(models[HARD_READER], price=None)}
    result = routing_eval.compare(
        LadderPolicy(LADDER, agreement_triggers=AGREEMENT), recordings, unpriced, cost_label=label
    )
    assert result["rung0_only"]["cost"]["total"] == "0.0332379"  # it never reached the role
    cost = result["policy"]["cost"]
    assert cost["by_role"][HARD_READER] is None
    assert cost["by_role"][READER] == "0.0332379"
    assert cost["total"] is None
    assert result["difference"]["cost"] is None


def test_a_ladder_route_that_is_not_a_recording_role_is_refused(loaded: Loaded) -> None:
    with pytest.raises(ValueError, match="recording roles"):
        run(loaded, LadderPolicy((READER, "expert")))


def test_the_command_prints_the_comparison(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    path = tmp_path / "policy.json"
    path.write_text(json.dumps({"ladder": list(LADDER)}), encoding="utf-8")
    assert routing_eval.main(["--policy", str(path)]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["label"] == routing_eval.LABEL
    assert printed["policy"]["escalations"] == {}


def test_the_command_refuses_what_is_not_measurable(
    capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    path = tmp_path / "policy.json"
    policy = {
        "ladder": list(LADDER),
        "escalate_on": ["reads_disagree"],
        "second_read_on_rung0": True,
    }
    path.write_text(json.dumps(policy), encoding="utf-8")
    assert routing_eval.main(["--policy", str(path)]) == 2
    assert "not measurable" in capsys.readouterr().err


# Copyright (c) 2026 Sanad Hamad. All rights reserved. See LICENSE.
