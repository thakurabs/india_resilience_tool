"""CHG-1118: scripted checks for the wave 2 conversation labels."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from tools.diagnostics.assistant_tuning_score import score_answer
from tools.diagnostics.assistant_wave2_checks import (
    derived_mode, expected_modes, number_allowed, numbers_in, questions_so_far, wave2_checks)

WAVE2_SET = Path(__file__).resolve().parents[1] / "assistant" / "evaluations" / "conversation_wave2_v1.json"


def _answer(kind: str = "analysis", text: str = "", **fields) -> SimpleNamespace:
    plan = SimpleNamespace(task=fields.pop("task", "profile"), metrics=[], places=[], origins={},
                           unsupported_category=fields.pop("category", None), level="district")
    return SimpleNamespace(kind=kind, text=text, plan=plan, seconds=1.0, stats={}, briefing=None, table=None, trace=[],
                           **fields)


def test_restate_is_read_as_answer_after_the_first_answer() -> None:
    # Decision Q3 (2026-12-10): restate only on the first answer of a goal-only conversation.
    item = {"expect_mode": ["restate"]}
    assert expected_modes(item, ["clarify"]) == ["restate"]
    assert expected_modes(item, ["clarify", "analysis"]) == ["answer"]


def test_questions_are_counted_since_the_last_answer() -> None:
    assert questions_so_far(["clarify", "clarify"], "clarify") == 3
    assert questions_so_far(["clarify", "analysis", "clarify"], "analysis") == 1


def test_a_restatement_must_appear_in_the_visible_text() -> None:
    shown = _answer(text="Here is what I understood: heat in Nagpur. ...", restate={"text": "heat in Nagpur"})
    hidden = _answer(text="Values rise.", restate={"text": "heat in Nagpur"})
    assert derived_mode(shown) == "restate" and derived_mode(hidden) == "answer"


def test_a_question_about_a_settled_slot_fails() -> None:
    item = {"settled": ["place", "hazard"], "expect_mode": ["guided_question"]}
    again = _answer(kind="clarify", question_slot="hazard", options=[])
    narrower = _answer(kind="clarify", question_slot="hazard_detail", options=[])
    assert wave2_checks(item, again, [], [])["settled_ok"] is False
    assert wave2_checks(item, narrower, [], [])["settled_ok"] is True


def test_numbers_match_after_rounding_and_years_are_ignored() -> None:
    assert numbers_in("from about 70 nights in 1990-2010 to 114.7 by 2050") == ["70", "114.7"]
    assert number_allowed("70", [69.6]) and number_allowed("114.7", [114.66])
    assert not number_allowed("75", [69.6])


def test_bracketed_codes_fail_the_visible_text() -> None:
    item = {"expect_mode": ["answer"]}
    assert wave2_checks(item, _answer(text="Unusually Hot Days (TX90p) rise."), [], [])["no_codes_ok"] is False
    assert wave2_checks(item, _answer(text="Unusually hot days rise."), [], [])["no_codes_ok"] is True
    glossed = "Peak heat stress in the sun (WBGT, which combines heat, humidity, sun and wind) rises."
    assert wave2_checks(item, _answer(text=glossed), [], [])["no_codes_ok"] is True


def test_every_wave2_item_scores_without_error() -> None:
    items = json.loads(WAVE2_SET.read_text(encoding="utf-8"))["questions"]
    for item in items:
        result = score_answer(item, _answer(), None, ["clarify"] * len(item.get("setup") or []), [])
        assert "wave2" in result and result["wave2"]["mode_ok"] is not None


def test_snapshot_only_plans_skip_disclosure() -> None:
    # User decision 2026-12-13 (W2-60..62): a present-day flood snapshot has no scenario, period or statistic.
    item = {"expect_mode": ["answer"], "expect_disclosure": ["scenario", "period", "statistic"]}
    snapshot = _answer(task="compare_places")
    snapshot.plan.snapshot = True
    projected = _answer(task="compare_places")
    assert wave2_checks(item, snapshot, [], [])["disclosure_ok"] is None
    assert wave2_checks(item, projected, [], [])["disclosure_ok"] is False
