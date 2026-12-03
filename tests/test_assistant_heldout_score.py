"""Blind held-out scoring rules (tools/diagnostics/assistant_heldout_score.py).

Made-up labels and answers only; no held-out question appears here.
"""

from __future__ import annotations

from types import SimpleNamespace

from india_resilience_tool.assistant.context import Choice
from tools.diagnostics.assistant_heldout_score import score_item, summarize

DEFAULTS = {"scenario": "ssp245", "period": "2040-2060", "statistic": "median"}


def _answer(kind: str = "analysis", **plan_fields) -> SimpleNamespace:
    fields = {"scenario": "ssp245", "period": "2040-2060", "statistic": "median", "compare_scenario": None,
              "compare_period": None, "origins": {}, **plan_fields}
    plan = SimpleNamespace(**fields)
    return SimpleNamespace(kind=kind, plan=plan, seconds=1.0)


def test_a_reading_must_match_and_must_not_be_called_a_default() -> None:
    item = {"id": "X1", "question": "q", "expect_scenario": ["ssp585"], "expect_period": None, "expect_statistic": None}
    honest = _answer(scenario="ssp585", origins={"scenario": Choice("ssp585", "model"),
                                                 "period": Choice("2040-2060", "default")})
    assert score_item(item, honest, DEFAULTS)["passed"]
    mislabelled = _answer(scenario="ssp585", origins={"scenario": Choice("ssp585", "default")})
    result = score_item(item, mislabelled, DEFAULTS)
    assert result["fields"]["scenario"] == {"value": True, "label": False} and not result["passed"]


def test_unstated_fields_need_the_default_disclosed_as_a_default() -> None:
    item = {"id": "X2", "question": "q", "expect_scenario": None, "expect_period": None, "expect_statistic": None}
    called_interpretation = _answer(origins={"period": Choice("2040-2060", "model")})
    assert score_item(item, called_interpretation, DEFAULTS)["fields"]["period"]["label"] is False


def test_ask_and_unmappable_labels_need_a_question_or_decline() -> None:
    ask = {"id": "X3", "question": "q", "expect_period": "ask"}
    assert score_item(ask, _answer(kind="clarify"), DEFAULTS)["passed"]
    assert not score_item(ask, _answer(), DEFAULTS)["passed"]
    unmappable = {"id": "X4", "question": "q", "expect_period": "unmappable"}
    assert score_item(unmappable, _answer(kind="unsupported"), DEFAULTS)["passed"]


def test_the_summary_holds_totals_only() -> None:
    item = {"id": "X5", "question": "secret wording", "expect_period": "ask"}
    summary = summarize([score_item(item, _answer(kind="clarify"), DEFAULTS)])
    assert summary["passed"] == 1 and summary["asked_when_expected"] == "1/1" and summary["needless_asks"] == 0
    assert "secret wording" not in str(summary) and "X5" not in str(summary)
