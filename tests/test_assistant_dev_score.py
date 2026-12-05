"""Development-set scoring (tools/diagnostics/assistant_tuning_score.py, CHG-1077).

Made-up answers; the real development files are only loaded, never run through a model.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from india_resilience_tool.assistant.context import Choice
from tools.diagnostics.assistant_answer_checks import score_field
from tools.diagnostics.assistant_tuning_score import DEFAULT_SETS, ask_with_setup, load_items, score_answer

DEFAULTS = {"scenario": "ssp245", "period": "2040-2060", "statistic": "median"}


def _answer(kind: str = "analysis", **plan_fields) -> SimpleNamespace:
    fields = {"task": "rank", "metrics": [], "scenario": "ssp245", "period": "2040-2060", "statistic": "median",
              "compare_scenario": None, "compare_period": None, "origins": {}, **plan_fields}
    return SimpleNamespace(kind=kind, plan=SimpleNamespace(**fields), seconds=1.0, text="", notes=[], trace=[],
                           stats={"model_calls": 2, "revisions": 0})


def test_an_all_label_needs_every_value_answered() -> None:
    label = {"all": ["ssp585", "ssp245"]}
    assert not score_field(label, "analysis", SimpleNamespace(scenario="ssp585"), "scenario", "ssp245")["value"]
    both = SimpleNamespace(scenario="ssp585", scenarios=["ssp585", "ssp245"])
    assert score_field(label, "analysis", both, "scenario", "ssp245")["value"]


def test_a_wrong_selection_fails_the_question_even_when_task_and_metric_pass() -> None:
    item = {"id": "Z1", "question": "q", "expect_kind": "analysis", "expect_tasks": ["rank"], "expect_metrics": None,
            "expect_period": ["2040-2060"], "category": "time"}
    misread = _answer(period="2020-2040", origins={"period": Choice("2020-2040", "user")})
    result = score_answer(item, misread, DEFAULTS)
    assert result["task_ok"] and result["selection_ok"] is False and not result["passed"]
    assert score_answer(item, _answer(origins={"period": Choice("2040-2060", "model")}), DEFAULTS)["passed"]


def test_the_development_files_load_with_unique_ids_and_known_categories() -> None:
    # Guards the committed sets: a copied question with a repeated id or an unknown category is caught here.
    items = load_items(list(DEFAULT_SETS))
    assert len(items) == len({item["id"] for item in items}) >= 100
    assert {item.get("category", "tuning") for item in items} <= {
        "tuning", "time", "statistic", "baseline", "defaults", "scenario", "no_ask", "follow_up", "combined"}
    assert all(item["question"].strip() for item in items)


def test_a_repeated_id_across_files_is_refused(tmp_path: Path) -> None:
    for name in ("a.json", "b.json"):
        (tmp_path / name).write_text('{"questions": [{"id": "X", "question": "q"}]}', encoding="utf-8")
    with pytest.raises(ValueError, match="appears twice"):
        load_items([tmp_path / "a.json", tmp_path / "b.json"])


def test_setup_turns_are_asked_first_and_their_plan_carries_over() -> None:
    calls = []

    class FakeAssistant:
        def ask(self, question, previous=None, pending=None):
            calls.append((question, previous))
            plan = SimpleNamespace(name=question)
            return SimpleNamespace(kind="analysis", pending=None, remember_plan=lambda prior: plan)

    answer, kinds = ask_with_setup(FakeAssistant(), {"setup": ["first"], "question": "now under high emissions"})
    assert kinds == ["analysis"] and calls[0] == ("first", None)
    assert calls[1][0] == "now under high emissions" and calls[1][1].name == "first"


# ----- label review (CHG-1083): one concept table, kind lists, method subject, number-free options ---------
def test_every_concept_tagged_label_lists_exactly_its_concepts_metrics() -> None:
    # Guards rules A1-A8: the same wording must accept the same metrics in every question.
    import json

    from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS
    from tools.diagnostics.assistant_tuning_score import EVALUATIONS

    concepts = json.loads((EVALUATIONS / "label_concepts.json").read_text(encoding="utf-8"))["concepts"]
    assert all(set(c["metrics"]) <= PERMITTED_METRICS for c in concepts.values())
    mismatched = [item["id"] for item in load_items(list(DEFAULT_SETS)) if item.get("concept")
                  and item.get("expect_metrics") is not None
                  and sorted(item["expect_metrics"]) != sorted(concepts[item["concept"]]["metrics"])]
    unknown = [item["id"] for item in load_items(list(DEFAULT_SETS)) if item.get("concept") and item["concept"] not in concepts]
    assert mismatched == [] and unknown == []


def test_kind_lists_subject_and_number_free_options_are_scored() -> None:
    either = {"id": "Z2", "question": "q", "expect_kind": ["clarify", "unsupported"], "expect_tasks": ["unsupported"]}
    assert score_answer(either, _answer(kind="unsupported", task="unsupported"), DEFAULTS)["passed"]
    assert not score_answer(either, _answer(kind="analysis"), DEFAULTS)["passed"]
    method = {"id": "Z3", "question": "q", "expect_kind": "analysis", "expect_tasks": ["method"],
              "expect_subject": "composite_index"}
    assert not score_answer(method, _answer(task="method", method_subject="published_metric"), DEFAULTS)["passed"]
    assert score_answer(method, _answer(task="method", method_subject="composite_index"), DEFAULTS)["passed"]
    ask = {"id": "Z4", "question": "q", "expect_kind": "clarify", "expect_no_numbers_in_options": True}
    assert not score_answer(ask, _answer(kind="clarify", clarify_options=["at least 50 days"]), DEFAULTS)["passed"]
    assert score_answer(ask, _answer(kind="clarify", clarify_options=["very hot days", "dry spells"]), DEFAULTS)["passed"]


def test_send_backs_are_recorded_with_the_check_behind_each_reason() -> None:
    # CHG-1084 kill criterion: quote-check send-backs must be countable from the results.
    from tools.diagnostics.assistant_tuning_score import send_backs, summarize

    answer = _answer()
    answer.trace = [{"step": "task", "attempt": 1, "errors": [
        'evidence.period "by then" is not in the question: copy the user\'s words exactly, or use null',
        "no words in the question set period 2060-2080: copy the user's words into evidence.period, or set period to null",
        "the user asked for period 2040-2060, not 2020-2040", "a field has the wrong type"]},
        {"step": "explain", "attempt": 1, "problems": ["a number not in the result"]}]
    checks = [b["check"] for b in send_backs(answer)]
    assert checks == ["quote_not_in_question", "no_words_for_value", "contradicts_wording", "other", "other"]
    result = score_answer({"id": "X", "expect_kind": "analysis"}, answer)
    summary = summarize([result])
    assert summary["questions_with_quote_send_back"] == 1 and summary["send_backs_by_check"]["other"] == 2


def test_a_daily_answer_must_use_the_labelled_variable_condition_and_months() -> None:
    # T37: "nights above 27°C" was computed on the daily maximum (122 of 122 days) and still scored as a pass.
    from india_resilience_tool.compute.daily_climate import DailyCondition
    from tools.diagnostics.assistant_tuning_score import daily_matches

    label = {"variable": "tasmin", "comparator": ">", "value": 27, "months": [6, 7, 8, 9]}
    query = lambda variable, months=(6, 7, 8, 9): SimpleNamespace(  # noqa: E731
        variable=variable, months=months, daily_condition=DailyCondition(">", 27.0))
    assert daily_matches(label, query("tasmin"))
    assert not daily_matches(label, query("tasmax"))
    assert not daily_matches(label, query("tasmin", tuple(range(1, 13))))
    assert not daily_matches(label, None)
    assert daily_matches({**label, "months": []}, query("tasmin", tuple(range(1, 13))))
    item = {"id": "T37", "expect_kind": "analysis", "expect_tasks": ["daily"], "expect_daily": label}
    assert not score_answer(item, _answer(task="daily", daily_query=query("tasmax")))["passed"]
