"""Development-set scoring (tools/diagnostics/assistant_tuning_score.py, CHG-1077).

Made-up answers; the real development files are only loaded, never run through a model.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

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


# ----- journey labels (CHG-1108) --------------------------------------------------------------------
_NAGPUR = SimpleNamespace(state="Maharashtra", district="Nagpur", key="maharashtra|nagpur")
_HINGNA = SimpleNamespace(state="Maharashtra", district="Nagpur", key="maharashtra|nagpur", block="Hingna")


def test_a_block_question_answered_for_the_district_fails_on_level_and_place() -> None:
    item = {"id": "J1", "expect_kind": "analysis", "expect_tasks": ["profile"], "expect_level": "block",
            "expect_place": {"state": "Maharashtra", "district": "Nagpur", "block": "Hingna"}}
    district = score_answer(item, _answer(task="profile", level="district", places=[_NAGPUR]))
    assert district["level_ok"] is False and district["place_ok"] is False and not district["passed"]
    assert score_answer(item, _answer(task="profile", level="block", places=[_HINGNA]))["passed"]
    district_item = {**item, "expect_level": "district", "expect_place": {**item["expect_place"], "block": None}}
    assert not score_answer(district_item, _answer(task="profile", level="district", places=[_HINGNA]))["passed"]


def test_a_block_ranking_must_be_scoped_to_the_named_district() -> None:
    item = {"id": "J2", "expect_kind": "analysis", "expect_tasks": ["rank"], "expect_level": "block",
            "expect_scope": {"state": "Maharashtra", "district": "Nagpur"}}
    whole_state = score_answer(item, _answer(level="block", state="Maharashtra"))
    assert whole_state["scope_ok"] is False and not whole_state["passed"]
    assert score_answer(item, _answer(level="block", state="Maharashtra", scope_district="Nagpur"))["passed"]


def test_journey_checks_skip_questions_and_declines() -> None:
    item = {"id": "J3", "expect_kind": ["clarify", "analysis"], "expect_level": "block",
            "expect_place": {"state": "Maharashtra", "district": "Nagpur", "block": "Hingna"}}
    asked = score_answer(item, _answer(kind="clarify", level="district", places=[]))
    assert asked["level_ok"] is None and asked["place_ok"] is None


def test_a_briefing_needs_its_template_sections_formats_and_labelled_gaps() -> None:
    expected = {"template": "district", "focus": "heat", "required_sections": ["cover", "not_yet_included"],
                "formats": ["html", "csv"], "gaps_labelled": ["guidance"]}
    item = {"id": "J4", "expect_kind": "briefing", "expect_tasks": ["briefing"], "expect_briefing": expected}
    full = {"template": "district", "focus": "heat", "sections": ["cover", "summary", "not_yet_included"],
            "formats": ["html", "csv"], "gaps_labelled": ["guidance", "observations"]}

    def briefing(content: Any) -> SimpleNamespace:
        answer = _answer(kind="briefing", task="briefing")
        answer.briefing = content
        return answer

    assert score_answer(item, briefing(full))["passed"]
    assert not score_answer(item, briefing({**full, "sections": ["cover", "summary"]}))["passed"]
    assert not score_answer(item, briefing({**full, "formats": ["html"]}))["passed"]
    assert not score_answer(item, briefing(None))["passed"]
    assert not score_answer(item, _answer(task="profile"))["passed"]  # an analysis is not a briefing


def test_the_journey_set_labels_are_well_formed() -> None:
    from tools.diagnostics.assistant_tuning_score import EVALUATIONS, summarize

    items = load_items([EVALUATIONS / "journey_district_v1.json"])
    assert all(item.get("expect_level") in ("district", "block") for item in items)
    for item in items:
        for key in ("expect_place", "expect_scope"):
            if item.get(key):
                assert {"state", "district"} <= set(item[key]), (item["id"], key)
        if item.get("expect_briefing"):
            assert item["expect_kind"] == "briefing" and item["expect_briefing"]["template"] == "district"
    first = score_answer(items[0], _answer(task="profile", level="district", places=[_NAGPUR]))
    assert first["category"] == "conversation A" and first["passed"]
    assert summarize([first])["wave1_exit_passed"] == "1/1"


def test_an_expected_question_is_not_failed_on_its_null_selection_labels() -> None:
    item = {"id": "J5", "expect_kind": "clarify", "expect_tasks": [], "expect_scenario": None, "expect_period": None}
    result = score_answer(item, _answer(kind="clarify"), DEFAULTS)
    assert result["selection_ok"] is None and result["passed"]
    answered = score_answer({**item, "expect_kind": "analysis"}, _answer(kind="clarify"), DEFAULTS)
    assert not answered["passed"]  # an unexpected question still fails


def test_a_briefings_selections_are_scored_like_an_analysis() -> None:
    item = {"id": "J6", "expect_kind": "briefing", "expect_tasks": ["briefing"], "expect_scenario": ["ssp585"]}
    briefing = _answer(kind="briefing", task="briefing", scenario="ssp585",
                       origins={"scenario": Choice("ssp585", "model")})
    briefing.briefing = None
    assert score_answer(item, briefing, DEFAULTS)["selection_ok"] is True


def test_a_label_listing_two_levels_accepts_either() -> None:
    # Regression guard (wave 3 exit 2026-12-20): a list label was compared with ==, so a one-block district
    # (user decision 2026-12-13 (9): district and block both right) always failed its level check (CHG-1186).
    item = {"id": "Z9", "question": "q", "expect_kind": "analysis", "expect_tasks": ["rank"], "expect_metrics": None,
            "expect_level": ["district", "block"]}
    assert score_answer(item, _answer(level="district"))["level_ok"] is True
    assert score_answer(item, _answer(level="block"))["level_ok"] is True
    one = {**item, "expect_level": "block"}
    assert score_answer(one, _answer(level="district"))["level_ok"] is False
