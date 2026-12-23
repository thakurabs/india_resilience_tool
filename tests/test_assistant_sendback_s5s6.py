"""Send-back simplification S5 (CHG-1166, measure-step repairs) and S6 (CHG-1167, writing step).

Design `assistant/design_sendback_simplification.md` §4.3-§4.4. Code acts only on facts it can read (a
measure the user named, the earlier answer's measure, the numbers in the question); where it cannot be sure,
the send-back stays.
"""

from __future__ import annotations

from pathlib import Path

from india_resilience_tool.assistant.planner import _level_numbers
from test_assistant_loop import DROUGHT, SLUG, _assistant, _choose, _task, bundle  # noqa: F401 - fixture reuse


def _metric_errors(answer) -> list[str]:
    return [e for s in answer.trace if s["step"] == "metrics" for e in s.get("errors") or []]


def test_level_numbers_leave_out_years_and_scenario_codes() -> None:
    assert _level_numbers("When will Nagpur pass 120 hot days under SSP5-8.5 by 2050?") == [120.0]
    assert _level_numbers("Districts with at least 90 hot days and 3 drought months") == [90.0, 3.0]
    assert _level_numbers("Which districts dry out most by the 2050s?") == []


def test_s5_a_screen_with_no_cutoffs_anywhere_is_asked_about_by_code(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("screen", state="Alpha"), _choose(SLUG, DROUGHT)])
    answer = assistant.ask("Which Alpha districts have many hot days and long dry spells?")
    assert answer.kind == "clarify" and not _metric_errors(answer) and not model.replies
    assert answer.plan.clarify_question.startswith("What cutoff should each measure meet")


def test_s5_a_screen_with_one_measure_and_no_cutoff_is_a_ranking(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("screen", state="Alpha"), _choose(SLUG), "ok"])
    answer = assistant.ask("Which Alpha districts get the most extreme heat days?")
    assert answer.kind == "analysis" and answer.plan.task == "rank" and not _metric_errors(answer)


def test_s5_a_ranking_with_two_cutoffs_is_a_screen(bundle: Path) -> None:
    conditions = [{"metric": SLUG, "comparator": "≥", "value": 90}, {"metric": DROUGHT, "comparator": "≥", "value": 85}]
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha"), _choose(SLUG, DROUGHT, conditions=conditions),
                                       "ok"])
    answer = assistant.ask("Alpha districts with at least 90 hot days and more than 85 dry days")
    assert answer.plan.task == "screen" and not _metric_errors(answer)


def test_s5_cutoffs_on_a_task_that_takes_none_are_dropped(bundle: Path) -> None:
    conditions = [{"metric": SLUG, "comparator": "≥", "value": 90}]
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Nagpur"]),
                                       _choose(SLUG, conditions=conditions), "ok"])
    answer = assistant.ask("Will Nagpur have more than 90 extreme heat days?")
    assert answer.kind == "analysis" and not _metric_errors(answer) and not answer.plan.conditions


def test_s5_the_one_number_in_the_question_is_the_threshold(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("threshold_crossing", places=["Nagpur"]), _choose(SLUG), "ok"])
    answer = assistant.ask("When will Nagpur first reach 100 extreme heat days?")
    assert not _metric_errors(answer) and answer.plan.threshold.value == 100.0


def test_s5_a_crossing_with_no_level_is_asked_about_by_code(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("threshold_crossing", places=["Nagpur"]), _choose(SLUG)])
    answer = assistant.ask("When will Nagpur cross the danger line for extreme heat days?")
    assert answer.kind == "clarify" and not model.replies
    assert answer.plan.clarify_question.startswith("What level of")


def test_s6_numbers_the_user_wrote_are_not_unverified(bundle: Path) -> None:
    # "20" (the period length) and the user's own "2050" were sent back as invented numbers (S4 gate).
    text = "By 2050 Akola leads on days at or above 35 °C in Alpha, a 20-year average."
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG), text])
    answer = assistant.ask("Top 2 hottest districts in Alpha by 2050?")
    explain = [s for s in answer.trace if s["step"] == "explain"]
    assert len(explain) == 1 and not explain[0]["unverified"] and not model.replies


# ----- CHG-1168: a term inside a results question is wording -------------------------------------------------
def test_a_term_inside_a_results_question_for_a_place_gets_the_results(bundle: Path) -> None:
    # Qwen 3.8 27B (2026-12-18): the clarity reading flagged "average across all climate models" as a question
    # about the ensemble, and 16 regression questions got the term's explanation instead of the data.
    from test_assistant_loop import _RoutingModel
    from india_resilience_tool.assistant.loop import Assistant
    from test_assistant_loop import FLOOD, METRICS

    model = _RoutingModel([_task("compare_periods", places=["Nagpur"]), _choose(SLUG), "ok"],
                          {"clarity": "clear", "need": None, "families": ["daytime heat"], "term": "ensemble"})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    answer = assistant.ask("What is the average across all climate models of extreme heat days in Nagpur?")
    assert answer.kind == "analysis" and answer.plan.task == "compare_periods"
    assert not any(step["step"] == "term" for step in answer.trace)


def test_a_term_question_without_a_place_still_gets_the_explanation(bundle: Path) -> None:
    from test_assistant_loop import _RoutingModel
    from india_resilience_tool.assistant.loop import Assistant
    from test_assistant_loop import FLOOD, METRICS

    model = _RoutingModel([_task("method"), {"kind": "choose", "metrics": [], "subject": "irt_term", "term": "ensemble"}],
                          {"clarity": "clear", "need": None, "families": [], "term": "ensemble"})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    answer = assistant.ask("What does the ensemble median mean?")
    assert answer.plan.task == "method" and answer.plan.method_subject == "irt_term"
    assert answer.explanation and answer.explanation["status"] == "reviewed"
