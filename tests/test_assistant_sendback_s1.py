"""Send-back simplification S1 (CHG-1162, design `assistant/design_sendback_simplification.md`).

Regression guard for the live Kolkata question of 2026-12-17 (conversation log): a change question on
sea-level rise, which has no historical runs, was sent back to the measure step three times, escalated to
medium reasoning and replayed, then told the user to name the place they had named.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from india_resilience_tool.assistant.catalogue import FUTURE_ONLY_NOTES, SEA_LEVEL_BLANK_NOTE
from india_resilience_tool.assistant.llm import ScriptedModel
from india_resilience_tool.assistant.loop import Assistant, give_up_text
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
from test_assistant_loop import METRICS, SLUG, _choose, _task, _write_metric

SEA = "relative_sea_level_change_mm"


def _write_sea_level(root: Path) -> None:
    """Future-only sea-level masters: Wardha coastal (values), Nagpur and the rest inland (blank)."""
    prefix = METRICS_BY_SLUG[SEA].periods_metric_col
    for state, districts in {"Alpha": ["Nagpur", "Wardha", "Akola"], "Beta": ["Akola", "Kota"]}.items():
        rows = []
        for district in districts:
            row = {"state": state, "district": district, "district_key": f"{state.lower()}|{district.lower()}"}
            for scenario, base in (("ssp245", 160.0), ("ssp585", 190.0)):
                for i, period in enumerate(("2020-2040", "2040-2060", "2060-2080")):
                    for stat in ("mean", "median"):
                        coastal = district == "Wardha"
                        row[f"{prefix}__{scenario}__{period}__{stat}"] = base + 100 * i if coastal else float("nan")
            rows.append(row)
        path = root / "metrics" / SEA / "masters" / "admin" / "district" / f"state={state}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_parquet(path)


@pytest.fixture()
def bundle(tmp_path: Path) -> Path:
    for slug in METRICS:
        _write_metric(tmp_path, slug)
    _write_sea_level(tmp_path)
    return tmp_path


def _sea_level_plan(place: str) -> dict:
    # The model's reading in the live run: a change over time against the default 1990-2010 reference.
    return _task("compare_periods", places=[place], scenario="ssp585", period="2040-2060",
                 compare_scenario="historical", compare_period="1990-2010",
                 evidence={"scenario": "high emissions", "period": "by 2050", "statistic": None, "comparison": None})


def _assistant(bundle: Path, replies: list) -> tuple[Assistant, ScriptedModel]:
    model = ScriptedModel(list(replies))
    return Assistant(model, bundle, slugs=(*METRICS, SEA), read_clarity=False), model


def test_sea_level_change_question_answers_the_future_value_without_send_backs(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_sea_level_plan("Wardha"), _choose(SEA), "ok"])
    answer = assistant.ask("Will Wardha go under water from sea level rise by 2050 under high emissions?")
    assert answer.kind == "analysis", answer.text
    assert not any(step.get("errors") for step in answer.trace)
    assert answer.plan.compare_period is None and "compare_period" not in answer.plan.origins
    assert answer.table["rows"][0]["2040-2060 under SSP5-8.5 (very high emissions)"] == pytest.approx(290.0)
    assert FUTURE_ONLY_NOTES[SEA] in answer.text
    assert not model.replies


def test_inland_place_gets_the_blank_reason_not_an_error(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_sea_level_plan("Nagpur"), _choose(SEA), "ok"])
    answer = assistant.ask("Will Nagpur go under water from sea level rise by 2050 under high emissions?")
    assert answer.kind == "analysis"
    assert answer.table["rows"][0]["2040-2060 under SSP5-8.5 (very high emissions)"] is None
    assert any(SEA_LEVEL_BLANK_NOTE in note for note in answer.notes)


def test_a_comparison_the_user_worded_is_kept_and_still_checked(bundle: Path) -> None:
    # "compared with 1990-2010" is the user's: code does not drop it; the measure cannot serve it.
    plan = _task("compare_periods", places=["Wardha"], period="2040-2060", compare_scenario="historical",
                 compare_period="1990-2010",
                 evidence={"scenario": None, "period": "2040-2060", "statistic": None, "comparison": "1990-2010"})
    assistant, _ = _assistant(bundle, [plan, _choose(SEA), _choose(SEA)])
    answer = assistant.ask("How does sea level at Wardha in 2040-2060 compare with 1990-2010?")
    assert answer.kind == "error"
    assert any("no historical 1990-2010 values" in e for s in answer.trace for e in s.get("errors") or [])


def test_a_repeated_failure_still_gets_its_revisions_and_the_medium_retry(bundle: Path) -> None:
    # S1 gate 2026-12-17: stopping on a repeat lost items the third attempt or the medium retry used to fix.
    class ThinkingScript(ScriptedModel):
        think = "low"

    same = _task("rank", state="Nowhere")
    model = ThinkingScript([same] * 6)
    answer = Assistant(model, bundle, slugs=METRICS, read_clarity=False).ask("Which Nowhere district is hottest?")
    steps = [s["step"] for s in answer.trace]
    assert steps.count("task") == 6 and "escalate" in steps and answer.kind == "error"


def test_give_up_text_says_what_was_understood_and_does_not_ask_for_the_place() -> None:
    trace = [{"step": "task", "errors": [], "raw": {"places": ["Kolkata"], "families": ["sea level"],
                                                    "scenario": "ssp585", "period": "2040-2060"}},
             {"step": "metrics", "errors": ["relative_sea_level_change_mm has no historical 1990-2010 values"]}]
    text = give_up_text(trace, trace[-1]["errors"])
    assert "sea level" in text and "Kolkata" in text and "2040-2060 under SSP5-8.5" in text
    assert "does not publish" in text and "Try naming the place" not in text
    assert "without the comparison" in text
    assert "relative_sea_level_change_mm" not in text          # model-facing reasons stay in the trace


def test_give_up_text_without_a_reading_keeps_the_example() -> None:
    text = give_up_text([], ["task must be one of [...]"])
    assert "Try naming the place" in text and "could not turn it into a calculation" in text
    assert SLUG  # the shared fixtures import cleanly


def test_give_up_suggestion_follows_the_reason() -> None:
    read = [{"step": "task", "errors": [], "raw": {"places": ["Wardha"], "families": ["drought"]}}]
    screen = give_up_text(read, ['a screen needs "conditions" with one user-stated cutoff per metric'])
    assert "one measure at a time" in screen and "comparison" not in screen
    period = give_up_text(read, ["spi3 is not published for ssp585 2060-2080 median; available: ..."])
    assert "another period or scenario" in period and "comparison" not in period


def test_s2_a_typo_in_the_question_costs_no_send_back(bundle: Path) -> None:
    # Live 2026-12-17: the model quoted "pessimistic conditions" for "pessimistic conditioons" and was sent back
    # to copy the typo (one call, about 5 s). S2 (CHG-1163, decision D1): the reading is disclosed instead.
    plan = _task("compare_periods", places=["Wardha"], scenario="ssp585", period="2040-2060",
                 compare_scenario="historical", compare_period="1990-2010",
                 evidence={"scenario": "pessimistic conditions", "period": "by 2050", "statistic": None,
                           "comparison": None})
    assistant, model = _assistant(bundle, [plan, _choose(SEA), "ok"])
    answer = assistant.ask("will wardha submerge due to sea level rise by 2050 under pessimistic conditioons?")
    assert answer.kind == "analysis" and not any(step.get("errors") for step in answer.trace)
    assert answer.plan.scenario == "ssp585" and answer.plan.origins["scenario"].origin == "model"
    assert "pessimistic conditions" in answer.text and not model.replies


def test_s2_a_literal_quote_the_question_does_not_state_is_not_the_users(bundle: Path) -> None:
    # W3-05 (S2 gate 2026-12-17): the model quoted "ssp585" and "2060-2080" from an earlier turn; with the
    # quote-in-question check gone they were labelled as the user's. Code checks the value against the words.
    plan = _task("rank", state="Alpha", scenario="ssp585", period="2060-2080",
                 evidence={"scenario": "ssp585", "period": "2060-2080", "statistic": None, "comparison": None})
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG), "ok"])
    answer = assistant.ask("Which Alpha districts get the most heat days?")
    assert not any(step.get("errors") for step in answer.trace)
    assert answer.plan.origins["scenario"].origin == "default" and answer.plan.scenario == "ssp245"
    assert answer.plan.origins["period"].origin == "default" and answer.plan.period == "2040-2060"


def test_s2_a_literal_value_the_user_wrote_keeps_its_user_label(bundle: Path) -> None:
    plan = _task("rank", state="Alpha", scenario="ssp585",
                 evidence={"scenario": "SSP5-8.5", "period": None, "statistic": None, "comparison": None})
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG), "ok"])
    answer = assistant.ask("Which Alpha districts get the most heat days under SSP5-8.5?")
    assert answer.plan.scenario == "ssp585" and answer.plan.origins["scenario"].origin == "user"
