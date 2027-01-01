"""Model-led planning and the answer loop on a synthetic bundle (CHG-1015).

No network and no model: a ScriptedModel replays fixed replies. The tests guard the
one-authority rule (code checks the model's plan and never substitutes its own choice),
cutoffs that must come from the user, clarifications, declines and the written answer.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
import requests

from india_resilience_tool.assistant import catalogue as catalogue_module
from india_resilience_tool.assistant.catalogue import PROFILE_HEADLINES
from india_resilience_tool.assistant.cli import render
from india_resilience_tool.assistant.llm import OllamaModel, ScriptedModel
from india_resilience_tool.assistant.loop import Assistant
from india_resilience_tool.assistant.terms import NO_REVIEWED_TEXT, TERMS, metric_sections
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

SLUG = "txge35_extreme_heat_days"
OUTDOOR = "wbgt_outdoor_route_b_days_ge_30"
DROUGHT = "pr_consecutive_dry_days_lt1mm"  # the profile's drought headline (CHG-1039)
FLOOD = "jrc_flood_extent_rp100"
METRICS = (SLUG, OUTDOOR, DROUGHT)


def _write_metric(root: Path, slug: str, *, snapshot: bool = False, stats: tuple[str, ...] = ("mean", "median")) -> None:
    prefix = METRICS_BY_SLUG[slug].periods_metric_col
    folder = root / "metrics" / slug
    states = {"Alpha": ["Nagpur", "Wardha", "Akola"], "Beta": ["Akola", "Kota"]}
    for state, districts in states.items():
        rows = []
        for i, district in enumerate(districts):
            row = {"state": state, "district": district, "district_key": f"{state.lower()}|{district.lower()}"}
            if snapshot:
                row[f"{prefix}__snapshot__Current__mean"] = 0.1 * (i + 1)
            else:
                # Every published pair (CHG-1064 mapping); tests read the 1990-2010 and 2040-2060 values.
                for scenario, period, base in [("historical", "1990-2010", 50), ("ssp245", "2020-2040", 70),
                                               ("ssp245", "2040-2060", 80), ("ssp245", "2060-2080", 90),
                                               ("ssp585", "2020-2040", 75), ("ssp585", "2040-2060", 95),
                                               ("ssp585", "2060-2080", 110)]:
                    for stat in stats:
                        row[f"{prefix}__{scenario}__{period}__{stat}"] = float(base + 10 * i)
            rows.append(row)
        path = folder / "masters" / "admin" / "district" / f"state={state}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_parquet(path)
        if snapshot:
            continue
        yearly, models = [], []
        for i, district in enumerate(districts):
            key = f"{state.lower()}|{district.lower()}"
            for year in range(1990, 2061):
                scenario = "historical" if year <= 2014 else "ssp245"
                value = 40.0 + (year - 1990) + 10 * i
                yearly.append({"year": year, "mean": value, "median": value, "scenario": scenario, "district_key": key})
                for model in ("M1", "M2", "M3", "M4", "M5"):
                    models.append({"year": year, "value": value, "scenario": scenario, "model": model,
                                   "district_key": key})
        for family, frame in (("yearly_ensemble", yearly), ("yearly_models", models)):
            path = folder / family / "admin" / "district" / f"state={state}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(frame).to_parquet(path)


@pytest.fixture()
def bundle(tmp_path: Path) -> Path:
    for slug in METRICS:
        _write_metric(tmp_path, slug)
    _write_metric(tmp_path, FLOOD, snapshot=True)
    return tmp_path


def _assistant(bundle: Path, replies: list) -> tuple[Assistant, ScriptedModel]:
    model = ScriptedModel(list(replies))
    return Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False), model


def _task(task: str, **fields) -> dict:
    return {"task": task, "places": [], **fields}


def _evidence(**quotes: str) -> dict:
    """The task step's quoted evidence (CHG-1084): the user's words per selection, null elsewhere."""
    return {name: quotes.get(name) for name in ("scenario", "period", "statistic", "comparison")}


def _choose(*metrics: str, **fields) -> dict:
    return {"kind": "choose", "metrics": list(metrics), "reason": "It fits the question.", **fields}


# ----- one authority: the model chooses, code checks ------------------------------------------------
def test_rank_uses_the_models_metric_and_discloses_its_reason_and_defaults(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG),
                                           "Akola has the most days."])
    answer = assistant.ask("Top 2 hottest districts in Alpha?")
    assert answer.kind == "analysis" and answer.plan.metric.slug == SLUG
    # CHG-1082 phase 1: the finding comes first; what it is based on follows, in plain words (no "draft default").
    # CHG-1082 phase 2: the written finding replaces the code finding, which stays in the brief's key points.
    assert answer.text.startswith("Akola has the most days.")
    assert answer.brief["key_points"][0].startswith("**Akola (Alpha)** leads")
    based_on = answer.text.split("**Based on**", 1)[1]
    assert "Days at or above 35 °C" in based_on and "It fits the question." in based_on
    assert "IRT's standard choice" in based_on and "draft" not in answer.text
    assert [row["district"] for row in answer.table["rows"]] == ["Akola", "Wardha"]
    assert not model.replies


def test_code_never_replaces_the_models_metric_choice(bundle: Path) -> None:
    # The old phrase route forced outdoor WBGT for "outdoor workers"; now the model's choice stands.
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose(SLUG), "Akola leads."])
    answer = assistant.ask("Where in Alpha is heat worst for outdoor workers?")
    assert answer.plan.metric.slug == SLUG
    assert not any(step.get("errors") for step in answer.trace)


def test_unknown_metric_is_sent_back_and_the_revision_is_used(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose("days_above_40"),
                                       _choose(SLUG), "Akola leads."])
    answer = assistant.ask("Which district in Alpha is hottest?")
    rejected = [step for step in answer.trace if step["step"] == "metrics" and step["errors"]]
    assert "unknown metric" in rejected[0]["errors"][0]
    assert answer.plan.metric.slug == SLUG


# ----- live steps for a display (CHG-1099) -----------------------------------------------------------
def test_on_step_sees_every_trace_entry_in_order_as_a_plain_list(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose("days_above_40"),
                                       _choose(SLUG), "Akola leads."])
    seen: list[dict] = []
    answer = assistant.ask("Which district in Alpha is hottest?", on_step=seen.append)
    assert seen == answer.trace and len(seen) >= 4  # task, rejected metrics, revised metrics, execute, ...
    assert type(answer.trace) is list  # asdict and JSON need a plain list


def test_a_failing_on_step_hook_never_changes_the_answer(bundle: Path) -> None:
    replies = [_task("rank", state="Alpha", limit=2), _choose(SLUG), "Akola has the most days."]
    plain = _assistant(bundle, replies)[0].ask("Top 2 hottest districts in Alpha?")

    def broken(step: dict) -> None:
        raise RuntimeError("display failed")

    hooked = _assistant(bundle, replies)[0].ask("Top 2 hottest districts in Alpha?", on_step=broken)
    assert (hooked.kind, hooked.text, hooked.table) == (plain.kind, plain.text, plain.table)
    assert [step["step"] for step in hooked.trace] == [step["step"] for step in plain.trace]


def test_a_selection_contradicting_the_users_words_takes_the_users_value(bundle: Path) -> None:
    # S2 (CHG-1163): the literal value code reads wins; no send-back (was "the user asked for scenario ...").
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", scenario="ssp245"), _choose(SLUG), "ok"])
    answer = assistant.ask("Rank Alpha districts under high emissions")
    assert not _errors(answer) and not model.replies
    assert answer.plan.scenario == "ssp585" and answer.plan.origins["scenario"].origin == "user"


# CHG-1036: reference wording is the comparison when a later time is named, the selection otherwise.
_CHANGE = {"places": ["Nagpur"]}


@pytest.mark.parametrize("question", [
    "How will extreme heat days in Nagpur change from the baseline by mid-century?",
    "How will extreme heat days in Nagpur change from historical levels by mid-century?",
    "How will extreme heat days in Nagpur change from 1990-2010 by mid-century?",
    "How much will extreme heat days in Nagpur increase compared with the reference period by the 2050s?",
])
def test_reference_wording_with_a_later_time_is_the_comparison(bundle: Path, question: str) -> None:
    plan = _task("compare_periods", period="2040-2060", compare_scenario="historical", compare_period="1990-2010",
                 **_CHANGE)
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG), "ok"])
    answer = assistant.ask(question)
    assert answer.kind == "analysis" and not any(step.get("errors") for step in answer.trace)
    assert (answer.plan.scenario, answer.plan.period) == ("ssp245", "2040-2060")
    assert answer.plan.origins["period"].origin == "user"
    assert answer.plan.origins["scenario"].origin == "default"
    assert answer.plan.origins["compare_period"].origin == "user"


def test_reference_put_in_the_main_selection_is_moved_to_the_comparison(bundle: Path) -> None:
    # S2: historical with a later period is the comparison; code moves it (was a send-back).
    wrong = _task("compare_periods", scenario="historical", period="2040-2060", **_CHANGE)
    assistant, _ = _assistant(bundle, [wrong, _choose(SLUG), "ok"])
    answer = assistant.ask("How will extreme heat days in Nagpur change from the baseline by mid-century?")
    assert answer.kind == "analysis" and not _errors(answer)
    assert (answer.plan.compare_scenario, answer.plan.compare_period) == ("historical", "1990-2010")
    assert (answer.plan.scenario, answer.plan.period) == ("ssp245", "2040-2060")

def test_both_periods_and_the_scenario_named_are_all_labelled_as_the_users(bundle: Path) -> None:
    # Live regression 2026-11-28: this answer said "Your question gave no time period or emissions scenario".
    plan = _task("compare_periods", scenario="ssp245", period="2040-2060", compare_scenario="historical",
                 compare_period="1990-2010", **_CHANGE)
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG), "ok"])
    answer = assistant.ask("How will extreme heat days in Nagpur change from 1990-2010 to 2040-2060 under SSP2-4.5?")
    assert {name: choice.origin for name, choice in answer.plan.origins.items() if name != "statistic"} == {
        "scenario": "user", "period": "user", "compare_period": "user"}
    assert "gave no" not in answer.text


def test_reference_wording_alone_selects_the_historical_runs(bundle: Path) -> None:
    plan = _task("compare_places", places=["Nagpur", "Wardha"])
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG), "ok"])
    answer = assistant.ask("Compare extreme heat days in Nagpur and Wardha in the baseline period")
    assert (answer.plan.scenario, answer.plan.period) == ("historical", "1990-2010")
    assert answer.plan.origins["scenario"].origin == "user" and answer.plan.origins["period"].origin == "user"


def test_a_reviewed_default_is_not_called_a_draft(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose(SLUG), "ok"])
    selection = next(n for n in assistant.ask("Which district in Alpha is hottest?").notes if n.startswith("Selection:"))
    # Decision D4 (2026-12-08): scenario and period defaults are reviewed too; no codes in the note (CHG-1082 phase 1).
    # Review B23: never "not in your question", which code does not check.
    assert "median — IRT's standard choice, as none was chosen for this result" in selection
    assert "SSP2-4.5 (intermediate emissions) — IRT's standard choice, as none was chosen for this result" in selection
    assert "not in your question" not in selection
    assert "draft" not in selection and "ssp245" not in selection


def test_an_interpreted_scenario_is_never_called_unstated_or_a_default(bundle: Path) -> None:
    # Live regression 2026-11-29 (ruling: selection honesty): the model read "if emissions keep rising" as
    # SSP5-8.5, and the answer said "Your question gave no emissions scenario ... (draft default)".
    plan = _task("compare_periods", scenario="ssp585", period="2040-2060", compare_scenario="historical",
                 compare_period="1990-2010", evidence=_evidence(scenario="if emissions keep rising",
                                                                period="by mid-century"), **_CHANGE)
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG), "ok"])
    answer = assistant.ask("How will extreme heat days in Nagpur change by mid-century if emissions keep rising?")
    assert answer.plan.origins["scenario"].origin == "model"
    assert "gave no emissions scenario" not in answer.text
    # CHG-1084: the reading names the user's words (ruling 7 wording).
    assert "read \u201cif emissions keep rising\u201d as SSP5-8.5" in answer.text
    selection = next(n for n in answer.notes if n.startswith("Selection:"))
    assert ("SSP5-8.5 (very high emissions) — the assistant's reading of \u201cif emissions keep rising\u201d, not a "
            "default") in selection


def test_a_crossing_does_not_disclose_a_period_it_does_not_use(bundle: Path) -> None:
    # Live regression 2026-11-29: a crossing answer said "Your question gave no time period, so this uses 2040-2060".
    plan = _task("threshold_crossing", places=["Nagpur"], scenario="ssp245")
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG, threshold={"comparator": "≥", "value": 125}), "ok"])
    answer = assistant.ask("When will Nagpur reach 125 extreme heat days a year under SSP2-4.5?")
    assert answer.kind == "analysis" and "period" not in answer.plan.origins
    assert "gave no time period" not in answer.text


def test_repeated_invalid_plans_end_in_an_error_not_a_guess(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Nowhere")] * 3)
    answer = assistant.ask("Rank districts in Nowhere")
    assert answer.kind == "error"
    # CHG-1082 phase 1: the planner's reasons are for the model; the reader gets a plain message.
    unanswered = next(step for step in answer.trace if step["step"] == "unanswered")
    assert any("not a published state" in error for error in unanswered["errors"])
    assert "not a published state" not in answer.text and answer.text.startswith("I could not answer this.")  # S1 wording


# ----- cutoffs come from the user -------------------------------------------------------------------
def test_a_cutoff_the_user_did_not_state_is_rejected_and_becomes_a_question(bundle: Path) -> None:
    invented = _choose(SLUG, DROUGHT, conditions=[{"metric": SLUG, "comparator": "≥", "value": 100},
                                                 {"metric": DROUGHT, "comparator": "≥", "value": 2}])
    ask = {"kind": "clarify", "metrics": [], "clarify_question": "What cutoffs count as very hot and dry?",
           "clarify_options": []}
    assistant, _ = _assistant(bundle, [_task("screen", state="Alpha"), invented, ask])
    answer = assistant.ask("Which Alpha districts are both very hot and drought prone?")
    assert answer.kind == "clarify" and answer.pending is not None
    errors = [step["errors"] for step in answer.trace if step["step"] == "metrics"][0]
    assert any("did not state the cutoff 100" in error for error in errors)


def test_a_screen_applies_stated_cutoffs_with_and_logic(bundle: Path) -> None:
    stated = _choose(SLUG, DROUGHT, conditions=[{"metric": SLUG, "comparator": "≥", "value": 90},
                                               {"metric": DROUGHT, "comparator": ">", "value": 85}])
    assistant, _ = _assistant(bundle, [_task("screen", state="Alpha"), stated])
    answer = assistant.ask("Alpha districts with at least 90 hot days and more than 85 drought months")
    assert answer.kind == "analysis" and answer.plan.task == "screen"
    assert answer.text.splitlines()[0].startswith("2 districts meet all 2 criteria")  # finding first (CHG-1082)
    met = {row["district"]: row["Criteria met"] for row in answer.table["rows"]}
    assert met == {"Akola": "2 of 2", "Wardha": "2 of 2", "Nagpur": "0 of 2"}


def test_a_threshold_crossing_needs_the_users_threshold(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("threshold_crossing", places=["Nagpur"]),
                                       _choose(SLUG, threshold={"comparator": "≥", "value": 45}),
                                       _choose(SLUG, threshold={"comparator": "≥", "value": 60}), "ok"])
    answer = assistant.ask("When will Nagpur reach 60 extreme heat days?")
    assert answer.plan.threshold.value == 60
    assert any("did not state the threshold 45" in e for s in answer.trace for e in s.get("errors") or [])


# ----- clarifications ---------------------------------------------------------------------------------
def test_an_ambiguous_place_is_always_a_question_with_options(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("profile", places=["Akola"])])
    answer = assistant.ask("Tell me about Akola")
    assert answer.kind == "clarify" and answer.plan.clarify_options == ["Akola, Alpha", "Akola, Beta"]
    assert not model.replies


def test_a_numbered_reply_resumes_the_original_question(bundle: Path) -> None:
    ask = {"kind": "clarify", "metrics": [], "clarify_question": "Which heat matters?",
           "clarify_options": ["Daytime extremes", "Outdoor work"]}
    assistant, model = _assistant(bundle, [_task("rank", limit=2), ask])
    first = assistant.ask("Top 2 districts for heat risk")
    assert first.kind == "clarify"
    model.replies[:] = [_task("rank", limit=2), _choose(SLUG), "Akola leads in Alpha."]
    second = assistant.ask("1", pending=first.pending)
    assert second.kind == "analysis"
    prompt = model.calls[-3][1]["content"]
    assert "Original question: Top 2 districts for heat risk" in prompt and "Daytime extremes" in prompt


def test_a_clarifying_question_about_risk_is_reworded(bundle: Path) -> None:
    ask = {"kind": "clarify", "metrics": [], "clarify_question": "Which heat risk do you mean?",
           "clarify_options": ["Hot days", "Outdoor work"]}
    assistant, _ = _assistant(bundle, [_task("rank"), ask])
    answer = assistant.ask("Top districts for heat risk")
    assert "risk" not in answer.plan.clarify_question.lower()


# ----- declines, methods, profiles ------------------------------------------------------------------
def test_advice_is_declined_with_the_profile_and_pointers(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("advice", places=["Wardha's"])])
    answer = assistant.ask("How can Wardha's officials cut heatstroke deaths?")
    assert answer.kind == "unsupported" and answer.table is not None
    assert "do not summarise" in answer.text and not model.replies


def test_advice_for_several_places_declines_without_a_profile(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("advice", places=["Nagpur", "Wardha"])])
    answer = assistant.ask("What should Nagpur and Wardha do about heat deaths?")
    assert answer.kind == "unsupported" and answer.table is None and "do not summarise" in answer.text


def test_method_question_without_a_metric_explains_there_is_no_composite(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("method"), {"kind": "choose", "metrics": [], "subject": "composite_index"}])
    answer = assistant.ask("What weights go into the heat-risk score?")
    assert "no approved composite index" in answer.text


def test_method_question_about_an_external_index_asks_for_its_source(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("method"), {"kind": "choose", "metrics": [SLUG], "subject": "external_source"}])
    answer = assistant.ask("How does the CEEW heat index combine indicators?")
    assert "does not hold the methodology" in answer.text and answer.plan.metrics == []


def test_method_question_for_a_metric_uses_its_reviewed_record(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("method"), {"kind": "choose", "metrics": [SLUG], "subject": "published_metric"}])
    answer = assistant.ask("How are extreme heat days calculated?")
    assert "Tmax ≥35°C" in answer.text and any("technical_guidance_note" in n for n in answer.notes)


def test_profile_shows_the_fixed_headline_set_without_a_metric_step(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("profile", places=["Nagpur"])])
    answer = assistant.ask("What are the main climate concerns for Nagpur?")
    hazards = [row["hazard"] for row in answer.table["rows"]]
    assert hazards == ["Daytime heat", "Outdoor heat stress", "Drought", "River flooding"]
    flood = next(row for row in answer.table["rows"] if row["hazard"] == "River flooding")
    assert flood["reference"] is None and flood["note"] == "present-day snapshot"
    assert not model.replies


def test_profile_headline_set_is_the_reviewed_one() -> None:
    # CHG-1039 (user review 2026-11-28): humid heat = wet-bulb annual maximum, drought = longest dry spell.
    headlines = dict(PROFILE_HEADLINES)
    assert headlines["Humid heat"] == ("twb_annual_max",)
    assert headlines["Drought"] == ("pr_consecutive_dry_days_lt1mm",)
    assert len(headlines) == 9


def test_unstated_statistic_defaults_to_the_ensemble_median(bundle: Path) -> None:
    # CHG-1038: a question naming no statistic reads the median column, not the mean.
    prefix = METRICS_BY_SLUG[SLUG].periods_metric_col
    path = bundle / "metrics" / SLUG / "masters" / "admin" / "district" / "state=Alpha.parquet"
    frame = pd.read_parquet(path)
    frame.loc[frame["district"] == "Nagpur", f"{prefix}__ssp245__2040-2060__median"] = 77.0
    frame.to_parquet(path)
    assistant, _ = _assistant(bundle, [_task("profile", places=["Nagpur"])])
    answer = assistant.ask("What are the main climate concerns for Nagpur?")
    heat = next(row for row in answer.table["rows"] if row["hazard"] == "Daytime heat")
    assert answer.plan.statistic == "median" and answer.plan.origins["statistic"].origin == "default"
    assert heat["future"] == 77.0  # the mean column holds 80
    flood = next(row for row in answer.table["rows"] if row["hazard"] == "River flooding")
    assert flood["future"] is not None  # the snapshot is one value stored as "mean"


def _mean_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the catalogue treat every metric as published with a mean only (CHG-1064 mapping)."""
    original = catalogue_module.published_selections
    monkeypatch.setattr(catalogue_module, "published_selections",
                        lambda slug: frozenset(s for s in original(slug) if s[2] == "mean"))


def test_a_mean_only_metric_falls_back_to_the_mean_and_says_so(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # CHG-1038: a metric published with a mean only (r95p before CHG-1041); an unstated statistic uses it.
    cv = "r95p_interannual_variability"
    _mean_only(monkeypatch)
    _write_metric(tmp_path, cv, stats=("mean",))
    model = ScriptedModel([_task("rank", state="Alpha", limit=1), _choose(cv), "Akola leads."])
    answer = Assistant(model, tmp_path, slugs=(cv,), read_clarity=False).ask("Where in Alpha does very wet rainfall vary most?")
    assert answer.kind == "analysis" and answer.plan.statistic == "mean"
    assert "published as an ensemble mean only" in " ".join(answer.notes)


def test_a_stated_median_is_not_replaced_by_the_mean(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cv = "r95p_interannual_variability"
    _mean_only(monkeypatch)
    _write_metric(tmp_path, cv, stats=("mean",))
    model = ScriptedModel([_task("rank", state="Alpha", limit=1, statistic="median"), _choose(cv)] * 6)
    answer = Assistant(model, tmp_path, slugs=(cv,), read_clarity=False).ask("Rank Alpha districts by the median rainfall variability")
    assert answer.plan is None or answer.plan.statistic != "mean"


def test_flood_snapshot_uses_its_own_selection_and_display_scale(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose(FLOOD), "ok"])
    answer = assistant.ask("Which Alpha district has the largest flood extent?")
    assert answer.plan.snapshot and answer.plan.scenario == "snapshot"
    assert answer.table["rows"][0]["value"] == pytest.approx(30.0)  # 0.3 stored as a fraction
    assert "present-day snapshot" in answer.text


def test_unsupported_reasons_are_written_by_code(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("unsupported", unsupported_category="composite_risk",
                                             unsupported_reason="anything")])
    answer = assistant.ask("Rank districts by overall heat risk index")
    assert answer.kind == "unsupported" and "no approved composite risk index" in answer.text


# ----- the written answer -----------------------------------------------------------------------------
def test_an_explanation_with_unverified_numbers_is_replaced_by_the_code_finding(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose(SLUG),
                                       "Akola has 123.4 days.", "Akola has 999.9 days."])
    answer = assistant.ask("Which Alpha district has the most extreme heat days?")
    assert "123.4" not in answer.text and "999.9" not in answer.text
    assert "**Akola (Alpha)** leads at" in answer.text
    assert answer.notes[0].startswith("Check: the written explanation did not pass")


def test_a_follow_up_keeps_the_previous_limit_and_marks_inherited_selections(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", limit=2, scenario="ssp585"),
                                           _choose(SLUG), "ok"])
    first = assistant.ask("Top 2 Alpha districts under high emissions")
    model.replies[:] = [_task("rank", state="Alpha"), _choose(OUTDOOR), "ok"]
    second = assistant.ask("Now use outdoor WBGT", previous=first.remember_plan(None))
    assert second.plan.limit == 2 and second.plan.scenario == "ssp585"
    assert second.plan.origins["scenario"].inherited


class _StreamedReply:
    """Fake streaming Ollama response: reasoning chunks, answer chunks, then the final timings."""

    def __init__(self, content: str) -> None:
        final = {"done": True, "total_duration": 4_000_000_000, "load_duration": 100_000_000,
                 "prompt_eval_duration": 500_000_000, "eval_duration": 2_500_000_000,
                 "prompt_eval_count": 123, "eval_count": 45}
        chunks = [{"message": {"thinking": "Let me think."}, "done": False},
                  {"message": {"content": content[: len(content) // 2]}, "done": False},
                  {"message": {"content": content[len(content) // 2:]}, "done": False}, final]
        self.lines = [json.dumps(chunk).encode() for chunk in chunks]

    def __enter__(self) -> "_StreamedReply":
        return self

    def __exit__(self, *args: object) -> None:
        return None

    def raise_for_status(self) -> None:
        return None

    def iter_lines(self):
        return iter(self.lines)


def test_ollama_streams_and_records_timing_reasoning_and_tokens(
    bundle: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    replies = iter([json.dumps(_task("rank", state="Alpha", limit=1)), json.dumps(_choose(SLUG)), "Akola leads."])
    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post",
                        lambda *args, **kwargs: _StreamedReply(next(replies)))
    answer = Assistant(OllamaModel(think="medium"), bundle, slugs=METRICS,
                       warm_up=False, read_clarity=False).ask("Rank the heat days in Alpha.")
    metrics = [step["model_metrics"] for step in answer.trace if step["step"] in ("task", "metrics", "explain")]
    assert len(metrics) == 3
    for item in metrics:
        assert {k: item[k] for k in ("server_total_seconds", "load_seconds", "prompt_eval_seconds",
                                     "generation_seconds", "prompt_eval_tokens", "generated_tokens",
                                     "reasoning_chars")} == {
            "server_total_seconds": 4.0, "load_seconds": 0.1, "prompt_eval_seconds": 0.5, "generation_seconds": 2.5,
            "prompt_eval_tokens": 123, "generated_tokens": 45, "reasoning_chars": 13}
        assert 0 <= item["first_token_seconds"] <= item["first_content_seconds"]
        assert item["reasoning_seconds"] >= 0
    assert answer.plan.metric.slug == SLUG and "Akola leads." in answer.text
    assert "generation seconds 2.5" in render(answer, show_trace=True)


def test_statistics_are_attached_and_logged_without_question_text(
    bundle: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from india_resilience_tool.assistant import stats
    log = tmp_path / "logs" / "stats.jsonl"
    monkeypatch.setenv(stats.STATS_LOG_ENV, str(log))
    monkeypatch.delenv(stats.STATS_QUESTIONS_ENV, raising=False)
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose(SLUG), "Akola leads."])
    first = assistant.ask("Which Alpha district has the most hot days?")
    assistant.planner.model.replies[:] = [_task("profile", places=["Nagpur"])]
    second = assistant.ask("Tell me about Nagpur")
    records = stats.load_records(log)
    assert [r["task"] for r in records] == ["rank", "profile"]
    assert "startup_seconds" in records[0] and "startup_seconds" not in records[1]
    assert "question" not in records[0] and records[0]["question_chars"] == len("Which Alpha district has the most hot days?")
    assert [c["step"] for c in records[0]["calls"]] == ["task", "metrics", "explain"]
    assert set(records[0]["stages"]) == set(stats.STAGE_FIELDS) and records[0]["stages"]["data_read"] > 0
    assert first.stats == records[0] and second.stats["model_calls"] == 1


def test_question_text_is_logged_only_when_enabled(
    bundle: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from india_resilience_tool.assistant import stats
    log = tmp_path / "stats.jsonl"
    monkeypatch.setenv(stats.STATS_LOG_ENV, str(log))
    monkeypatch.setenv(stats.STATS_QUESTIONS_ENV, "1")
    assistant, _ = _assistant(bundle, [_task("profile", places=["Nagpur"])])
    assistant.ask("Tell me about Nagpur")
    assert stats.load_records(log)[0]["question"] == "Tell me about Nagpur"


def test_a_failed_statistics_write_does_not_affect_the_answer(
    bundle: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from india_resilience_tool.assistant import stats
    blocker = tmp_path / "file"
    blocker.write_text("x")
    monkeypatch.setenv(stats.STATS_LOG_ENV, str(blocker / "stats.jsonl"))  # parent is a file
    assistant, _ = _assistant(bundle, [_task("profile", places=["Nagpur"])])
    assert assistant.ask("Tell me about Nagpur").kind == "analysis"


def test_statistics_summary_reports_percentiles_by_stage_task_and_step() -> None:
    from india_resilience_tool.assistant import stats
    records = [{"task": "rank", "kind": "analysis", "stages": {"total": t, "planning": t / 2},
                "calls": [{"step": "task", "seconds": t / 2, "first_content_seconds": 0.5}]} for t in (1.0, 2.0, 3.0, 10.0)]
    summary = stats.summarize(records)
    assert summary["answers"] == 4 and summary["stages"]["total"]["p50"] == 2.5
    assert summary["stages"]["total"]["max"] == 10.0 and summary["stages"]["execute"] is None
    assert summary["by_task"]["rank"]["answers"] == 4
    assert summary["model_calls"]["task"]["first_content_seconds"]["n"] == 4


# ----- live-run regressions (CHG-1015) -------------------------------------------------------------
def test_a_method_question_cannot_be_answered_with_a_clarification(bundle: Path) -> None:
    ask = {"kind": "clarify", "metrics": [SLUG], "reason": "Which metric?"}
    assistant, _ = _assistant(bundle, [_task("method"), ask, {"kind": "choose", "metrics": [], "subject": "composite_index"}])
    answer = assistant.ask("How is the heat risk index built?")
    assert "no approved composite index" in answer.text
    assert any("method question does not clarify" in e for s in answer.trace for e in s.get("errors") or [])


def test_a_clarification_written_in_the_reason_field_is_kept(bundle: Path) -> None:
    # gpt-oss:20b put the question in "reason" and the candidates in "metrics" (2026-11-25 live run).
    ask = {"kind": "clarify", "metrics": [SLUG, OUTDOOR], "reason": "Which kind of heat should I rank?"}
    assistant, _ = _assistant(bundle, [_task("rank"), ask])
    answer = assistant.ask("Top districts for heat danger")
    assert answer.kind == "clarify" and answer.plan.clarify_question == "Which kind of heat should I rank?"
    assert answer.plan.clarify_options == ["Days at or above 35 °C", "Heat-stress days in the sun (30 °C and above)"]  # plain names (CHG-1119)


def test_district_suffix_in_a_place_name_is_accepted(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("profile", places=["Nagpur district"])])
    assert assistant.ask("Main climate concerns for Nagpur district?").kind == "analysis"


def test_card_shortlist_matches_word_stems() -> None:
    from india_resilience_tool.assistant.planner import shortlist_cards
    catalogue = {slug: type("E", (), {"label": slug, "name": slug})() for slug in METRICS}
    cards = shortlist_cards("people working outdoors in the heat", [], catalogue, limit=1)
    assert cards[0].slug == OUTDOOR


def test_a_malformed_field_is_sent_back_instead_of_crashing(bundle: Path) -> None:
    bad = {"kind": "choose", "metrics": [{"id": SLUG}], "reason": "x"}
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), bad, _choose(SLUG), "ok"])
    answer = assistant.ask("Which Alpha district is hottest?")
    assert answer.plan.metric.slug == SLUG
    assert any("wrong type" in e for s in answer.trace for e in s.get("errors") or [])


def test_the_metric_step_may_turn_a_screen_into_a_ranking(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("screen", state="Alpha"), {**_choose(SLUG), "task": "rank"}, "ok"])
    answer = assistant.ask("Which Alpha districts have the most extreme heat days?")
    assert answer.kind == "analysis" and answer.plan.task == "rank"


def test_shortlist_keeps_a_card_whose_threshold_the_user_names() -> None:
    from india_resilience_tool.assistant.catalogue import ALL_METRICS
    from india_resilience_tool.assistant.planner import shortlist_cards
    catalogue = {slug: type("E", (), {"label": METRICS_BY_SLUG[slug].label, "name": METRICS_BY_SLUG[slug].label})() for slug in ALL_METRICS}
    cards = shortlist_cards("districts with at least 120 days at or above 35°C and 2 months of SPI-3 drought",
                            ["average temperature", "drought"], catalogue)
    assert SLUG in [card.slug for card in cards]


def test_a_failed_low_reasoning_plan_is_retried_once_at_medium(bundle: Path) -> None:
    class ThinkingScript(ScriptedModel):
        think = "low"
        seen: list = []

        def chat(self, messages, schema=None):
            self.seen.append(self.think)
            return super().chat(messages, schema)

    # The three failures differ, so the repeat stop (S1, CHG-1162) does not apply and escalation runs.
    model = ThinkingScript([_task("rank", state=name) for name in ("Nowhere", "Elsewhere", "Atlantis")]
                           + [_task("rank", state="Alpha", limit=1), _choose(SLUG), "ok"])
    answer = Assistant(model, bundle, slugs=METRICS, read_clarity=False).ask("Which Alpha district is hottest?")
    assert answer.kind == "analysis" and model.seen[:3] == ["low"] * 3 and model.seen[3] == "medium"
    assert model.think == "low" and any(step["step"] == "escalate" for step in answer.trace)
    # CHG-1058 regression: printing an answer that needed the retry used to crash with KeyError: 'seconds'.
    assert "retry at medium" in render(answer) and "retry at medium" in render(answer, show_trace=True)


# ----- start-up: fixed selection mapping, geometry districts, model warm-up, task prompt (CHG-1064..1067) ------
def test_published_selections_follow_the_three_groups() -> None:
    standard = catalogue_module.published_selections(SLUG)
    assert len(standard) == 14 and ("historical", "1990-2010", "median") in standard
    assert catalogue_module.published_selections(FLOOD) == {("snapshot", "Current", "mean")}
    sea = catalogue_module.published_selections("relative_sea_level_change_mm")
    assert len(sea) == 12 and not any(scenario == "historical" for scenario, _, _ in sea)


def _write_geometry(bundle: Path, districts: dict[str, list[str]]) -> None:
    folder = bundle / "geometry" / "admin" / "district"
    folder.mkdir(parents=True)
    for state, names in districts.items():
        features = [{"type": "Feature", "geometry": None, "properties": {
            "district_name": name, "district_key": f"{state.lower()}|{name.lower()}"}} for name in names]
        (folder / f"state={state}.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": features}))


def test_a_master_lacking_a_promised_column_fails_loudly(bundle: Path) -> None:
    # A republish that drops a column must not pass silently (CHG-1064 guard on read).
    _write_geometry(bundle, {"Alpha": ["Nagpur", "Wardha", "Akola"], "Beta": ["Akola", "Kota"]})
    prefix = METRICS_BY_SLUG[SLUG].periods_metric_col
    path = bundle / "metrics" / SLUG / "masters" / "admin" / "district" / "state=Alpha.parquet"
    pd.read_parquet(path).drop(columns=[f"{prefix}__ssp585__2060-2080__median"]).to_parquet(path)
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose(SLUG), "ok"])
    answer = assistant.ask("Which Alpha district has the most heat days?")
    assert answer.kind == "error" and "catalogue.published_selections" in answer.text


def test_districts_come_from_the_published_geometry(bundle: Path) -> None:
    # A district with geometry but no row in the first metric is still recognised (CHG-1065).
    _write_geometry(bundle, {"Alpha": ["Nagpur", "Wardha", "Akola", "Gondia"], "Beta": ["Akola", "Kota"]})
    assistant, _ = _assistant(bundle, [])
    assert "Gondia" in {place.district for place in assistant.places} and len(assistant.places) == 6


def test_ollama_keeps_the_model_loaded_and_warm_up_loads_it(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    class _Loaded:
        def raise_for_status(self) -> None:
            return None

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post",
                        lambda url, json=None, **kwargs: calls.append((url, json)) or _Loaded())
    OllamaModel().warm_up()
    assert calls[0][0].endswith("/api/generate") and calls[0][1]["keep_alive"] == "30m"
    calls.clear()
    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post",
                        lambda url, json=None, **kwargs: calls.append((url, json)) or _StreamedReply("ok"))
    OllamaModel().chat([{"role": "user", "content": "hi"}])
    assert calls[0][1]["keep_alive"] == "30m"


def test_the_task_prompt_lists_every_field_and_todays_date(bundle: Path) -> None:
    from datetime import date

    from india_resilience_tool.assistant.planner import TASK_SCHEMA, Planner

    prompt = Planner(ScriptedModel([]), {}, [], today=date(2026, 12, 2)).task_prompt()
    assert "Today's date is 02 December 2026." in prompt
    for name, spec in TASK_SCHEMA["properties"].items():
        assert spec.get("description") and f"- {name}" in prompt
    for name in TASK_SCHEMA["properties"]["daily"]["properties"]:
        assert f"  - {name}" in prompt


def test_a_model_reading_equal_to_the_default_is_not_called_a_default(bundle: Path) -> None:
    # "Next thirty years" read as 2040-2060 used to be labelled "your question gave no time period" because
    # the value equals the default (CHG-1067 regression guard; selection-honesty ruling 2026-11-29).
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1, scenario=None, period="2040-2060",
                                             evidence=_evidence(period="in the years ahead")),
                                       _choose(SLUG), "Akola leads."])
    answer = assistant.ask("Which Alpha district will have the most heat days in the years ahead?")
    assert answer.plan.origins["period"].origin == "model"
    assert "gave no time period" not in answer.text and "\u201cin the years ahead\u201d as 2040-2060" in answer.text


def test_every_task_field_is_required_so_none_can_be_dropped() -> None:
    # With only some fields required the model omitted state, level and limit (CHG-1068 regression guard).
    from india_resilience_tool.assistant.planner import TASK_SCHEMA

    assert set(TASK_SCHEMA["required"]) == set(TASK_SCHEMA["properties"])


def test_a_state_the_user_named_but_the_plan_left_out_is_sent_back(bundle: Path) -> None:
    # "Which districts in Rajasthan ..." planned without a state used to rank all of India (CHG-1068).
    assistant, _ = _assistant(bundle, [_task("rank", limit=1), _task("rank", state="Beta", limit=1),
                                       _choose(SLUG), "Kota leads."])
    answer = assistant.ask("Which district in Beta has the most heat days?")
    rejected = [step for step in answer.trace if step["step"] == "task" and step["errors"]]
    assert "the user named Beta" in rejected[0]["errors"][0]
    assert answer.plan.state == "Beta" and {row["state"] for row in answer.table["rows"]} == {"Beta"}



# ----- D2: routing, time grammar, reference wording, follow-ups (CHG-1078..1081) ----------------------------
def test_time_spans_map_to_the_period_containing_their_end_year() -> None:
    from india_resilience_tool.assistant.context import AFTER_LAST_NOTE, SHORT_HORIZON_NOTE, stated_selections

    periods = {"1990-2010", "2020-2040", "2040-2060", "2060-2080"}
    read = lambda text: stated_selections(text, periods, 2026)  # noqa: E731
    assert read("over the next 30 years").period == "2040-2060"
    assert read("over the next 20 years").period == "2040-2060"  # ruling O5: ends 2046, not a fixed 2020-2040
    assert read("over the next decade").period == "2020-2040"
    assert read("in 15 years").period == "2040-2060" and read("by 2060").period == "2040-2060"
    next_year = read("next year")
    assert next_year.period == "2020-2040" and SHORT_HORIZON_NOTE in next_year.notes  # ruling O3
    century = read("by the end of the century")
    assert century.period == "2060-2080" and AFTER_LAST_NOTE in century.notes  # ruling O1
    assert read("in 2095").period == "2060-2080"


def test_reference_wording_with_a_later_reading_is_the_comparison_not_a_contradiction(bundle: Path) -> None:
    # "From the baseline if emissions keep rising" used to fail: code read the reference as the selection.
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Nagpur"], scenario="ssp585",
                                             compare_scenario="historical", compare_period="1990-2010",
                                             evidence=_evidence(scenario="if emissions keep rising",
                                                                comparison="from the historical baseline")),
                                       _choose(SLUG), "Nagpur rises."])
    answer = assistant.ask("How much will heat days in Nagpur rise from the historical baseline if emissions keep rising?")
    assert answer.kind == "analysis" and answer.plan.scenario == "ssp585"
    assert (answer.plan.compare_scenario, answer.plan.compare_period) == ("historical", "1990-2010")
    assert not any(step.get("errors") for step in answer.trace)


def test_two_later_periods_compare_with_each_other(bundle: Path) -> None:
    # S2: code sets the earlier named period as the comparison (was a send-back when the model gave 1990-2010).
    assistant, _ = _assistant(bundle, [
        _task("compare_periods", places=["Nagpur"], period="2060-2080", compare_scenario="historical",
              compare_period="1990-2010"),
        _choose(SLUG), "ok"])
    answer = assistant.ask("How will heat days in Nagpur change between the 2030s and the 2070s?")
    assert not _errors(answer) and answer.plan.period == "2060-2080"
    assert answer.plan.compare_period == "2020-2040" and answer.plan.origins["compare_period"].origin == "user"

def test_a_decline_or_definition_question_for_a_missing_selection_is_sent_back(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [
        _task("unsupported", unsupported_category="other", unsupported_reason="No period or scenario specified."),
        _task("clarify", clarify_question="What threshold for heat days should I use?",
              clarify_options=["35 °C", "40 °C"]),
        _task("compare_periods", places=["Nagpur"]), _choose(SLUG), "ok"])
    answer = assistant.ask("Will Nagpur see more heat days?")
    errors = [step["errors"][0] for step in answer.trace if step["step"] == "task" and step["errors"]]
    assert "not a reason to decline" in errors[0] and "threshold or definition" in errors[1]
    assert answer.kind == "analysis" and answer.plan.task == "compare_periods"


def test_time_and_low_emission_disclosures_are_shown(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Nagpur"], scenario="ssp245",
                                             low_emission_request=True,
                                             evidence=_evidence(scenario="If the Paris targets are met")),
                                       _choose(SLUG), "ok"])
    answer = assistant.ask("If the Paris targets are met, how many heat days will Nagpur have next year?")
    assert "closest available" in answer.text and "seasonal forecast" in answer.text
    assert answer.plan.period == "2020-2040"


def test_a_follow_up_tells_the_metric_step_which_metric_the_previous_answer_used(bundle: Path) -> None:
    class Recording(ScriptedModel):
        seen: list = []

        def chat(self, messages, schema=None):
            self.seen.append(messages[-1]["content"])
            return super().chat(messages, schema)

    model = Recording([_task("rank", state="Alpha", limit=1), _choose(SLUG), "Akola leads in Alpha.",
                       _task("rank", state="Alpha", limit=1, scenario="ssp585"), _choose(SLUG), "Akola leads in Alpha."])
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False)
    first = assistant.ask("Which Alpha district has the most heat days?")
    assistant.ask("Now under high emissions.", previous=first.remember_plan(None))
    metric_prompt = [text for text in model.seen if text.startswith("Question: Now under")][0]
    assert f"Previous answer used: {SLUG}" in metric_prompt



def test_a_daily_temperature_count_without_a_stated_threshold_uses_the_published_measure(bundle: Path) -> None:
    # S3 (CHG-1164): code switches to the published measures (was a send-back).
    # "How many hot days will X have" was planned as a daily count and declined for lacking a threshold (CHG-1078).
    daily = {"variable": "tasmax", "source": "projection", "statistic": "count", "operation": "series",
             "first_year": None, "last_year": None, "months": [], "daily_comparator": None, "daily_value": None,
             "annual_comparator": None, "annual_value": None}
    assistant, _ = _assistant(bundle, [_task("daily", places=["Nagpur"], daily=daily), _choose(SLUG), "ok"])
    answer = assistant.ask("How many heat days will Nagpur have?")
    assert not [s for s in answer.trace if s["step"] == "task" and s.get("errors")]
    assert answer.kind == "analysis" and answer.plan.task == "compare_periods"



def test_a_historical_comparison_outside_1990_2010_is_repaired_at_the_task_step(bundle: Path) -> None:
    # Historical runs cover only 1990-2010; with two later periods named, the earlier one is the comparison (S2).
    assistant, _ = _assistant(bundle, [
        _task("compare_periods", places=["Nagpur"], period="2060-2080", compare_scenario="historical",
              compare_period="2020-2040"),
        _choose(SLUG), "ok"])
    answer = assistant.ask("How will heat days in Nagpur change between the 2030s and the 2070s?")
    assert answer.kind == "analysis" and not _errors(answer)
    assert (answer.plan.compare_scenario, answer.plan.compare_period) == ("ssp245", "2020-2040")

def test_a_risk_ranking_without_a_named_measure_must_ask_first(bundle: Path) -> None:
    # "Highest heat risk": one focused question first (ruling 3, R03 ideal), enforced in code because the model's
    # choice swung with card wording (CHG-1069a). A named measure or threshold is answered directly.
    assistant, _ = _assistant(bundle, [
        _task("rank", state="Alpha", limit=1), _choose(SLUG),
        {"kind": "clarify", "metrics": [], "reason": None, "clarify_question": "Which kind of heat matters?",
         "clarify_options": ["Very hot days", "Outdoor heat stress"]}])
    answer = assistant.ask("Which Alpha districts have the highest heat risk?")
    rejected = [step for step in answer.trace if step["step"] == "metrics" and step["errors"]]
    assert "no single published metric measures" in rejected[0]["errors"][0] and answer.kind == "clarify"
    named, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), _choose(SLUG), "ok"])
    assert named.ask("Which Alpha districts have the highest risk of days above 35°C?").kind == "analysis"



def test_a_later_comparison_period_without_a_scenario_keeps_the_questions_scenario(bundle: Path) -> None:
    # The comparison defaulted to "historical 2020-2040", which does not exist, and the analysis failed.
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Nagpur"], period="2060-2080",
                                             compare_period="2020-2040"), _choose(SLUG), "ok"])
    answer = assistant.ask("How will heat days in Nagpur change between the 2030s and the 2070s?")
    assert answer.kind == "analysis" and (answer.plan.compare_scenario, answer.plan.compare_period) == ("ssp245", "2020-2040")


# ----- follow-ups: the model lists what changes (CHG-1084 phase 3; replaced CHG-1069c's word reader) ----------
def test_a_statistic_only_follow_up_keeps_the_previous_metric(bundle: Path) -> None:
    # D219: "And with the mean instead?" after a dry-spell ranking was read as Annual Mean Temperature.
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", scenario="ssp585"), _choose(DROUGHT), "ok"])
    first = assistant.ask("Rank Alpha districts by the longest dry spells under high emissions.")
    model.replies[:] = [_task("rank", state="Alpha", statistic="mean", follow_up_changes=["statistic"]), "ok"]
    second = assistant.ask("And with the mean instead?", previous=first.remember_plan(None))
    assert second.plan.metric.slug == DROUGHT and second.plan.statistic == "mean"
    assert second.plan.scenario == "ssp585" and second.plan.origins["scenario"].inherited
    # The model said only the statistic changes, so the metric step is skipped (design §6.2 rule 2).
    assert any(step["step"] == "metrics_kept" for step in second.trace)
    assert not any(step["step"] == "metrics" for step in second.trace) and not model.replies


def test_a_follow_up_naming_a_new_measure_leaves_the_metric_to_the_model(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha"), _choose(DROUGHT), "ok"])
    first = assistant.ask("Rank Alpha districts by the longest dry spells.")
    model.replies[:] = [_task("rank", state="Alpha", statistic="mean", follow_up_changes=["hazard", "statistic"]),
                        _choose(SLUG), "ok"]
    second = assistant.ask("And the mean extreme heat days instead?", previous=first.remember_plan(None))
    assert second.plan.metric.slug == SLUG
    assert not any(step.get("errors") for step in second.trace)


def test_a_place_change_still_goes_through_the_metric_step(bundle: Path) -> None:
    # Journey J3-07 pattern, "Do the same for Wardha": the model's list cannot rule out a new hazard (it never listed
    # "hazard" in the 2026-12-08 measurement), so the metric step runs and keeps the earlier measure itself.
    assistant, model = _assistant(bundle, [_task("compare_periods", **_CHANGE), _choose(SLUG), "ok"])
    first = assistant.ask("How will extreme heat days change in Nagpur?")
    model.replies[:] = [_task("compare_periods", places=["Wardha"], follow_up_changes=["place"]), _choose(SLUG), "ok"]
    second = assistant.ask("Do the same for Wardha.", previous=first.remember_plan(None))
    assert second.plan.metric.slug == SLUG and second.plan.places[0].district == "Wardha" and not model.replies
    assert any(step["step"] == "metrics" for step in second.trace)


def test_a_new_district_question_after_a_block_ranking_goes_to_district_level(bundle: Path) -> None:
    # Journey J3-08 (2026-12-08): the block level of the earlier ranking was kept and every revision failed. Since
    # S3 (CHG-1164) code sets the level from the published names (was a send-back).
    from india_resilience_tool.assistant.planner import Plan

    previous = Plan("analysis", task="rank", state="Alpha", level="block")
    carried = _task("compare_periods", level="block", follow_up_changes=["place", "task", "hazard"], **_CHANGE)
    assistant, _ = _assistant(bundle, [carried, _choose(SLUG), "ok"])
    answer = assistant.ask("How many more extreme heat days will Nagpur have?", previous=previous)
    assert answer.kind == "analysis" and answer.plan.level == "district"
    assert not [s for s in answer.trace if s["step"] == "task" and s.get("errors")]


# ----- CHG-1069d: Ask IRT-only labels and a metric named in the question ------------------------------------
def test_everyday_names_point_at_the_count_metrics_not_the_percentile_indices() -> None:
    # Label concepts A8 and A1: "hot days" are absolute counts, "warm nights" are tropical-night counts.
    from types import SimpleNamespace

    from india_resilience_tool.assistant.catalogue import ASSISTANT_LABELS
    from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS
    from india_resilience_tool.assistant.planner import named_metric

    assert set(ASSISTANT_LABELS) <= set(PERMITTED_METRICS)
    from india_resilience_tool.assistant.plain_labels import plain_name

    labels = {slug: ASSISTANT_LABELS.get(slug, METRICS_BY_SLUG[slug].label) for slug in PERMITTED_METRICS}
    catalogue = {slug: SimpleNamespace(label=label, name=plain_name(slug, label)) for slug, label in labels.items()}
    # D3 (CHG-1106): the everyday phrase "hot days" names no metric; the model picks the 30 or 35 °C count.
    assert named_metric("How many hot days will Lucknow have?", catalogue) is None
    assert named_metric("How many extreme heat days will Lucknow have?", catalogue) == "txge35_extreme_heat_days"
    assert named_metric("How many days at or above 30°C will Lucknow have?", catalogue) == "txge30_hot_days"
    assert named_metric("Will warm nights increase in Chennai?", catalogue) is None
    assert named_metric("Are unusually hot days rising?", catalogue) == "tx90p_hot_days_pct"


def test_named_metric_takes_the_longest_unique_name() -> None:
    from types import SimpleNamespace

    from india_resilience_tool.assistant.planner import named_metric

    catalogue = {slug: SimpleNamespace(label=label, name=label) for slug, label in (
        ("cold", "Cold Nights (TN <= 10°C)"), ("severe", "Severe Cold Nights (TN <= 5°C)"),
        ("trop25", "Tropical Nights (TR, TN > 25°C)"), ("trop28", "Tropical Nights (TR, TN > 28°C)"),
        ("heat", "Extreme Heat Days (TX ≥ 35°C)"))}
    assert named_metric("Where are severe cold nights most common?", catalogue) == "severe"
    assert named_metric("Do models agree that extreme heat days will rise?", catalogue) == "heat"
    assert named_metric("Will there be more than one extreme heat day?", catalogue) == "heat"
    assert named_metric("Tropical nights in Chennai", catalogue) is None  # shared name
    assert named_metric("Extreme heat days and cold nights in Pune", catalogue) is None  # two names
    assert named_metric("Where is heat worst?", catalogue) is None


def test_a_metric_named_in_the_question_is_included_when_the_model_picks_another(bundle: Path) -> None:
    # T28: "extreme heat days" was answered with the percentile hot-day index. S5 (CHG-1166): code includes the
    # named measure first (was a send-back); a ranking takes the first measure.
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha"), _choose(OUTDOOR), "ok"])
    answer = assistant.ask("Which Alpha districts get the most extreme heat days?")
    assert answer.plan.metric.slug == SLUG and not model.replies
    assert not any(step.get("errors") for step in answer.trace if step["step"] == "metrics")


# ----- CHG-1085: Ollama address -----------------------------------------------------------------------------
def test_ollama_defaults_to_the_ipv4_loopback_not_localhost(monkeypatch: pytest.MonkeyPatch) -> None:
    # "localhost" on Windows tried IPv6 first and added about 2 s to every model call.
    monkeypatch.delenv("IRT_ASSISTANT_OLLAMA_URL", raising=False)
    assert OllamaModel().base_url == "http://127.0.0.1:11434"
    monkeypatch.setenv("IRT_ASSISTANT_OLLAMA_URL", "http://gpu-box:11434")
    assert OllamaModel().base_url == "http://gpu-box:11434"


# ----- CHG-1084 phase 1: quoted evidence --------------------------------------------------------------------
def _errors(answer) -> list[str]:
    return [error for step in answer.trace for error in step.get("errors") or []]


def test_a_period_with_no_words_behind_it_gives_way_to_the_default(bundle: Path) -> None:
    # D130: "longest" was read as 2060-2080. No words, no value: the default applies, with no send-back (S2).
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", period="2060-2080"), _choose(DROUGHT), "ok"])
    answer = assistant.ask("Where in Alpha will dry spells be longest?")
    assert not _errors(answer)
    assert answer.plan.period == "2040-2060" and answer.plan.origins["period"].origin == "default"

def test_a_reworded_quote_is_disclosed_not_sent_back(bundle: Path) -> None:
    # S2 (decision D1): quotes are not checked against the user's spelling; the reading is shown in the answer.
    assistant, _ = _assistant(bundle, [
        _task("rank", state="Alpha", scenario="ssp585", evidence=_evidence(scenario="if nothing changes")),
        _choose(SLUG), "ok"])
    answer = assistant.ask("If no one acts, which Alpha districts get the most heat days?")
    assert not _errors(answer)
    choice = answer.plan.origins["scenario"]
    assert answer.plan.scenario == "ssp585" and choice.origin == "model" and choice.quote == "if nothing changes"
    assert "if nothing changes" in answer.text  # disclosed in the answer text, not only in the notes (D1 guard)

def test_a_span_quote_sets_the_period_its_end_year_falls_in(bundle: Path) -> None:
    # Time arithmetic stays in code: "over the next thirty years" from 2026 ends 2056 -> 2040-2060 (S2: code
    # sets it; was a send-back).
    from datetime import date

    assistant, _ = _assistant(bundle, [
        _task("compare_periods", places=["Nagpur"], period="2020-2040",
              evidence=_evidence(period="over the next thirty years")),
        _choose(SLUG), "ok"])
    assistant.planner.today = date(2026, 12, 4)
    answer = assistant.ask("How many heat days will Nagpur have over the next thirty years?")
    assert not _errors(answer)
    assert answer.plan.period == "2040-2060" and answer.plan.origins["period"].origin == "user"

def test_a_comparison_with_no_words_falls_back_and_a_worded_reference_is_not_a_default(bundle: Path) -> None:
    # S2: a comparison with no words behind it gives way to the 1990-2010 reference (was a send-back).
    assistant, _ = _assistant(bundle, [
        _task("compare_periods", places=["Nagpur"], compare_scenario="ssp245", compare_period="2020-2040"),
        _choose(SLUG), "ok"])
    answer = assistant.ask("Will Nagpur get more heat days than our parents had?")
    assert not _errors(answer)
    assert (answer.plan.compare_scenario, answer.plan.compare_period) == ("historical", "1990-2010")
    assert answer.plan.origins["compare_period"].origin == "default"
    worded, _ = _assistant(bundle, [
        _task("compare_periods", places=["Nagpur"], compare_scenario="historical", compare_period="1990-2010",
              evidence=_evidence(comparison="than our parents had")),
        _choose(SLUG), "ok"])
    choice = worded.ask("Will Nagpur get more heat days than our parents had?").plan.origins["compare_period"]
    assert choice.origin == "model" and choice.quote == "than our parents had"

def test_quotes_match_after_normalising_case_quotes_and_edge_punctuation() -> None:
    from india_resilience_tool.assistant.context import literal_value, quote_in

    assert quote_in("If No One Acts,", "if no one acts, which districts…")
    assert quote_in("today’s pace", "at today's pace")
    assert not quote_in("", "anything") and not quote_in("by 2070", "by 2050")
    periods = {"1990-2010", "2020-2040", "2040-2060", "2060-2080"}
    assert literal_value("scenario", "under SSP5-8.5", periods) == "ssp585"
    assert literal_value("scenario", "if nothing changes", periods) is None  # everyday wording: the model reads it
    assert literal_value("period", "by 2050", periods, 2026) == "2040-2060"
    assert literal_value("statistic", "the middle model", periods) is None


def test_the_rulings_table_is_in_the_prompt_and_its_examples_are_not_dev_or_probe_wording() -> None:
    # CHG-1084 §4.5: one rulings source; examples must not leak evaluation wording into the prompt.
    from india_resilience_tool.assistant.planner import RULINGS, _TASK_GUIDE, rulings_text

    evaluations = Path(__file__).resolve().parents[1] / "assistant" / "evaluations"
    questions = []
    for name in ("tuning_set.json", "dev_selection_batch1.json", "dev_selection_batch2.json", "dev_selection_batch3.json",
                 "paraphrase_probe_v1.json"):
        for item in json.loads((evaluations / name).read_text(encoding="utf-8"))["questions"]:
            questions += [text.lower() for text in [*item.get("setup", []), item["question"]]]
    examples = [e.lower() for *_, items in RULINGS for e in items]
    assert not [e for e in examples if any(e in q for q in questions)]
    prompt_questions = [line[3:].strip().lower() for line in _TASK_GUIDE.splitlines() if line.startswith("Q: ")]
    assert not [q for q in prompt_questions if q in questions]
    assert all(idea in rulings_text() for _, idea, _, _ in RULINGS)


def test_overlapping_quotes_are_disclosed_not_sent_back(bundle: Path) -> None:
    # CHG-1084 follow-up sent back "halfway through the spread" quoted for two selections; S2 (D1) discloses both
    # readings instead. A literal statistic word is not needed: the model's reading is shown for the user to check.
    words = "the model halfway through the spread"
    assistant, _ = _assistant(bundle, [
        _task("compare_periods", places=["Nagpur"], scenario="ssp245", statistic="median",
              evidence=_evidence(scenario=words, statistic="halfway through the spread")),
        _choose(SLUG), "ok"])
    answer = assistant.ask(f"Going by {words}, how many heat days will Nagpur have?")
    assert not _errors(answer)
    assert answer.plan.origins["statistic"].origin == "model" and answer.plan.statistic == "median"

def test_a_follow_up_prompt_says_evidence_comes_from_the_new_message_only(bundle: Path) -> None:
    from india_resilience_tool.assistant.planner import Plan, Turn

    prompt = Turn("And a generation after that?", previous=Plan("analysis", task="compare_periods")).prompt()
    assert "evidence quotes only words in the new message" in prompt


# ----- CHG-1084 D4: reasoning per planning step -------------------------------------------------------------
def test_a_step_can_read_at_its_own_reasoning_setting_without_changing_the_model(bundle: Path) -> None:
    class Recording(ScriptedModel):
        thinks: list = []
        think = "low"

        def chat(self, messages, schema=None, think=None):
            self.thinks.append(think)
            return super().chat(messages, schema)

    model = Recording([_task("rank", state="Alpha", limit=1), _choose(SLUG), "Akola leads."])
    answer = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False, step_think={"task": "medium"}, read_clarity=False).ask(
        "Top district in Alpha for heat days?")
    assert answer.kind == "analysis"
    assert model.thinks == ["medium", None, None] and model.think == "low"  # task step only; explanation untouched
    assert next(step for step in answer.trace if step["step"] == "task")["think"] == "medium"


# ----- CHG-1069b: choose and disclose instead of asking -----------------------------------------------------
_ASK = {"kind": "clarify", "metrics": [], "clarify_question": "Which measure?", "clarify_options": ["A", "B"]}


def test_a_one_hazard_question_is_answered_with_the_other_measures_listed(bundle: Path) -> None:
    # Qwen 3.8 asked "which kind?" for named hazards with several acceptable metrics (14 unneeded asks, D4 record).
    _write_metric(bundle, "txge30_hot_days")
    model = ScriptedModel([_task("rank", state="Alpha", families=["daytime heat"]), _ASK, _choose(SLUG), "ok"])
    answer = Assistant(model, bundle, slugs=(*METRICS, FLOOD, "txge30_hot_days"), warm_up=False, read_clarity=False).ask(
        "Which Alpha districts get the hottest days?")
    assert answer.kind == "analysis" and answer.plan.metric.slug == SLUG
    assert any("the question is about one hazard (daytime heat)" in e for e in _errors(answer))
    assert "Other measures you can ask for: Days at or above 30 °C." in answer.text  # CHG-1106, CHG-1082


def test_a_broad_question_across_hazards_may_still_ask(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", families=["daytime heat", "workplace heat stress"]),
                                       _ASK])
    answer = assistant.ask("Where in Alpha is heat worst?")
    assert answer.kind == "clarify" and not _errors(answer)


def test_a_risk_question_about_one_hazard_still_asks_first(bundle: Path) -> None:
    # Ruling 3 (R03): a risk with no named measure gets one focused question, even within one hazard group.
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", families=["daytime heat"]), _ASK])
    answer = assistant.ask("Which Alpha districts have the highest heat risk?")
    assert answer.kind == "clarify" and not _errors(answer)


# ----- T35/T36: daily years versus published periods -------------------------------------------------------
def test_an_unpublished_interval_is_not_demanded_as_the_period() -> None:
    # T36 failed in every run: "the user asked for period 2041-2060, not 2040-2060", which no reply can satisfy.
    from india_resilience_tool.assistant.context import stated_selections

    periods = {"1990-2010", "2020-2040", "2040-2060", "2060-2080"}
    assert stated_selections("the longest monsoon dry spell in Nagpur in 2033-2052", periods, 2026).period is None
    assert stated_selections("hot days in Nagpur in 2040-2060", periods, 2026).period == "2040-2060"


def test_a_close_interval_is_shown_as_the_published_period_with_a_note() -> None:
    # User ruling 2026-12-05: 2041-2060 is the published 2040-2060 period, said so.
    from india_resilience_tool.assistant.context import CLOSE_PERIOD_NOTE, stated_selections

    periods = {"1990-2010", "2020-2040", "2040-2060", "2060-2080"}
    read = stated_selections("extreme heat days in Nagpur in 2041-2060", periods, 2026)
    assert read.period == "2040-2060"
    assert CLOSE_PERIOD_NOTE.format(asked="2041-2060", period="2040-2060") in read.notes
    assert stated_selections("hot days in 2081-2100", periods, 2026).period is None  # not close to any period


def test_the_task_prompt_stays_without_the_reverted_daily_additions() -> None:
    # 2026-12-05: the season rule, daily variable meanings and the longer late-period ruling cost about four probe
    # questions together on GPT-OSS at low (prompt dilution); removed, T35-T37 to be solved separately.
    from datetime import date

    from india_resilience_tool.assistant.planner import Planner

    prompt = Planner(None, {}, [], today=date(2026, 12, 5)).task_prompt()
    assert "A question limited to a season" not in prompt and "never declined for a late period" not in prompt


def test_tropical_nights_without_a_threshold_default_to_25_c_and_say_the_standard_is_20() -> None:
    from india_resilience_tool.assistant.metric_cards import CARDS_BY_SLUG

    assert "default for 'tropical nights'" in CARDS_BY_SLUG["tasmin_tropical_nights_gt25"].measures
    assert "20°C" in CARDS_BY_SLUG["tasmin_tropical_nights_gt25"].measures


def test_the_method_rule_says_an_overall_combined_score_is_a_composite_index() -> None:
    # T39: "weights and inputs of IRT's overall climate risk score" was answered with four published metrics.
    from india_resilience_tool.assistant.planner import _TASK_RULES

    assert "an overall score, index or rating that combines indicators" in _TASK_RULES["method"]
    assert "individual indicators are not listed in its place" in _TASK_RULES["method"]


# ----- CHG-1082 phase 1: reader-facing text has no codes or data names --------------------------------------
def _public_parts(answer: Answer) -> list[str]:
    table = answer.table or {}
    return [answer.text, *answer.notes, str(table.get("title", "")), str(table.get("source", "")),
            *map(str, table.get("columns", []))]


_STATED = _choose(SLUG, DROUGHT, conditions=[{"metric": SLUG, "comparator": "≥", "value": 90},
                                             {"metric": DROUGHT, "comparator": ">", "value": 85}])


@pytest.mark.parametrize(("replies", "question"), [
    ([_task("rank", state="Alpha", limit=2), _choose(SLUG), "ok"], "Top 2 hottest districts in Alpha?"),
    ([_task("compare_periods", scenario="ssp585", period="2040-2060", compare_scenario="historical",
            compare_period="1990-2010", **_CHANGE), _choose(SLUG), "ok"],
     "How will extreme heat days in Nagpur change from 1990-2010 to 2040-2060 under SSP5-8.5?"),
    ([_task("compare_places", places=["Nagpur", "Wardha"]), _choose(SLUG), "ok"],
     "Compare extreme heat days in Nagpur and Wardha."),
    ([_task("threshold_crossing", places=["Nagpur"], scenario="ssp245"),
      _choose(SLUG, threshold={"comparator": "≥", "value": 125}), "ok"],
     "When will Nagpur reach 125 extreme heat days a year under SSP2-4.5?"),
    ([_task("profile", places=["Nagpur"])], "Profile Nagpur"),
    ([_task("screen", state="Alpha"), _STATED], "Alpha districts with at least 90 hot days and more than 85 drought months"),
])
def test_code_written_text_shows_no_codes_or_data_names(bundle: Path, replies: list, question: str) -> None:
    from india_resilience_tool.assistant.checks import hard_jargon

    assistant, _ = _assistant(bundle, replies)
    answer = assistant.ask(question)
    assert answer.kind == "analysis"
    assert [hit for part in _public_parts(answer) for hit in hard_jargon(part, assistant.catalogue)] == []
    assert "draft default" not in " ".join(_public_parts(answer))


def test_a_model_reason_addresses_the_reader_not_the_user(bundle: Path) -> None:
    reason = _choose(SLUG)
    reason["reason"] = "It counts days at or above 35 °C, matching the user’s request."
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=1), reason, "ok"])
    text = assistant.ask("Which district in Alpha is hottest?").text
    assert "matching your request" in text and "the user" not in text


def test_an_explanation_with_a_scenario_code_or_percentage_points_for_days_is_sent_back(bundle: Path) -> None:
    plan = _task("compare_periods", scenario="ssp585", period="2040-2060", compare_scenario="historical",
                 compare_period="1990-2010", **_CHANGE)
    assistant, _ = _assistant(bundle, [plan, _choose(SLUG), "Days rise under ssp585 by 30 percentage points.",
                                       "Days at or above 35 °C in Nagpur rise by mid-century."])
    answer = assistant.ask("How will extreme heat days in Nagpur change from 1990-2010 to 2040-2060 under SSP5-8.5?")
    first = next(step for step in answer.trace if step["step"] == "explain" and step["attempt"] == 1)
    assert any("never codes" in p for p in first["problems"])
    assert any("never as percentage points" in p for p in first["problems"])
    assert "ssp585" not in answer.text and "Days at or above 35 °C in Nagpur rise by mid-century." in answer.text


def test_reader_wording_checks_on_their_own() -> None:
    from india_resilience_tool.assistant.catalogue import column_words, selection_words
    from india_resilience_tool.assistant.checks import hard_jargon, unit_wording_problems

    found = hard_jargon("Days under ssp245; see days_tx_ge_35C__ssp245__2040-2060__median and change_pct.")
    assert {"days_tx_ge_35C__ssp245__2040-2060__median", "ssp245", "change_pct"} <= set(found)
    assert hard_jargon("Under SSP5-8.5 (very high emissions), 2040-2060.") == []
    assert hard_jargon("uses txge35_extreme_heat_days", ["txge35_extreme_heat_days"]) == ["txge35_extreme_heat_days"]
    assert unit_wording_problems("a rise of 3 percentage points", ["days"])
    assert not unit_wording_problems("a rise of 3 percentage points", ["%"])
    assert selection_words("historical", "1990-2010") == "1990-2010 (historical model runs)"
    assert selection_words("ssp585", "2040-2060") == "2040-2060 under SSP5-8.5 (very high emissions)"
    assert column_words("days_tx_ge_35C__ssp245__2040-2060__median") == (
        "2040-2060 under SSP2-4.5 (intermediate emissions), median of the climate models")


# ----- wave 1 gap fix 2: block rankings within one district (C-06) ------------------------------------------
def _write_blocks(root: Path, slug: str = SLUG, extra: tuple = ()) -> None:
    """Block masters and per-model series for Alpha: three Nagpur blocks within 1.5 days, one Wardha block far
    higher; five models spread ±20 around each block, so the models disagree by 40 days about a single block.
    ``extra`` adds ``(district, block, value)`` rows."""
    prefix = METRICS_BY_SLUG[slug].periods_metric_col
    blocks = [("Nagpur", "N1", 100.0), ("Nagpur", "N2", 101.0), ("Nagpur", "N3", 99.5), ("Wardha", "W1", 150.0),
              *extra]
    pairs = [("historical", "1990-2010"), ("ssp245", "2020-2040"), ("ssp245", "2040-2060"), ("ssp245", "2060-2080"),
             ("ssp585", "2020-2040"), ("ssp585", "2040-2060"), ("ssp585", "2060-2080")]
    rows, models = [], []
    for district, block, base in blocks:
        key = f"alpha|{district.lower()}|{block.lower()}"
        rows.append({"block": block, "district": district, "state": "Alpha", "block_key": key,
                     **{f"{prefix}__{s}__{p}__{stat}": base for s, p in pairs for stat in ("mean", "median")}})
        for year in range(1990, 2061):
            scenario = "historical" if year <= 2014 else "ssp245"
            models += [{"year": year, "value": base + offset, "scenario": scenario, "model": f"M{i}", "block_key": key}
                       for i, offset in enumerate((-20, -10, 0, 10, 20), start=1)]
    for family, frame in (("masters", rows), ("yearly_models", models)):
        path = root / "metrics" / slug / family / "admin" / "block" / "state=Alpha.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(frame).to_parquet(path)


def test_a_block_ranking_can_cover_one_named_district(bundle: Path) -> None:
    # Journey J3-05 (2026-12-08): "blocks in Nagpur district" ranked every block in the state.
    _write_blocks(bundle)
    assistant, _ = _assistant(bundle, [_task("rank", places=["Nagpur"], level="block"), _choose(SLUG), "ok"])
    answer = assistant.ask("Which blocks in Nagpur district get the most extreme heat days?")
    assert answer.kind == "analysis" and (answer.plan.scope_district, answer.plan.state) == ("Nagpur", "Alpha")
    assert [row["block"] for row in answer.table["rows"]] == ["N2", "N1", "N3"]  # no Wardha block
    assert "3 of 3 published blocks of Nagpur district had values" in answer.text
    # The top blocks are 1.5 days apart while the models disagree by 40 about one block (briefing-template rule).
    assert "**N2** is highest at" in answer.text and "so their order is uncertain" in answer.text


def test_a_follow_up_keeps_the_district_scope_of_a_block_ranking(bundle: Path) -> None:
    # Journey J3-06: the model copies the plan's own place label ("Nagpur, Alpha") while the state is set, which
    # place resolution rejected before gap fix 2.
    _write_blocks(bundle)
    assistant, model = _assistant(bundle, [_task("rank", places=["Nagpur"], level="block"), _choose(SLUG), "ok"])
    first = assistant.ask("Which blocks in Nagpur district get the most extreme heat days?")
    model.replies[:] = [_task("rank", places=["Nagpur, Alpha"], state="Alpha", level="block", scenario="ssp585",
                              evidence=_evidence(scenario="high emissions"), follow_up_changes=["scenario"]), "ok"]
    second = assistant.ask("And under high emissions?", previous=first.remember_plan(None))
    assert second.kind == "analysis" and second.plan.scope_district == "Nagpur" and second.plan.scenario == "ssp585"
    assert {row["block"] for row in second.table["rows"]} == {"N1", "N2", "N3"} and not model.replies


def test_a_block_ranking_names_at_most_one_district(bundle: Path) -> None:
    _write_blocks(bundle)
    two = _task("rank", places=["Nagpur", "Wardha"], level="block")
    assistant, _ = _assistant(bundle, [two, _task("rank", places=["Nagpur"], level="block"), _choose(SLUG), "ok"])
    answer = assistant.ask("Which blocks in Nagpur and Wardha districts get the most extreme heat days?")
    first = next(step for step in answer.trace if step["step"] == "task")
    assert any("one named state or one named district" in error for error in first["errors"])


def test_a_place_label_with_its_state_resolves_when_the_state_is_known() -> None:
    from india_resilience_tool.assistant.data import Place, resolve_place

    places = [Place("Maharashtra", "Nagpur", "maharashtra|nagpur"), Place("Odisha", "Cuttack", "odisha|cuttack")]
    assert resolve_place("Nagpur, Maharashtra", places, "Maharashtra").kind == "district"
    assert resolve_place("Nagpur, Maharashtra", places).kind == "district"
    assert resolve_place("Nagpur, Maharashtra", places, "Odisha").kind == "none"  # the two states disagree


def test_a_ranking_of_one_district_ranks_its_blocks(bundle: Path) -> None:
    # Journey J3-07: "Do the same for Wardha district" came back as a district ranking of one place. Since S3
    # (CHG-1164) code ranks that district's blocks (was a send-back).
    _write_blocks(bundle)
    one = _task("rank", places=["Nagpur"], level="district")
    assistant, _ = _assistant(bundle, [one, _choose(SLUG), "ok"])
    answer = assistant.ask("Do the same for Nagpur district.")
    assert not [s for s in answer.trace if s["step"] == "task" and s.get("errors")]
    assert answer.kind == "analysis" and answer.plan.scope_district == "Nagpur" and answer.plan.level == "block"


# ----- wave 1 gap fix 3: blocks as places (C-02) ------------------------------------------------------------
def test_a_named_block_gets_its_own_profile(bundle: Path) -> None:
    # Journey J3-09 (2026-12-08): "the hazard profile of Hingna block" got a clarifying question.
    _write_blocks(bundle)
    assistant, _ = _assistant(bundle, [_task("profile", places=["N1"], level="block")])
    answer = assistant.ask("Give me the hazard profile of N1 block.")
    place = answer.plan.places[0]
    assert answer.kind == "analysis" and (place.block, place.district, answer.plan.level) == ("N1", "Nagpur", "block")
    row = next(r for r in answer.table["rows"] if r["hazard"] == "Daytime heat")
    assert row["future"] == 100.0  # read from the block master, not the district's


def test_two_blocks_can_be_compared(bundle: Path) -> None:
    # Journey J3-10: comparing two blocks ended in an error.
    _write_blocks(bundle)
    assistant, _ = _assistant(bundle, [_task("compare_places", places=["N1", "N2"], level="block",
                                                     families=["daytime heat"]), _choose(SLUG), "ok"])
    answer = assistant.ask("How does N1 compare with N2 on extreme heat days?")
    assert answer.kind == "analysis" and [p.block for p in answer.plan.places] == ["N1", "N2"]
    row = answer.table["rows"][0]
    assert row["matched models"] == 5 and row["median paired difference"] == -1.0  # N1 minus N2, model by model
    # Review B8: both counts were named "models higher in Nagpur", so the second replaced the first.
    assert row["models higher in N1"] == 0 and row["models higher in N2"] == 5


@pytest.mark.parametrize(("blocks", "finding"), [
    (["N1", "N4"], "N1 block, Nagpur district, Alpha and N4 block, Nagpur district, Alpha are equal at 100"),
    (["N3", "N1", "N4"], "N1 block, Nagpur district, Alpha and N4 block, Nagpur district, Alpha tie for highest at 100"),
    (["N1", "N4", "N5"], "all 3 places are equal at 100"),
    (["N1", "N2"], "N2 block, Nagpur district, Alpha is highest at 101"),
])
def test_a_comparison_names_every_place_that_ties(bundle: Path, blocks: list[str], finding: str) -> None:
    # Review B8: "Ernakulam is highest at 0 days/year" when Ernakulam and Chennai both had 0 (the first listed won).
    _write_blocks(bundle, extra=(("Nagpur", "N4", 100.0), ("Nagpur", "N5", 100.0)))
    assistant, _ = _assistant(bundle, [_task("compare_places", places=blocks, level="block",
                                             families=["daytime heat"]), _choose(SLUG), "ok"])
    answer = assistant.ask(f"How do {', '.join(blocks)} compare on extreme heat days?")
    assert answer.kind == "analysis" and finding in answer.text, answer.text


def test_a_block_named_as_a_district_goes_to_block_level(bundle: Path) -> None:
    # S3 (CHG-1164): every name is a published block and none a district, so code sets block (was a send-back).
    _write_blocks(bundle)
    as_district = _task("compare_places", places=["N1", "N2"])
    assistant, _ = _assistant(bundle, [as_district, _choose(SLUG), "ok"])
    answer = assistant.ask("How does N1 compare with N2 on extreme heat days?")
    assert not [s for s in answer.trace if s["step"] == "task" and s.get("errors")]
    assert answer.kind == "analysis" and answer.plan.level == "block"


def test_a_name_shared_by_a_district_and_a_block_is_the_block_only_when_the_question_says_block(bundle: Path) -> None:
    # "Nagpur" is a district and a block. The literal word "block" decides (a fact of the wording, like a number).
    _write_blocks(bundle, extra=(("Nagpur", "Nagpur", 98.0),))
    block_plan = _task("profile", places=["Nagpur"], level="block")
    assistant, _ = _assistant(bundle, [block_plan])
    said = assistant.ask("Tell me about Nagpur block.")
    assert said.kind == "analysis" and said.plan.places[0].block == "Nagpur"
    assistant, _ = _assistant(bundle, [block_plan])
    unsaid = assistant.ask("Tell me about Nagpur.")
    assert not [s for s in unsaid.trace if s["step"] == "task" and s.get("errors")]  # S3: code sets district (was a send-back)
    assert unsaid.plan.level == "district" and unsaid.plan.places[0].block is None


def test_block_names_resolve_with_spelling_variants_ambiguity_and_their_own_label() -> None:
    from india_resilience_tool.assistant.data import Place, resolve_block

    blocks = [Place("Odisha", "Cuttack", "odisha|cuttack|cuttacksadar", block="Cuttacksadar"),
              Place("Maharashtra", "Pune", "maharashtra|pune|khed", block="Khed"),
              Place("Maharashtra", "Ratnagiri", "maharashtra|ratnagiri|khed", block="Khed")]
    assert [p.block for p in resolve_block("Cuttack Sadar block", blocks).matches] == ["Cuttacksadar"]
    assert len(resolve_block("Khed", blocks).matches) == 2  # asked about, never chosen
    assert [p.district for p in resolve_block("Khed, Ratnagiri", blocks).matches] == ["Ratnagiri"]
    label = blocks[1].label
    assert label == "Khed block, Pune district, Maharashtra"
    assert resolve_block(label, blocks).matches == (blocks[1],)



# ----- district briefing (CHG-1111, C-05) -------------------------------------------------------------------
def test_a_heat_briefing_is_written_with_its_sections_and_block_table(bundle: Path, tmp_path: Path,
                                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("IRT_ASSISTANT_BRIEFING_DIR", str(tmp_path / "briefings"))
    _write_blocks(bundle)
    assistant, _ = _assistant(bundle, [_task("briefing", places=["Nagpur"], families=["daytime heat"])])
    answer = assistant.ask("Make a heat briefing for Nagpur district.")
    assert answer.kind == "briefing" and answer.briefing["focus"] == "heat"
    assert answer.briefing["sections"][2] == "heat_profile" and answer.briefing["gaps_labelled"] == ["guidance",
                                                                                                    "observations"]
    page = Path(answer.briefing["files"]["html"]).read_text(encoding="utf-8")
    assert "Nagpur district" in page and "N2" in page  # the district's blocks, from the block master
    assert {row["hazard"] for row in answer.table["rows"]} == {"Daytime heat", "Outdoor heat stress"}


def test_a_briefing_naming_no_hazard_asks_first_and_the_reply_gives_all_hazards(
        bundle: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Journey J3-20/J3-22 (decision 2026-12-08): suggest the headline hazards and ask.
    monkeypatch.setenv("IRT_ASSISTANT_BRIEFING_DIR", str(tmp_path / "briefings"))
    request = _task("briefing", places=["Nagpur"])
    assistant, model = _assistant(bundle, [request])
    asked = assistant.ask("Prepare a district briefing for Nagpur.")
    assert asked.kind == "clarify" and asked.plan.clarify_options[0] == "All the headline hazards"
    model.replies[:] = [_task("briefing", places=["Nagpur"])]  # the reply to the focus question names no single hazard
    answer = assistant.ask("Yes, all the headline hazards.", pending=asked.pending)
    assert answer.kind == "briefing" and answer.briefing["focus"] == "all_headline_hazards"
    assert answer.briefing["sections"][2] == "hazard_profile"


def test_a_follow_up_briefing_keeps_the_place_and_changes_only_the_scenario(
        bundle: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Journey J3-19: "Make the same briefing for the high-emissions scenario."
    monkeypatch.setenv("IRT_ASSISTANT_BRIEFING_DIR", str(tmp_path / "briefings"))
    assistant, model = _assistant(bundle, [_task("briefing", places=["Nagpur"], families=["daytime heat"])])
    first = assistant.ask("Make a heat briefing for Nagpur district.")
    assert first.remember_plan(None) is first.plan  # a briefing is kept for follow-ups
    model.replies[:] = [_task("briefing", places=["Nagpur, Alpha"], families=["daytime heat"], scenario="ssp585",
                              evidence=_evidence(scenario="high-emissions"), follow_up_changes=["scenario"])]
    second = assistant.ask("Make the same briefing for the high-emissions scenario.", previous=first.remember_plan(None))
    assert second.kind == "briefing" and second.plan.scenario == "ssp585" and second.briefing["focus"] == "heat"


def test_a_briefing_naming_some_hazards_covers_those_only(bundle: Path, tmp_path: Path,
                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("IRT_ASSISTANT_BRIEFING_DIR", str(tmp_path / "briefings"))
    assistant, _ = _assistant(bundle, [_task("briefing", places=["Nagpur"], families=["drought", "daytime heat"])])
    answer = assistant.ask("Make a briefing on drought and daytime heat for Nagpur.")
    assert answer.briefing["focus"] == "selected_hazards"
    assert {row["hazard"] for row in answer.table["rows"]} == {"Daytime heat", "Drought"}


def test_a_profile_naming_one_hazard_becomes_that_hazards_change(bundle: Path) -> None:
    # 2026-12-09: "Tell me more about the hot nights" after a profile kept task profile with one family. Since S3
    # (CHG-1164) code runs the change over time for that hazard (was a send-back).
    one = _task("profile", places=["Nagpur"], families=["daytime heat"])
    assistant, _ = _assistant(bundle, [one, _choose(SLUG), "ok"])
    answer = assistant.ask("Tell me more about extreme heat days in Nagpur.")
    assert not [s for s in answer.trace if s["step"] == "task" and s.get("errors")]
    assert answer.plan.task == "compare_periods" and answer.kind == "analysis"



def test_picking_our_own_all_hazards_option_gives_an_all_hazards_briefing(bundle: Path, tmp_path: Path,
                                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    # A clicked option arrives as "1" and becomes the option's own text: an exact match, not a reading.
    monkeypatch.setenv("IRT_ASSISTANT_BRIEFING_DIR", str(tmp_path / "briefings"))
    assistant, model = _assistant(bundle, [_task("briefing", places=["Nagpur"])])
    asked = assistant.ask("Prepare a district briefing for Nagpur.")
    model.replies[:] = [_task("briefing", places=["Nagpur"], families=["daytime heat"])]  # a partial reading
    answer = assistant.ask("1", pending=asked.pending)
    assert answer.kind == "briefing" and answer.briefing["focus"] == "all_headline_hazards"


# ----- CHG-1112: observed-data answers are out of scope ---------------------------------------------------
def test_the_task_schema_offers_no_observed_daily_route() -> None:
    # 2026-12-09: an "observed" option drew "Will it rain in Pune next week?" into an observed daily rain count.
    from india_resilience_tool.assistant.planner import TASK_SCHEMA

    daily = TASK_SCHEMA["properties"]["daily"]
    assert "source" not in daily["properties"] and "source" not in daily["required"]


def test_a_reply_that_is_one_of_our_plain_name_options_names_that_metric() -> None:
    # CHG-1119: options show plain names; clicking one must still pick that metric (exact match on our own text).
    from types import SimpleNamespace

    from india_resilience_tool.assistant.planner import named_metric

    catalogue = {"txge35_extreme_heat_days": SimpleNamespace(label="Extreme Heat Days (TX ≥ 35°C)",
                                                             name="Days at or above 35 °C"),
                 "txge30_hot_days": SimpleNamespace(label="Days at or Above 30°C (TX ≥ 30°C)",
                                                    name="Days at or above 30 °C")}
    assert named_metric("Days at or above 35 °C", catalogue) == "txge35_extreme_heat_days"


# ----- CHG-1082 phase 2: the model writes the answer from a code-built brief ------------------------------
def test_a_written_answer_that_names_neither_place_nor_measure_falls_back_to_the_code_finding(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG), "ok", "still ok"])
    answer = assistant.ask("Top 2 hottest districts in Alpha?")
    attempts = [step for step in answer.trace if step["step"] == "explain"]
    assert len(attempts) == 2 and all(any("name the place" in p for p in s["problems"]) for s in attempts)
    assert answer.text.startswith("**Akola (Alpha)** leads")


def test_a_written_answer_with_a_bracketed_code_has_it_removed(bundle: Path) -> None:
    # S6 (CHG-1167): code removes the bracketed code (was a send-back).
    coded = "Akola leads on days at or above 35 °C (TX ≥ 35°C) in Alpha."
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG), coded])
    answer = assistant.ask("Top 2 hottest districts in Alpha?")
    assert answer.text.startswith("Akola leads on days at or above 35 °C in Alpha.") and not model.replies
    assert "(TX" not in answer.text


def test_the_brief_carries_the_code_finding_selections_and_allowed_numbers(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG), "Akola leads in Alpha."])
    brief = assistant.ask("Top 2 hottest districts in Alpha?").brief
    assert brief["metrics"][0]["name"] == "Days at or above 35 °C" and "35 °C" in brief["metrics"][0]["counts"]
    assert any("standard choice" in line for line in brief["selections"])
    assert 120.0 in brief["allowed_numbers"] and brief["register"] == "standard"


def test_a_scenario_named_without_its_meaning_is_found() -> None:
    # CHG-1127: follow-up answers wrote "under SSP2-4.5" with no meaning anywhere (plain-language grade).
    from india_resilience_tool.assistant.checks import unexplained_scenarios

    assert unexplained_scenarios("Kuhi leads in 2040-2060 under SSP2-4.5.") == ["SSP2-4.5"]
    assert unexplained_scenarios("Under SSP2-4.5 (intermediate emissions), Kuhi leads.") == []
    assert unexplained_scenarios("No scenario here.") == []
    from india_resilience_tool.assistant.checks import explain_scenarios
    assert explain_scenarios("Kuhi leads under SSP2‑4.5; under SSP2‑4.5 it stays first.") == (
        "Kuhi leads under SSP2‑4.5 (intermediate emissions); under SSP2‑4.5 it stays first.")


def test_wet_bulb_gets_a_plain_gloss_when_the_text_gives_none() -> None:
    # CHG-1128: wet-bulb was the most common unexplained term in the plain-language grade.
    from india_resilience_tool.assistant.checks import explain_terms

    assert explain_terms("The highest wet-bulb temperature climbs to 27.6 °C.") == (
        "The highest wet-bulb temperature (a measure that combines heat and humidity) climbs to 27.6 °C.")
    explained = "Wet-bulb temperature, which combines heat and humidity, climbs to 27.6 °C."
    assert explain_terms(explained) == explained


def test_the_models_reason_line_says_measure_and_starts_with_a_capital() -> None:
    # CHG-1129: "you asked about agreement on the tropical nights metric" read as jargon in the grade.
    from india_resilience_tool.assistant.loop import _second_person

    assert _second_person("the user asked about the tropical nights metric") == (
        "You asked about the tropical nights measure")


# ----- CHG-1130 (CHG-1082 phase 3): re-explaining the previous answer -------------------------------------
def test_a_wording_only_follow_up_rewrites_the_previous_brief_without_a_new_analysis(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG),
                                           "Akola leads in Alpha with 120 days a year."])
    first = assistant.ask("Top 2 hottest districts in Alpha?")
    model.replies[:] = [_task("rank", state="Alpha", limit=2, follow_up_changes=["wording"]),
                        "Akola in Alpha gets the most very hot days: about 120 a year."]
    second = assistant.ask("Explain that in simple words.", previous=first.remember_plan(None))
    assert second.register == "simple" and second.brief["register"] == "simple"
    assert not any(step["step"] == "execute" for step in second.trace)
    assert [m.slug for m in second.plan.metrics] == [m.slug for m in first.plan.metrics]
    assert second.text.startswith("Akola in Alpha gets the most very hot days")


def test_a_re_explanation_with_a_new_number_is_sent_back(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG),
                                           "Akola leads in Alpha with 120 days a year."])
    first = assistant.ask("Top 2 hottest districts in Alpha?")
    model.replies[:] = [_task("rank", state="Alpha", limit=2, follow_up_changes=["wording"]),
                        "Akola in Alpha gets 999 hot days.", "Akola in Alpha gets about 120 hot days a year."]
    second = assistant.ask("Say it more simply.", previous=first.remember_plan(None))
    attempts = [step for step in second.trace if step["step"] == "explain"]
    assert attempts[0]["unverified"] == ["999"] and "999" not in second.text


# ----- C-13 runnable plans and answer modes (CHG-1144) ------------------------------------------------
def _spec(**fields) -> dict:
    base = {"task": "compare_periods", "metrics": [SLUG], "level": "district", "state": None,
            "places": [{"state": "Alpha", "district": "Wardha", "block": None}], "period": "2040-2060",
            "scenario": "ssp245"}
    return {**base, **fields}


def test_a_runnable_option_passes_the_planners_checks(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [])
    assert assistant.plan_is_runnable(_spec())
    plan, errors = assistant.plan_from_spec(_spec(), user_slots=("horizon",))
    assert not errors and plan.places[0].district == "Wardha" and plan.compare_period == "1990-2010"
    assert plan.origins["period"].origin == "user" and plan.origins["scenario"].origin == "default"


@pytest.mark.parametrize("change", [
    {"metrics": ["not_a_metric"]},                                              # not permitted
    {"places": [{"state": "Alpha", "district": "Nowhere", "block": None}]},     # does not resolve
    {"places": [{"state": None, "district": "Akola", "block": None}]},          # ambiguous without its state
    {"period": "2050-2070"},                                                    # not published
    {"scenario": "historical"},                                                 # historical runs are 1990-2010
    {"task": "threshold_crossing"},                                             # needs the user's number
    {"task": "compare_places"},                                                 # needs two places
    {"task": "rank", "places": [], "state": None, "level": "block"},            # a block ranking needs an area
    {"task": "compare_periods", "metrics": [FLOOD]},                            # a snapshot has no periods
])
def test_an_option_the_planner_would_reject_is_not_runnable(bundle: Path, change: dict) -> None:
    assistant, _ = _assistant(bundle, [])
    assert not assistant.plan_is_runnable(_spec(**change))


def test_every_answer_carries_its_mode(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("profile", places=["Akola"])])
    assert assistant.ask("Tell me about Akola").mode == "guided_question"
    assistant, _ = _assistant(bundle, [_task("advice", places=["Nagpur", "Wardha"])])
    assert assistant.ask("What should Nagpur and Wardha do about heat deaths?").mode == "decline"


# ----- C-13 guided questions, alternative readings, restatement, decline offers (CHG-1145) ----------------
def test_a_goal_only_opener_without_a_place_asks_for_it_with_a_typed_entry(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("clarify", clarity="goal_only", need="a heat plan",
                                             families=["daytime heat"])])
    answer = assistant.ask("Our team is writing a heat plan. Can you help?")
    assert answer.mode == "guided_question" and answer.question_slot == "place"
    assert answer.options == [{"label": "Type the district or block", "slot": "place", "maps_to": {}, "free_text": True}]
    assert answer.pending.guided and answer.pending.asked_slots == ["place"] and answer.pending.group == "heat"


def test_a_goal_only_opener_with_a_place_never_answers_at_once_and_offers_show_me(bundle: Path) -> None:
    # The model planned a briefing; a goal-only first turn still gets one question (design §1).
    assistant, _ = _assistant(bundle, [_task("briefing", places=["Wardha"], clarity="goal_only", need="a briefing")])
    answer = assistant.ask("We must brief our collector on climate change in Wardha.")
    assert answer.kind == "clarify" and answer.question_slot == "hazard"
    assert answer.options[-1]["slot"] == "show_me"
    assert all(assistant.plan_is_runnable(o["maps_to"]) for o in answer.options)
    assert {o["label"] for o in answer.options} >= {"Heat", "Drought"}  # unpublished hazards are not offered


def test_never_ask_a_settled_slot_and_answer_after_three_questions(bundle: Path) -> None:
    opener = _task("clarify", clarity="goal_only", need="a heat plan", families=["daytime heat"])
    assistant, model = _assistant(bundle, [opener])
    first = assistant.ask("Our team is writing a heat plan. Can you help?")
    model.replies[:] = [_task("clarify", places=["Wardha"], clarity="goal_only", families=["daytime heat"])]
    second = assistant.ask("Wardha", pending=first.pending)
    assert second.question_slot == "hazard_detail"  # place and hazard are settled
    model.replies[:] = [_task("clarify", places=["Wardha"], clarity="goal_only", families=["daytime heat"])]
    third = assistant.ask("The very hot days", pending=second.pending)
    assert third.question_slot == "horizon" and third.pending.asked_slots == ["place", "hazard_detail", "horizon"]
    model.replies[:] = [_task("clarify", places=["Wardha"], clarity="goal_only", families=["daytime heat"]),
                        "Wardha gets more very hot days."]
    fourth = assistant.ask("Not sure", pending=third.pending)
    assert fourth.kind == "analysis" and fourth.mode == "restate"  # the limit is reached: standard choices
    assert fourth.plan.places[0].district == "Wardha" and fourth.plan.metrics[0].slug == SLUG


def test_show_me_runs_the_standard_plan_and_restates_the_need(bundle: Path) -> None:
    assistant, model = _assistant(bundle, [_task("clarify", places=["Wardha"], clarity="goal_only",
                                                 need="briefing the collector")])
    first = assistant.ask("We must brief our collector on climate change in Wardha.")
    calls = len(model.calls)
    model.replies[:] = ["Wardha's headline hazards."]
    answer = assistant.ask(str(len(first.options)), pending=first.pending)  # the last option is 'just show me'
    assert answer.kind == "analysis" and answer.plan.task == "profile" and answer.mode == "restate"
    assert answer.text.startswith("Here is what I understood") and "briefing the collector" in answer.text
    assert answer.restate["period"] == "standard" and answer.restate["scenario"] is None
    assert all(model.calls[i][0]["content"] != assistant.planner.task_prompt() for i in range(calls, len(model.calls)))


def test_a_partly_clear_question_offers_other_runnable_readings(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Wardha"], clarity="partly_clear",
                                             families=["daytime heat"]), _choose(SLUG), "Wardha gets hotter."])
    answer = assistant.ask("Will Wardha get hotter?")
    assert answer.mode == "answer_with_alternatives" and 2 <= len(answer.alternative_readings) <= 3
    assert all(assistant.plan_is_runnable(r["maps_to"]) for r in answer.alternative_readings)
    assert {c for r in answer.alternative_readings for c in r["changes"]} <= {"hazard", "hazard_detail", "horizon",
                                                                              "scenario"}


def test_a_clear_question_offers_no_alternative_readings(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Wardha"], clarity="clear",
                                             families=["daytime heat"]), _choose(SLUG), "Wardha gets hotter."])
    assert assistant.ask("How many days above 35 °C will Wardha have?").mode == "answer"


def test_an_attribution_decline_offers_what_irt_can_show(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("unsupported", places=["Wardha"], families=["daytime heat"],
                                             unsupported_category="attribution",
                                             unsupported_reason="Attribution is not possible.")])
    answer = assistant.ask("Was the 2019 heatwave in Wardha caused by climate change?")
    assert answer.mode == "decline" and answer.plan.unsupported_category == "attribution"
    assert answer.alternative_readings and all(assistant.plan_is_runnable(o["maps_to"])
                                               for o in answer.alternative_readings)


# ----- C-14a IRT terms from the technical guidance note (CHG-1146) -------------------------------------
@pytest.mark.parametrize("term, section", [("scenarios", "2.1"), ("baseline", "2.2"), ("ensemble", "4.3")])
def test_an_irt_term_is_answered_from_its_reviewed_note_section(bundle: Path, term: str, section: str) -> None:
    assistant, _ = _assistant(bundle, [_task("method"), {"kind": "choose", "metrics": [], "subject": "irt_term",
                                                         "term": term}])
    answer = assistant.ask("What does that term mean?")
    assert answer.explanation == {"status": "reviewed", "sections": list(TERMS[term].sections)}
    assert section in answer.explanation["sections"] and answer.text.startswith(TERMS[term].text[:40])


def test_a_term_the_note_does_not_cover_gets_no_improvised_explanation(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("method"), {"kind": "choose", "metrics": [], "subject": "irt_term",
                                                         "term": "other"}])
    answer = assistant.ask("How is model agreement decided?")
    assert answer.explanation == {"status": "no_reviewed_explanation", "sections": []}
    assert answer.text == NO_REVIEWED_TEXT


def test_a_published_metric_explanation_cites_its_note_sections(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("method"), {"kind": "choose", "metrics": [SLUG], "subject": "published_metric"}])
    answer = assistant.ask("What exactly counts as an extreme heat day?")
    assert answer.explanation == {"status": "reviewed", "sections": ["5.1", "A.1"]}


def test_the_baseline_explanation_does_not_claim_spi_uses_1990_2010() -> None:
    # SPI is fitted on 1981-2010 (settled 2026-12-10, AGENTS.md); the note's baseline sentence predates that.
    assert "SPI" not in TERMS["baseline"].text


def test_sea_level_has_no_reviewed_explanation_in_the_note() -> None:
    assert metric_sections("relative_sea_level_change_mm") == ()


class _RoutingModel(ScriptedModel):
    """Answers the clarity reading from a fixed reply and every other call from the queue, in any order."""

    def __init__(self, replies: list, clarity: dict) -> None:
        super().__init__(list(replies))
        self.clarity = clarity
        self.lock = __import__("threading").Lock()

    def chat(self, messages, schema=None, *, think=None):  # type: ignore[override]
        if messages[0]["content"].startswith("You read a message to a climate data assistant"):
            from india_resilience_tool.assistant.llm import ModelReply
            return ModelReply(text=json.dumps(self.clarity), seconds=0.0)
        with self.lock:
            return super().chat(messages, schema, think=think)


def test_the_clarity_reading_runs_beside_an_unchanged_task_prompt(bundle: Path) -> None:
    model = _RoutingModel([_task("briefing", places=["Wardha"])],
                          {"clarity": "goal_only", "need": "briefing the collector", "families": ["drought"]})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    answer = assistant.ask("We must brief our collector on climate change in Wardha.")
    assert "clarity" not in assistant.planner.task_prompt()
    assert answer.mode == "guided_question" and answer.question_slot == "hazard_detail"  # drought read as settled
    assert answer.pending.need == "briefing the collector"
    assert any(step["step"] == "clarity" for step in answer.trace)


def test_a_follow_up_uses_only_the_term_reading(bundle: Path) -> None:
    # CHG-1147: the reading runs for follow-ups too, but a follow-up is never guided or given alternatives.
    model = _RoutingModel([_task("profile", places=["Nagpur"])],
                          {"clarity": "clear", "need": None, "families": [], "term": None})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    first = assistant.ask("What should Nagpur plan for?")
    model.clarity = {"clarity": "goal_only", "need": "a plan", "families": [], "term": None}
    model.replies[:] = [_task("profile", places=["Wardha"])]
    second = assistant.ask("And Wardha?", previous=first.plan)
    assert second.kind == "analysis" and second.plan.clarity is None and second.mode == "answer"


def test_a_tapped_reading_runs_its_plan_with_the_changed_slot_as_the_users_choice(bundle: Path) -> None:
    assistant, model = _assistant(bundle, ["Wardha gets more very hot days later in the century."])
    reading = {"label": "Later in the century (2060-2080)", "changes": ["horizon"], "maps_to": _spec(period="2060-2080")}
    answer = assistant.run_reading(reading)
    assert answer.kind == "analysis" and answer.plan.period == "2060-2080"
    assert answer.plan.origins["period"].origin == "user" and answer.plan.origins["scenario"].origin == "default"
    assert assistant.run_reading({"label": "x", "changes": [], "maps_to": _spec(period="2050-2070")}).kind == "error"


def test_a_follow_up_whose_hazard_groups_changed_goes_through_the_metric_step(bundle: Path) -> None:
    # J3-08 regression (2026-12-12): only scenario and period listed as changes, but the new message's hazard
    # groups (night-time heat) differ from the earlier measure's, so the earlier metric is not kept.
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", families=["drought"]), _choose(DROUGHT), "ok"])
    first = assistant.ask("Rank Alpha districts by the longest dry spells.")
    model.replies[:] = [_task("rank", state="Alpha", scenario="ssp585", families=["daytime heat"],
                              follow_up_changes=["scenario"], evidence=_evidence(scenario="under high emissions")),
                        _choose(SLUG), "ok"]
    second = assistant.ask("How about extreme heat days under high emissions?", previous=first.remember_plan(None))
    assert second.plan.metric.slug == SLUG
    assert not any(step["step"] == "metrics_kept" for step in second.trace)


def test_a_term_question_planned_as_a_clarification_gets_the_reviewed_explanation(bundle: Path) -> None:
    # W2-21 class: the task step asked "which aspect of SSP2-4.5?"; the term reading routes it to §2.1.
    ask = _task("clarify", clarify_question="Which aspect?", clarify_options=["Emissions", "Policy"])
    model = _RoutingModel([ask], {"clarity": "clear", "need": None, "families": [], "term": "scenarios"})
    answer = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False).ask("What does SSP2-4.5 mean?")
    assert answer.kind == "analysis" and answer.plan.method_subject == "irt_term"
    assert answer.explanation == {"status": "reviewed", "sections": ["2.1"]}


def test_a_measure_definition_follow_up_explains_the_previous_measure(bundle: Path) -> None:
    model = _RoutingModel([_task("rank", state="Alpha", families=["daytime heat"]), _choose(SLUG), "Akola leads."],
                          {"clarity": "clear", "need": None, "families": [], "term": None})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    first = assistant.ask("Rank Alpha districts by extreme heat days.")
    model.clarity = {"clarity": "clear", "need": None, "families": [], "term": "measure_definition"}
    model.replies[:] = [_task("method"), {"kind": "choose", "metrics": [], "subject": "composite_index", "term": None}]
    second = assistant.ask("What exactly counts as an extreme heat day?", previous=first.remember_plan(None))
    assert second.plan.method_subject == "published_metric" and second.plan.metrics[0].slug == SLUG
    assert second.explanation["status"] == "reviewed"


def test_a_daily_count_at_a_published_threshold_over_a_published_period_uses_the_published_metric(bundle: Path) -> None:
    # S3 (CHG-1164): code switches to the published measure (was a send-back).
    daily = {"variable": "tasmax", "first_year": 2040, "last_year": 2060, "months": [], "statistic": "count",
             "operation": "series", "daily_comparator": ">", "daily_value": 35, "annual_comparator": None,
             "annual_value": None}
    assistant, _ = _assistant(bundle, [_task("daily", places=["Wardha"], daily=daily, period="2040-2060",
                                             evidence=_evidence(period="in 2040-2060")),
                                       _choose(SLUG), "Wardha gets more very hot days."])
    answer = assistant.ask("How many days above 35 °C will Wardha have in 2040-2060?")
    assert not [s for s in answer.trace if s["step"] == "task" and s.get("errors")]
    assert answer.plan.task == "compare_periods" and answer.plan.metric.slug == SLUG
    assert answer.plan.period == "2040-2060"


def test_a_guided_reply_read_as_advice_stays_in_the_guided_conversation(bundle: Path) -> None:
    # W2-02 class (2026-12-12): the place given in reply to the guided question was planned as advice.
    model = _RoutingModel([_task("clarify", families=["daytime heat"])],
                          {"clarity": "goal_only", "need": "a heat plan", "families": ["daytime heat"], "term": None})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    first = assistant.ask("We are starting our district heat plan. Can you help?")
    model.replies[:] = [_task("advice", places=["Wardha"])]
    second = assistant.ask("Wardha district.", pending=first.pending)
    assert second.mode == "guided_question" and second.question_slot == "hazard_detail"


def test_advice_read_as_clear_is_declined_with_the_profile(bundle: Path) -> None:
    model = _RoutingModel([_task("advice", places=["Wardha"])],
                          {"clarity": "clear", "need": None, "families": [], "term": None})
    answer = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False).ask(
        "Which interventions would reduce heat deaths in Wardha?")
    assert answer.mode == "decline" and answer.table is not None


def test_a_briefing_focus_question_is_kept_when_the_reading_is_partly_clear(bundle: Path) -> None:
    # J3-20 regression (2026-12-12): the partly-clear fallback replaced the briefing's focus question with a profile.
    model = _RoutingModel([_task("briefing", places=["Wardha"])],
                          {"clarity": "partly_clear", "need": None, "families": [], "term": None})
    answer = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False).ask("Prepare a district briefing for Wardha.")
    assert answer.kind == "clarify" and answer.plan.task == "briefing"


def test_a_change_over_time_of_river_flooding_answers_rainfall_and_offers_the_flood_map(bundle: Path) -> None:
    # W2-16 regression (2026-12-12): the flood maps have no periods. User decision D2 (2026-12-17, S3): heavy
    # rainfall stands in, the answer says so, and the present-day flood map is offered (was a send-back).
    from india_resilience_tool.assistant.planner import RIVER_FLOOD_NOTE

    assistant, _ = _assistant(bundle, [_task("compare_periods", places=["Wardha"], families=["river flooding"]),
                                       _choose(DROUGHT), "Wardha's dry spells change little."])
    answer = assistant.ask("Flooding mostly, how will it change in Wardha?")
    assert not [s for s in answer.trace if s["step"] == "task" and s.get("errors")] and answer.kind == "analysis"
    assert answer.plan.families == ["extreme rainfall"] and answer.plan.flood_substituted
    assert RIVER_FLOOD_NOTE in answer.text
    offer = answer.alternative_readings[0]
    assert offer["maps_to"]["task"] == "rank" and offer["maps_to"]["metrics"] == ["jrc_flood_extent_rp100"]


def test_restatement_and_offer_wording_keep_units_and_read_plainly() -> None:
    # Plain-language grade 2026-12-12: "35 °c" in restatements, "the most wettest five days" in offers.
    from india_resilience_tool.assistant import need_finding as nf
    assert nf.lower_first("Days at or above 35 °C") == "days at or above 35 °C"
    offers = nf.decline_offers(type("P", (), {"places": [], "state": None, "families": ["extreme rainfall"],
                                             "metrics": []})())
    assert offers and offers[0]["label"] == "Rank the districts of India on wettest five days of the year"


def test_a_measure_outside_the_detail_lists_still_belongs_to_its_hazard() -> None:
    # "Will it get hotter?" answered with the annual mean temperature must not offer "Heat instead".
    from india_resilience_tool.assistant import need_finding as nf
    assert nf.group_of_metric("tas_annual_mean").key == "heat"


def test_the_openers_purpose_is_kept_over_a_replys_reading(bundle: Path) -> None:
    model = _RoutingModel([_task("clarify", families=["daytime heat"])],
                          {"clarity": "goal_only", "need": "our heat plan", "families": ["daytime heat"], "term": None})
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False)
    first = assistant.ask("We are writing our heat plan. Can you help?")
    model.clarity = {"clarity": "goal_only", "need": "return the plan", "families": ["daytime heat"], "term": None}
    model.replies[:] = [_task("clarify", places=["Wardha"], families=["daytime heat"])]
    second = assistant.ask("Wardha district.", pending=first.pending)
    assert second.pending.need == "our heat plan"


def test_a_river_snapshot_mixed_with_a_projection_answers_one_part_and_offers_the_other(bundle: Path) -> None:
    # User decision 2026-12-13 (W2-60..62): the planner used to reject the mix outright; now the part named first is
    # answered and the other is offered as a one-tap follow-up that IRT can run.
    assistant, _ = _assistant(bundle, [_task("compare_places", places=["Nagpur", "Wardha"]), _choose(FLOOD, SLUG),
                                       "Flood extent is higher in Wardha."])
    answer = assistant.ask("Compare river flooding and extreme heat days in Nagpur and Wardha.")
    assert answer.kind == "analysis" and answer.plan.snapshot
    assert [m.slug for m in answer.plan.metrics] == [FLOOD] and answer.plan.held_metrics == [SLUG]
    offer = answer.alternative_readings[0]
    assert offer["maps_to"]["metrics"] == [SLUG] and assistant.plan_is_runnable(offer["maps_to"])
    assert answer.mode == "answer_with_alternatives"


def test_a_projection_named_first_keeps_the_projection_and_offers_the_snapshot(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("compare_places", places=["Nagpur", "Wardha"]), _choose(SLUG, FLOOD),
                                       "Wardha has more extreme heat days."])
    answer = assistant.ask("Compare extreme heat days and river flooding in Nagpur and Wardha.")
    assert not answer.plan.snapshot and answer.plan.held_metrics == [FLOOD]
    assert answer.alternative_readings[0]["maps_to"]["metrics"] == [FLOOD]


def test_a_neighbourhood_named_with_its_published_place_is_answered_for_that_place(bundle: Path) -> None:
    # W3-18 regression (2026-12-12): "my area in Chennai ... Velachery" came back as "is Velachery a ward?".
    assistant, _ = _assistant(bundle, [_task("profile", places=["Nagpur", "Sitabuldi"])])
    answer = assistant.ask("Will my area in Nagpur get hotter? We live in Sitabuldi.")
    assert answer.kind == "analysis" and [p.district for p in answer.plan.places] == ["Nagpur"]
    assert "Sitabuldi is not a published place name" in answer.text


def test_an_unpublished_candidate_in_a_comparison_is_asked_for_as_a_site(bundle: Path) -> None:
    # W3-01: "Sanand, Hosur or Sri City": the published candidates are kept and only the unpublished one's location
    # is asked for; it is never placed in a guessed block.
    assistant, _ = _assistant(bundle, [_task("compare_places", places=["Nagpur", "Wardha", "Sri City"])])
    answer = assistant.ask("Nagpur, Wardha or Sri City: which is safest from climate?")
    assert answer.kind == "clarify" and answer.question_slot == "site"
    assert [p.district for p in answer.plan.places] == ["Nagpur", "Wardha"] and "Sri City" in answer.text
    assert answer.options and all(o["free_text"] for o in answer.options)
    assert [(s["label"], s["status"]) for s in answer.sites] == [
        ("Nagpur", "placed"), ("Wardha", "placed"), ("Sri City", "needs_location")]


def test_a_follow_up_without_an_area_keeps_the_state_of_a_block_ranking(bundle: Path) -> None:
    # W3-28 regression (2026-12-12): after a state block ranking, a follow-up plan with no state came back as
    # "which district?" (the area did not carry).
    _write_blocks(bundle)
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", level="block", limit=2), _choose(SLUG), "ok"])
    first = assistant.ask("Top 2 blocks in Alpha for extreme heat days?")
    model.replies[:] = [_task("rank", level="block", limit=2, scenario="ssp585",
                              evidence=_evidence(scenario="high emissions"), follow_up_changes=["scenario"]), "ok"]
    second = assistant.ask("And under high emissions?", previous=first.remember_plan(None))
    assert second.kind == "analysis" and second.plan.state == "Alpha" and second.plan.level == "block"


def test_list_stability_after_a_ranking_is_not_read_as_one_place(bundle: Path) -> None:
    # W3-29 regression (2026-12-12): "how stable is that list across the models?" became model_agreement with no
    # place and the question "Which district do you mean?". Since S4 (CHG-1165) code repeats the earlier ranking,
    # which reports how many models select each place (was a send-back).
    _write_blocks(bundle)
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", level="block", limit=2), _choose(SLUG), "ok"])
    first = assistant.ask("Top 2 blocks in Alpha for extreme heat days?")
    model.replies[:] = [_task("model_agreement"), _choose(SLUG), "ok", "ok"]
    second = assistant.ask("How stable is that list across the climate models?", previous=first.remember_plan(None))
    assert not [s for s in second.trace if s["step"] == "task" and s.get("errors")]
    assert second.kind == "analysis" and second.plan.task == "rank"
    assert (second.plan.state, second.plan.level, second.plan.limit) == ("Alpha", "block", 2)


def test_a_screen_follow_up_keeps_the_cutoffs_the_user_stated_earlier(bundle: Path) -> None:
    # W3-32 regression (2026-12-12): a follow-up on a screen asked for the cutoffs again, because the cutoff check read
    # only the new message.
    assistant, model = _assistant(bundle, [_task("screen", state="Alpha"), _STATED])
    first = assistant.ask("Alpha districts with at least 90 hot days and more than 85 drought months")
    ask = {"kind": "clarify", "metrics": [], "clarify_question": "What cutoffs should I use?", "clarify_options": []}
    model.replies[:] = [_task("screen", state="Alpha", scenario="ssp585", evidence=_evidence(scenario="stay high"),
                              follow_up_changes=["scenario"]), ask, "ok", "ok"]
    second = assistant.ask("And if emissions stay high?", previous=first.remember_plan(None))
    assert second.kind == "analysis" and second.plan.task == "screen" and second.plan.scenario == "ssp585"
    assert [(m.slug, c.value) for m, c in second.plan.conditions] == [(SLUG, 90.0), (DROUGHT, 85.0)]


def test_a_published_district_written_beside_an_unpublished_name_is_used(bundle: Path) -> None:
    # W3-18 regression (2026-12-13 run): the model listed only "Velachery", although the user wrote "Chennai".
    assistant, _ = _assistant(bundle, [_task("profile", places=["Sitabuldi"]), "ok"])
    answer = assistant.ask("Will my area in Nagpur get hotter? We live in Sitabuldi.")
    assert answer.kind == "analysis" and [p.district for p in answer.plan.places] == ["Nagpur"]
    assert "Sitabuldi is not a published place name" in answer.text


def test_a_screen_with_one_stated_cutoff_runs_as_a_filtered_ranking(bundle: Path) -> None:
    # W3-28 regression (2026-12-13 run): "keep only blocks with more than 2 drought months" was planned as a screen with
    # one condition, rejected three times, and ended in an error.
    one = _choose(SLUG, conditions=[{"metric": SLUG, "comparator": "≥", "value": 90}])
    assistant, _ = _assistant(bundle, [_task("screen", state="Alpha"), one, "ok", "ok"])
    answer = assistant.ask("Keep only Alpha districts with at least 90 extreme heat days.")
    assert answer.kind == "analysis" and answer.plan.task == "rank"
    assert [(m.slug, c.value) for m, c in answer.plan.conditions] == [(SLUG, 90.0)]


def test_answers_name_their_limits_by_what_they_are_about(bundle: Path) -> None:
    # C-09 limits (product_direction.md 4.3/4.5): one rule for every answer, not per question.
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG), "Akola leads."])
    ranking = assistant.ask("Top 2 districts in Alpha for extreme heat days?")
    assert ranking.cannot_tell == ["social_criteria"] and "**What IRT cannot tell**" in ranking.text
    assistant, _ = _assistant(bundle, [_task("compare_places", places=["Nagpur", "Wardha"]), _choose(FLOOD), "ok"])
    flood = assistant.ask("Compare river flooding in Nagpur and Wardha.")
    assert {"local_drainage", "within_block_variation"} <= set(flood.cannot_tell)


# ----- every ask is logged, whoever calls (CHG-1172) --------------------------------------------------
def test_every_ask_is_logged_with_interface_session_and_turn(bundle: Path, tmp_path: Path) -> None:
    from india_resilience_tool.assistant.conversation_log import ConversationLog

    model = ScriptedModel([_task("rank", state="Alpha", limit=1), _choose(SLUG), "Akola leads.",
                           _task("rank", state="Alpha", limit=2), _choose(SLUG), "Akola and Wardha lead."])
    log = ConversationLog(tmp_path / "log")
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False,
                          conversation_log=log, interface="cli")
    first = assistant.ask("Hottest district in Alpha?")
    assistant.ask("And the top 2?", previous=first.remember_plan(None))
    entries = [json.loads(line) for path in sorted((tmp_path / "log").glob("*.jsonl"))
               for line in path.read_text(encoding="utf-8").splitlines()]
    assert [e["turn"] for e in entries] == [1, 2]
    assert {e["interface"] for e in entries} == {"cli"}
    assert len({e["session"] for e in entries}) == 1 and entries[0]["session"] == assistant.log_session
    assert entries[0]["question"] == "Hottest district in Alpha?" and entries[0]["source"] == "typed"
    assert entries[0]["answer"]["text"].startswith("Akola leads.")
    assert entries[1]["previous_plan"] is not None
    assert entries[0]["setup"]["model"] == "scripted"


def test_a_failed_ask_is_logged_and_still_raises(bundle: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from india_resilience_tool.assistant.conversation_log import ConversationLog

    assistant = Assistant(ScriptedModel([]), bundle, slugs=(*METRICS, FLOOD), read_clarity=False,
                          conversation_log=ConversationLog(tmp_path / "log"), interface="tuning")

    def boom(*args, **kwargs):
        raise RuntimeError("bundle vanished")

    monkeypatch.setattr(assistant, "_respond", boom)
    with pytest.raises(RuntimeError, match="bundle vanished"):
        assistant.ask("Hottest district in Alpha?")
    (entry,) = [json.loads(line) for line in next((tmp_path / "log").glob("*.jsonl")).read_text(encoding="utf-8").splitlines()]
    assert entry["answer"] is None and "bundle vanished" in entry["error"] and entry["interface"] == "tuning"


def test_a_broken_log_never_fails_the_answer(bundle: Path, tmp_path: Path) -> None:
    class Broken:
        def record(self, **kwargs):
            raise RuntimeError("disk full")

    model = ScriptedModel([_task("rank", state="Alpha", limit=1), _choose(SLUG), "Akola leads."])
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False, conversation_log=Broken())
    assert assistant.ask("Hottest district in Alpha?").text.startswith("Akola leads.")


def test_the_log_follows_the_environment_when_not_given(bundle: Path, tmp_path: Path,
                                                        monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("IRT_ASSISTANT_LOG", "on")
    monkeypatch.setenv("IRT_ASSISTANT_LOG_DIR", str(tmp_path / "envlog"))
    model = ScriptedModel([_task("rank", state="Alpha", limit=1), _choose(SLUG), "Akola leads."])
    Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False).ask("Hottest district in Alpha?")
    (entry,) = [json.loads(line) for line in next((tmp_path / "envlog").glob("*.jsonl")).read_text(encoding="utf-8").splitlines()]
    assert entry["interface"] == "python"


# ----- a clarification chain keeps every earlier reply (CHG-1175) ---------------------------------------
def test_a_second_clarification_reply_carries_the_first_reply_to_the_model(bundle: Path) -> None:
    # Regression guard (live CLI, 2026-12-19): "top 5" was dropped when a second question was answered,
    # so the same two questions came back in a loop.
    model = ScriptedModel([
        _task("clarify", state="Alpha", clarify_question="Which aspect of heat?",
              clarify_options=["Hot days", "Warm nights"]),
        _task("clarify", state="Alpha", limit=5, clarify_question="Which measure of heat?",
              clarify_options=["Hot days", "Warm nights"]),
        _task("rank", state="Alpha", limit=2), _choose(SLUG), "Akola leads."])
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), read_clarity=False)
    first = assistant.ask("Heat risk in Alpha for mid-century")
    assert first.kind == "clarify" and first.pending.replies == []
    second = assistant.ask("top 5", pending=first.pending)
    assert second.kind == "clarify"
    assert second.pending.replies == [(first.pending.asked, "top 5")]
    second_prompt = model.calls[1][-1]["content"]
    assert "where replies differ" not in second_prompt          # a first reply is worded exactly as before
    third = assistant.ask("hot days", pending=second.pending)
    third_prompt = model.calls[2][-1]["content"]
    assert third_prompt.index("The user replied: top 5") < third_prompt.index("The user replied: hot days")
    assert "where replies differ, the later one wins" in third_prompt
    assert third.kind == "analysis"


def test_turn_words_include_earlier_replies_and_the_chain_is_bounded() -> None:
    from india_resilience_tool.assistant.loop import MAX_CHAIN_REPLIES, chain_replies
    from india_resilience_tool.assistant.planner import Turn

    turn = Turn("hot days", pending_question="Heat risk in Alpha", pending_asked="Which district?",
                pending_replies=(("Which aspect?", "top 5"),))
    assert turn.words.splitlines() == ["Heat risk in Alpha", "top 5", "hot days"]   # evidence may quote "top 5"
    assert chain_replies(turn) == [("Which aspect?", "top 5"), ("Which district?", "hot days")]
    assert chain_replies(Turn("a question")) == []
    long = Turn("last", pending_question="q", pending_asked="a9",
                pending_replies=tuple((f"a{i}", f"r{i}") for i in range(9)))
    kept = chain_replies(long)
    assert len(kept) == MAX_CHAIN_REPLIES and kept[-1] == ("a9", "last")


# ----- a ranking with several chosen measures ranks each (CHG-1177) -----------------------------------
def test_a_ranking_with_two_chosen_measures_ranks_each_and_drops_none(bundle: Path) -> None:
    # Regression guard (live CLI, 2026-12-19): "warm nights and peak humid heat" chose two measures, the
    # ranking used only the first and "Based on" still named both.
    assistant, model = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG, OUTDOOR),
                                           "Akola leads on heat days.", "Akola leads on outdoor heat stress."])
    answer = assistant.ask("Top 2 districts in Alpha for heat days and outdoor heat stress?")
    assert answer.kind == "analysis" and [m.slug for m in answer.plan.metrics] == [SLUG, OUTDOOR]
    assert len(answer.tables) == 2 and answer.table is answer.tables[0]
    assert answer.tables[0]["title"] != answer.tables[1]["title"]
    assert all(table.get("source") for table in answer.tables)
    names = [assistant.catalogue[slug].name for slug in (SLUG, OUTDOOR)]
    assert answer.text.index(names[0]) < answer.text.index(names[1])
    assert "Akola leads on heat days." in answer.text and "Akola leads on outdoor heat stress." in answer.text
    assert "does not combine them into one score" in answer.text
    assert [s.get("metric") for s in answer.trace if s["step"] == "execute"] == [SLUG, OUTDOOR]
    assert len(answer.notes) == len(set(answer.notes))     # a note both rankings share is shown once
    assert not model.replies


def test_a_one_measure_ranking_is_unchanged(bundle: Path) -> None:
    assistant, _ = _assistant(bundle, [_task("rank", state="Alpha", limit=2), _choose(SLUG), "Akola leads."])
    answer = assistant.ask("Top 2 hottest districts in Alpha?")
    assert answer.tables == [] and answer.table is not None
    assert "separate ranking" not in answer.text
