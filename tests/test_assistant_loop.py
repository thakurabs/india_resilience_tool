"""Assistant prototype loop and plan validation on a synthetic bundle (CHG-0860).

No network and no model: a ScriptedModel replays fixed replies.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
import requests

from india_resilience_tool.assistant.catalogue import HEATWAVE_DAYS, SCREEN_DROUGHT_METRIC
from india_resilience_tool.assistant.cli import render
from india_resilience_tool.assistant.llm import OllamaModel, ScriptedModel
from india_resilience_tool.assistant.loop import Assistant
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

SLUG = "txge35_extreme_heat_days"
PREFIX = "days_tx_ge_35C"
OUTDOOR = "wbgt_outdoor_route_b_days_ge_30"
OUTDOOR_PREFIX = "wbgt_outdoor_route_b_days_ge_30_days"
NIGHTS = "tasmin_tropical_nights_gt25"
NIGHTS_PREFIX = "tropical_nights_gt_25C"


def _write_bundle(root: Path, metrics: tuple[tuple[str, str], ...] = ((SLUG, PREFIX),)) -> Path:
    for slug, prefix in metrics:
        _write_metric(root, slug, prefix)
    return root


def _write_metric(root: Path, slug: str, prefix: str) -> None:
    folder = root / "metrics" / slug
    states = {"Alpha": ["Nagpur", "Wardha", "Akola"], "Beta": ["Akola", "Kota"]}
    for state, districts in states.items():
        rows = []
        for i, district in enumerate(districts):
            row = {"state": state, "district": district, "district_key": f"{state.lower()}|{district.lower()}"}
            for scenario, period, base in [("historical", "1990-2010", 50), ("ssp245", "2040-2060", 80),
                                           ("ssp585", "2040-2060", 95)]:
                for stat in ("mean", "median"):
                    row[f"{prefix}__{scenario}__{period}__{stat}"] = float(base + 10 * i)
            rows.append(row)
        for family in ("masters",):
            path = folder / family / "admin" / "district" / f"state={state}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(rows).to_parquet(path)
        yearly = []
        models = []
        for district in districts:
            key = f"{state.lower()}|{district.lower()}"
            for year in range(1990, 2101):
                scenario = "historical" if year <= 2014 else "ssp245"
                value = 40.0 + (year - 1990)
                yearly.append({"year": year, "mean": value, "median": value, "scenario": scenario, "district_key": key})
                for model in ("M1", "M2", "M3", "M4", "M5"):
                    models.append({"year": year, "value": value, "scenario": scenario, "model": model, "district_key": key})
        for family, frame in (("yearly_ensemble", yearly), ("yearly_models", models)):
            path = folder / family / "admin" / "district" / f"state={state}.parquet"
            path.parent.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(frame).to_parquet(path)


@pytest.fixture()
def bundle(tmp_path: Path) -> Path:
    return _write_bundle(tmp_path)


@pytest.fixture()
def two_metric_bundle(tmp_path: Path) -> Path:
    return _write_bundle(tmp_path, ((SLUG, PREFIX), (OUTDOOR, OUTDOOR_PREFIX)))


@pytest.fixture()
def shortlist_bundle(tmp_path: Path) -> Path:
    slugs = (SLUG, OUTDOOR, NIGHTS, HEATWAVE_DAYS, "tas_summer_mean", "twb_summer_mean", "twb_annual_max")
    return _write_bundle(tmp_path, tuple((slug, METRICS_BY_SLUG[slug].periods_metric_col) for slug in slugs))


def _plan(**fields):
    base = {"kind": "analysis", "operation": None, "metric": None, "places": [], "scenario": None,
            "period": None, "assumptions": []}
    base.update(fields)
    return base


def test_rank_within_state_end_to_end_discloses_defaults(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=2),
                           "Akola leads with 100.0 days, then Wardha with 90.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Top 2 hottest districts in Alpha?")
    assert answer.kind == "analysis"
    assert [r["district"] for r in answer.table["rows"]] == ["Akola", "Wardha"]
    assert answer.unverified_numbers == []
    selection = next(n for n in answer.notes if n.startswith("Selection:"))
    assert "SSP2-4.5" in selection and "draft default, not in your question" in selection
    assert any("not observed records" in n for n in answer.notes)


def test_rank_expected_bed_shortfalls_requires_published_outcome_data(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("IRT_ASSISTANT_BED_FORECAST", str(bundle / "absent.json"))
    model = ScriptedModel([])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "Which two districts in Alpha have the highest projected hospital bed shortfall?"
    )
    assert answer.kind == "unsupported" and answer.table is None
    assert "staffed capacity and reporting catchments" in answer.text and not model.calls


def test_bed_rank_uses_peak_and_complete_catchments(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = bundle / "health_bed_forecast.json"
    monkeypatch.setenv("IRT_ASSISTANT_BED_FORECAST", str(path))
    dates = ("2027-05-01", "2027-05-02")
    values = {"n1": [(10, 4), (5, 4)], "n2": [(0, 10), (0, 10)],
              "w1": [(8, 5), (9, 5)], "a1": [(40, 2), (None, 2)]}
    path.write_text(json.dumps({
        "schema_version": 1, "source": "Synthetic aggregate", "method": "Synthetic demand and staffed capacity",
        "scenario": "SSP2-4.5", "as_of": "2026-11-24", "start_date": dates[0], "end_date": dates[1],
        "catchments": {"n1": "alpha|nagpur", "n2": "alpha|nagpur", "w1": "alpha|wardha", "a1": "alpha|akola"},
        "daily": [{"catchment": key, "date": day, "expected_occupied_beds": demand, "staffed_beds": capacity}
                  for key, rows in values.items() for day, (demand, capacity) in zip(dates, rows)],
    }), encoding="utf-8")
    model = ScriptedModel([])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    question = "Rank the top two districts in Alpha by projected hospital bed shortfall"
    answer = assistant.ask(f"{question} under SSP2-4.5 from {dates[0]} through {dates[1]}.")
    assert answer.kind == "analysis" and answer.coverage["units_missing"] == 1
    assert [(row["district"], row["peak unmet beds"], row["unmet bed-days"]) for row in answer.table["rows"]] == [
        ("Nagpur", 6., 7.), ("Wardha", 4., 7.),
    ]
    assert "2026-11-24" in answer.notes[0] and not model.calls
    assert assistant.ask(f"{question} under SSP5-8.5.").kind == "error"
    assert "first and last forecast dates" in assistant.ask(f"{question} next summer.").text


def test_requested_rank_limit_overrides_a_different_model_limit(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           "Akola leads with 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("List the top two districts in Alpha by extreme heat days.")
    assert answer.plan.limit == 2
    assert len(answer.table["rows"]) == 2
    assert answer.text.startswith("Akola (Alpha) leads at 100 days/year")


def test_compare_answer_starts_with_the_computed_conclusion_when_prose_is_blank(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="compare", metric=SLUG, places=["Nagpur"]), "", ""])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("How do extreme heat days change in Nagpur?")
    assert answer.text.startswith("Extreme Heat Days")
    assert "an increase of 30 days" in answer.text.split("\n\n")[0]
    assert "1990-2010" in answer.text.split("\n\n")[0] and "2040-2060" in answer.text.split("\n\n")[0]
    assert any("explanation is empty" in str(step.get("problems", [])) for step in answer.trace)


def test_comparison_rejects_known_numbers_attributed_to_the_wrong_district(bundle: Path) -> None:
    plan = _plan(operation="compare_places", metric=SLUG, places=["Nagpur", "Wardha"])
    wrong = "Wardha has 80.0 extreme heat days. Nagpur has more extreme heat days than Wardha."
    model = ScriptedModel([plan, wrong, wrong])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Compare Nagpur and Wardha by extreme heat days.")
    problems = [step["problems"] for step in answer.trace if step["step"] == "explain"]
    assert any("different result" in problem for problem in problems[0])
    assert any("direction conflicts" in problem for problem in problems[0])
    assert "Wardha is higher than Nagpur" in answer.text and "Wardha has 80.0" not in answer.text


def test_comparison_names_the_causal_part_it_cannot_establish(bundle: Path) -> None:
    plan = _plan(operation="compare_places", metric=SLUG, places=["Nagpur", "Wardha"])
    model = ScriptedModel([plan, "Wardha has more extreme heat days than Nagpur."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "Compare Nagpur and Wardha by extreme heat days and explain why they differ.")
    assert answer.kind == "analysis" and len(answer.table["rows"]) == 2
    assert "Explaining its cause requires additional evidence" in answer.text


def test_explanation_distinguishes_model_direction_from_magnitude() -> None:
    from india_resilience_tool.assistant.checks import analysis_claim_errors
    from india_resilience_tool.assistant.operations import OperationResult

    result = OperationResult("model_agreement", "", [], [], "", facts={"smallest_change": 1, "largest_change": 5})
    assert analysis_claim_errors("The models agree on the magnitude of warming.", result)
    assert not analysis_claim_errors("The models agree on direction. They do not agree on the magnitude.", result)


def test_two_explicit_periods_survive_the_model_plan(bundle: Path) -> None:
    comparison = _plan(operation="compare", metric=SLUG, places=["Nagpur"],
                       compare_period="2020-2040", period="2060-2080")
    model = ScriptedModel([comparison, "Extreme heat days increase in Nagpur."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "Compare extreme heat days in Nagpur between 1990–2010 and 2040–2060.")
    assert answer.kind == "analysis" and answer.plan.compare_period == "1990-2010"
    assert answer.plan.period == "2040-2060" and answer.plan.origins["period"].origin == "user"


def test_named_comparison_district_cannot_be_replaced(bundle: Path) -> None:
    wrong = _plan(operation="compare_places", metric=SLUG, places=["Nagpur", "Kota"])
    right = _plan(operation="compare_places", metric=SLUG, places=["Nagpur", "Wardha"])
    model = ScriptedModel([wrong, right, "Wardha has more extreme heat days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Compare Nagpur and Wardha by extreme heat days.")
    assert answer.kind == "analysis"
    assert "every district" in answer.trace[0]["errors"][0]
    assert [row["district"] for row in answer.table["rows"]] == ["Nagpur", "Wardha"]


def test_strict_crossing_preserves_the_requested_count(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="threshold_crossing", metric=SLUG, places=["Nagpur"], threshold=68),
                           "The requirement is first met in 2021."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "When will Nagpur see more than 70 extreme heat days per year?")
    assert answer.kind == "analysis"
    assert (answer.plan.threshold, answer.plan.threshold_comparator) == (70, ">")
    assert answer.table["rows"][0]["year"] == 2021


def test_ambiguous_district_becomes_a_clarification_without_running(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="compare", metric=SLUG, places=["Akola"])])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("How does Akola change?")
    assert answer.kind == "clarify"
    assert "Akola, Alpha" in answer.text and "Akola, Beta" in answer.text


def test_invalid_plan_is_returned_to_the_model_with_reasons(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric="heat_risk_score", places=["Alpha"]),
                           _plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           "Akola has 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Worst heat in Alpha?")
    assert answer.kind == "analysis"
    resolve_steps = [t for t in answer.trace if t["step"] == "resolve"]
    assert len(resolve_steps) == 2 and "metric must be one of" in resolve_steps[0]["errors"][0]


def test_unpublished_selection_is_rejected(bundle: Path) -> None:
    default = _plan(operation="rank", metric=SLUG, places=["Alpha"], period="2040-2060")
    model = ScriptedModel([default] * 3)
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Rank Alpha for 2060–2080")
    assert answer.kind == "error"
    assert "2060-2080" in answer.text


@pytest.fixture()
def uneven_bundle(bundle: Path) -> Path:
    path = bundle / "metrics" / SLUG / "masters" / "admin" / "district" / "state=Alpha.parquet"
    frame = pd.read_parquet(path).drop(columns=[f"{PREFIX}__ssp245__2040-2060__median",
                                               f"{PREFIX}__historical__1990-2010__median"])
    frame[f"{PREFIX}__ssp245__2040-2060__n_models"] = 5
    frame.to_parquet(path)
    return bundle


@pytest.mark.parametrize(("operation", "places", "question"), [
    ("rank", ["Alpha"], "Top extreme-heat districts in Alpha by ensemble median"),
    ("rank", [], "Top extreme-heat districts in India by ensemble median"),
    ("compare_places", ["Nagpur", "Kota"], "Compare Nagpur and Kota by ensemble median"),
])
def test_plan_requires_the_exact_selection_in_every_requested_state(
    uneven_bundle: Path, operation: str, places: list[str], question: str,
) -> None:
    proposed = _plan(operation=operation, metric=SLUG, places=places)
    assistant = Assistant(ScriptedModel([proposed] * 3), uneven_bundle, slugs=(SLUG,))
    answer = assistant.ask(question)
    assert answer.kind == "error"
    assert "2040-2060 median" in answer.text and "published for Alpha" in answer.text
    assert all(step["step"] != "execute" for step in answer.trace)
    assert ("ssp245", "2040-2060", "n_models") not in assistant.catalogue[SLUG].selections


def test_selection_available_in_a_later_state_is_usable(uneven_bundle: Path) -> None:
    plan = _plan(operation="rank", metric=SLUG, places=["Beta"], limit=1)
    answer = Assistant(ScriptedModel([plan, "Kota has 90.0 days."]), uneven_bundle, slugs=(SLUG,)).ask(
        "Top extreme-heat district in Beta by ensemble median")
    assert answer.kind == "analysis"
    assert answer.table["rows"] == [{"rank": 1, "district": "Kota", "state": "Beta", "value": 90.0}]


def test_compare_requires_the_reference_selection_in_the_district_state(uneven_bundle: Path) -> None:
    plan = _plan(operation="compare", metric=SLUG, places=["Nagpur"], scenario="ssp585", statistic="median")
    answer = Assistant(ScriptedModel([plan] * 3), uneven_bundle, slugs=(SLUG,)).ask(
        "How do extreme-heat days change in Nagpur under SSP5-8.5 using the ensemble median?")
    assert answer.kind == "error"
    assert "1990-2010 median" in answer.text and "published for Alpha" in answer.text


def test_national_rank_cannot_retry_with_a_narrower_scope(uneven_bundle: Path) -> None:
    national = _plan(operation="rank", metric=SLUG)
    narrower = _plan(operation="rank", metric=SLUG, places=["Beta"])
    answer = Assistant(ScriptedModel([national, narrower, narrower]), uneven_bundle, slugs=(SLUG,)).ask(
        "Top extreme-heat districts in India by ensemble median")
    assert answer.kind == "error"
    assert "asks for all India but the rank plan covers Beta" in answer.text


def test_missing_state_master_is_disclosed_in_a_profile(two_metric_bundle: Path) -> None:
    path = two_metric_bundle / "metrics" / OUTDOOR / "masters" / "admin" / "district" / "state=Alpha.parquet"
    path.unlink()
    plan = _plan(operation="profile", places=["Nagpur"])
    model = ScriptedModel([plan, "Extreme heat days increase by 30.0 days."])
    answer = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR)).ask("What is the heat profile for Nagpur?")
    assert answer.kind == "analysis"
    assert len(answer.table["rows"]) == 1
    assert any("Not available for this selection" in note and "Outdoor WBGT" in note for note in answer.notes)


def test_hot_night_followup_filters_the_full_ranking_pool(tmp_path: Path) -> None:
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), (NIGHTS, NIGHTS_PREFIX)))
    selection = "__ssp585__2040-2060__median"
    master = root / "metrics" / NIGHTS / "masters/admin/district/state=Alpha.parquet"
    nights = pd.read_parquet(master)
    nights[NIGHTS_PREFIX + selection] = [90.04, 110.0, 90.0]
    nights.iloc[::-1].to_parquet(master)
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=2),
                           "Akola and Wardha lead the ranking."])
    assistant = Assistant(model, root, slugs=(SLUG, NIGHTS))
    initial = assistant.ask("Top 2 districts in Alpha by extreme heat in 2040–2060 under SSP5-8.5, ensemble median?")
    assert [row["district"] for row in initial.table["rows"]] == ["Akola", "Wardha"]

    filtered = assistant.ask("Only include districts averaging more than 90 nights a year above 25°C.",
                             previous=initial.plan)
    assert len(model.calls) == 2
    assert filtered.kind == "analysis"
    assert (filtered.plan.state, filtered.plan.scenario, filtered.plan.period, filtered.plan.statistic,
            filtered.plan.limit, filtered.plan.metric.slug) == ("Alpha", "ssp585", "2040-2060", "median", 2, SLUG)
    assert all(choice.inherited for choice in filtered.plan.origins.values())
    assert filtered.plan.summary()["rank_filter"] == {
        "metric": NIGHTS, "comparator": ">", "threshold": 90.0, "origin": "user",
    }
    columns = filtered.table["columns"]
    assert "days/year" in columns[3] and "TN > 25°C" in columns[4]
    assert [(row["district"], row[columns[3]], row[columns[4]]) for row in filtered.table["rows"]] == [
        ("Wardha", 105.0, 110.0), ("Nagpur", 95.0, 90.04),
    ]
    assert filtered.table["coverage"]["units_qualifying"] == 2
    assert "3 of 3 published districts had both values" in filtered.text

    another = assistant.ask("Also require fewer than 120 tropical nights per year.", previous=filtered.plan)
    assert another.kind == "error" and "already has a filter" in another.text


def test_hot_night_followup_clarifies_the_threshold_and_resumes(tmp_path: Path) -> None:
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), (NIGHTS, NIGHTS_PREFIX)))
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"]),
                           "The table shows the selected districts."])
    assistant = Assistant(model, root, slugs=(SLUG, NIGHTS))
    initial = assistant.ask("Rank districts in Alpha by extreme-heat days")
    ambiguous = assistant.ask("Only include districts with frequent hot nights", previous=initial.plan)
    assert ambiguous.kind == "clarify" and ambiguous.pending is not None

    incompatible = assistant.ask("More than 90 nights above 27°C", pending=ambiguous.pending)
    assert incompatible.kind == "clarify"
    resumed = assistant.ask("At least 90 tropical nights per year", pending=incompatible.pending)
    assert resumed.kind == "analysis"
    assert resumed.plan.rank_filter.comparator == "≥"
    assert [row["district"] for row in resumed.table["rows"]] == ["Akola", "Wardha"]
    assert len(model.calls) == 2


def test_hot_night_followup_requires_matching_state_and_selection(tmp_path: Path) -> None:
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), (NIGHTS, NIGHTS_PREFIX)))
    master = root / "metrics" / NIGHTS / "masters/admin/district/state=Alpha.parquet"
    pd.read_parquet(master).drop(columns=[f"{NIGHTS_PREFIX}__ssp245__2040-2060__median"]).to_parquet(master)
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"]),
                           "The table shows the selected districts."])
    assistant = Assistant(model, root, slugs=(SLUG, NIGHTS))
    initial = assistant.ask("Rank districts in Alpha by ensemble median extreme-heat days")
    answer = assistant.ask("Only include districts averaging more than 90 nights a year above 25°C.",
                           previous=initial.plan)
    assert answer.kind == "error"
    assert "2040-2060 median" in answer.text and "published for Alpha" in answer.text
    assert all(step["step"] != "execute" for step in answer.trace)


def _streamlit_assistant(monkeypatch: pytest.MonkeyPatch, assistant: Assistant):
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    from india_resilience_tool.app import runtime
    from india_resilience_tool.app.views import assistant_view

    monkeypatch.setattr(assistant_view, "Assistant", lambda model: assistant)
    monkeypatch.setattr(runtime, "_run_dashboard", lambda view: None)
    # Streamlit 1.51 AppTest cannot submit the single-select segmented control.
    monkeypatch.delattr(st, "segmented_control")
    app = AppTest.from_string("from india_resilience_tool.app.runtime import run_app\nrun_app()")
    app.session_state["irt_top_view"] = "Ask IRT"
    return app.run()


def test_streamlit_chat_ranks_filters_and_resets(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), (NIGHTS, NIGHTS_PREFIX)))
    plan = _plan(operation="rank", metric=SLUG, places=["Alpha"], limit=2)
    model = ScriptedModel([plan, "The table shows the ranking.", plan, "The table shows the ranking."])
    app = _streamlit_assistant(monkeypatch, Assistant(model, root, slugs=(SLUG, NIGHTS)))
    assert not app.exception and app.title[0].value == "Ask IRT"
    assert not model.calls

    question = "Rank the top two districts in Alpha by extreme-heat days in 2040–2060 under SSP2-4.5"
    app.chat_input(key="irt_assistant_input").set_value(question).run()
    assert not app.exception and len(app.dataframe) == 1
    assert app.dataframe[0].value["district"].tolist() == ["Akola", "Wardha"]
    assert any("3 of 3 published districts" in caption.value for caption in app.caption)

    app.session_state["irt_top_view"] = "Read the Docs"
    app.run()
    assert not app.chat_input
    app.session_state["irt_top_view"] = "Ask IRT"
    app.run()
    assert len(app.chat_message) == 2 and len(model.calls) == 2

    app.chat_input(key="irt_assistant_input").set_value(
        "Only include districts averaging more than 90 nights a year above 25°C."
    ).run()
    assert not app.exception and len(app.dataframe) == 2
    assert app.dataframe[1].value["district"].tolist() == ["Akola"]
    assert any("nights/year" in name for name in app.dataframe[1].value.columns)
    assert any("1 met the filter" in item.value for item in app.markdown)
    assert len(model.calls) == 2

    app.button(key="irt_assistant_reset").click().run()
    assert not app.chat_message and not app.dataframe
    app.chat_input(key="irt_assistant_input").set_value(question).run()
    app.chat_input(key="irt_assistant_input").set_value("Only include districts with more than 500 tropical nights").run()
    assert not app.exception and len(app.dataframe) == 1
    assert any("3 of 3 published districts" in item.value and "0 met the filter" in item.value
               for item in app.markdown)
    answer = app.session_state["irt_assistant_chat"].turns[-1][1]
    assert answer.coverage["units_qualifying"] == 0 and answer.coverage["units_with_both"] == 3


def test_streamlit_clarification_can_retry_a_model_failure(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    plan = _plan(operation="rank", metric=SLUG, places=["Alpha"])
    model = ScriptedModel([{**plan, "kind": "clarify"}])
    app = _streamlit_assistant(monkeypatch, Assistant(model, bundle, slugs=(SLUG,)))
    app.chat_input(key="irt_assistant_input").set_value("Which districts in Alpha have the highest heat risk?").run()
    option = "irt_assistant_option_0_1"
    app.button(key=option).click().run()
    assert not app.exception and "The model could not be reached" in app.error[0].value

    model.replies.extend([plan, "The table shows the ranking."])
    app.button(key=option).click().run()
    assert not app.exception and len(app.dataframe) == 1
    assert app.dataframe[0].value["district"].tolist() == ["Akola", "Wardha", "Nagpur"]
    assert "Original question: Which districts in Alpha" in model.calls[-2][1]["content"]


def test_decision_brief_uses_user_candidates_and_shows_the_closest_alternative(two_metric_bundle: Path) -> None:
    proposed = _plan(operation="screen_places", metric=SLUG, places=["Akola, Alpha"], limit=5)
    model = ScriptedModel([proposed] * 4)
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    answer = assistant.ask(
        "Our department can review two of these three named districts for outdoor workers in 2040–2060. "
        "Districts: Nagpur (Alpha), Wardha (Alpha) and Kota (Beta).",
    )
    assert answer.kind == "analysis" and answer.plan.metric.slug == OUTDOOR
    assert answer.plan.review_slots == 2
    assert [(row["district"], row["review status"]) for row in answer.table["rows"]] == [
        ("Kota", "Review first"), ("Wardha", "Review first"), ("Nagpur", "Outside shortlist"),
    ]
    assert "Review Kota (Beta), Wardha (Alpha) first" in answer.text
    assert "Nagpur (Alpha) at 80 days/year, 10 fewer" in answer.text
    assert "3 of 3 named districts had values" in answer.text
    assert "Before allocating programme resources" in answer.text
    assert len(model.calls) == 1

    changed = assistant.ask("Also review Akola (Alpha).", previous=answer.plan)
    assert changed.kind == "error" and "keeps its original districts" in changed.text


def test_screen_clarifications_preserve_candidates_and_climate_choices(two_metric_bundle: Path) -> None:
    model = ScriptedModel([_plan(kind="clarify", operation="screen_places", limit=7)])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    initial = assistant.ask(
        "Which districts should our company review for outdoor workers under SSP5-8.5? Districts: Nagpur, Wardha.",
    )
    assert initial.kind == "clarify" and initial.plan.missing == ["review_slots"]
    period = assistant.ask("One", pending=initial.pending)
    assert period.kind == "clarify" and period.plan.missing == ["period"]
    assert period.plan.review_slots == 1 and period.plan.scenario == "ssp585"

    answer = assistant.ask("2040–2060", pending=period.pending)
    assert answer.kind == "analysis"
    assert answer.plan.period == "2040-2060"
    assert answer.table["rows"][0]["district"] == "Wardha"
    assert "site-level heat measurements, shift times" in answer.text
    assert len(model.calls) == 1


def test_screen_does_not_discard_an_unknown_candidate(two_metric_bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="screen_places", places=["Nagpur", "Wardha"])])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    answer = assistant.ask(
        "We can assess one of these three districts for outdoor workers in 2040–2060. "
        "Districts: Nagpur, Wardha, Atlantis.",
    )
    assert answer.kind == "clarify" and answer.plan.missing == ["candidates"]
    still_missing = assistant.ask("Nagpur, Wardha, Atlantis", pending=answer.pending)
    assert still_missing.kind == "clarify" and still_missing.plan.missing == ["candidates"]
    answer = assistant.ask("Nagpur, Wardha, Kota", pending=still_missing.pending)
    assert answer.kind == "analysis" and answer.coverage["units_total"] == 3


def test_screen_reports_a_candidate_without_the_requested_column(two_metric_bundle: Path) -> None:
    path = two_metric_bundle / "metrics" / OUTDOOR / "masters/admin/district/state=Beta.parquet"
    pd.read_parquet(path).drop(columns=[f"{OUTDOOR_PREFIX}__ssp245__2040-2060__mean"]).to_parquet(path)
    model = ScriptedModel([_plan(operation="screen_places")])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    answer = assistant.ask(
        "We can assess two districts for outdoor workers in 2040–2060 under SSP2-4.5. Districts: Nagpur, Kota.",
    )
    assert answer.kind == "analysis"
    assert "Review priority is unresolved for Kota (Beta)" in answer.text
    assert "only 1 of the 2 requested reviews" in answer.text
    assert answer.table["rows"][1]["review status"] == "No published value"


def test_streamlit_screen_brief_keeps_the_evidence_table_expandable(
    two_metric_bundle: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedModel([_plan(operation="screen_places")])
    app = _streamlit_assistant(monkeypatch, Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR)))
    app.chat_input(key="irt_assistant_input").set_value(
        "Which one should we assess first for outdoor heat in 2040–2060? Districts: Nagpur, Wardha.",
    ).run()
    assert not app.exception
    assert any("Review Wardha (Alpha) first" in item.value for item in app.markdown)
    assert [expander.label for expander in app.expander] == ["Full candidate table", "Method and provenance"]
    assert app.dataframe[0].value["district"].tolist() == ["Wardha", "Nagpur"]


def test_numbers_not_in_the_result_are_flagged_and_the_prose_replaced(bundle: Path) -> None:
    # R2-P03: prose that fails its checks twice is not published; code states the finding.
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           "Akola will see 123.4 days.", "Akola will see 123.4 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha?")
    assert answer.unverified_numbers == ["123.4"]
    assert answer.notes[0].startswith("Check:")
    assert "123.4" not in answer.text and "1. Akola, Alpha (100)" in answer.text


def test_threshold_crossing_end_to_end(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="threshold_crossing", metric=SLUG, places=["Wardha"], threshold=100),
                           "Wardha first reaches 100 days in 2050."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("When does Wardha reach 100 days?")
    years = {row["measure"]: row["year"] for row in answer.table["rows"]}
    assert years["first single year (ensemble median)"] == 2050
    assert answer.unverified_numbers == []


def test_unsupported_request_is_declined_with_alternatives(bundle: Path) -> None:
    model = ScriptedModel([{"kind": "unsupported", "operation": None, "metric": None, "places": [],
                            "scenario": None, "period": None, "assumptions": [],
                            "unsupported_reason": "policy advice is out of scope"}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("What should the administration do?")
    assert answer.kind == "unsupported"
    assert "policy advice" in answer.text and "rank districts" in answer.text


def test_rank_with_named_districts_is_sent_back_for_compare_places(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Nagpur", "Wardha"]),
                           _plan(operation="compare_places", metric=SLUG, places=["Nagpur", "Wardha"]),
                           "Nagpur has 80.0 days and Wardha 90.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Why is Wardha hotter than Nagpur?")
    first = [t for t in answer.trace if t["step"] == "resolve"][0]
    assert "compare_places" in first["errors"][0]
    assert [r["district"] for r in answer.table["rows"]] == ["Nagpur", "Wardha"]


def test_malformed_clarify_with_a_full_plan_is_not_silently_executed(bundle: Path) -> None:
    # R2-P02: a "clarify" carrying a complete plan asks which measure, instead of running it.
    model = ScriptedModel([{"kind": "clarify", "operation": "rank", "metric": SLUG, "places": ["Alpha"],
                            "scenario": None, "period": None, "limit": 1, "assumptions": []}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha?")
    assert answer.kind == "clarify" and answer.table is None
    assert "Extreme Heat Days (TX ≥ 35°C) (proposed)" in answer.text
    assert answer.pending is not None and answer.pending.plan.operation == "rank"


def test_place_given_as_district_comma_state_resolves(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="compare_places", metric=SLUG, places=["Akola, Beta", "Kota, Beta"]),
                           "Akola has 80.0 days and Kota 90.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Compare Akola and Kota in Beta")
    assert [r["state"] for r in answer.table["rows"]] == ["Beta", "Beta"]


def test_json_echo_instead_of_prose_is_retried(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           '{"rows": [100.0]}', "Akola has 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha?")
    assert answer.text.endswith("\n\nAkola has 100.0 days.")


def test_missing_district_for_single_place_operation_asks_which_district(bundle: Path) -> None:
    plan = _plan(operation="model_agreement", metric=SLUG)
    model = ScriptedModel([plan, plan, plan])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Do models agree?")
    assert answer.kind == "clarify" and "Which district" in answer.text


def test_rank_that_drops_the_named_state_is_sent_back(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=[], limit=1),
                           _plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           "Akola has 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Which district in Alpha has the most extreme heat?")
    first = [t for t in answer.trace if t["step"] == "resolve"][0]
    assert "names Alpha" in first["errors"][0]
    assert answer.table["rows"][0]["state"] == "Alpha"


def test_partial_district_name_resolves_only_when_unique(bundle: Path) -> None:
    from india_resilience_tool.assistant.data import Place, resolve_place
    places = [Place("K", "Bengaluru Urban", "k|bengaluru urban"), Place("K", "Bengaluru Rural", "k|bengaluru rural"),
              Place("T", "Chennai", "t|chennai"), Place("T", "Chennai North", "t|chennai north")]
    assert len(resolve_place("Bengaluru", places).matches) == 2
    assert [p.district for p in resolve_place("Chennai", places).matches] == ["Chennai"]
    assert [p.district for p in resolve_place("Bengaluru Urb", places).matches] == []


def test_field_names_in_the_explanation_are_rewritten(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="threshold_crossing", metric=SLUG, places=["Wardha"], threshold=100),
                           "first_single_year is 2050.", "Wardha first reaches 100 days in 2050."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("When does Wardha reach 100 days?")
    explains = [t for t in answer.trace if t["step"] == "explain"]
    assert explains[0]["field_names"] == ["first_single_year"]
    assert answer.text.endswith("Wardha first reaches 100 days in 2050.")


def test_magnitude_of_a_negative_difference_may_be_quoted(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="compare_places", metric=SLUG, places=["Wardha", "Nagpur"]),
                           "Nagpur has 10.0 fewer days than Wardha."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Wardha vs Nagpur?")
    assert answer.unverified_numbers == []


# ----- CHG-0864..0871: semantic fixes from the CHG-0863 assessment -------------------------------

def test_risk_question_gets_code_written_hazard_lead_and_risk_wording_is_retried(bundle: Path) -> None:
    # R03 regression (CHG-0864): a hazard ranking is never presented as overall heat risk.
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           "Akola has the highest heat risk with 100.0 days.", "Akola has 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Which district in Alpha has the highest heat risk?")
    assert answer.text.startswith("I can't measure overall heat risk")
    assert answer.text.endswith("Akola has 100.0 days.")
    assert "risk" in [t for t in answer.trace if t["step"] == "explain"][0]["wording"][0]


def test_premise_rejection_in_risk_terms_is_flagged_when_not_corrected(bundle: Path) -> None:
    # R05 regression (CHG-0864/0865): "Nagpur does not have a higher heat risk" cannot survive unflagged.
    bad = "Nagpur does not have a higher heat risk than Wardha: 80.0 vs 90.0 days."
    model = ScriptedModel([_plan(operation="compare_places", metric=SLUG, places=["Nagpur", "Wardha"]), bad, bad])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "Compare Nagpur and Wardha by extreme heat days. Does that measure differences in heat risk?")
    assert answer.notes[0].startswith("Check: the written explanation did not pass")
    assert "does not have a higher heat risk" not in answer.text
    assert "Wardha is higher than Nagpur" in answer.text
    explain = [t for t in answer.trace if t["step"] == "explain"]
    assert len(explain) == 2


def test_unstated_period_is_disclosed_whether_or_not_the_model_fills_it(bundle: Path) -> None:
    # R2-P01 / CHG-0873: the origin comes from the wording, not from which JSON fields are null.
    line = "Your question gave no time period or emissions scenario, so this uses 2040-2060"
    for period in (None, "2040-2060"):
        model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1, period=period),
                               "Akola has 100.0 days."])
        answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Highest heat risk in Alpha?")
        assert line in answer.text
        assert answer.plan.origins["period"].origin == "default"
    stated = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1, period="2040-2060"),
                            "Akola has 100.0 days."])
    answer = Assistant(stated, bundle, slugs=(SLUG,)).ask("Highest heat risk in Alpha by mid-century?")
    assert "no time period" not in answer.text and answer.plan.origins["period"].origin == "user"


def test_reference_period_ranking_when_asked_for_and_never_called_today(bundle: Path) -> None:
    # CHG-0871 / R2-P05: the 1990-2010 runs are a model reference period, not today's climate.
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1, scenario="historical"),
                           "Akola has 70.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha in the baseline period?")
    assert answer.plan.period == "1990-2010" and answer.table["rows"][0]["value"] == 70.0
    assert any("model reference period, not today's climate" in n for n in answer.notes)
    bad = _plan(operation="compare", metric=SLUG, places=["Nagpur"], scenario="historical")
    rejected = Assistant(ScriptedModel([bad, bad, bad]), bundle, slugs=(SLUG,)).ask("Nagpur change from the baseline?")
    assert rejected.kind == "error" and "only for rank or compare_places" in rejected.text


def test_today_question_is_not_silently_answered_with_the_reference_period(bundle: Path) -> None:
    # R2-P05: the model's 'historical' choice for "today" is labelled, and current data is said to be absent.
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1, scenario="historical"),
                           "Akola has 70.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Which district in Alpha is hottest today?")
    assert answer.text.startswith("Current observed conditions are not available here")
    assert "not today's climate" in answer.text
    assert answer.plan.origins["scenario"].origin == "model"


def test_clarification_shows_metric_labels_not_ids(bundle: Path) -> None:
    # R09 regression (CHG-0866).
    model = ScriptedModel([{"kind": "clarify", "operation": None, "metric": None, "places": [], "scenario": None,
                            "period": None, "assumptions": [],
                            "clarify_question": f"Which district and metric from ['{SLUG}']?",
                            "clarify_options": [SLUG]}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Do the models agree about the direction of change?")
    assert SLUG not in answer.text and "['" not in answer.text
    assert "Extreme Heat Days" in answer.text


def test_missing_threshold_decline_names_missing_data_and_closest_metrics(bundle: Path) -> None:
    # R06 regression (CHG-0867): no dead end, and no substitution of a 35 C count for a 40 C count.
    model = ScriptedModel([{"kind": "unsupported", "operation": None, "metric": None, "places": ["Nagpur"],
                            "scenario": None, "period": None, "assumptions": [],
                            "unsupported_reason": "no days-above-40 C metric"}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("When will Nagpur see 30 days a year above 40 °C?")
    assert answer.table is None
    assert "days above 40 °C, which needs daily maximum temperatures" in answer.text
    assert "Extreme Heat Days" in answer.text and "none is a substitute for a 40 °C count" in answer.text


def test_exact_count_capability_keeps_the_daily_variable_and_boundary(tmp_path: Path) -> None:
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), (NIGHTS, NIGHTS_PREFIX)))
    model = ScriptedModel([])
    assistant = Assistant(model, root, slugs=(SLUG, NIGHTS))
    day = assistant.ask("How many days above 35°C does Nagpur typically see?")
    night = assistant.ask("How many nights at or above 25°C does Nagpur typically see?")
    assert day.kind == night.kind == "unsupported"
    assert "days above 35 °C" in day.text and "daily maximum temperatures" in day.text
    assert "nights at or above 25 °C" in night.text and "daily minimum temperatures" in night.text
    assert not model.calls


def test_observed_record_preflight_keeps_source_distinct_from_model_history(bundle: Path) -> None:
    model = ScriptedModel([])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Compare observed temperatures in Nagpur and Wardha.")
    assert answer.kind == "unsupported" and answer.plan.unsupported_category == "observed_records"
    assert answer.table is None and not model.calls


def test_planner_cannot_substitute_another_measure_for_an_available_exact_count(two_metric_bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=OUTDOOR, places=["Alpha"]),
                           _plan(operation="rank", metric=SLUG, places=["Alpha"]), "Akola leads."])
    answer = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR)).ask(
        "Rank districts in Alpha by days with Tmax at or above 35°C.")
    assert answer.kind == "analysis" and answer.plan.metric.slug == SLUG
    assert "matches the requested temperature" in answer.trace[0]["errors"][0]


def test_joint_screen_names_the_missing_drought_measure(bundle: Path) -> None:
    model = ScriptedModel([])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Which districts face both heat and drought?")
    assert "a drought measure" in answer.text and "SPI-3" in answer.text and not model.calls


def test_advice_decline_attaches_the_district_heat_profile(bundle: Path) -> None:
    # R10 regression (CHG-0868, option A): decline the advice, supply the hazard data.
    model = ScriptedModel([{"kind": "unsupported", "operation": None, "metric": None, "places": ["Nagpur"],
                            "scenario": None, "period": None, "assumptions": [],
                            "unsupported_reason": "policy advice is out of scope"}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "What should I personally do to reduce heat deaths in Nagpur?")
    assert answer.kind == "unsupported"
    assert answer.table["rows"][0]["baseline"] == 50.0 and answer.table["rows"][0]["future"] == 80.0
    assert "cannot show how many people may die from heat" in answer.text
    assert any("not observed records" in n for n in answer.notes)


def test_advice_decline_for_ambiguous_district_attaches_nothing(bundle: Path) -> None:
    model = ScriptedModel([{"kind": "unsupported", "operation": None, "metric": None, "places": ["Akola"],
                            "scenario": None, "period": None, "assumptions": [],
                            "unsupported_reason": "policy advice is out of scope"}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("What should Akola do about heat?")
    assert answer.table is None


def test_profile_is_framed_heat_only_with_one_planning_call(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="profile", places=["Nagpur"])])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("What are the main climate concerns for Nagpur?")
    assert answer.text.startswith("For Nagpur, Alpha, 1 of 1 published heat indicators")
    assert "Heat indicators only" in answer.text
    assert "from 50 to 80 days/year" in answer.text
    assert len(model.calls) == 1 and [step["step"] for step in answer.trace] == ["resolve", "execute"]


def test_district_brief_uses_a_common_selection_and_preserves_heat_scope(tmp_path: Path) -> None:
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), ("pr_max_5day_precip", "max_5day_precip_mm"),
                                  (SCREEN_DROUGHT_METRIC, "spi3_months_lt_minus1")))
    rain = root / "metrics/pr_max_5day_precip/masters/admin/district/state=Alpha.parquet"
    frame = pd.read_parquet(rain).drop(columns=["max_5day_precip_mm__ssp585__2040-2060__median"])
    frame.to_parquet(rain)
    plan = _plan(operation="profile", places=["Nagpur"])
    assistant = Assistant(ScriptedModel([plan, plan]), root, slugs=(SLUG,))
    brief = assistant.ask("What are Nagpur's main climate concerns under SSP5-8.5? Use the ensemble median.")
    assert brief.kind == "analysis" and brief.plan.operation == "district_brief"
    assert "2 of 3 hazard groups" in brief.text
    assert "Heavy rainfall** · Paired values are unavailable" in brief.text
    assert "Meteorological drought" in brief.text and "months/year" in brief.text
    heat = assistant.ask("Give me a climate profile for Nagpur focused on heat.")
    assert heat.plan.operation == "profile"
    assert len(heat.table["rows"]) == 1 and "Heat indicators only" in heat.text


def test_profile_highlights_distinct_indicators_and_keeps_incomplete_evidence(tmp_path: Path) -> None:
    hot = "txge30_hot_days"
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), (NIGHTS, NIGHTS_PREFIX), (hot, "days_tx_ge_30C"),
                                  (OUTDOOR, OUTDOOR_PREFIX)))
    path = root / "metrics" / SLUG / "masters/admin/district/state=Alpha.parquet"
    frame = pd.read_parquet(path)
    frame[f"{PREFIX}__historical__1990-2010__mean"] = float("nan")
    frame.to_parquet(path)
    model = ScriptedModel([_plan(operation="profile", places=["Nagpur"])])
    answer = Assistant(model, root, slugs=(SLUG, NIGHTS, hot, OUTDOOR)).ask("Profile Nagpur's heat.")

    lines = [line for line in answer.text.splitlines() if line.startswith("- ")]
    assert len(lines) == 3
    assert all(name in line for name, line in zip(("Hot Days", "Tropical Nights", "Outdoor WBGT"), lines))
    assert "nights/year" in lines[1]
    assert len(answer.table["rows"]) == 4 and answer.table["rows"][0]["baseline"] is None
    assert answer.coverage["metrics_compared"] == 3
    assert "3 of 4" in answer.text and len(model.calls) == 1
    assert any("Missing a value" in note and "Extreme Heat Days" in note for note in answer.notes)


@pytest.mark.parametrize("baseline", [0.0, float("nan")])
def test_profile_handles_a_zero_or_missing_reference_value(bundle: Path, baseline: float) -> None:
    path = bundle / "metrics" / SLUG / "masters/admin/district/state=Alpha.parquet"
    frame = pd.read_parquet(path)
    frame[f"{PREFIX}__historical__1990-2010__mean"] = baseline
    frame.to_parquet(path)
    model = ScriptedModel([_plan(operation="profile", places=["Nagpur"])])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Profile Nagpur's heat.")
    assert answer.table["rows"][0]["future"] == 80.0
    assert len(model.calls) == 1
    if baseline == 0:
        assert "from 0 to 80 days/year" in answer.text and "will appear" not in answer.text
    else:
        assert "No published heat indicators" in answer.text and answer.coverage["metrics_compared"] == 0


def test_ollama_timing_and_tokens_are_preserved_in_each_model_trace(
    bundle: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    messages = iter([json.dumps(_plan(operation="rank", metric=SLUG, places=["Alpha"])), "Akola leads."])

    def post(*args: object, **kwargs: object) -> requests.Response:
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({
            "message": {"content": next(messages)}, "total_duration": 4_000_000_000,
            "load_duration": 100_000_000, "prompt_eval_duration": 500_000_000,
            "eval_duration": 2_500_000_000, "prompt_eval_count": 123, "eval_count": 45,
        }).encode()
        return response

    monkeypatch.setattr("india_resilience_tool.assistant.llm.requests.post", post)
    answer = Assistant(OllamaModel(think="medium"), bundle, slugs=(SLUG,)).ask("Rank the heat days in Alpha.")
    metrics = [step["model_metrics"] for step in answer.trace if step["step"] in ("resolve", "explain")]
    assert metrics == [{"server_total_seconds": 4.0, "load_seconds": 0.1, "prompt_eval_seconds": 0.5,
                        "generation_seconds": 2.5, "prompt_eval_tokens": 123, "generated_tokens": 45}] * 2
    assert "generation seconds 2.5" in render(answer, show_trace=True)


def test_outdoor_work_question_is_sent_back_to_outdoor_wbgt(two_metric_bundle: Path) -> None:
    # R04 regression (CHG-0870).
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           _plan(operation="rank", metric=OUTDOOR, places=["Alpha"], limit=1),
                           "Akola has 100.0 days."])
    answer = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR)).ask(
        "Where in Alpha is heat worst for outdoor workers?")
    first = [t for t in answer.trace if t["step"] == "resolve"][0]
    assert "outdoor work" in first["errors"][0]
    assert answer.plan.metric.slug == OUTDOOR
    assert any("workplace conditions" in n for n in answer.notes)


def test_outdoor_work_question_accepts_a_stated_reason_for_another_metric(two_metric_bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1,
                                 assumptions=["Outdoor WBGT not used: the user asked about air temperature."]),
                           "Akola has 100.0 days."])
    answer = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR)).ask(
        "Which district in Alpha has most hot days for outdoor workers?")
    assert len([t for t in answer.trace if t["step"] == "resolve"]) == 1


# ----- R2-P01..P03, R2-P05 (CHG-0872..0875): replays of the actual round-2 failures --------------
# Raw plans below are the gpt-oss:20b outputs saved in cravis/runs/irt-20261114b, with place and
# state names mapped onto the synthetic bundle (Maharashtra -> Alpha).

R10_RAW = {"kind": "unsupported",
           "unsupported_reason": ("The question asks for specific actions or recommendations for reducing heat deaths, "
                                  "which is beyond the scope of the available heat hazard metrics.")}


def test_r10_replay_omitted_district_is_recovered_from_the_question(bundle: Path) -> None:
    # CHG-0872: the model dropped "Nagpur" in all three round-2 repetitions.
    answer = Assistant(ScriptedModel([dict(R10_RAW)]), bundle, slugs=(SLUG,)).ask(
        "What should Nagpur do to reduce heat deaths?")
    assert answer.kind == "unsupported" and answer.table is not None
    assert answer.table["title"] == "Heat indicators for Nagpur, Alpha"
    assert answer.table["rows"][0]["future"] == 80.0  # default SSP2-4.5 2040-2060


def test_attached_advice_evidence_keeps_an_explicit_scenario(bundle: Path) -> None:
    # R2-P01: fixing the place must not attach default evidence to an explicit high-emissions question.
    answer = Assistant(ScriptedModel([dict(R10_RAW)]), bundle, slugs=(SLUG,)).ask(
        "Under high emissions, what should Nagpur do to reduce heat deaths?")
    assert answer.table["rows"][0]["future"] == 95.0  # ssp585 2040-2060
    assert any("SSP5-8.5" in n and "from your question" in n for n in answer.notes)


_ACTION_WORDING = ("Activate the response", "labour officers", "district health team", "Track the share")


def test_heat_health_advice_is_declined_with_profile_and_pointers(bundle: Path) -> None:
    # CHG-1009 (D3 option A): no action list; the district profile keeps the stated scenario.
    model = ScriptedModel([])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "How should the local authorities in Wardha prepare for heat-related illness under high emissions?")
    assert answer.kind == "unsupported" and not model.calls
    assert answer.plan.scenario == "ssp585" and answer.table["rows"][0]["future"] == 105.0
    assert "ncdc.mohfw.gov.in/uploads/pdf/heat12.pdf" in answer.text and "do not summarise" in answer.text
    assert not any(wording in answer.text for wording in _ACTION_WORDING)


def test_reworded_heat_health_advice_gets_the_same_decline(bundle: Path) -> None:
    model = ScriptedModel([])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("How can Wardha's officials cut heatstroke deaths?")
    assert answer.kind == "unsupported" and not model.calls and answer.table is not None


def test_heat_health_advice_for_two_districts_declines_without_a_profile(bundle: Path) -> None:
    model = ScriptedModel([])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "What should Nagpur and Wardha do to prevent heat-related deaths?")
    assert answer.kind == "unsupported" and not model.calls and answer.table is None
    assert "do not summarise" in answer.text


def test_indicator_methodology_distinguishes_indicator_and_ensemble_weights(bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    composite = assistant.ask("What inputs and weights go into the heat-risk score?")
    assert composite.kind == "analysis" and "no approved composite heat-risk index" in composite.text
    assert "available models equally" in composite.text
    indicator = assistant.ask("How are extreme heat days calculated?")
    assert indicator.kind == "analysis" and "Tmax ≥35°C" in indicator.text
    assert any("docs/technical_guidance_note.md" in note for note in indicator.notes)
    assert any("nccs.nasa.gov" in note for note in indicator.notes)
    assert "reviewed_sources" in render(indicator, show_trace=True)
    assert not model.calls


def test_wbgt_method_explains_inputs_weights_and_release(two_metric_bundle: Path) -> None:
    (two_metric_bundle / "bundle_manifest.json").write_text(json.dumps(
        {"artifact_version": 6, "shade_method_signature": "carbonplan-shade-gridfirst-qdm-v1"}))
    assistant = Assistant(ScriptedModel([]), two_metric_bundle, slugs=(SLUG, OUTDOOR))
    answer = assistant.ask("How is Outdoor WBGT Days calculated and what inputs does it use?")
    assert "0.7 × wet-bulb" in answer.text and "radiation-and-wind" in answer.text
    assert "two qualifying days" in answer.text
    assert any("carbonplan-shade-gridfirst-qdm-v1" in note for note in answer.notes)


def test_methodology_uses_the_previous_result_and_distinguishes_an_external_score(bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    ranked = assistant.ask("Which two districts in Alpha have the highest heat risk?")
    method = assistant.ask("How was that result calculated?", previous=ranked.plan)
    assert "median of complete per-model period averages" in method.text
    assert "Future climate-model projections" in ranked.table["source"]
    assert any(ranked.table["source"] in note for note in method.notes)
    external = assistant.ask("How is the CEEW heat-risk index built?")
    assert "share the exact index title" in external.text
    assert "Tmax ≥35°C" not in external.text and not model.calls


def test_model_written_observational_claims_do_not_pass_the_explanation_check() -> None:
    assert Assistant._wording_problems("Nagpur recorded 90 days above the threshold.")
    assert Assistant._wording_problems("The trend was observed in Nagpur.")
    assert not Assistant._wording_problems("Nagpur is projected to see 90 days above the threshold.")


def test_ambiguous_or_several_named_places_are_not_reduced_to_one(bundle: Path) -> None:
    ambiguous = Assistant(ScriptedModel([dict(R10_RAW)]), bundle, slugs=(SLUG,)).ask("What should Akola do about heat?")
    assert ambiguous.table is None
    several = Assistant(ScriptedModel([dict(R10_RAW)]), bundle, slugs=(SLUG,)).ask(
        "What should Nagpur and Wardha do about heat?")
    assert several.table is None
    named_state = Assistant(ScriptedModel([dict(R10_RAW)]), bundle, slugs=(SLUG,)).ask(
        "What should Akola in Beta do about heat?")
    assert named_state.table["title"] == "Heat indicators for Akola, Beta"


def test_r05_replay_model_filled_selections_are_still_defaults(bundle: Path) -> None:
    # R2-P01: round 2 recorded no defaults for R05 because the model filled every field.
    raw = {"kind": "compare_places", "metric": SLUG, "scenario": "ssp245", "period": "2040-2060",
           "statistic": "mean", "places": ["Nagpur", "Wardha"], "state": "Alpha"}
    model = ScriptedModel([raw, "Wardha has more extreme heat days than Nagpur: 90.0 vs 80.0."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Compare Nagpur and Wardha by extreme heat days.")
    assert {k: c.origin for k, c in answer.plan.origins.items()} == {
        "scenario": "default", "period": "default", "statistic": "default"}
    assert "Your question gave no time period or emissions scenario" in answer.text


def test_inherited_user_choice_keeps_its_origin(bundle: Path) -> None:
    assistant = Assistant(ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], scenario="ssp585"),
                                         "Akola has 115.0 days.",
                                         _plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                                         "Akola has 115.0 days."]), bundle, slugs=(SLUG,))
    first = assistant.ask("Hottest districts in Alpha under high emissions?")
    assert first.plan.origins["scenario"].origin == "user"
    follow = assistant.ask("Just the top one?", previous=first.plan)
    scenario = follow.plan.origins["scenario"]
    assert scenario.value == "ssp585" and scenario.origin == "user" and scenario.inherited
    assert any("carried over from the earlier question" in n for n in follow.notes)


def test_r09_replay_clarification_states_the_limit_and_resumes_to_an_answer(bundle: Path) -> None:
    # CHG-0874 / R2-P02: round 2 asked "which districts" for a one-district operation.
    r09_rep2 = {"kind": "clarify", "operation": "model_agreement",
                "clarify_question": ("Which heat metric would you like to use for the model agreement analysis, and "
                                     "which districts (with optional state names) should be included?")}
    model = ScriptedModel([r09_rep2,
                           {"kind": "analysis", "operation": "model_agreement", "places": ["Nagpur"]},
                           {"kind": "analysis", "operation": "model_agreement", "metric": SLUG},
                           "All 5 models show an increase for Nagpur."])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Do the climate models agree on the direction of change?")
    assert first.kind == "clarify"
    assert first.text.startswith("This analysis compares the direction of change in one district")
    assert "Which district should I use?" in first.text and not first.plan.clarify_options
    second = assistant.ask("Nagpur", pending=first.pending)
    assert second.kind == "clarify" and second.plan.places[0].district == "Nagpur"
    assert "Which heat indicator should I use?" in second.text and "Extreme Heat Days" in second.text
    third = assistant.ask("Extreme heat days", pending=second.pending)
    assert third.kind == "analysis" and third.plan.operation == "model_agreement"
    assert third.plan.places[0].district == "Nagpur"
    assert "Original question: Do the climate models agree" in model.calls[2][1]["content"]


def test_r09_rep1_replay_asks_at_once_instead_of_exhausting_three_plans(bundle: Path) -> None:
    r09_rep1 = {"kind": "clarify", "operation": "model_agreement", "assumptions": ["Please choose a metric."]}
    answer = Assistant(ScriptedModel([r09_rep1]), bundle, slugs=(SLUG,)).ask(
        "Do the climate models agree on the direction of change?")
    assert answer.kind == "clarify"
    assert len([t for t in answer.trace if t["step"] == "resolve"]) == 1


def test_pending_selection_yields_to_an_explicit_correction(bundle: Path) -> None:
    model = ScriptedModel([_plan(kind="clarify", operation="model_agreement", metric=SLUG),
                           _plan(operation="model_agreement", metric=SLUG, places=["Nagpur"])])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Do models agree on extreme heat days under SSP2-4.5?")
    reply = assistant.ask("Nagpur under SSP5-8.5 instead.", pending=first.pending)
    assert reply.kind == "analysis" and reply.plan.scenario == "ssp585"
    assert reply.plan.metric.slug == SLUG and reply.plan.origins["scenario"].origin == "user"


def test_complete_fresh_question_leaves_a_pending_operation(bundle: Path) -> None:
    model = ScriptedModel([_plan(kind="clarify", operation="model_agreement"),
                           _plan(operation="compare_places", metric=SLUG, places=["Nagpur", "Wardha"]),
                           "Wardha has more extreme heat days."])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Do models agree under high emissions?")
    answer = assistant.ask("Compare Nagpur and Wardha by extreme heat days.", pending=first.pending)
    assert answer.kind == "analysis" and answer.plan.operation == "compare_places"
    assert answer.plan.scenario == "ssp245"
    assert model.calls[1][1]["content"].startswith("Compare Nagpur")


def test_resumed_reply_cannot_switch_the_pending_operation(bundle: Path) -> None:
    model = ScriptedModel([{"kind": "clarify", "operation": "model_agreement", "metric": SLUG},
                           _plan(operation="rank", metric=SLUG, places=["Alpha"]),
                           {"kind": "analysis", "operation": "model_agreement", "places": ["Nagpur"]},
                           "All 5 models show an increase."])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Do models agree on extreme heat days?")
    answer = assistant.ask("Nagpur", pending=first.pending)
    resolve = [t for t in answer.trace if t["step"] == "resolve"]
    assert "keep operation model_agreement" in resolve[0]["errors"][0]
    assert answer.plan.operation == "model_agreement"


def test_r03_replay_malformed_clarify_asks_for_the_measure_and_resumes(bundle: Path) -> None:
    # R2-P02: all three R03 raw plans were clarify-with-a-full-plan and were silently executed.
    r03_raw = {"kind": "clarify", "operation": "rank", "metric": SLUG, "scenario": "ssp245", "period": "2040-2060",
               "limit": 5, "assumptions": ["Using the extreme daytime heat metric to identify districts."]}
    model = ScriptedModel([r03_raw, {"kind": "analysis", "operation": "rank", "metric": SLUG, "limit": 5},
                           "Akola has 100.0 days, Wardha 90.0, Nagpur 80.0, Kota 90.0 and Akola (Beta) 80.0."])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Which districts across India have the highest heat risk?")
    assert first.kind == "clarify" and first.text.startswith("I can't rank or compare overall heat risk")
    answer = assistant.ask("Extreme heat days", pending=first.pending)
    assert answer.kind == "analysis"
    assert "I can't measure overall heat risk" in answer.text
    assert "Your question gave no time period or emissions scenario" in answer.text  # not hidden by the resume


def test_r04_replay_risk_assumption_never_reaches_the_notes(two_metric_bundle: Path) -> None:
    # CHG-0875 / R2-P03: the round-2 notes said "highest heat-stress risk for outdoor workers".
    raw = {"kind": "analysis", "operation": "rank", "metric": OUTDOOR, "places": ["Alpha"],
           "assumptions": ["Using the outdoor WBGT metric to identify districts with the highest heat-stress risk "
                           "for outdoor workers."]}
    answer = Assistant(ScriptedModel([raw, "Akola has 100.0 days."]), two_metric_bundle, slugs=(SLUG, OUTDOOR)).ask(
        "Where in Alpha is humid heat worst for outdoor workers?")
    public = "\n".join([answer.text, *answer.notes])
    assert "heat-stress risk" not in public and not any(n.startswith("Assumption:") for n in answer.notes)


def test_risk_check_rejects_claims_but_allows_stated_limits() -> None:
    from india_resilience_tool.assistant.checks import unsupported_claims
    assert unsupported_claims("Hazard does not establish overall risk.") == []
    assert unsupported_claims("I can't measure overall heat risk: there is no approved heat-risk index.") == []
    assert unsupported_claims("Nagpur does not have a higher heat risk than Wardha.")
    assert unsupported_claims("These districts have the highest heat-stress risk for outdoor workers.")
    assert unsupported_claims("Wardha is the most vulnerable district.")


def test_unsafe_model_decline_reason_is_replaced(bundle: Path) -> None:
    raw = {"kind": "unsupported", "unsupported_reason": "Nagpur has a very high heat risk, so act now."}
    answer = Assistant(ScriptedModel([raw]), bundle, slugs=(SLUG,)).ask("Tell me what to think about Kota")
    assert "very high heat risk" not in answer.text


def test_stated_period_parsing() -> None:
    from india_resilience_tool.assistant.context import stated_period, stated_scenario
    periods = {"1990-2010", "2020-2040", "2040-2060", "2060-2080"}
    assert stated_period("by mid-century", periods) == "2040-2060"
    assert stated_period("in the 2060s", periods) == "2060-2080"
    assert stated_period("by 2050", periods) == "2040-2060"
    assert stated_period("hottest districts", periods) is None
    assert stated_period("2020-2040 or 2060-2080?", periods) is None
    assert stated_scenario("SSP5-8.5 versus SSP2-4.5") is None
    assert stated_scenario("under ssp585") == "ssp585"


# ----- gaps found in the 2026-11-22 live re-run (cravis/runs/irt-20261122) --------------------------

def _agreement_clarification(assistant: Assistant):
    return assistant.ask("Do the climate models agree on the direction of change?")


def test_spatial_agreement_uses_explicit_scope_metric_and_limit(two_metric_bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    answer = assistant.ask("Do models agree which districts in Beta will see the largest increase in outdoor WBGT? "
                           "Show me one district by mid-century under SSP2-4.5.")
    assert answer.kind == "analysis" and answer.plan.operation == "spatial_agreement"
    assert (answer.plan.state, answer.plan.metric.slug, answer.plan.limit) == ("Beta", OUTDOOR, 1)
    assert answer.coverage["units_comparable"] == 2 and answer.coverage["models_used"] == 5
    assert answer.table["rows"][0]["models in shortlist"] == 5
    assert "2 distinct districts appeared at least once" in answer.text  # exact ties in the synthetic bundle
    assert "statistic" not in answer.plan.origins and not model.calls


def test_live_r09_turn2_model_filled_metric_is_proposed_not_used(bundle: Path) -> None:
    # Live: the reply was only "Nagpur", yet the model filled in extreme-heat days ("commonly used").
    model = ScriptedModel([{"kind": "clarify", "operation": "model_agreement"},
                           {"kind": "analysis", "operation": "model_agreement", "metric": SLUG, "places": ["Nagpur"]}])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    second = assistant.ask("Nagpur", pending=_agreement_clarification(assistant).pending)
    assert second.kind == "clarify" and second.plan.places[0].district == "Nagpur"
    assert "Which heat indicator should I use?" in second.text and "(proposed)" in second.text


def test_numbered_reply_chooses_the_listed_option(bundle: Path) -> None:
    model = ScriptedModel([{"kind": "clarify", "operation": "model_agreement", "places": ["Nagpur"]},
                           {"kind": "analysis", "operation": "model_agreement", "metric": SLUG},
                           "All 5 models show an increase."])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Do models agree for Nagpur?")
    answer = assistant.ask("1", pending=first.pending)
    assert answer.kind == "analysis"
    assert "The user replied: Extreme Heat Days (TX ≥ 35°C)" in model.calls[1][1]["content"]


def test_yes_accepts_the_proposed_measure(bundle: Path) -> None:
    r05_live = {"kind": "clarify", "operation": "compare_places", "metric": SLUG, "places": ["Nagpur", "Wardha"]}
    model = ScriptedModel([r05_live, {"kind": "analysis", "operation": "compare_places", "metric": SLUG,
                                      "places": ["Nagpur", "Wardha"]},
                           "Wardha has more extreme heat days than Nagpur: 90.0 vs 80.0."])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Compare modeled heat in Nagpur and Wardha.")
    assert first.kind == "clarify" and "Which heat measure" in first.text
    answer = assistant.ask("yes", pending=first.pending)
    assert answer.kind == "analysis" and answer.plan.metric.slug == SLUG
    assert [r["district"] for r in answer.table["rows"]] == ["Nagpur", "Wardha"]


def test_district_invented_while_answering_is_asked_again(bundle: Path) -> None:
    model = ScriptedModel([{"kind": "clarify", "operation": "model_agreement", "metric": SLUG},
                           {"kind": "analysis", "operation": "model_agreement", "metric": SLUG, "places": ["Wardha"]}])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    first = assistant.ask("Do models agree on extreme heat days?")
    answer = assistant.ask("the one I mentioned before", pending=first.pending)
    assert answer.kind == "clarify" and answer.plan.places == []
    assert "Which district should I use?" in answer.text


def test_provisional_heat_rank_uses_daytime_measure_and_keeps_selection(bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    answer = assistant.ask("Which two districts in Beta have the highest heat risk under high emissions?")
    assert answer.kind == "analysis"
    assert (answer.plan.state, answer.plan.limit, answer.plan.scenario) == ("Beta", 2, "ssp585")
    assert answer.plan.metric.slug == SLUG and answer.pending is None
    assert "Provisional daytime heat screening for Beta" in answer.text
    assert "Tmax ≥35°C" in answer.text and "2040-2060" in answer.text and "SSP5-8.5" in answer.text
    assert len(answer.table["rows"]) == 2 and not model.calls


@pytest.mark.parametrize(("purpose", "metric", "winner"), [
    ("hospital surge preparedness", HEATWAVE_DAYS, "Kota"),
    ("protecting outdoor workers", OUTDOOR, "Kota"),
    ("data-centre siting with dry cooling", "tas_summer_mean", "Akola"),
    ("data-center siting with cooling towers", "twb_summer_mean", "Akola"),
])
def test_decision_shortlist_uses_the_purpose_and_requested_climate(
    shortlist_bundle: Path, purpose: str, metric: str, winner: str,
) -> None:
    model = ScriptedModel([])
    answer = Assistant(model, shortlist_bundle, slugs=(SLUG,)).ask(
        f"Which two districts in Beta should we shortlist for {purpose} under SSP5-8.5? Use ensemble median.")
    assert answer.kind == "analysis" and answer.plan.metric.slug == metric
    assert (answer.plan.state, answer.plan.scenario, answer.plan.statistic) == ("Beta", "ssp585", "median")
    assert len(answer.table["rows"]) == 2 and answer.table["rows"][0]["district"] == winner
    assert "2 of 2 published districts" in answer.text and not model.calls


def test_provisional_shortlist_ranks_complete_model_medians_and_shows_spread(bundle: Path) -> None:
    path = bundle / "metrics" / SLUG / "yearly_models/admin/district/state=Alpha.parquet"
    frame = pd.read_parquet(path)
    frame["value"] = frame.district_key.map({"alpha|nagpur": 120.0, "alpha|wardha": 80.0, "alpha|akola": 90.0})
    frame.loc[frame.district_key.eq("alpha|nagpur") & frame.model.eq("M1"), "value"] = 0.0
    frame.to_parquet(path)
    assistant = Assistant(ScriptedModel([]), bundle, slugs=(SLUG,))
    question = "Which two districts in Alpha have the highest heat risk?"
    answer = assistant.ask(question)
    assert answer.plan.computed_statistic == "median" and answer.coverage["models_in_rank"] == 5
    assert [row["district"] for row in answer.table["rows"]] == ["Nagpur", "Akola"]
    first = answer.table["rows"][0]
    assert (first["value"], first["Model minimum"], first["Model maximum"]) == (120.0, 0.0, 120.0)
    assert first["Models selecting this place"] == 4
    explicit_mean = assistant.ask(question + " Use ensemble mean.")
    assert explicit_mean.table["rows"][0]["district"] == "Akola"
    assert explicit_mean.plan.computed_statistic == "mean"


def test_provisional_shortlist_retains_scope_through_data_centre_refinement(shortlist_bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, shortlist_bundle, slugs=(SLUG,))
    first = assistant.ask("Which five districts across India have the highest heat risk?")
    assert first.kind == "analysis" and "What decision should this shortlist inform?" in first.text
    assert len(first.table["rows"]) == 5
    second = assistant.ask("Data-centre siting", previous=first.remember_plan(None))
    assert second.kind == "clarify" and second.plan.missing == ["cooling_design"]
    assert "Which heat-rejection design" in second.text
    result = assistant.ask("evaporative cooling", pending=second.pending)
    assert result.kind == "analysis" and result.plan.metric.slug == "twb_summer_mean"
    assert result.plan.limit == 5 and result.plan.state is None and not model.calls


def test_provisional_shortlist_does_not_erase_a_stated_heat_condition(shortlist_bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, shortlist_bundle, slugs=(SLUG, NIGHTS))
    answer = assistant.ask("Which two districts in Beta have the highest heat risk from warm nights?")
    assert answer.kind == "analysis" and answer.plan.metric.slug == NIGHTS
    assert "Provisional daytime heat screening" not in answer.text and not model.calls


def test_provisional_shortlist_leaves_an_unmapped_use_case_open(shortlist_bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, shortlist_bundle, slugs=(SLUG,))
    answer = assistant.ask("Which five districts across India have the highest heat risk for festival planning?")
    assert answer.kind == "clarify" and answer.table is None and not model.calls


def test_decision_shortlist_preserves_cooling_purpose_when_scope_is_missing(shortlist_bundle: Path) -> None:
    assistant = Assistant(ScriptedModel([]), shortlist_bundle, slugs=(SLUG,))
    first = assistant.ask("Which two districts should we shortlist for a data center?")
    assert first.kind == "clarify" and first.plan.missing == ["scope"]
    second = assistant.ask("Beta", pending=first.pending)
    assert second.kind == "clarify" and second.plan.missing == ["cooling_design"]
    result = assistant.ask("1", pending=second.pending)
    assert result.kind == "analysis" and result.plan.metric.slug == "tas_summer_mean"
    assert result.plan.state == "Beta" and result.plan.limit == 2


def test_decision_shortlist_blocks_keep_parent_district_and_ties(shortlist_bundle: Path) -> None:
    for slug in (SLUG, HEATWAVE_DAYS, NIGHTS):
        metric = METRICS_BY_SLUG[slug]
        column = f"{metric.periods_metric_col}__ssp245__2040-2060__mean"
        path = shortlist_bundle / "metrics" / slug / "masters/admin/block/state=Alpha.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        rows = [{"state": "Alpha", "district": "Nagpur" if i < 5 else "Wardha",
                 "block": f"Block {i % 6}", "block_key": f"alpha|{i}",
                 column: values[i]}
                for values in [[15, 14, 13, 12, 11, 10, 9, 8, 7, 6, 6.04, float("nan")]
                               if slug != NIGHTS else [None, *([88.0] * 11)]]
                for i in range(12)]
        pd.DataFrame(rows).to_parquet(path)
        # Per-model yearly values let the reader confirm no excluded model is present (CHG-1001).
        annual = shortlist_bundle / "metrics" / slug / "yearly_models/admin/block/state=Alpha.parquet"
        annual.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"block_key": [f"alpha|{i}" for i in range(12)], "model": "M1", "scenario": "ssp245",
                      "year": 2040, "value": 1.0}).to_parquet(annual)
    assistant = Assistant(ScriptedModel([]), shortlist_bundle, slugs=(SLUG,))
    preview = assistant.ask("Which ten blocks in Alpha have the highest heat risk?")
    assert preview.kind == "analysis" and preview.plan.metric.slug == SLUG
    assert len(preview.table["rows"]) == 11 and "11 of 12 published blocks" in preview.text
    answer = assistant.ask("Hospital preparedness", previous=preview.remember_plan(None))
    assert answer.kind == "analysis" and answer.plan.admin_level == "block"
    assert answer.plan.metric.slug == HEATWAVE_DAYS and answer.plan.state == "Alpha"
    assert len(answer.table["rows"]) == 11 and answer.coverage["units_missing"] == 1
    assert "11 of 12 published blocks" in answer.text
    assert answer.table["columns"][:4] == ["rank", "block", "district", "state"]
    assert [r["rank"] for r in answer.table["rows"][-2:]] == [10, 10]
    details = answer.table["columns"][-1]
    assert answer.table["rows"][0][details] is None and answer.table["rows"][6][details] == 88.0
    assert any("tie with the last place" in note for note in answer.notes)


def test_decision_shortlist_warns_about_model_cutoff_and_refuses_unknown_water_constraint(
    shortlist_bundle: Path,
) -> None:
    assistant = Assistant(ScriptedModel([]), shortlist_bundle, slugs=(SLUG,))
    ranked = assistant.ask("Which two districts in Alpha should we shortlist for hospital surge capacity?")
    assert ranked.coverage["shortlist_stability"]["models"] == 5
    assert "Shortlist membership is the same across these models" in ranked.text
    constrained = assistant.ask(
        "Top two districts in Beta for a data center, only with reliable water.")
    assert constrained.kind == "error" and constrained.table is None and "verified site data" in constrained.text


def test_heat_risk_comparison_returns_a_scoped_partial_answer(bundle: Path) -> None:
    model = ScriptedModel([])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Why is heat risk in Wardha higher than in Nagpur?")
    assert answer.kind == "analysis" and "Wardha is higher than Nagpur" in answer.text
    assert "I can't measure overall heat risk" in answer.text
    assert "local heat-illness or mortality records" in answer.text and not model.calls


def test_heat_risk_comparison_uses_the_named_planning_purpose(two_metric_bundle: Path) -> None:
    model = ScriptedModel([])
    answer = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR)).ask(
        "Compare the heat risk for outdoor workers in Wardha and Nagpur.")
    assert answer.kind == "analysis" and answer.plan.metric.slug == OUTDOOR
    assert "Outdoor WBGT Days" in answer.text and not model.calls


def test_broad_heat_comparison_uses_paired_indicators(shortlist_bundle: Path) -> None:
    for slug in (SLUG, NIGHTS):
        path = shortlist_bundle / "metrics" / slug / "yearly_models/admin/district/state=Alpha.parquet"
        frame = pd.read_parquet(path)
        frame.loc[frame.district_key.eq("alpha|wardha"), "value"] += 10
        frame.to_parquet(path)
    assistant = Assistant(ScriptedModel([]), shortlist_bundle, slugs=(SLUG, NIGHTS))
    answer = assistant.ask("Why does Nagpur have a higher heat risk than Wardha?")
    assert answer.kind == "analysis" and answer.coverage["indicators_compared"] == 2
    assert all(row["higher value"] == "Wardha, Alpha" for row in answer.table["rows"])
    assert "requires" not in answer.table["title"] and "mortality records" in answer.text


def test_broad_comparison_uses_model_pairs_and_reports_disagreement(shortlist_bundle: Path) -> None:
    path = shortlist_bundle / "metrics" / SLUG / "yearly_models/admin/district/state=Alpha.parquet"
    frame = pd.read_parquet(path)
    for key, values in {"alpha|nagpur": (10, 40, 50, 100, 100),
                        "alpha|wardha": (20, 35, 80, 90, float("nan"))}.items():
        mask = frame.district_key.eq(key)
        frame.loc[mask, "value"] = frame.loc[mask, "model"].map(dict(zip(("M1", "M2", "M3", "M4", "M5"), values)))
    frame.to_parquet(path)
    assistant = Assistant(ScriptedModel([]), shortlist_bundle, slugs=(SLUG, NIGHTS))
    answer = assistant.ask("Why does Nagpur have a higher heat risk than Wardha?")
    assert "models disagree" in answer.text
    row = answer.table["rows"][0]
    assert row["matched models"] == 4 and row["median paired difference"] == -2.5
    assert row["model difference range"] == "-30.0 to 10.0"
    assert row["models higher in first district"] == row["models higher in second district"] == 2


def test_live_r04_reply_naming_outdoor_work_selects_outdoor_wbgt(two_metric_bundle: Path) -> None:
    # Live 2026-11-22: R04 replied to R03's clarification; the reply names outdoor work, which the
    # registry maps to outdoor WBGT, so it must not be asked again.
    model = ScriptedModel([{"kind": "clarify", "operation": "rank", "limit": 5}])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    first = assistant.ask("Which five districts across India have the highest heat risk?")
    answer = assistant.ask("I meant humid heat affecting outdoor workers, rather than the hottest daytime "
                           "temperatures. Reconsider the shortlist.", previous=first.remember_plan(None))
    assert answer.kind == "analysis" and answer.plan.metric.slug == OUTDOOR
    assert answer.plan.limit == 5 and answer.plan.state is None
    assert "5 of 5 published districts" in answer.text
    assert not model.calls


def test_outdoor_revision_after_a_decline_keeps_explicit_scope_and_selections(two_metric_bundle: Path) -> None:
    model = ScriptedModel([_plan(kind="unsupported", unsupported_category="composite_risk")])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    declined = assistant.ask(
        "Which two districts in Alpha have the highest heat risk index in 2040–2060 under SSP5-8.5? Use the median."
    )
    assert declined.kind == "unsupported"
    answer = assistant.ask("What about outdoor workers?", previous=declined.remember_plan(None))
    assert answer.kind == "analysis"
    assert answer.plan.metric.slug == OUTDOOR
    assert (answer.plan.state, answer.plan.limit) == ("Alpha", 2)
    assert (answer.plan.scenario, answer.plan.period, answer.plan.statistic) == ("ssp585", "2040-2060", "median")
    assert [row["district"] for row in answer.table["rows"]] == ["Akola", "Wardha"]
    assert answer.coverage["units_with_values"] == 3
    assert len(model.calls) == 1


def test_outdoor_revision_asks_only_for_missing_rank_details(two_metric_bundle: Path) -> None:
    model = ScriptedModel([_plan(kind="unsupported", unsupported_category="composite_risk")])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    declined = assistant.ask("Rank districts by overall heat risk.")

    scope = assistant.ask("I meant outdoor workers. Reconsider the shortlist.", previous=declined.remember_plan(None))
    assert scope.kind == "clarify" and scope.plan.missing == ["scope"]
    limit = assistant.ask("Alpha", pending=scope.pending)
    assert limit.kind == "clarify" and limit.plan.missing == ["limit"]
    answer = assistant.ask("2", pending=limit.pending)
    assert answer.kind == "analysis" and answer.plan.metric.slug == OUTDOOR
    assert (answer.plan.state, answer.plan.limit) == ("Alpha", 2)
    assert len(model.calls) == 1


def test_outdoor_revision_describes_change_to_a_completed_shortlist(two_metric_bundle: Path) -> None:
    path = two_metric_bundle / "metrics" / OUTDOOR / "masters/admin/district/state=Alpha.parquet"
    frame = pd.read_parquet(path)
    column = f"{OUTDOOR_PREFIX}__ssp245__2040-2060__mean"
    frame.loc[frame["district"] == "Nagpur", column] = 120
    frame.loc[frame["district"] == "Wardha", column] = float("nan")
    frame.to_parquet(path)
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=2),
                           "Akola leads with 100.0 days."])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    first = assistant.ask("Which two districts in Alpha have the most extreme heat days?")
    answer = assistant.ask("Reconsider the shortlist for outdoor workers.", previous=first.remember_plan(None))
    assert answer.kind == "analysis" and answer.plan.metric.slug == OUTDOOR
    assert [row["district"] for row in answer.table["rows"]] == ["Nagpur", "Akola"]
    assert "2 of 3 published districts had values" in answer.text
    assert "1 of the 2 districts in the previous shortlist remain" in answer.text
    assert len(model.calls) == 2


def test_unrelated_question_does_not_inherit_a_declined_ranking(two_metric_bundle: Path) -> None:
    model = ScriptedModel([_plan(kind="unsupported", unsupported_category="composite_risk"),
                           _plan(operation="profile", places=["Nagpur"]), "Here are the heat indicators."])
    assistant = Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR))
    declined = assistant.ask("Which two districts in Alpha have the highest heat risk index under SSP5-8.5?")
    answer = assistant.ask("Tell me about Nagpur.", previous=declined.remember_plan(None))
    assert answer.kind == "analysis" and answer.plan.operation == "profile"
    assert answer.plan.scenario == "ssp245"


def test_streamlit_outdoor_revision_resumes_a_declined_national_rank(
    two_metric_bundle: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = ScriptedModel([_plan(kind="unsupported", unsupported_category="composite_risk")])
    app = _streamlit_assistant(monkeypatch, Assistant(model, two_metric_bundle, slugs=(SLUG, OUTDOOR)))
    app.chat_input(key="irt_assistant_input").set_value(
        "Which five districts across India have the highest heat risk index?",
    ).run()
    app.chat_input(key="irt_assistant_input").set_value(
        "I meant humid heat affecting outdoor workers. Reconsider the shortlist.",
    ).run()
    assert not app.exception and len(app.dataframe) == 1
    assert len(app.dataframe[0].value) == 5
    assert any("The shortlist for India" in item.value for item in app.markdown)
    assert len(model.calls) == 1


@pytest.fixture()
def joint_bundle(tmp_path: Path) -> Path:
    drought_prefix = "spi3_months_lt_minus1"
    root = _write_bundle(tmp_path, ((SLUG, PREFIX), (SCREEN_DROUGHT_METRIC, drought_prefix)))
    for slug, prefix, values in (
        (SLUG, PREFIX, {"Alpha": [100, 99.999, 120], "Beta": [105, 80]}),
        (SCREEN_DROUGHT_METRIC, drought_prefix, {"Alpha": [2, 2.1, 1.8], "Beta": [float("nan"), 0]}),
    ):
        for state, annual in values.items():
            path = root / "metrics" / slug / "masters/admin/district" / f"state={state}.parquet"
            frame = pd.read_parquet(path)
            frame[f"{prefix}__ssp245__2040-2060__mean"] = annual
            frame.to_parquet(path)
    return root


def test_joint_screen_confirms_cutoffs_and_keeps_context_for_a_revision(joint_bundle: Path) -> None:
    model = ScriptedModel([])
    assistant = Assistant(model, joint_bundle, slugs=(SLUG,))
    first = assistant.ask("Which districts in Alpha face both serious heat and drought under SSP2-4.5?")
    assert first.kind == "analysis" and "provisional for planning" in first.text
    assert "at the lower cutoff" in first.text and first.coverage["units_qualifying"] == 1
    assert "≥100 days/year" in first.text and "≥2 months/year" in first.text
    initial = assistant.ask("Use these criteria", previous=first.remember_plan(None))
    assert initial.kind == "analysis" and initial.coverage["units_qualifying"] == 1
    assert [row["district"] for row in initial.table["rows"] if row["Screen result"] == "Both"] == ["Nagpur"]
    assert "Wardha" not in render(initial)
    updated = assistant.ask("What if we use 1.75 months?", previous=initial.remember_plan(None))
    assert updated.plan.state == "Alpha" and updated.plan.scenario == "ssp245"
    assert updated.plan.origins["scenario"].inherited
    assert updated.plan.heat_drought.heat == initial.plan.heat_drought.heat
    assert updated.coverage["units_qualifying"] == 2
    assert "changed from 1 to 2 districts" in updated.text
    assert any(row["district"] == "Akola" and row["Shortlist change"] == "Entered" for row in updated.table["rows"])
    assert not model.calls


def test_joint_screen_runs_two_explicit_conditions_without_confirmation(joint_bundle: Path) -> None:
    assistant = Assistant(ScriptedModel([]), joint_bundle, slugs=(SLUG,))
    answer = assistant.ask(
        "Which districts in Alpha meet both heat and drought criteria? "
        "Use more than 100 heat days with Tmax ≥35°C and at least 1.75 drought months with SPI-3 below -1."
    )
    assert answer.kind == "analysis" and answer.coverage["units_qualifying"] == 1
    assert "Akola (Alpha)" in answer.text
    assert answer.plan.heat_drought.heat.symbol == ">"
    former = assistant.ask("Raise the drought cutoff to 2.", previous=answer.plan)
    assert former.coverage["units_qualifying"] == 0
    assert any(row["district"] == "Akola" and row["Shortlist change"] == "Left" for row in former.table["rows"])


@pytest.mark.parametrize("criteria", [
    "at least 100 heat days with Tmax >35°C and at least 2 drought months",
    "at least 100 heat days and at least 2 drought months with SPI-3 below -2",
    "at least 100 heat days and at least 13 drought months",
    "at least 100 heat days and at least −2 drought months",
    "at least 1,000 heat days and at least 2 drought months",
])
def test_joint_screen_rejects_other_indicator_definitions_and_invalid_cutoffs(joint_bundle: Path, criteria: str) -> None:
    assistant = Assistant(ScriptedModel([]), joint_bundle, slugs=(SLUG,))
    answer = assistant.ask(f"Screen districts for heat and drought using {criteria}.")
    assert answer.kind == "error" and all(step["step"] != "execute" for step in answer.trace)


def test_joint_screen_reports_missing_state_selection_without_substitution(joint_bundle: Path) -> None:
    path = joint_bundle / "metrics" / SCREEN_DROUGHT_METRIC / "masters/admin/district/state=Beta.parquet"
    frame = pd.read_parquet(path).drop(columns=["spi3_months_lt_minus1__ssp245__2040-2060__mean"])
    frame.to_parquet(path)
    assistant = Assistant(ScriptedModel([]), joint_bundle, slugs=(SLUG,))
    state = assistant.ask("Which districts in Beta meet both heat and drought criteria?")
    assert state.kind == "error" and "2040-2060 mean" in state.text
    whole = assistant.ask("Screen districts across India for heat and drought using ≥100 heat days and ≥2 drought months.")
    assert whole.kind == "analysis" and whole.coverage["units_missing"] == 2
    assert all(row["Screen result"] == "Unevaluable" for row in whole.table["rows"] if row["state"] == "Beta")


def test_streamlit_joint_screen_confirmation_and_evidence(joint_bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = _streamlit_assistant(monkeypatch, Assistant(ScriptedModel([]), joint_bundle, slugs=(SLUG,)))
    app.chat_input(key="irt_assistant_input").set_value(
        "Which districts face both serious heat and drought concerns?",
    ).run()
    assert not app.exception and len(app.dataframe[0].value) == 5
    assert any(expander.label == "Full district evidence" for expander in app.expander)
    app.chat_input(key="irt_assistant_input").set_value("What if we use 1.75 months?").run()
    chat = app.session_state["irt_assistant_chat"]
    typed, latest = chat.turns[-1]
    assert latest.kind == "analysis", (typed, latest.text, chat.previous.summary())
    assert len(app.dataframe) == 2, list(app.exception)
    assert "Shortlist change" in app.dataframe[1].value.columns


def test_daily_rainfall_variability_is_available_through_ask_irt(bundle: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from dataclasses import asdict
    from india_resilience_tool.data.daily_climate import DAILY_COLUMNS, DailyProduct

    root = bundle / "daily_series"
    root.mkdir()
    dates = pd.date_range("1990-01-01", "1998-12-31")
    dates = dates[dates.year != 1994]
    path = root / "projection-ssp245-pr.parquet"
    rows = [("alpha|nagpur", "Alpha", "Nagpur", "", "CMIP6", "gregorian", date.year, date.month, date.day,
             float(date.year % 7), 1.0) for date in dates]
    pd.DataFrame(rows, columns=DAILY_COLUMNS).to_parquet(path, index=False)
    product = DailyProduct("projection", "Test climate model", "ssp245", "pr", "district", path.name, ["CMIP6"],
                           [*sorted(set(dates.year.tolist())), 2015], ["alpha|nagpur"], 2014)
    (root / "manifest.json").write_text(json.dumps({"schema_version": 1, "products": [asdict(product)]}))
    model = ScriptedModel([])
    assistant = Assistant(model, bundle, slugs=(SLUG,))
    question = "Compare simulated rainfall variability in Nagpur from 1990–1993 and 1995–1998."
    answer = assistant.ask(question)
    assert answer.kind == "analysis" and "standard deviation" in answer.text
    assert "historical model simulations" in answer.text and "historical model simulations" in answer.chart["title"]
    assert answer.table["source"] == answer.chart["source"] == "historical model simulations"
    assert answer.table["rows"][0]["earlier years"] == answer.table["rows"][0]["later years"] == 4
    assert [r["value"] for r in answer.chart["rows"] if r["year"] == 1994] == [None]
    assert answer.coverage["series_years_complete"] == 8 and not model.calls
    observed = assistant.ask(question.replace("simulated", "observed"))
    assert observed.kind == "unsupported" and observed.table is None and "observed climate record" in observed.text
    app = _streamlit_assistant(monkeypatch, assistant)
    app.chat_input(key="irt_assistant_input").set_value(question).run()
    assert not app.exception and len(app.dataframe) == 1
    assert app.get("arrow_vega_lite_chart")
