"""Assistant prototype loop and plan validation on a synthetic bundle (CHG-0860).

No network and no model: a ScriptedModel replays fixed replies.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from india_resilience_tool.assistant.llm import ScriptedModel
from india_resilience_tool.assistant.loop import Assistant

SLUG = "txge35_extreme_heat_days"
PREFIX = "days_tx_ge_35C"
OUTDOOR = "wbgt_outdoor_route_b_days_ge_30"
OUTDOOR_PREFIX = "wbgt_outdoor_route_b_days_ge_30_days"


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
    assert any(n.startswith("Defaults used") and "scenario" in n for n in answer.notes)
    assert any("not observed records" in n for n in answer.notes)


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
    bad = _plan(operation="rank", metric=SLUG, places=["Alpha"], period="2060-2080")
    model = ScriptedModel([bad, bad, bad])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Late century?")
    assert answer.kind == "error"
    assert "2060-2080" in answer.text


def test_numbers_not_in_the_result_are_flagged(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           "Akola will see 123.4 days.", "Akola will see 123.4 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha?")
    assert answer.unverified_numbers == ["123.4"]
    assert answer.notes[0].startswith("Check:")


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


def test_clarify_without_question_but_with_operation_runs_as_analysis(bundle: Path) -> None:
    model = ScriptedModel([{"kind": "clarify", "operation": "rank", "metric": SLUG, "places": ["Alpha"],
                            "scenario": None, "period": None, "limit": 1, "assumptions": []},
                           "Akola has 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha?")
    assert answer.kind == "analysis"
    assert len([t for t in answer.trace if t["step"] == "resolve"]) == 1


def test_place_given_as_district_comma_state_resolves(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="compare_places", metric=SLUG, places=["Akola, Beta", "Kota, Beta"]),
                           "Akola has 80.0 days and Kota 90.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Compare Akola and Kota in Beta")
    assert [r["state"] for r in answer.table["rows"]] == ["Beta", "Beta"]


def test_json_echo_instead_of_prose_is_retried(bundle: Path) -> None:
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1),
                           '{"rows": [100.0]}', "Akola has 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha?")
    assert answer.text == "Akola has 100.0 days."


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
    assert answer.text == "Wardha first reaches 100 days in 2050."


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
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Why does Nagpur have a higher heat risk than Wardha?")
    assert answer.notes[0].startswith("Check: the text below still uses wording")
    explain = [t for t in answer.trace if t["step"] == "explain"]
    assert len(explain) == 2


def test_risk_question_without_period_says_which_period_was_used(bundle: Path) -> None:
    # CHG-0871: an unspecified "highest risk" question is not silently answered for mid-century.
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1), "Akola has 100.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Highest heat risk in Alpha?")
    assert "No time period was given, so this uses the future period 2040-2060" in answer.text
    given = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1, period="2040-2060"),
                           "Akola has 100.0 days."])
    assert "No time period" not in Assistant(given, bundle, slugs=(SLUG,)).ask("Highest heat risk in Alpha?").text


def test_historical_reference_climate_can_be_ranked_but_not_profiled(bundle: Path) -> None:
    # CHG-0871: scenario 'historical' fills the 1990-2010 period and is limited to rank/compare_places.
    model = ScriptedModel([_plan(operation="rank", metric=SLUG, places=["Alpha"], limit=1, scenario="historical"),
                           "Akola has 70.0 days."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Hottest in Alpha today?")
    assert answer.plan.period == "1990-2010" and answer.table["rows"][0]["value"] == 70.0
    bad = _plan(operation="compare", metric=SLUG, places=["Nagpur"], scenario="historical")
    rejected = Assistant(ScriptedModel([bad, bad, bad]), bundle, slugs=(SLUG,)).ask("Nagpur change?")
    assert rejected.kind == "error" and "only for rank or compare_places" in rejected.text


def test_clarification_shows_metric_labels_not_ids(bundle: Path) -> None:
    # R09 regression (CHG-0866).
    model = ScriptedModel([{"kind": "clarify", "operation": None, "metric": None, "places": [], "scenario": None,
                            "period": None, "assumptions": [],
                            "clarify_question": f"Which district and metric from ['{SLUG}']?",
                            "clarify_options": [SLUG]}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Do the models agree about which places get worse?")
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


def test_non_heat_decline_names_the_missing_hazard_data(bundle: Path) -> None:
    # R07/R08 (CHG-0867).
    model = ScriptedModel([{"kind": "unsupported", "operation": None, "metric": None, "places": [],
                            "scenario": None, "period": None, "assumptions": [],
                            "unsupported_reason": "no rainfall or drought data"}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("Which districts face both heat and drought?")
    assert "a drought measure" in answer.text and "rainfall data" not in answer.text


def test_advice_decline_attaches_the_district_heat_profile(bundle: Path) -> None:
    # R10 regression (CHG-0868, option A): decline the advice, supply the hazard data.
    model = ScriptedModel([{"kind": "unsupported", "operation": None, "metric": None, "places": ["Nagpur"],
                            "scenario": None, "period": None, "assumptions": [],
                            "unsupported_reason": "policy advice is out of scope"}])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask(
        "What should the district administration do to reduce heat deaths in Nagpur?")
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


def test_profile_is_framed_heat_only_and_concern_wording_is_retried(bundle: Path) -> None:
    # R01 regression (CHG-0869).
    model = ScriptedModel([_plan(operation="profile", places=["Nagpur"]),
                           "Nagpur's main climate concerns: extreme heat days rise from 50.0 to 80.0.",
                           "Extreme heat days rise from 50.0 to 80.0."])
    answer = Assistant(model, bundle, slugs=(SLUG,)).ask("What are the main climate concerns for Nagpur?")
    assert answer.text.startswith("Heat indicators only")
    assert answer.text.endswith("Extreme heat days rise from 50.0 to 80.0.")


def test_will_appear_is_flagged_only_for_a_near_zero_baseline() -> None:
    from india_resilience_tool.assistant.plan import ResolvedPlan
    plan = ResolvedPlan(kind="analysis", operation="profile")
    assert Assistant._wording_problems("Such days will appear by 2050.", plan, near_zero_baseline=True)
    assert not Assistant._wording_problems("Such days will appear by 2050.", plan, near_zero_baseline=False)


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
