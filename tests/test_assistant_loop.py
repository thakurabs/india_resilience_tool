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


def _write_bundle(root: Path) -> Path:
    folder = root / "metrics" / SLUG
    states = {"Alpha": ["Nagpur", "Wardha", "Akola"], "Beta": ["Akola", "Kota"]}
    for state, districts in states.items():
        rows = []
        for i, district in enumerate(districts):
            row = {"state": state, "district": district, "district_key": f"{state.lower()}|{district.lower()}"}
            for scenario, period, base in [("historical", "1990-2010", 50), ("ssp245", "2040-2060", 80),
                                           ("ssp585", "2040-2060", 95)]:
                for stat in ("mean", "median"):
                    row[f"{PREFIX}__{scenario}__{period}__{stat}"] = float(base + 10 * i)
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
    return root


@pytest.fixture()
def bundle(tmp_path: Path) -> Path:
    return _write_bundle(tmp_path)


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
