"""Daily-series coverage, calendars and calculations on small fixtures."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from india_resilience_tool.assistant.daily_climate import (
    DailyQuery, DailyRequestError, DailyRequest, _describe_crossing, _onset_context, build_daily_query, execute_daily_query,
)
from india_resilience_tool.assistant.data import Place
from india_resilience_tool.compute.daily_climate import DailyCondition, annual_statistics, area_weighted_daily
from india_resilience_tool.data.daily_climate import DAILY_COLUMNS, DailyClimateReader, DailyProduct


def test_area_average_reports_valid_fraction_of_full_polygon() -> None:
    mean, fraction = area_weighted_daily(np.array([[20., 40.], [np.nan, 40.], [np.inf, np.nan]]),
                                        np.array([1., 3.]), 5.)
    np.testing.assert_allclose(mean, [35., 40., np.nan], equal_nan=True)
    np.testing.assert_allclose(fraction, [.8, .6, 0.])


def _frame() -> pd.DataFrame:
    rows = []
    for model, value in (("A", 40.0), ("B", 41.0)):
        for year in range(2040, 2051):
            for month in (1, 3):
                for day in range(1, 31):
                    coverage = 0.5 if (model, year, month, day) == ("B", 2045, 1, 1) else 1.0
                    rows.append(("alpha|nagpur", "Alpha", "Nagpur", "", model, "360_day",
                                 year, month, day, value, coverage))
    return pd.DataFrame(rows, columns=DAILY_COLUMNS)


def test_counts_use_native_calendar_and_apply_threshold_before_model_summary() -> None:
    out = annual_statistics(_frame(), models=["A", "B"], start_year=2040, end_year=2040, months=(1,),
                            statistic="count", condition=DailyCondition(">", 40))
    assert out.value.tolist() == [0, 30]
    assert out.expected_days.tolist() == [30, 30]
    out = annual_statistics(_frame(), models=["A", "B"], start_year=2045, end_year=2045, months=(1,),
                            statistic="count", condition=DailyCondition(">=", 40))
    assert out.value.iloc[0] == 30 and np.isnan(out.value.iloc[1])
    assert out.valid_days.tolist() == [30, 29]


def test_spells_are_broken_by_unselected_months() -> None:
    out = annual_statistics(_frame(), models=["A"], start_year=2040, end_year=2041, months=(1, 3),
                            statistic="spell", condition=DailyCondition(">=", 40))
    assert out.value.tolist() == [30, 30]


@pytest.fixture()
def daily_bundle(tmp_path: Path) -> DailyClimateReader:
    path = tmp_path / "projection-ssp245-tasmax.parquet"
    _frame().to_parquet(path, index=False)
    entry = DailyProduct("projection", "Fixture", "ssp245", "tasmax", "district", path.name, ["A", "B"],
                         list(range(2040, 2051)), ["alpha|nagpur"])
    (tmp_path / "manifest.json").write_text(json.dumps({"schema_version": 1, "products": [asdict(entry)]}))
    return DailyClimateReader(tmp_path)


NAGPUR = Place("Alpha", "Nagpur", "alpha|nagpur")


def test_daily_request_retains_comparators_and_crossing_windows(daily_bundle: DailyClimateReader) -> None:
    request = DailyRequest("tasmax", scenario="ssp245", first_year=2040, last_year=2050, months=(1,),
                           statistic="count", operation="crossing", daily_comparator=">", daily_value=40,
                           annual_comparator="≥", annual_value=30)
    query, product = build_daily_query(request, daily_bundle, NAGPUR)
    result = execute_daily_query(daily_bundle, product, NAGPUR, query)
    assert query.daily_condition == DailyCondition(">", 40)
    assert query.crossing_condition == DailyCondition(">=", 30)
    # CHG-1047: 11 years cannot hold a 20-year window, so no onset is dated and the answer says why.
    assert [row["onset evidence"] for row in result.rows] == ["No complete window", "No complete window"]
    assert "needs at least 20 consecutive complete years" in result.facts["key_finding"]
    assert len(result.facts["annual_rows"]) == 22 and result.coverage["series_years_complete"] == 21


def test_crossing_distinguishes_bracketed_onset_from_record_edge_or_gap() -> None:
    # CHG-1047: centred 20-year windows (y-10 .. y+9) on 1980-2040; the step to 40 is in 2010.
    years = range(1980, 2041)
    rows = []
    for model, values in {
        "edge": [40] * 61, "bracketed": [20] * 30 + [40] * 31,
        "gap": [20] * 30 + [np.nan] + [40] * 30,
    }.items():
        rows.extend({"model": model, "year": year, "value": value} for year, value in zip(years, values))
    result, finding = _describe_crossing(pd.DataFrame(rows), DailyCondition(">", 30))
    evidence = result.set_index("model")["onset evidence"].to_dict()
    assert evidence == {"bracketed": "Bracketed by prior complete window",
                        "edge": "Already above in first complete window", "gap": "Data gap before first qualifying window"}
    assert "1 had a preceding complete window" in finding
    onset = result.set_index("model")["onset year (window middle)"].to_dict()
    assert onset["bracketed"] == 2011 and onset["edge"] == 1990 and onset["gap"] == 2021


def test_onset_context_uses_complete_matched_models_for_scenario_summaries() -> None:
    models = ["A", "B", "C"]
    years = list(range(1951, 1971)) + list(range(2041, 2061))
    first = pd.DataFrame([(model, year, count) for model, count in zip(models, [42, 52, 95])
                          for year in years], columns=["model", "year", "value"])
    second = first.assign(value=first.value + 10)
    second.loc[(second.model == "C") & (second.year == 2041), "value"] = np.nan
    primary = DailyProduct("projection", "models", "ssp245", "tasmax", "district", "primary.parquet",
                           models, years, ["alpha|nagpur"], 2014)
    secondary = DailyProduct("projection", "models", "ssp585", "tasmax", "district", "secondary.parquet",
                             models, years, ["alpha|nagpur"], 2014)
    query = DailyQuery("tasmax", "projection", "ssp245", 1951, 2060, (1,), "count", "crossing",
                      DailyCondition(">", 40), DailyCondition(">", 30))
    finding = _onset_context(first, query, primary, other_scenarios=[(secondary, second)])
    assert "historical simulation window (1951–1970)" in finding
    assert "median 52.0 days/year (model range 42.0–95.0, 3 of 3 models)" in finding
    assert "SSP2-4.5, the projected count is median 47.0 days/year" in finding
    assert "SSP5-8.5, the projected count is median 57.0 days/year" in finding
    assert "use the same 2 models" in finding


@pytest.mark.parametrize(("request_fields", "reason"), [
    ({"scenario": "ssp370"}, "SSP scenario"),
    ({"statistic": "count"}, "daily threshold"),
    ({"statistic": "mean", "daily_comparator": ">", "daily_value": 40}, "day count or spell"),
    ({"operation": "crossing", "statistic": "count", "daily_comparator": ">", "daily_value": 40}, "annual number"),
    ({"source": "observed"}, "no observed daily"),
    ({"first_year": 1900, "last_year": 1910}, "outside the pilot series"),
    ({"operation": "variability", "windows": ((2040, 2045),)}, "two ordered year ranges"),
    ({"variable": "tasmax", "statistic": "total"}, "mean temperature"),
])
def test_daily_request_checks_return_a_reason(daily_bundle: DailyClimateReader, request_fields: dict,
                                              reason: str) -> None:
    with pytest.raises(DailyRequestError, match=reason):
        build_daily_query(DailyRequest(**{"variable": "tasmax", **request_fields}), daily_bundle, NAGPUR)


def test_daily_request_defaults_to_the_projection_years_and_all_months(daily_bundle: DailyClimateReader) -> None:
    query, _ = build_daily_query(DailyRequest("tasmax", operation="trend"), daily_bundle, NAGPUR)
    assert (query.first_year, query.last_year, query.months) == (2040, 2050, tuple(range(1, 13)))
    assert query.operation == "trend" and query.source_kind == "projection"


def test_a_dry_spell_without_a_threshold_uses_the_1_mm_dry_day_convention(tmp_path: Path) -> None:
    # T36 "longest monsoon dry spell" was declined for lacking a threshold; the published CDD convention applies
    # and is disclosed (user ruling 2026-12-03). A temperature count still needs a stated threshold.
    path = tmp_path / "projection-ssp245-pr.parquet"
    _frame().to_parquet(path, index=False)
    entry = DailyProduct("projection", "Fixture", "ssp245", "pr", "district", path.name, ["A", "B"],
                         list(range(2040, 2051)), ["alpha|nagpur"])
    (tmp_path / "manifest.json").write_text(json.dumps({"schema_version": 1, "products": [asdict(entry)]}))
    query, _ = build_daily_query(DailyRequest("pr", statistic="spell", months=(6, 7, 8, 9)),
                                 DailyClimateReader(tmp_path), NAGPUR)
    assert query.dry_day_convention
    assert (query.daily_condition.comparator, query.daily_condition.threshold) == ("<", 1.0)
