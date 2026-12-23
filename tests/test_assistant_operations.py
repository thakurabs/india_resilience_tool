"""Tier 1 tests for the assistant prototype's analytical operations (CHG-0860)."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from india_resilience_tool.assistant import operations as ops
from india_resilience_tool.assistant.data import Place


def _districts(values: list[float]) -> pd.DataFrame:
    return pd.DataFrame({"state": "S", "district": [f"D{i}" for i in range(len(values))], "col": values})


def test_rank_orders_worst_first_and_includes_ties_at_cutoff() -> None:
    frame = _districts([10.0, 30.0, 20.0, 20.04, 5.0])
    result = ops.rank(frame, "col", limit=2, higher_is_worse=True, label="x", units="days", scope_label="s")
    assert [r["district"] for r in result.rows] == ["D1", "D2", "D3"]
    assert [r["rank"] for r in result.rows] == [1, 2, 2]
    assert result.notes and "tie" in result.notes[0]


def test_rank_lower_is_worse_reverses_direction() -> None:
    frame = _districts([10.0, 30.0, 20.0])
    result = ops.rank(frame, "col", limit=1, higher_is_worse=False, label="x", units="days", scope_label="s")
    assert [r["district"] for r in result.rows] == ["D0"]


def test_rank_excludes_missing_values_and_reports_them() -> None:
    frame = _districts([np.nan, 3.0, np.inf, 1.0])
    result = ops.rank(frame, "col", limit=5, higher_is_worse=True, label="x", units="days", scope_label="s")
    assert [r["district"] for r in result.rows] == ["D1", "D3"]
    assert result.coverage["units_missing"] == 2
    assert result.facts["returned"] == 2


def test_rank_display_values_are_not_float32_artifacts() -> None:
    frame = _districts([158.1]).astype({"col": "float32"})
    result = ops.rank(frame, "col", limit=1, higher_is_worse=True, label="x", units="days", scope_label="s")
    assert result.rows[0]["value"] == 158.1


def test_shortlist_stability_uses_period_levels_and_excludes_incomplete_places() -> None:
    # B ties with A in model one at display precision. C takes first place in model two.
    values = {"A": (10, 8), "B": (9.99, 7), "C": (4, 12), "D": (99, np.nan)}
    annual = pd.DataFrame([
        {"block_key": key, "model": model, "year": year, "scenario": "ssp245", "value": value}
        for key, pair in values.items() for model, value in zip(("one", "two"), pair)
        for year in (2040, 2041)
    ])
    stability = ops.shortlist_stability(
        annual, candidates=pd.Index(values), selected=["A", "D"], level="block", scenario="ssp245",
        period="2040-2041", limit=1, highest_first=True,
    )
    assert stability == {"models": 2, "units_comparable": 3, "units_ranked": 4, "variable_membership": 3,
                         "shortlisted_comparable": 1, "shortlisted_in_every_model": 0,
                         "selected_model_counts": {"A": 1}}


def test_spatial_agreement_requires_common_complete_years_and_preserves_ties() -> None:
    places = [Place("State", district, district) for district in ("A", "B", "C", "D", "E")]
    changes = {"A": (10, 20), "B": (10.04, 5), "C": (2, 19), "D": (100, np.nan), "E": (np.inf, 15)}
    years = [(1990, "historical"), (1991, "historical"), (2040, "ssp245"), (2041, "ssp245")]
    annual = pd.DataFrame(
        [{"district_key": district, "model": model, "scenario": scenario, "year": year,
          "value": 100 if scenario == "historical" else 100 + change}
         for district, pair in changes.items() for model, change in zip(("one", "two"), pair)
         for year, scenario in years if (district, model, year) != ("E", "two", 2041)]
    )
    result = ops.spatial_agreement(annual, places, scenario="ssp245", period="2040-2041",
                                   baseline_period="1990-1991", limit=1, metric_label="Days",
                                   units="days/year", higher_is_worse=True, scope="State")
    assert result.coverage == {"units_total": 5, "units_comparable": 3, "models_published": 2, "models_used": 2}
    assert result.rows == [{"district": "A", "state": "State", "models in shortlist": 2,
                            "share of models (%)": 100.0, "median change (days/year)": 15.0,
                            "lowest change (days/year)": 10.0, "highest change (days/year)": 20.0}]
    assert result.facts == {"ever_selected": 2, "always_selected": 1}


@pytest.mark.parametrize("models", [[], ["only"]])
def test_spatial_agreement_reports_when_there_are_too_few_models(models: list[str]) -> None:
    places = [Place("State", district, district) for district in ("A", "B")]
    annual = pd.DataFrame(
        [(place.key, model, scenario, year, value) for place in places for model in models
         for scenario, year, value in (("historical", 1990, 5), ("ssp245", 2040, 6))],
        columns=["district_key", "model", "scenario", "year", "value"],
    )
    result = ops.spatial_agreement(annual, places, scenario="ssp245", period="2040-2040",
                                   baseline_period="1990-1990", limit=1, metric_label="Days",
                                   units="days/year", higher_is_worse=True, scope="State")
    assert result.facts["status"] == "insufficient"
    assert result.coverage["models_used"] == len(models) and not result.rows


def _district_frame(values: list[float], column: str = "col") -> pd.DataFrame:
    return pd.DataFrame({"district_key": [f"a|{i}" for i in range(len(values))], "state": "Alpha",
                         "district": [f"D{i}" for i in range(len(values))], column: values})


def test_screen_requires_every_stated_cutoff_and_reports_unevaluable_districts() -> None:
    heat = _district_frame([120.0, 120.0, 80.0, float("nan")])
    dry = _district_frame([3.0, 1.0, 3.0, 3.0])
    result = ops.screen_metrics([(heat, "col", "Heat", ops.Condition("≥", 100)),
                                 (dry, "col", "Dry", ops.Condition(">", 2))])
    met = {row["district"]: row["Criteria met"] for row in result.rows}
    assert met == {"D0": "2 of 2", "D1": "1 of 2", "D2": "1 of 2", "D3": "Unevaluable"}
    assert result.coverage == {"units_total": 4, "units_evaluated": 3, "units_missing": 1, "units_qualifying": 1}
    assert result.facts["qualifying"] == ["D0 (Alpha)"]


def test_screen_applies_the_comparator_to_stored_values_at_the_boundary() -> None:
    heat = _district_frame([100.0, 99.999])
    dry = _district_frame([2.0, 2.0])
    inclusive = ops.screen_metrics([(heat, "col", "Heat", ops.Condition("≥", 100)),
                                    (dry, "col", "Dry", ops.Condition("≥", 2))])
    strict = ops.screen_metrics([(heat, "col", "Heat", ops.Condition(">", 100)),
                                 (dry, "col", "Dry", ops.Condition("≥", 2))])
    assert inclusive.facts["qualifying"] == ["D0 (Alpha)"] and strict.facts["qualifying"] == []


@pytest.mark.parametrize("values", [[], [float("nan")]])
def test_screen_handles_empty_and_all_missing_inputs(values: list[float]) -> None:
    frame = _district_frame(values)
    result = ops.screen_metrics([(frame, "col", "Heat", ops.Condition("≥", 1)),
                                 (frame, "col", "Dry", ops.Condition("≥", 1))])
    assert result.coverage["units_qualifying"] == 0 and result.facts["qualifying"] == []


def test_screen_needs_two_criteria_and_a_known_comparator() -> None:
    frame = _district_frame([1.0])
    with pytest.raises(ValueError):
        ops.screen_metrics([(frame, "col", "Heat", ops.Condition("≥", 1))])
    with pytest.raises(ValueError):
        ops.Condition("=", 1)


def test_headline_profile_keeps_gaps_blank_and_marks_snapshots() -> None:
    class Entry:
        def __init__(self, slug: str, snapshot: bool = False) -> None:
            self.slug, self.label, self.units, self.is_snapshot = slug, slug.title(), "days", snapshot
            self.name = self.label

        def column(self, scenario: str, period: str, statistic: str) -> str:
            return f"{self.slug}__{scenario}__{period}__{statistic}"

    heat, flood, rain, sea = Entry("heat"), Entry("flood", snapshot=True), Entry("rain"), Entry("sea")
    rows = {"heat": pd.Series({"heat__historical__1990-2010__mean": 10.0, "heat__ssp245__2040-2060__mean": 15.0}),
            "flood": pd.Series({"flood__snapshot__Current__mean": 30.0}),
            "rain": None,
            "sea": pd.Series({"sea__ssp245__2040-2060__mean": 200.0})}
    result = ops.headline_profile(rows, [("Heat", heat), ("Flood", flood), ("Rain", rain), ("Sea", sea)],
                                  scenario="ssp245", period="2040-2060", statistic="mean",
                                  baseline=("historical", "1990-2010"), place_label="X")
    by_hazard = {row["hazard"]: row for row in result.rows}
    assert by_hazard["Heat"]["change"] == 5.0
    assert by_hazard["Flood"]["note"] == "present-day snapshot" and by_hazard["Flood"]["change"] is None
    assert by_hazard["Sea"]["reference"] is None and by_hazard["Sea"]["note"] == "no reference-period value"
    assert "Rain" not in by_hazard and "Rain (Rain)" in result.notes[0]
    assert result.facts["rising"] == ["Heat"]


def test_profile_attaches_row_notes_and_explains_expected_blanks() -> None:
    # CHG-1039 (user-approved wording 2026-11-29): drought caveat under its row; sea level inland is "not coastal".
    class Entry:
        def __init__(self, slug: str) -> None:
            self.slug, self.label, self.units, self.is_snapshot = slug, slug.title(), "days", False
            self.name = self.label

        def column(self, scenario: str, period: str, statistic: str) -> str:
            return f"{self.slug}__{scenario}__{period}__{statistic}"

    dry, sea = Entry("dry"), Entry("sea")
    rows = {"dry": pd.Series({"dry__historical__1990-2010__median": 99.1, "dry__ssp245__2040-2060__median": 98.4}),
            "sea": None}
    result = ops.headline_profile(rows, [("Drought", dry), ("Sea level", sea)], scenario="ssp245",
                                  period="2040-2060", statistic="median", baseline=("historical", "1990-2010"),
                                  place_label="X", row_notes={"dry": "caveat text"},
                                  blank_notes={"sea": "not coastal (published for coastal districts only)"})
    assert "Drought: caveat text" in result.notes
    assert "Sea level: not coastal (published for coastal districts only)." in result.notes
    assert not any(note.startswith("No published value") for note in result.notes)


def test_filtered_rank_counts_incomplete_districts_and_keeps_cutoff_ties() -> None:
    score = _districts([200, 100, 100.04, np.inf, 250, 125])
    score["district_key"] = ["a", "b", "c", "d", "e", "g"]
    nights = pd.DataFrame({"district_key": ["b", "f", "d", "a", "c", "g"],
                           "nights": [91, 120, 120, 90, 130, np.nan]})
    ranked = ops.rank_with_filter(score, "col", nights, "nights", limit=1, higher_is_worse=True,
                                    label="Daytime heat", units="days", scope_label="districts in S",
                                    filter_label="Tropical nights", comparator=">", threshold=90)
    assert [r["district"] for r in ranked.rows] == ["D1", "D2"]
    assert [r["rank"] for r in ranked.rows] == [1, 1]
    assert [r["Tropical nights (nights/year)"] for r in ranked.rows] == [91, 130]
    assert ranked.coverage == {"units_total": 7, "units_with_both": 3, "units_missing": 4, "units_qualifying": 2}
    assert "tie" in ranked.notes[0]


@pytest.mark.parametrize(("values", "evaluable", "qualifying"), [
    ([], 0, 0),
    ([np.nan], 0, 0),
    ([90.0], 1, 0),
    ([100.0], 1, 1),
])
def test_filtered_rank_handles_empty_and_single_district_inputs(
    values: list[float], evaluable: int, qualifying: int,
) -> None:
    score = _districts([200] * len(values))
    score["district_key"] = list(range(len(values)))
    nights = pd.DataFrame({"district_key": score["district_key"], "nights": values})
    ranked = ops.rank_with_filter(score, "col", nights, "nights", limit=5, higher_is_worse=True,
                                    label="Daytime heat", units="days", scope_label="districts in S",
                                    filter_label="Tropical nights", comparator=">", threshold=90)
    assert len(ranked.rows) == qualifying
    assert ranked.coverage["units_with_both"] == evaluable
    assert ranked.coverage["units_qualifying"] == qualifying


@pytest.mark.parametrize(("units", "expected_pct"), [
    ("days", 50.0), ("events", 50.0), ("months", 50.0), ("mm", 50.0),  # counts and rainfall amounts (CHG-1040)
    ("°C", None), ("%", None), ("ratio", None), ("m", None),
])
def test_compare_reports_relative_change_only_for_counts_and_amounts(units: str, expected_pct: float | None) -> None:
    row = pd.Series({"a": 20.0, "b": 30.0})
    result = ops.compare(row, "a", "b", label_a="A", label_b="B", units=units, place_label="P", metric_label="m")
    assert result.rows[0]["change"] == 10.0
    assert result.rows[0]["change (%)"] == expected_pct


def test_compare_skips_relative_change_for_near_zero_reference() -> None:
    row = pd.Series({"a": 0.2, "b": 3.0})
    result = ops.compare(row, "a", "b", label_a="A", label_b="B", units="days", place_label="P", metric_label="m")
    assert result.rows[0]["change (%)"] is None
    assert any("below 1 day" in note for note in result.notes)


def _yearly(model: str | None, values_by_year: dict[int, float], scenario_split: int = 2014) -> pd.DataFrame:
    rows = []
    for year, value in values_by_year.items():
        scenario = "historical" if year <= scenario_split else "ssp245"
        row = {"year": year, "scenario": scenario, "district_key": "s|d"}
        if model is None:
            row.update({"mean": value, "median": value})
        else:
            row.update({"model": model, "value": value})
        rows.append(row)
    return pd.DataFrame(rows)


def _ramp(step_year: int) -> dict[int, float]:
    return {y: (0.0 if y < step_year else 100.0) for y in range(1951, 2101)}


def test_threshold_crossing_dates_each_model_on_a_centred_twenty_year_window() -> None:
    # CHG-1047: a step to 100 in 2040 makes the centred window (y-10 .. y+9) average 50 first at y = 2040
    # (2030-2049 holds ten zeros and ten hundreds). The year is the window's middle, not its end.
    models = pd.concat([_yearly("A", _ramp(2040)), _yearly("B", _ramp(2060)), _yearly("C", _ramp(2050)),
                        _yearly("D", {y: 0.0 for y in range(1951, 2101)})])
    result = ops.threshold_crossing(models, scenario="ssp245", threshold=50.0, units="days",
                                    metric_label="m", place_label="p")
    facts = result.facts
    assert facts["models_total"] == 4 and facts["models_crossing"] == 3
    assert facts["crossing_year_median"] == 2050 and facts["median_window"] == "2040-2059"
    assert (facts["crossing_year_p10"], facts["crossing_year_p90"]) == (2042, 2058)
    assert facts["last_datable_year"] == 2091  # last complete centred window 2081-2100
    assert "3 of 4 models" in facts["key_finding"]
    assert any("1 of 4 models do not reach it" in note for note in result.notes)


def test_threshold_crossing_reports_no_single_year_headline() -> None:
    spike = {y: 0.0 for y in range(1951, 2101)}
    spike[2030] = 1000.0  # one extreme year: centred mean 50 at windows containing 2030
    result = ops.threshold_crossing(_yearly("A", spike), scenario="ssp245", threshold=60.0, units="days",
                                    metric_label="m", place_label="p")
    assert result.facts["models_crossing"] == 0
    assert "first_single_year" not in result.facts


def test_threshold_crossing_flags_fewer_than_ten_models_as_indicative() -> None:
    nine = pd.concat([_yearly(f"M{i}", _ramp(2040)) for i in range(9)])
    ten = pd.concat([_yearly(f"M{i}", _ramp(2040)) for i in range(10)])
    kwargs = dict(scenario="ssp245", threshold=50.0, units="days", metric_label="m", place_label="p")
    assert any("indicative" in n for n in ops.threshold_crossing(nine, **kwargs).notes)
    assert not any("indicative" in n for n in ops.threshold_crossing(ten, **kwargs).notes)


def test_threshold_crossing_flags_premise_already_met_in_historical_runs() -> None:
    values = {y: 80.0 for y in range(1951, 2101)}
    result = ops.threshold_crossing(_yearly("A", values), scenario="ssp245", threshold=50.0, units="days",
                                    metric_label="m", place_label="p")
    assert any(note.startswith("Premise check") for note in result.notes)


def test_threshold_crossing_reports_never_reached() -> None:
    values = {y: 10.0 for y in range(1951, 2101)}
    result = ops.threshold_crossing(_yearly("A", values), scenario="ssp245", threshold=50.0, units="days",
                                    metric_label="m", place_label="p")
    assert result.facts["crossing_year_median"] is None
    assert result.facts["key_finding"].startswith("None of 1 models reach")


def test_model_agreement_counts_signs_against_the_median_and_names_dissenters() -> None:
    frames = []
    for name, future in [("A", 20.0), ("B", 30.0), ("C", 15.0), ("D", 5.0), ("E", -10.0)]:
        values = {y: 10.0 for y in range(1990, 2011)}
        values.update({y: future for y in range(2040, 2061)})
        frame = _yearly(name, values)
        frame.loc[frame["year"] >= 2040, "scenario"] = "ssp245"
        frames.append(frame)
    result = ops.model_agreement(pd.concat(frames), scenario="ssp245", period="2040-2060",
                                 baseline_period="1990-2010", units="days", metric_label="m", place_label="p")
    assert result.facts["models_total"] == 5
    assert result.facts["models_increase"] == 3 and result.facts["models_decrease"] == 2
    assert result.facts["median_change"] == 5.0
    assert result.facts["agreement_share_pct"] == 60.0
    assert any("D (-5)" in note and "E (-20)" in note for note in result.notes)


def test_rank_rejects_non_positive_limit() -> None:
    with pytest.raises(ValueError):
        ops.rank(_districts([1.0]), "col", limit=0, higher_is_worse=True, label="x", units="d", scope_label="s")


def test_compare_places_keeps_requested_order_and_differences() -> None:
    frame = pd.DataFrame({"state": "S", "district": ["A", "B", "C"], "district_key": ["s|a", "s|b", "s|c"],
                          "col": [93.0, 85.2, 70.0]})
    result = ops.compare_places(frame, "col", ["s|b", "s|a"], units="days", metric_label="m", selection_label="x")
    assert [r["district"] for r in result.rows] == ["B", "A"]
    assert result.rows[1]["difference_from_first"] == 7.8


def test_numbers_inside_names_count_as_quotable() -> None:
    result = ops.OperationResult("rank", "t", ["district"], [{"district": "24 Paraganas North"}], "m")
    assert 24.0 in result.numbers()


def _place_frame(values: dict[str, float]) -> pd.DataFrame:
    return pd.DataFrame({"state": "S", "district": list(values), "district_key": [f"s|{d.lower()}" for d in values],
                         "col": list(values.values())})


def test_compare_places_key_finding_names_the_higher_place_on_this_metric_only() -> None:
    # R05 regression (CHG-0865): the finding states which place is higher on the metric, scoped to it.
    frame = _place_frame({"Nagpur": 135.3, "Wardha": 143.5})
    result = ops.compare_places(frame, "col", ["s|nagpur", "s|wardha"], units="days", metric_label="TX>=35",
                                selection_label="ssp245 2040-2060")
    finding = result.facts["key_finding"]
    assert finding.startswith("On TX>=35 (ssp245 2040-2060), Wardha is higher than Nagpur (143.5 vs 135.3 days)")
    assert "this metric only" in finding


def test_compare_places_key_finding_reports_ties_and_skips_missing_values() -> None:
    frame = _place_frame({"A": 10.04, "B": 10.0, "C": np.nan})
    result = ops.compare_places(frame, "col", ["s|a", "s|b", "s|c"], units="days", metric_label="m",
                                selection_label="sel")
    assert "A and B are equal (10 days)" in result.facts["key_finding"]
    single = ops.compare_places(frame, "col", ["s|a", "s|c"], units="days", metric_label="m", selection_label="sel")
    assert "key_finding" not in single.facts


def test_a_published_exclusion_reason_explains_a_blank_profile_row() -> None:
    # CHG-1125: WBGT is blank on the coast (coverage gate); the profile says why instead of listing a gap.
    class Entry:
        def __init__(self, slug: str) -> None:
            self.slug, self.label, self.units, self.is_snapshot = slug, slug.title(), "days", False
            self.name = self.label

        def column(self, scenario: str, period: str, statistic: str) -> str:
            return f"{self.slug}__{scenario}__{period}__{statistic}"

    wbgt = Entry("wbgt")
    row = pd.Series({"exclusion_reason": "coverage_below_gate_reference_support_dominant"})
    result = ops.headline_profile({"wbgt": row}, [("Outdoor heat stress", wbgt)], scenario="ssp245",
                                  period="2040-2060", statistic="median",
                                  baseline=("historical", "1990-2010"), place_label="Chennai")
    assert not any("No published value" in note for note in result.notes)
    assert any(note.startswith("Outdoor heat stress: no value is published here") and "over the sea" in note
               for note in result.notes)


# ----- wave 3 C-06: block screens and filtered block rankings across a state (CHG-1153) ---------------------
def _blocks(values: list[float], column: str) -> "pd.DataFrame":
    import pandas as pd
    names = [f"B{i}" for i in range(len(values))]
    return pd.DataFrame({"block_key": [f"s|d|{n.lower()}" for n in names], "state": "S", "district": "D",
                         "block": names, column: values})


def test_a_block_screen_counts_blocks_meeting_every_condition_including_zero() -> None:
    from india_resilience_tool.assistant.operations import Condition, screen_metrics
    dry = _blocks([1.0, 2.5, 3.0, 2.1], "dry")
    hot = _blocks([90.0, 120.0, 80.0, 130.0], "hot")
    result = screen_metrics([(dry, "dry", "Drought months", Condition(">", 2.0)),
                             (hot, "hot", "Hot days", Condition(">", 100.0))], level="block")
    assert result.coverage["units_qualifying"] == 2 and "block" in result.columns
    assert {r["block"] for r in result.rows if r["Criteria met"] == "2 of 2"} == {"B1", "B3"}
    none = screen_metrics([(dry, "dry", "Drought months", Condition(">", 9.0)),
                           (hot, "hot", "Hot days", Condition(">", 100.0))], level="block")
    assert none.coverage["units_qualifying"] == 0 and none.facts["qualifying"] == []


def test_a_filtered_block_ranking_uses_block_keys_and_the_filters_own_units() -> None:
    from india_resilience_tool.assistant.operations import rank_with_filter
    frame = _blocks([5.0, 9.0, 7.0, 3.0], "rank_col")
    filt = _blocks([1.0, 3.0, 2.5, 4.0], "filter_col")
    result = rank_with_filter(frame, "rank_col", filt, "filter_col", limit=2, higher_is_worse=True, label="Dry spell",
                              units="days", scope_label="blocks in S", filter_label="Drought months",
                              comparator=">", threshold=2.0, level="block", filter_units="months/year")
    assert [r["block"] for r in result.rows] == ["B1", "B2"] and result.coverage["units_qualifying"] == 3
    assert "months/year" in result.columns[-1] and "nights" not in result.columns[-1]


def test_a_ranking_reports_the_places_tied_at_the_cut() -> None:
    from india_resilience_tool.assistant.operations import rank
    frame = _blocks([5.0, 4.0, 4.0, 1.0], "v")
    result = rank(frame, "v", limit=2, higher_is_worse=True, label="x", units="days", scope_label="s", level="block")
    assert sorted(result.facts["tied_at_cut"]) == ["B1", "B2"] and len(result.rows) == 3


def test_a_screen_is_repeated_model_by_model_for_its_stability() -> None:
    import pandas as pd
    from india_resilience_tool.assistant.operations import Condition, screen_model_membership
    dry = pd.DataFrame({"M1": [3.0, 2.5], "M2": [2.6, 1.0], "M3": [2.1, 2.2]}, index=["a", "b"])
    hot = pd.DataFrame({"M1": [120.0, 130.0], "M2": [110.0, 90.0], "M3": [80.0, 140.0]}, index=["a", "b"])
    result = screen_model_membership([(dry, Condition(">", 2.0)), (hot, Condition(">", 100.0))], ["a", "b"])
    assert result["models"] == 3 and result["selected_model_counts"] == {"a": 2, "b": 2}
    assert result["shortlisted_in_every_model"] == 0


def test_change_over_time_handles_a_blank_reference_and_missing_cells() -> None:
    # CHG-1215: a future-only measure (no reference) and a blank cell are named, never filled.
    from india_resilience_tool.assistant import operations as ops
    periods = ["2020-2040", "2040-2060", "2060-2080"]
    values = {("ssp245", "2020-2040"): 10.0, ("ssp245", "2040-2060"): None, ("ssp245", "2060-2080"): 14.04}
    result = ops.change_over_time(values, None, reference_period="1990-2010", periods=periods, scenarios=["ssp245"],
                                  units="mm", metric_label="Sea-level rise", place_label="Kochi",
                                  agreement={("ssp245", "2020-2040"): (20, 22)})
    rows = result.rows
    assert rows[0] == {"period": "1990-2010 (reference)", "SSP2-4.5": None, "change, SSP2-4.5": None,
                       "models showing an increase, SSP2-4.5": None}
    assert rows[1]["change, SSP2-4.5"] is None and rows[1]["models showing an increase, SSP2-4.5"] == "20 of 22"
    assert rows[2]["SSP2-4.5"] is None and rows[3]["SSP2-4.5"] == 14.0
    assert any("no change is computed" in n for n in result.notes)
    assert any("2040-2060 under SSP2-4.5" in n for n in result.notes)
    assert result.facts["key_finding"] == "Sea-level rise in Kochi by 2060-2080: 14 mm under SSP2-4.5 (intermediate emissions)."


def test_change_over_time_future_only_measure_names_its_own_reference() -> None:
    # CHG-1231 regression guard: r4b PD-06 sea level was framed against 1990-2010; its values are already the rise
    # from the 1995-2014 average, so no 1990-2010 row, change column or method wording.
    from india_resilience_tool.assistant import operations as ops
    from india_resilience_tool.assistant.catalogue import FUTURE_ONLY_NOTES
    note = FUTURE_ONLY_NOTES["relative_sea_level_change_mm"]
    periods = ["2020-2040", "2040-2060", "2060-2080"]
    values = {("ssp245", p): v for p, v in zip(periods, (100.0, 200.0, 340.0))}
    result = ops.change_over_time(values, None, reference_period="1990-2010", periods=periods, scenarios=["ssp245"],
                                  units="mm", metric_label="Sea-level rise", place_label="Kochi",
                                  agreement={("ssp245", "2020-2040"): (20, 22)}, future_only_note=note)
    assert [r["period"] for r in result.rows] == periods
    assert not any(c.startswith("change") for c in result.columns)
    assert "1990-2010" not in result.method and "1995" in result.method
    assert result.notes[0] == note and not any("no change is computed" in n for n in result.notes)


def test_profile_future_only_row_names_its_own_reference() -> None:
    # CHG-1231: the profile's sea-level row says what its value is a change from.
    from india_resilience_tool.assistant import operations as ops

    class Entry:
        slug, name, label, units, is_snapshot = "sea", "Sea", "Sea", "mm", False

        def column(self, scenario: str, period: str, statistic: str) -> str:
            return f"sea__{scenario}__{period}__{statistic}"

    result = ops.headline_profile({"sea": pd.Series({"sea__ssp245__2040-2060__mean": 200.0})}, [("Sea", Entry())],
                                  scenario="ssp245", period="2040-2060", statistic="mean",
                                  baseline=("historical", "1990-2010"), place_label="X",
                                  future_only_notes={"sea": "rise from the 1995-2014 average"})
    assert result.rows[0]["note"] == "rise from the 1995-2014 average" and result.rows[0]["change"] is None
