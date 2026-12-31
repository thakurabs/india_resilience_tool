"""Wave 3 hazard fingerprint (C-08) and all-hazard comparison (C-09) on synthetic data (CHG-1153).

Guards the R-3 rules: fixed 1990-2010 quintile bands plus a beyond-range band above the 99th
percentile, values only for flood extent, the two-thirds model-agreement mark, sentences for one
place and no combined rank.
"""

from __future__ import annotations

import pandas as pd
import pytest

from india_resilience_tool.assistant.fingerprint import (BandEdges, Cell, FingerprintBuilder, agreement_share,
                                                          band_edges, comparison_lines, single_place_sentences)
from india_resilience_tool.assistant.llm import ScriptedModel
from india_resilience_tool.assistant.loop import Assistant
from test_assistant_loop import FLOOD, METRICS, SLUG, bundle  # noqa: F401 - fixture reuse


def test_band_edges_are_fixed_1990_2010_quintiles_with_a_beyond_range_band() -> None:
    edges = band_edges(pd.Series(range(1, 101), dtype=float))
    assert edges.quintiles == pytest.approx((20.8, 40.6, 60.4, 80.2))
    assert [edges.band(v) for v in (1, 30, 50, 70, 90, 99.5, 120)] == [1, 2, 3, 4, 5, 6, 6]
    assert edges.band(None) is None and edges.band(float("nan")) is None


def test_too_few_places_give_no_edges() -> None:
    assert band_edges(pd.Series([1.0, 2.0, None, 3.0])) is None


def test_agreement_share_counts_models_in_the_medians_band() -> None:
    edges = BandEdges((10.0, 20.0, 30.0, 40.0), 50.0, 100)
    assert agreement_share([35, 36, 39, 15], edges, 4) == pytest.approx(0.75)
    marked = Cell("Heat", SLUG, 35, 30, "days", True, band=4, agreement=agreement_share([35, 15, 25], edges, 4))
    assert marked.marked and "models disagree" in marked.text()
    assert agreement_share([], edges, 4) is None


def test_fingerprint_bands_values_and_leaves_flood_extent_off_the_scale(bundle) -> None:  # noqa: F811
    assistant = Assistant(ScriptedModel([]), bundle, slugs=(*METRICS, FLOOD), warm_up=False, read_clarity=False)
    places = [p for p in assistant.places if p.district in ("Nagpur", "Kota")]
    table = FingerprintBuilder(assistant.reader, assistant.catalogue).build(places, scenario="ssp245",
                                                                            period="2040-2060")
    heat = table.cells[(places[0].key, SLUG)]
    assert heat.banded and heat.band is not None and heat.value is not None
    flood = table.cells[(places[0].key, FLOOD)]
    assert not flood.banded and flood.band is None and "fifth" not in flood.text()
    assert any("never added" in note for note in table.notes)


def test_one_place_gets_sentences_and_several_get_no_combined_rank(bundle) -> None:  # noqa: F811
    assistant = Assistant(ScriptedModel([]), bundle, slugs=(*METRICS, FLOOD), warm_up=False, read_clarity=False)
    builder = FingerprintBuilder(assistant.reader, assistant.catalogue)
    one = builder.build([p for p in assistant.places if p.district == "Wardha"], scenario="ssp245", period="2040-2060")
    lines = single_place_sentences(one)
    assert lines[0].startswith("Heat:") and "1990-2010" in lines[0]
    two = builder.build([p for p in assistant.places if p.district in ("Nagpur", "Kota")], scenario="ssp245",
                        period="2040-2060")
    text = " ".join(comparison_lines(two, builder.order_agreement(two)))
    assert "highest in" in text and "overall" not in text.lower() and "rank" not in text.lower()


def test_places_compared_with_no_hazard_named_get_the_fingerprint_without_a_metric_step(bundle) -> None:  # noqa: F811
    model = ScriptedModel([{"task": "compare_places", "places": ["Nagpur", "Kota"], "families": []}])
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False, read_clarity=False)
    answer = assistant.ask("Nagpur or Kota: which is safer from climate?")
    assert answer.kind == "analysis" and answer.plan.all_hazards
    assert [m.slug for m in answer.plan.metrics] == [SLUG, "pr_consecutive_dry_days_lt1mm", FLOOD]  # in this bundle
    assert not any(step["step"] == "metrics" for step in answer.trace) and not model.replies
    assert answer.table["columns"][0] == "place" and "Heat" in answer.table["columns"]
    assert "never added together" in answer.text and "cannot tell" in answer.text


def test_places_compared_on_one_hazard_still_choose_a_metric(bundle) -> None:  # noqa: F811
    model = ScriptedModel([{"task": "compare_places", "places": ["Nagpur", "Kota"], "families": ["daytime heat"]},
                           {"kind": "choose", "metrics": [SLUG], "reason": "Heat days."}, "Nagpur has more."])
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False, read_clarity=False)
    answer = assistant.ask("Compare extreme heat days in Nagpur and Kota.")
    assert not answer.plan.all_hazards and answer.plan.metrics[0].slug == SLUG


def test_direction_words_are_neutral_and_count_aware() -> None:
    # User decision 2026-12-13: falling cold nights read "fewer than in 1990-2010", never "better".
    from india_resilience_tool.assistant.fingerprint import direction_words
    assert direction_words(2.0, 5.0, "nights") == "fewer than"
    assert direction_words(12.0, 5.0, "days/year") == "more than"
    assert direction_words(160.0, 150.0, "mm") == "higher than"
    assert direction_words(1.04, 0.96, "°C") == "the same as"  # equal at the one decimal shown


# ----- follow-ups to a fingerprint and the five-place limit (CHG-1185) --------------------------------
def test_a_follow_up_narrowing_a_fingerprint_keeps_it_with_only_that_hazard(bundle) -> None:  # noqa: F811
    # Wave 3 exit 2026-12-20: "just the heat side" after an all-hazard comparison fell back to a plain comparison
    # with a model-chosen measure (W3-03 class). The fingerprint stays, narrowed to the named hazard group.
    model = ScriptedModel([{"task": "compare_places", "places": ["Nagpur", "Kota"], "families": []},
                           {"task": "compare_places", "places": ["Nagpur", "Kota"], "families": ["daytime heat"],
                            "follow_up_changes": ["hazard"]}])
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False, read_clarity=False)
    first = assistant.ask("Nagpur or Kota: which is safer from climate?")
    second = assistant.ask("Just the heat side please.", previous=first.remember_plan(None))
    assert second.plan.all_hazards and second.plan.fingerprint_groups == ["heat"]
    assert [m.slug for m in second.plan.metrics] == [SLUG]
    assert second.table["columns"] == ["place", "Heat"]
    assert not any(step["step"] == "metrics" for step in second.trace) and not model.replies


def test_fingerprint_columns_narrow_by_group_and_add_on_request_heat_columns() -> None:
    from india_resilience_tool.assistant.fingerprint import COLUMNS, ON_REQUEST, select_columns
    catalogue = {slug: None for _, slug, _ in (*COLUMNS, *ON_REQUEST.values())}
    heat = select_columns(catalogue, ("daytime heat", "night-time heat", "humid heat"), {"heat"})
    assert {slug for _, slug, _ in heat} == {SLUG, "tasmin_tropical_nights_gt25", "twb_annual_max"}
    assert [c[1] for c in select_columns(catalogue)] == [slug for _, slug, _ in COLUMNS]   # no narrowing: all six
    assert select_columns(catalogue, (), {"no-such-group"}) == list(COLUMNS)              # never an empty table


def test_a_comparison_over_the_place_limit_asks_which_places(bundle, monkeypatch) -> None:  # noqa: F811
    from india_resilience_tool.assistant import planner
    monkeypatch.setattr(planner, "MAX_COMPARE_PLACES", 2)   # the bundle has five districts; the rule is the count
    model = ScriptedModel([{"task": "compare_places", "places": ["Nagpur", "Wardha", "Kota"],
                            "state": None, "families": []}])
    assistant = Assistant(model, bundle, slugs=(*METRICS, FLOOD), warm_up=False, read_clarity=False)
    answer = assistant.ask("Compare Nagpur, Wardha and Kota across every hazard.")
    assert answer.kind == "clarify" and "up to 2 places" in answer.text and "Which 2" in answer.text
