"""CHG-1277 (BL-0046 phase 1): charts picked by code from the tool, drawn only from the tool's result.

Scripted model and the synthetic bundle of ``test_assistant_loop``; images go to a temporary folder.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from india_resilience_tool.assistant import operations as ops
from india_resilience_tool.assistant.charts import ChartSpec, Panel, Series, build_chart, main_chart
from india_resilience_tool.assistant.chart_text import bar, plain_text_chart
from test_assistant_agent import _agent, _call
from india_resilience_tool.assistant.agent import make_reply
from test_assistant_loop import SLUG, bundle  # noqa: F401 - fixture reuse


def _row_values(payload: dict) -> set[float]:
    return {float(v) for row in payload["rows"] for v in row.values() if isinstance(v, (int, float))}


def test_a_trend_chart_draws_the_tool_values_with_its_disclosures(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    spec, skipped = build_chart(outcome)
    assert spec is not None and skipped is None and spec.kind == "trend"
    panel = spec.panels[0]
    assert panel.categories[0] == "1990-2010" and panel.categories[-1] == "2060-2080"
    assert [s.label for s in panel.series] == ["intermediate emissions (SSP2-4.5)", "very high emissions (SSP5-8.5)"]
    assert set(spec.values()) <= _row_values(outcome.payload)  # every plotted value is a tool value
    assert "Each value is the median of the climate models." in spec.notes
    assert "Model estimates, not observations." in spec.notes


def test_a_comparison_chart_has_a_panel_per_measure_and_names_the_scenario(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG],
                                                "with_reference": True})
    spec, _ = build_chart(outcome)
    assert spec is not None and spec.kind == "compare" and len(spec.panels) == 1
    assert spec.panels[0].categories == ("Nagpur, Alpha", "Wardha, Alpha")
    assert set(spec.values()) <= _row_values(outcome.payload)
    assert any(n.startswith("Future values: intermediate emissions (SSP2-4.5)") for n in spec.notes)
    assert spec.title.startswith("Nagpur and Wardha:")


def test_a_comparison_without_the_reference_draws_places_not_paired_differences(bundle: Path) -> None:
    # CHG-1281 (persona run 8: 15 of 83 charts): without the 1990-2010 reference compare_places has one column per
    # place plus paired-difference columns; the chart read those as periods, drew "matched models" as bars, left a
    # blank category and a title starting ": ".
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG]})
    assert "place" not in outcome.payload["columns"] and "matched models" in outcome.payload["columns"]
    spec, _ = build_chart(outcome)
    assert spec is not None and spec.kind == "compare"
    panel = spec.panels[0]
    assert panel.categories == ("Nagpur, Alpha", "Wardha, Alpha") and len(panel.series) == 1
    assert panel.series[0].values == tuple(outcome.payload["rows"][0][c] for c in panel.categories)
    assert spec.title.startswith("Nagpur and Wardha: ") and not spec.title.startswith(":")
    assert "" not in panel.categories and "matched models" not in plain_text_chart(spec)


def test_a_panel_of_zeros_draws_no_bars() -> None:
    # CHG-1281 (r8b PD-02: humid-heat days 0.0 in all three places drew full-width bars).
    panel = Panel("Humid-heat days (days/year)", "days/year", ("A", "B"), (Series("2040-2060", (0.0, 0.0)),))
    text = plain_text_chart(ChartSpec("compare", "A and B: 2040-2060", (panel,)))
    assert "█" not in text and text.count("0.0 days/year") == 2
    assert bar(0.0, 0.0, 0.0) == "" and bar(5.0, 5.0, 5.0) == "█" * 24


def test_no_chart_for_other_tools_failed_calls_or_too_few_values(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    assert build_chart(agent.run_tool("explain_term", {"term": "about"})) == (None, "no chart for this tool")
    failed = agent.run_tool("change_over_time", {"place": "Nowhere", "measure": SLUG})
    assert failed.error and build_chart(failed) == (None, "the tool call failed")
    assert main_chart([failed]) == (None, None)


def test_the_answer_carries_one_chart_and_the_log_counts_its_points(bundle: Path) -> None:
    from india_resilience_tool.assistant.conversation_log import answer_record
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("change_over_time", place="Nagpur", measure=SLUG)]),
                               "Extreme heat days in Nagpur rise from 50 to 80 days by 2040-2060."])
    answer = agent.ask("how will extreme heat days change in Nagpur?")
    assert answer.chart and answer.chart["kind"] == "trend" and answer.stats["chart"]["kind"] == "trend"
    record = answer_record(answer)
    assert record["chart"]["kind"] == "trend" and record["chart"]["points"] == answer.chart["points"] > 0


def test_the_model_range_reaches_the_chart_but_not_the_number_check(bundle: Path) -> None:
    # CHG-1277 regression guard: kept in the result's facts, each model's lowest and highest value became free numbers
    # for the reply (test_change_over_time_shows_every_period_and_scenario caught it).
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    ranges = outcome.chart_data.get("model_ranges") or {}
    assert ranges and "model_ranges" not in json.dumps(outcome.payload)
    lows = {round(v[0], 1) for v in ranges.values()} - _row_values(outcome.payload)
    assert not any(abs(x - low) <= 0.051 for x in outcome.allowed for low in lows)
    spec, _ = build_chart(outcome)
    assert spec.panels[0].series[0].low is not None


def test_model_window_range_takes_each_models_window_mean() -> None:
    frame = pd.DataFrame({"model": ["a", "a", "b", "b"], "scenario": ["ssp245"] * 4,
                          "year": [2041, 2042, 2041, 2042], "value": [10.0, 20.0, 30.0, 50.0]})
    assert ops.model_window_range(frame, scenario="ssp245", period="2040-2060") == (15.0, 40.0, 2)
    assert ops.model_window_range(frame, scenario="ssp585", period="2040-2060") is None


def test_text_bars_are_proportional_and_shift_only_for_negative_values() -> None:
    assert bar(0, 0, 10) == "" and bar(10, 0, 10) == "█" * 24 and len(bar(5, 0, 10)) == 12
    spec = ChartSpec("trend", "Coldest night", (Panel("Coldest night (°C)", "°C", ("1990-2010", "2040-2060"),
                                                      (Series("intermediate", (-4.0, -1.0)),)),))
    text = plain_text_chart(spec)
    assert "Bars start at the lowest value shown (-4.0 °C), not at zero." in text


def test_plain_render_shows_the_chart_only_when_asked(bundle: Path) -> None:
    from india_resilience_tool.assistant.cli import render
    agent, _ = _agent(bundle, [make_reply(tool_calls=[_call("change_over_time", place="Nagpur", measure=SLUG)]),
                               "Extreme heat days in Nagpur rise from 50 to 80 days by 2040-2060."])
    answer = agent.ask("how will extreme heat days change in Nagpur?")
    assert "very high emissions (SSP5-8.5)" in render(answer, charts="text")
    assert "█" not in render(answer, charts="off")


@pytest.mark.parametrize("fmt", ["png", "pdf", "svg"])
def test_image_charts_are_written_in_each_format(bundle: Path, tmp_path: Path, fmt: str) -> None:
    from india_resilience_tool.assistant.chart_image import save_chart
    agent, _ = _agent(bundle, [])
    spec, _ = build_chart(agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG],
                                                            "with_reference": True}))
    path = save_chart(spec, tmp_path, fmt)
    assert path.suffix == f".{fmt}" and path.stat().st_size > 1000


def test_image_charts_refuse_an_unknown_format_and_two_rows_for_one_bar(tmp_path: Path) -> None:
    # Design D5: seaborn's bar plot silently draws the mean of two rows for one bar (checked 2026-12-28), a value no
    # tool gave; the frame must have one row per bar.
    from india_resilience_tool.assistant.chart_image import OneRowPerBarError, check_one_row_per_bar, save_chart
    spec = ChartSpec("compare", "x", (Panel("x", "", ("A", "B"), (Series("p", (1.0, 2.0)),)),))
    with pytest.raises(ValueError):
        save_chart(spec, tmp_path, "jpg")
    with pytest.raises(OneRowPerBarError):
        check_one_row_per_bar(pd.DataFrame({"category": ["A", "A"], "series": ["p", "p"], "value": [1.0, 3.0]}))


def test_the_chart_round_trips_through_the_answer_dict(bundle: Path) -> None:
    from india_resilience_tool.assistant.cli import _agent_chart
    agent, _ = _agent(bundle, [])
    spec, _ = build_chart(agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG}))

    class _Answer:
        chart = json.loads(json.dumps(spec.as_dict()))
    assert _agent_chart(_Answer()) == spec


# ----- CHG-1278 (phase 2): rankings, two-cutoff screens and place profiles -------------------------------------
def test_a_ranking_chart_draws_the_ranked_values_and_model_whiskers(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha"})
    spec, skipped = build_chart(outcome)
    assert spec is not None and skipped is None and spec.kind == "rank"
    series = spec.panels[0].series[0]
    assert list(series.values) == [r["value"] for r in outcome.payload["rows"][:15]]
    assert series.low is None or series.low == tuple(r.get("Model minimum") for r in outcome.payload["rows"][:15])
    assert spec.panels[0].highlight == ()  # no place was asked about


def test_a_district_that_scopes_a_block_ranking_is_not_highlighted() -> None:
    # Live check 2026-12-28: ranking the blocks of Bargarh district marked Bargarh block as "asked".
    from types import SimpleNamespace
    district = SimpleNamespace(label="Bargarh, Odisha", level="district")
    plan = SimpleNamespace(places=[district], metrics=[], statistic="median")
    outcome = SimpleNamespace(name="rank_places", error=None, plan=plan, table={"title": "Blocks"},
                              payload={"columns": ["rank", "block", "value"],
                                       "rows": [{"rank": 1, "block": "Barpali", "value": 9.0},
                                                {"rank": 2, "block": "Bargarh", "value": 8.0}]})
    spec, _ = build_chart(outcome)
    assert spec.panels[0].highlight == ()


def test_a_two_cutoff_screen_is_a_scatter_of_every_place_with_the_users_cutoffs(bundle: Path) -> None:
    from india_resilience_tool.assistant.chart_text import plain_text_chart
    from test_assistant_loop import DROUGHT
    agent, _ = _agent(bundle, [])
    agent.messages.append({"role": "user", "content": "at least 60 extreme heat days and at least 50 dry days"})
    outcome = agent.run_tool("screen_places", {"conditions": [
        {"measure": SLUG, "comparator": ">=", "value": 60}, {"measure": DROUGHT, "comparator": ">=", "value": 50}]})
    spec, skipped = build_chart(outcome)
    assert spec is not None and spec.kind == "screen", skipped
    panel = spec.panels[0]
    assert panel.cutoffs == (60.0, 50.0) and panel.comparators == ("≥", "≥")
    assert len(panel.highlight) == len(panel.categories)
    assert set(spec.values()) <= _row_values(outcome.table)  # every place, also when the model was sent fewer (CHG-1313)
    assert "Your cutoffs:" in plain_text_chart(spec)


def test_a_screen_chart_starts_with_the_place_furthest_past_the_first_cutoff() -> None:
    # CHG-1313: the order of the places the model is given values for; "at most" cutoffs start with the lowest.
    from india_resilience_tool.assistant.chart_text import screen_lines
    from india_resilience_tool.assistant.charts import Panel, Series

    def order(comparator: str) -> list[str]:
        panel = Panel("", "", ("Dry", "Wet"), (Series("Aridity", (0.1, 0.4)), Series("Hot days", (150.0, 120.0))),
                      highlight=(True, True), cutoffs=(0.5, 100.0), comparators=(comparator, "≥"))
        return [line.plain.split()[0] for line in screen_lines(panel)[2:4]]

    assert order("≤") == ["Dry", "Wet"] and order("≥") == ["Wet", "Dry"]


def test_a_ranking_that_counts_models_gets_a_table_and_no_chart(bundle: Path) -> None:
    # CHG-1314 (review B32): "do the climate models agree" ended the chat. ``models_agree`` returns counts of models, so
    # the chart had no value to draw and its empty bars crashed the text chart.
    from india_resilience_tool.assistant.cli import render
    call = {"name": "rank_places", "arguments": {"measure": SLUG, "area": "Alpha", "models_agree": True}}
    agent, _ = _agent(bundle, [make_reply(tool_calls=[call]), "Most climate models agree."])
    answer = agent.ask("Do the climate models agree on which Alpha districts change most?")
    assert answer.chart is None and "counts models" in answer.stats["chart"]["skipped"]
    text = render(answer, charts="text")
    assert "Most climate models agree." in text and "models in shortlist" in text


def test_a_profile_chart_has_a_panel_per_hazard_on_its_own_scale(bundle: Path) -> None:
    agent, _ = _agent(bundle, [])
    outcome = agent.run_tool("place_profile", {"place": "Nagpur"})
    spec, skipped = build_chart(outcome)
    assert spec is not None and spec.kind == "profile", skipped
    drawn = [r for r in outcome.payload["rows"] if r.get("reference") is not None and r.get("future") is not None]
    assert len(spec.panels) == len(drawn)
    assert all(p.categories == ("1990-2010", "2040-2060") for p in spec.panels)
    assert any(n.startswith("Each hazard has its own scale") for n in spec.notes)
    assert set(spec.values()) <= _row_values(outcome.payload)


@pytest.mark.parametrize("tool,arguments", [
    ("rank_places", {"measure": SLUG, "area": "Alpha"}),
    ("place_profile", {"place": "Nagpur"}),
])
def test_phase_two_images_are_written(bundle: Path, tmp_path: Path, tool: str, arguments: dict) -> None:
    from india_resilience_tool.assistant.chart_image import save_chart
    agent, _ = _agent(bundle, [])
    spec, _ = build_chart(agent.run_tool(tool, arguments))
    assert save_chart(spec, tmp_path, "png").stat().st_size > 1000


# CHG-1282 (persona run 8, user 2026-12-28): one chart per charted result, merged where results share measures, at
# most three. Run 8 drew only the last of several results (47 of 83 charts): PD-08 asked about sea level, flood and
# heat and got a heat chart only; PD-11 split seven districts over two calls; PD-09 ran two scenarios.

def test_several_results_get_a_chart_each_in_the_order_they_ran(bundle: Path) -> None:
    from india_resilience_tool.assistant.charts import turn_charts
    agent, _ = _agent(bundle, [])
    ranking = agent.run_tool("rank_places", {"measure": SLUG, "area": "Alpha"})
    trend = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG})
    charts = turn_charts([ranking, trend])
    assert [s.kind for s in charts.specs] == ["rank", "trend"] and charts.not_drawn == 0


def test_comparisons_of_the_same_measure_for_more_places_merge_into_one_chart(bundle: Path) -> None:
    from india_resilience_tool.assistant.charts import turn_charts
    agent, _ = _agent(bundle, [])
    first = agent.run_tool("compare_places", {"places": ["Nagpur", "Wardha"], "measures": [SLUG]})
    second = agent.run_tool("compare_places", {"places": ["Wardha", "Kota"], "measures": [SLUG]})
    charts = turn_charts([first, second])
    assert len(charts.specs) == 1
    panel = charts.specs[0].panels[0]
    assert panel.categories == ("Nagpur, Alpha", "Wardha, Alpha", "Kota, Beta")
    values = {**{c: first.payload["rows"][0][c] for c in ("Nagpur, Alpha", "Wardha, Alpha")},
              "Kota, Beta": second.payload["rows"][0]["Kota, Beta"]}
    assert panel.series[0].values == tuple(values[c] for c in panel.categories)  # tool values, placed side by side
    assert charts.specs[0].title.startswith("Nagpur, Wardha and Kota: ")


def test_the_same_trend_under_two_scenarios_is_one_chart_with_a_series_each(bundle: Path) -> None:
    from india_resilience_tool.assistant.charts import turn_charts
    agent, _ = _agent(bundle, [])
    low = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG, "scenarios": ["ssp245"]})
    high = agent.run_tool("change_over_time", {"place": "Nagpur", "measure": SLUG, "scenarios": ["ssp585"]})
    charts = turn_charts([low, high])
    assert len(charts.specs) == 1
    assert [s.label for s in charts.specs[0].panels[0].series] == ["intermediate emissions (SSP2-4.5)",
                                                                   "very high emissions (SSP5-8.5)"]


def test_the_same_comparison_under_two_scenarios_draws_the_reference_once(bundle: Path) -> None:
    from india_resilience_tool.assistant.charts import turn_charts
    agent, _ = _agent(bundle, [])
    args = {"places": ["Nagpur", "Wardha"], "measures": [SLUG], "with_reference": True}
    low = agent.run_tool("compare_places", {**args, "scenario": "ssp245"})
    high = agent.run_tool("compare_places", {**args, "scenario": "ssp585"})
    charts = turn_charts([low, high])
    assert len(charts.specs) == 1
    labels = [s.label for s in charts.specs[0].panels[0].series]
    assert labels[0] == "1990-2010" and len(labels) == 3
    assert labels[1].endswith("intermediate emissions (SSP2-4.5)") and labels[2].endswith("very high emissions (SSP5-8.5)")
    assert not any(n.startswith("Future values: intermediate emissions (SSP2-4.5).") for n in charts.specs[0].notes)


def test_repeats_are_drawn_once_and_more_than_three_charts_are_counted_not_drawn(bundle: Path) -> None:
    from india_resilience_tool.assistant.charts import turn_charts
    agent, _ = _agent(bundle, [])
    calls = [("rank_places", {"measure": SLUG, "area": "Alpha"}), ("rank_places", {"measure": SLUG, "area": "Alpha"}),
             ("rank_places", {"measure": SLUG, "area": "Beta"}), ("change_over_time", {"place": "Nagpur", "measure": SLUG}),
             ("change_over_time", {"place": "Wardha", "measure": SLUG})]
    charts = turn_charts([agent.run_tool(name, args) for name, args in calls])
    assert [s.kind for s in charts.specs] == ["rank", "rank", "trend"] and charts.not_drawn == 1
    assert len(turn_charts([agent.run_tool(n, a) for n, a in calls], limit=10).specs) == 4


def test_the_plain_render_shows_every_chart_and_says_what_the_cap_left_out(bundle: Path) -> None:
    from india_resilience_tool.assistant.cli import render
    agent, _ = _agent(bundle, [])
    specs = [build_chart(agent.run_tool("change_over_time", {"place": p, "measure": SLUG}))[0] for p in ("Nagpur", "Wardha")]

    class _Answer:
        text, table, tables, plan, notes, trace, kind, seconds = "Reply.", None, [], None, [], [], "analysis", 1.0
        charts = [s.as_dict() for s in specs]
        chart = charts[0]
        charts_not_drawn = 2

    text = render(_Answer(), charts="text")
    assert text.index(specs[0].title) < text.index(specs[1].title)
    assert "Charts for 2 more results are not drawn; the tables above show them." in text
    assert specs[0].title not in render(_Answer(), charts="off")
