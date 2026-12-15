"""District briefing assembly and rendering (CHG-1111, capability C-05; docs/briefing_templates.md).

Made-up values only. The briefing must show only gathered numbers, carry every section, say what is not
included yet, call a close block order uncertain, and contain no codes or data names.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

from india_resilience_tool.assistant import briefing as brief
from india_resilience_tool.assistant.checks import hard_jargon


def _data(**overrides) -> brief.BriefingData:
    profile = [
        brief.ProfileRow("Daytime heat", "Extreme Heat Days (TX ≥ 35°C)", "days/year", 110.5, 118.0, 125.5, 15.0,
                         13.6, 113.3, 153.3),
        brief.ProfileRow("Night-time heat", "Tropical Nights (TR, TN > 25°C)", "days/year", 69.6, 87.6, 114.7, 45.1,
                         64.8, 85.9, 154.3),
        brief.ProfileRow("Humid heat", "Wet-Bulb Temperature (Annual Max)", "°C", 26.1, 27.1, 27.6, 1.5, None,
                         26.7, 29.5),
    ]
    blocks = [brief.BlockTable("Daytime heat", "Extreme Heat Days (TX ≥ 35°C)", "days/year", [
        ("Kamptee", 130.7, 119.3, 162.0), ("Umred", 130.6, 119.0, 160.8), ("Kuhi", 130.3, 119.0, 160.7),
        ("Katol", 117.5, 103.1, 140.7)])]
    trends = [brief.Trend("Night-time heat", "Tropical Nights (TR, TN > 25°C)", "days/year", [
        brief.TrendPoint("1990-2010", 69.6, 55.0, 80.0), brief.TrendPoint("2020-2040", 87.6, 70.0, 120.0),
        brief.TrendPoint("2040-2060", 114.7, 85.9, 154.3), brief.TrendPoint("2060-2080", 136.0, 95.0, 188.0)],
        models_increase=21, models_total=21)]
    values = dict(place_label="Nagpur, Maharashtra", district="Nagpur", state="Maharashtra", focus="heat",
                  focus_label="heat", scenario_words="SSP2-4.5 (intermediate emissions)", period="2040-2060",
                  statistic="median", selection_notes=["Your question gave no time period, so this uses IRT's standard "
                                                       "choice: 2040-2060."],
                  data_version="processed_optimised schema 6", produced=date(2026, 12, 9), profile=profile,
                  blocks=blocks, trends=trends)
    values.update(overrides)
    return brief.BriefingData(**values)


def _visible_text(page: str) -> str:
    page = re.sub(r"<style.*?</style>|<svg.*?</svg>|<img[^>]*>", " ", page, flags=re.S)
    return re.sub(r"<[^>]+>", " ", page)


def test_a_close_block_order_is_called_uncertain_and_a_clear_one_is_not() -> None:
    close = _data().blocks[0]
    assert close.top_spread() == 0.4 and close.typical_model_range() == 41.8 and close.order_uncertain()
    clear = brief.BlockTable("x", "y", "days/year", [("A", 200.0, 195.0, 205.0), ("B", 150.0, 145.0, 155.0),
                                                       ("C", 100.0, 95.0, 105.0)])
    assert not clear.order_uncertain()


def test_every_number_in_the_summary_is_a_gathered_value() -> None:
    data = _data()
    gathered = {float(row["value"]) for row in brief.appendix_rows(data)} | {14.0, 21.0, 1990.0, 2010.0, 2040.0,
                                                                              2060.0, float(len(data.blocks[0].rows))}
    labels = {row.measure for row in data.profile} | {t.measure for t in data.blocks} | {t.measure for t in data.trends}
    for sentence in brief.summary_sentences(data):
        sentence = sentence.lower()
        for label in labels:  # numbers in a metric's own name ("TN > 25°C") are not values
            sentence = sentence.replace(label.lower(), "")
        for token in re.findall(r"\d+(?:\.\d+)?", sentence):
            number = float(token)
            assert any(abs(number - value) <= 0.5 for value in gathered), (token, sentence)


def test_the_page_has_every_section_the_gaps_and_no_codes() -> None:
    page = brief.render_html(_data())
    for heading in ("Summary", "Heat profile", "Hotspot blocks", "Trend and model agreement", "Not yet included",
                    "Method and caveats", "Data appendix"):
        assert f"<h2>{heading}</h2>" in page
    assert "Official guidance" in page and "Observed recent seasons" in page and "<svg" in page
    assert "data:image/png;base64," in page  # logo embedded, so the file opens offline
    assert "so their order is uncertain" in page
    assert hard_jargon(_visible_text(page), ["txge35_extreme_heat_days", "tasmin_tropical_nights_gt25"]) == []


def test_an_all_hazards_page_says_hazard_profile_and_drops_the_heat_threshold_gap() -> None:
    data = _data(focus="all", focus_label="all headline hazards", sections=brief.SECTIONS_ALL)
    page = brief.render_html(data)
    assert "<h2>Hazard profile</h2>" in page and "above 35 °C" not in page
    assert "hazard_profile" in data.sections


def test_the_csv_lists_every_value_and_save_writes_both_files(tmp_path: Path) -> None:
    data = _data()
    lines = brief.appendix_csv(data).splitlines()
    assert lines[0] == "section,measure,place,scenario,period,statistic,value,units"
    assert len(lines) - 1 == len(brief.appendix_rows(data))
    paths = brief.save(data, tmp_path)
    assert paths["html"].parent.name == "2026-12-09_nagpur_heat"
    assert paths["html"].is_file() and paths["csv"].is_file()
