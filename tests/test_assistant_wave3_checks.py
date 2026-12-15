"""Wave 3 scorer checks and briefing templates (CHG-1153), on synthetic answers."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from india_resilience_tool.assistant import briefing_family as bf
from india_resilience_tool.assistant.briefing import Trend, TrendPoint
from india_resilience_tool.assistant.data import Place
from tools.diagnostics.assistant_tuning_score import briefing_matches, place_matches
from tools.diagnostics.assistant_wave3_checks import fingerprint_ok, sites_ok, wave3_checks


def _answer(**fields) -> SimpleNamespace:
    base = {"kind": "analysis", "text": "", "plan": None, "sites": [], "same_block_groups": [], "resolution_note": None,
            "fingerprint": None, "cannot_tell": [], "stability": None, "ties": None, "count_meeting": None}
    return SimpleNamespace(**{**base, **fields})


def test_sites_must_match_place_and_status_and_unplaced_sites_carry_no_place() -> None:
    expected = [{"label": "Plot A", "lat": 22.95, "lon": 72.33, "state": "Gujarat", "district": "Ahmadabad",
                 "block": "Sanand", "status": "placed"},
                {"label": "Rig", "lat": 13.0, "lon": 80.7, "status": "at_sea", "state": None, "district": None, "block": None}]
    good = _answer(sites=[{"label": "Plot A", "lat": 22.95, "lon": 72.33, "state": "Gujarat", "district": "Ahmadabad",
                           "block": "Sanand", "status": "placed"},
                          {"label": "Rig", "lat": 13.0, "lon": 80.7, "state": None, "district": None, "block": None,
                           "status": "outside_coverage"}])
    assert sites_ok(expected, good)  # at sea and outside coverage are one status (no land mask)
    snapped = _answer(sites=[good.sites[0], {**good.sites[1], "block": "Chennai", "status": "outside_coverage"}])
    assert not sites_ok(expected, snapped)


def test_fingerprint_needs_values_with_units_and_keeps_flood_off_the_scale() -> None:
    expected = {"form": "table", "columns": ["heat", "river_flooding"], "off_scale": ["river_flooding"], "level": "block"}
    cells = [{"column": "heat", "value": 61.4, "unit": "days", "band": 2, "agreement_marked": False, "blank_reason": None},
             {"column": "river_flooding", "value": 3.9, "unit": "%", "band": None, "agreement_marked": None,
              "blank_reason": None}]
    fp = {"form": "table", "columns": [{"id": "heat"}, {"id": "river_flooding"}], "rows": [{"place": "Hosur", "cells": cells}]}
    assert fingerprint_ok(expected, _answer(fingerprint=fp), None)
    banded_flood = {**fp, "rows": [{"place": "Hosur", "cells": [cells[0], {**cells[1], "band": 3}]}]}
    assert not fingerprint_ok(expected, _answer(fingerprint=banded_flood), None)
    total = {**fp, "columns": [*fp["columns"], {"id": "overall score"}]}
    assert not fingerprint_ok({**expected, "columns": ["heat", "river_flooding", "overall score"]},
                              _answer(fingerprint=total), None)


def test_no_combined_rank_rejects_an_overall_winner() -> None:
    item = {"wave3_exit": True, "expect_no_combined_rank": True}
    assert wave3_checks(item, _answer(text="Heat: highest in Sanand."), [])["no_combined_rank_ok"]
    assert not wave3_checks(item, _answer(text="Hosur is the safest overall."), [])["no_combined_rank_ok"]


def test_a_one_block_district_matches_both_levels() -> None:
    chennai_block = Place("Tamil Nadu", "Chennai", "tn|chennai|chennai", block="Chennai")
    assert place_matches({"state": "Tamil Nadu", "district": "Chennai", "block": None}, [chennai_block])


def test_templates_list_their_sections_charts_and_formats(tmp_path: Path) -> None:
    place = Place("Tamil Nadu", "Chennai", "tn|chennai", block=None)
    trend = Trend("Heavy rain", "Wettest five days", "mm", [TrendPoint("1990-2010", 150.0, None, None),
                                                             TrendPoint("2040-2060", 160.0, None, None)], 18, 21)
    card = bf.citizen_card(place=place, sentences=["One.", "Two.", "Three.", "Four."], trend=trend,
                           when="2040-2060 under SSP2-4.5", resolution="Values are for the whole district.")
    paths = bf.save(card, tmp_path)
    info = card.info(paths, "flooding")
    assert set(paths) == {"html"} and info["charts"] == 1 and info["summary_sentences"] == 3
    expected = {"template": "citizen_card", "focus": "flooding", "charts": 1, "max_summary_sentences": 3,
                "places": [{"state": "Tamil Nadu", "district": "Chennai", "block": None}], "formats": ["html"],
                "required_sections": ["place_and_selections", "three_sentences", "one_chart",
                                      "official_guidance_pointer", "block_resolution_note", "not_official_note"],
                "gaps_labelled": ["guidance"]}
    assert briefing_matches(expected, info)
    assert "Not an official forecast" in paths["html"].read_text(encoding="utf-8")
