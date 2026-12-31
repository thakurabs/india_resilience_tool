"""Web map styling (CHG-0857) stays in step with the values the publish script writes."""
from __future__ import annotations

import json

from early_warning import arcgis_publish as ap
from early_warning import arcgis_webmap as wm

VR = json.loads(wm.VR_SYMBOLS.read_text(encoding="utf-8"))["symbols"]


def _layer(data: dict, lid: str) -> dict:
    return next(l for l in data["operationalLayers"] if l["id"] == lid)


def _values(layer: dict) -> set[str]:
    return {i["value"] for i in layer["layerDefinition"]["drawingInfo"]["renderer"]["uniqueValueInfos"]}


def test_class_values_match_published_labels():
    data = wm.build_webmap("https://x/FeatureServer", VR)
    assert _values(_layer(data, "ews_people")) == {lab for _lo, _hi, lab in ap.POP_CLASSES}
    assert _values(_layer(data, "ews_built")) == {lab for _lo, _hi, lab in ap.BUILT_CLASSES}
    radii = (0.0,) + ap.RADII_KM
    assert _values(_layer(data, "ews_rings")) == {f"{lo:g}-{hi:g} km" for lo, hi in zip(radii, radii[1:])}


def test_every_icon_key_has_a_vr_symbol_and_sites_draw_wettest_on_top():
    assert set(wm.FACILITY_LABELS) <= set(VR)
    data = wm.build_webmap("https://x/FeatureServer", VR)
    sites = _layer(data, "reews_sites")
    assert sites["url"].endswith("/12")
    assert sites["layerDefinition"]["orderBy"] == [{"field": "fc_max_chance_3d", "order": "ascending"}]
    assert data["baseMap"]["baseMapLayers"][0]["url"].endswith("India_Topo_Map/MapServer")
    assert [(t["id"], t["url"].rsplit("/", 1)[1]) for t in data["tables"]] == [("reews_days", "10"), ("reews_status", "11")]
    assert not any(l["id"] == "ews_sites" for l in data["operationalLayers"])


def test_rain_classes_cover_0_to_100_without_gaps():
    breaks = wm.rain_renderer()["classBreakInfos"]
    assert breaks[0]["classMinValue"] == 0 and breaks[-1]["classMaxValue"] > 100
    assert all(a["classMaxValue"] == b["classMinValue"] for a, b in zip(breaks, breaks[1:]))
    assert [b["classMinValue"] for b in breaks] == [0, 20, 50]  # matches the bulletin's 20 % / 50 % wording


def test_site_popup_uses_forecast_site_fields():
    """The Dashboard Details panel shows the site pop-up, so it must name only forecast_sites fields."""
    import re

    from early_warning import arcgis_forecast as af

    popup = _layer(wm.build_webmap("https://x/FeatureServer", VR), "reews_sites")["popupInfo"]
    used = set(re.findall(r"\{(\w+)\}", popup["popupElements"][0]["text"] + popup["title"]))
    assert used and used <= {f["name"] for f in af.SITE_FORECAST_FIELDS}
    assert "cover" not in popup["popupElements"][0]["text"].lower()


def test_published_rings_are_bands_with_a_hole():
    today = {"threshold": 65.0, "run_ms": 0, "available_ms": 0, "next_update_ms": 0,
             "sites": [{"id": "HAL", "short": "H", "name": "H", "state": "S", "lat": 22.1, "lon": 88.1, "tier": "clear",
                        "reason": "", "rank": 1, "mr": 0, "ma": 50, "sm": False, "ws": None, "peak": None,
                        "days": [{"s": 0, "e": 86400000, "main": 0.0, "wet": 0.0, "m": 0, "n": 50}]}],
             "community": {"HAL": {"population": {"rings": [], "total_5km": 0}, "facilities": [], "settlements": [],
                                   "water": [], "counts": {}, "notes": []}}}
    rings = ap.build_payload(today, {"HAL": {}}, include_grid=False)["rings"]
    parts = [len(r["geometry"]["rings"]) for r in rings]
    assert parts == [1, 2, 2]
    outer, hole = rings[1]["geometry"]["rings"]
    assert ap._signed_area(outer[:-1]) < 0 < ap._signed_area(hole[:-1])  # outer clockwise, hole anticlockwise


def test_village_outlines_sit_above_bands_and_below_water():
    data = wm.build_webmap("https://x/FeatureServer", VR)
    ids = [l["id"] for l in data["operationalLayers"]]
    assert ids.index("ews_rings") < ids.index("ews_villages") < ids.index("ews_water_areas")
    assert _layer(data, "ews_villages")["url"].endswith("/9")

