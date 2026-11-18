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


def test_every_icon_key_has_a_vr_symbol_and_sites_draw_urgent_on_top():
    assert set(wm.FACILITY_LABELS) <= set(VR)
    data = wm.build_webmap("https://x/FeatureServer", VR)
    assert _layer(data, "ews_sites")["layerDefinition"]["orderBy"] == [{"field": "tier_order", "order": "ascending"}]
    assert data["baseMap"]["baseMapLayers"][0]["url"].endswith("India_Topo_Map/MapServer")


def test_site_popup_carries_the_details_panel_fields():
    """The Dashboard Details panel shows the site pop-up, so it must name every panel field (CHG-0882)."""
    popup = _layer(wm.build_webmap("https://x/FeatureServer", VR), "ews_sites")["popupInfo"]
    text = popup["popupElements"][0]["text"]
    published = {f["name"] for f in ap.SITE_FIELDS}
    needed = {"full_name", "state", "summary_line", "reason", "people_5km", "n_health", "n_school",
              "email_to", "email_subject", "email_body", "email_note", "community_notes"}
    assert needed <= published
    assert all("{%s}" % f in text for f in needed)
    fmt = {i["fieldName"]: i["format"] for i in popup["fieldInfos"]}
    assert fmt["people_5km"]["digitSeparator"] is True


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

