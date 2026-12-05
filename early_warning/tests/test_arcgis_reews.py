"""ReEWS Dashboard rework (CHG-1018c), on the Dashboard JSON as backed up on 2026-11-25. No network."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from early_warning import arcgis_forecast as af
from early_warning import arcgis_reews as ar

OLD = json.loads((Path(__file__).parent / "data" / "dashboard_20261125.json").read_text(encoding="utf-8"))
WEBMAP = "5e8163d91ef34f0dac57d04994487095"


def _w(d, prefix):
    return ar._widget(d["desktopView"]["widgets"], prefix)


def test_backup_is_consistent_before_the_change():
    assert ar.check_dashboard(OLD) == []


def test_rework_keeps_layout_and_filters_consistent():
    new = ar.rework_dashboard(OLD, WEBMAP, status_widget_id="status-1")
    assert ar.check_dashboard(new) == []
    types = sorted(w["type"] for w in new["desktopView"]["widgets"])
    assert types == ["detailsWidget", "listWidget", "listWidget", "mapWidget", "serialChartWidget", "tableWidget"]
    assert new["desktopView"]["header"]["title"] == "IRT NWFS"
    assert OLD["desktopView"]["header"]["title"] == "Heavy Rainfall Early Warning"  # input untouched
    text = json.dumps(new).lower()
    for word in ('"ews_sites"', '"ews_daily"', "65 mm", "trigger", "prepare now", "heads-up", "tier"):
        assert word not in text


def test_left_column_is_banner_then_list():
    new = ar.rework_dashboard(OLD, WEBMAP, status_widget_id="status-1")
    left = new["desktopView"]["layout"]["rootElement"]["elements"][0]
    ids = [e["id"] for e in left["elements"]]
    assert ids[0] == "status-1" and ids[1].startswith(ar.LIST) and len(ids) == 2
    assert sum(e["height"] for e in left["elements"]) == pytest.approx(1.0)


def test_status_banner_and_site_list():
    new = ar.rework_dashboard(OLD, WEBMAP, status_widget_id="status-1")
    status = _w(new, "status-1")
    ds = status["datasets"][0]
    assert ds["dataSource"] == {"type": "layerDataSource", "itemId": WEBMAP, "layerId": "reews_status"}
    assert ds["maxFeatures"] == 1 and "{field/banner_text}" in status["text"] and status["events"] == []
    lst = _w(new, ar.LIST)
    assert lst["datasets"][0]["dataSource"]["layerId"] == "reews_sites"
    assert lst["datasets"][0]["orderByFields"] == ["fc_order ASC"] and "{field/fc_headline}" in lst["text"]
    targets = [t["targetId"].split("#")[0][:8] for e in lst["events"] for a in e["actions"] if a["type"] == "filter"
               for t in a["targets"]]
    assert targets == [ar.DETAILS, ar.CHART, ar.TABLE]


def test_chart_and_table_read_forecast_days_fields():
    new = ar.rework_dashboard(OLD, WEBMAP)
    fields = {f["name"] for f in af.FORECAST_DAY_FIELDS} | {"OBJECTID"}
    chart = _w(new, ar.CHART)
    assert chart["datasets"][0]["dataSource"]["layerId"] == "reews_days" and chart["datasets"][0]["maxFeatures"] == 14
    series = chart["chartConfig"]["series"]
    assert [(s["x"], s["y"]) for s in series] == [("chart_label", "rain_chance_pct")]
    assert chart["chartConfig"]["axes"][1]["guides"] == []
    table = _w(new, ar.TABLE)
    assert [c["fieldName"] for c in table["columnSettings"]] == [f for _t, f in ar.TABLE_COLUMNS]
    for w in (chart, table, _w(new, ar.LIST), _w(new, ar.DETAILS)):
        out = set(w["datasets"][0]["outFields"]) - {"*"}
        known = fields | {f["name"] for f in af.SITE_FORECAST_FIELDS}
        assert out <= known


def test_align_with_email_sets_probability_wording_and_is_idempotent():
    """CHG-1055: the live Dashboard's chart and table texts match the email."""
    live = ar.fix_interactions(ar.rework_dashboard(OLD, WEBMAP))
    old_chart = _w(live, ar.CHART)                                               # as published before CHG-1055
    old_chart.update({"name": "Chance of rain", "title": "Chance of rain per day (%)", "moreInfo": "<p>old</p>"})
    old_chart["chartConfig"]["series"][0]["name"] = "Chance of rain (%)"
    _w(live, ar.TABLE)["columnSettings"][1]["title"] = "Chance of rain (%)"     # the public table's long header
    new = ar.align_with_email(live)
    assert _w(new, ar.TABLE)["columnSettings"][1]["title"] == "Probability of rain (%)"
    chart, table = _w(new, ar.CHART), _w(new, ar.TABLE)
    assert chart["title"] == "Probability of rain per day (%)" and chart["chartConfig"]["series"][0]["name"] == "Probability of rain (%)"
    assert "number in brackets" in table["moreInfo"] and "Moderate 2–4, High 4–6" in table["moreInfo"]
    text = json.dumps(new)
    assert "Chance of rain" not in text and "chance of rain" not in text
    assert ar.align_with_email(new) == new and ar.check_dashboard(new) == []
    assert _w(live, ar.CHART)["title"] != chart["title"]                          # the input is not modified


def test_map_layer_and_rename_titles():
    new = ar.rework_dashboard(OLD, WEBMAP)
    m = _w(new, ar.MAP)
    assert [l["dataSource"]["layerId"] for l in m["layers"]] == ["reews_sites"] and m["itemId"] == WEBMAP
    assert set(ar.NEW_TITLES) == {"source", "view", "webmap", "dashboard"}
    # only the Dashboard is renamed to IRT NWFS (user, 2026-12-03); service and web map keep ReEWS
    assert ar.NEW_TITLES["dashboard"] == "IRT NWFS: daily site forecast"
    assert all(ar.NEW_TITLES[k].startswith("ReEWS") for k in ("source", "view", "webmap"))


def test_rework_is_recognised_and_not_applied_twice():
    new = ar.rework_dashboard(OLD, WEBMAP)
    assert not ar.is_reworked(OLD) and ar.is_reworked(new)
    with pytest.raises(ValueError):
        ar.rework_dashboard(new, WEBMAP)  # main() checks is_reworked first, so this is never reached


def test_live_dashboard_with_the_old_title_is_still_recognised_as_reworked():
    """Regression guard: the live Dashboard still says "ReEWS" until republished; it must not be
    reworked a second time (rework_dashboard raises on it) just because HEADER's title changed."""
    live = ar.rework_dashboard(OLD, WEBMAP)
    live["desktopView"]["header"]["title"] = "ReEWS"
    assert ar.is_reworked(live)


def test_brand_header_sets_title_and_logo_and_is_idempotent():
    live = ar.align_with_email(ar.rework_dashboard(OLD, WEBMAP))
    live["desktopView"]["header"]["title"] = "ReEWS"
    url = "https://example.org/sharing/rest/content/items/abc/data"
    new = ar.brand_header(live, url)
    h = new["desktopView"]["header"]
    assert h["title"] == "IRT NWFS" and h["subtitle"] == ar.HEADER["subtitle"]
    # the lockup sits at the right as the background, fitted to the header height (user, 2026-12-03)
    assert h["backgroundImageURL"] == url and h["backgroundImageSizing"] == "fit-height"
    assert h["normalBackgroundImagePlacement"] == "right" and "logoImageURL" not in h
    assert ar.brand_header(new, url) == new and ar.check_dashboard(new) == []
    assert live["desktopView"]["header"]["title"] == "ReEWS"                          # input untouched
    assert ar.brand_header(new)["desktopView"]["header"]["backgroundImageURL"] == url  # no URL: image kept
    assert "backgroundImageURL" not in ar.brand_header(live)["desktopView"]["header"]
    slot = ar.brand_header(dict(live, desktopView=dict(live["desktopView"],
                                                       header=dict(h, logoImageURL=url))), url)
    assert "logoImageURL" not in slot["desktopView"]["header"]                       # left-slot logo removed


def test_lockup_png_is_header_height_with_both_logos():
    import io

    from PIL import Image

    img = Image.open(io.BytesIO(ar.lockup_png()))
    assert img.mode == "RGBA" and img.height == ar.LOGO_PX_H + 2 * ar.LOGO_PAD_V_PX
    ra_w = round(524 * ar.LOGO_PX_H / 214)
    irt_w = round(121 * ar.LOGO_PX_H / 192)
    assert img.width == ra_w + 2 * ar.LOGO_GAP_PX + ar.LOGO_RULE_PX + irt_w + ar.LOGO_PAD_R_PX
    assert img.getpixel((ra_w + ar.LOGO_GAP_PX + 1, img.height // 2)) == ar.LOGO_RULE  # the divider
    assert img.getpixel((ra_w + 2, img.height // 2))[3] == 0                           # transparent gap
    assert img.getpixel((img.width - 1, img.height // 2))[3] == 0                      # right padding
    assert all(img.getpixel((x, 0))[3] == 0 for x in range(img.width))                 # top padding


def test_fix_interactions_list_clears_map_selection_and_no_zoom_out():
    new = ar.fix_interactions(ar.rework_dashboard(OLD, WEBMAP))
    assert ar.check_dashboard(new) == []
    lst = _w(new, ar.LIST)
    actions = {a["type"]: a for e in lst["events"] for a in e["actions"]}
    map_id = _w(new, ar.MAP)["id"]
    layer_t = [t for t in actions["filter"]["targets"] if t["targetId"] == f"{map_id}#reews_sites"]
    assert len(layer_t) == 1 and layer_t[0]["fieldMap"] == [{"sourceName": "fc_run", "targetName": "fc_run"}]
    assert "fc_run" in lst["datasets"][0]["outFields"]  # same value for all sites: no dot is hidden
    assert all(t["requiresSelection"] for t in actions["zoom"]["targets"] + actions["flashGeometry"]["targets"])
    # map clicks still drive the panels (not the list)
    m_targets = [t["targetId"].split("#")[0][:8] for l in _w(new, ar.MAP)["layers"] for e in l["events"]
                 for a in e["actions"] for t in a["targets"]]
    assert m_targets == [ar.DETAILS, ar.CHART, ar.TABLE]
    assert [c["title"] for c in _w(new, ar.TABLE)["columnSettings"]][:3] == ["Day", "Rain %", "Rain mm"]
    assert ar.fix_interactions(new) == new  # idempotent


def test_align_adds_wbgt_and_heavy_rain_columns_once_chg1062():
    live = ar.fix_interactions(ar.rework_dashboard(OLD, WEBMAP))
    new = ar.align_with_email(live)
    cols = [c["fieldName"] for c in _w(new, ar.TABLE)["columnSettings"]]
    i = cols.index("temp_text")
    assert cols[i + 1:i + 3] == ["wbgt_text", "heavy_rain"] and cols.count("wbgt_text") == 1
    vf = _w(new, ar.TABLE)["dataSettings"]["valueFields"]
    assert vf == cols and vf[i + 1:i + 3] == ["wbgt_text", "heavy_rain"]   # the table draws columns in this order
    assert "Outdoor WBGT" in _w(new, ar.TABLE)["moreInfo"] and "Beaufort" in _w(new, ar.TABLE)["moreInfo"]
    assert ar.align_with_email(new) == new and ar.check_dashboard(new) == []
