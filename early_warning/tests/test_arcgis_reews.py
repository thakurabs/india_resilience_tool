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
    assert new["desktopView"]["header"]["title"] == "ReEWS"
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


def test_map_layer_and_rename_titles():
    new = ar.rework_dashboard(OLD, WEBMAP)
    m = _w(new, ar.MAP)
    assert [l["dataSource"]["layerId"] for l in m["layers"]] == ["reews_sites"] and m["itemId"] == WEBMAP
    assert set(ar.NEW_TITLES) == {"source", "view", "webmap", "dashboard"}
    assert all(t.startswith("ReEWS") for t in ar.NEW_TITLES.values())


def test_rework_is_recognised_and_not_applied_twice():
    new = ar.rework_dashboard(OLD, WEBMAP)
    assert not ar.is_reworked(OLD) and ar.is_reworked(new)
    with pytest.raises(ValueError):
        ar.rework_dashboard(new, WEBMAP)  # main() checks is_reworked first, so this is never reached
