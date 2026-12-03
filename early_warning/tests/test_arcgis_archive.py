"""Archive Dashboard (CHG-1033): date -> site -> 14 days, built from the live table and chart. No network."""
from __future__ import annotations

from early_warning import arcgis_archive as aa


def _live():
    def w(wid, kind):
        return {"id": wid + "-0000", "type": kind, "name": kind, "events": [{"type": "selectionChanged"}],
                "datasets": [{"name": "main", "dataSource": {"layerId": "reews_days"}, "orderByFields": ["OBJECTID ASC"]}]}
    return {"version": "5.2.0", "authoringApp": "ArcGIS Dashboards", "theme": {"id": "light"},
            "desktopView": {"header": {"title": "ReEWS", "subtitle": "x"},
                            "widgets": [w(aa.LIVE_CHART, "serialChartWidget"), w(aa.LIVE_TABLE, "tableWidget")]}}


def test_webmap_has_the_three_archive_tables_and_one_row_per_run_for_dates():
    wm = aa.webmap_json("https://x/FeatureServer/")
    t = {x["id"]: x for x in wm["tables"]}
    assert t[aa.DATES]["url"].endswith("/14") and t[aa.DATES]["layerDefinition"]["definitionExpression"] == "fc_order = 1"
    assert t[aa.SITES]["url"].endswith("/14") and t[aa.DAYS]["url"].endswith("/13") and wm["operationalLayers"] == []


def test_dashboard_chains_date_to_site_to_days_and_needs_a_selection():
    d = aa.dashboard_json(_live(), "WM")
    assert aa.check(d) == []
    dates, sites, chart, table = d["desktopView"]["widgets"]
    assert dates["datasets"][0]["dataSource"]["layerId"] == aa.DATES and dates["datasets"][0]["orderByFields"] == ["issued DESC"]
    date_targets = {t["targetId"].split("#")[0]: t for t in dates["events"][0]["actions"][0]["targets"]}
    assert set(date_targets) == {sites["id"], chart["id"], table["id"]}
    assert all(t["requiresSelection"] and t["fieldMap"][0]["sourceName"] == "run" for t in date_targets.values())
    site_targets = sites["events"][0]["actions"][0]["targets"]
    assert {t["targetId"].split("#")[0] for t in site_targets} == {chart["id"], table["id"]}
    assert all(t["fieldMap"][0]["sourceName"] == "site_id" for t in site_targets)
    for w in (chart, table):  # copies of the live widgets on the archive table, no live events, ids changed
        assert w["datasets"][0]["dataSource"] == {"type": "layerDataSource", "itemId": "WM", "layerId": aa.DAYS}
        assert w["events"] == [] and not w["id"].endswith("-0000")
    live = _live()
    aa.dashboard_json(live, "WM")
    assert live["desktopView"]["widgets"][0]["datasets"][0]["dataSource"] == {"layerId": "reews_days"}  # untouched


def test_archive_header_is_irt_nwfs_and_keeps_the_live_logo():
    live = _live()
    live["desktopView"]["header"].update({"backgroundImageURL": "https://x/logo/data",
                                          "normalBackgroundImagePlacement": "right"})
    h = aa.dashboard_json(live, "WM")["desktopView"]["header"]
    assert (h["title"], h["subtitle"]) == ("IRT NWFS", "Forecast archive")
    assert h["backgroundImageURL"] == "https://x/logo/data" and h["normalBackgroundImagePlacement"] == "right"
    assert aa.DASHBOARD_TITLE == "IRT NWFS: forecast archive"


def test_check_reports_unplaced_widgets_and_dangling_targets():
    d = aa.dashboard_json(_live(), "WM")
    d["desktopView"]["layout"]["rootElement"]["elements"].pop(0)
    d["desktopView"]["widgets"][1]["events"][0]["actions"][0]["targets"][0]["targetId"] = "gone#main"
    problems = aa.check(d)
    assert any("not placed" in p for p in problems) and any("missing widget gone" in p for p in problems)
