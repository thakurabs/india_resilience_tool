"""ReEWS forecast archive Dashboard: pick a forecast date, then a site, then see its 14 days (CHG-1033).

The nightly job appends every run to two tables of the ReEWS service (:mod:`early_warning.arcgis_forecast`):
13 ``forecast_archive`` (run x site x day) and 14 ``site_archive`` (run x site: headline, highest
rain chance in days 1-3, list order). This module builds, from those tables:

* a web map, "ReEWS archive data", holding three tables of the public view (no map layers):
  ``archive_dates`` (``site_archive`` limited to ``fc_order = 1``, so one row per forecast),
  ``archive_sites`` and ``archive_days``;
* a Dashboard, "IRT NWFS: forecast archive", with three steps left to right: the list of forecast
  dates (newest first; only dates that exist can be picked), the sites of the picked date (wettest
  first, with that day's headline), and the 14-day table and rain-chance chart of the picked site.
  The table and chart are copied from the live Dashboard so they read the same. Nothing is shown in
  a step until the step before it has a selection.

Dashboards cannot read files or grey out calendar days, so the date list stands in for a calendar.

Nothing is written without a flag. The dry run writes both JSON documents under
``<EWS_DATA_DIR>/arcgis/archive_<time>/``. ``--publish`` creates both items PRIVATE the first time
(or updates them, by id from ``config.ARCGIS_ITEMS``), so they can be checked before sharing.

Examples:
    python -m early_warning.arcgis_archive               # dry run
    python -m early_warning.arcgis_archive --publish     # create/update the private items
"""
from __future__ import annotations

import argparse
import copy
import json
import sys
import uuid
from datetime import datetime, timezone
from typing import Any

from .arcgis_publish import OUT_DIR
from .config import ARCGIS_ITEMS

WEBMAP_TITLE = "ReEWS archive data"
#: The Dashboard is "IRT NWFS" (user, 2026-12-03); the web map keeps ReEWS.
DASHBOARD_TITLE = "IRT NWFS: forecast archive"
SNIPPETS = {"archive_webmap": "Past ReEWS 14-day site forecasts: tables behind the archive Dashboard",
            "archive_dashboard": "Past IRT NWFS 14-day site forecasts: pick a forecast date, then a site"}
#: Header text, short so the right-hand logos (from the live Dashboard's header) do not overlap it on a
#: 390 px phone (preview 2026-12-03); logo and colours come from the live Dashboard's header.
HEADER_TITLE, HEADER_SUBTITLE = "IRT NWFS", "Forecast archive"
DATES, SITES, DAYS = "archive_dates", "archive_sites", "archive_days"
LIVE_CHART, LIVE_TABLE = "e04b29be", "4ff1b7e0"  # widget ids in the live Dashboard (copied, not changed)
MAX_RUNS = 2000  # the date list holds up to this many forecasts (about 5 years)

DATES_INFO = ("<p>Every forecast the daily job has issued, newest first. A date is the morning the "
              "bulletin went out (first forecast day, 05:30 IST). Pick one to see its sites.</p>")
SITES_INFO = "<p>The sites of the picked forecast, wettest first (highest probability of rain in its days 1-3).</p>"


def _id() -> str:
    return str(uuid.uuid4())


def webmap_json(view_url: str) -> dict:
    """A web map with the three archive tables of the public view and no map layers."""
    view_url = view_url.rstrip("/")
    return {
        "operationalLayers": [],
        "tables": [
            {"id": DATES, "title": "Forecast dates (site_archive, one row per run)", "url": f"{view_url}/14",
             "layerDefinition": {"definitionExpression": "fc_order = 1"}},
            {"id": SITES, "title": "Sites per forecast (site_archive)", "url": f"{view_url}/14"},
            {"id": DAYS, "title": "14-day forecasts (forecast_archive)", "url": f"{view_url}/13"},
        ],
        "baseMap": {"title": "Light Gray Canvas", "baseMapLayers": [{
            "id": "light_gray", "title": "Light Gray Canvas", "layerType": "ArcGISTiledMapServiceLayer",
            "url": "https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer",
            "visibility": True, "opacity": 1}]},
        "spatialReference": {"wkid": 102100, "latestWkid": 3857},
        "authoringApp": "early_warning.arcgis_archive", "authoringAppVersion": "1", "version": "2.29",
    }


def _dataset(webmap_id: str, layer: str, order_by: list[str], out_fields: list[str], max_features: int) -> list[dict]:
    return [{"type": "serviceDataset", "name": "main",
             "dataSource": {"type": "layerDataSource", "itemId": webmap_id, "layerId": layer},
             "groupByFields": [], "orderByFields": order_by, "statisticDefinitions": [], "maxFeatures": max_features,
             "outFields": out_fields + ["OBJECTID"], "returnDistinctValues": False,
             "allowSourceDownload": False, "allowSummaryDownload": False}]


def _filter(targets: list[tuple[str, str]]) -> dict:
    """A selection event filtering each (widget id, field) target; targets show nothing until selected."""
    return {"type": "selectionChanged", "actions": [{"type": "filter", "targets": [
        {"targetId": f"{wid}#main", "by": "whereClause", "requiresSelection": True,
         "fieldMap": [{"sourceName": field, "targetName": field}]} for wid, field in targets]}]}


def _copy_live(live: dict, prefix: str, webmap_id: str, new_id: str, order_by: list[str]) -> dict:
    w = copy.deepcopy(next(w for w in live["desktopView"]["widgets"] if w["id"].startswith(prefix)))
    w["id"] = new_id
    ds = w["datasets"][0]
    ds["dataSource"] = {"type": "layerDataSource", "itemId": webmap_id, "layerId": DAYS}
    ds["orderByFields"] = order_by
    w["events"] = []
    w["noDataState"] = {"text": "Pick a forecast date, then a site"}
    return w


def dashboard_json(live: dict, webmap_id: str) -> dict:
    """The archive Dashboard (live Dashboard's version, theme, table and chart)."""
    ids = {k: _id() for k in ("dates", "sites", "chart", "table")}
    dates = {"id": ids["dates"], "dashboardItemType": "widget", "type": "listWidget", "name": "Forecast dates",
             "title": "Forecast issued", "moreInfo": DATES_INFO, "noDataState": {"text": "No forecasts archived yet"},
             "noFilterState": {}, "focusModeEnabled": False, "selectionMode": "single", "iconType": "none",
             "showFilter": False, "text": "<p><strong>{field/issued}</strong></p>",
             "datasets": _dataset(webmap_id, DATES, ["issued DESC"], ["issued", "run"], MAX_RUNS),
             "events": [_filter([(ids["sites"], "run"), (ids["table"], "run"), (ids["chart"], "run")])]}
    sites = {"id": ids["sites"], "dashboardItemType": "widget", "type": "listWidget", "name": "Sites",
             "title": "Sites (wettest first)", "moreInfo": SITES_INFO, "noDataState": {"text": "Pick a forecast date"},
             "noFilterState": {}, "focusModeEnabled": False, "selectionMode": "single", "iconType": "none",
             "showFilter": True, "text": "<p><strong>{field/short_name}</strong> · {field/state}</p><p>{field/fc_headline}</p>",
             "datasets": _dataset(webmap_id, SITES, ["fc_order ASC"], ["site_id", "short_name", "state", "fc_headline",
                                                                      "fc_order", "run"], 100),
             "events": [_filter([(ids["table"], "site_id"), (ids["chart"], "site_id")])]}
    chart = _copy_live(live, LIVE_CHART, webmap_id, ids["chart"], ["day_no ASC"])
    table = _copy_live(live, LIVE_TABLE, webmap_id, ids["table"], ["day_no ASC"])
    header = dict(live["desktopView"]["header"], title=HEADER_TITLE, subtitle=HEADER_SUBTITLE)
    layout = {"type": "dockingLayout", "rootElement": {
        "type": "stackLayoutElement", "orientation": "col", "id": _id(), "width": 1, "height": 1, "elements": [
            {"type": "itemLayoutElement", "id": ids["dates"], "width": 0.16, "height": 1},
            {"type": "itemLayoutElement", "id": ids["sites"], "width": 0.26, "height": 1},
            {"type": "stackLayoutElement", "orientation": "row", "id": _id(), "width": 0.58, "height": 1, "elements": [
                {"type": "itemLayoutElement", "id": ids["chart"], "width": 1, "height": 0.42},
                {"type": "itemLayoutElement", "id": ids["table"], "width": 1, "height": 0.58}]}]}}
    out = {k: live[k] for k in ("version", "authoringApp", "authoringAppVersion", "maxPaginationRecords",
                                 "maxChartRecords", "timeZone", "theme", "numberPrefixOverrides") if k in live}
    out["desktopView"] = {"type": "desktopView", "layout": layout, "widgets": [dates, sites, chart, table],
                          "settings": {"allowElementResizing": False, "allowReset": True}, "header": header}
    out["elementMappings"] = {}
    return out


def check(d: dict) -> list[str]:
    """Problems in a built Dashboard (empty list = fine): every layout id has a widget and back."""
    widgets = {w["id"] for w in d["desktopView"]["widgets"]}

    def walk(node):
        yield from ([node["id"]] if node.get("type") == "itemLayoutElement" else [])
        for child in node.get("elements", []):
            yield from walk(child)
    placed = set(walk(d["desktopView"]["layout"]["rootElement"]))
    problems = [f"widget {w} not placed" for w in widgets - placed] + [f"layout id {i} has no widget" for i in placed - widgets]
    for w in d["desktopView"]["widgets"]:
        for e in w.get("events", []):
            for a in e["actions"]:
                for t in a["targets"]:
                    if t["targetId"].split("#")[0] not in widgets:
                        problems.append(f"{w['name']} targets missing widget {t['targetId']}")
    return problems


def _publish_item(gis, key: str, title: str, kind, data: dict) -> Any:
    from arcgis.gis import ItemProperties

    item = gis.content.get(ARCGIS_ITEMS[key]) if ARCGIS_ITEMS.get(key) else None
    if item is None:
        props = ItemProperties(title=title, item_type=kind, snippet=SNIPPETS[key], tags=["ReEWS", "archive"])
        item = gis.content.folders.get().add(props, text=json.dumps(data)).result()
        print(f"created {key}: {item.id} ({item.access}); add it to config.ARCGIS_ITEMS['{key}']")
    else:
        backup = OUT_DIR / f"archive_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}" / f"{key}_before.json"
        backup.parent.mkdir(parents=True, exist_ok=True)
        backup.write_text(json.dumps({"title": item.title, "snippet": item.snippet, "data": item.get_data()}, indent=1),
                          encoding="utf-8")
        if not item.update(item_properties={"title": title, "snippet": SNIPPETS[key]}, data=json.dumps(data)):
            raise RuntimeError(f"could not update {key} {item.id}")
        print(f"updated {key}: {item.id} ({item.access}) as '{title}'; backup {backup}")
    return item


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--publish", action="store_true", help="WRITE: create (private) or update the two items")
    args = parser.parse_args(argv)
    from arcgis.gis import ItemTypeEnum

    from .arcgis_publish import sign_in

    gis = sign_in()
    live = gis.content.get(ARCGIS_ITEMS["dashboard"]).get_data()
    view_url = gis.content.get(ARCGIS_ITEMS["view"]).url
    wm = webmap_json(view_url)
    out = OUT_DIR / f"archive_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
    out.mkdir(parents=True, exist_ok=True)
    (out / "webmap.json").write_text(json.dumps(wm, indent=1), encoding="utf-8")
    if not args.publish:
        d = dashboard_json(live, ARCGIS_ITEMS.get("archive_webmap") or "<webmap id>")
        (out / "dashboard.json").write_text(json.dumps(d, indent=1), encoding="utf-8")
        print(f"dry run: {out}; checks: {check(d) or 'ok'}; --publish creates/updates the private items")
        return 0
    wm_item = _publish_item(gis, "archive_webmap", WEBMAP_TITLE, ItemTypeEnum.WEB_MAP, wm)
    d = dashboard_json(live, wm_item.id)
    problems = check(d)
    if problems:
        raise RuntimeError(f"dashboard checks failed: {problems}")
    (out / "dashboard.json").write_text(json.dumps(d, indent=1), encoding="utf-8")
    db = _publish_item(gis, "archive_dashboard", DASHBOARD_TITLE, ItemTypeEnum.DASHBOARD, d)
    print(f"open: {gis.url}/apps/dashboards/{db.id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
