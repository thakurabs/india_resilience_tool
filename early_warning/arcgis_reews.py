"""ReEWS Dashboard rework and item rename (CHG-1018c).

Turns the heavy-rain alert Dashboard into the daily ReEWS forecast Dashboard, reusing its layout and
element ids:

* header: "IRT NWFS" (was "ReEWS" until 2026-12-03), subtitle about the daily 14-day forecast, and
  the [Resilience Actions | IRT] lockup at the right as the header background (``brand_header``,
  ``--upload-logo``);
* top left: the forecast status banner (a one-row list on ``run_status``) replaces the forecast-time
  text; the four priority-count indicators are removed and the site list takes their space;
* site list: ``forecast_sites``, wettest first (``fc_order``), name, state and the next-3-days line;
* selected site (Details): the ``forecast_sites`` pop-up;
* chart: chance of rain per day (%) for 14 days from ``forecast_days``;
* table: the 14-day forecast (rain chance, likely rain, timing, temperature, humidity, wind, drying);
* map: the same web map, whose site layer is now ``reews_sites`` (layer 12).

List and map clicks still filter the Details, chart and table by ``site_id``. With nothing
selected they show the first site in the list, because ``forecast_days`` is published in list order.

Item titles (ids unchanged, so links keep working): see ``NEW_TITLES``.

Nothing is written without a flag. The dry run writes the new web map and Dashboard JSON under
``<EWS_DATA_DIR>/arcgis/reews_<time>/`` with the current JSON beside it, and lists every write.
``--publish-webmap``, ``--publish-dashboard`` and ``--rename`` write (each needs approval) and back up
the item's current JSON first.

Examples:
    python -m early_warning.arcgis_reews                       # dry run
    python -m early_warning.arcgis_reews --publish-webmap      # web map only
"""
from __future__ import annotations

import argparse
import copy
import json
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .arcgis_publish import OUT_DIR, PROFILE
from .config import ARCGIS_ITEMS

#: Item titles. The Dashboard is "IRT NWFS" (user, 2026-12-03); the service and web map keep ReEWS.
NEW_TITLES = {"source": "ReEWS data", "view": "ReEWS data — public view", "webmap": "ReEWS map",
              "dashboard": "IRT NWFS: daily site forecast"}
NEW_SNIPPETS = {
    "source": "Daily 14-day forecast for Re Sustainability sites: editable source (organisation only)",
    "view": "Daily 14-day forecast for Re Sustainability sites: read-only public view",
    "webmap": "ReEWS map: sites by probability of rain in the next 3 days and the community within 5 km",
    "dashboard": "Daily 14-day rain, temperature, humidity, wind and drying forecast for Re Sustainability sites",
}
#: Short subtitle so the right-hand logos do not overlap it on a 390 px phone (user, 2026-12-03).
HEADER = {"title": "IRT NWFS", "subtitle": "14-day site forecasts"}
#: Header titles the reworked Dashboard has carried before (is_reworked must still recognise them).
PAST_HEADER_TITLES = ("ReEWS",)
#: Header logo (user, 2026-12-03): the email's partner lockup [Resilience Actions | IRT] at the RIGHT of
#: the header, as large as the header allows. The header's logo slot sits left and drew the wide lockup
#: too small (user test), so the lockup is the header's background image instead: right-aligned and
#: fitted to the header height (62 px with title and subtitle; preview 2026-12-03, about 54 px of logo).
#: The PNG carries its own transparent padding (top/bottom and right) and is about 3x display size,
#: so it stays sharp on high-density screens. It is a public ArcGIS Online image item
#: (config.ARCGIS_ITEMS["dashboard_logo"]), created or updated in place by --upload-logo.
LOGO_PX_H, LOGO_GAP_PX, LOGO_RULE_PX, LOGO_RULE = 144, 24, 3, (0xD9, 0xCF, 0xBF, 255)  # rule colour as in the email
LOGO_PAD_V_PX, LOGO_PAD_R_PX = 12, 36
HEADER_BACKGROUND = {"backgroundImageSizing": "fit-height", "normalBackgroundImagePlacement": "right",
                     "horizontalBackgroundImagePlacement": "middle"}
LOGO_TITLE = "IRT NWFS Dashboard logo (Resilience Actions | IRT)"
WEBMAP_SITES, WEBMAP_DAYS, WEBMAP_STATUS = "reews_sites", "reews_days", "reews_status"
OLD_SITES, OLD_DAILY = "ews_sites", "ews_daily"
LIST, DETAILS, CHART, TABLE, MAP, RICHTEXT = "f5bde729", "edb5b9e9", "e04b29be", "4ff1b7e0", "c6d8d919", "1d69a958"
INDICATOR_TYPE = "indicatorWidget"

#: Short headers so the columns are not cut off; the info button explains each one.
TABLE_COLUMNS = [("Day", "day_label"), ("Rain %", "rain_chance_pct"), ("Rain mm", "likely_rain"),
                 ("Timing", "rain_timing"), ("Max/min °C", "temp_text"), ("Humidity %", "rh_mean_pct"),
                 ("Wind km/h", "wind_text"), ("Drying", "drying")]
#: CHG-1062 columns, placed after the temperature column (added in place by align_with_email).
NEW_COLUMNS = [("Outdoor WBGT °C", "wbgt_text"), ("Heavy rain", "heavy_rain")]
#: Chart and table texts match the email's notes (CHG-1055, after CHG-1053/1054).
CHART_NAME, CHART_TITLE, CHART_SERIES = "Probability of rain", "Probability of rain per day (%)", "Probability of rain (%)"
CHART_INFO = ("<p>Probability of rain: the share of the 81 ensemble forecasts (50 ECMWF, 31 NOAA) giving at least "
              "2.5 mm of rain that day. Each day runs from 05:30 to 05:30 IST. Days 8-14 are an outlook and less "
              "certain.</p>")
TABLE_INFO = ("<p><b>Likely rain:</b> the likely range, the middle half of the ensemble forecasts. The number in brackets "
              "is the heavier rain possible: the wettest 1 in 10 ECMWF forecasts within 25 km of the site (NMEP; "
              "Schwartz &amp; Sobash, 2017), shown only when well above the likely range. <b>Rain timing:</b> parts of "
              "the day when at least half the ECMWF forecasts give 1 mm or more. <b>Drying:</b> potential drying condition, how strongly the weather dries wet ground "
              "and open surfaces, from the reference evapotranspiration (ET0, FAO-56): Low under 2 mm/day, "
              "Moderate 2–4, High 4–6, Very high 6 or more (proposed operational thresholds, not published "
              "universal ones). Rain does not change it; rainy days are marked rain likely. Temperature, humidity, wind "
              "and drying come from the ECMWF main forecast. Days 8-14 show rain and temperature only.</p>"
              "<p><b>Outdoor WBGT:</b> wet bulb globe temperature, the day's peak heat stress outdoors in the sun "
              "(temperature, humidity, wind and sunshine; Liljegren et al., 2008): Low under 25 °C, Moderate 25–28, "
              "High 28–30, Very high 30–32, Extreme 32 or more (ISO 7243 reference values; US military heat "
              "categories). Days 1-7. <b>Heavy rain:</b> a warning when the upper end of the "
              "likely rain reaches 64.5 mm (IMD heavy rain; very heavy from 115.6, extremely heavy from 204.5 mm); "
              "\"possible nearby\" when only the heavier-rain amount within 25 km does. <b>Wind</b> words follow "
              "the Beaufort scale.</p>")
STATUS_INFO = "<p>When the forecast was last updated, or a notice if today's update failed.</p>"


def _widget(widgets: list[dict], prefix: str) -> dict:
    hits = [w for w in widgets if w["id"].startswith(prefix)]
    if len(hits) != 1:
        raise ValueError(f"expected one Dashboard element with id {prefix}…, found {len(hits)}")
    return hits[0]


def _dataset(widget: dict, layer_id: str, order_by: list[str], out_fields: list[str], max_features: int) -> None:
    ds = widget["datasets"][0]
    ds["dataSource"]["layerId"] = layer_id
    ds.update({"orderByFields": order_by, "outFields": out_fields, "maxFeatures": max_features})
    ds.pop("filter", None)


def _remove_from_layout(node: dict, ids: set[str]) -> dict | None:
    """Drop layout elements whose id is in ``ids``; a stack left empty is dropped too."""
    if node.get("type") == "itemLayoutElement":
        return None if node["id"] in ids else node
    kids = [k for k in (_remove_from_layout(c, ids) for c in node.get("elements", [])) if k is not None]
    if "elements" in node and not kids:
        return None
    node = dict(node, elements=kids) if "elements" in node else node
    if "elements" in node:  # re-share the stack's space among what is left
        axis = "height" if node.get("orientation") == "row" else "width"
        total = sum(k[axis] for k in kids) or 1
        for k in kids:
            k[axis] = k[axis] / total
    return node


def _replace_in_layout(node: dict, old: str, new: str) -> None:
    if node.get("id") == old:
        node["id"] = new
    for c in node.get("elements", []):
        _replace_in_layout(c, old, new)


def rework_dashboard(old: dict, webmap_id: str, status_widget_id: str | None = None) -> dict:
    """The ReEWS Dashboard JSON from the alert Dashboard JSON (pure; the input is not changed)."""
    d = copy.deepcopy(old)
    view = d["desktopView"]
    widgets = view["widgets"]
    view["header"].update(HEADER)

    # status banner: a one-row list on run_status replaces the forecast-time rich text
    rich = _widget(widgets, RICHTEXT)
    list_w = _widget(widgets, LIST)
    status = copy.deepcopy(list_w)
    status.update({"id": status_widget_id or str(uuid.uuid4()), "name": "Forecast status", "selectionMode": "none",
                   "showFilter": False, "text": "<p><strong>{field/banner_text}</strong></p>", "events": [],
                   "moreInfo": STATUS_INFO, "noDataState": {"text": "Forecast status unavailable"}})
    status.pop("iconType", None)
    _dataset(status, WEBMAP_STATUS, ["OBJECTID DESC"], ["banner_text", "status", "OBJECTID"], 1)
    widgets[widgets.index(rich)] = status
    _replace_in_layout(view["layout"]["rootElement"], rich["id"], status["id"])

    # remove the four priority-count indicators
    gone = {w["id"] for w in widgets if w["type"] == INDICATOR_TYPE}
    view["widgets"] = widgets = [w for w in widgets if w["id"] not in gone]
    view["layout"]["rootElement"] = _remove_from_layout(view["layout"]["rootElement"], gone)

    # site list
    list_w = _widget(widgets, LIST)
    _dataset(list_w, WEBMAP_SITES, ["fc_order ASC"], ["fc_order", "short_name", "state", "fc_headline", "site_id"], 36)
    list_w["name"] = "Sites"
    list_w["text"] = "<p><strong>{field/short_name}</strong> · {field/state}</p><p>{field/fc_headline}</p>"

    details = _widget(widgets, DETAILS)
    _dataset(details, WEBMAP_SITES, ["fc_order ASC"], ["*"], 1)
    details["name"] = "Selected site"

    chart = _widget(widgets, CHART)
    _dataset(chart, WEBMAP_DAYS, ["OBJECTID ASC"], ["day_no", "chart_label", "rain_chance_pct", "OBJECTID"], 14)
    chart.update({"name": CHART_NAME, "title": CHART_TITLE, "moreInfo": CHART_INFO})
    cfg = chart["chartConfig"]
    value_axis = cfg["axes"][1]
    value_axis.update({"minimum": 0, "maximum": 100, "guides": []})
    bar = cfg["series"][0]
    bar.update({"id": "rain_chance_pct", "name": CHART_SERIES, "x": "chart_label", "y": "rain_chance_pct"})
    cfg["series"] = [bar]
    cfg["legend"]["visible"] = False

    table = _widget(widgets, TABLE)
    fields = [f for _t, f in TABLE_COLUMNS]
    _dataset(table, WEBMAP_DAYS, ["OBJECTID ASC"], fields + ["day_no", "OBJECTID"], 14)
    template = table["columnSettings"][0]
    table.update({"name": "14-day forecast", "title": "14-day forecast", "moreInfo": TABLE_INFO,
                  "dataSettings": {"type": "features", "valueFields": fields},
                  "columnSettings": [dict(template, title=t, fieldName=f) for t, f in TABLE_COLUMNS]})

    m = _widget(widgets, MAP)
    m["name"] = "ReEWS map"
    m["itemId"] = webmap_id
    for lyr in m.get("layers", []):
        if lyr["dataSource"].get("layerId") == OLD_SITES:
            lyr["dataSource"]["layerId"] = WEBMAP_SITES

    for w in widgets:  # every dataset now points at the web map's new layers
        for ds in w.get("datasets", []):
            ds["dataSource"]["itemId"] = webmap_id
    text = json.dumps(d)
    for stale in (OLD_SITES, OLD_DAILY):
        if f'"{stale}"' in text:
            raise ValueError(f"the reworked Dashboard still references {stale}")
    return d


def fix_interactions(d: dict) -> dict:
    """Clicks and table headers on a reworked Dashboard (CHG-1018c follow-up; pure, idempotent).

    Dashboards combines (AND) the list's and the map's selections, so a map click followed by a
    list click on another site left the panels empty. The list's filter action now also filters
    the map's site layer, which clears an earlier map selection. That filter matches on ``fc_run``
    (the forecast run, the same for every site), so all sites stay on the map and the map's
    "Initial view" shows every site again (a site_id filter left only the selected dot; user test,
    2026-11-26). The list's zoom only acts when a site is selected, so a second click on the same
    item does not zoom back out to India. Map clicks still open the pop-up and filter the panels.
    """
    d = copy.deepcopy(d)
    widgets = d["desktopView"]["widgets"]
    map_id = _widget(widgets, MAP)["id"]
    list_w = _widget(widgets, LIST)
    out_fields = list_w["datasets"][0]["outFields"]
    if "fc_run" not in out_fields:
        out_fields.append("fc_run")  # the map-layer filter's field must be in the list's data
    for event in list_w.get("events", []):
        for action in event.get("actions", []):
            if action["type"] == "filter":
                layer_target = f"{map_id}#{WEBMAP_SITES}"
                action["targets"] = [t for t in action["targets"] if t["targetId"] != layer_target]
                action["targets"].append({"targetId": layer_target, "by": "whereClause", "requiresSelection": False,
                                          "fieldMap": [{"sourceName": "fc_run", "targetName": "fc_run"}]})
            elif action["type"] in ("zoom", "flashGeometry"):
                for t in action["targets"]:
                    t["requiresSelection"] = True
    table = _widget(widgets, TABLE)
    fields = [f for _t, f in TABLE_COLUMNS]
    template = table["columnSettings"][0]
    table["columnSettings"] = [dict(template, title=t, fieldName=f) for t, f in TABLE_COLUMNS]
    table["dataSettings"]["valueFields"] = fields
    return d


def add_new_columns(table: dict) -> None:
    """Insert the NEW_COLUMNS after the temperature column if missing (idempotent; CHG-1062), and make
    sure the table's data carries their fields."""
    cols = table.setdefault("columnSettings", [])
    have = {c.get("fieldName") for c in cols}
    after = next((i for i, c in enumerate(cols) if c.get("fieldName") == "temp_text"), len(cols) - 1)
    template = cols[0] if cols else {}
    for k, (title, field) in enumerate(c for c in NEW_COLUMNS if c[1] not in have):
        cols.insert(after + 1 + k, dict(template, title=title, fieldName=field))
    # the table draws columns in valueFields order, so that list follows the column order too
    table.setdefault("dataSettings", {})["valueFields"] = [c["fieldName"] for c in cols]
    for ds in table.get("datasets", []):
        out = ds.get("outFields")
        if isinstance(out, list) and "*" not in out:
            out.extend(f for _t, f in NEW_COLUMNS if f not in out)


def align_with_email(d: dict) -> dict:
    """Chart and table wording as in the email (CHG-1055; pure, idempotent): "probability of rain",
    and the info texts that explain the bracketed heavier-rain amount and the drying detail."""
    d = copy.deepcopy(d)
    widgets = d["desktopView"]["widgets"]
    chart = _widget(widgets, CHART)
    chart.update({"name": CHART_NAME, "title": CHART_TITLE, "moreInfo": CHART_INFO})
    for s in chart["chartConfig"]["series"]:
        if s.get("y") == "rain_chance_pct":
            s["name"] = CHART_SERIES
    table = _widget(widgets, TABLE)
    table["moreInfo"] = TABLE_INFO
    add_new_columns(table)
    for col in table.get("columnSettings", []):   # the public table still has the long headers
        col["title"] = col.get("title", "").replace("Chance of rain", "Probability of rain")
    return d


def brand_header(d: dict, logo_url: str | None = None) -> dict:
    """The header title and subtitle from HEADER and, with ``logo_url``, the lockup as the header's
    right-aligned background image (pure, idempotent). Any image in the left logo slot is removed.
    Without ``logo_url`` the header's images are left as they are."""
    d = copy.deepcopy(d)
    header = d["desktopView"]["header"]
    header.update(HEADER)
    if logo_url:
        header.pop("logoImageURL", None)
        header.update({"backgroundImageURL": logo_url, "logoSize": "small", **HEADER_BACKGROUND})
    return d


def lockup_png(assets: Path | None = None) -> bytes:
    """The header lockup PNG: Resilience Actions logo, a hairline rule, the IRT logo, all LOGO_PX_H px
    high (the email's option A lockup, CHG-1057), with LOGO_PAD_V_PX transparent rows above and below
    and LOGO_PAD_R_PX transparent columns at the right, so the image keeps clear of the header's edge."""
    import io

    from PIL import Image

    assets = assets or Path(__file__).parent / "assets"
    logos = []
    for name in ("resilience_actions_logo.png", "irt_logo.png"):
        img = Image.open(assets / name).convert("RGBA")
        logos.append(img.resize((round(img.width * LOGO_PX_H / img.height), LOGO_PX_H), Image.LANCZOS))
    ra, irt = logos
    width = ra.width + 2 * LOGO_GAP_PX + LOGO_RULE_PX + irt.width
    out = Image.new("RGBA", (width + LOGO_PAD_R_PX, LOGO_PX_H + 2 * LOGO_PAD_V_PX), (0, 0, 0, 0))
    out.paste(ra, (0, LOGO_PAD_V_PX), ra)
    out.paste(Image.new("RGBA", (LOGO_RULE_PX, LOGO_PX_H), LOGO_RULE), (ra.width + LOGO_GAP_PX, LOGO_PAD_V_PX))
    out.paste(irt, (width - irt.width, LOGO_PAD_V_PX), irt)
    buf = io.BytesIO()
    out.save(buf, format="PNG", optimize=True)
    return buf.getvalue()


def is_reworked(d: dict) -> bool:
    """True for a Dashboard JSON that is already the reworked forecast Dashboard (so a rework is not
    applied twice). The header title may be the current one or an earlier one (PAST_HEADER_TITLES)."""
    view = d["desktopView"]
    return view["header"].get("title") in (HEADER["title"], *PAST_HEADER_TITLES) and not any(
        w["id"].startswith(RICHTEXT) or w["type"] == INDICATOR_TYPE for w in view["widgets"])


def _ids_in_layout(node: dict) -> set[str]:
    out = {node["id"]} if node.get("type") == "itemLayoutElement" else set()
    for c in node.get("elements", []):
        out |= _ids_in_layout(c)
    return out


def check_dashboard(d: dict) -> list[str]:
    """Problems in a Dashboard JSON: layout and widgets disagree, or a filter target is missing."""
    view = d["desktopView"]
    ids = {w["id"] for w in view["widgets"]}
    problems = []
    laid = _ids_in_layout(view["layout"]["rootElement"])
    if laid != ids:
        problems.append(f"layout/widgets differ: only in layout {sorted(laid - ids)}, only widgets {sorted(ids - laid)}")
    for w in view["widgets"] + [lyr for w in view["widgets"] for lyr in w.get("layers", [])]:
        for e in w.get("events", []):
            for a in e.get("actions", []):
                for t in a.get("targets", []):
                    if t["targetId"].split("#")[0] not in ids:
                        problems.append(f"{w.get('name', 'map layer')}: target {t['targetId']} missing")
    return problems


# ---------------------------------------------------------------- ArcGIS Online
def _backup(item, folder: Path, label: str) -> Path:
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{label}_before.json"
    path.write_text(json.dumps({"title": item.title, "snippet": item.snippet, "data": item.get_data()}, indent=1))
    return path


TEST_TITLE = "ReEWS TEST (private, do not share)"


def save_test_copy(gis, source_item, data: dict):
    """Create or update the owner's private test Dashboard (never shared) with ``data``."""
    me = gis.users.me.username
    hits = [i for i in gis.content.search(f'title:"{TEST_TITLE}" AND owner:{me}', item_type="Dashboard", max_items=5)
            if i.title == TEST_TITLE]
    if hits:
        item = hits[0]
        item.update(data=json.dumps(data))
    else:
        from arcgis.gis import ItemProperties, ItemTypeEnum

        props = ItemProperties(title=TEST_TITLE, item_type=ItemTypeEnum.DASHBOARD, tags=["ReEWS", "test"],
                               snippet="Private test copy of the ReEWS Dashboard", type_keywords=source_item.typeKeywords)
        item = gis.content.folders.get().add(item_properties=props, text=json.dumps(data)).result()
    if item.access != "private":
        raise RuntimeError(f"test Dashboard {item.id} is {item.access}, expected private")
    return item


def logo_url(gis, item_id: str) -> str:
    """The public URL of the logo image item (what the Dashboard header loads)."""
    return f"{gis.url}/sharing/rest/content/items/{item_id}/data"


def upload_logo(gis, png: bytes, folder: Path):
    """Create or update the public lockup image item (WRITE). Updates in place when
    config.ARCGIS_ITEMS["dashboard_logo"] is set, so the Dashboards' logo URL does not change."""
    from arcgis.gis import ItemProperties, ItemTypeEnum, SharingLevel

    folder.mkdir(parents=True, exist_ok=True)
    path = folder / "dashboard_lockup.png"
    path.write_bytes(png)
    item_id = ARCGIS_ITEMS.get("dashboard_logo")
    if item_id:
        item = gis.content.get(item_id)
        if item is None:
            raise RuntimeError(f"logo item {item_id} in config.ARCGIS_ITEMS not found")
        if not item.update(data=str(path)):
            raise RuntimeError(f"could not update logo item {item_id}")
    else:
        props = ItemProperties(title=LOGO_TITLE, item_type=ItemTypeEnum.IMAGE, tags=["IRT", "NWFS", "logo"],
                               snippet="Header logo of the IRT NWFS Dashboards: Resilience Actions and IRT")
        item = gis.content.folders.get().add(item_properties=props, file=str(path)).result()
        print(f"  created logo item {item.id}; add it to config.ARCGIS_ITEMS['dashboard_logo']")
    if item.access != "public":
        item.sharing.sharing_level = SharingLevel.EVERYONE  # the header image must load for anonymous visitors
    return item


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--publish-webmap", action="store_true", help="WRITE: replace the web map's data")
    parser.add_argument("--publish-dashboard", action="store_true", help="WRITE: replace the Dashboard's data")
    parser.add_argument("--rename", action="store_true", help="WRITE: retitle the four items (see NEW_TITLES)")
    parser.add_argument("--test-copy", action="store_true",
                        help="WRITE: create or update a PRIVATE test Dashboard with the new JSON (public one untouched)")
    parser.add_argument("--upload-logo", action="store_true",
                        help="WRITE: create or update the PUBLIC header logo image item (the lockup PNG)")
    args = parser.parse_args(argv)
    from arcgis.features import FeatureLayerCollection
    from arcgis.gis import GIS

    from .arcgis_webmap import VR_SYMBOLS, build_webmap

    gis = GIS(profile=PROFILE)
    items = {k: gis.content.get(v) for k, v in ARCGIS_ITEMS.items()}
    out = OUT_DIR / f"reews_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
    out.mkdir(parents=True, exist_ok=True)
    vr = json.loads(VR_SYMBOLS.read_text(encoding="utf-8"))["symbols"]
    webmap = build_webmap(FeatureLayerCollection.fromitem(items["view"]).url, vr)
    logo_item = None
    if args.upload_logo:
        logo_item = upload_logo(gis, lockup_png(), out)
        print(f"  done: logo item {logo_item.id} (access {logo_item.access}): {logo_url(gis, logo_item.id)}")
    logo_id = logo_item.id if logo_item else ARCGIS_ITEMS.get("dashboard_logo")
    old_dash = items["dashboard"].get_data()
    reworked = is_reworked(old_dash)
    # Public Dashboard: wording only (CHG-1055). The click fix (EWS-BUG-01) and short headers stay in
    # the private test copy until they are verified (user ruling 2026-11-26: fix before rollout).
    dash = align_with_email(old_dash if reworked else rework_dashboard(old_dash, items["webmap"].id))
    dash = brand_header(dash, logo_url(gis, logo_id) if logo_id else None)
    test_dash = fix_interactions(dash)
    changed = dash != old_dash
    problems = check_dashboard(dash)
    for name, data in (("webmap_new", webmap), ("dashboard_new", dash), ("dashboard_current", old_dash),
                       ("webmap_current", items["webmap"].get_data())):
        (out / f"{name}.json").write_text(json.dumps(data, indent=1), encoding="utf-8")
    print(f"JSON written to {out}; Dashboard check: {problems or 'ok'}")
    if problems:
        return 1
    writing = args.publish_webmap or args.publish_dashboard or args.rename or args.test_copy or args.upload_logo
    if not logo_id:
        print("  (no logo item yet: --upload-logo creates the public lockup image; the header gets the title only)")
    print("ArcGIS Online writes " + ("now:" if writing else "the flags would make (nothing sent):"))
    print(f"  - web map {items['webmap'].id}: replace data ({len(webmap['operationalLayers'])} layers, "
          f"tables {[t['id'] for t in webmap['tables']]}); site layer {WEBMAP_SITES} = layer 12")
    what = "rework + wording" if not reworked else "wording (probability, info texts) and header"
    print(f"  - Dashboard {items['dashboard'].id}: " + (f"replace data ({what})" if changed else "no change needed"))
    print(f"  - private test Dashboard '{TEST_TITLE}': create or update with the same JSON")
    for k, item in ((k, items[k]) for k in NEW_TITLES):
        if item.title != NEW_TITLES[k]:
            print(f"  - rename {k} {item.id}: '{item.title}' -> '{NEW_TITLES[k]}'")
    if args.publish_webmap:
        print(f"  backup: {_backup(items['webmap'], out, 'webmap')}")
        items["webmap"].update(item_properties={"snippet": NEW_SNIPPETS["webmap"]}, data=json.dumps(webmap))
        print("  done: web map")
    if args.test_copy:
        test = save_test_copy(gis, items["dashboard"], test_dash)
        print(f"  done: private test Dashboard {test.id} (access {test.access}): "
              f"{gis.url}/apps/dashboards/{test.id}")
    if args.publish_dashboard and changed:
        print(f"  backup: {_backup(items['dashboard'], out, 'dashboard')}")
        items["dashboard"].update(item_properties={"snippet": NEW_SNIPPETS["dashboard"]}, data=json.dumps(dash))
        print("  done: Dashboard")
    if args.rename:
        for k, item in ((k, items[k]) for k in NEW_TITLES):
            item.update(item_properties={"title": NEW_TITLES[k], "snippet": NEW_SNIPPETS[k]})
            print(f"  done: {k} is now '{gis.content.get(item.id).title}'")
    return 0


if __name__ == "__main__":
    sys.exit(main())
