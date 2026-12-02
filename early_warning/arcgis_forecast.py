"""ReEWS forecast tables for the ArcGIS Online service: schema and rows (CHG-1018b).

Adds to the existing hosted feature service (built by :mod:`early_warning.arcgis_publish`):

====  ==============  =====  ===============================================================
 id   name            kind   content
====  ==============  =====  ===============================================================
 10   forecast_days   table  one row per site and day, days 1-14 of :mod:`early_warning.bulletin`
 11   run_status      table  one row: the run shown, whether the last update worked, banner text
 12   forecast_sites  point  one point per site: name, state, unit type, next-3-days headline,
                             highest rain chance in days 1-3, list order, forecast run
====  ==============  =====  ===============================================================

The read-only public view gets the same two tables and the layer. Fields are not added to the old
layer 0 ``sites``: the public view blocks schema changes to the source layers it uses
(``sourceSchemaChangesAllowed: false``; adding fields there was refused on 2026-11-25), while new
layers and tables are allowed.

Nothing is written without a flag. Without flags the rows are built and written as CSV under
``<EWS_DATA_DIR>/arcgis/<run>/`` and every write a later step would make is listed.
``--check-live`` signs in read-only and lists exactly what the live service and view lack.
``--apply-schema`` makes the schema writes; ``--publish`` replaces the rows of the two tables and
the layer. Each needs separate approval (CHG-1018b steps 2-5).

Examples:
    python -m early_warning.arcgis_forecast --run 2026112412                 # dry run, CSV only
    python -m early_warning.arcgis_forecast --run 2026112412 --check-live    # read-only comparison
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .arcgis_publish import OUT_DIR, SERVICE_NAME, SERVICE_TITLE, _f, _layer_definition
from .bulletin import FULL_DAYS, IST, _drying_text, _num, _pct, _rain, bulletin_days, load_run, site_headline
from .config import ARCGIS_ITEMS, DATA_DIR
from .sites import Site, load_units

PUBLIC_VIEW_TITLE = f"{SERVICE_TITLE} — public view"
#: Hours after a run's time at which the next run's bulletin is expected (12 UTC run daily, ~06:00 IST).
NEXT_UPDATE_H = 24 + 12.5
STALE_AFTER_H = 30

FORECAST_DAY_FIELDS = [
    _f("site_id"), _f("short_name", alias="Site"), _f("state", alias="State"), _f("day_no", "int", "Day"),
    _f("outlook", "int", "Outlook day (8-14)"), _f("day_start", "date", "Day starts"), _f("day_end", "date", "Day ends"),
    _f("day_label", alias="Date"), _f("chart_label", alias="Day (chart)"),
    _f("rain_chance_pct", "float", "Chance of rain (%)"), _f("rain_low_mm", "float", "Likely rain, low (mm)"),
    _f("rain_high_mm", "float", "Likely rain, high (mm)"), _f("likely_rain", alias="Likely rain"),
    _f("rain_timing", alias="Rain timing"), _f("tmax_c", "float", "Max temperature (°C)"),
    _f("tmin_c", "float", "Min temperature (°C)"), _f("temp_text", alias="Max / min °C"),
    _f("rh_mean_pct", "float", "Humidity (%)"), _f("wind_kmh", "float", "Wind (km/h)"), _f("gust_kmh", "float", "Gust (km/h)"),
    _f("wind_from", alias="Wind from"), _f("wind_text", alias="Wind (gust) km/h, from"), _f("drying", alias="Drying"),
    _f("wbgt_max_c", "float", "Outdoor WBGT (°C)"), _f("wbgt_band", alias="Outdoor WBGT band"),
    _f("wbgt_text", alias="Outdoor WBGT °C"), _f("heavy_rain", alias="Heavy rain"), _f("beaufort", alias="Wind (Beaufort)"),
    _f("members", "int", "Forecasts used"), _f("ifs_members", "int", "ECMWF forecasts"),
    _f("gefs_members", "int", "NOAA forecasts"), _f("forecast_run", "date", "Forecast run"),
]
RUN_STATUS_FIELDS = [
    _f("run", alias="Run"), _f("forecast_run", "date", "Forecast run"), _f("issued", "date", "Bulletin prepared"),
    _f("status", alias="Status"), _f("status_message", alias="Status detail", length=1000),
    _f("banner_text", alias="Forecast status", length=500), _f("next_update", "date", "Next update expected"),
    _f("sites", "int", "Sites"), _f("days_per_site", "int", "Days per site"),
]
SITE_FORECAST_FIELDS = [
    _f("site_id"), _f("short_name", alias="Site"), _f("full_name", alias="Unit"), _f("state", alias="State"),
    _f("unit_type", alias="Unit type"), _f("fc_headline", alias="Next 3 days"),
    _f("fc_max_chance_3d", "float", "Highest chance of rain, days 1-3 (%)"), _f("fc_order", "int", "List order"),
    _f("fc_run", "date", "Forecast run"),
]
#: CHG-1033 archive: every run kept, compact columns (no member counts, no separate wind fields).
#: ``issued`` is the first forecast day (05:30 IST start; the morning the bulletin goes out) as
#: "YYYY-MM-DD Ddd", so a text sort is a date sort and the Dashboard can list the issue dates.
_ARCHIVE_KEYS = [_f("run", alias="Run", length=10), _f("issued", alias="Forecast issued", length=16),
                 _f("forecast_run", "date", "Forecast run")]
ARCHIVE_DAY_COLUMNS = ["site_id", "short_name", "state", "day_no", "outlook", "day_start", "day_label", "chart_label",
                       "rain_chance_pct", "rain_low_mm", "rain_high_mm", "likely_rain", "rain_timing", "tmax_c", "tmin_c",
                       "temp_text", "rh_mean_pct", "wind_text", "drying", "wbgt_text", "heavy_rain", "beaufort"]
ARCHIVE_SITE_COLUMNS = ["site_id", "short_name", "full_name", "state", "unit_type", "fc_headline", "fc_max_chance_3d",
                        "fc_order"]
_BY_NAME = {f["name"]: f for f in FORECAST_DAY_FIELDS + SITE_FORECAST_FIELDS}
FORECAST_ARCHIVE_FIELDS = _ARCHIVE_KEYS + [_BY_NAME[c] for c in ARCHIVE_DAY_COLUMNS]
SITE_ARCHIVE_FIELDS = _ARCHIVE_KEYS + [_BY_NAME[c] for c in ARCHIVE_SITE_COLUMNS]
#: (id, name, fields) of the tables this module adds.
TABLES = [(10, "forecast_days", FORECAST_DAY_FIELDS), (11, "run_status", RUN_STATUS_FIELDS),
          (13, "forecast_archive", FORECAST_ARCHIVE_FIELDS), (14, "site_archive", SITE_ARCHIVE_FIELDS)]
ARCHIVE_TABLES = ("forecast_archive", "site_archive")
#: (id, name, geometry, fields) of the point layer this module adds.
SITES_LAYER = (12, "forecast_sites", "esriGeometryPoint", SITE_FORECAST_FIELDS)


# ---------------------------------------------------------------- rows
def _ms(t: pd.Timestamp | datetime | None) -> int | None:
    if t is None or (isinstance(t, float) and np.isnan(t)) or pd.isna(t):
        return None
    return int(pd.Timestamp(t).timestamp() * 1000)


def _clean(v: Any) -> Any:
    if isinstance(v, (np.floating, float)):
        return None if not np.isfinite(v) else round(float(v), 2)
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.bool_, bool)):
        return int(v)
    return v


def _likely_rain_text(r) -> str:
    """Dashboard "Rain mm" as in the email (CHG-1055): the likely range, then the heavier-rain-possible
    amount in brackets when the email shows it, e.g. "0-9 mm (17)"."""
    from .bulletin_html import possible_mm

    n = possible_mm(r)
    return f"{_rain(r)} ({n:.0f})" if n else _rain(r)


def forecast_day_rows(days: pd.DataFrame, units: list[Site], run_time: pd.Timestamp,
                      order: dict[str, int] | None = None) -> list[dict]:
    """``forecast_days`` features (attributes only), in list order (``order``: site_id -> position,
    wettest first) then day order. A Dashboard chart or table with no site selected shows the first
    14 rows, i.e. the first site in the list."""
    by_id = {u.site_id: u for u in units}
    rows = []
    days = days.assign(_pos=days["site_id"].map(order or {}).fillna(10**6))
    for r in days.sort_values(["_pos", "site_id", "day_no"]).itertuples():
        u = by_id[r.site_id]
        full = r.day_no <= FULL_DAYS
        attrs = {
            "site_id": r.site_id, "short_name": u.label, "state": u.state, "day_no": r.day_no, "outlook": r.outlook,
            "day_start": _ms(r.day_start), "day_end": _ms(r.day_end),
            "day_label": r.day_start.tz_convert(IST).strftime("%a %d"),  # short: fits the Dashboard table
            "chart_label": f"{r.day_no} {r.day_start.tz_convert(IST):%a}",
            "rain_chance_pct": round(r.rain_chance * 100) if np.isfinite(r.rain_chance) else None,
            "rain_low_mm": r.rain_low_mm, "rain_high_mm": r.rain_high_mm, "likely_rain": _likely_rain_text(r),
            "rain_timing": (r.rain_timing or "-") if full else None, "tmax_c": r.tmax_c, "tmin_c": r.tmin_c,
            "temp_text": f"{_num(r.tmax_c)} / {_num(r.tmin_c)}",
            "rh_mean_pct": round(r.rh_mean_pct) if full and np.isfinite(r.rh_mean_pct) else None, "wind_kmh": r.wind_kmh if full else None,
            "gust_kmh": r.gust_kmh if full else None, "wind_from": r.wind_from if full else None,
            "wind_text": f"{_num(r.wind_kmh)} ({_num(r.gust_kmh)}) {r.wind_from or '-'}" if full else None,
            "drying": _drying_text(r) if full and r.drying else None,
            # CHG-1062: outdoor WBGT (days 1-7), heavy-rain tier (days 1-7) and Beaufort name (days 1-7)
            "wbgt_max_c": round(float(r.wbgt_max_c), 1) if full and _finite(getattr(r, "wbgt_max_c", None)) else None,
            "wbgt_band": getattr(r, "wbgt_band", None) if full and _finite(getattr(r, "wbgt_max_c", None)) else None,
            "wbgt_text": (f"{float(r.wbgt_max_c):.1f} {r.wbgt_band}" if full and _finite(getattr(r, "wbgt_max_c", None))
                          else None),
            "heavy_rain": _heavy_text(r) if full else None,
            "beaufort": getattr(r, "beaufort_name", None) if full else None,
            "members": r.members, "ifs_members": r.ifs_members,
            "gefs_members": r.gefs_members, "forecast_run": _ms(run_time)}
        rows.append({"attributes": {k: _clean(v) for k, v in attrs.items()}})
    return rows


def _finite(v) -> bool:
    try:
        return v is not None and bool(np.isfinite(float(v)))
    except (TypeError, ValueError):
        return False


def _heavy_text(r) -> str | None:
    """Dashboard heavy-rain text, as in the email: "Warning: very heavy, likely up to 130 mm" or
    "Possible nearby: up to 90 mm within 25 km" (CHG-1062)."""
    from .bulletin_html import heavy_tier

    tier, cls, mm = heavy_tier(r)
    if tier == "warning":
        return f"Warning: {str(cls).lower()}, likely up to {mm:.0f} mm"
    if tier == "nearby":
        return f"Possible nearby: up to {mm:.0f} mm within 25 km"
    return None


def site_rows(days: pd.DataFrame, units: list[Site], run_time: pd.Timestamp) -> dict[str, dict]:
    """site_id -> the four ``fc_*`` values; list order puts the highest rain chance in days 1-3 first."""
    out = []
    for u in units:
        headline, top = site_headline(days[days["site_id"] == u.site_id])
        out.append({"site_id": u.site_id, "state": u.state, "label": u.label, "fc_headline": headline,
                    "fc_max_chance_3d": top * 100 if np.isfinite(top) else None, "fc_run": _ms(run_time)})
    out.sort(key=lambda s: (-(s["fc_max_chance_3d"] if s["fc_max_chance_3d"] is not None else -1), s["state"], s["label"]))
    return {s["site_id"]: {"fc_headline": s["fc_headline"], "fc_max_chance_3d": _clean(s["fc_max_chance_3d"]),
                           "fc_order": i + 1, "fc_run": s["fc_run"]} for i, s in enumerate(out)}


def site_features(days: pd.DataFrame, units: list[Site], run_time: pd.Timestamp) -> list[dict]:
    """``forecast_sites`` point features in list order (wettest days 1-3 first)."""
    fc = site_rows(days, units, run_time)
    by_id = {u.site_id: u for u in units}
    feats = [{"geometry": {"x": round(by_id[sid].longitude, 6), "y": round(by_id[sid].latitude, 6),
                           "spatialReference": {"wkid": 4326}},
              "attributes": {"site_id": sid, "short_name": by_id[sid].label, "full_name": by_id[sid].site_name,
                             "state": by_id[sid].state, "unit_type": by_id[sid].unit_type or None, **v}}
             for sid, v in fc.items()]
    return sorted(feats, key=lambda f: f["attributes"]["fc_order"])


def run_status_row(run: str, status: str, message: str = "", n_sites: int = 0, days_per_site: int = 0,
                   now: datetime | None = None, shown_run: str | None = None) -> dict:
    """The single ``run_status`` feature. ``status`` is ``ok`` or ``failed``; on failure ``shown_run``
    is the older run still on the Dashboard (None if none)."""
    if status not in ("ok", "failed"):
        raise ValueError("status must be 'ok' or 'failed'")
    now = now or datetime.now(timezone.utc)
    shown = run if status == "ok" else shown_run
    shown_time = pd.to_datetime(shown, format="%Y%m%d%H").tz_localize("UTC") if shown else None
    run_time = pd.to_datetime(run, format="%Y%m%d%H").tz_localize("UTC")
    next_update = run_time + pd.Timedelta(hours=NEXT_UPDATE_H)
    fmt = lambda t: t.tz_convert(IST).strftime("%a %d %b, %H:%M IST")
    if status == "ok":
        banner = f"Forecast updated {fmt(pd.Timestamp(now))}. Next update expected about {fmt(next_update)}."
    else:
        banner = ("Today's forecast update failed. "
                  + (f"Showing the forecast run of {fmt(shown_time)}." if shown_time is not None else "No forecast is shown."))
    attrs = {"run": run, "forecast_run": _ms(shown_time), "issued": _ms(now), "status": status,
             "status_message": message[:1000] or None, "banner_text": banner, "next_update": _ms(next_update),
             "sites": n_sites, "days_per_site": days_per_site}
    return {"attributes": attrs}


def issued_label(run: str) -> str:
    """The issue date of a run's bulletin: its first full forecast day in IST, e.g. "2026-11-27 Fri"."""
    run_time = pd.to_datetime(run, format="%Y%m%d%H").tz_localize("UTC")
    day1 = (run_time + pd.Timedelta(days=1)).normalize().tz_convert(IST)  # 00 UTC next day = 05:30 IST
    return day1.strftime("%Y-%m-%d %a")


def archive_rows(run: str, day_rows: list[dict], site_feats: list[dict]) -> tuple[list[dict], list[dict]]:
    """(``forecast_archive`` rows, ``site_archive`` rows) of one run from the rows just published."""
    keys = {"run": run, "issued": issued_label(run),
            "forecast_run": _ms(pd.to_datetime(run, format="%Y%m%d%H").tz_localize("UTC"))}
    days = [{"attributes": {**keys, **{c: r["attributes"].get(c) for c in ARCHIVE_DAY_COLUMNS}}} for r in day_rows]
    sites = [{"attributes": {**keys, **{c: f["attributes"].get(c) for c in ARCHIVE_SITE_COLUMNS}}} for f in site_feats]
    return days, sites


def _replace_run(layer, rows: list[dict], run: str, name: str, batch: int = 1000) -> int:
    """Delete this run's rows, add the new ones, and return the run's row count read back."""
    if not run.isdigit():
        raise ValueError(f"bad run id {run!r}")
    from .arcgis_publish import only_known_fields

    rows = only_known_fields(layer, rows, name)
    res = layer.delete_features(where=f"run = '{run}'")
    failed = [r for r in (res or {}).get("deleteResults", []) if not r.get("success")]
    if failed:
        raise RuntimeError(f"{name}: {len(failed)} rows of run {run} could not be deleted")
    for start in range(0, len(rows), batch):
        chunk = rows[start:start + batch]
        bad = [r for r in layer.edit_features(adds=chunk).get("addResults", []) if not r.get("success")]
        if bad:
            raise RuntimeError(f"{name}: {len(bad)} of {len(chunk)} adds failed, first: {bad[0]}")
    n = int(layer.query(where=f"run = '{run}'", return_count_only=True))
    if n != len(rows):
        raise RuntimeError(f"{name}: run {run} holds {n} rows after the append, expected {len(rows)}")
    return n


def append_archive(gis, run: str, days: list[dict], sites: list[dict]) -> dict[str, int]:
    """Add one run to the archive tables (a rerun of the same run replaces its rows); returns row counts."""
    parts = _sublayers(gis)
    return {"forecast_archive": _replace_run(parts["forecast_archive"], days, run, "forecast_archive"),
            "site_archive": _replace_run(parts["site_archive"], sites, run, "site_archive")}


# ---------------------------------------------------------------- schema
def _table_definition(lid: int, name: str, fields: list[dict]) -> dict:
    return {"id": lid, "name": name, "type": "Table", "objectIdField": "OBJECTID",
            "fields": [{"name": "OBJECTID", "type": "esriFieldTypeOID", "alias": "OBJECTID", "nullable": False,
                        "editable": False}] + fields,
            "capabilities": "Query,Create,Delete,Update,Editing", "hasAttachments": False,
            "displayField": fields[1]["name"]}


def _view_definition(lid: int, name: str, geometry: str | None = None) -> dict:
    d = {"id": lid, "name": name, "type": "Table" if geometry is None else "Feature Layer",
         "adminLayerInfo": {"viewLayerDefinition": {"sourceServiceName": SERVICE_NAME, "sourceLayerId": lid,
                                                    "sourceLayerFields": "*"}}}
    if geometry is not None:
        d["geometryType"] = geometry
    return d


def schema_writes(state: dict | None) -> list[tuple[str, str, Any]]:
    """(target, description, payload) for every schema write still needed.

    ``state`` is what :func:`live_state` read: ``source_tables``, ``source_layers``, ``view_tables``
    and ``view_layers`` (names). None means unknown: every write is listed as conditional.
    """
    unknown = state is None
    s = state or {"source_tables": set(), "source_layers": set(), "view_tables": set(), "view_layers": set()}
    cond = "IF MISSING: " if unknown else ""
    lid, lname, geom, fields = SITES_LAYER
    writes = []
    src_tables = [t for t in TABLES if t[1] not in s["source_tables"]]
    src_layer = lname not in s["source_layers"]
    if src_tables or src_layer:
        names = [f"{i}:{n}" for i, n, _ in src_tables] + ([f"{lid}:{lname} (points)"] if src_layer else [])
        writes.append(("source", cond + "add " + ", ".join(names) + f" to '{SERVICE_TITLE}'",
                       {"tables": [_table_definition(*t) for t in src_tables],
                        "layers": [_layer_definition(lid, lname, geom, fields)] if src_layer else []}))
    view_tables = [t for t in TABLES if t[1] not in s["view_tables"]]
    view_layer = lname not in s["view_layers"]
    if view_tables or view_layer:
        names = [f"{i}:{n}" for i, n, _ in view_tables] + ([f"{lid}:{lname} (points)"] if view_layer else [])
        writes.append(("view", cond + "add " + ", ".join(names) + f" to '{PUBLIC_VIEW_TITLE}' (all source fields, "
                       "read-only)", {"tables": [_view_definition(i, n) for i, n, _ in view_tables],
                                      "layers": [_view_definition(lid, lname, geom)] if view_layer else []}))
    return writes


#: Tables whose existing schema gets new fields added in place (CHG-1062): name -> field list.
FIELD_TABLES = {"forecast_days": FORECAST_DAY_FIELDS, "forecast_archive": FORECAST_ARCHIVE_FIELDS}


def missing_fields(gis) -> dict[str, dict[str, list[str]]]:
    """Read-only: {"source"|"view": {table: [field names the table lacks]}} for FIELD_TABLES."""
    out = {}
    for key, title in (("source", SERVICE_TITLE), ("view", PUBLIC_VIEW_TITLE)):
        _item, flc = _find(gis, title)
        tables = {t.properties.name: t for t in flc.tables}
        out[key] = {}
        for name, fields in FIELD_TABLES.items():
            if name in tables:
                have = {f["name"] for f in tables[name].properties.fields}
                lack = [f["name"] for f in fields if f["name"] not in have]
                if lack:
                    out[key][name] = lack
    return out


def apply_fields(gis, backup_dir: Path | None = None) -> dict[str, dict[str, list[str]]]:
    """WRITE: add the missing FIELD_TABLES fields to the source tables and show them in the public view.

    A source with hosted views refuses schema changes while its ``sourceSchemaChangesAllowed`` is false
    ("Schema changes are not allowed for service"; production was false on 2 Dec 2026). Steps, tested
    on a throwaway service with a view first: save the current definitions to ``backup_dir``; set
    ``sourceSchemaChangesAllowed`` true if needed; add the fields to the source tables; put the setting
    back to its original value; add the new fields to the view tables (``visible: true``), since a view
    does not pick up fields added to its source on its own. Returns ``missing_fields`` read back after."""
    _item, flc = _find(gis, SERVICE_TITLE)
    _vitem, vflc = _find(gis, PUBLIC_VIEW_TITLE)
    if backup_dir is not None:
        backup_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        snap = {"service": dict(flc.properties), "view": dict(vflc.properties),
                "source_tables": {t.properties.name: dict(t.properties) for t in flc.tables},
                "view_tables": {t.properties.name: dict(t.properties) for t in vflc.tables}}
        (backup_dir / f"schema_before_{stamp}.json").write_text(json.dumps(snap, indent=1, default=str), encoding="utf-8")
    lacking = missing_fields(gis)
    if lacking["source"]:
        allowed = flc.properties.get("sourceSchemaChangesAllowed")
        if allowed is False:
            if not flc.manager.update_definition({"sourceSchemaChangesAllowed": True}).get("success"):
                raise RuntimeError("could not allow schema changes on the source service")
            print("  sourceSchemaChangesAllowed: false -> true (temporarily)")
        try:
            tables = {t.properties.name: t for t in _find(gis, SERVICE_TITLE)[1].tables}
            for name, lack in lacking["source"].items():
                defs = [f for f in FIELD_TABLES[name] if f["name"] in lack]
                res = tables[name].manager.add_to_definition({"fields": defs})
                if not res.get("success"):
                    raise RuntimeError(f"adding {lack} to {name}: {res}")
                print(f"  added to source {name}: {lack}")
        finally:
            if allowed is False:
                res = _find(gis, SERVICE_TITLE)[1].manager.update_definition({"sourceSchemaChangesAllowed": False})
                print(f"  sourceSchemaChangesAllowed restored to false: {res.get('success')}")
    view_lack = missing_fields(gis)["view"]
    if view_lack:
        vtables = {t.properties.name: t for t in _find(gis, PUBLIC_VIEW_TITLE)[1].tables}
        for name, lack in view_lack.items():
            res = vtables[name].manager.update_definition({"fields": [{"name": n, "visible": True} for n in lack]})
            if not res.get("success"):
                raise RuntimeError(f"showing {lack} in view {name}: {res}")
            print(f"  shown in view {name}: {lack}")
    after = missing_fields(gis)
    if after["source"] or after["view"]:
        raise RuntimeError(f"still missing after the update: {after}")
    return after


def _find(gis, title: str):
    """The source service or the public view, by item id (titles change with the ReEWS rename)."""
    from arcgis.features import FeatureLayerCollection

    item = gis.content.get(ARCGIS_ITEMS["source" if title == SERVICE_TITLE else "view"])
    if item is None:
        raise RuntimeError(f"item for {title!r} not found")
    return item, FeatureLayerCollection.fromitem(item)


def live_state(gis) -> dict:
    """Read-only: table and layer names of the source service and the public view."""
    out = {}
    for key, title in (("source", SERVICE_TITLE), ("view", PUBLIC_VIEW_TITLE)):
        _item, flc = _find(gis, title)
        out[f"{key}_tables"] = {t.properties.name for t in flc.tables}
        out[f"{key}_layers"] = {lyr.properties.name for lyr in flc.layers}
    return out


def apply_schema(gis) -> list[str]:
    """Make the schema writes still needed (source first, then view) and confirm by reading back."""
    done = []
    for target in ("source", "view"):
        for t, desc, payload in schema_writes(live_state(gis)):
            if t != target:
                continue
            _item, flc = _find(gis, SERVICE_TITLE if target == "source" else PUBLIC_VIEW_TITLE)
            payload = {k: v for k, v in payload.items() if v}
            res = flc.manager.add_to_definition(payload)
            if not res.get("success"):
                raise RuntimeError(f"{desc}: {res}")
            done.append(desc)
    remaining = schema_writes(live_state(gis))
    if remaining:
        raise RuntimeError(f"schema still incomplete: {[d for _t, d, _p in remaining]}")
    return done


def build_rows(run: str, days: pd.DataFrame, units: list[Site],
               now: datetime | None = None) -> tuple[list[dict], dict, list[dict]]:
    """(``forecast_days`` rows, ``run_status`` row with status ok, ``forecast_sites`` points) of one run."""
    run_time = pd.to_datetime(run, format="%Y%m%d%H").tz_localize("UTC")
    site_feats = site_features(days, units, run_time)
    order = {f["attributes"]["site_id"]: f["attributes"]["fc_order"] for f in site_feats}
    day_rows = forecast_day_rows(days, units, run_time, order)
    status = run_status_row(run, "ok", n_sites=int(days["site_id"].nunique()),
                            days_per_site=int(days.groupby("site_id").size().min()), now=now)
    return day_rows, status, site_feats


def _sublayers(gis) -> dict[str, Any]:
    """Name -> layer or table of the source service."""
    _item, flc = _find(gis, SERVICE_TITLE)
    return {x.properties.name: x for x in list(flc.tables) + list(flc.layers)}


def publish_rows(gis, days_rows: list[dict], status_row: dict, site_feats: list[dict]) -> None:
    """Replace the rows of table 10, layer 12 and then table 11 in the source service.

    ``run_status`` goes last (CHG-1019), so the banner only reports the new run once its rows are in.
    """
    from .arcgis_publish import _replace_rows

    parts = _sublayers(gis)
    _replace_rows(parts["forecast_days"], days_rows, "forecast_days")
    _replace_rows(parts[SITES_LAYER[1]], site_feats, SITES_LAYER[1])
    _replace_rows(parts["run_status"], [status_row], "run_status")


def read_counts(gis) -> dict[str, int]:
    """Row counts of ``forecast_days``, ``forecast_sites`` and ``run_status`` in the source service."""
    parts = _sublayers(gis)
    return {name: int(parts[name].query(where="1=1", return_count_only=True))
            for name in ("forecast_days", SITES_LAYER[1], "run_status")}


def shown_run(gis) -> str | None:
    """The run the Dashboard shows now (YYYYMMDDHH), from the ``run_status`` row; None if none."""
    rows = _sublayers(gis)["run_status"].query(where="1=1", out_fields="run,status,forecast_run").features
    if not rows:
        return None
    a = rows[0].attributes
    if a.get("status") == "ok" and a.get("run"):
        return str(a["run"])
    ms = a.get("forecast_run")  # after a failure: the older run still shown
    return pd.Timestamp(ms, unit="ms", tz="UTC").strftime("%Y%m%d%H") if ms else None


def publish_failure(gis, run: str, message: str) -> str | None:
    """Set ``run_status`` to failed for ``run``, naming the run still shown; returns that run.

    Only table 11 is written: the forecast rows of the last good run stay as they are.
    """
    from .arcgis_publish import _replace_rows

    shown = shown_run(gis)
    _replace_rows(_sublayers(gis)["run_status"], [run_status_row(run, "failed", message, shown_run=shown)], "run_status")
    return shown


# ---------------------------------------------------------------- driver
def write_csv(path: Path, fields: list[dict], rows: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=[f["name"] for f in fields])
        w.writeheader()
        w.writerows(r["attributes"] for r in rows)
    return path


def write_local(run: str, day_rows: list[dict], status: dict, site_feats: list[dict], out_dir: Path = OUT_DIR) -> list[Path]:
    """CSV copies of the three tables under ``<out_dir>/<run>/``."""
    out = out_dir / run
    return [write_csv(out / "forecast_days.csv", FORECAST_DAY_FIELDS, day_rows),
            write_csv(out / "run_status.csv", RUN_STATUS_FIELDS, [status]),
            write_csv(out / "forecast_sites.csv", SITE_FORECAST_FIELDS, site_feats)]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", required=True, help="forecast run YYYYMMDDHH")
    parser.add_argument("--check-live", action="store_true", help="sign in read-only and list what the service lacks")
    parser.add_argument("--apply-schema", action="store_true", help="WRITE: add the tables and fields (CHG-1018b)")
    parser.add_argument("--publish", action="store_true", help="WRITE: replace table rows and update site fields")
    parser.add_argument("--apply-fields", action="store_true",
                        help="WRITE: add the CHG-1062 fields (WBGT, heavy rain, Beaufort) to forecast_days and forecast_archive")
    parser.add_argument("--archive", action="store_true",
                        help="WRITE: add this run to the archive tables 13/14 (replaces the run's rows if present; CHG-1033)")
    args = parser.parse_args(argv)
    units = load_units()
    days = bulletin_days(load_run(args.run), units)
    if days.empty:
        parser.error(f"run {args.run}: no bulletin could be built")
    day_rows, status, site_feats = build_rows(args.run, days, units)
    written = write_local(args.run, day_rows, status, site_feats)
    print(f"run {args.run}: {len(day_rows)} forecast_days rows, {len(site_feats)} sites; local copies: "
          + ", ".join(str(p) for p in written))
    state = None
    gis = None
    if args.check_live or args.apply_schema or args.apply_fields or args.publish or args.archive:
        from .arcgis_publish import sign_in

        gis = sign_in()
        state = live_state(gis)
        print(f"read live schema as {gis.users.me.username}: source {sorted(state['source_layers'] | state['source_tables'])}; "
              f"view {sorted(state['view_layers'] | state['view_tables'])}")
    print("Schema writes " + ("now:" if args.apply_schema else "still needed (nothing sent):"))
    for _t, desc, _p in schema_writes(state) or [("", "none", None)]:
        print("  - " + desc)
    print("Row writes " + ("now:" if args.publish else "a --publish would make (nothing sent):"))
    print(f"  - table 10 forecast_days: delete all rows, add {len(day_rows)}")
    print(f"  - layer 12 forecast_sites: delete all rows, add {len(site_feats)} points")
    print("  - table 11 run_status: delete all rows, add 1 (last, so the banner changes after the data)")
    if gis is not None:
        print(f"Fields missing (read-only check): {missing_fields(gis)}")
    if args.apply_fields:
        after = apply_fields(gis, backup_dir=DATA_DIR / "arcgis" / "schema_backups")
        print(f"  fields missing after the update: {after}")
    if args.apply_schema:
        for d in apply_schema(gis):
            print(f"  done: {d}")
    if args.publish:
        publish_rows(gis, day_rows, status, site_feats)
    if args.archive:
        a_days, a_sites = archive_rows(args.run, day_rows, site_feats)
        print(f"  archived run {args.run}: {append_archive(gis, args.run, a_days, a_sites)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
