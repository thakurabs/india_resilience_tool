"""ReEWS forecast tables for the ArcGIS Online service: schema and rows (CHG-1018b).

Adds to the existing hosted feature service (built by :mod:`early_warning.arcgis_publish`):

====  ==============  =====  ===============================================================
 id   name            kind   content
====  ==============  =====  ===============================================================
 10   forecast_days   table  one row per site and day, days 1-14 of :mod:`early_warning.bulletin`
 11   run_status      table  one row: the run shown, whether the last update worked, banner text
 0    sites (fields)  layer  ``fc_headline``, ``fc_max_chance_3d``, ``fc_order``, ``fc_run`` on the
                             existing site points (other fields untouched)
====  ==============  =====  ===============================================================

The read-only public view gets the same two tables and four fields. The view's layers are defined
as all source fields (``sourceLayerFields: "*"``) with ``sourceSchemaChangesAllowed: false``, so new
source fields are checked on the view after the change and added there if absent.

Nothing is written without a flag. Without flags the rows are built and written as CSV under
``<EWS_DATA_DIR>/arcgis/<run>/`` and every write a later step would make is listed.
``--check-live`` signs in read-only and lists exactly what the live service and view lack.
``--apply-schema`` makes the schema writes; ``--publish`` replaces the rows of the two tables and
updates the four site fields. Each needs separate approval (CHG-1018b steps 2-5).

Examples:
    python -m early_warning.arcgis_forecast --run 2026112412                 # dry run, CSV only
    python -m early_warning.arcgis_forecast --run 2026112412 --check-live    # read-only comparison
"""
from __future__ import annotations

import argparse
import csv
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .arcgis_publish import BATCH, OUT_DIR, PROFILE, SERVICE_NAME, SERVICE_TITLE, _f
from .bulletin import FULL_DAYS, IST, _num, _pct, _rain, bulletin_days, load_run, site_headline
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
    _f("fc_headline", alias="Next 3 days"), _f("fc_max_chance_3d", "float", "Highest chance of rain, days 1-3 (%)"),
    _f("fc_order", "int", "List order"), _f("fc_run", "date", "Forecast run"),
]
#: (id, name, fields) of the tables this module adds.
TABLES = [(10, "forecast_days", FORECAST_DAY_FIELDS), (11, "run_status", RUN_STATUS_FIELDS)]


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


def forecast_day_rows(days: pd.DataFrame, units: list[Site], run_time: pd.Timestamp) -> list[dict]:
    """``forecast_days`` features (attributes only), in site then day order."""
    by_id = {u.site_id: u for u in units}
    rows = []
    for r in days.sort_values(["site_id", "day_no"]).itertuples():
        u = by_id[r.site_id]
        full = r.day_no <= FULL_DAYS
        attrs = {
            "site_id": r.site_id, "short_name": u.label, "state": u.state, "day_no": r.day_no, "outlook": r.outlook,
            "day_start": _ms(r.day_start), "day_end": _ms(r.day_end), "day_label": r.day_label,
            "chart_label": f"{r.day_no} {r.day_start.tz_convert(IST):%a}",
            "rain_chance_pct": r.rain_chance * 100 if np.isfinite(r.rain_chance) else None,
            "rain_low_mm": r.rain_low_mm, "rain_high_mm": r.rain_high_mm, "likely_rain": _rain(r),
            "rain_timing": (r.rain_timing or "-") if full else None, "tmax_c": r.tmax_c, "tmin_c": r.tmin_c,
            "temp_text": f"{_num(r.tmax_c)} / {_num(r.tmin_c)}",
            "rh_mean_pct": r.rh_mean_pct if full else None, "wind_kmh": r.wind_kmh if full else None,
            "gust_kmh": r.gust_kmh if full else None, "wind_from": r.wind_from if full else None,
            "wind_text": f"{_num(r.wind_kmh)} ({_num(r.gust_kmh)}) {r.wind_from or '-'}" if full else None,
            "drying": r.drying if full else None, "members": r.members, "ifs_members": r.ifs_members,
            "gefs_members": r.gefs_members, "forecast_run": _ms(run_time)}
        rows.append({"attributes": {k: _clean(v) for k, v in attrs.items()}})
    return rows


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


# ---------------------------------------------------------------- schema
def _table_definition(lid: int, name: str, fields: list[dict]) -> dict:
    return {"id": lid, "name": name, "type": "Table", "objectIdField": "OBJECTID",
            "fields": [{"name": "OBJECTID", "type": "esriFieldTypeOID", "alias": "OBJECTID", "nullable": False,
                        "editable": False}] + fields,
            "capabilities": "Query,Create,Delete,Update,Editing", "hasAttachments": False,
            "displayField": fields[1]["name"]}


def _view_table_definition(lid: int, name: str) -> dict:
    return {"id": lid, "name": name, "type": "Table",
            "adminLayerInfo": {"viewLayerDefinition": {"sourceServiceName": SERVICE_NAME, "sourceLayerId": lid,
                                                       "sourceLayerFields": "*"}}}


def schema_writes(state: dict | None) -> list[tuple[str, str, Any]]:
    """(target, description, payload) for every schema write still needed.

    ``state`` is what :func:`live_state` read: ``source_tables``/``view_tables`` (names) and
    ``source_site_fields``/``view_site_fields`` (field names of layer 0). None means unknown: every
    write is listed as conditional.
    """
    unknown = state is None
    s = state or {"source_tables": set(), "view_tables": set(), "source_site_fields": set(), "view_site_fields": set()}
    cond = "IF MISSING: " if unknown else ""
    writes = []
    missing_tables = [t for t in TABLES if t[1] not in s["source_tables"]]
    if missing_tables:
        writes.append(("source", cond + "add tables " + ", ".join(f"{i}:{n}" for i, n, _ in missing_tables)
                       + f" to '{SERVICE_TITLE}'", {"tables": [_table_definition(*t) for t in missing_tables]}))
    new_fields = [f for f in SITE_FORECAST_FIELDS if f["name"] not in s["source_site_fields"]]
    if new_fields:
        writes.append(("source_layer0", cond + "add fields " + ", ".join(f["name"] for f in new_fields)
                       + " to layer 0 sites", {"fields": new_fields}))
    missing_view = [t for t in TABLES if t[1] not in s["view_tables"]]
    if missing_view:
        writes.append(("view", cond + "add view tables " + ", ".join(f"{i}:{n}" for i, n, _ in missing_view)
                       + f" to '{PUBLIC_VIEW_TITLE}' (all source fields, read-only)",
                       {"tables": [_view_table_definition(i, n) for i, n, _ in missing_view]}))
    view_fields = [f["name"] for f in SITE_FORECAST_FIELDS if f["name"] not in s["view_site_fields"]]
    if view_fields:
        writes.append(("view_layer0", ("IF STILL MISSING AFTER THE SOURCE CHANGE: " if unknown or new_fields else "")
                       + "show fields " + ", ".join(view_fields) + " in view layer 0",
                       {"fields": [{"name": n, "visible": True} for n in view_fields]}))
    return writes


def _find(gis, title: str):
    from arcgis.features import FeatureLayerCollection

    hits = [i for i in gis.content.search(f'title:"{SERVICE_TITLE}" AND owner:{gis.users.me.username}',
                                          item_type="Feature Service", max_items=10) if i.title == title]
    if not hits:
        raise RuntimeError(f"no feature service titled {title!r}")
    return hits[0], FeatureLayerCollection.fromitem(hits[0])


def live_state(gis) -> dict:
    """Read-only: table names and layer 0 field names of the source service and the public view."""
    out = {}
    for key, title in (("source", SERVICE_TITLE), ("view", PUBLIC_VIEW_TITLE)):
        _item, flc = _find(gis, title)
        out[f"{key}_tables"] = {t.properties.name for t in flc.tables}
        layer0 = next(lyr for lyr in flc.layers if lyr.properties.id == 0)
        out[f"{key}_site_fields"] = {f["name"] for f in layer0.properties.fields}
    return out


def apply_schema(gis) -> list[str]:
    """Make the schema writes still needed, re-reading the state between source and view steps."""
    done = []
    for target, desc, payload in schema_writes(live_state(gis)):
        if target.startswith("view"):
            continue  # after the source changes, re-read: new fields may already be in the view
        _item, flc = _find(gis, SERVICE_TITLE)
        obj = flc.manager if target == "source" else next(l for l in flc.layers if l.properties.id == 0).manager
        res = obj.add_to_definition(payload)
        if not res.get("success"):
            raise RuntimeError(f"{desc}: {res}")
        done.append(desc)
    for target, desc, payload in schema_writes(live_state(gis)):
        _item, flc = _find(gis, PUBLIC_VIEW_TITLE)
        if target == "view":
            res = flc.manager.add_to_definition(payload)
        elif target == "view_layer0":
            res = next(l for l in flc.layers if l.properties.id == 0).manager.update_definition(payload)
        else:
            raise RuntimeError(f"source write still needed after applying it: {desc}")
        if not res.get("success"):
            raise RuntimeError(f"{desc}: {res}")
        done.append(desc)
    remaining = schema_writes(live_state(gis))
    if remaining:
        raise RuntimeError(f"schema still incomplete: {[d for _t, d, _p in remaining]}")
    return done


def publish_rows(gis, days_rows: list[dict], status_row: dict, sites: dict[str, dict]) -> None:
    """Replace the two tables' rows and update the four fields on the existing site points."""
    from .arcgis_publish import _replace_rows

    _item, flc = _find(gis, SERVICE_TITLE)
    tables = {t.properties.name: t for t in flc.tables}
    _replace_rows(tables["forecast_days"], days_rows, "forecast_days")
    _replace_rows(tables["run_status"], [status_row], "run_status")
    layer0 = next(l for l in flc.layers if l.properties.id == 0)
    oid = {f.attributes["site_id"]: f.attributes["OBJECTID"]
           for f in layer0.query(out_fields="OBJECTID,site_id", return_geometry=False).features}
    missing = sorted(set(sites) - set(oid))
    if missing:
        raise RuntimeError(f"sites layer lacks {missing}; republish sites with arcgis_publish first")
    updates = [{"attributes": {"OBJECTID": oid[s], **v}} for s, v in sites.items()]
    for start in range(0, len(updates), BATCH):
        res = layer0.edit_features(updates=updates[start:start + BATCH])
        bad = [r for r in res.get("updateResults", []) if not r.get("success")]
        if bad:
            raise RuntimeError(f"sites: {len(bad)} updates failed, first: {bad[0]}")
    print(f"  sites: updated the forecast fields of {len(updates)} points")


# ---------------------------------------------------------------- driver
def write_csv(path: Path, fields: list[dict], rows: list[dict]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=[f["name"] for f in fields])
        w.writeheader()
        w.writerows(r["attributes"] for r in rows)
    return path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", required=True, help="forecast run YYYYMMDDHH")
    parser.add_argument("--check-live", action="store_true", help="sign in read-only and list what the service lacks")
    parser.add_argument("--apply-schema", action="store_true", help="WRITE: add the tables and fields (CHG-1018b)")
    parser.add_argument("--publish", action="store_true", help="WRITE: replace table rows and update site fields")
    args = parser.parse_args(argv)
    units = load_units()
    days = bulletin_days(load_run(args.run), units)
    if days.empty:
        parser.error(f"run {args.run}: no bulletin could be built")
    run_time = pd.to_datetime(args.run, format="%Y%m%d%H").tz_localize("UTC")
    day_rows = forecast_day_rows(days, units, run_time)
    sites = site_rows(days, units, run_time)
    status = run_status_row(args.run, "ok", n_sites=days["site_id"].nunique(),
                            days_per_site=int(days.groupby("site_id").size().min()))
    out = OUT_DIR / args.run
    written = [write_csv(out / "forecast_days.csv", FORECAST_DAY_FIELDS, day_rows),
               write_csv(out / "run_status.csv", RUN_STATUS_FIELDS, [status]),
               write_csv(out / "sites_forecast.csv", [_f("site_id")] + SITE_FORECAST_FIELDS,
                         [{"attributes": {"site_id": k, **v}} for k, v in sites.items()])]
    print(f"run {args.run}: {len(day_rows)} forecast_days rows, {len(sites)} sites; local copies: "
          + ", ".join(str(p) for p in written))
    state = None
    gis = None
    if args.check_live or args.apply_schema or args.publish:
        from arcgis.gis import GIS

        gis = GIS(profile=PROFILE)
        state = live_state(gis)
        print(f"read live schema as {gis.users.me.username}: source tables {sorted(state['source_tables'])}, "
              f"view tables {sorted(state['view_tables'])}")
    print("Schema writes " + ("now:" if args.apply_schema else "still needed (nothing sent):"))
    for _t, desc, _p in schema_writes(state) or [("", "none", None)]:
        print("  - " + desc)
    print("Row writes " + ("now:" if args.publish else "a --publish would make (nothing sent):"))
    print(f"  - table 10 forecast_days: delete all rows, add {len(day_rows)}")
    print("  - table 11 run_status: delete all rows, add 1")
    print(f"  - layer 0 sites: update fc_headline, fc_max_chance_3d, fc_order, fc_run on {len(sites)} points")
    if args.apply_schema:
        for d in apply_schema(gis):
            print(f"  done: {d}")
    if args.publish:
        publish_rows(gis, day_rows, status, sites)
    return 0


if __name__ == "__main__":
    sys.exit(main())
