"""Publish the Today data to ArcGIS Online as one hosted feature service (CHG-0851).

The service ``EWS Today (heavy rain)`` holds nine layers and one table, all in WGS84:

====  ===============  ========  ==========================================================
 id   name             geometry  content
====  ===============  ========  ==========================================================
 0    sites            point     one row per active unit: level, rank, reason, email text,
                                 people per ring, facility counts, forecast times
 1    facilities       point     8 facility types within 5 km (OpenStreetMap, IRT records)
 2    settlements      point     village / town name points (same cap as the page)
 3    rings            polygon   1, 3 and 5 km rings with GHSL people in each ring
 4    water_lines      polyline  rivers, canals, drains (OpenStreetMap)
 5    water_areas      polygon   ponds, tanks, reservoirs (OpenStreetMap)
 6    ghsl_grid        polygon   GHSL 2020 100 m cells within 5 km: people and built-up share
 7    india_outline    polygon   IRT outline of India (for a correct national boundary)
 8    daily            table     rain per day per site (ECMWF, GFS, GEFS) and top gusts
 9    villages         polygon   Survey of India villages touching the 5 km circle
                                 (soi_villages.py; internal use only, CHG-0886)
====  ===============  ========  ==========================================================

Everything shown comes from :func:`early_warning.build_page.build_today`, so the
Dashboard and the self-contained page cannot disagree. The forecast-dependent
parts (``sites``, ``daily``) are refreshed on every run; the community layers
change only when ``community.py`` is re-run, so they are pushed with ``--community``.

Without ``--publish`` nothing is sent: the features are written as GeoJSON / CSV
under ``<EWS_DATA_DIR>/arcgis/<run>/`` and every ArcGIS Online write that a publish
would make is listed. A publish signs in with the stored profile ``ews`` (create it
once with ``GIS(url, user, profile='ews')``), creates the service if it is missing
(private to the owner), then for each selected layer deletes all rows and adds the
new ones. Sharing is left to the Dashboard step.

Examples:
    python -m early_warning.arcgis_publish --today-run 2026111200 --community        # dry run
    python -m early_warning.arcgis_publish --today-run 2026111200 --community --publish
    python -m early_warning.arcgis_publish --publish                                 # daily refresh
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

import numpy as np

from .config import ARCGIS_ITEMS, ARCGIS_PROFILE, DATA_DIR, THRESHOLD_MM_24H

SERVICE_TITLE = "EWS Today (heavy rain)"
SERVICE_NAME = "ews_today_heavy_rain"
SERVICE_TAGS = ["early warning", "heavy rainfall", "Re Sustainability", "EWS"]
OUT_DIR = DATA_DIR / "arcgis"
PROFILE = ARCGIS_PROFILE  # "ews" on the workstation (EWS_ARCGIS_PROFILE)
IST = timezone(timedelta(hours=5, minutes=30))
WGS84 = {"wkid": 4326}
BATCH = 1000
#: Removed from the hosted service on 2026-11-27 (CHG-1032); never written again.
RETIRED = {"sites", "india_outline", "daily"}
REQUEST_TIMEOUT_S = 120
#: Rings drawn per site (km); ring people come from community.json (``ghsl_rings``).
RADII_KM = (1.0, 3.0, 5.0)
TIER_LABEL = {"prepare": "Prepare now", "headsup": "Heads-up", "watch": "Watch", "clear": "Clear"}
TIER_DETAIL = {"prepare": "Heavy rain expected within 2 days", "headsup": "Heavy rain expected in 2–7 days",
               "watch": "Some forecasts show heavy rain", "clear": "No heavy rain expected"}
TIER_ORDER = {"prepare": 1, "headsup": 2, "watch": 3, "clear": 4}
#: Facility class -> (label, letter), as on the page (page_template.html FAC).
FACILITY = {"health": ("Health facility", "+"), "school": ("School / college", "S"), "panchayat": ("Panchayat office", "P"),
            "community": ("Community building / police", "C"), "sanitation": ("Toilet / water point", "W"),
            "service": ("Bank / fuel", "B"), "transport": ("Bus / rail stop", "T"), "worship": ("Place of worship", "◆")}
#: GHSL display classes (community.py POP_CLASSES / BUILT_CLASSES), as labels for the grid layer.
POP_CLASSES = [(1e-9, 1000, ">0–1,000"), (1000, 5000, "1,000–5,000"), (5000, 10000, "5,000–10,000"),
               (10000, float("inf"), ">10,000")]
BUILT_CLASSES = [(10, 25, "10–25 %"), (25, 45, "25–45 %"), (45, 65, "45–65 %"), (65, 80, "65–80 %"), (80, 100.01, "80–100 %")]
WEEKDAY = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
MONTH = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


# ---------------------------------------------------------------- schema
def _f(name: str, kind: str = "str", alias: str | None = None, length: int = 255) -> dict:
    types = {"str": "esriFieldTypeString", "int": "esriFieldTypeInteger", "float": "esriFieldTypeDouble",
             "date": "esriFieldTypeDate"}
    field = {"name": name, "type": types[kind], "alias": alias or name, "nullable": True, "editable": True}
    if kind == "str":
        field["length"] = length
    return field


SITE_FIELDS = [
    _f("site_id"), _f("short_name", alias="Site"), _f("full_name", alias="Unit"), _f("state", alias="State"),
    _f("unit_type", alias="Unit type"), _f("tier"), _f("tier_label", alias="Priority"), _f("tier_order", "int"),
    _f("tier_detail", alias="What it means"), _f("rank", "int", "Rank"), _f("reason", alias="Reason", length=1000),
    _f("summary_line", alias="Summary", length=500), _f("members_reaching", "int", "Forecasts reaching trigger"),
    _f("members_assessed", "int", "Forecasts assessed"), _f("screen_passed", "int"),
    _f("window_start", "date", "Heavy rain from"), _f("window_start_ist", alias="Heavy rain from (IST)"),
    _f("peak_mm", "float", "Peak 24-hour rain (mm)"), _f("threshold_mm", "float", "Trigger (mm in 24 h)"),
    _f("people_0_1km", "int", "People 0–1 km"), _f("people_1_3km", "int", "People 1–3 km"),
    _f("people_3_5km", "int", "People 3–5 km"), _f("people_5km", "int", "People within 5 km"),
    *[_f(f"n_{c}", "int", label) for c, (label, _l) in FACILITY.items()],
    _f("email_to", alias="Email to"), _f("email_subject", alias="Email subject", length=500),
    _f("email_body", alias="Email text", length=2000), _f("email_note", alias="Email note", length=500),
    _f("forecast_run", "date", "Forecast run"), _f("published", "date", "Forecast published"),
    _f("next_update", "date", "Next update expected"), _f("forecast_label", alias="Forecast", length=500),
    _f("community_notes", alias="Community data notes", length=2000),
]
DAILY_FIELDS = [
    _f("site_id"), _f("short_name", alias="Site"), _f("day_order", "int"), _f("day_start", "date", "Day starts"),
    _f("day_end", "date", "Day ends"), _f("day_label", alias="Day"),
    _f("day_axis", alias="Day · ECMWF ≥ trigger"), _f("main_mm", "float", "ECMWF main (mm)"),
    _f("wet_mm", "float", "Wetter end (mm)"), _f("ens_members", "int", "ECMWF forecasts ≥ trigger"),
    _f("ens_assessed", "int", "ECMWF forecasts assessed"), _f("ens_label", alias="ECMWF ≥ trigger"),
    _f("gfs_mm", "float", "GFS main (mm)"), _f("gefs_members", "int", "GEFS forecasts ≥ trigger"),
    _f("gefs_assessed", "int", "GEFS forecasts assessed"), _f("gefs_label", alias="GEFS ≥ trigger"),
    _f("gust_ifs_ms", "float", "ECMWF top gust (m/s)"), _f("gust_ifs_hours", "int", "ECMWF gust hours covered"),
    _f("gust_gfs_ms", "float", "GFS top gust (m/s)"), _f("threshold_mm", "float", "Trigger (mm in 24 h)"),
]
FACILITY_FIELDS = [_f("site_id"), _f("cls"), _f("cls_label", alias="Type"), _f("letter"), _f("subtype"), _f("name", alias="Name"),
                   _f("source", alias="Source"), _f("ref"), _f("dist_km", "float", "Distance (km)"), _f("ring", alias="Ring")]
SETTLEMENT_FIELDS = [_f("site_id"), _f("name", alias="Name"), _f("place", alias="Place type"),
                     _f("dist_km", "float", "Distance (km)"), _f("ref")]
RING_FIELDS = [_f("site_id"), _f("radius_km", "float", "Radius (km)"), _f("ring", alias="Ring"),
               _f("people_in_ring", "int", "People in ring (estimate)"), _f("label", alias="Label")]
WATER_FIELDS = [_f("site_id"), _f("kind"), _f("subtype", alias="Type"), _f("name", alias="Name"), _f("ref")]
GRID_FIELDS = [_f("site_id"), _f("people", "float", "People in cell"), _f("people_km2", "float", "People per km²"),
               _f("built_pct", "float", "Built-up share (%)"), _f("pop_class", alias="People per km²"),
               _f("built_class", alias="Built-up share")]
OUTLINE_FIELDS = [_f("name")]
VILLAGE_FIELDS = [_f("site_id"), _f("name", alias="Village"), _f("category", alias="Rural / urban"),
                  _f("district", alias="District"), _f("subdistrict", alias="Sub-district"), _f("lgd", alias="LGD code")]

#: (layer id, name, geometry type or None for a table, fields, needs --community)
LAYERS: list[tuple[int, str, str | None, list[dict], bool]] = [
    (0, "sites", "esriGeometryPoint", SITE_FIELDS, False),
    (1, "facilities", "esriGeometryPoint", FACILITY_FIELDS, True),
    (2, "settlements", "esriGeometryPoint", SETTLEMENT_FIELDS, True),
    (3, "rings", "esriGeometryPolygon", RING_FIELDS, True),
    (4, "water_lines", "esriGeometryPolyline", WATER_FIELDS, True),
    (5, "water_areas", "esriGeometryPolygon", WATER_FIELDS, True),
    (6, "ghsl_grid", "esriGeometryPolygon", GRID_FIELDS, True),
    (7, "india_outline", "esriGeometryPolygon", OUTLINE_FIELDS, True),
    (8, "daily", None, DAILY_FIELDS, False),
    (9, "villages", "esriGeometryPolygon", VILLAGE_FIELDS, True),  # Survey of India, internal use only (CHG-0886)
]


def sign_in():
    """ArcGIS Online session: the stored profile, or the notebook owner when the profile is "home" (CHG-1030)."""
    from arcgis.gis import GIS

    # 120 s per request instead of the API's 600 s: a hung request (seen once, 2026-11-27) fails fast
    # and the caller's retry or failure path takes over.
    return GIS("home", timeout=REQUEST_TIMEOUT_S) if PROFILE == "home" else GIS(profile=PROFILE, timeout=REQUEST_TIMEOUT_S)


# ---------------------------------------------------------------- formatting (mirrors page_template.html)
def _ist(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=IST)


def wd(ms: int) -> str:
    """'Wed 18 Nov' in IST (the page's ``wd``)."""
    d = _ist(ms)
    return f"{WEEKDAY[d.weekday()]} {d.day} {MONTH[d.month - 1]}"


def fmt_full(ms: int) -> str:
    """'18 Nov, 05:30 IST' (the page's ``fmtFull``)."""
    d = _ist(ms)
    return f"{d.day} {MONTH[d.month - 1]}, {d.hour:02d}:{d.minute:02d} IST"


def num(value: float | None) -> str:
    """One decimal, trailing .0 dropped (the page's ``num``)."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return "no value"
    r = round(value * 10) / 10
    return str(int(r)) if r == int(r) else str(r)


def best_day(site: dict) -> dict:
    """Day with most agreeing members, then the larger main total (first wins ties), as on the page."""
    best = site["days"][0]
    for d in site["days"][1:]:
        if d["m"] > best["m"] or (d["m"] == best["m"] and (d["main"] or -1) > (best["main"] if best["main"] is not None else math.inf)):
            best = d
    return best


def when(site: dict) -> str:
    return "around " + wd(site["ws"] if site.get("ws") else best_day(site)["s"])


def summary_line(site: dict) -> str:
    """Priority-list line under the site name."""
    if site["tier"] == "clear":
        return "No heavy rain expected"
    if site["tier"] == "watch" and not site.get("sm"):
        return f"{site['mr']} in {site['ma']} forecasts show heavy rain · {when(site)}"
    return f"Heavy rain {when(site)} · up to {num(site['peak'])} mm in 24 hours"


def site_email(site: dict, threshold: float) -> tuple[str, str, str]:
    """(subject, body, note) of the site-manager email preview, word for word as on the page."""
    tier = None if site["tier"] == "clear" else site["tier"]
    start = site.get("ws") or best_day(site)["s"]
    when_text = when(site) if tier else "in the coming days"
    thr = num(threshold)
    if site["tier"] == "prepare":
        subject = f"Prepare now — heavy rain expected at {site['short']} from {wd(start)}"
        body = (f"Heavy rain of {thr} mm or more in 24 hours is expected at the site from {fmt_full(start)}, "
                f"up to {num(site['peak'])} mm. Please clear drains, cover open waste cells, check stormwater and "
                "leachate storage and brief the shift team.")
    else:
        subject = f"Heads-up — heavy rain possible at {site['short']} {when_text}"
        body = (f"Heavy rain of {thr} mm or more in 24 hours may reach the site {when_text}. Please check drains, "
                "cover open waste cells and review stormwater and leachate storage. You will be told again before "
                "the rain if it firms up.")
    note = ""
    if tier == "watch":
        note = "Example: sent only if this site moves up from Watch to Heads-up."
    elif tier is None:
        note = "Example of a heads-up. Nothing is sent while the site is clear."
    return subject, body, note


# ---------------------------------------------------------------- geometry helpers
def _clean(value: Any) -> Any:
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, np.generic):
        return _clean(value.item())
    return value


def _feature(geometry: dict | None, attributes: dict) -> dict:
    out = {"attributes": {k: _clean(v) for k, v in attributes.items()}}
    if geometry is not None:
        out["geometry"] = geometry
    return out


def _point(lon: float, lat: float) -> dict:
    return {"x": round(float(lon), 6), "y": round(float(lat), 6), "spatialReference": WGS84}


def _signed_area(ring: list[list[float]]) -> float:
    return sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in zip(ring, ring[1:] + ring[:1])) / 2.0


def _clockwise(ring: list[list[float]]) -> list[list[float]]:
    """Closed ring, clockwise (Esri outer-ring convention)."""
    ring = [list(map(float, p)) for p in ring]
    if ring[0] != ring[-1]:
        ring.append(ring[0])
    return ring[::-1] if _signed_area(ring[:-1]) > 0 else ring


def circle(lon: float, lat: float, radius_km: float, n: int = 96) -> list[list[float]]:
    """Geodesic circle as a closed clockwise ring (bearings increase clockwise)."""
    from pyproj import Geod

    geod = Geod(ellps="WGS84")
    az = np.linspace(0.0, 360.0, n, endpoint=False)
    lons, lats, _ = geod.fwd(np.full(n, lon), np.full(n, lat), az, np.full(n, radius_km * 1000.0))
    ring = [[round(float(x), 6), round(float(y), 6)] for x, y in zip(lons, lats)]
    return ring + [ring[0]]


def _classify(value: float, classes: list[tuple]) -> str:
    return next((label for lo, hi, label in classes if lo <= value < hi), "")


def ghsl_grid(site_id: str, lat: float, lon: float, radius_km: float = 5.0) -> list[dict]:
    """GHSL 2020 100 m cells whose centre lies within ``radius_km``, with people or built-up above zero.

    Native Mollweide cells (the grid the ring totals use), corners reprojected to WGS84.
    People are per 1 ha cell (x100 per km2); built-up is m2 per cell (x0.01 = percent).
    """
    import rasterio
    from pyproj import Transformer
    from rasterio.windows import from_bounds

    from .community import ghsl_tile, ghsl_tile_ids, haversine_km
    from .sites import Site

    fwd = Transformer.from_crs("EPSG:4326", "ESRI:54009", always_xy=True)
    inv = Transformer.from_crs("ESRI:54009", "EPSG:4326", always_xy=True)
    x, y = fwd.transform(lon, lat)
    half = radius_km * 1000 + 600
    site = Site(site_id=site_id, site_name=site_id, state="", latitude=lat, longitude=lon)
    seen: set[tuple[float, float]] = set()
    out: list[dict] = []
    for tile_id in ghsl_tile_ids(site):
        layers = {}
        for kind in ("pop", "built"):
            with rasterio.open(ghsl_tile(tile_id, kind)) as src:
                win = from_bounds(x - half, y - half, x + half, y + half, src.transform).round_offsets().round_lengths()
                fill = src.nodata if src.nodata is not None else 0
                data = src.read(1, window=win, boundless=True, fill_value=fill).astype("float64")
                if src.nodata is not None:
                    data[data == src.nodata] = np.nan
                data[data < 0] = np.nan
                layers[kind], tr = data, src.window_transform(win)
        rows, cols = np.indices(layers["pop"].shape)
        cx, cy = tr.c + (cols + 0.5) * tr.a, tr.f + (rows + 0.5) * tr.e
        clon, clat = inv.transform(cx, cy)
        inside = haversine_km(lat, lon, clat, clon) <= radius_km
        pop, built = np.nan_to_num(layers["pop"]), np.nan_to_num(layers["built"])
        for i, j in zip(*np.nonzero(inside & ((pop > 0) | (built > 0)))):
            key = (round(float(cx[i, j]), 1), round(float(cy[i, j]), 1))
            if key in seen:  # tile seam: count a cell once
                continue
            seen.add(key)
            x0, y0 = cx[i, j] - tr.a / 2, cy[i, j] - tr.e / 2  # top-left (tr.e is negative)
            x1, y1 = x0 + tr.a, y0 + tr.e
            gx, gy = inv.transform([x0, x1, x1, x0, x0], [y0, y0, y1, y1, y0])
            ring = [[round(float(a), 6), round(float(b), 6)] for a, b in zip(gx, gy)]
            people, pct = float(pop[i, j]), float(built[i, j]) * 0.01
            out.append(_feature({"rings": [_clockwise(ring)], "spatialReference": WGS84},
                                {"site_id": site_id, "people": round(people, 2), "people_km2": round(people * 100, 1),
                                 "built_pct": round(pct, 1), "pop_class": _classify(people * 100, POP_CLASSES),
                                 "built_class": _classify(pct, BUILT_CLASSES)}))
    return out


# ---------------------------------------------------------------- payload
def build_payload(today: dict, community_docs: dict[str, dict] | None = None, outline: list | None = None,
                  include_grid: bool = True) -> dict[str, list[dict]]:
    """Esri JSON features per layer from the ``build_today`` output.

    Community features come from ``today['community']`` (the page's capped copy: nearest
    water features and the leading place names), so the Dashboard map matches the page.
    ``community_docs`` (site id -> ``community.json``) switches the community layers on;
    when it is None only ``sites`` and ``daily`` are built.
    """
    thr = float(today["threshold"])
    run_label = (f"Forecast of {wd(today['run_ms'])}, published {fmt_full(today['available_ms'])} · "
                 f"next update about {fmt_full(today['next_update_ms'])}")
    comm = today.get("community", {})
    sites, daily = [], []
    for s in today["sites"]:
        c = comm.get(s["id"], {})
        rings = {r["ring"]: r["people"] for r in c.get("population", {}).get("rings", [])}
        counts = c.get("counts", {})
        subject, body, note = site_email(s, thr)
        attrs = {"site_id": s["id"], "short_name": s["short"], "full_name": s["name"], "state": s["state"],
                 "unit_type": s.get("type"), "tier": s["tier"], "tier_label": TIER_LABEL[s["tier"]],
                 "tier_order": TIER_ORDER[s["tier"]], "tier_detail": TIER_DETAIL[s["tier"]], "rank": s["rank"],
                 "reason": s["reason"], "summary_line": summary_line(s), "members_reaching": s.get("mr"),
                 "members_assessed": s.get("ma"), "screen_passed": int(bool(s.get("sm"))),
                 "window_start": s.get("ws"), "window_start_ist": fmt_full(s["ws"]) if s.get("ws") else None,
                 "peak_mm": s.get("peak"), "threshold_mm": thr,
                 "people_0_1km": rings.get("0-1 km"), "people_1_3km": rings.get("1-3 km"),
                 "people_3_5km": rings.get("3-5 km"), "people_5km": c.get("population", {}).get("total_5km"),
                 **{f"n_{k}": counts.get(k) for k in FACILITY},
                 "email_to": f"Site manager, {s['short']}", "email_subject": subject, "email_body": body,
                 "email_note": note, "forecast_run": today["run_ms"], "published": today["available_ms"],
                 "next_update": today["next_update_ms"], "forecast_label": run_label,
                 "community_notes": " ".join(c.get("notes", [])) or None}
        sites.append(_feature(_point(s["lon"], s["lat"]), attrs))
        for i, d in enumerate(s["days"]):
            daily.append(_feature(None, {
                "site_id": s["id"], "short_name": s["short"], "day_order": i, "day_start": d["s"], "day_end": d["e"],
                "day_label": wd(d["s"]), "day_axis": f"{wd(d['s'])}\n{d.get('m')}/{d.get('n')}", "main_mm": d.get("main"), "wet_mm": d.get("wet"), "ens_members": d.get("m"),
                "ens_assessed": d.get("n"), "ens_label": f"{d.get('m')}/{d.get('n')}",
                "gfs_mm": d.get("gfs"), "gefs_members": d.get("gefs_m"), "gefs_assessed": d.get("gefs_n"),
                "gefs_label": f"{d['gefs_m']}/{d['gefs_n']}" if d.get("gefs_n") else None,
                "gust_ifs_ms": d.get("gust_ifs"), "gust_ifs_hours": d.get("gust_ifs_h"), "gust_gfs_ms": d.get("gust_gfs"),
                "threshold_mm": thr}))
    payload: dict[str, list[dict]] = {"sites": sites, "daily": daily}
    if community_docs is None:
        return payload
    fac, sett, rings_out, wl, wa, grid = [], [], [], [], [], []
    by_id = {s["id"]: s for s in today["sites"]}
    for sid, c in sorted(comm.items()):
        s = by_id[sid]
        for f in c["facilities"]:
            label, letter = FACILITY.get(f["cls"], (f["cls"], "?"))
            fac.append(_feature(_point(f["lon"], f["lat"]), {
                "site_id": sid, "cls": f["cls"], "cls_label": label, "letter": letter, "subtype": f.get("subtype"),
                "name": f.get("name") or None, "source": f.get("source"), "ref": f.get("ref"),
                "dist_km": f.get("dist_km"), "ring": f.get("ring")}))
        for p in c.get("settlements", []):
            sett.append(_feature(_point(p["lon"], p["lat"]), {
                "site_id": sid, "name": p["name"], "place": p["place"], "dist_km": p["dist_km"], "ref": p.get("ref")}))
        people = {r["ring"]: r["people"] for r in c["population"]["rings"]}
        for lo, hi in zip((0.0,) + RADII_KM[:-1], RADII_KM):
            ring = f"{lo:g}-{hi:g} km"
            # a band, not a disc (CHG-0857): outer ring clockwise, inner ring anticlockwise as the hole
            parts = [circle(s["lon"], s["lat"], hi)] + ([circle(s["lon"], s["lat"], lo)[::-1]] if lo > 0 else [])
            rings_out.append(_feature({"rings": parts, "spatialReference": WGS84}, {
                "site_id": sid, "radius_km": hi, "ring": ring, "people_in_ring": people.get(ring),
                "label": f"{hi:g} km"}))
        for w in c["water"]:
            coords = [[round(float(a), 6), round(float(b), 6)] for a, b in w["coords"]]
            attrs = {"site_id": sid, "kind": w["kind"], "subtype": w.get("subtype"), "name": w.get("name") or None,
                     "ref": w.get("ref")}
            distinct = len({tuple(p) for p in coords})
            if w["kind"] == "waterbody":
                # community.py's simplifier collapses closed rings to one point; skip shapes without area
                if distinct >= 3 and coords[0] == coords[-1]:
                    wa.append(_feature({"rings": [_clockwise(coords)], "spatialReference": WGS84}, attrs))
            elif distinct >= 2:
                wl.append(_feature({"paths": [coords], "spatialReference": WGS84}, attrs))
        if include_grid:
            grid.extend(ghsl_grid(sid, s["lat"], s["lon"]))
    # Survey of India villages come from the full community.json (soi_villages.py); rings keep the
    # shapefile orientation, which is Esri's (outer clockwise, holes anticlockwise)
    vill = [_feature({"rings": [[[round(float(x), 6), round(float(y), 6)] for x, y in r] for r in v["rings"]],
                      "spatialReference": WGS84},
                     {"site_id": sid, "name": v.get("name") or None, "category": v.get("category") or None,
                      "district": v.get("district") or None, "subdistrict": v.get("subdistrict") or None,
                      "lgd": v.get("lgd") or None})
            for sid, doc in sorted(community_docs.items()) for v in doc.get("villages", []) if v.get("rings")]
    payload.update({"facilities": fac, "settlements": sett, "rings": rings_out, "water_lines": wl,
                    "water_areas": wa, "villages": vill})
    if include_grid:  # absent (not empty) without the grid, so a publish leaves the hosted grid untouched
        payload["ghsl_grid"] = grid
    payload["india_outline"] = [_feature({"rings": [_clockwise(r) for r in (outline or [])], "spatialReference": WGS84},
                                         {"name": "India (IRT outline)"})] if outline else []
    return payload


# ---------------------------------------------------------------- local output
def _geojson(features: list[dict]) -> dict:
    out = []
    for f in features:
        g = f.get("geometry")
        if g is None:
            geom = None
        elif "x" in g:
            geom = {"type": "Point", "coordinates": [g["x"], g["y"]]}
        elif "paths" in g:
            geom = {"type": "MultiLineString", "coordinates": g["paths"]}
        else:
            geom = {"type": "Polygon", "coordinates": [r[::-1] for r in g["rings"]]}  # GeoJSON outer rings anticlockwise
        out.append({"type": "Feature", "geometry": geom, "properties": f["attributes"]})
    return {"type": "FeatureCollection", "features": out}


def write_local(payload: dict[str, list[dict]], out_dir: Path) -> list[Path]:
    """GeoJSON per layer and CSV for the table, for inspection before any publish."""
    out_dir.mkdir(parents=True, exist_ok=True)
    written = []
    for name, feats in payload.items():
        if name == "daily":
            path = out_dir / "daily.csv"
            with open(path, "w", newline="", encoding="utf-8") as fh:
                w = csv.DictWriter(fh, fieldnames=[f["name"] for f in DAILY_FIELDS])
                w.writeheader()
                w.writerows(f["attributes"] for f in feats)
        else:
            path = out_dir / f"{name}.geojson"
            path.write_text(json.dumps(_geojson(feats), separators=(",", ":")), encoding="utf-8")
        written.append(path)
    return written


def plan(payload: dict[str, list[dict]], selected: list[str], service_exists: bool | None) -> list[str]:
    """Human-readable list of every ArcGIS Online write a publish would make."""
    lines = []
    if service_exists is not True:
        lines.append(f"{'IF MISSING: ' if service_exists is None else ''}create hosted feature service "
                     f"'{SERVICE_TITLE}' (name {SERVICE_NAME}, private to the owner, tags {SERVICE_TAGS})")
        lines.append(f"{'IF MISSING: ' if service_exists is None else ''}add {len(LAYERS)} layer/table definitions "
                     + ", ".join(f"{lid}:{n}" for lid, n, *_ in LAYERS))
    if service_exists is not False:
        lines.append("IF THE SERVICE LACKS ANY: add the missing layer definitions (existing ids unchanged)")
    for lid, name, *_ in LAYERS:
        if name in selected:
            n = len(payload.get(name, []))
            lines.append(f"layer {lid} {name}: delete all rows, then add {n} rows in {math.ceil(n / BATCH) or 0} batch(es)")
    lines.append("update item snippet/description with the forecast run time")
    return lines


# ---------------------------------------------------------------- ArcGIS Online
def _layer_definition(lid: int, name: str, geom: str | None, fields: list[dict]) -> dict:
    d = {"id": lid, "name": name, "type": "Table" if geom is None else "Feature Layer",
         "objectIdField": "OBJECTID", "fields": [{"name": "OBJECTID", "type": "esriFieldTypeOID", "alias": "OBJECTID",
                                                    "nullable": False, "editable": False}] + fields,
         "capabilities": "Query,Create,Delete,Update,Editing", "hasAttachments": False,
         "displayField": next((f["name"] for f in fields if f["name"] in ("short_name", "name")), fields[0]["name"])}
    if geom is not None:
        d.update({"geometryType": geom, "extent": {"xmin": 66, "ymin": 6, "xmax": 98, "ymax": 38, "spatialReference": WGS84}})
    return d


def _find_or_create_service(gis, create: bool):
    """The service item and its FeatureLayerCollection; creates and defines it when ``create``."""
    from arcgis.features import FeatureLayerCollection

    # By id first (CHG-1018c): the item is retitled "ReEWS data", and a title search would miss it
    # and create a second service.
    known = gis.content.get(ARCGIS_ITEMS["source"])
    hits = [known] if known is not None else [
        i for i in gis.content.search(f'title:"{SERVICE_TITLE}" AND owner:{gis.users.me.username}',
                                      item_type="Feature Service", max_items=10) if i.title == SERVICE_TITLE]
    if hits:
        item = hits[0]
    elif not create:
        return None, None
    else:
        print(f"  creating service '{SERVICE_TITLE}'")
        item = gis.content.create_service(SERVICE_NAME, service_type="featureService",
                                          create_params={"name": SERVICE_NAME, "spatialReference": WGS84,
                                                         "capabilities": "Query,Create,Delete,Update,Editing"},
                                          item_properties={"title": SERVICE_TITLE, "tags": ",".join(SERVICE_TAGS),
                                                           "snippet": "Heavy-rain priority for Re Sustainability sites"})
    flc = FeatureLayerCollection.fromitem(item)
    if create and not flc.layers and not flc.tables:  # new, or left empty by an interrupted first run
        layers = [_layer_definition(lid, n, g, f) for lid, n, g, f, _c in LAYERS if g is not None]
        tables = [_layer_definition(lid, n, g, f) for lid, n, g, f, _c in LAYERS if g is None]
        print(f"  adding {len(layers)} layers and {len(tables)} table")
        result = flc.manager.add_to_definition({"layers": layers, "tables": tables})
        if not result.get("success"):
            raise RuntimeError(f"add_to_definition failed: {result}")
    elif create:  # an existing service: add only the layers it lacks (e.g. 9:villages), ids unchanged
        have = {lyr.properties.name for lyr in list(flc.layers) + list(flc.tables)}
        missing = [(lid, n, g, f) for lid, n, g, f, _c in LAYERS if n not in have]
        if missing:
            print(f"  adding missing layer definitions: {', '.join(f'{lid}:{n}' for lid, n, _g, _f in missing)}")
            result = flc.manager.add_to_definition(
                {"layers": [_layer_definition(*m) for m in missing if m[2] is not None],
                 "tables": [_layer_definition(*m) for m in missing if m[2] is None]})
            if not result.get("success"):
                raise RuntimeError(f"add_to_definition failed: {result}")
    return item, FeatureLayerCollection.fromitem(item)


def _sublayer(flc, name: str):
    for lyr in list(flc.layers) + list(flc.tables):
        if lyr.properties.name == name:
            return lyr
    raise RuntimeError(f"layer {name!r} is missing from the service; delete the item and publish again")


def only_known_fields(layer, features: list[dict], name: str = "") -> list[dict]:
    """The features with attributes the live layer has no field for removed (CHG-1062: new code can
    then run before its fields are added, without failing the nightly job). Prints what was dropped."""
    try:
        known = {f["name"] for f in layer.properties.fields}
    except Exception:  # no schema to read (e.g. a test double): send as is
        return features
    extra = sorted({k for f in features for k in f.get("attributes", {})} - known)
    if not extra:
        return features
    print(f"  {name}: no field yet for {extra}; left out")
    return [{**f, "attributes": {k: v for k, v in f["attributes"].items() if k in known}} for f in features]


def _replace_rows(layer, features: list[dict], name: str) -> None:
    """Delete every row, then add the new rows in batches; raise on any failed add."""
    features = only_known_fields(layer, features, name)
    print(f"  {name}: deleting all rows")
    res = layer.delete_features(where="1=1")
    failed = [r for r in (res or {}).get("deleteResults", []) if not r.get("success")]
    if failed:
        raise RuntimeError(f"{name}: {len(failed)} rows could not be deleted")
    for start in range(0, len(features), BATCH):
        chunk = features[start:start + BATCH]
        res = layer.edit_features(adds=chunk)
        bad = [r for r in res.get("addResults", []) if not r.get("success")]
        if bad:
            raise RuntimeError(f"{name}: {len(bad)} of {len(chunk)} adds failed, first: {bad[0]}")
        print(f"  {name}: added {start + len(chunk)}/{len(features)}")


def publish(payload: dict[str, list[dict]], selected: list[str], today: dict) -> None:
    """Sign in with the stored profile and replace the selected layers' rows."""
    from arcgis.gis import GIS

    gis = GIS(profile=PROFILE)
    print(f"Signed in to {gis.url} as {gis.users.me.username}")
    item, flc = _find_or_create_service(gis, create=True)
    for name in selected:
        _replace_rows(_sublayer(flc, name), payload[name], name)
    stamp = f"Forecast of {wd(today['run_ms'])}, published {fmt_full(today['available_ms'])}"
    item.update(item_properties={"snippet": f"Heavy-rain priority for Re Sustainability sites · {stamp}"})
    print(f"Done: {item.homepage}")


# ---------------------------------------------------------------- driver
def main(argv: list[str] | None = None) -> int:
    from .build_page import COMMUNITY_DIR, OUTLINE, _latest_units_run, build_today

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--today-run", default=None, help="forecast run YYYYMMDDHH (default: latest in forecast_units)")
    parser.add_argument("--community", action="store_true", help="also push the community layers (1-7 and 9)")
    parser.add_argument("--no-grid", action="store_true", help="with --community: skip the GHSL grid layer")
    parser.add_argument("--publish", action="store_true", help="write to ArcGIS Online (default: dry run, local files only)")
    args = parser.parse_args(argv)
    run = args.today_run or _latest_units_run()
    if run is None:
        parser.error("no forecast run in forecast_units")
    today = build_today(run, THRESHOLD_MM_24H)
    if today is None:
        parser.error(f"run {run}: ECMWF forecast for the units is not on disk")
    docs = None
    if args.community:
        docs = {sid: json.loads((COMMUNITY_DIR / sid / "community.json").read_text(encoding="utf-8")) for sid in today["community"]}
    outline = json.loads(OUTLINE.read_text()) if OUTLINE.exists() else None
    payload = build_payload(today, docs, outline, include_grid=not args.no_grid)
    # CHG-1032: layers 0 sites, 7 india_outline and 8 daily were removed from the ReEWS service and its
    # public view on 2026-11-27 (rows backed up under <data>/arcgis/drop_dead_layers_*). Only the
    # community layers that the ReEWS map still draws can be refreshed from here.
    if args.publish and not args.community:
        parser.error("the alert layers sites/daily were retired (CHG-1032); only --community --publish remains")
    selected = [n for _i, n, _g, _f, c in LAYERS if c and n in payload and n not in RETIRED] if args.community else []
    out_dir = OUT_DIR / run
    written = write_local(payload, out_dir)
    size = sum(p.stat().st_size for p in written)
    print(f"Run {run}: {today['counts']}; local copies in {out_dir} ({size / 1e6:.1f} MB, {len(written)} files)")
    print("ArcGIS Online writes " + ("now:" if args.publish else "a --publish would make (nothing sent):"))
    for line in plan(payload, selected, None):
        print("  - " + line)
    if args.publish:
        publish(payload, selected, today)
    return 0


if __name__ == "__main__":
    sys.exit(main())
