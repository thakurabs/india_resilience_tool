"""Community context around a site for the current-forecast page (CHG-0847).

For each requested site this prepares, within 5 km:

* people per 1/3/5 km ring from GHSL GHS-POP R2023A, epoch 2020, 100 m (World Mollweide).
  Cells are assigned to rings by the geodesic distance from the site to the cell centre;
* facilities: OpenStreetMap schools, health facilities and community buildings, plus the
  IRT rural-facility records (high schools and colleges, primary/community health centres and
  hospitals, panchayat headquarters). Veterinary hospitals are excluded;
* streams, rivers, canals and water bodies from OpenStreetMap, simplified for display.

The OpenStreetMap queries and categories follow the Visualize Rivers project
(``iwm_map_series/acquisition/osm.py``), copied and reviewed rather than imported. GHSL
population is spread over built-up area, so it overstates residents in industrial estates;
the page shows rounded figures labelled as estimates.

Outputs (outside git): ``<data>/community/<site_id>/community.json`` with the raw Overpass
response alongside, and GHSL tiles cached in ``<data>/community/_ghsl/``.

Example:
    python -m early_warning.community --sites HAL,BMW_RAJAHMUNDRY,GUM,CWMP_NELLORE,BMW_HOWRAH
    python -m early_warning.community --all-active --skip-existing
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import requests

from .config import DATA_DIR
from .sites import Site, load_units

COMMUNITY_DIR = DATA_DIR / "community"
RADII_KM = (1.0, 3.0, 5.0)
GHSL_BASE = ("https://jeodpp.jrc.ec.europa.eu/ftp/jrc-opendata/GHSL/GHS_POP_GLOBE_R2023A/"
             "GHS_POP_E2020_GLOBE_R2023A_54009_100/V1-0/tiles")
GHSL_PREFIX = "GHS_POP_E2020_GLOBE_R2023A_54009_100_V1_0"
GHSL_LEFT_M, GHSL_TOP_M, GHSL_TILE_M = -18_041_000.0, 9_000_000.0, 1_000_000.0
RURAL_DIR = Path("/mnt/d/projects/irt_data/Ruralfacilties_4files-20260423T052127Z-3-001/Ruralfacilties_4files")
OVERPASS = ("https://overpass-api.de/api/interpreter", "https://overpass.kumi.systems/api/interpreter",
            "https://maps.mail.ru/osm/tools/overpass/api/interpreter")
USER_AGENT = "ews-demo/0.1 (community context)"

OSM_QUERY = """
[out:json][timeout:120];
(
  nwr(around:{r},{lat},{lon})["amenity"~"^(school|college|university|hospital|clinic|doctors|community_centre|townhall|police|fire_station)$"];
  nwr(around:{r},{lat},{lon})["healthcare"];
  way(around:{r},{lat},{lon})["waterway"~"^(river|stream|canal|drain)$"];
  nwr(around:{r},{lat},{lon})["natural"="water"];
  nwr(around:{r},{lat},{lon})["landuse"~"^(reservoir|basin)$"];
);
out tags geom qt;
"""
RURAL_CLASSES = {  # file -> {facilitysu value: class}
    "Educationinfrastructure": {"High School - General": "school", "High School - Girls": "school",
                                "Higher Secondary School": "school", "Degree College": "school", "ITI": "school"},
    "Healthinfrastructure": {"Primary Health Centre": "health", "Community Health Centre": "health",
                             "Bedded Hospital": "health"},
    "Serviceinfrastructure": {"Panchayat Headquarter": "panchayat"},
}


def haversine_km(lat1, lon1, lat2, lon2):
    """Great-circle distance in km (works element-wise on numpy arrays)."""
    p1, p2 = np.radians(lat1), np.radians(lat2)
    a = np.sin((p2 - p1) / 2) ** 2 + np.cos(p1) * np.cos(p2) * np.sin(np.radians(lon2 - lon1) / 2) ** 2
    return 6371.0088 * 2 * np.arcsin(np.sqrt(a))


def ring_label(d_km: float) -> str | None:
    """'0-1 km', '1-3 km' or '3-5 km' (upper bound inclusive), None beyond 5 km."""
    lower = 0.0
    for upper in RADII_KM:
        if d_km <= upper and (d_km > lower or lower == 0.0):
            return f"{lower:g}-{upper:g} km"
        lower = upper
    return None


# ---------------------------------------------------------------- OpenStreetMap
def osm_class(tags: dict) -> str | None:
    """Facility class for the page, following the Visualize Rivers categories."""
    amenity = tags.get("amenity", "")
    if amenity in {"school", "college", "university"}:
        return "school"
    if "healthcare" in tags or amenity in {"hospital", "clinic", "doctors"}:
        return "health"
    if amenity in {"community_centre", "townhall", "police", "fire_station"}:
        return "community"
    return None


def fetch_osm(site: Site, out_dir: Path, radius_m: int = 5000) -> dict:
    """Overpass response for the site (cached in ``osm_raw.json``)."""
    raw = out_dir / "osm_raw.json"
    if raw.exists():
        return json.loads(raw.read_text(encoding="utf-8"))
    query = OSM_QUERY.format(r=radius_m, lat=site.latitude, lon=site.longitude)
    last = ""
    for attempt in range(6):
        url = OVERPASS[attempt % len(OVERPASS)]
        try:
            resp = requests.post(url, data={"data": query}, headers={"User-Agent": USER_AGENT}, timeout=180)
            if resp.status_code == 200 and resp.text.lstrip().startswith("{"):
                data = resp.json()
                if "elements" in data:
                    raw.write_text(json.dumps(data), encoding="utf-8")
                    return data
            last = f"HTTP {resp.status_code} from {url}"
        except (requests.RequestException, ValueError) as exc:
            last = f"{exc!r} from {url}"
        time.sleep(10 * (attempt + 1))
    raise RuntimeError(f"Overpass failed for {site.site_id}: {last}")


def _simplify(coords: list[tuple[float, float]], tol_deg: float = 0.0004) -> list[list[float]]:
    """Douglas-Peucker on lon/lat pairs (about 40 m), rounded to 5 decimals."""
    if len(coords) < 3:
        return [[round(x, 5), round(y, 5)] for x, y in coords]
    (x1, y1), (x2, y2) = coords[0], coords[-1]
    dx, dy = x2 - x1, y2 - y1
    norm = math.hypot(dx, dy) or 1e-12
    dists = [abs(dy * (x - x1) - dx * (y - y1)) / norm for x, y in coords[1:-1]]
    i = max(range(len(dists)), key=dists.__getitem__)
    if dists[i] > tol_deg:
        left = _simplify(coords[: i + 2], tol_deg)
        return left[:-1] + _simplify(coords[i + 1:], tol_deg)
    return [[round(x1, 5), round(y1, 5)], [round(x2, 5), round(y2, 5)]]


def parse_osm(data: dict, site: Site) -> tuple[list[dict], list[dict]]:
    """(facilities, water) from an Overpass response."""
    facilities, water = [], []
    for e in data.get("elements", []):
        tags = e.get("tags", {})
        geom = e.get("geometry")
        if e["type"] == "node":
            pts = [(e["lon"], e["lat"])]
        elif geom:
            pts = [(g["lon"], g["lat"]) for g in geom]
        else:
            continue
        cls = osm_class(tags)
        if cls:
            lon, lat = float(np.mean([p[0] for p in pts])), float(np.mean([p[1] for p in pts]))
            facilities.append({"cls": cls, "name": tags.get("name:en") or tags.get("name") or "",
                               "lat": round(lat, 6), "lon": round(lon, 6), "source": "OpenStreetMap",
                               "ref": f"osm:{e['type']}/{e['id']}"})
        elif e["type"] == "way" and len(pts) > 1:
            kind = "waterway" if tags.get("waterway") else "waterbody"
            water.append({"kind": kind, "subtype": tags.get("waterway") or tags.get("natural") or tags.get("landuse"),
                          "name": tags.get("name:en") or tags.get("name") or "", "coords": _simplify(pts),
                          "ref": f"osm:way/{e['id']}"})
        elif e["type"] == "relation" and tags.get("natural") == "water" and geom is None:
            continue
    return facilities, water


# ---------------------------------------------------------------- IRT rural facilities
_RURAL_CACHE: list[tuple] | None = None


def _rural_records() -> list[tuple]:
    """All usable IRT rural-facility records, read once per run: (cls, label, lat, lon, file)."""
    global _RURAL_CACHE
    if _RURAL_CACHE is None:
        import shapefile  # pyshp

        _RURAL_CACHE = []
        for name, classes in RURAL_CLASSES.items():
            reader = shapefile.Reader(str(RURAL_DIR / name))
            for rec in reader.iterRecords(fields=["facilitysu", "habitati_1", "lattitude", "longitude"]):
                cls = classes.get(rec["facilitysu"])
                if not cls or rec["lattitude"] is None or rec["longitude"] is None:
                    continue
                label = (rec["facilitysu"] if cls != "panchayat" else "Panchayat office") + (
                    f" — {rec['habitati_1'].title()}" if rec["habitati_1"] else "")
                _RURAL_CACHE.append((cls, label, float(rec["lattitude"]), float(rec["longitude"]), name))
    return _RURAL_CACHE


def rural_facilities(site: Site, radius_km: float = 5.0) -> list[dict]:
    """IRT rural-facility records within ``radius_km`` (coordinates from the record attributes)."""
    out = []
    for cls, label, lat, lon, name in _rural_records():
        if abs(lat - site.latitude) > 0.06 or abs(lon - site.longitude) > 0.06:
            continue
        if haversine_km(site.latitude, site.longitude, lat, lon) <= radius_km:
            out.append({"cls": cls, "name": label, "lat": round(lat, 6), "lon": round(lon, 6),
                        "source": "IRT rural facilities", "ref": f"irt:{name}"})
    return out


def merge_facilities(site: Site, items: list[dict], same_m: float = 150.0) -> list[dict]:
    """Add distance and ring; drop a record of the same class within ``same_m`` of one already kept."""
    kept: list[dict] = []
    for f in sorted(items, key=lambda f: (f["source"] != "OpenStreetMap", not f["name"])):
        d = float(haversine_km(site.latitude, site.longitude, f["lat"], f["lon"]))
        if d > RADII_KM[-1]:
            continue
        if any(k["cls"] == f["cls"] and haversine_km(k["lat"], k["lon"], f["lat"], f["lon"]) * 1000 < same_m for k in kept):
            continue
        kept.append({**f, "dist_km": round(d, 2), "ring": ring_label(d)})
    return sorted(kept, key=lambda f: f["dist_km"])


# ---------------------------------------------------------------- GHSL population
def ghsl_tile_ids(site: Site, margin_m: float = 6000.0) -> list[str]:
    """GHSL 1000 km tiles touched by a square of +/- ``margin_m`` around the site."""
    from pyproj import Transformer

    x, y = Transformer.from_crs("EPSG:4326", "ESRI:54009", always_xy=True).transform(site.longitude, site.latitude)
    ids = set()
    for dx in (-margin_m, margin_m):
        for dy in (-margin_m, margin_m):
            col = math.floor((x + dx - GHSL_LEFT_M) / GHSL_TILE_M) + 1
            row = math.floor((GHSL_TOP_M - (y + dy)) / GHSL_TILE_M) + 1
            ids.add(f"R{row}_C{col}")
    return sorted(ids)


def ghsl_tile(tile_id: str) -> Path:
    """Path to the extracted GeoTIFF of one tile, downloading the zip once."""
    cache = COMMUNITY_DIR / "_ghsl"
    cache.mkdir(parents=True, exist_ok=True)
    tif = cache / f"{GHSL_PREFIX}_{tile_id}.tif"
    if tif.exists():
        return tif
    zpath = cache / f"{GHSL_PREFIX}_{tile_id}.zip"
    if not zpath.exists():
        part = zpath.with_suffix(".part")
        with requests.get(f"{GHSL_BASE}/{zpath.name}", stream=True, timeout=(15, 300)) as resp:
            resp.raise_for_status()
            with open(part, "wb") as fh:
                for chunk in resp.iter_content(1 << 20):
                    fh.write(chunk)
        part.replace(zpath)
    with zipfile.ZipFile(zpath) as z:
        member = next(n for n in z.namelist() if n.lower().endswith(".tif"))
        tif.write_bytes(z.read(member))
    return tif


def ghsl_rings(site: Site) -> dict:
    """People per ring (sum of GHSL cells whose centre lies in the ring)."""
    import rasterio
    from pyproj import Transformer
    from rasterio.windows import from_bounds

    fwd = Transformer.from_crs("EPSG:4326", "ESRI:54009", always_xy=True)
    inv = Transformer.from_crs("ESRI:54009", "EPSG:4326", always_xy=True)
    x, y = fwd.transform(site.longitude, site.latitude)
    totals = {ring_label(r - 0.01): 0.0 for r in RADII_KM}
    cells = {k: 0 for k in totals}
    tiles = ghsl_tile_ids(site)
    seen: set[tuple[float, float]] = set()
    for tile_id in tiles:
        tif = ghsl_tile(tile_id)
        with rasterio.open(tif) as src:
            win = from_bounds(x - 5600, y - 5600, x + 5600, y + 5600, src.transform).round_offsets().round_lengths()
            data = src.read(1, window=win, boundless=True, fill_value=src.nodata if src.nodata is not None else 0)
            tr = src.window_transform(win)
            nodata = src.nodata
        rows, cols = np.indices(data.shape)
        cx = tr.c + (cols + 0.5) * tr.a
        cy = tr.f + (rows + 0.5) * tr.e
        lon, lat = inv.transform(cx, cy)
        dist = haversine_km(site.latitude, site.longitude, lat, lon)
        valid = (data != nodata) & (data >= 0) if nodata is not None else data >= 0
        for i, j in zip(*np.nonzero(valid & (dist <= RADII_KM[-1]))):
            key = (round(float(cx[i, j]), 1), round(float(cy[i, j]), 1))
            if key in seen:  # a cell can appear in two tile windows only at a seam; count it once
                continue
            seen.add(key)
            label = ring_label(float(dist[i, j]))
            totals[label] += float(data[i, j])
            cells[label] += 1
    return {"source": "GHSL GHS-POP R2023A, epoch 2020, 100 m (ESRI:54009)", "tiles": tiles,
            "rings": [{"ring": k, "people": round(v), "cells": cells[k]} for k, v in totals.items()],
            "total_5km": round(sum(totals.values()))}


# ---------------------------------------------------------------- driver
def prepare(site: Site) -> dict:
    """Build and write ``community.json`` for one site."""
    out_dir = COMMUNITY_DIR / site.site_id
    out_dir.mkdir(parents=True, exist_ok=True)
    osm = fetch_osm(site, out_dir)
    osm_fac, water = parse_osm(osm, site)
    facilities = merge_facilities(site, osm_fac + rural_facilities(site))
    pop = ghsl_rings(site)
    raw = (out_dir / "osm_raw.json").read_bytes()
    doc = {
        "site_id": site.site_id, "name": site.label, "lat": site.latitude, "lon": site.longitude,
        "generated_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "radii_km": list(RADII_KM), "population": pop, "facilities": facilities, "water": water,
        "counts": {c: sum(f["cls"] == c for f in facilities) for c in ("school", "health", "panchayat", "community")}
                  | {"waterways": sum(w["kind"] == "waterway" for w in water),
                     "waterbodies": sum(w["kind"] == "waterbody" for w in water)},
        "provenance": {"osm": {"timestamp": osm.get("osm3s", {}).get("timestamp_osm_base"),
                               "sha256": hashlib.sha256(raw).hexdigest()},
                       "irt_rural_facilities": str(RURAL_DIR),
                       "notes": ["GHSL spreads population over built-up area and overstates residents in industrial estates.",
                                 "IRT rural facilities list high schools and above; primary schools are not included.",
                                 "OpenStreetMap coverage of schools and clinics is incomplete in many areas."]},
    }
    (out_dir / "community.json").write_text(json.dumps(doc, indent=1), encoding="utf-8")
    return doc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    who = parser.add_mutually_exclusive_group(required=True)
    who.add_argument("--sites", help="comma-separated site ids from units.csv")
    who.add_argument("--all-active", action="store_true", help="every active unit in units.csv")
    parser.add_argument("--skip-existing", action="store_true", help="leave sites that already have community.json")
    args = parser.parse_args(argv)
    units = {u.site_id: u for u in load_units(active_only=False)}
    ids = [u.site_id for u in load_units()] if args.all_active else args.sites.split(",")
    unknown = [s for s in ids if s not in units]
    if unknown:
        parser.error(f"Unknown site ids: {unknown}")
    if args.skip_existing:
        ids = [s for s in ids if not (COMMUNITY_DIR / s / "community.json").exists()]
    print(f"{len(ids)} sites to prepare", flush=True)
    failed = []
    for sid in ids:
        try:
            doc = prepare(units[sid])
        except Exception as exc:  # keep going; a failed site is retried on the next run with --skip-existing
            failed.append(sid)
            print(f"{sid}: FAILED {exc!r}", flush=True)
            continue
        p = {r["ring"]: r["people"] for r in doc["population"]["rings"]}
        print(f"{sid}: people {p} total {doc['population']['total_5km']}; facilities {doc['counts']}", flush=True)
        time.sleep(2)  # be gentle with the public Overpass service
    print(f"DONE: {len(ids) - len(failed)} prepared, failed: {failed or 'none'}", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
