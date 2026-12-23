"""Survey of India village boundaries around each site (CHG-0885).

Source: Survey of India, "Village Boundary Data Base of Entire India", one zipped vector file per
State/UT, downloaded directly from the public page below (no login). The page states no version
and no licence terms; the data is used **internally only** (user ruling, 2026-11-17), as in the
sibling Visualize Rivers project. Each download is recorded with URL, date, size and sha256.

For every requested site this keeps the villages whose boundary touches the 5 km study circle
(whole villages, not clipped), simplified to about 10 m, and writes them into the site's existing
``community.json`` under ``villages`` with a ``provenance.soi_villages`` record. Nothing else in
``community.json`` changes. Sites in States/UTs the page does not cover (e.g. Assam, Jammu &
Kashmir) get an empty list and a status note.

Outputs (outside git): ``<data>/reference/soi/<FILE>.zip`` plus the extracted files, and
``<data>/reference/soi/downloads.json``.

Example:
    python -m early_warning.soi_villages --all-active              # dry run: states, URLs, cache
    python -m early_warning.soi_villages --sites GUM --apply       # download if needed, write villages
    python -m early_warning.soi_villages --all-active --apply
"""
from __future__ import annotations

import argparse
import hashlib
import html
import json
import math
import re
import sys
import time
import zipfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests

from .community import COMMUNITY_DIR, RADII_KM, _simplify
from .config import DATA_DIR
from .sites import Site, load_units

SOI_PAGE = "https://surveyofindia.gov.in/pages/village-boundary-data-base-of-entire-india"
SOI_BASE = "https://surveyofindia.gov.in"
SOI_DIR = DATA_DIR / "reference" / "soi"
USER_AGENT = "Mozilla/5.0 (compatible; ews-demo/0.1)"
LICENCE_NOTE = ("Survey of India Village Boundary Data Base; no licence terms published on the download page. "
                "Internal use only (user ruling 2026-11-17); not for redistribution.")
SIMPLIFY_DEG = 0.0001  # about 10 m


def norm_state(name: str) -> str:
    """Upper-case letters only, so 'Tamil Nadu', 'Tamilnadu' and 'TAMIL_NADU' compare equal."""
    return re.sub(r"[^A-Z]", "", html.unescape(name).upper().replace("&", "AND"))


#: Our units.csv state names whose letters differ from the page's row label.
STATE_ALIASES = {"ANDAMANANDNICOBARISLANDS": "ANDAMANANDNICOBARISLAND"}


def parse_state_links(page_html: str) -> dict[str, str]:
    """{normalised state: absolute zip URL} from the download table (row label, then its link)."""
    links: dict[str, str] = {}
    for label, href in re.findall(r"<td>\s*([^<]*?[A-Za-z][^<]*?)\s*</td>\s*<td>\s*<a[^>]*href=\"([^\"]+\.zip)\"",
                                  page_html, flags=re.S):
        path = html.unescape(href)
        links[norm_state(label)] = SOI_BASE + quote(path, safe="/_-.")
    return links


def state_key(state: str) -> str:
    k = norm_state(state)
    return STATE_ALIASES.get(k, k)


# ---------------------------------------------------------------- geometry
def _local_km(lon: float, lat: float, lon0: float, lat0: float) -> tuple[float, float]:
    """Equirectangular km offsets from (lon0, lat0); within 0.5 % at 5 km."""
    return (lon - lon0) * 111.32 * math.cos(math.radians(lat0)), (lat - lat0) * 110.57


def _seg_dist(px: float, py: float, ax: float, ay: float, bx: float, by: float) -> float:
    dx, dy = bx - ax, by - ay
    t = 0.0 if dx == dy == 0 else max(0.0, min(1.0, ((px - ax) * dx + (py - ay) * dy) / (dx * dx + dy * dy)))
    return math.hypot(px - (ax + t * dx), py - (ay + t * dy))


def _inside(px: float, py: float, ring: list[tuple[float, float]]) -> bool:
    hit = False
    for (x1, y1), (x2, y2) in zip(ring, ring[1:] + ring[:1]):
        if (y1 > py) != (y2 > py) and px < x1 + (py - y1) * (x2 - x1) / (y2 - y1):
            hit = not hit
    return hit


def touches_circle(rings_lonlat: list[list[tuple[float, float]]], lon0: float, lat0: float, radius_km: float) -> bool:
    """True when the polygon (outer rings and holes, lon/lat) shares any point with the circle."""
    rings = [[_local_km(x, y, lon0, lat0) for x, y in r] for r in rings_lonlat if len(r) >= 3]
    for r in rings:
        if any(_seg_dist(0.0, 0.0, *a, *b) <= radius_km for a, b in zip(r, r[1:] + r[:1])):
            return True  # an edge comes within the radius
    # no edge near: the circle is either wholly inside the polygon or wholly outside it
    return sum(_inside(0.0, 0.0, r) for r in rings) % 2 == 1


# ---------------------------------------------------------------- download
def _load_log() -> dict:
    p = SOI_DIR / "downloads.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}


def ensure_state(url: str) -> Path:
    """Path to the state's .shp, downloading and extracting the zip once (logged in downloads.json)."""
    SOI_DIR.mkdir(parents=True, exist_ok=True)
    zname = Path(url.split("/")[-1].replace("%20", " ").replace("%26", "&")).name
    zpath = SOI_DIR / zname
    out_dir = SOI_DIR / zpath.stem
    if not zpath.exists():
        part = zpath.with_suffix(".part")
        last = ""
        part.unlink(missing_ok=True)
        total = 0
        for attempt in range(12):  # the server drops long transfers (~57 MB); resume with a Range request
            try:
                have = part.stat().st_size if part.exists() else 0
                headers = {"User-Agent": USER_AGENT} | ({"Range": f"bytes={have}-"} if have else {})
                with requests.get(url, stream=True, timeout=(15, 600), headers=headers) as resp:
                    resp.raise_for_status()
                    if "zip" not in resp.headers.get("Content-Type", ""):
                        raise RuntimeError(f"{url}: expected a zip, got {resp.headers.get('Content-Type')}")
                    if have and resp.status_code != 206:
                        have = 0  # the server ignored the range: start again
                    total = have + int(resp.headers.get("Content-Length", 0))
                    with open(part, "ab" if have else "wb") as fh:
                        for chunk in resp.iter_content(1 << 20):
                            fh.write(chunk)
                if total and part.stat().st_size != total:
                    raise requests.exceptions.ChunkedEncodingError(f"{part.stat().st_size} of {total} bytes")
                break
            except (requests.exceptions.ChunkedEncodingError, requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout) as exc:
                last = repr(exc)
                time.sleep(min(5 * (attempt + 1), 30))
        else:
            part.unlink(missing_ok=True)
            raise RuntimeError(f"{url}: download failed after 12 attempts: {last}")
        part.replace(zpath)
        log = _load_log()
        log[zname] = {"url": url, "downloaded_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                      "bytes": zpath.stat().st_size, "sha256": hashlib.sha256(zpath.read_bytes()).hexdigest(),
                      "licence": LICENCE_NOTE}
        (SOI_DIR / "downloads.json").write_text(json.dumps(log, indent=1), encoding="utf-8")
    if not out_dir.exists():
        with zipfile.ZipFile(zpath) as z:
            z.extractall(out_dir)
    shps = sorted(out_dir.rglob("*.shp"))
    if len(shps) != 1:
        raise RuntimeError(f"{zpath}: expected one .shp, found {[s.name for s in shps]}")
    return shps[0]


# ---------------------------------------------------------------- selection
def villages_for_sites(shp: Path, sites: list[Site], radius_km: float = RADII_KM[-1]) -> dict[str, list[dict]]:
    """Villages touching each site's circle, read in one pass over the state file."""
    import shapefile  # pyshp
    from pyproj import CRS, Transformer

    prj = shp.with_suffix(".prj")
    crs = CRS.from_wkt(prj.read_text()) if prj.exists() else CRS.from_epsg(4326)
    to_src = Transformer.from_crs("EPSG:4326", crs, always_xy=True)
    to_ll = Transformer.from_crs(crs, "EPSG:4326", always_xy=True)
    pad = (radius_km + 1.5) * 1000 if crs.is_projected else (radius_km + 1.5) / 100.0
    boxes = {}
    for s in sites:
        x, y = to_src.transform(s.longitude, s.latitude)
        boxes[s.site_id] = (x - pad, y - pad, x + pad, y + pad)
    out: dict[str, list[dict]] = {s.site_id: [] for s in sites}
    by_id = {s.site_id: s for s in sites}
    reader = shapefile.Reader(str(shp))
    names = [f[0].lower() for f in reader.fields[1:]]  # field-name case varies between State files
    skipped = 0
    for i in range(len(reader)):
        try:
            shape = reader.shape(i)
        except shapefile.ShapefileException:  # e.g. a PolygonZ record with no points (Madhya Pradesh)
            skipped += 1
            continue
        if not shape.points:
            skipped += 1
            continue
        b = shape.bbox
        hits = [sid for sid, (x0, y0, x1, y1) in boxes.items() if b[0] <= x1 and b[2] >= x0 and b[1] <= y1 and b[3] >= y0]
        if not hits:
            continue
        pts, parts = shape.points, list(shape.parts) + [len(shape.points)]
        rings = []
        for a, z in zip(parts, parts[1:]):
            xs, ys = zip(*[(p[0], p[1]) for p in pts[a:z]])
            lon, lat = to_ll.transform(xs, ys)
            rings.append(list(zip(lon, lat)))
        rec = dict(zip(names, reader.record(i)))
        for sid in hits:
            s = by_id[sid]
            if touches_circle(rings, s.longitude, s.latitude, radius_km):
                simplified = [_simplify(r, SIMPLIFY_DEG) for r in rings]
                out[sid].append({"name": str(rec.get("vill_name") or "").strip(),
                                 "category": str(rec.get("vill_cat") or "").strip(),
                                 "district": str(rec.get("district") or "").strip(),
                                 "subdistrict": str(rec.get("subdist") or "").strip(),
                                 "lgd": str(rec.get("vill_lgd") or "").strip(),
                                 "rings": [r for r in simplified if len(r) >= 4]})
    if skipped:
        print(f"  {shp.name}: skipped {skipped} record(s) without geometry", flush=True)
    for v in out.values():
        v.sort(key=lambda d: d["name"])
    return out


def write_villages(site_id: str, villages: list[dict], provenance: dict) -> None:
    """Add ``villages`` and ``provenance.soi_villages`` to the site's community.json; nothing else changes."""
    path = COMMUNITY_DIR / site_id / "community.json"
    doc = json.loads(path.read_text(encoding="utf-8"))
    doc["villages"] = villages
    doc.setdefault("provenance", {})["soi_villages"] = provenance
    path.write_text(json.dumps(doc, indent=1), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    who = parser.add_mutually_exclusive_group(required=True)
    who.add_argument("--sites", help="comma-separated site ids from units.csv")
    who.add_argument("--all-active", action="store_true", help="every active unit in units.csv")
    parser.add_argument("--apply", action="store_true", help="download missing states and write villages (default: dry run)")
    args = parser.parse_args(argv)
    units = {u.site_id: u for u in load_units(active_only=False)}
    ids = [u.site_id for u in load_units()] if args.all_active else args.sites.split(",")
    unknown = [s for s in ids if s not in units]
    if unknown:
        parser.error(f"Unknown site ids: {unknown}")
    missing_comm = [s for s in ids if not (COMMUNITY_DIR / s / "community.json").exists()]
    if missing_comm:
        parser.error(f"No community.json yet (run early_warning.community first): {missing_comm}")
    resp = requests.get(SOI_PAGE, timeout=60, headers={"User-Agent": USER_AGENT})
    resp.raise_for_status()
    links = parse_state_links(resp.text)
    by_state: dict[str, list[Site]] = defaultdict(list)
    for sid in ids:
        by_state[state_key(units[sid].state)].append(units[sid])
    print(f"{len(links)} State/UT files on the page; {len(ids)} sites in {len(by_state)} States/UTs")
    for st, sites in sorted(by_state.items()):
        url = links.get(st)
        name = url.split("/")[-1] if url else None
        cached = bool(name) and (SOI_DIR / name.replace("%20", " ").replace("%26", "&")).exists()
        print(f"  {st}: {len(sites)} site(s) · {('cached ' if cached else 'download ') + name if url else 'NOT ON THE PAGE'}")
    if not args.apply:
        print("Dry run: nothing downloaded or written. Add --apply.")
        return 0
    for st, sites in sorted(by_state.items()):
        url = links.get(st)
        when = datetime.now(timezone.utc).isoformat(timespec="seconds")
        if not url:
            for s in sites:
                write_villages(s.site_id, [], {"status": "NOT_AVAILABLE", "reason": f"{s.state} is not on the Survey of India download page",
                                               "page": SOI_PAGE, "checked_utc": when})
                print(f"{s.site_id}: no Survey of India file for {s.state}")
            continue
        shp = ensure_state(url)
        rec = _load_log().get(Path(shp.parent.name + ".zip").name, {})
        found = villages_for_sites(shp, sites)
        for s in sites:
            prov = {"status": "PRESENT" if found[s.site_id] else "NONE_FOUND", "source": "Survey of India, Village Boundary Data Base",
                    "page": SOI_PAGE, "url": url, "file": shp.name, "sha256": rec.get("sha256"),
                    "downloaded_utc": rec.get("downloaded_utc"), "selected_utc": when, "radius_km": RADII_KM[-1],
                    "selection": "whole villages whose boundary touches the 5 km circle; simplified ~10 m",
                    "licence": LICENCE_NOTE}
            write_villages(s.site_id, found[s.site_id], prov)
            print(f"{s.site_id}: {len(found[s.site_id])} villages ({s.state})", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
