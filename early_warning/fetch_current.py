"""Fetch one current forecast for every unit, keeping the raw files (CHG-0845, CHG-1015).

All parts use the same lead steps: 3-hourly to 144 h, 6-hourly to 360 h (15 days; the last step
ECMWF open data publish).

Parts (each skipped when its outputs already exist):

* ``ifs_rain``  - ECMWF IFS main forecast and ensemble total precipitation. Global messages, as
  published; raw GRIB kept.
* ``ifs_sfc``   - IFS main-forecast surface weather: 2 m temperature (2t, and its max/min over the
  last 3 or 6 h), 2 m dew point (2d), 10 m wind (10u, 10v), gust (10fg), surface solar radiation
  downwards (ssrd, J m-2 since the run start), surface pressure (sp) and total cloud cover (tcc, 0-1,
  CHG-1035); ensemble gust (10fg) only.
  ECMWF open data publish 10fg over the last hour every 3 h to 90 h, not at all from 93 to 144 h,
  and over 6 h after that; the periods are kept in the output. Temperature, humidity and wind
  come from the main forecast here and their ensemble spread from GEFS: the ECMWF ensemble has no
  area subsetting, and these fields for 51 members would add about 15 GB a day.
* ``noaa``      - NOAA GFS (1 member) and GEFS (31 members) through the NOMADS filter, India box
  only: rain, 2 m temperature (and max/min), 2 m relative humidity, 10 m wind, gust, downward solar
  radiation and surface pressure, one request per member and step (paced). GEFS comes from the
  0.25 degree files to 240 h and from the 0.5 degree files after that (the 0.25 degree files stop
  at 240 h, and the 0.5 degree files carry no gust).

Outputs under ``<EWS_DATA_DIR>``:

* ``raw/ecmwf/run=<R>/{oper,enfo}/<h>h.grib2`` (rain), ``<h>h.sfc.grib2``, ``<h>h.index``;
  ``raw/noaa/run=<R>/{gfs,gefs}/*.grib2``; a ``manifest_*.json`` with sizes, SHA-256, timings and
  (for the AWS host) ECMWF publication times;
* ``forecast_units/model=ifs_oper|ifs_ens/run=<R>.parquet`` (rain, mm since run start, the
  archive format used by the replay);
* ``forecast_units/model=ifs_oper_sfc|ifs_ens_gust|gfs|gefs/run=<R>.parquet`` (long format:
  one row per message and site with ``short_name, start_step, end_step, step_type, value``).

Examples:
    python -m early_warning.fetch_current --run 2026111300 --dry-run
    python -m early_warning.fetch_current --run 2026111300 --parts ifs_rain,ifs_sfc,noaa
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import eccodes
import pandas as pd
import requests

from .config import FORECAST_UNITS_DIR, RAW_DIR
from .ecmwf_open import STREAMS, FetchError, _decode, _get, parse_steps, step_url
from .sites import Site, load_units

STEPS = "3:144:3,150:360:6"
RAW_ECMWF, RAW_NOAA = RAW_DIR / "ecmwf", RAW_DIR / "noaa"  # EWS_RAW_DIR (CHG-1030)
RAIN_COLUMNS = ["site_id", "model", "member", "run_time", "step_h", "valid_time", "tp_mm_since_run_start",
                "grid_lat", "grid_lon", "grid_dist_km", "source_last_modified", "source_host", "fetched_at"]
#: (stream, mirror): data come from Google first for both streams (CHG-1021), because AWS throttles
#: with HTTP 503 even at one request a second (45 of 61 minutes on 2026-11-25 were AWS retries).
#: AWS still carries ECMWF publication times, so one HEAD request per run reads them there
#: (:func:`publication_time`).
MIRROR = {"oper": "google", "enfo": "google"}
#: CHG-1020: a step that still fails on its mirror after the retries is fetched whole (index and
#: ranges) from the other mirror.
FALLBACK_MIRROR = {"google": "aws", "aws": "google"}
#: CHG-1035: ``tcc`` (total cloud cover, 0-1, instantaneous; about 0.47 MB a step, 40 MB a run) for the
#: bulletin's sky icons. Main run only: the ensemble's would be about 2 GB a night.
OPER_SFC = {"2t", "mx2t3", "mn2t3", "mx2t6", "mn2t6", "2d", "10u", "10v", "10fg", "ssrd", "sp", "tcc"}
SFC_PARAMS = {"oper": (OPER_SFC, "ifs_oper_sfc"), "enfo": ({"10fg"}, "ifs_ens_gust")}
INDIA_BOX = {"subregion": "", "leftlon": 68, "rightlon": 98, "toplat": 38, "bottomlat": 6}
#: The NOMADS filter rejects a request naming a field the file lacks: the GEFS 0.5 degree files
#: (used after GEFS_0P25_LAST_H) have no gust, so GUST is added only for the other files.
NOAA_VARS = {"var_APCP": "on", "var_UGRD": "on", "var_VGRD": "on", "var_TMP": "on", "var_TMAX": "on",
             "var_TMIN": "on", "var_RH": "on", "var_DSWRF": "on", "var_PRES": "on",
             "lev_surface": "on", "lev_2_m_above_ground": "on", "lev_10_m_above_ground": "on"}
GUST_VAR = {"var_GUST": "on"}
GEFS_0P25_LAST_H = 240
GEFS_MEMBERS = ["gec00"] + [f"gep{i:02d}" for i in range(1, 31)]
NOMADS = "https://nomads.ncep.noaa.gov/cgi-bin/"
NOMADS_GAP_S = 0.6  # about 100 requests a minute; NOMADS blocks faster clients
_lock = threading.Lock()
#: CHG-1037: ensemble rain is also kept at every grid point within this distance of each site, for the
#: bulletin's "up to N mm possible" (neighbourhood maximum, NMEP; Schwartz and Sobash 2017). 25 km
#: chosen by the 27 Oct - 27 Nov 2026 backtest against IMD (possible_rain_backtest).
NEIGHBOUR_KM = 25.0
NB_COLUMNS = ["site_id", "member", "run_time", "step_h", "point", "grid_lat", "grid_lon", "grid_dist_km",
              "tp_mm_since_run_start"]


class NoMessages(RuntimeError):
    """The step file exists but holds none of the requested fields."""


def log(msg: str) -> None:
    with _lock:
        print(f"{datetime.now(timezone.utc):%H:%M:%S} {msg}", flush=True)


def _sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".part")
    tmp.write_bytes(data)
    tmp.replace(path)


def _ecmwf_step(run: datetime, stream: str, h: int, params: set[str], suffix: str) -> tuple[list[requests.Response], dict]:
    """Fetch the selected messages of one step, falling back to the other mirror if the stream's mirror fails.

    The returned info names the host that served the step; only AWS carries ECMWF publication times.
    """
    mirrors = [MIRROR[stream], FALLBACK_MIRROR[MIRROR[stream]]]
    for n, mirror in enumerate(mirrors):
        try:
            return _ecmwf_step_from(run, stream, h, params, suffix, mirror)
        except FetchError as exc:
            if n == len(mirrors) - 1:
                raise
            log(f"IFS {stream} {h} h: {mirror} failed ({exc}); trying {mirrors[n + 1]}")
    raise AssertionError("unreachable")


def _ecmwf_step_from(run: datetime, stream: str, h: int, params: set[str], suffix: str,
                     mirror: str) -> tuple[list[requests.Response], dict]:
    """Fetch the selected surface messages of one step from one mirror and keep them (and the index) on disk."""
    base = step_url(run, stream, h, mirror=mirror)
    index = _get(base + ".index").text
    entries = sorted((e for e in map(json.loads, filter(None, index.splitlines()))
                      if e.get("levtype") == "sfc" and e.get("param") in params), key=lambda e: e["_offset"])
    if not entries:
        raise NoMessages(f"no {sorted(params)} messages at {base}")
    with ThreadPoolExecutor(max_workers=8) as pool:
        resps = list(pool.map(lambda e: _get(base + ".grib2", (e["_offset"], e["_length"])), entries))
    blob = b"".join(r.content for r in resps)
    d = RAW_ECMWF / f"run={run:%Y%m%d%H}" / stream
    _write(d / f"{h}h.index", index.encode())
    _write(d / f"{h}h{suffix}.grib2", blob)
    modified = resps[0].headers.get("Last-Modified") if mirror == "aws" else None
    return resps, {"step_h": h, "messages": len(entries), "bytes": len(blob), "sha256": _sha(blob),
                   "last_modified": modified, "host": mirror}


def decode_long(path: Path, model: str, run: datetime, sites: list[Site]) -> list[dict]:
    """One row per (message, site) with the value at the nearest grid point; periods kept explicit."""
    rows, near = [], {}
    with open(path, "rb") as fh:
        while (gid := eccodes.codes_grib_new_from_file(fh)) is not None:
            try:
                g = lambda k, d=None: eccodes.codes_get(gid, k) if eccodes.codes_is_defined(gid, k) else d
                key = tuple(g(k) for k in ("Ni", "Nj", "latitudeOfFirstGridPointInDegrees", "longitudeOfFirstGridPointInDegrees"))
                if key not in near:
                    near[key] = [eccodes.codes_grib_find_nearest(gid, s.latitude, s.longitude)[0] for s in sites]
                ns = near[key]
                vals = eccodes.codes_get_double_elements(gid, "values", [int(n.index) for n in ns])
                miss = g("missingValue")
                meta = dict(model=model, run_time=run, short_name=g("shortName"), units=g("units"), level=g("level"),
                            type_of_level=g("typeOfLevel"), step_type=g("stepType"), start_step=int(g("startStep")),
                            end_step=int(g("endStep")), member=int(g("perturbationNumber", g("number", 0)) or 0))
            finally:
                eccodes.codes_release(gid)
            for s, n, v in zip(sites, ns, vals):
                rows.append({**meta, "site_id": s.site_id, "value": None if v == miss else float(v),
                             "valid_time": run + timedelta(hours=meta["end_step"]), "grid_lat": float(n.lat),
                             "grid_lon": float(n.lon), "grid_dist_km": float(n.distance)})
    return rows


def _save(model: str, run: datetime, frame: pd.DataFrame, sort: list[str]) -> Path:
    out = FORECAST_UNITS_DIR / f"model={model}" / f"run={run:%Y%m%d%H}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    frame = frame.assign(fetched_at=datetime.now(timezone.utc)).sort_values(sort)
    tmp = out.with_suffix(".tmp")
    frame.to_parquet(tmp, index=False)
    tmp.replace(out)
    log(f"{model}: wrote {len(frame)} rows for {frame['site_id'].nunique()} sites, {frame['member'].nunique()} members")
    return out


def _manifest(root: Path, name: str, doc: dict) -> None:
    _write(root / f"manifest_{name}.json", json.dumps(doc, indent=1).encode())


def publication_time(run: datetime, stream: str, step_h: int, tries: int = 6) -> str | None:
    """ECMWF publication time of a step: the Last-Modified header of its index on AWS (CHG-1021).

    One HEAD request, retried while AWS throttles; None if it never answers (the page then assumes
    run time + 8 h).
    """
    url = step_url(run, stream, step_h, mirror="aws") + ".index"
    for attempt in range(tries):
        try:
            r = requests.head(url, timeout=30)
            if r.status_code == 200:
                return r.headers.get("Last-Modified")
        except requests.RequestException:
            pass
        time.sleep(min(30.0, 2.0 ** attempt))
    log(f"no AWS publication time for {url}")
    return None


def _km(a: float, b: float, c: float, d: float) -> float:
    import math
    p = math.pi / 180
    return 6371 * 2 * math.asin(math.sqrt(math.sin((c - a) * p / 2) ** 2
                                          + math.cos(a * p) * math.cos(c * p) * math.sin((d - b) * p / 2) ** 2))


def neighbour_points(geometry: tuple, sites: list[Site], radius_km: float = NEIGHBOUR_KM) -> dict[str, list[tuple]]:
    """site_id -> [(flat index, lat, lon, km)] of the grid points within ``radius_km`` of the site.

    ``geometry`` = (Ni, Nj, lat of first point, lon of first point, dlat, dlon) of a regular
    lat/lon grid scanned north to south and west to east (ECMWF open data: 90N, 180E, 0.25 deg).
    The nearest point is always included (it lies within half a grid diagonal).
    """
    ni, nj, lat0, lon0, dlat, dlon = geometry
    out = {}
    for s in sites:
        r0 = round((lat0 - s.latitude) / dlat)
        c0 = round(((s.longitude - lon0) % 360.0) / dlon)
        span = int(radius_km // (111.0 * min(dlat, dlon))) + 2
        pts = []
        for dr in range(-span, span + 1):
            for dc in range(-span, span + 1):
                r, c = r0 + dr, (c0 + dc) % ni
                if not 0 <= r < nj:
                    continue
                la, lo = lat0 - r * dlat, (lon0 + c * dlon + 180.0) % 360.0 - 180.0
                d = _km(s.latitude, s.longitude, la, lo)
                if d <= radius_km or (dr == 0 and dc == 0):
                    pts.append((r * ni + c, la, lo, d))
        out[s.site_id] = sorted(pts, key=lambda p: p[3])
    return out


def decode_neighbourhood(message: bytes, sites: list[Site], run: datetime, step_h: int,
                         cache: dict) -> list[dict]:
    """Ensemble tp (mm since run start) at every grid point within NEIGHBOUR_KM of each site."""
    gid = eccodes.codes_new_from_message(message)
    try:
        g = lambda k: eccodes.codes_get(gid, k)  # noqa: E731
        geometry = (g("Ni"), g("Nj"), g("latitudeOfFirstGridPointInDegrees"), g("longitudeOfFirstGridPointInDegrees"),
                    g("jDirectionIncrementInDegrees"), g("iDirectionIncrementInDegrees"))
        if geometry not in cache:
            cache[geometry] = neighbour_points(geometry, sites)
        pts = cache[geometry]
        flat = [p[0] for sid in pts for p in pts[sid]]
        vals = eccodes.codes_get_double_elements(gid, "values", flat)
        scale = 1000.0 if g("units") == "m" else 1.0
        member, miss = int(g("number")), g("missingValue")
    finally:
        eccodes.codes_release(gid)
    rows, k = [], 0
    for sid, plist in pts.items():
        for n, (_i, la, lo, d) in enumerate(plist):
            v = vals[k]
            k += 1
            rows.append({"site_id": sid, "member": member, "run_time": run, "step_h": step_h, "point": n,
                         "grid_lat": la, "grid_lon": lo, "grid_dist_km": round(d, 1),
                         "tp_mm_since_run_start": None if v == miss else float(v) * scale})
    return rows


def fetch_ifs_rain(run: datetime, sites: list[Site], steps: list[int]) -> None:
    """IFS main forecast and ensemble rain, archive format (mm since run start)."""
    root, manifest = RAW_ECMWF / f"run={run:%Y%m%d%H}", {"run": f"{run:%Y%m%d%H}", "streams": {}}
    nb_rows, nb_cache = [], {}
    for stream in ("oper", "enfo"):
        t0, rows, files = time.time(), [], []
        # A step served by AWS keeps its own time; otherwise the run's last step stands for the run.
        published = publication_time(run, stream, steps[-1]) if stream == "oper" else None

        def one(h: int):
            resps, info = _ecmwf_step(run, stream, h, {"tp"}, "")
            out = []
            nb = []
            for r in resps:
                for row in _decode(r.content, sites, run, h):
                    row.update(source_last_modified=info["last_modified"] or published, source_host=info["host"],
                               model=STREAMS[stream][1], run_time=run)
                    out.append(row)
                if stream == "enfo":
                    nb += decode_neighbourhood(r.content, sites, run, h, nb_cache)
            return info, out, nb

        with ThreadPoolExecutor(max_workers=3) as pool:
            for n, (info, out, nb) in enumerate(pool.map(one, steps), 1):
                files.append(info)
                rows += out
                nb_rows += nb
                if n % 8 == 0 or n == len(steps):
                    log(f"IFS {stream} rain {n}/{len(steps)} steps, {sum(f['bytes'] for f in files) / 1e9:.2f} GB")
        manifest["streams"][stream] = {"mirror": MIRROR[stream], "seconds": round(time.time() - t0, 1),
                                       "bytes": sum(f["bytes"] for f in files), "files": files}
        _manifest(root, "rain", manifest)
        _save(STREAMS[stream][1], run, pd.DataFrame(rows)[RAIN_COLUMNS[:-1]], ["site_id", "member", "step_h"])
    if nb_rows:  # CHG-1037: neighbourhood rain for "up to N mm possible"
        _save("ifs_ens_nb", run, pd.DataFrame(nb_rows)[NB_COLUMNS], ["site_id", "member", "point", "step_h"])


def fetch_ifs_sfc(run: datetime, sites: list[Site], steps: list[int]) -> None:
    """IFS main-forecast surface weather, ensemble gust (long format)."""
    root, manifest = RAW_ECMWF / f"run={run:%Y%m%d%H}", {"run": f"{run:%Y%m%d%H}", "streams": {}}
    for stream, (params, model) in SFC_PARAMS.items():
        t0, files = time.time(), []
        ok_steps = []
        with ThreadPoolExecutor(max_workers=3) as pool:
            def one(h: int):
                try:
                    return _ecmwf_step(run, stream, h, params, ".sfc")[1]
                except NoMessages:  # e.g. the ensemble publishes no 10fg at 93-144 h
                    return {"step_h": h, "messages": 0, "bytes": 0}
            for info in pool.map(one, steps):
                files.append(info)
                if info["messages"]:
                    ok_steps.append(info["step_h"])
        manifest["streams"][stream] = {"mirror": MIRROR[stream], "params": sorted(params), "seconds": round(time.time() - t0, 1),
                                       "bytes": sum(f["bytes"] for f in files), "files": files}
        _manifest(root, "sfc", manifest)
        rows = []
        for h in ok_steps:
            rows += decode_long(root / stream / f"{h}h.sfc.grib2", model, run, sites)
        _save(model, run, pd.DataFrame(rows), ["site_id", "member", "short_name", "end_step"])
        log(f"IFS {stream} surface: {len(ok_steps)}/{len(steps)} steps with messages")


_last_request = [0.0]
_session = requests.Session()


def _nomads(script: str, file: str, dir_: str, path: Path, variables: dict[str, str]) -> tuple[bytes, bool]:
    """One NOMADS filter request (India box), paced and retried; reuses a file already on disk."""
    if path.exists() and path.stat().st_size > 0:
        return path.read_bytes(), True
    last = ""
    for attempt in range(8):
        wait = NOMADS_GAP_S - (time.time() - _last_request[0])
        if wait > 0:
            time.sleep(wait)
        _last_request[0] = time.time()
        try:
            r = _session.get(NOMADS + script, params={"file": file, "dir": dir_, **INDIA_BOX, **variables}, timeout=(15, 120))
            if r.status_code == 200 and r.content[:4] == b"GRIB":
                _write(path, r.content)
                return r.content, False
            last = f"HTTP {r.status_code} {r.content[:80]!r}"
        except requests.RequestException as exc:
            last = repr(exc)
        log(f"NOMADS retry {attempt + 1} {file}: {last}")
        time.sleep(min(120, 5 * 2 ** attempt))
    raise RuntimeError(f"NOMADS failed for {file}: {last}")


def noaa_jobs(run: datetime, steps: list[int]) -> list[tuple[str, str, str, str, str, int, dict[str, str]]]:
    """(model, member, filter script, file, directory, lead, variables) for every NOMADS request."""
    day, hh = f"{run:%Y%m%d}", f"{run:%H}"
    with_gust = {**NOAA_VARS, **GUST_VAR}
    jobs = [("gfs", "gfs", "filter_gfs_0p25.pl", f"gfs.t{hh}z.pgrb2.0p25.f{h:03d}", f"/gfs.{day}/{hh}/atmos", h, with_gust)
            for h in steps]
    for m in GEFS_MEMBERS:
        for h in steps:
            if h <= GEFS_0P25_LAST_H:
                jobs.append(("gefs", m, "filter_gefs_atmos_0p25s.pl", f"{m}.t{hh}z.pgrb2s.0p25.f{h:03d}",
                             f"/gefs.{day}/{hh}/atmos/pgrb2sp25", h, with_gust))
            else:
                jobs.append(("gefs", m, "filter_gefs_atmos_0p50a.pl", f"{m}.t{hh}z.pgrb2a.0p50.f{h:03d}",
                             f"/gefs.{day}/{hh}/atmos/pgrb2ap5", h, NOAA_VARS))
    return jobs


def fetch_noaa(run: datetime, sites: list[Site], steps: list[int]) -> None:
    """GFS and GEFS rain, temperature, humidity, wind, gust, radiation and pressure, India box (long format)."""
    root = RAW_NOAA / f"run={run:%Y%m%d%H}"
    jobs = noaa_jobs(run, steps)
    t0, files = time.time(), {"gfs": [], "gefs": []}
    for n, (model, member, script, file, dir_, h, variables) in enumerate(jobs, 1):
        path = root / model / (f"gfs.f{h:03d}.grib2" if model == "gfs" else f"{member}.f{h:03d}.grib2")
        blob, reused = _nomads(script, file, dir_, path, variables)
        files[model].append({"file": path.name, "bytes": len(blob), "sha256": _sha(blob), "reused": reused})
        if n % 100 == 0 or n == len(jobs):
            log(f"NOAA {n}/{len(jobs)} files, {sum(f['bytes'] for v in files.values() for f in v) / 1e6:.1f} MB, "
                f"{(time.time() - t0) / 60:.1f} min")
    _manifest(root, "noaa", {"box": INDIA_BOX, "vars": {**NOAA_VARS, **GUST_VAR}, "gefs_0p25_last_h": GEFS_0P25_LAST_H, "seconds": round(time.time() - t0, 1),
                             **{m: {"bytes": sum(f["bytes"] for f in v), "files": v} for m, v in files.items()}})
    for model in ("gfs", "gefs"):
        rows = []
        for f in sorted((root / model).glob("*.grib2")):
            rows += decode_long(f, model, run, sites)
        _save(model, run, pd.DataFrame(rows), ["site_id", "member", "short_name", "end_step"])


PARTS = {"ifs_rain": (fetch_ifs_rain, ["ifs_oper", "ifs_ens", "ifs_ens_nb"]), "ifs_sfc": (fetch_ifs_sfc, ["ifs_oper_sfc", "ifs_ens_gust"]),
         "noaa": (fetch_noaa, ["gfs", "gefs"])}


def outputs_exist(part: str, run: datetime) -> bool:
    return all((FORECAST_UNITS_DIR / f"model={m}" / f"run={run:%Y%m%d%H}.parquet").exists() for m in PARTS[part][1])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", required=True, help="forecast run YYYYMMDDHH (00 or 12 UTC)")
    parser.add_argument("--parts", default="ifs_rain,ifs_sfc,noaa", help=f"comma-separated, from {sorted(PARTS)}")
    parser.add_argument("--steps", default=STEPS, help="lead hours, e.g. '3:144:3,150:360:6'")
    parser.add_argument("--dry-run", action="store_true", help="list what would be fetched and exit")
    args = parser.parse_args(argv)
    run = datetime.strptime(args.run, "%Y%m%d%H").replace(tzinfo=timezone.utc)
    if run.hour not in (0, 12):
        parser.error("only the 00 and 12 UTC runs are supported")
    parts = args.parts.split(",")
    if set(parts) - set(PARTS):
        parser.error(f"unknown parts: {set(parts) - set(PARTS)}")
    sites, steps = load_units(), parse_steps(args.steps)
    todo = [p for p in parts if not outputs_exist(p, run)]
    print(f"run {args.run}: {len(sites)} active units, {len(steps)} steps ({steps[0]}..{steps[-1]} h); "
          f"to fetch: {todo or 'nothing'}; already on disk: {[p for p in parts if p not in todo] or 'none'}")
    if args.dry_run or not todo:
        return 0
    errors = []

    def guard(part: str) -> None:
        try:
            PARTS[part][0](run, sites, steps)
        except Exception as exc:  # report and let the other parts finish
            errors.append(f"{part}: {exc!r}")
            log(f"FAILED {part}: {exc!r}")

    # ECMWF and NOAA are different hosts: run the NOAA part alongside the ECMWF parts.
    ecmwf = [p for p in todo if p != "noaa"]
    threads = [threading.Thread(target=lambda: [guard(p) for p in ecmwf])]
    if "noaa" in todo:
        threads.append(threading.Thread(target=guard, args=("noaa",)))
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    log("ALL DONE" if not errors else f"FINISHED WITH ERRORS {errors}")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
