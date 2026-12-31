"""Training data for rainfall post-processing: ECMWF ensemble day-1 rain on IMD's grid (2026-11-29).

Phase 1 of the statistical post-processing study (EMOS first, machine learning later). For each
forecast day D, the 12 UTC ensemble run of D-1 (51 members: control 0 and 50 perturbed) gives the
rain over IMD's day, 08:30 IST on D to 08:30 IST on D+1 (steps 15 to 39 = 03 to 03 UTC), at every
0.25 deg grid point within ``RADIUS_KM`` of any active site. ECMWF open data (0.25 deg from
1 Feb 2024) and IMD's gridded rainfall share the same 0.25 deg points (multiples of 0.25 deg), so
every stored point has an IMD value for the same window (the IMD file dated D+1).

Output: ``<out>/month=YYYY-MM.npz`` holding ``days`` (YYYYMMDD strings), ``lat``/``lon`` of the
points, and ``rain`` (days x 51 members x points, mm, float32; NaN when a member is missing).
A month already written is skipped, so a broken run resumes. Only the two tp steps per day are
downloaded (about 85 MB a day); the global fields are never stored.

Run once in a separate ArcGIS Online notebook (fast download), then copy the files locally:
    python -m early_warning.training_data --start 2024-02-02 --end 2026-11-28 --out /arcgis/home/reews_training
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import requests

RADIUS_KM = 100.0
MEMBERS = 51
STEP_A, STEP_B = 15, 39
GOOGLE = "https://storage.googleapis.com/ecmwf-open-data"
AWS = "https://ecmwf-forecasts.s3.eu-central-1.amazonaws.com"


def grid_points(units, radius_km: float = RADIUS_KM) -> tuple[np.ndarray, np.ndarray]:
    """Lat/lon of every 0.25 deg point within ``radius_km`` of any site (sorted, unique)."""
    from .verify_day1 import km

    pts = set()
    span = int(radius_km / 27.0) + 2
    for u in units:
        la0, lo0 = round(u.latitude / 0.25) * 0.25, round(u.longitude / 0.25) * 0.25
        for dr in range(-span, span + 1):
            for dc in range(-span, span + 1):
                la, lo = la0 + dr * 0.25, lo0 + dc * 0.25
                if km(u.latitude, u.longitude, la, lo) <= radius_km:
                    pts.add((round(la, 2), round(lo, 2)))
    lat, lon = zip(*sorted(pts))
    return np.array(lat), np.array(lon)


def _urls(run: pd.Timestamp, step: int) -> list[str]:
    """Candidate paths of the ensemble file: the archive moved from ``0p25/`` to ``ifs/0p25/`` in late
    February 2024 (the 28 and 29 Feb runs are already under the new layout), so both are tried."""
    d = f"{run:%Y%m%d}"
    layouts = ["0p25", "ifs/0p25"] if run < pd.Timestamp("2024-03-01T00:00Z") else ["ifs/0p25", "0p25"]
    return [f"{d}/12z/{lay}/enfo/{d}120000-{step}h-enfo-ef" for lay in layouts]


def _get(url: str, headers: dict | None = None, tries: int = 6) -> requests.Response:
    last = None
    for k in range(tries):
        try:
            r = requests.get(url, headers=headers or {}, timeout=120)
            if r.status_code in (200, 206):
                return r
            last = f"HTTP {r.status_code}"
            if r.status_code == 404:
                break
        except requests.RequestException as exc:
            last = repr(exc)
        time.sleep(min(30, 2 ** k))
    raise RuntimeError(f"{last} for {url}")


def _step_fields(run: pd.Timestamp, step: int, flat: np.ndarray) -> dict[int, np.ndarray]:
    """member -> tp (mm since run start) at the flat grid indices, for one step (Google, then AWS)."""
    import eccodes

    idx = None
    for path in _urls(run, step):
        for base in (GOOGLE, AWS):
            try:
                idx = [json.loads(l) for l in _get(f"{base}/{path}.index").text.splitlines() if l]
                break
            except RuntimeError:
                idx = None
        if idx:
            break
    if not idx:
        raise RuntimeError(f"no index for {_urls(run, step)}")
    entries = [e for e in idx if e.get("param") == "tp"]

    def one(e):
        blob = _get(f"{base}/{path}.grib2", {"Range": f"bytes={e['_offset']}-{e['_offset'] + e['_length'] - 1}"}).content
        g = eccodes.codes_new_from_message(blob)
        try:
            vals = np.asarray(eccodes.codes_get_double_elements(g, "values", flat.tolist()))
            scale = 1000.0 if eccodes.codes_get(g, "units") == "m" else 1.0
            return int(eccodes.codes_get(g, "number")), vals * scale
        finally:
            eccodes.codes_release(g)
    with ThreadPoolExecutor(8) as pool:
        return dict(pool.map(one, entries))


def flat_index(lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    """Indices on the open-data grid (rows 90N->90S, columns from 180E eastward, 1440 x 721)."""
    rows = np.round((90.0 - lat) / 0.25).astype(int)
    cols = np.round(((lon - 180.0) % 360.0) / 0.25).astype(int) % 1440
    return rows * 1440 + cols


def day_rain(day: pd.Timestamp, flat: np.ndarray) -> np.ndarray:
    """members x points rain (mm) over 03 UTC on ``day`` to 03 UTC the next day."""
    run = day - pd.Timedelta(days=1) + pd.Timedelta(hours=12)
    run = run.tz_localize("UTC") if run.tzinfo is None else run
    a, b = _step_fields(run, STEP_A, flat), _step_fields(run, STEP_B, flat)
    out = np.full((MEMBERS, len(flat)), np.nan, dtype="float32")
    for m in set(a) & set(b):
        if 0 <= m < MEMBERS:
            out[m] = np.clip(b[m] - a[m], 0, None)
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--out", required=True)
    a = p.parse_args(argv)
    from .sites import load_units

    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    lat, lon = grid_points(load_units())
    flat = flat_index(lat, lon)
    print(f"{len(lat)} grid points within {RADIUS_KM:.0f} km of the sites", flush=True)
    t0 = time.time()
    all_days = pd.date_range(a.start, a.end, freq="D")
    for month, days in pd.Series(all_days).groupby(all_days.to_period("M")):
        path = out / f"month={month}.npz"
        if path.exists():
            print(f"{month}: done before, skipped", flush=True)
            continue
        got, arrays, missing = [], [], []
        for day in days:
            try:
                arrays.append(day_rain(pd.Timestamp(day), flat))
                got.append(f"{day:%Y%m%d}")
            except Exception as exc:  # a day missing on both mirrors: leave it out, say so
                missing.append(f"{day:%Y%m%d} ({exc!s:.80})")
        if arrays:
            np.savez_compressed(path, days=np.array(got), lat=lat, lon=lon, rain=np.stack(arrays))
        print(f"{month}: {len(got)} days, {len(missing)} missing {missing[:3]} | {(time.time() - t0) / 60:.1f} min",
              flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
