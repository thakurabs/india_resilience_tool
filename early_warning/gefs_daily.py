"""Bounded daily, one-degree GEFS member extraction for an exploratory replay.

This is the provider-published IRI/CPC SubX product, not the quarter-degree
operational extraction. Its daily means and coarser grid must be disclosed.
Original subset publication times are unknown; warning-time studies need an
explicit latency scenario rather than treating retrieval time as issue time.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import threading
import time

import netCDF4
import numpy as np
import pandas as pd
import requests

from .sites import Site, load_sites


BASE = "https://iridl.ldeo.columbia.edu/SOURCES/.Models/.SubX/.EMC/.GEFSv12_CPC/.forecast/.pr"
_DECODE_LOCK = threading.Lock()
_PACE_LOCK = threading.Lock()
_NEXT_REQUEST = 0.0
_LOCAL = threading.local()


def point_url(start: pd.Timestamp, end: pd.Timestamp, site: Site) -> str:
    """Request a documented NetCDF point subset with all 31 members and days 2–8."""
    lat = math.floor(site.latitude+0.5)
    lon = math.floor(site.longitude+0.5) % 360
    lo, hi = f"{start:%H%M %d %b %Y}", f"{end:%H%M %d %b %Y}"
    return f"{BASE}/S/({lo})/({hi})/RANGE/L/1.5/7.5/RANGE/X/{lon}/VALUE/Y/{lat}/VALUE/data.nc"


def parse_daily(payload: bytes, site: Site, runs: pd.DatetimeIndex) -> pd.DataFrame:
    """Validate daily flux, time support, members and cell before deriving mm/24 h.

    A lead L is the centre of its one-day interval, so L=1.5 covers +24..48 h.
    Missing source values remain NaN. No spatial/temporal interpolation occurs
    in this adapter. The source product's published one-degree grid is retained.
    """
    with _DECODE_LOCK, netCDF4.Dataset("gefs-daily-point", memory=payload) as source:
        variable = source.variables["pr"]
        if variable.dimensions != ("S", "M", "L", "Y", "X"):
            raise ValueError("Unexpected GEFS daily forecast dimension order")
        if variable.units != "kg m-2 s-1" or variable.standard_name != "precipitation_flux":
            raise ValueError("GEFS daily requires precipitation flux in kg m-2 s-1")
        members = np.asarray(source.variables["M"][:])
        if not np.array_equal(members, np.arange(31)):
            raise ValueError("GEFS daily requires exactly control 0 and perturbed members 1–30")
        lead_var = source.variables["L"]
        leads = np.asarray(lead_var[:], dtype=float)
        if lead_var.units != "days" or float(lead_var.pointwidth) != 1.0 or not np.array_equal(leads, np.arange(1.5, 8.0)):
            raise ValueError("GEFS daily lead intervals must be one day wide, centred at 1.5..7.5 days")
        time_var = source.variables["S"]
        times = pd.to_datetime(netCDF4.num2date(time_var[:], time_var.units,
                               only_use_cftime_datetimes=False).tolist(), utc=True)
        if not times.equals(runs):
            raise ValueError("GEFS daily point subset has missing, duplicate or wrong forecast runs")
        lat, lon = source.variables["Y"][:], source.variables["X"][:]
        if len(lat) != 1 or len(lon) != 1 or float(lat[0]) != math.floor(site.latitude+0.5) or float(lon[0]) != math.floor(site.longitude+0.5) % 360:
            raise ValueError("GEFS daily point subset returned a different one-degree cell")
        values = np.ma.asarray(variable[:]).filled(np.nan).astype(float)
        values[~np.isfinite(values)] = np.nan
        if np.any(values < 0):
            raise ValueError("GEFS daily returned negative precipitation flux")
        records = []
        for r, run in enumerate(times):
            for member in range(31):
                for j, lead in enumerate(leads):
                    start = run+pd.Timedelta(days=float(lead)-0.5)
                    records.append({"site_id": site.site_id, "model": "gefs_iri_daily_1deg",
                                    "run_time": run, "member": member, "window_start": start,
                                    "window_end": start+pd.Timedelta(hours=24),
                                    "rain_mm_24h": float(values[r, member, j, 0, 0]*86400.0),
                                    "grid_lat": float(lat[0]), "grid_lon": float(lon[0])})
    return pd.DataFrame(records)


def fetch_chunk(output: Path, site: Site, runs: pd.DatetimeIndex) -> dict:
    """Cache a bounded, resumable point request without accessing credentials."""
    global _NEXT_REQUEST
    directory = output / site.site_id
    directory.mkdir(parents=True, exist_ok=True)
    raw_path = directory / f"{runs[0]:%Y%m%d}-{runs[-1]:%Y%m%d}.nc"
    url = point_url(runs[0], runs[-1], site)
    cap = 262144
    fetched = 0
    if raw_path.exists():
        payload = raw_path.read_bytes()
    else:
        if not hasattr(_LOCAL, "session"):
            _LOCAL.session = requests.Session()
        for attempt in range(3):
            with _PACE_LOCK:
                delay = _NEXT_REQUEST-time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                _NEXT_REQUEST = time.monotonic()+1.0
            try:
                with _LOCAL.session.get(url, timeout=(15, 100), stream=True) as response:
                    response.raise_for_status()
                    if "/auth/" in response.url:
                        raise ValueError("GEFS subset requires sign-in; no credentials were requested or reused")
                    payload = response.raw.read(cap+1, decode_content=True)
                    if len(payload) > cap:
                        raise ValueError(f"GEFS subset response exceeds its {cap}-byte cap")
                parse_daily(payload, site, runs)
                temporary = raw_path.with_suffix(".tmp")
                temporary.write_bytes(payload)
                temporary.replace(raw_path)
                fetched = len(payload)
                break
            except requests.RequestException:
                if attempt == 2:
                    raise
                time.sleep(2**attempt)
    frame = parse_daily(payload, site, runs)
    frame["source_url"] = requests.Request("GET", url).prepare().url
    point_path = raw_path.with_suffix(".parquet")
    temporary = point_path.with_suffix(".tmp")
    frame.to_parquet(temporary, index=False)
    temporary.replace(point_path)
    return {"site": site.site_id, "start": runs[0].isoformat(), "end": runs[-1].isoformat(),
            "rows": len(frame), "missing_values": int(frame.rain_mm_24h.isna().sum()),
            "bytes": len(payload), "downloaded_bytes": fetched}


def main(argv: list[str] | None = None) -> int:
    """Fetch an isolated, explicitly coarse daily GEFS replay dataset."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--start", default="2024-10-01")
    parser.add_argument("--end", default="2024-12-15")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    runs = pd.date_range(args.start, args.end, freq="D", tz="UTC")
    if not len(runs) or not 1 <= args.workers <= 2:
        parser.error("Choose a nonempty date interval and one or two workers")
    sites = [s for s in load_sites() if s.site_id in {"GUM", "HAL", "JAJ"}]
    chunks = [(site, runs[i:i+7]) for site in sites for i in range(0, len(runs), 7)]
    print(json.dumps({"requests": len(chunks), "sites": len(sites), "runs": len(runs), "members": 31,
                      "grid_degrees": 1, "cycles_utc": [0], "daily_windows": "24..48 through 168..192 h",
                      "max_response_bytes": 262144, "dry_run": args.dry_run}), flush=True)
    if args.dry_run:
        return 0
    args.output.mkdir(parents=True, exist_ok=True)
    identity = {"source": BASE, "runs": [r.isoformat() for r in runs], "sites": [s.__dict__ for s in sites],
                "grid_degrees": 1, "lead_centres_days": list(np.arange(1.5, 8.0)),
                "availability": "original subset publication times unqualified"}
    spec_path = args.output / "spec.json"
    if spec_path.exists() and json.loads(spec_path.read_text()) != identity:
        raise ValueError("GEFS study directory has a different specification")
    spec_path.write_text(json.dumps(identity, indent=2))
    results, failures = [], []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch_chunk, args.output, site, dates): (site, dates) for site, dates in chunks}
        for future in as_completed(futures):
            site, dates = futures[future]
            try:
                result = future.result()
                results.append(result)
                print(f"GEFS {site.site_id} {dates[0]:%Y%m%d}: {len(results)}/{len(chunks)} chunks", flush=True)
            except Exception as exc:
                failures.append({"site": site.site_id, "start": dates[0].isoformat(), "error": str(exc)})
                print(f"GEFS {site.site_id} {dates[0]:%Y%m%d}: FAILED {exc}", flush=True)
    report = {"generated_at": datetime.now(timezone.utc).isoformat(), "expected_chunks": len(chunks),
              "completed_chunks": len(results), "results": results, "failures": failures,
              "downloaded_bytes": sum(r["downloaded_bytes"] for r in results)}
    (args.output / "summary.json").write_text(json.dumps(report, indent=2))
    if not failures:
        frames = [pd.read_parquet(path) for path in sorted(args.output.glob("*/*.parquet"))]
        pd.concat(frames, ignore_index=True).to_parquet(args.output / "points.parquet", index=False)
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
