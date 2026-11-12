"""Extract bounded historical GFS rainfall subsets for an isolated replay study.

The NCAR NetCDF Subset Service returns one variable over the three-site region.
Run-start accumulation is selected from explicit time bounds; a shorter interval
is never substituted. Downloads do not enter the operational forecast archive.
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
from .ecmwf_open import parse_steps
from .noaa_rain_field import decode_interval, fetch_interval


NCSS = "https://tds.gdex.ucar.edu/thredds/ncss/grid/files/g/d084001"
VARIABLE = "Total_precipitation_surface_Mixed_intervals_Accumulation"
_LOCK = threading.Lock()
_NEXT_REQUEST = 0.0
_LOCAL = threading.local()
_DECODE_LOCK = threading.Lock()


def parse_subset(payload: bytes, run: pd.Timestamp, step: int, sites: list[Site]) -> list[dict]:
    """Validate the source time/grid/units and retain the three nearest cells.

    A missing source cell stays NaN. Missing or ambiguous run-start accumulation,
    wrong run/lead, unexpected grid or global-sized response is an error.
    """
    if not sites or run.tzinfo is None or step <= 0:
        raise ValueError("Historical GFS requires sites, a timezone-aware run and a positive lead")
    with _DECODE_LOCK, netCDF4.Dataset("gfs-subset", memory=payload) as source:
        reference = source.variables["reftime"]
        reference_time = netCDF4.num2date(reference[...], reference.units, only_use_cftime_datetimes=False)
        if pd.Timestamp(reference_time).tz_localize("UTC") != run:
            raise ValueError("Historical GFS subset has the wrong forecast reference time")
        variable = source.variables[VARIABLE]
        if variable.units not in ("kg.m-2", "kg m-2", "mm"):
            raise ValueError(f"Unexpected historical GFS rainfall units: {variable.units}")
        if len(variable.dimensions) != 3:
            raise ValueError("Historical GFS rainfall needs time, latitude and longitude axes")
        time_axis = source.variables[variable.dimensions[0]]
        bounds = np.asarray(source.variables[time_axis.bounds][:], dtype=float)
        matches = np.flatnonzero(np.isclose(bounds[:, 0], 0) & np.isclose(bounds[:, 1], step))
        if len(matches) != 1:
            raise ValueError("Historical GFS subset needs exactly one run-start accumulation")
        time_origin = netCDF4.num2date(0, time_axis.units, only_use_cftime_datetimes=False)
        if pd.Timestamp(time_origin).tz_localize("UTC") != run:
            raise ValueError("Historical GFS time bounds use a different forecast run")
        lat = np.asarray(source.variables[variable.dimensions[1]][:], dtype=float)
        lon = np.asarray(source.variables[variable.dimensions[2]][:], dtype=float)
        if len(lat) > 45 or len(lon) > 45 or len(lat) < 2 or len(lon) < 2:
            raise ValueError("Historical GFS response exceeds the intended three-site spatial subset")
        if not np.allclose(np.abs(np.diff(lat)), 0.25) or not np.allclose(np.diff(lon), 0.25):
            raise ValueError("Historical GFS response is not the qualified quarter-degree grid")
        values = variable[int(matches[0]), :, :]
        rows = []
        for site in sites:
            j, i = int(np.argmin(abs(lat-site.latitude))), int(np.argmin(abs(lon-site.longitude)))
            if abs(lat[j]-site.latitude) > 0.125001 or abs(lon[i]-site.longitude) > 0.125001:
                raise ValueError(f"Historical GFS subset does not contain the nearest cell for {site.site_id}")
            value = values[j, i]
            rain = float("nan") if np.ma.is_masked(value) or not math.isfinite(float(value)) else float(value)
            if rain < 0:
                raise ValueError("Historical GFS accumulated rainfall is negative")
            rows.append({"site_id": site.site_id, "model": "noaa_gfs", "member": 0,
                         "run_time": run, "step_h": step, "valid_time": run+pd.Timedelta(hours=step),
                         "tp_mm_since_run_start": rain, "grid_lat": float(lat[j]), "grid_lon": float(lon[i])})
    return rows


def _get(url: str, params: dict | None = None, cap: int = 65536) -> tuple[bytes, str]:
    """Retrieve a bounded subset with shared pacing and a per-thread session."""
    global _NEXT_REQUEST
    if not hasattr(_LOCAL, "session"):
        _LOCAL.session = requests.Session()
    for attempt in range(3):
        with _LOCK:
            delay = _NEXT_REQUEST-time.monotonic()
            if delay > 0:
                time.sleep(delay)
            _NEXT_REQUEST = time.monotonic()+0.5
        try:
            with _LOCAL.session.get(url, params=params, timeout=(15, 90), stream=True) as response:
                response.raise_for_status()
                body = response.raw.read(cap+1, decode_content=True)
                if len(body) > cap:
                    raise ValueError(f"Historical GFS response exceeds {cap} bytes")
                return body, response.url
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(2**attempt)
    raise RuntimeError("Unreachable retry state")


def fetch_run(run: pd.Timestamp, output: Path, sites: list[Site], steps: list[int], transport: str = "ncss") -> dict:
    """Cache only bounded rainfall subsets and point rows for one historical run."""
    directory = output / "runs" / f"{run:%Y%m%d%H}"
    directory.mkdir(parents=True, exist_ok=True)
    total, fetched = 0, 0
    frames = []
    for step in steps:
        if transport == "noaa-range":
            url = f"https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{run:%Y%m%d}/{run:%H}/atmos/gfs.t{run:%H}z.pgrb2.0p25.f{step:03d}"
            cache = directory / f"step={step:03d}.grib2"
            was_cached = cache.exists()
            payload, metadata = fetch_interval(url, cache, 0, step)
            rows = decode_interval(payload, run, 0, step, sites)
            for row in rows:
                row.update(model="noaa_gfs", tp_mm_since_run_start=row.pop("rain_mm"),
                           valid_time=row["interval_end"], source_url=url, source_provider="noaa_s3_range",
                           source_bytes=len(payload), source_last_modified=metadata["source_last_modified"])
            frame = pd.DataFrame(rows)
            frame.to_parquet(directory / f"step={step:03d}.parquet", index=False)
            frames.append(frame)
            total += len(payload)
            fetched += 0 if was_cached else metadata["field_bytes"]+metadata["index_bytes"]
            continue
        raw_path, frame_path = directory / f"step={step:03d}.nc", directory / f"step={step:03d}.parquet"
        url = f"{NCSS}/{run:%Y/%Y%m%d}/gfs.0p25.{run:%Y%m%d%H}.f{step:03d}.grib2"
        params = {"var": VARIABLE, "north": math.ceil(max(s.latitude for s in sites)*4)/4,
                  "south": math.floor(min(s.latitude for s in sites)*4)/4,
                  "east": math.ceil(max(s.longitude for s in sites)*4)/4,
                  "west": math.floor(min(s.longitude for s in sites)*4)/4,
                  "time_start": run.isoformat(), "time_end": (run+pd.Timedelta(hours=step)).isoformat(),
                  "accept": "netcdf3"}
        if raw_path.exists():
            payload = raw_path.read_bytes()
            source_url = requests.Request("GET", url, params=params).prepare().url
        else:
            payload, source_url = _get(url, params)
            # Validate before accepting a cache file, including cached sign-in/error pages.
            parse_subset(payload, run, step, sites)
            temporary = raw_path.with_suffix(".tmp")
            temporary.write_bytes(payload)
            temporary.replace(raw_path)
            fetched += len(payload)
        rows = parse_subset(payload, run, step, sites)
        for row in rows:
            row.update(source_url=source_url, source_provider="ncar_ncss", source_bytes=len(payload))
        frame = pd.DataFrame(rows)
        frame.to_parquet(frame_path, index=False)
        frames.append(frame)
        total += len(payload)
    combined = pd.concat(frames, ignore_index=True)
    for site_id, group in combined.groupby("site_id"):
        if (group.sort_values("step_h")["tp_mm_since_run_start"].diff() < -0.01).any():
            raise ValueError(f"Historical GFS accumulation decreases across leads for {site_id}, {run}")
    temporary = directory / "points.tmp"
    combined.to_parquet(temporary, index=False)
    temporary.replace(directory / "points.parquet")
    return {"run": run.isoformat(), "rows": len(combined), "cached_bytes": total, "downloaded_bytes": fetched}


def main(argv: list[str] | None = None) -> int:
    """Download historical GFS point evidence without changing the live/archive data."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--start", default="2024-10-01")
    parser.add_argument("--end", default="2024-12-15")
    parser.add_argument("--hours", default="0,12")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--steps", default="12:192:12", help="forecast lead specification; daily pilot: 24:192:24")
    parser.add_argument("--transport", choices=["ncss", "noaa-range"], default="ncss")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    hours = [int(h) for h in args.hours.split(",")]
    if not hours or len(set(hours)) != len(hours) or any(h not in (0, 6, 12, 18) for h in hours) or not 1 <= args.workers <= 3:
        parser.error("Choose unique 0/6/12/18 UTC hours and one to three workers")
    dates = pd.date_range(args.start, args.end, freq="D", tz="UTC")
    if not len(dates):
        parser.error("The date range is empty")
    runs = [date+pd.Timedelta(hours=hour) for date in dates for hour in hours]
    sites = [s for s in load_sites() if s.site_id in {"GUM", "HAL", "JAJ"}]
    if {s.site_id for s in sites} != {"GUM", "HAL", "JAJ"}:
        raise ValueError("The original three sites must be registered")
    steps = parse_steps(args.steps)
    if not steps or any(step < 3 or step > 192 or step % 3 for step in steps):
        parser.error("Historical GFS leads must be multiples of three hours between 3 and 192")
    identity = {"dataset": "d084001", "sites": [s.__dict__ for s in sites], "runs": [r.isoformat() for r in runs],
                "steps": steps, "variable": VARIABLE, "transport": args.transport,
                "notice_rules_changed": False}
    print(json.dumps({"runs": len(runs), "forecast_fields": len(runs)*len(steps),
                      "planned_http_requests": len(runs)*len(steps)*(2 if args.transport == "noaa-range" else 1),
                      "sites": len(sites),
                      "transport": args.transport,
                      "max_response_bytes": 65536 if args.transport == "ncss" else 2097152,
                      "pace_seconds": 0.5 if args.transport == "ncss" else 0.25, "dry_run": args.dry_run}), flush=True)
    if args.dry_run:
        return 0
    args.output.mkdir(parents=True, exist_ok=True)
    spec_path = args.output / "spec.json"
    if spec_path.exists() and json.loads(spec_path.read_text()) != identity:
        raise ValueError("Historical GFS output has a different specification; use a separate output directory")
    spec_path.write_text(json.dumps(identity, indent=2))
    results, failures = [], []
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(fetch_run, run, args.output, sites, steps, args.transport): run for run in runs}
        for future in as_completed(futures):
            run = futures[future]
            try:
                result = future.result()
                results.append(result)
                print(f"GFS {run:%Y%m%d%H}: {result['rows']} rows; {len(results)}/{len(runs)} runs", flush=True)
            except Exception as exc:
                failures.append({"run": run.isoformat(), "error": str(exc)})
                print(f"GFS {run:%Y%m%d%H}: FAILED {exc}", flush=True)
    summary = {"generated_at": datetime.now(timezone.utc).isoformat(), "expected_runs": len(runs),
               "complete_runs": len(results), "results": results, "failures": failures,
               "downloaded_bytes": sum(r["downloaded_bytes"] for r in results)}
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2))
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
