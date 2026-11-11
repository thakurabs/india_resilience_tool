"""Fetch small NOAA GFS forecast subsets and build a separate six-site snapshot."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import eccodes
import pandas as pd
import requests

from .config import DATA_DIR, THRESHOLD_MM_24H
from .ecmwf_open import parse_steps
from .rainfall import forecast_rolling_24h
from .sites import Site, load_sites

FILTER_URL = "https://nomads.ncep.noaa.gov/cgi-bin/filter_gfs_0p25.pl"
DEFAULT_STEPS = "12:192:12"


def request_params(run: datetime, step: int, sites: list[Site]) -> dict:
    """Select only rain/wind fields and a small grid-aligned box covering the sites."""
    if not sites:
        raise ValueError("GFS requires at least one site")
    if any(not (-90 <= s.latitude <= 90 and 0 <= s.longitude < 360) for s in sites):
        raise ValueError("GFS pilot sites require valid latitudes and 0–360 longitudes")
    return {"file": f"gfs.t{run:%H}z.pgrb2.0p25.f{step:03d}", "dir": f"/gfs.{run:%Y%m%d}/{run:%H}/atmos",
            "var_APCP": "on", "var_UGRD": "on", "var_VGRD": "on", "var_GUST": "on",
            "lev_surface": "on", "lev_10_m_above_ground": "on", "subregion": "",
            "leftlon": math.floor(min(s.longitude for s in sites) * 4) / 4,
            "rightlon": math.ceil(max(s.longitude for s in sites) * 4) / 4,
            "bottomlat": math.floor(min(s.latitude for s in sites) * 4) / 4,
            "toplat": math.ceil(max(s.latitude for s in sites) * 4) / 4}


def decode_subset(payload: bytes, run: datetime, step: int, sites: list[Site]) -> list[dict]:
    """Decode forecast cells, choosing only precipitation accumulated from run start.

    Other precipitation intervals in the same file are ignored. Missing source
    values stay NaN. A missing/duplicate requested field or wrong run is an error.
    """
    rows = {s.site_id: {"site_id": s.site_id, "model": "noaa_gfs", "member": 0,
                          "run_time": run, "step_h": step, "valid_time": run + pd.Timedelta(hours=step)} for s in sites}
    found: set[str] = set()
    box = request_params(run, step, sites)
    max_points = (round((box["rightlon"] - box["leftlon"]) * 4) + 1) * (round((box["toplat"] - box["bottomlat"]) * 4) + 1)
    offset = 0
    while offset < len(payload):
        if payload[offset:offset + 4] != b"GRIB" or payload[offset + 7:offset + 8] != b"\x02":
            raise ValueError("GFS response is not a sequence of GRIB2 messages")
        size = int.from_bytes(payload[offset + 8:offset + 16], "big")
        if size < 20 or offset + size > len(payload) or payload[offset + size - 4:offset + size] != b"7777":
            raise ValueError("Truncated GFS GRIB2 message")
        gid = eccodes.codes_new_from_message(payload[offset:offset + size])
        offset += size
        try:
            if int(eccodes.codes_get(gid, "numberOfDataPoints")) > max_points:
                raise ValueError("GFS response exceeds the requested spatial subset")
            short = eccodes.codes_get(gid, "shortName")
            if (int(eccodes.codes_get(gid, "dataDate")) != int(f"{run:%Y%m%d}") or
                    int(eccodes.codes_get(gid, "dataTime")) != run.hour * 100 or
                    int(eccodes.codes_get(gid, "endStep")) != step):
                raise ValueError("GFS message does not match the requested forecast run and lead")
            kind = eccodes.codes_get(gid, "stepType")
            if short == "tp":
                if kind != "accum" or int(eccodes.codes_get(gid, "startStep")) != 0:
                    continue
                if eccodes.codes_get(gid, "units") not in ("kg m**-2", "mm"):
                    raise ValueError("Unexpected GFS rainfall units")
                target = "tp_mm_since_run_start"
            elif short in ("10u", "10v", "gust"):
                if kind != "instant" or eccodes.codes_get(gid, "units") != "m s**-1":
                    raise ValueError("Unexpected GFS wind units or interval")
                target = {"10u": "u10_ms", "10v": "v10_ms", "gust": "gust_ms"}[short]
            else:
                raise ValueError(f"Unexpected GFS field {short}")
            if target in found:
                raise ValueError(f"Duplicate GFS field {target} at lead {step}")
            found.add(target)
            missing = float(eccodes.codes_get(gid, "missingValue"))
            for site in sites:
                near = eccodes.codes_grib_find_nearest(gid, site.latitude, site.longitude)[0]
                value = float(near.value)
                lon = float(near.lon)
                grid = (float(near.lat), lon - 360 if lon > 180 else lon)
                row = rows[site.site_id]
                if "grid_lat" in row and (row["grid_lat"], row["grid_lon"]) != grid:
                    raise ValueError("GFS rainfall and wind grids differ")
                row.update(grid_lat=grid[0], grid_lon=grid[1], grid_dist_km=float(near.distance))
                row[target] = float("nan") if value == missing or not math.isfinite(value) else value
        finally:
            eccodes.codes_release(gid)
    expected = {"tp_mm_since_run_start", "u10_ms", "v10_ms", "gust_ms"}
    if found != expected:
        raise ValueError(f"GFS lead {step} lacks fields {sorted(expected - found)}")
    for row in rows.values():
        row["wind_speed_ms"] = math.hypot(row["u10_ms"], row["v10_ms"])
    return list(rows.values())


def build_snapshot(frame: pd.DataFrame, sites: list[Site], now: datetime) -> dict:
    """Summarise one deterministic run; provide guidance without issuing notices."""
    if frame.empty or frame["run_time"].nunique() != 1:
        raise ValueError("A GFS snapshot requires nonempty data from exactly one forecast run")
    windows = forecast_rolling_24h(frame)
    result = {"model": "NOAA GFS", "run_time": pd.Timestamp(frame["run_time"].iloc[0]).isoformat(),
              "generated_at": now.isoformat(), "availability_basis": "retrieved_at; original publication time unverified",
              "threshold_mm_24h": THRESHOLD_MM_24H, "lead_step_hours": sorted(int(s) for s in frame["step_h"].unique()),
              "rainfall_sampling_hours": 12, "sites": [], "issues_notices": False}
    for site in sites:
        rain = windows[(windows["site_id"] == site.site_id) & (windows["window_end"] > now)]
        wind = frame[(frame["site_id"] == site.site_id) & (frame["valid_time"] > now)].sort_values("valid_time")
        peak = None if rain.empty else rain.loc[rain["rain_mm_24h"].idxmax()]
        finite_max = lambda column: None if wind[column].dropna().empty else round(float(wind[column].max()), 2)
        result["sites"].append({"site_id": site.site_id, "site_name": site.site_name, "state_name": site.state,
                                "peak_mm_24h": None if peak is None else round(float(peak["rain_mm_24h"]), 2),
                                "peak_window_end": None if peak is None else peak["window_end"].isoformat(),
                                "rain": [[t.isoformat(), round(float(v), 2)] for t, v in zip(rain["window_end"], rain["rain_mm_24h"])],
                                "wind": [[t.isoformat(), None if pd.isna(v) else round(float(v), 2)] for t, v in zip(wind["valid_time"], wind["wind_speed_ms"])],
                                "gust": [[t.isoformat(), None if pd.isna(v) else round(float(v), 2)] for t, v in zip(wind["valid_time"], wind["gust_ms"])],
                                "max_wind_ms": finite_max("wind_speed_ms"), "max_gust_ms": finite_max("gust_ms")})
    return result


def main(argv: list[str] | None = None) -> int:
    """Fetch a resumable 12-hourly snapshot, respecting NOAA's ten-second pacing."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True, help="initialisation YYYYMMDDHH, UTC")
    parser.add_argument("--output", type=Path, default=DATA_DIR / "gfs")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    run = datetime.strptime(args.run, "%Y%m%d%H").replace(tzinfo=timezone.utc)
    if run.hour not in (0, 6, 12, 18):
        parser.error("GFS cycles must be 00, 06, 12 or 18 UTC")
    sites, steps = load_sites(), parse_steps(DEFAULT_STEPS)
    identity = {"run": args.run, "sites": [s.__dict__ for s in sites], "steps": steps,
                "format": "gfs-subset-v1", "rainfall_interval": "0 to lead, differenced to 24 hours"}
    signature = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    params = request_params(run, steps[0], sites)
    print(json.dumps({"run": args.run, "requests": len(steps), "sites": len(sites), "box": params,
                      "minimum_pacing_seconds": 10, "issues_notices": False}), flush=True)
    if args.dry_run:
        return 0
    archive = args.output / "runs" / args.run
    archive.mkdir(parents=True, exist_ok=True)
    spec_path = archive / "spec.json"
    if spec_path.exists() and json.loads(spec_path.read_text())["signature"] != signature:
        raise ValueError("GFS cached run has a different site registry or specification; use a separate output root")
    spec_path.write_text(json.dumps({**identity, "signature": signature}, indent=2))
    last_request = float("-inf")
    with requests.Session() as session:
        for step in steps:
            path = archive / f"step={step:03d}.parquet"
            if path.exists():
                continue
            for attempt in range(3):
                wait = 10 - (time.monotonic() - last_request)
                if wait > 0:
                    time.sleep(wait)
                last_request = time.monotonic()
                try:
                    with session.get(FILTER_URL, params=request_params(run, step, sites), timeout=(15, 90), stream=True) as response:
                        response.raise_for_status()
                        payload = response.raw.read(262145, decode_content=True)
                        if len(payload) > 262144:
                            raise ValueError("GFS subset exceeds 256 KB; refusing unexpectedly large transfer")
                        rows = decode_subset(payload, run, step, sites)
                        source_url = response.url
                    fetched_at = datetime.now(timezone.utc).isoformat()
                    for row in rows:
                        row.update(source_url=source_url, fetched_at=fetched_at)
                    tmp = path.with_suffix(".tmp")
                    pd.DataFrame(rows).to_parquet(tmp, index=False)
                    tmp.replace(path)
                    with (archive / "transfers.jsonl").open("a") as log:
                        log.write(json.dumps({"step_h": step, "bytes": len(payload), "source_url": source_url,
                                              "fetched_at": fetched_at}) + "\n")
                    print(f"GFS +{step:03d}h: {len(payload)} bytes, {len(rows)} sites", flush=True)
                    break
                except requests.RequestException:
                    if attempt == 2:
                        raise
    frame = pd.concat([pd.read_parquet(archive / f"step={step:03d}.parquet") for step in steps], ignore_index=True)
    snapshot = build_snapshot(frame, sites, datetime.now(timezone.utc))
    snapshot["spec_signature"] = signature
    snapshot["transfer_bytes"] = sum(json.loads(line)["bytes"] for line in (archive / "transfers.jsonl").read_text().splitlines())
    tmp = args.output / "status.tmp"
    tmp.write_text(json.dumps(snapshot, indent=2, allow_nan=False), encoding="utf-8")
    tmp.replace(args.output / "status.json")
    print(f"GFS six-site snapshot saved: {args.output / 'status.json'}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
