"""Read one explicitly indexed NOAA rainfall field, with bounded byte ranges."""
from __future__ import annotations

import json
import math
from pathlib import Path
import re
import threading
import time

import eccodes
import pandas as pd
import requests

from .sites import Site

_LOCAL = threading.local()
_LOCK = threading.Lock()
_NEXT = 0.0


def accumulation_range(index: str, start_h: int, end_h: int) -> tuple[int, int]:
    """Find a unique rainfall message; normalise hour/day labels in old indexes."""
    lines = index.splitlines()
    matches = []
    for position, line in enumerate(lines):
        if ":APCP:surface:" not in line:
            continue
        interval = re.search(r":(\d+)-(\d+) (hour|day)s? acc fcst", line)
        if interval is None:
            continue
        factor = 24 if interval[3] == "day" else 1
        if (int(interval[1])*factor, int(interval[2])*factor) != (start_h, end_h):
            continue
        offset = int(line.split(":")[1])
        following = [int(other.split(":")[1]) for other in lines[position+1:]
                     if int(other.split(":")[1]) > offset]
        if not following:
            raise ValueError("Rainfall is the final indexed field; an explicit end offset is required")
        matches.append((offset, following[0]-1))
    if len(matches) != 1:
        raise ValueError(f"Expected one NOAA {start_h}..{end_h} h rainfall field, found {len(matches)}")
    return matches[0]


def _request(url: str, cap: int, headers: dict | None = None) -> tuple[bytes, dict]:
    """Download only the declared range, pacing public S3 requests."""
    global _NEXT
    if not hasattr(_LOCAL, "session"):
        _LOCAL.session = requests.Session()
    for attempt in range(3):
        with _LOCK:
            delay = _NEXT-time.monotonic()
            if delay > 0:
                time.sleep(delay)
            _NEXT = time.monotonic()+0.25
        try:
            with _LOCAL.session.get(url, headers=headers, timeout=(15, 60), stream=True) as response:
                response.raise_for_status()
                if headers and response.status_code != 206:
                    raise ValueError("NOAA did not honour the explicit rainfall byte range")
                payload = response.raw.read(cap+1, decode_content=True)
                if len(payload) > cap:
                    raise ValueError(f"NOAA field exceeds its {cap}-byte transfer cap")
                return payload, dict(response.headers)
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(2**attempt)
    raise RuntimeError("Unreachable NOAA retry state")


def fetch_interval(url: str, cache: Path, start_h: int, end_h: int) -> tuple[bytes, dict]:
    """Fetch one rainfall message with exact interval identity and resumable cache."""
    meta_path = cache.with_suffix(".json")
    if cache.exists() and meta_path.exists():
        meta = json.loads(meta_path.read_text())
        if (meta["url"], meta["start_h"], meta["end_h"]) != (url, start_h, end_h):
            raise ValueError("NOAA rainfall cache has a different source/interval specification")
        return cache.read_bytes(), meta
    index, _ = _request(url+".idx", 524288)
    start, end = accumulation_range(index.decode(), start_h, end_h)
    length = end-start+1
    if length > 2097152:
        raise ValueError("NOAA rainfall message exceeds the 2 MiB field cap")
    payload, headers = _request(url, length, {"Range": f"bytes={start}-{end}"})
    if len(payload) != length or not payload.startswith(b"GRIB") or payload[-4:] != b"7777":
        raise ValueError("NOAA rainfall range is incomplete or not one GRIB message")
    meta = {"url": url, "start_h": start_h, "end_h": end_h, "offset": start,
            "field_bytes": len(payload), "index_bytes": len(index),
            "source_last_modified": headers.get("Last-Modified"),
            "transport": "whole rainfall parameter message, excluding all other fields"}
    cache.parent.mkdir(parents=True, exist_ok=True)
    temporary = cache.with_suffix(".tmp")
    temporary.write_bytes(payload)
    temporary.replace(cache)
    meta_path.write_text(json.dumps(meta, indent=2))
    return payload, meta


def decode_interval(payload: bytes, run: pd.Timestamp, start_h: int, end_h: int,
                    sites: list[Site], member: int | None = None) -> list[dict]:
    """Validate a quarter-degree NOAA field and sample cells without interpolation."""
    gid = eccodes.codes_new_from_message(payload)
    try:
        eccodes.codes_set(gid, "stepUnits", "h")
        if (eccodes.codes_get(gid, "shortName") != "tp"
                or eccodes.codes_get(gid, "stepType") != "accum"
                or int(eccodes.codes_get(gid, "dataDate")) != int(f"{run:%Y%m%d}")
                or int(eccodes.codes_get(gid, "dataTime")) != run.hour*100
                or int(eccodes.codes_get(gid, "startStep")) != start_h
                or int(eccodes.codes_get(gid, "endStep")) != end_h):
            raise ValueError("NOAA rainfall field has unexpected variable, run or interval")
        if eccodes.codes_get(gid, "units") not in ("kg m**-2", "kg m-2", "mm"):
            raise ValueError("Unexpected NOAA rainfall amount units")
        if member is not None and int(eccodes.codes_get(gid, "number")) != member:
            raise ValueError("NOAA rainfall field has the wrong ensemble member")
        if (eccodes.codes_get(gid, "gridType") != "regular_ll"
                or abs(float(eccodes.codes_get(gid, "iDirectionIncrementInDegrees"))-.25) > 1e-6
                or abs(float(eccodes.codes_get(gid, "jDirectionIncrementInDegrees"))-.25) > 1e-6):
            raise ValueError("NOAA rainfall field is not the qualified quarter-degree grid")
        missing = float(eccodes.codes_get(gid, "missingValue"))
        rows = []
        for site in sites:
            point = eccodes.codes_grib_find_nearest(gid, site.latitude, site.longitude)[0]
            value = float(point.value)
            rain = value if math.isfinite(value) and value != missing else float("nan")
            if rain < 0:
                raise ValueError("NOAA rainfall amount is negative")
            rows.append({"site_id": site.site_id, "member": 0 if member is None else member,
                         "run_time": run, "step_h": end_h,
                         "interval_start": run+pd.Timedelta(hours=start_h),
                         "interval_end": run+pd.Timedelta(hours=end_h),
                         "rain_mm": rain, "grid_lat": float(point.lat), "grid_lon": float(point.lon) % 360})
        return rows
    finally:
        eccodes.codes_release(gid)
