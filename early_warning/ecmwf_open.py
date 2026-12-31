"""Fetch and sample total precipitation from the ECMWF open-data archive.

Each lead step is one GRIB2 file with a JSON-lines ``.index`` listing the byte
range of every message. Only the ``tp`` messages are downloaded (HTTP range
requests), decoded in memory and sampled at the nearest grid point to each site.

Units: ECMWF ``tp`` is metres of water accumulated since the start of the run.
It is stored here as millimetres, still accumulated from run start.
"""
from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import eccodes
import requests

from .config import ECMWF_MIRRORS
from .sites import Site

#: stream name -> (file suffix, model label used in the archive)
STREAMS = {"oper": ("oper-fc", "ifs_oper"), "enfo": ("enfo-ef", "ifs_ens")}

_UNIT_TO_MM = {"m": 1000.0, "kg m**-2": 1.0}
_session = requests.Session()
_nearest_cache: dict[tuple, list[dict]] = {}


class FetchError(RuntimeError):
    """A file or byte range could not be retrieved intact."""


@dataclass(frozen=True)
class StepResult:
    """Outcome of one lead step: sampled rows, or the reason it is missing."""

    step_h: int
    rows: list[dict]
    error: str | None = None


def parse_steps(spec: str) -> list[int]:
    """Expand ``"3:144:3,150:192:6"`` into a sorted list of lead hours."""
    steps: set[int] = set()
    for group in spec.split(","):
        parts = [int(p) for p in group.split(":")]
        if len(parts) == 1:
            steps.add(parts[0])
        elif len(parts) == 3:
            steps.update(range(parts[0], parts[1] + 1, parts[2]))
        else:
            raise ValueError(f"Bad step group {group!r}; use 'h' or 'start:stop:stride'")
    return sorted(steps)


def step_url(run: datetime, stream: str, step_h: int, resolution: str = "0p25", mirror: str = "aws") -> str:
    """URL (without extension) of one lead-step file for a 00/12 UTC run."""
    suffix = STREAMS[stream][0]
    return (
        f"{ECMWF_MIRRORS[mirror]}/{run:%Y%m%d}/{run:%H}z/ifs/{resolution}/{stream}/"
        f"{run:%Y%m%d%H}0000-{step_h}h-{suffix}"
    )


def _get(url: str, byte_range: tuple[int, int] | None = None, tries: int = 8) -> requests.Response:
    """GET with retries. A range response must be exactly the requested length."""
    headers = {}
    if byte_range is not None:
        headers["Range"] = f"bytes={byte_range[0]}-{byte_range[0] + byte_range[1] - 1}"
    last = "no attempt"
    for attempt in range(tries):
        try:
            resp = _session.get(url, headers=headers, timeout=(15, 120))
            if resp.status_code == 404:
                raise FetchError(f"404 {url}")
            if resp.status_code in (200, 206):
                if byte_range is None or len(resp.content) == byte_range[1]:
                    return resp
                last = f"truncated: got {len(resp.content)} of {byte_range[1]} bytes"
            else:
                last = f"HTTP {resp.status_code}"
        except requests.RequestException as exc:
            last = repr(exc)
        time.sleep(min(30.0, 2.0 ** attempt))  # S3 answers 503 when throttling
    raise FetchError(f"{last} for {url}")


def _nearest(gid: int, sites: list[Site]) -> list[dict]:
    """Nearest grid point per site, cached per grid definition."""
    key = tuple(
        eccodes.codes_get(gid, k)
        for k in ("Ni", "Nj", "latitudeOfFirstGridPointInDegrees", "longitudeOfFirstGridPointInDegrees",
                  "iDirectionIncrementInDegrees", "jScansPositively")
    ) + tuple(s.site_id for s in sites)
    if key not in _nearest_cache:
        found = []
        for s in sites:
            n = eccodes.codes_grib_find_nearest(gid, s.latitude, s.longitude)[0]
            found.append({"index": int(n.index), "grid_lat": float(n.lat), "grid_lon": float(n.lon),
                          "grid_dist_km": float(n.distance)})
        _nearest_cache[key] = found
    return _nearest_cache[key]


def _decode(message: bytes, sites: list[Site], run: datetime, step_h: int) -> list[dict]:
    """Decode one tp message and return one row per site (mm since run start)."""
    gid = eccodes.codes_new_from_message(message)
    try:
        short, units = eccodes.codes_get(gid, "shortName"), eccodes.codes_get(gid, "units")
        if short != "tp" or units not in _UNIT_TO_MM:
            raise FetchError(f"Unexpected field {short!r} in units {units!r}")
        date, hour = eccodes.codes_get(gid, "dataDate"), eccodes.codes_get(gid, "dataTime") // 100
        end_step = int(eccodes.codes_get(gid, "endStep"))
        if f"{date}{hour:02d}" != f"{run:%Y%m%d%H}" or end_step != step_h:
            raise FetchError(f"Message is run {date}{hour:02d} step {end_step}, expected {run:%Y%m%d%H} step {step_h}")
        is_ens = eccodes.codes_get(gid, "stream") == "enfo"
        member = int(eccodes.codes_get(gid, "number")) if is_ens else 0
        near = _nearest(gid, sites)
        values = eccodes.codes_get_double_elements(gid, "values", [n["index"] for n in near])
        missing = eccodes.codes_get(gid, "missingValue")
    finally:
        eccodes.codes_release(gid)
    rows = []
    for site, n, v in zip(sites, near, values):
        rows.append({
            "site_id": site.site_id, "member": member, "step_h": step_h,
            "valid_time": run + timedelta(hours=step_h),
            "tp_mm_since_run_start": None if v == missing else float(v) * _UNIT_TO_MM[units],
            "grid_lat": n["grid_lat"], "grid_lon": n["grid_lon"], "grid_dist_km": n["grid_dist_km"],
        })
    return rows


def fetch_step(run: datetime, stream: str, step_h: int, sites: list[Site], threads: int = 8,
               mirror: str = "aws") -> StepResult:
    """Fetch and sample every tp message (one, or 51 for the ensemble) of one step."""
    base = step_url(run, stream, step_h, mirror=mirror)
    try:
        index = _get(base + ".index").text
        entries = [e for e in map(json.loads, filter(None, index.splitlines())) if e.get("param") == "tp"]
        if not entries:
            return StepResult(step_h, [], "no tp message in index")
        with ThreadPoolExecutor(max_workers=min(threads, len(entries))) as pool:
            responses = list(pool.map(lambda e: _get(base + ".grib2", (e["_offset"], e["_length"])), entries))
        rows: list[dict] = []
        for resp in responses:
            # only the reference host's timestamp is ECMWF's publication time
            modified = resp.headers.get("Last-Modified") if mirror == "aws" else None
            for row in _decode(resp.content, sites, run, step_h):
                row["source_last_modified"] = modified
                row["source_host"] = mirror
                rows.append(row)
        return StepResult(step_h, rows)
    except FetchError as exc:
        return StepResult(step_h, [], str(exc))


def fetch_run(run: datetime, stream: str, steps: list[int], sites: list[Site],
              mirror: str = "aws") -> tuple[list[dict], dict[int, str]]:
    """Fetch all requested steps of one run.

    Returns:
        (rows, missing) where ``missing`` maps a lead hour to why it is absent.
    """
    if run.tzinfo is None:
        run = run.replace(tzinfo=timezone.utc)
    rows: list[dict] = []
    missing: dict[int, str] = {}
    model = STREAMS[stream][1]
    for step_h in steps:
        result = fetch_step(run, stream, step_h, sites, mirror=mirror)
        if result.error:
            missing[step_h] = result.error
        for row in result.rows:
            row.update(model=model, run_time=run)
            rows.append(row)
    return rows, missing
