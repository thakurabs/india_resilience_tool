"""Fetch exact CMORPH CDR grid cells through NCAR's NetCDF Subset Service."""
from __future__ import annotations

import argparse
import csv
import io
import json
import math
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import requests

from .config import DATA_DIR
from .sites import Site, load_sites

BASE_URL = "https://tds.gdex.ucar.edu/thredds/ncss/grid/files/d502002/cmorph_v1.0/hourly/0.25deg"
_LOCK = threading.Lock()
_NEXT_REQUEST = 0.0
_LOCAL = threading.local()


def parse_point_csv(text: str, when: datetime, site: Site) -> dict:
    """Validate one decoded hourly point, preserving missing rain as NaN.

    CSV units, time and nearest grid coordinates must match the requested CDR
    cell. Missing/negative source rainfall remains missing; it is never zeroed.
    """
    rows = list(csv.DictReader(io.StringIO(text)))
    if len(rows) != 1:
        raise ValueError(f"NCAR returned {len(rows)} points instead of one for {site.site_id}")
    row = rows[0]
    expected = ['latitude[unit="degrees_north"]', 'longitude[unit="degrees_east"]', 'cmorph[unit="mm/hr"]']
    if not all(key in row for key in ["time", *expected]):
        raise ValueError("NCAR CMORPH point response has unexpected variables or units")
    stamp = pd.Timestamp(row["time"])
    if stamp != pd.Timestamp(when) or stamp.tzinfo is None:
        raise ValueError(f"NCAR point time {stamp} differs from {when}")
    lat, lon = float(row[expected[0]]), float(row[expected[1]])
    if not -60 <= site.latitude <= 60:
        raise ValueError(f"{site.site_id} is outside CMORPH's latitude coverage")
    j = max(0, min(479, math.floor((site.latitude + 59.875) / 0.25 + 0.5)))
    i = max(0, min(1439, math.floor((site.longitude % 360 - 0.125) / 0.25 + 0.5)))
    if abs(lat - (-59.875 + 0.25 * j)) > 1e-6 or abs(lon - (0.125 + 0.25 * i)) > 1e-6:
        raise ValueError(f"NCAR returned a different grid cell for {site.site_id}: {lat}, {lon}")
    value = row[expected[2]].strip()
    rain = float(value) if value else float("nan")
    if not math.isfinite(rain) or rain < 0:
        rain = float("nan")
    from .fetch_observations import _distance_km
    return {"site_id": site.site_id, "source": "cmorph", "interval_start": pd.Timestamp(when),
            "interval_end": pd.Timestamp(when) + pd.Timedelta(hours=1), "rain_mm": rain,
            "grid_lat": lat, "grid_lon": lon, "grid_dist_km": _distance_km(site.latitude, site.longitude, lat, lon),
            "source_provider": "ncar_ncss", "source_units": "mm/hr"}


def fetch_point(when: datetime, site: Site) -> dict:
    """Download one server-selected grid cell with bounded retries and pacing."""
    global _NEXT_REQUEST
    if when.tzinfo is None:
        raise ValueError("CMORPH requests require a timezone-aware whole UTC hour")
    when = when.astimezone(timezone.utc)
    if when.minute or when.second or when.microsecond:
        raise ValueError("CMORPH requests require a timezone-aware whole UTC hour")
    url = f"{BASE_URL}/{when:%Y/%m}/CMORPH_V1.0_ADJ_0.25deg-HLY_{when:%Y%m%d%H}.nc"
    params = {"var": "cmorph", "latitude": site.latitude, "longitude": site.longitude,
              "time": when.isoformat().replace("+00:00", "Z"), "accept": "csv"}
    if not hasattr(_LOCAL, "session"):
        _LOCAL.session = requests.Session()
    for attempt in range(3):
        with _LOCK:
            wait = _NEXT_REQUEST - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            _NEXT_REQUEST = time.monotonic() + 0.5
        try:
            with _LOCAL.session.get(url, params=params, timeout=(15, 45), stream=True) as response:
                response.raise_for_status()
                payload = response.raw.read(65537, decode_content=True)
                if len(payload) > 65536:
                    raise ValueError("Point response exceeds 64 KB; refusing a possible full-field response")
                row = parse_point_csv(payload.decode("utf-8"), when, site)
                row.update(source_url=response.url, response_bytes=len(payload))
                return row
        except requests.RequestException:
            if attempt == 2:
                raise
            time.sleep(2 ** (attempt + 1))
    raise RuntimeError("Unreachable retry state")


def qualify(output: Path) -> dict:
    """Compare five cyclone/calm hours at every site with original NOAA fields."""
    from .fetch_observations import cmorph_hour
    samples = ["2024-10-01T00:00:00+00:00", "2024-10-24T12:00:00+00:00", "2024-10-25T00:00:00+00:00",
               "2024-11-30T04:00:00+00:00", "2024-12-01T00:00:00+00:00"]
    sites, evidence = load_sites(), []
    output.mkdir(parents=True, exist_ok=True)
    for value in samples:
        when = datetime.fromisoformat(value)
        original = {r["site_id"]: r for r in cmorph_hour(when, sites)}
        for site in sites:
            row = fetch_point(when, site)
            ref = original[site.site_id]
            both_missing = math.isnan(row["rain_mm"]) and math.isnan(ref["rain_mm"])
            error = abs(row["rain_mm"] - ref["rain_mm"]) if not both_missing else 0.0
            matched = both_missing or math.isfinite(error) and error <= 1e-5
            matched = matched and abs(row["grid_lat"] - ref["grid_lat"]) < 1e-6 and abs(row["grid_lon"] - ref["grid_lon"]) < 1e-6
            evidence.append({"time": value, "site_id": site.site_id, "noaa_rain_mm": ref["rain_mm"],
                             "ncar_rain_mm": row["rain_mm"], "absolute_error_mm": error, "matched": matched,
                             "grid_lat": row["grid_lat"], "grid_lon": row["grid_lon"],
                             "response_bytes": row["response_bytes"], "source_url": row["source_url"]})
            print(f"{value} {site.site_id}: {'PASS' if matched else 'FAIL'}", flush=True)
        pd.DataFrame(evidence).to_csv(output / "point_parity.csv", index=False)
    result = {"qualified_at": datetime.now(timezone.utc).isoformat(), "sites": [s.site_id for s in sites],
              "hours": samples, "points_checked": len(evidence), "all_matched": all(r["matched"] for r in evidence),
              "max_absolute_error_mm": max((r["absolute_error_mm"] for r in evidence if math.isfinite(r["absolute_error_mm"])), default=None),
              "point_payload_bytes": sum(r["response_bytes"] for r in evidence),
              "scope": "Bounded transport parity; not observational validation or full-period coverage."}
    (output / "summary.json").write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
    return result


def main(argv: list[str] | None = None) -> int:
    """Run the bounded source-parity qualification without altering observations."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DATA_DIR / "qualification" / "cmorph_ncar")
    args = parser.parse_args(argv)
    result = qualify(args.output)
    print(json.dumps(result, indent=2))
    return 0 if result["all_matched"] else 1


if __name__ == "__main__":
    sys.exit(main())
