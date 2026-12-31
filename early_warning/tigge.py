"""Prepare a bounded ECDS/TIGGE extraction and validate downloaded sample files."""
from __future__ import annotations

import argparse
import json
import math
import sys
from datetime import datetime, timezone
from pathlib import Path

import eccodes
import pandas as pd

from .config import DATA_DIR, FORECAST_DIR
from .sites import load_sites

RUN = datetime(2024, 11, 30, tzinfo=timezone.utc)
STEPS = [12, 24, 36, 48]


def prepare(output: Path) -> dict:
    """Write two small, complete ECDS requests; never access or change credentials."""
    site = next(s for s in load_sites() if s.site_id == "GUM")
    output.mkdir(parents=True, exist_ok=True)
    files = []
    for kind in ["control_forecast", "perturbed_forecast"]:
        request = {"origin": "ecmwf", "year": "2024", "month": "11", "day": "30", "time": "00:00",
                   "level_type": "single_level", "variable": ["total_precipitation"], "forecast_type": kind,
                   "leadtime_hour": [str(step) for step in STEPS], "data_format": "grib",
                   "area": [math.ceil(site.latitude * 4) / 4 + .25, math.floor(site.longitude * 4) / 4 - .25,
                            math.floor(site.latitude * 4) / 4 - .25, math.ceil(site.longitude * 4) / 4 + .25]}
        path = output / f"{kind}.json"
        path.write_text(json.dumps(request, indent=2))
        files.append(str(path))
    status = {"status": "awaiting_ecds_account_and_licence_acceptance", "dataset": "tigge-forecasts",
              "run": RUN.isoformat(), "site": site.site_id, "steps": STEPS, "request_files": files,
              "access_delay_hours": 48, "adopted_for_replay": False,
              "required_checks": ["all 51 members at all four leads", "rainfall units and run identity",
                                  "actual sampled grid matches existing ensemble", "rainfall parity within 0.01 mm",
                                  "review source availability timing before any replay integration"]}
    (output / "status.json").write_text(json.dumps(status, indent=2))
    return status


def validate(files: list[Path], output: Path) -> dict:
    """Compare the two downloaded Gummidipoondi samples with the existing IFS ensemble.

    The grid and every requested member/lead must match. A numerical pass is
    diagnostic only; the 48-hour access delay still prevents automatic adoption.
    """
    site = next(s for s in load_sites() if s.site_id == "GUM")
    rows = []
    for path in files:
        with path.open("rb") as source:
            while (gid := eccodes.codes_grib_new_from_file(source)) is not None:
                try:
                    if (eccodes.codes_get(gid, "shortName") != "tp" or
                            str(eccodes.codes_get(gid, "centre")) != "ecmf" or
                            int(eccodes.codes_get(gid, "dataDate")) != 20241130 or
                            int(eccodes.codes_get(gid, "dataTime")) != 0 or
                            eccodes.codes_get(gid, "stepType") != "accum" or
                            int(eccodes.codes_get(gid, "startStep")) != 0):
                        raise ValueError("TIGGE sample has unexpected field, centre, run or accumulation interval")
                    step = int(eccodes.codes_get(gid, "endStep"))
                    member = int(eccodes.codes_get(gid, "number"))
                    units = eccodes.codes_get(gid, "units")
                    if units not in ("m", "kg m**-2", "mm"):
                        raise ValueError(f"Unexpected TIGGE rainfall units: {units}")
                    near = eccodes.codes_grib_find_nearest(gid, site.latitude, site.longitude)[0]
                    value = float(near.value)
                    if value == float(eccodes.codes_get(gid, "missingValue")) or not math.isfinite(value):
                        raise ValueError("TIGGE sample contains missing rainfall")
                    rows.append({"member": member, "step_h": step, "tigge_mm": value * (1000 if units == "m" else 1),
                                 "grid_lat": float(near.lat), "grid_lon": float(near.lon) % 360})
                finally:
                    eccodes.codes_release(gid)
    frame = pd.DataFrame(rows)
    expected = {(member, step) for member in range(51) for step in STEPS}
    if frame.empty or len(frame) != len(expected) or set(zip(frame["member"], frame["step_h"])) != expected:
        raise ValueError("TIGGE extraction must contain exactly all 51 members at the four requested leads")
    reference = pd.read_parquet(FORECAST_DIR / "model=ifs_ens" / "run=2024113000.parquet")
    reference = reference[(reference["site_id"] == site.site_id) & reference["step_h"].isin(STEPS)]
    joined = frame.merge(reference, on=["member", "step_h"], suffixes=("_tigge", "_ifs"), validate="one_to_one")
    if len(joined) != len(expected):
        raise ValueError("Existing IFS reference does not cover every requested TIGGE member/lead")
    joined["absolute_error_mm"] = (joined["tigge_mm"] - joined["tp_mm_since_run_start"]).abs()
    grid_match = ((joined["grid_lat_tigge"] - joined["grid_lat_ifs"]).abs() < 1e-6).all() and (
        (joined["grid_lon_tigge"] - joined["grid_lon_ifs"] % 360).abs() < 1e-6).all()
    passed = bool(grid_match and joined["absolute_error_mm"].notna().all() and joined["absolute_error_mm"].le(.01).all())
    output.mkdir(parents=True, exist_ok=True)
    joined.to_csv(output / "sample_parity.csv", index=False)
    max_error = joined["absolute_error_mm"].max()
    result = {"status": "sample_parity_passed" if passed else "sample_parity_failed", "points_checked": len(joined),
              "grid_matches": bool(grid_match), "max_absolute_error_mm": None if pd.isna(max_error) else float(max_error),
              "adopted_for_replay": False, "access_delay_hours": 48}
    (output / "status.json").write_text(json.dumps(result, indent=2))
    return result


def main(argv: list[str] | None = None) -> int:
    """Prepare requests or validate files downloaded through an authorised ECDS account."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DATA_DIR / "qualification" / "tigge")
    parser.add_argument("--validate", type=Path, nargs="+", help="downloaded control and perturbed GRIB files")
    args = parser.parse_args(argv)
    result = validate(args.validate, args.output) if args.validate else prepare(args.output)
    print(json.dumps(result, indent=2))
    return 1 if result["status"] == "sample_parity_failed" else 0


if __name__ == "__main__":
    sys.exit(main())
