"""Score independently prepared historical coastal observations without filling gaps.

These functions implement the existing pilot-validation.md metric definitions.
They do not establish observation independence, resolve a vertical datum, turn
future design forcing into a hindcast, or grant scientific signoff.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd


def _pair(observed: np.ndarray, simulated: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    a, b = np.asarray(observed, dtype=float), np.asarray(simulated, dtype=float)
    if a.ndim != 1 or a.shape != b.shape:
        raise ValueError("Observations and simulations must be matching 1D arrays")
    if np.isinf(a).any() or np.isinf(b).any():
        raise ValueError("Infinite values are invalid; missing observations use NaN")
    return a, b


def error_scores(observed: np.ndarray, simulated: np.ndarray) -> dict:
    """Return paired metre errors, with simulated-minus-observed bias and null empty scores."""
    a, b = _pair(observed, simulated)
    valid = np.isfinite(a) & np.isfinite(b)
    e = b[valid] - a[valid]
    if not np.isfinite(e).all():
        raise ValueError("Numerical overflow in paired errors")
    if not e.size:
        return {
            "paired_count": 0,
            **{k: None for k in ("rmse_m", "bias_m", "mae_m", "p90_absolute_error_m")},
        }
    # Scale before squaring to avoid overflow for large finite numerical inputs.
    scale = float(np.max(np.abs(e)))
    rmse = scale * float(np.sqrt(np.mean((e / scale) ** 2))) if scale else 0.0
    return {
        "paired_count": int(e.size),
        "rmse_m": rmse,
        "bias_m": scale * float(np.mean(e / scale)) if scale else 0.0,
        "mae_m": scale * float(np.mean(np.abs(e) / scale)) if scale else 0.0,
        "p90_absolute_error_m": float(np.percentile(np.abs(e), 90)),
    }


def _utc(value: str) -> pd.Timestamp:
    t = pd.Timestamp(value)
    if pd.isna(t) or t.tzinfo is None:
        raise ValueError(
            "Explicit timezone required for every observation/event timestamp"
        )
    return t.tz_convert("UTC")


def gauge_scores(
    frame: pd.DataFrame, start: str, stop: str, cadence_seconds: int
) -> dict:
    """Score a fixed regular event window with QC=1 observations and no interpolation.

    Required columns: time, observed_m, simulated_m, qc. Missing rows count in
    coverage denominators. Peak values/times use each series' full valid window,
    so dropping unpaired times cannot hide the simulated maximum. First occurrence
    is used for tied peaks. Datum and source qualification must precede scoring.
    """
    required = {"time", "observed_m", "simulated_m", "qc"}
    if not required.issubset(frame):
        raise ValueError(f"Gauge columns required: {sorted(required)}")
    if (
        isinstance(cadence_seconds, bool)
        or not isinstance(cadence_seconds, int)
        or cadence_seconds <= 0
    ):
        raise ValueError("Cadence must be a positive integer number of seconds")
    first, last = _utc(start), _utc(stop)
    if last <= first or (last - first).total_seconds() % cadence_seconds:
        raise ValueError("Event stop must follow start on the declared cadence")
    expected = pd.date_range(first, last, freq=pd.Timedelta(seconds=cadence_seconds))
    times = pd.DatetimeIndex([_utc(t) for t in frame["time"]])
    if (
        times.has_duplicates
        or not times.is_monotonic_increasing
        or not times.isin(expected).all()
    ):
        raise ValueError(
            "Gauge timestamps must be unique, increasing and on the fixed event grid"
        )
    table = frame.copy()
    table.index = times
    table = table.reindex(expected)
    a = pd.to_numeric(table.observed_m, errors="raise").to_numpy(dtype=float)
    b = pd.to_numeric(table.simulated_m, errors="raise").to_numpy(dtype=float)
    _pair(a, b)
    qc = pd.to_numeric(table.qc, errors="raise").to_numpy(dtype=float)
    if np.isinf(qc).any():
        raise ValueError("Invalid QC flag")
    a = np.where(qc == 1, a, np.nan)
    av, bv = np.isfinite(a), np.isfinite(b)
    result = error_scores(a, b)
    result.update(
        expected_count=len(expected),
        observation_coverage=float(av.mean()),
        simulation_coverage=float(bv.mean()),
        paired_coverage=float((av & bv).mean()),
        absolute_peak_error_m=None,
        absolute_peak_timing_error_hours=None,
        peak_tie_rule="first valid occurrence in each full event series",
    )
    if av.any() and bv.any():
        ai, bi = int(np.nanargmax(a)), int(np.nanargmax(b))
        result["absolute_peak_error_m"] = float(abs(b[bi] - a[ai]))
        result["absolute_peak_timing_error_hours"] = (
            abs((expected[bi] - expected[ai]).total_seconds()) / 3600
        )
    if result["paired_coverage"] < 0.9:
        result["metric_status"] = "INCOMPLETE"
    else:
        result["metric_status"] = (
            "PASS"
            if (
                result["rmse_m"] <= 0.30
                and abs(result["bias_m"]) <= 0.15
                and result["absolute_peak_error_m"] <= 0.30
                and result["absolute_peak_timing_error_hours"] <= 1
            )
            else "FAIL"
        )
    return result


def depth_scores(frame: pd.DataFrame) -> dict:
    """Score independent maximum-depth marks; reject duplicate IDs/coordinates.

    Required columns: sample_id, x, y, land_class, observed_m, simulated_m.
    Coordinates must already share a declared CRS. Coverage of wetland,
    settlement and floodplain is required by the existing project protocol.
    """
    required = {"sample_id", "x", "y", "land_class", "observed_m", "simulated_m"}
    if not required.issubset(frame):
        raise ValueError(f"Depth columns required: {sorted(required)}")
    if (
        frame.sample_id.isna().any()
        or frame.sample_id.astype(str).str.strip().eq("").any()
        or frame.sample_id.astype(str).duplicated().any()
    ):
        raise ValueError("Depth observations need unique nonempty IDs")
    coordinates = frame[["x", "y"]].to_numpy(dtype=float)
    if not np.isfinite(coordinates).all() or frame.duplicated(["x", "y"]).any():
        raise ValueError("Depth marks need finite, distinct spatial coordinates")
    a, b = _pair(frame.observed_m.to_numpy(), frame.simulated_m.to_numpy())
    if (a[np.isfinite(a)] < 0).any() or (b[np.isfinite(b)] < 0).any():
        raise ValueError("Depths above ground must be nonnegative")
    scores = error_scores(a, b)
    paired = np.isfinite(a) & np.isfinite(b)
    classes = set(frame.loc[paired, "land_class"])
    represented = {"wetland", "settlement", "floodplain"}.issubset(classes)
    scores["required_land_classes_represented"] = represented
    scores["metric_status"] = (
        "INCOMPLETE"
        if scores["paired_count"] < 20 or not represented
        else (
            "PASS"
            if scores["rmse_m"] <= 0.5 and abs(scores["bias_m"]) <= 0.25
            else "FAIL"
        )
    )
    return scores


def extent_scores(
    observed: np.ndarray, simulated: np.ndarray, pixel_area_m2: np.ndarray
) -> dict:
    """Score aligned 0/1 extents on qualified observation support using area weights.

    Cloud/vegetation/unknown pixels must already be NaN; no-data is never dry.
    Observation snapshots must use matching simulation snapshots, not event maxima.
    An all-dry or empty comparison is incomplete, not perfect flood skill.
    """
    a, b, w = (np.asarray(x, dtype=float) for x in (observed, simulated, pixel_area_m2))
    if a.shape != b.shape or a.shape != w.shape or a.ndim != 2:
        raise ValueError("Aligned observation, simulation and area grids are required")
    if (
        np.isinf(a).any()
        or np.isinf(b).any()
        or not np.isfinite(w).all()
        or (w < 0).any()
    ):
        raise ValueError("Invalid extent values or pixel areas")
    if (
        not np.isin(a[np.isfinite(a)], [0, 1]).all()
        or not np.isin(b[np.isfinite(b)], [0, 1]).all()
    ):
        raise ValueError("Extent classes must be 0, 1 or NaN")
    valid = np.isfinite(a) & np.isfinite(b)
    obs_area = float(w[np.isfinite(a)].sum())
    paired_area = float(w[valid].sum())
    hits = float(w[valid & (a == 1) & (b == 1)].sum())
    misses = float(w[valid & (a == 1) & (b == 0)].sum())
    false = float(w[valid & (a == 0) & (b == 1)].sum())
    csi = hits / (hits + misses + false) if hits + misses + false else None
    pod = hits / (hits + misses) if hits + misses else None
    far = false / (hits + false) if hits + false else None
    coverage = paired_area / obs_area if obs_area else 0
    if coverage < 1 - 1e-12 or pod is None:
        status = "INCOMPLETE"
    elif csi < 0.60 or pod < 0.70 or (far is not None and far > 0.30):
        status = "FAIL"
    else:
        status = "PASS"
    return {
        "observed_valid_area_m2": obs_area,
        "paired_valid_area_m2": paired_area,
        "paired_coverage": coverage,
        "hits_m2": hits,
        "misses_m2": misses,
        "false_alarms_m2": false,
        "csi": csi,
        "pod": pod,
        "far": far,
        # Coverage is reported separately; the protocol does not specify a
        # universal minimum fraction for an independently qualified extent mask.
        # Require all of that preselected support to be modelled for a PASS here.
        "metric_status": status,
    }


def review_numerics(spec_path: Path, output: Path) -> Path:
    """Review existing verified design runs; write a new p90/area evidence record.

    This command performs no solver execution or observational scoring. An
    existing destination is refused to preserve previously reviewed evidence.
    """
    import rasterio
    from tools.coastal import pipeline, real_pilot
    from tools.coastal.grid_diagnostics import _verified_case

    if output.exists():
        raise FileExistsError(output)
    spec = real_pilot.read_spec(spec_path)
    rows, sources = [], {}
    for case in ("baseline", "grid_100m", "envelope_20km"):
        c, _ = _verified_case(Path(spec["work_dir"]) / case / "config.json")
        depth = Path(c["work_dir"]) / "outputs/max_depth_m.tif"
        with rasterio.open(depth) as d:
            a = d.read(1, masked=True).filled(np.nan)
            w = real_pilot.roi_weights(
                d.profile, spec["centre_lonlat"], spec["reporting_width_m"]
            )
        wet = np.isfinite(a) & (a >= c["depth_threshold_m"]) & (w > 0)
        values, weights = a[wet], w[wet]
        p90 = None
        if weights.size:
            order = np.argsort(values)
            p90 = float(
                values[order][
                    min(
                        int(
                            np.searchsorted(
                                np.cumsum(weights[order]) / weights.sum(), 0.9
                            )
                        ),
                        len(values) - 1,
                    )
                ]
            )
        rows.append(
            {
                "case": case,
                "roi_wet_area_m2": float(weights.sum()),
                "roi_wet_land_p90_depth_m": p90,
            }
        )
        sources[case] = {
            "path": str(depth.resolve()),
            "sha256": pipeline.digest(depth),
            "prepared_sha256": pipeline.digest(Path(c["work_dir"]) / "prepared.json"),
        }

    def difference(first: dict, second: dict) -> float | None:
        a, b = first["roi_wet_land_p90_depth_m"], second["roi_wet_land_p90_depth_m"]
        return abs(a - b) if a is not None and b is not None else None

    result = {
        "quantile_method": "area-weighted inverse empirical CDF, no interpolation; configured inundation threshold and reporting ROI",
        "values": rows,
        "grid_p90_abs_change_m": difference(rows[0], rows[1]),
        "domain_p90_abs_change_m": difference(rows[0], rows[2]),
        "water_volume_budget": "NOT_VERIFIED; no complete inflow/outflow/storage budget assessed",
        "source_depth_cogs": sources,
        "processing_code_sha256": pipeline.digest(Path(__file__)),
        "observational_scores_computed": False,
        "scientifically_validated": False,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    pipeline.save_json(output, result)
    return output


def main() -> None:
    """Expose a read-existing-runs numerical review; never run simulations here."""
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage", choices=["review-numerics"])
    p.add_argument("--spec", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    print(review_numerics(args.spec, args.output))


if __name__ == "__main__":
    main()
