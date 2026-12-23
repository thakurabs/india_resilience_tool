"""Fit the inland drop rate of the attenuated bathtub to retained Paradip SFINCS maps.

CHG-0811. Reads only retained SFINCS output packages and native terrain windows;
writes a results CSV/JSON and a figure into the spec's ``work_dir``. Runs no
solver and downloads nothing.

SFINCS is the benchmark here, not the truth: its own results move by up to 35%
with domain size alone (CHG-0807). The fit therefore targets broad agreement.

Usage:
    python -m tools.coastal.bathtub_calibration --spec examples/coastal/bathtub_paradip_calibration.yml
    python -m tools.coastal.bathtub_calibration --spec ... --dry-run
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import numpy as np
import yaml

from tools.coastal import bathtub


def read_spec(path: Path) -> dict:
    """Load the YAML spec and resolve every path relative to the spec file."""
    spec = yaml.safe_load(path.read_text())
    base = path.resolve().parent
    spec["work_dir"] = (base / spec["work_dir"]).resolve()
    for t in spec["terrains"].values():
        t["terrain"] = (base / t["terrain"]).resolve()
        t["mask"] = (base / t["mask"]).resolve()
    for c in spec["cases"]:
        c["sfincs"] = (base / c["sfincs"]).resolve()
        if c["terrain"] not in spec["terrains"]:
            raise ValueError(f"Case {c['name']} names unknown terrain {c['terrain']}")
    for k, t in spec["terrains"].items():
        if t.get("union_water_with") not in (None, *spec["terrains"]) or t.get("union_water_with") == k:
            raise ValueError(f"Terrain {k}: union_water_with must name another terrain")
    rates = spec["rates_m_per_km"]
    if not rates or any(r < 0 for r in rates):
        raise ValueError("rates_m_per_km must be non-empty and non-negative")
    return spec


def load_terrain(entry: dict, bounds: list[float]) -> dict:
    """Crop terrain + water classes to ``bounds``; return ground, conduit, ocean."""
    import rasterio
    from rasterio.windows import from_bounds

    with rasterio.open(entry["terrain"]) as t, rasterio.open(entry["mask"]) as m:
        if t.shape != m.shape or t.transform != m.transform:
            raise ValueError("Terrain and mask grids differ")
        win = from_bounds(*bounds, t.transform).round_offsets().round_lengths()
        ground = t.read(1, window=win, masked=True).astype(float).filled(np.nan)
        classes = m.read(1, window=win)
        transform, crs = t.window_transform(win), t.crs
    if entry["kind"] == "deltadtm":
        ocean = classes == 1
        conduit = np.isin(classes, (1, 2, 3))
        ground[conduit] = np.nan
    elif entry["kind"] == "gedtm30":
        water = classes == 2
        ocean = bathtub.ocean_from_edge(water)
        conduit = water
        ground[conduit] = np.nan
    else:
        raise ValueError(f"Unknown terrain kind {entry['kind']}")
    if not ocean.any():
        raise ValueError("No ocean seed cells in the window")
    lat = transform.f + (np.arange(ground.shape[0]) + 0.5) * transform.e
    dy = abs(transform.e) * 110_574.0
    dx = transform.a * 111_320.0 * np.cos(np.radians(lat))
    cell_area = dx[:, None] * dy * np.ones((1, ground.shape[1]))
    return dict(ground=ground, conduit=conduit, ocean=ocean, transform=transform,
                crs=crs, dx=dx, dy=dy, cell_area=cell_area)


def union_water(primary: dict, other: dict) -> dict:
    """Add ``other``'s open water and ocean to ``primary`` (nearest-cell resampling).

    A creek mapped by either product counts as open water. CHG-0811 found that
    DeltaDTM's own Copernicus water mask omits about 2% of GEDTM30's water cells,
    mostly creeks, and that those creeks decide whether storm tide reaches inland
    land at Paradip.
    """
    from rasterio.warp import Resampling, reproject

    def onto(a: np.ndarray) -> np.ndarray:
        out = np.zeros(primary["ground"].shape, dtype=np.uint8)
        reproject(a.astype(np.uint8), out, src_transform=other["transform"], src_crs=other["crs"],
                  dst_transform=primary["transform"], dst_crs=primary["crs"],
                  resampling=Resampling.nearest)
        return out.astype(bool)

    conduit = primary["conduit"] | onto(other["conduit"])
    ocean = primary["ocean"] | onto(other["ocean"])
    ground = np.where(conduit, np.nan, primary["ground"])
    return {**primary, "conduit": conduit, "ocean": ocean, "ground": ground}


def roi_weights(profile: dict, centre_lonlat: list[float], width_m: float) -> np.ndarray:
    """Exact cell-area overlap with an axis-aligned reporting square (projected grid)."""
    from pyproj import Transformer

    x, y = Transformer.from_crs("EPSG:4326", profile["crs"].to_wkt(), always_xy=True).transform(*centre_lonlat)
    t = profile["transform"]
    left = t.c + np.arange(profile["width"]) * t.a
    top = t.f + np.arange(profile["height"]) * t.e
    dx = np.maximum(0, np.minimum(left + t.a, x + width_m / 2) - np.maximum(left, x - width_m / 2))
    dy = np.maximum(0, np.minimum(top, y + width_m / 2) - np.maximum(top + t.e, y - width_m / 2))
    return dy[:, None] * dx[None, :]


def to_sfincs_grid(values: np.ndarray, terrain: dict, profile: dict) -> np.ndarray:
    """Area-average a native-grid field onto the SFINCS grid (NaN ignored)."""
    from rasterio.warp import Resampling, reproject

    out = np.full((profile["height"], profile["width"]), np.nan)
    reproject(values.astype(float), out, src_transform=terrain["transform"], src_crs=terrain["crs"],
              dst_transform=profile["transform"], dst_crs=profile["crs"], src_nodata=np.nan,
              dst_nodata=np.nan, resampling=Resampling.average)
    return out


def score(depth: np.ndarray, terrain: dict, sfincs: dict, spec: dict) -> dict:
    """Compare method depth with SFINCS on SFINCS-valid land inside the reporting square."""
    thr = spec["depth_threshold_m"]
    land = np.isfinite(depth)
    wet = np.where(land, (depth >= thr).astype(float), np.nan)
    wet_frac = to_sfincs_grid(wet, terrain, sfincs["profile"])
    valid = (sfincs["validity"] == 1) & (sfincs["weights"] > 0) & np.isfinite(wet_frac)
    w = np.where(valid, sfincs["weights"], 0.0)
    sf_wet = valid & (sfincs["depth"] >= thr)
    bt_wet = valid & (wet_frac >= spec["cell_wet_fraction"])
    hits, misses, false = (sf_wet & bt_wet).sum(), (sf_wet & ~bt_wet).sum(), (~sf_wet & bt_wet).sum()
    area_bt = float((w * np.nan_to_num(wet_frac)).sum())
    area_sf = float(w[sf_wet].sum())
    return dict(
        compared_land_km2=float(w.sum()) / 1e6,
        sfincs_km2=area_sf / 1e6,
        method_km2=area_bt / 1e6,
        area_error_pct=100 * (area_bt - area_sf) / area_sf if area_sf else np.nan,
        log_area_ratio=float(np.log(area_bt / area_sf)) if area_sf and area_bt else np.nan,
        csi=float(hits / (hits + misses + false)) if hits + misses + false else np.nan,
        hit_rate=float(hits / (hits + misses)) if hits + misses else np.nan,
        false_alarm_ratio=float(false / (hits + false)) if hits + false else np.nan,
    )


def load_sfincs(directory: Path, spec: dict) -> dict:
    """Read a retained SFINCS package: max depth and validity class rasters."""
    import rasterio

    with rasterio.open(directory / "max_depth_m.tif") as d:
        depth = d.read(1, masked=True).astype(float).filled(np.nan)
        profile = dict(transform=d.transform, crs=d.crs, width=d.width, height=d.height)
    with rasterio.open(directory / "depth_validity.tif") as v:
        validity = v.read(1)
    return dict(depth=depth, validity=validity, profile=profile,
                weights=roi_weights(profile, spec["centre_lonlat"], spec["reporting_width_m"]))


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--dry-run", action="store_true", help="Validate inputs and list work; write nothing")
    args = parser.parse_args()
    spec = read_spec(args.spec)
    missing = [str(p) for t in spec["terrains"].values() for p in (t["terrain"], t["mask"]) if not p.is_file()]
    missing += [str(c["sfincs"]) for c in spec["cases"] if not (c["sfincs"] / "max_depth_m.tif").is_file()]
    if missing:
        raise FileNotFoundError("Missing inputs: " + "; ".join(missing))
    n = len(spec["cases"]) * len(spec["rates_m_per_km"])
    print(f"{len(spec['cases'])} cases x {len(spec['rates_m_per_km'])} rates = {n} runs -> {spec['work_dir']}")
    if args.dry_run:
        return
    spec["work_dir"].mkdir(parents=True, exist_ok=True)
    native = {k: load_terrain(v, spec["bounds_wgs84"]) for k, v in spec["terrains"].items()}
    terrains = {}
    for k, v in spec["terrains"].items():
        other = v.get("union_water_with")
        terrains[k] = union_water(native[k], native[other]) if other else native[k]
    rows = []
    for case in spec["cases"]:
        t = terrains[case["terrain"]]
        sf = load_sfincs(case["sfincs"], spec)
        seed = np.where(t["ocean"], case["effective_peak_m"], np.nan)
        for rate in spec["rates_m_per_km"]:
            started = time.monotonic()
            surface = bathtub.attenuated_flood(t["ground"], seed, t["conduit"], t["dx"], t["dy"], rate)
            depth = bathtub.land_depth(surface, t["ground"], t["conduit"])
            row = dict(case=case["name"], terrain=case["terrain"], role=case["role"],
                       effective_peak_m=case["effective_peak_m"], rate_m_per_km=rate,
                       **score(depth, t, sf, spec), seconds=round(time.monotonic() - started, 1))
            rows.append(row)
            print(json.dumps({k: (round(v, 4) if isinstance(v, float) else v) for k, v in row.items()}), flush=True)
    import pandas as pd

    df = pd.DataFrame(rows)
    df.to_csv(spec["work_dir"] / "calibration_runs.csv", index=False)
    fit = df[df.role == "fit"].groupby("rate_m_per_km").agg(
        mean_abs_log_area=("log_area_ratio", lambda s: float(np.mean(np.abs(s)))),
        mean_csi=("csi", "mean"))
    best = float(fit["mean_abs_log_area"].idxmin())
    summary = dict(change_id=spec["change_id"], best_rate_m_per_km=best,
                   fit_by_rate=fit.reset_index().to_dict("records"),
                   at_best=df[df.rate_m_per_km == best].to_dict("records"))
    (spec["work_dir"] / "calibration_summary.json").write_text(json.dumps(summary, indent=2, default=float))
    print("best rate", best)


if __name__ == "__main__":
    main()
