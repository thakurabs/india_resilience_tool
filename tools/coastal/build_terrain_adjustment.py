"""Build a terrain correction field from ICESat-2 lowland heights, for sensitivity runs (CHG-0961).

The national run floods where DeltaDTM (EGM2008) is below the water level above mean sea level plus
our mean-sea-level offset, so ``DeltaDTM - offset`` is our ground height above mean sea level.
GLL_DTM v2 (Vernimmen & Hooijer, 0.01 deg) gives ground height above local mean sea level from
ICESat-2 lidar alone (Vernimmen et al. 2020, sec. 2.5). The residual

    r = mean(DeltaDTM land cells in the 0.01-deg cell) - offset - GLL      (positive = ground too high)

is computed on lowland cells (GLL < ``--max-gll`` m, >= ``--min-count`` lidar samples, >= 90 % land),
smoothed with a gap-tolerant Gaussian (``--sigma-km``) and faded to zero where lidar support is thin,
so the field has no edges. ``national_run`` subtracts it from DeltaDTM when the spec sets
``terrain_adjustment``. It combines terrain and offset error exactly as they enter the flood extent;
it is a sensitivity input, not a corrected product.

Usage (repo root, irt env):
    python -m tools.coastal.build_terrain_adjustment --spec examples/coastal/national_india.yml \
        --gll <GLL_DTM_v2_220608.tif> --counts <GLL_DTM_v2_220608_counts.tif> --out <field.tif> [--dry-run]
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from tools.coastal import national_run as nr

RES = 0.01  # GLL_DTM v2 grid


def smooth_with_support(r: np.ndarray, sigma_cells: float, full_support: float = 0.5) -> tuple[np.ndarray, np.ndarray]:
    """Gap-tolerant Gaussian smoothing of ``r`` (NaN = no data); fade to 0 where support is thin.

    Returns:
        (field, support): field = smoothed residual x min(1, support / full_support); support =
        Gaussian-weighted share of cells with data (0..1).
    """
    from scipy.ndimage import gaussian_filter

    w = np.isfinite(r).astype(float)
    num = gaussian_filter(np.where(w > 0, r, 0.0), sigma_cells, mode="constant")
    den = gaussian_filter(w, sigma_cells, mode="constant")
    with np.errstate(invalid="ignore", divide="ignore"):
        mean = np.where(den > 1e-6, num / den, 0.0)
    fade = np.clip(den / full_support, 0.0, 1.0)
    return mean * fade, den


def residual_grid(spec: dict, gll_path: Path, counts_path: Path, max_gll: float, min_count: float,
                  min_land: float = 0.9) -> tuple[np.ndarray, tuple[float, float, float, float]]:
    """Residual r on the 0.01-deg grid over all spec tiles (NaN where not scored)."""
    import rasterio
    from rasterio.windows import from_bounds

    lats = [int(t[1:3]) for t in spec["tiles"]]; lons = [int(t[4:7]) for t in spec["tiles"]]
    west, south, east, north = min(lons), min(lats), max(lons) + 1, max(lats) + 1
    h, w = int(round((north - south) / RES)), int(round((east - west) / RES))
    out = np.full((h, w), np.nan)
    levels = nr.used_points(nr.flag_excluded_points(pd.read_csv(spec["work_dir"] / "levels.csv"), spec["exclude_points"])) \
        if (spec["work_dir"] / "levels.csv").exists() else nr.used_points(nr.point_levels(spec))
    f = int(round(RES * 3600))  # 36 one-arcsecond cells per GLL cell
    with rasterio.open(gll_path) as g, rasterio.open(counts_path) as cn:
        for t in spec["tiles"]:
            lat, lon = int(t[1:3]), int(t[4:7])
            d = spec["sources_dir"] / "deltadtm" / t
            with rasterio.open(d / f"terrain_{t}.tif") as src, rasterio.open(d / f"mask_{t}.tif") as mk:
                dtm = src.read(1, masked=True).astype(float).filled(np.nan)[:3600, :3600]
                land = np.isfinite(dtm) & ~np.isin(mk.read(1)[:3600, :3600], (1, 2, 3))
            blk = np.where(land, dtm, np.nan).reshape(100, f, 100, f)
            with np.errstate(invalid="ignore"):
                dmean = np.nanmean(blk, axis=(1, 3))
            lfrac = land.reshape(100, f, 100, f).mean(axis=(1, 3))
            win = from_bounds(lon, lat, lon + 1, lat + 1, g.transform).round_offsets().round_lengths()
            gl = g.read(1, window=win).astype(float)[:100, :100]; gl[gl == g.nodata] = np.nan
            cc = cn.read(1, window=win).astype(float)[:100, :100]
            clat = lat + 1 - (np.arange(100) + 0.5) * RES; clon = lon + (np.arange(100) + 0.5) * RES
            LA, LO = np.meshgrid(clat, clon, indexing="ij")
            idx, wt = nr.shepard_weights(LO.ravel(), LA.ravel(), levels, spec["local_level_radii_deg"],
                                         spec["local_level_weak_weight"], spec["local_level_k"])
            off = (wt * levels.msl_above_geoid_m.to_numpy()[idx]).sum(axis=1).reshape(100, 100)
            ok = np.isfinite(gl) & (cc >= min_count) & (gl < max_gll) & (lfrac >= min_land) & np.isfinite(dmean)
            r = np.where(ok, dmean - off - gl, np.nan)
            r0, c0 = int(round((north - (lat + 1)) / RES)), int(round((lon - west) / RES))
            out[r0:r0 + 100, c0:c0 + 100] = np.where(np.isfinite(r), r, out[r0:r0 + 100, c0:c0 + 100])
    return out, (west, south, east, north)


def main() -> None:
    """CLI entry point."""
    import rasterio
    from rasterio.transform import from_origin

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--spec", type=Path, required=True)
    ap.add_argument("--gll", type=Path, required=True)
    ap.add_argument("--counts", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--sigma-km", type=float, default=5.0)
    ap.add_argument("--max-gll", type=float, default=10.0)
    ap.add_argument("--min-count", type=float, default=3.0)
    ap.add_argument("--dry-run", action="store_true", help="Compute and summarise; write nothing")
    a = ap.parse_args()
    spec = nr.read_spec(a.spec)
    r, (w, s, e, n) = residual_grid(spec, a.gll, a.counts, a.max_gll, a.min_count)
    field, support = smooth_with_support(r, a.sigma_km / (RES * 111.0))
    field = np.where(support > 1e-3, field, np.nan).astype("float32")
    summ = {"change_id": "CHG-0961", "scored_cells": int(np.isfinite(r).sum()),
            "residual_median_m": float(np.nanmedian(r)), "residual_p5_p95_m": [float(np.nanpercentile(r, 5)), float(np.nanpercentile(r, 95))],
            "field_cells": int(np.isfinite(field).sum()), "field_p5_p95_m": [float(np.nanpercentile(field, 5)), float(np.nanpercentile(field, 95))],
            "sigma_km": a.sigma_km, "max_gll_m": a.max_gll, "min_count": a.min_count, "bounds": [w, s, e, n]}
    print(json.dumps(summ, indent=1))
    if a.dry_run:
        return
    a.out.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(a.out, "w", driver="GTiff", height=field.shape[0], width=field.shape[1], count=1, dtype="float32",
                       crs="EPSG:4326", transform=from_origin(w, n, RES, RES), nodata=np.nan, compress="deflate", predictor=3) as dst:
        dst.write(field, 1)
        dst.update_tags(units="m", meaning="DeltaDTM minus our MSL offset minus GLL_DTM v2 (positive = ground too high); subtract from DeltaDTM",
                        **{k: json.dumps(v) for k, v in summ.items()})
    (a.out.with_suffix(".json")).write_text(json.dumps(summ, indent=1))
    print(a.out)


if __name__ == "__main__":
    main()
