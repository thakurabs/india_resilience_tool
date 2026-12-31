"""National static coastal inundation run (CHG-0812): levels, flooding, admin tables.

For each COAST-RP point near the requested tiles the design water level, in the
terrain's EGM2008 reference, is

    level = RP100 (+ INCOIS uplift for the upper estimate)
            + (DTU21 mean sea surface - EGM2008 geoid) + epoch offset
            + AR6 relative sea-level rise for the scenario (0 for the baseline)

Each ocean cell takes the level of its nearest COAST-RP point. Where COAST-RP has
no nearby point (Lakshadweep, CHG-0813), the spec's ``proxy_points`` place flagged
copies of a named COAST-RP point on each island, so the vertical offset, sea-level
rise and island uplift are taken at the islands themselves. Flooding uses, by
spec ``flood_mode``:

* ``max_surface`` (default, CHG-0811..0819): ``bathtub.attenuated_flood``, the highest
  water surface reachable from the sea, falling at ``rate_m_per_km``;
* ``local_level`` (CHG-0956, Climate Central's method): ``bathtub.local_level_flood``,
  where every cell is judged against the level of ITS OWN nearest COAST-RP point and
  must connect to the sea through such cells; a higher level from another stretch of
  coast never spreads onto lower-level coast. Needs rate 0 for every run.
  ``local_level_interp`` (CHG-0957) sets how each cell's own level is made from the
  points: ``nearest`` (v5; steps at the borders between points' areas) or ``shepard``
  (default for new specs: a smooth blend of all points within ``local_level_radii_deg``
  [1, 2] degrees, weights ((R-d)/(R d))^2 falling to 0 at R, the outer radius weighted by
  ``local_level_weak_weight``; continuous wherever a point lies within the outer radius).
  ``exclude_points`` (CHG-0959) maps COAST-RP indices to a reason; those points stay in
  ``levels.csv`` (flagged ``excluded``) but set no water level anywhere.
  ``terrain_adjustment`` (CHG-0961, sensitivity runs only) is a raster in metres subtracted
  from DeltaDTM (positive = DeltaDTM too high), resampled bilinearly; absent = no change.

Terrain is DeltaDTM, with open water = DeltaDTM water classes plus the GEDTM30 water
mask. Tiles are run with a halo from neighbouring tiles so water can cross tile
edges; only each tile's core is written and counted.

Outputs in ``work_dir`` (git-ignored scratch):
    levels.csv                          per COAST-RP point, every scenario and bound
    depth/{scenario}__{bound}/{tile}.tif   max depth on land, m (0 dry, NoData water/unknown)
    blocks.csv, districts.csv           flooded area/share per admin unit, area already
                                        wet at yearly high water (COAST-RP RP1) and the
                                        area beyond it, plus the riverine co-exposure
                                        flag (blocks)
    surface/{run}/{tile}.tif            stored water surface near tile edges (int16 cm),
                                        used to pass water between tiles (CHG-0813d)
    run.json                            inputs, hashes, settings, timings and exchange passes

Optional spec blocks (CHG-0813c):
    mdt_outlier       replace MSL-offset outliers by the median of neighbouring points
    separate_areas    polygons (e.g. the Rann of Kutch salt flats) whose flooding is
                      reported in separate columns and left out of the main areas
    population        WorldPop raster; adds people on flooded land per run
    comparison_runs   extra runs (e.g. annual flood + SLR, with or without the inland
                      drop) for comparison with published screening studies

Optional spec blocks (CHG-1254):
    tide_corrections  raise the yearly and lower levels to measured tides in a gulf that
                      COAST-RP's tide model does not resolve (``bathtub.tide_correction``).
                      ``in_upper_gap: true`` (default) = the INCOIS gap there already holds the
                      missing tide, so the upper estimate does not change; false = it rises too
    level_regions     boxes whose cells blend only the points in ``points_box``, because water
                      reaches them from that side only (CHG-1256); without it the blend takes
                      points across a peninsula
    gap_overrides     which gauges set the upper estimate's gap inside a box
    outside_blocks    flooded land outside every block (tidal flats), in separate columns of
                      the nearest block; land nearer another country is left out
    report_mask_water land below the water level that only the GEDTM30 mask calls water,
                      in separate columns (never part of the main areas)
    return_periods    COAST-RP return periods to run, e.g. [1, 10, 100, 500]; names then carry
                      it (baseline_rp10). Default: 100 years under the plain names (CHG-1267)
    bounds            [lower], [upper] or both (default); upper only at 100 years
    reuse_run         an earlier finished run: only tiles whose water levels changed, plus
                      their neighbours, are flooded again; the rest are copied

Usage:
    python -m tools.coastal.national_run --spec examples/coastal/national_odisha.yml [--dry-run] [--workers N] [--resume]
"""

from __future__ import annotations

import argparse
import ast
import json
import shutil
import time
import zlib
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from tools.coastal import bathtub, pipeline

PERIOD_YEAR = {"2020-2040": 2030, "2040-2060": 2050, "2060-2080": 2070}
BOUNDS = ("lower", "upper")
COMPARISON = "comparison"
REFERENCE = ("yearly_high_water", "rp1")
DEFAULT_RETURN_PERIOD = 100
NODATA = -9999.0
FLOOD_MODES = ("max_surface", "local_level")
LEVEL_INTERPS = ("nearest", "shepard")
AREA_CRS = "EPSG:6933"  # equal-area, as in the rest of IRT (CHG-1254; EPSG:7755 is not equal-area)
# Settings a reused run must share, because they shape the flooding itself.
REUSE_KEYS = ("sources_dir", "tiles", "halo_deg", "flood_mode", "rate_m_per_km", "local_level_interp",
              "local_level_radii_deg", "local_level_weak_weight", "local_level_step_cells", "local_level_k",
              "exchange_min_level_m", "terrain_adjustment", "ssps", "periods", "comparison_runs")


def read_spec(path: Path) -> dict:
    """Load the run spec; resolve paths relative to the spec file."""
    spec = yaml.safe_load(path.read_text())
    base = path.resolve().parent
    for key in ("work_dir", "sources_dir", "admin_dir", "coast_rp_points", "incois",
                "slr_master_dir", "riverine_extent_dir"):
        spec[key] = (base / spec[key]).resolve()
    spec["reuse_tiles"] = {k: str((base / v).resolve()) for k, v in spec.get("reuse_tiles", {}).items()}
    if spec.get("proxy_points"):
        spec["proxy_points"]["source"] = (base / spec["proxy_points"]["source"]).resolve()
    spec["separate_areas"] = {k: (base / v).resolve() for k, v in spec.get("separate_areas", {}).items()}
    if spec.get("population"):
        spec["population"] = (base / spec["population"]).resolve()
    if spec.get("terrain_adjustment"):
        spec["terrain_adjustment"] = (base / spec["terrain_adjustment"]).resolve()
    if not spec["tiles"] or spec["rate_m_per_km"] < 0 or spec["halo_deg"] <= 0:
        raise ValueError("Need tiles, a non-negative rate and a positive halo")
    mode = spec.setdefault("flood_mode", "max_surface")
    if mode not in FLOOD_MODES:
        raise ValueError(f"flood_mode must be one of {FLOOD_MODES}, got {mode!r}")
    if mode == "local_level":
        rates = [spec["rate_m_per_km"]] + [cr.get("rate_m_per_km", 0.0) for cr in spec.get("comparison_runs", [])]
        if any(float(r) != 0.0 for r in rates):
            raise ValueError("flood_mode local_level has no inland drop: every rate_m_per_km must be 0")
    interp = spec.setdefault("local_level_interp", "nearest")
    if interp not in LEVEL_INTERPS:
        raise ValueError(f"local_level_interp must be one of {LEVEL_INTERPS}, got {interp!r}")
    if interp != "nearest" and mode != "local_level":
        raise ValueError("local_level_interp applies only to flood_mode local_level")
    radii = spec.setdefault("local_level_radii_deg", [1.0, 2.0])
    if len(radii) != 2 or not 0 < radii[0] < radii[1]:
        raise ValueError("local_level_radii_deg must be [inner, outer] with 0 < inner < outer")
    spec.setdefault("local_level_weak_weight", 0.01)
    spec.setdefault("local_level_step_cells", 10)
    spec.setdefault("local_level_k", 48)
    excl = spec.setdefault("exclude_points", {}) or {}
    if not isinstance(excl, dict) or any(not str(v).strip() for v in excl.values()):
        raise ValueError("exclude_points must map a COAST-RP index to a non-empty reason")
    spec["exclude_points"] = {int(k): str(v) for k, v in excl.items()}
    if spec.get("outside_blocks"):
        spec["outside_blocks"]["foreign_land"] = (base / spec["outside_blocks"]["foreign_land"]).resolve()
    if spec.get("report_mask_water") and interp != "shepard":
        raise ValueError("report_mask_water needs flood_mode local_level with local_level_interp shepard")
    if spec.get("level_regions") and interp != "shepard":
        raise ValueError("level_regions needs local_level_interp shepard")
    bounds = spec.setdefault("bounds", list(BOUNDS))
    if not bounds or len(set(bounds)) != len(bounds) or not set(bounds) <= set(BOUNDS):
        raise ValueError(f"bounds must be a non-empty choice of {BOUNDS}, got {bounds!r}")
    if "return_periods" in spec:
        rps = spec["return_periods"]
        if not rps or any(type(p) is not int or p < 1 for p in rps) or len(set(rps)) != len(rps):
            raise ValueError(f"return_periods must be distinct whole years, got {rps!r}")
        if "upper" in bounds and set(rps) != {DEFAULT_RETURN_PERIOD}:
            raise ValueError("The upper estimate exists for the 100-year level only: the INCOIS gap is a 100-year gap")
    if spec.get("reuse_run"):
        spec["reuse_run"] = (base / spec["reuse_run"]).resolve()
        if spec["reuse_run"] == spec["work_dir"]:
            raise ValueError("reuse_run must not be the run's own work_dir")
    return spec


def region_bounds(spec: dict) -> list[float]:
    """Window covering every tile plus halo and a margin for COAST-RP point lookup."""
    from tools.coastal.national_sources import tile_bounds

    b = np.array([tile_bounds(t, spec["halo_deg"]) for t in spec["tiles"]])
    pad = spec.get("point_margin_deg", 0.5)
    return [float(b[:, 0].min() - pad), float(b[:, 1].min() - pad),
            float(b[:, 2].max() + pad), float(b[:, 3].max() + pad)]


def reference_dir(spec: dict) -> Path:
    """Folder for this region's geoid and mean-sea-surface windows.

    Named after the region bounds so that different states never share (or
    silently reuse) each other's windows.
    """
    w, s, e, n = region_bounds(spec)
    return spec["sources_dir"] / "reference" / f"lon{w:.2f}_{e:.2f}_lat{s:.2f}_{n:.2f}"


def scenarios(spec: dict) -> list[dict]:
    """Baseline (no added SLR) plus each SSP x period requested."""
    out = [{"name": "baseline", "ssp": None, "period": None, "year": None}]
    for ssp in spec["ssps"]:
        for period in spec["periods"]:
            out.append({"name": f"{ssp}_{PERIOD_YEAR[period]}", "ssp": ssp, "period": period,
                        "year": PERIOD_YEAR[period]})
    return out


def level_runs(spec: dict) -> list[dict]:
    """Every scenario at every return period (CHG-1267).

    Without ``return_periods`` in the spec, the scenarios at the 100-year level under their plain
    names (``baseline``). With it, every name carries its return period (``baseline_rp10``).
    """
    if "return_periods" not in spec:
        return [{**sc, "return_period": DEFAULT_RETURN_PERIOD} for sc in scenarios(spec)]
    return [{**sc, "scenario": sc["name"], "name": f"{sc['name']}_rp{rp}", "return_period": rp}
            for rp in spec["return_periods"] for sc in scenarios(spec)]


def _sample(lat_axis: np.ndarray, lon_axis: np.ndarray, grid: np.ndarray, lat, lon) -> np.ndarray:
    from scipy.interpolate import RegularGridInterpolator

    if lat_axis[0] > lat_axis[-1]:
        lat_axis, grid = lat_axis[::-1], grid[::-1]
    f = RegularGridInterpolator((lat_axis, lon_axis), grid, bounds_error=True)
    return f(np.column_stack([lat, lon]))


def msl_above_geoid(spec: dict, lat: np.ndarray, lon: np.ndarray,
                    ref: Path | None = None) -> tuple[np.ndarray, np.ndarray]:
    """Mean sea level above the EGM2008 geoid near each point, plus the epoch offset (m).

    DTU21 MSS minus EGM2008 is unreliable right at the shore (altimetry land
    contamination: 0.47 m at a Ganjam point that reads 0.91 m 7 km offshore), so
    the value is the median over DTU21 sea cells in an annulus around the point
    (``mdt_annulus_km``, default 10-30 km). Sea = GEDTM30 water mask class 2 at
    the cell centre, from the downloaded tile crops.

    Returns:
        (offset per point, number of sea cells used per point; a point below
        ``mdt_min_cells`` takes the value of the nearest point that has enough)
    """
    import rasterio

    ref = ref or reference_dir(spec)
    d = np.load(ref / "dtu21_mss.npz")
    with rasterio.open(ref / "egm2008_geoid.tif") as g:
        a = g.read(1).astype(float)
        gy = g.transform.f + (np.arange(g.height) + 0.5) * g.transform.e
        gx = g.transform.c + (np.arange(g.width) + 0.5) * g.transform.a
    glat, glon = np.meshgrid(d["lat"], d["lon"], indexing="ij")
    mdt = d["mss"] - _sample(gy, gx, a, glat.ravel(), glon.ravel()).reshape(glat.shape)
    sea = np.zeros(glat.shape, dtype=bool)
    for crop in sorted((spec["sources_dir"] / "gedtm_mask").glob("*.tif")):
        with rasterio.open(crop) as m:
            rows, cols = rasterio.transform.rowcol(m.transform, glon.ravel(), glat.ravel())
            rows, cols = np.asarray(rows), np.asarray(cols)
            ok = (rows >= 0) & (rows < m.height) & (cols >= 0) & (cols < m.width)
            band = m.read(1)
            hit = np.zeros(glat.size, dtype=bool)
            hit[ok] = band[rows[ok], cols[ok]] == 2
            sea |= hit.reshape(glat.shape)
    inner, outer = spec.get("mdt_annulus_km", [10.0, 30.0])
    out, used = np.full(len(lat), np.nan), np.zeros(len(lat), dtype=int)
    for i, (la, lo) in enumerate(zip(lat, lon)):
        dist = np.hypot((glon - lo) * 111.32 * np.cos(np.radians(la)), (glat - la) * 110.574)
        sel = sea & (dist >= inner) & (dist <= outer) & np.isfinite(mdt)
        used[i] = int(sel.sum())
        if used[i] >= spec.get("mdt_min_cells", 20):
            out[i] = float(np.median(mdt[sel]))
    good = np.isfinite(out)
    if not good.any():
        raise ValueError("No point has enough sea cells for the MSL offset")
    # Points at the edge of the downloaded crops take the nearest good point's
    # value; they are flagged with used == 0 or below the minimum in levels.csv.
    for i in np.flatnonzero(~good):
        dist = np.hypot((lon[good] - lon[i]) * np.cos(np.radians(lat[i])), lat[good] - lat[i])
        out[i] = out[good][np.argmin(dist)]
    return out + spec["epoch_offset_m"], used


def replace_offset_outliers(lat: np.ndarray, lon: np.ndarray, offset: np.ndarray, radius_km: float,
                            tol_m: float, min_neighbours: int = 3,
                            max_iter: int = 10) -> tuple[np.ndarray, np.ndarray]:
    """Replace mean-sea-level offsets that disagree with their neighbours (CHG-0813c).

    Mean sea level above the geoid varies smoothly along a coast (typically a few
    cm between points 20-60 km apart), so a point far from the median of its
    neighbours within ``radius_km`` points to a geoid or mean-sea-surface error
    (seen in Palk Bay, 2026-11-07). Iterative: flagged points are left out of
    their neighbours' medians, so a cluster of bad points cannot hide itself.
    Points with fewer than ``min_neighbours`` usable neighbours are left as they are.

    Returns:
        (offsets with outliers replaced by their neighbour median, replaced flag)
    """
    lat, lon, out = np.asarray(lat, float), np.asarray(lon, float), np.asarray(offset, float).copy()
    dist = np.hypot((lon[None, :] - lon[:, None]) * 111.32 * np.cos(np.radians(lat[:, None])),
                    (lat[None, :] - lat[:, None]) * 110.574)
    near = (dist <= radius_km) & (dist > 0)
    bad = np.zeros(len(out), dtype=bool)
    for _ in range(max_iter):
        new = False
        med = np.full(len(out), np.nan)
        for i in range(len(out)):
            sel = near[i] & ~bad
            if sel.sum() >= min_neighbours:
                med[i] = np.median(offset[sel])
        for i in np.flatnonzero(~bad & np.isfinite(med)):
            if abs(offset[i] - med[i]) > tol_m:
                bad[i] = new = True
        if not new:
            break
    for i in np.flatnonzero(bad):
        sel = near[i] & ~bad
        if sel.sum() >= 1:
            out[i] = float(np.median(offset[sel]))
    return out, bad


def point_slr_mm(spec: dict, points: pd.DataFrame) -> pd.DataFrame:
    """AR6 relative SLR (published IRT district medians, mm) at each point's nearest coastal district."""
    import geopandas as gpd

    states = sorted(points.state.unique())
    frames = []
    for state in states:
        f = spec["slr_master_dir"] / f"state={state}.parquet"
        if f.is_file():
            frames.append(pd.read_parquet(f))
    slr = pd.concat(frames, ignore_index=True)
    cols = [c for c in slr.columns if c.endswith("__median")]
    slr = slr.dropna(subset=cols, how="all")
    districts = gpd.read_file(spec["admin_dir"] / "districts_4326.geojson")
    districts["k"] = districts.state_name.str.lower() + "|" + districts.district_name.str.lower()
    slr["k"] = slr.state.str.lower() + "|" + slr.district.str.lower()
    coastal = districts.merge(slr[["k", *cols]], on="k", how="inner")
    if coastal.empty:
        raise ValueError("No coastal district carries sea-level-rise values")
    pts = gpd.GeoDataFrame(points, geometry=gpd.points_from_xy(points.lon, points.lat), crs="EPSG:4326")
    j = gpd.sjoin_nearest(pts.to_crs("EPSG:7755"), coastal.to_crs("EPSG:7755")[["k", *cols, "geometry"]],
                          how="left", distance_col="slr_district_dist_m")
    j = j[~j.index.duplicated(keep="first")]
    return j[["k", "slr_district_dist_m", *cols]].rename(columns={"k": "slr_district"})


def proxy_points(spec: dict) -> pd.DataFrame:
    """Flagged copies of a COAST-RP point placed where COAST-RP has none (CHG-0813).

    Spec block::

        proxy_points:
          source: <global COAST-RP table with coast_rp_index, lon, lat, station, return periods>
          groups:
            - {state: Lakshadweep, coast_rp_index: 9804, sites: {Minicoy: [8.28, 73.05], ...}}

    Each site gets the source point's return-period levels at the site's own
    location. ``proxy_of`` and ``proxy_distance_km`` (to the source point) flag them.

    Returns:
        Rows in the ``coast_rp_points`` layout plus the flag columns; empty if none.
    """
    block = spec.get("proxy_points")
    if not block:
        return pd.DataFrame()
    src = pd.read_csv(block["source"])
    rows = []
    for group in block["groups"]:
        match = src[src.coast_rp_index == group["coast_rp_index"]]
        if len(match) != 1:
            raise ValueError(f"Proxy source point {group['coast_rp_index']} not found exactly once")
        s = match.iloc[0]
        for name, (lat, lon) in group["sites"].items():
            dist = float(np.hypot((lon - s.lon) * 111.32 * np.cos(np.radians(lat)), (lat - s.lat) * 110.574))
            rows.append({**s.to_dict(), "lat": float(lat), "lon": float(lon), "state": group["state"],
                         "station": f"{s.station}_proxy_{name}", "dist_m": np.nan,
                         "proxy_of": int(s.coast_rp_index), "proxy_site": name,
                         "proxy_distance_km": round(dist, 1)})
    return pd.DataFrame(rows)


def flag_excluded_points(pts: pd.DataFrame, exclude: dict[int, str]) -> pd.DataFrame:
    """Mark COAST-RP points the spec leaves out (CHG-0959); they stay listed in levels.csv.

    Raises:
        ValueError: if a listed index is not among the region's points.
    """
    pts = pts.copy()
    idx = pts.coast_rp_index.astype("Int64")
    missing = sorted(set(exclude) - set(idx.dropna().astype(int)))
    if missing:
        raise ValueError(f"exclude_points not found among the region's COAST-RP points: {missing}")
    hit = idx.isin(list(exclude)).fillna(False).to_numpy(bool)
    pts["excluded"] = hit
    pts["exclude_reason"] = [exclude.get(int(i), "") if h else "" for i, h in zip(idx.fillna(-1), hit)]
    return pts


def used_points(levels: pd.DataFrame) -> pd.DataFrame:
    """Points that set water levels: all but the excluded ones, re-indexed 0..n-1."""
    if "excluded" not in levels:
        return levels
    return levels[~levels.excluded.astype(bool)].reset_index(drop=True)


def point_levels(spec: dict) -> pd.DataFrame:
    """Design levels (EGM2008 reference) for every point, scenario and bound."""
    region = region_bounds(spec)
    pts = pd.read_csv(spec["coast_rp_points"])
    pts = pts[pts.lon.between(region[0], region[2]) & pts.lat.between(region[1], region[3])]
    pts = pd.concat([pts, proxy_points(spec)], ignore_index=True)
    for col in ("proxy_of", "proxy_site", "proxy_distance_km"):
        if col not in pts:
            pts[col] = np.nan
    if pts.empty:
        raise ValueError("No COAST-RP points in the region")
    gauges = yaml.safe_load(spec["incois"].read_text())["gauges"]
    pts["rp100_m"] = pts["100"].astype(float)
    pts["uplift_m"] = bathtub.override_uplift(
        pts.lon, pts.lat, bathtub.upper_uplift(pts.to_dict("records"), gauges),
        spec.get("gap_overrides", []), gauges)
    # Raises the yearly and lower levels. Where the INCOIS gap already holds the tide that
    # COAST-RP misses (in_upper_gap), adding it to the upper estimate again would count it
    # twice; where the gap comes from elsewhere, the upper estimate rises too (CHG-1256).
    tides = spec.get("tide_corrections", [])
    where = (pts.lon, pts.lat, pts["1"].astype(float))
    pts["tide_correction_m"] = bathtub.tide_correction(*where, tides)
    pts["upper_tide_correction_m"] = bathtub.tide_correction(
        *where, [b for b in tides if not b.get("in_upper_gap", True)])
    if (pts.uplift_m + pts.upper_tide_correction_m < pts.tide_correction_m).any():
        raise ValueError("Tide correction exceeds the INCOIS gap: the lower estimate would pass the upper")
    pts["msl_above_geoid_m"], pts["msl_offset_sea_cells"] = msl_above_geoid(
        spec, pts.lat.to_numpy(), pts.lon.to_numpy())
    pts["msl_above_geoid_raw_m"] = pts.msl_above_geoid_m
    pts["msl_offset_replaced"] = False
    if spec.get("mdt_outlier"):
        o = spec["mdt_outlier"]
        pts["msl_above_geoid_m"], pts["msl_offset_replaced"] = replace_offset_outliers(
            pts.lat.to_numpy(), pts.lon.to_numpy(), pts.msl_above_geoid_raw_m.to_numpy(),
            o["radius_km"], o["tol_m"], o.get("min_neighbours", 3))
    pts = pd.concat([pts, point_slr_mm(spec, pts)], axis=1)
    # Reference: land already wet at a typical yearly high water (COAST-RP RP1, no
    # added SLR). Tidal flats and marshes that DeltaDTM classes as land fall here.
    pts[f"level_msl_m__{REFERENCE[0]}__{REFERENCE[1]}"] = pts["1"].astype(float) + pts.tide_correction_m
    pts[f"level_egm2008_m__{REFERENCE[0]}__{REFERENCE[1]}"] = (
        pts["1"].astype(float) + pts.tide_correction_m + pts.msl_above_geoid_m)
    for sc in level_runs(spec):
        if str(sc["return_period"]) not in pts or pts[str(sc["return_period"])].isna().any():
            raise ValueError(f"coast_rp_points lacks {sc['return_period']}-year levels at some points")
        if sc["ssp"] is None:
            slr_m = np.zeros(len(pts))
        else:
            col = f"relative_sea_level_change_mm__{sc['ssp']}__{sc['period']}__median"
            slr_m = pts[col].to_numpy(float) / 1000.0
            if not np.isfinite(slr_m).all():
                raise ValueError(f"Missing sea-level rise for {sc['name']} at some points")
        pts[f"slr_m__{sc['name']}"] = slr_m
        for bound in spec.get("bounds", BOUNDS):
            above_msl = pts[str(sc["return_period"])].astype(float) + slr_m + (
                pts.uplift_m + pts.upper_tide_correction_m if bound == "upper" else pts.tide_correction_m)
            pts[f"level_msl_m__{sc['name']}__{bound}"] = above_msl
            pts[f"level_egm2008_m__{sc['name']}__{bound}"] = above_msl + pts.msl_above_geoid_m
    for cr in spec.get("comparison_runs", []):
        slr_m = np.zeros(len(pts))
        if cr.get("ssp"):
            slr_m = pts[f"relative_sea_level_change_mm__{cr['ssp']}__{cr['period']}__median"].to_numpy(float) / 1000.0
            if not np.isfinite(slr_m).all():
                raise ValueError(f"Missing sea-level rise for comparison run {cr['name']}")
        above_msl = pts[str(cr["return_period"])].astype(float) + pts.tide_correction_m + slr_m
        pts[f"level_msl_m__{cr['name']}__{COMPARISON}"] = above_msl
        pts[f"level_egm2008_m__{cr['name']}__{COMPARISON}"] = above_msl + pts.msl_above_geoid_m
    return flag_excluded_points(pts, spec.get("exclude_points", {}))


def separate_mask(spec: dict, m: dict) -> np.ndarray:
    """Index (1-based) of the separate area covering each tile-core cell; 0 = none."""
    import geopandas as gpd
    from rasterio.features import rasterize

    c = m["core"]
    t = m["transform"] * m["transform"].translation(int(c.col_off), int(c.row_off))
    shape = (int(c.height), int(c.width))
    out = np.zeros(shape, dtype=np.uint8)
    for k, path in enumerate(spec["separate_areas"].values(), start=1):
        geoms = list(gpd.read_file(path).to_crs("EPSG:4326").geometry)
        out = np.where(rasterize(((g, k) for g in geoms), out_shape=shape, transform=t, fill=0,
                                 dtype="uint8") > 0, k, out).astype(np.uint8)
    return out


def people_grid(spec: dict, m: dict, area: np.ndarray) -> np.ndarray:
    """People per tile-core cell from the population raster, placed on land cells only.

    Each source (~1 km) cell's people are spread evenly over its land cells, i.e. all
    cells that are not open water (``m["conduit"]``), as Kulp & Strauss (2019) do
    (CHG-1253; before it, people were also spread over water cells, which are never
    counted as flooded). Land shares are taken over the whole mosaic, so a source cell
    split by the tile core edge is treated the same in both tiles. A source cell with no
    land at all keeps its people on its water cells, where they are never counted.
    Masked (NoData) and negative population counts as zero.

    Args:
        spec: run spec; ``population`` is the raster path (people per cell).
        m: tile mosaic from :func:`load_mosaic`.
        area: cell area on the tile core, m2.
    """
    import rasterio
    from rasterio.windows import from_bounds

    t = m["transform"]
    height, width = m["conduit"].shape
    lon = t.c + (np.arange(width) + 0.5) * t.a
    lat = t.f + (np.arange(height) + 0.5) * t.e
    with rasterio.open(spec["population"]) as src:
        pad = 2 * abs(src.transform.a)
        win = from_bounds(lon[0] - pad, lat[-1] - pad, lon[-1] + pad, lat[0] + pad,
                          src.transform).round_offsets().round_lengths()
        pop = src.read(1, window=win, masked=True, boundless=True, fill_value=0).astype(float).filled(0.0)
        st = src.window_transform(win)
    pop = np.clip(np.nan_to_num(pop), 0, None)
    rows = np.clip(np.floor((lat - st.f) / st.e).astype(int), 0, pop.shape[0] - 1)
    cols = np.clip(np.floor((lon - st.c) / st.a).astype(int), 0, pop.shape[1] - 1)
    source = rows[:, None] * pop.shape[1] + cols[None, :]
    cell_area = np.repeat((np.asarray(m["dx"], dtype=float) * m["dy"])[:, None], width, axis=1)
    land = ~m["conduit"]
    land_area = np.bincount(source.ravel(), weights=(cell_area * land).ravel(), minlength=pop.size)
    all_area = np.bincount(source.ravel(), weights=cell_area.ravel(), minlength=pop.size)
    no_land = land_area == 0
    density = np.divide(pop.ravel(), np.where(no_land, all_area, land_area),
                        out=np.zeros(pop.size), where=all_area > 0)
    c = m["core"]
    core = (slice(int(c.row_off), int(c.row_off + c.height)), slice(int(c.col_off), int(c.col_off + c.width)))
    source = source[core]
    return density[source] * area * (land[core] | no_land[source])


def apply_terrain_adjustment(ground: np.ndarray, transform, crs, path: Path) -> np.ndarray:
    """Subtract a terrain correction raster (metres, positive = DeltaDTM too high) from ``ground`` (CHG-0961).

    The raster is resampled bilinearly onto the mosaic grid; cells it does not cover (NaN/NoData)
    are left unchanged. Used for sensitivity runs only.
    """
    import rasterio
    from rasterio.warp import Resampling, reproject

    adj = np.full(ground.shape, np.nan)
    with rasterio.open(path) as src:
        reproject(rasterio.band(src, 1), adj, src_nodata=src.nodata, dst_transform=transform, dst_crs=crs,
                  dst_nodata=np.nan, resampling=Resampling.bilinear)
    return np.where(np.isfinite(adj) & np.isfinite(ground), ground - adj, ground)


def load_mosaic(spec: dict, tile: str) -> dict:
    """DeltaDTM terrain + union water for a tile plus halo, from all available tiles."""
    import rasterio
    from rasterio.transform import from_origin
    from rasterio.warp import Resampling, reproject
    from rasterio.windows import from_bounds

    from tools.coastal.national_sources import tile_bounds

    west, south, east, north = tile_bounds(tile, spec["halo_deg"])
    src_dir = spec["sources_dir"] / "deltadtm"
    with rasterio.open(src_dir / tile / f"terrain_{tile}.tif") as ref:
        res, crs = ref.res[0], ref.crs
        x0 = ref.transform.c + round((west - ref.transform.c) / res) * res
        y0 = ref.transform.f + round((north - ref.transform.f) / res) * res
    width, height = int(round((east - west) / res)), int(round((north - south) / res))
    transform = from_origin(x0, y0, res, res)
    ground = np.full((height, width), np.nan)
    classes = np.full((height, width), 255, dtype=np.uint8)  # 255 = not covered
    covered = np.zeros((height, width), dtype=bool)
    for d in sorted(src_dir.iterdir()):
        t = d.name
        tb = tile_bounds(t)
        if tb[2] <= west or tb[0] >= east or tb[3] <= south or tb[1] >= north:
            continue
        with rasterio.open(d / f"terrain_{t}.tif") as src, rasterio.open(d / f"mask_{t}.tif") as msk:
            # destination window of this tile within the mosaic
            w = from_bounds(*tb, transform).round_offsets().round_lengths()
            r0, c0 = max(int(w.row_off), 0), max(int(w.col_off), 0)
            r1, c1 = min(int(w.row_off + w.height), height), min(int(w.col_off + w.width), width)
            if r1 <= r0 or c1 <= c0:
                continue
            sw = rasterio.windows.Window(c0 - int(w.col_off), r0 - int(w.row_off), c1 - c0, r1 - r0)
            g = src.read(1, window=sw, masked=True).astype(float).filled(np.nan)
            m = msk.read(1, window=sw)
            ground[r0:r1, c0:c1] = g
            classes[r0:r1, c0:c1] = m
            covered[r0:r1, c0:c1] = True
    ocean = classes == 1
    conduit = np.isin(classes, (1, 2, 3))
    gm = np.zeros((height, width), dtype=np.uint8)
    with rasterio.open(spec["sources_dir"] / "gedtm_mask" / f"{tile}.tif") as gsrc:
        reproject(gsrc.read(1), gm, src_transform=gsrc.transform, src_crs=gsrc.crs,
                  dst_transform=transform, dst_crs=crs, resampling=Resampling.nearest,
                  src_nodata=None)
    conduit |= (gm == 2) & covered
    if spec.get("terrain_adjustment"):
        ground = apply_terrain_adjustment(ground, transform, crs, spec["terrain_adjustment"])
    gedtm_only = (gm == 2) & covered & ~np.isin(classes, (1, 2, 3))
    mask_only_ground = np.where(gedtm_only, ground, np.nan)  # DeltaDTM land that GEDTM30 calls water
    ground[conduit] = np.nan
    lat = transform.f + (np.arange(height) + 0.5) * transform.e
    dy = res * 110_574.0
    dx = res * 111_320.0 * np.cos(np.radians(lat))
    tb = tile_bounds(tile)
    core = from_bounds(*tb, transform).round_offsets().round_lengths()
    return dict(ground=ground, ocean=ocean, conduit=conduit, transform=transform, crs=crs,
                dx=dx, dy=dy, lat=lat, core=core, covered=covered,
                mask_only_ground=mask_only_ground, gedtm_only_water=int(gedtm_only.sum()))


def nearest_point_index(m: dict, pts: pd.DataFrame, mask: np.ndarray | None = None) -> np.ndarray:
    """Index of the nearest COAST-RP point for every cell in ``mask`` (default: ocean; -1 elsewhere)."""
    from scipy.spatial import cKDTree

    rows, cols = np.nonzero(m["ocean"] if mask is None else mask)
    lon = m["transform"].c + (cols + 0.5) * m["transform"].a
    lat = m["lat"][rows]
    k = np.cos(np.radians(np.nanmean(pts.lat)))
    tree = cKDTree(np.column_stack([pts.lon.to_numpy() * k, pts.lat.to_numpy()]))
    _, idx = tree.query(np.column_stack([lon * k, lat]), workers=-1)
    out = np.full(m["ocean"].shape, -1, dtype=np.int32)
    out[rows, cols] = idx
    return out


def shepard_weights(lon: np.ndarray, lat: np.ndarray, pts: pd.DataFrame, radii=(1.0, 2.0),
                    weak: float = 0.01, k: int = 48) -> tuple[np.ndarray, np.ndarray]:
    """Smooth point-blending weights for cells at ``lon``/``lat`` (CHG-0957).

    Modified Shepard weights ``((R - d) / (R d))**2`` over all points within the inner
    radius, plus ``weak`` times the same kernel at the outer radius; distances in
    degrees with longitude scaled by cos(mean point latitude), as in
    :func:`nearest_point_index`. Each weight falls to zero at its radius, so the
    blended level is continuous wherever a point lies within the outer radius;
    beyond it the cell takes its nearest point. Rows sum to 1.

    Returns:
        (idx, w): ``(n, k)`` point indices and weights.
    """
    from scipy.spatial import cKDTree

    kk = min(k, len(pts))
    sc = np.cos(np.radians(np.nanmean(pts.lat)))
    tree = cKDTree(np.column_stack([pts.lon.to_numpy() * sc, pts.lat.to_numpy()]))
    d, idx = tree.query(np.column_stack([np.asarray(lon) * sc, np.asarray(lat)]), k=kk, workers=-1)
    d, idx = d.reshape(len(lon), kk), idx.reshape(len(lon), kk)

    def kern(r: float) -> np.ndarray:
        return (np.clip(r - d, 0, None) / (r * np.maximum(d, 1e-9))) ** 2

    w = kern(radii[0]) + weak * kern(radii[1])
    none = w.sum(axis=1) == 0
    w[none, 0] = 1.0
    w /= w.sum(axis=1, keepdims=True)
    return idx, w


def coarse_level_weights(m: dict, pts: pd.DataFrame, spec: dict) -> dict:
    """Shepard weights on a coarse node grid over the mosaic (every ``local_level_step_cells``)."""
    h, w = m["ground"].shape
    step = int(spec["local_level_step_cells"])
    rr = np.unique(np.r_[np.arange(0, h, step), h - 1])
    cc = np.unique(np.r_[np.arange(0, w, step), w - 1])
    lon = m["transform"].c + (cc + 0.5) * m["transform"].a
    lat = m["lat"][rr]
    glon, glat = np.meshgrid(lon, lat)
    idx, wt = shepard_weights(glon.ravel(), glat.ravel(), pts, spec["local_level_radii_deg"],
                              spec["local_level_weak_weight"], spec["local_level_k"])
    return dict(rows=rr, cols=cc, idx=idx, w=wt, shape=(h, w))


def smooth_local_level(cw: dict, per_point: np.ndarray) -> np.ndarray:
    """Each cell's own level: Shepard blend on the coarse nodes, bilinear to every cell."""
    rr, cc = cw["rows"], cw["cols"]
    node = (cw["w"] * per_point[cw["idx"]]).sum(axis=1).reshape(len(rr), len(cc))
    h, w = cw["shape"]
    fr, fc = np.arange(h), np.arange(w)
    i = np.clip(np.searchsorted(rr, fr, side="right") - 1, 0, len(rr) - 2)
    j = np.clip(np.searchsorted(cc, fc, side="right") - 1, 0, len(cc) - 2)
    ty = ((fr - rr[i]) / (rr[i + 1] - rr[i]))[:, None]
    tx = ((fc - cc[j]) / (cc[j + 1] - cc[j]))[None, :]
    a, b = node[i][:, j], node[i][:, j + 1]
    c, d = node[i + 1][:, j], node[i + 1][:, j + 1]
    return (a * (1 - tx) + b * tx) * (1 - ty) + (c * (1 - tx) + d * tx) * ty


def level_weights(m: dict, pts: pd.DataFrame, spec: dict) -> list[tuple[np.ndarray | None, np.ndarray, dict]]:
    """Blending weights for the mosaic: all points, then one restricted set per level region (CHG-1256).

    Each entry is ``(cell mask or None for all cells, positions of the points used, weights)``.
    A region's cells use only the points inside its ``points_box``.
    """
    out = [(None, np.arange(len(pts)), coarse_level_weights(m, pts, spec))]
    h, w = m["ground"].shape
    lon = m["transform"].c + (np.arange(w) + 0.5) * m["transform"].a
    for region in spec.get("level_regions", []):
        west, south, east, north = (float(v) for v in region["box"])
        rows, cols = (m["lat"] >= south) & (m["lat"] < north), (lon >= west) & (lon < east)
        if not (rows.any() and cols.any()):
            continue
        use = np.flatnonzero(bathtub._in_box(pts.lon.to_numpy(), pts.lat.to_numpy(), region["points_box"]))
        if not len(use):
            raise ValueError(f"No water-level points in the points_box of {region['name']!r}")
        out.append((rows[:, None] & cols[None, :], use,
                    coarse_level_weights(m, pts.iloc[use].reset_index(drop=True), spec)))
    return out


def local_level(weights: list, per_point: np.ndarray) -> np.ndarray:
    """Each cell's own water level from :func:`level_weights` and one level per point."""
    out = smooth_local_level(weights[0][2], per_point)
    for mask, use, cw in weights[1:]:
        out = np.where(mask, smooth_local_level(cw, per_point[use]), out)
    return out


def admin_raster(spec: dict, m: dict, blocks) -> tuple[np.ndarray, np.ndarray]:
    """Block index (-1 = none) and cell area (m2) on the tile core grid.

    Only blocks whose bounding box meets the tile core are burned (indices stay
    positions in ``blocks``); a national run has thousands of blocks per tile otherwise.
    """
    from rasterio.features import rasterize
    from rasterio.transform import array_bounds
    from shapely.geometry import box

    c = m["core"]
    r0, c0, h, w = int(c.row_off), int(c.col_off), int(c.height), int(c.width)
    t = m["transform"] * m["transform"].translation(c0, r0)
    west, south, east, north = array_bounds(h, w, t)
    near = blocks.sindex.query(box(west, south, east, north))
    shapes = ((blocks.geometry.iloc[i], int(i)) for i in near)
    if len(near) == 0:
        idx = np.full((h, w), -1, dtype="int32")
    else:
        idx = rasterize(shapes, out_shape=(h, w), transform=t, fill=-1, dtype="int32")
    area = (m["dx"][r0:r0 + h, None] * m["dy"]) * np.ones((1, w))
    return idx, area


def write_depth(path: Path, depth: np.ndarray, m: dict, tags: dict) -> None:
    """Write a tile-core depth GeoTIFF (float32, deflate, NoData for water/unknown)."""
    import rasterio

    c = m["core"]
    t = m["transform"] * m["transform"].translation(int(c.col_off), int(c.row_off))
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(path, "w", driver="GTiff", height=depth.shape[0], width=depth.shape[1], count=1,
                       dtype="float32", crs=m["crs"], transform=t, nodata=NODATA, compress="deflate",
                       predictor=3, tiled=True, blockxsize=512, blockysize=512) as dst:
        dst.write(np.where(np.isfinite(depth), depth, NODATA).astype("float32"), 1)
        dst.update_tags(units="m", **tags)


# Stored water surfaces for the cross-tile exchange (CHG-0813d): int16 centimetres,
# floored, so a stored value never overstates the water. Sentinels below.
SURF_UNREACHED = -32768   # passable cell the water never reached
SURF_BLOCKED = -32767     # impassable (unknown ground, not open water)
SURF_INTERIOR = -32766    # deep inside the core: never read by a neighbour, not stored
SURF_MIN_VALID = -32000


def encode_surface(surface: np.ndarray, passable: np.ndarray, core, band: int) -> np.ndarray:
    """int16 cm surface for storage; only the band within ``band`` cells of the core edge is kept."""
    out = np.where(np.isfinite(surface), np.floor(np.nan_to_num(surface) * 100.0), SURF_UNREACHED)
    out = np.where(passable, out, SURF_BLOCKED)
    out = np.clip(out, -32768, 32767).astype(np.int16)
    r0, c0 = int(core.row_off) + band, int(core.col_off) + band
    r1, c1 = int(core.row_off + core.height) - band, int(core.col_off + core.width) - band
    if r1 > r0 and c1 > c0:
        out[r0:r1, c0:c1] = SURF_INTERIOR
    return out


def surface_path(spec: dict, key: tuple[str, str], tile: str) -> Path:
    """Where a tile's stored mosaic surface for one run lives."""
    return spec["work_dir"] / "surface" / f"{key[0]}__{key[1]}" / f"{tile}.tif"


def write_surface(path: Path, data: np.ndarray, m: dict) -> None:
    """Write a stored mosaic surface (int16 cm, deflate)."""
    import rasterio

    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(path, "w", driver="GTiff", height=data.shape[0], width=data.shape[1], count=1,
                       dtype="int16", crs=m["crs"], transform=m["transform"], compress="deflate",
                       tiled=True, blockxsize=512, blockysize=512) as dst:
        dst.write(data, 1)


def neighbours(tile: str, tiles: set[str]) -> list[str]:
    """The (up to 8) requested tiles adjacent to ``tile``."""
    lat = int(tile[1:3]) * (1 if tile[0] == "N" else -1)
    lon = int(tile[4:7]) * (1 if tile[3] == "E" else -1)
    out = []
    for dlat in (-1, 0, 1):
        for dlon in (-1, 0, 1):
            if dlat == dlon == 0:
                continue
            la, lo = lat + dlat, lon + dlon
            t = f"{'N' if la >= 0 else 'S'}{abs(la):02d}{'E' if lo >= 0 else 'W'}{abs(lo):03d}"
            if t in tiles:
                out.append(t)
    return out


def boundary_improvements(spec: dict, tile: str, key: tuple[str, str], tiles: set[str]):
    """Cells of ``tile``'s mosaic where a neighbour's core surface beats this tile's stored surface.

    Only neighbour water at or above ``exchange_min_level_m`` (EGM2008, default -5 m)
    is passed on. Along rivers the surface keeps falling with distance (0.2 m/km),
    so without a floor water far below any land creeps up every connected river one
    tile per pass and the exchange never settles (seen 2026-11-09: -18.6 m in the
    Hooghly system after 22 passes). Water below the floor can only flood land lower
    than it: in DeltaDTM that is mines, pits and artefacts (e.g. Neyveli, -97 m).

    Returns:
        (rows, cols, levels in m, improved): every shared cell where the neighbour
        has water at or above the floor, seeded at the higher of the neighbour's
        level and this tile's own stored level (so a re-run keeps all water received
        in earlier passes and levels never fall), and a bool mask of the cells where
        the neighbour is strictly higher (by more than 1 cm) or this tile never got
        water. A re-run is needed only when ``improved.any()``.
    """
    import rasterio
    from rasterio.windows import from_bounds

    from tools.coastal.national_sources import tile_bounds

    with rasterio.open(surface_path(spec, key, tile)) as own:
        prev = own.read(1)
        tt = own.transform
        h, w = own.height, own.width
    west, north = tt.c, tt.f
    east, south = west + w * tt.a, north + h * tt.e
    rows, cols, vals, imps = [], [], [], []
    for nb in neighbours(tile, tiles):
        nw, ns, ne, nn = tile_bounds(nb)
        b = (max(nw, west), max(ns, south), min(ne, east), min(nn, north))
        if b[2] <= b[0] or b[3] <= b[1]:
            continue
        dst = from_bounds(*b, tt).round_offsets().round_lengths()
        with rasterio.open(surface_path(spec, key, nb)) as src:
            sw = from_bounds(*b, src.transform).round_offsets().round_lengths()
            hh, ww = min(int(dst.height), int(sw.height)), min(int(dst.width), int(sw.width))
            their = src.read(1, window=rasterio.windows.Window(sw.col_off, sw.row_off, ww, hh))
        r0, c0 = int(dst.row_off), int(dst.col_off)
        mine = prev[r0:r0 + hh, c0:c0 + ww]
        floor_cm = int(np.floor(float(spec.get("exchange_min_level_m", -5.0)) * 100.0))
        ok = (their >= max(SURF_MIN_VALID, floor_cm)) & (mine != SURF_BLOCKED) & (mine != SURF_INTERIOR)
        mine_valid = mine >= SURF_MIN_VALID
        better = ok & (~mine_valid | (their.astype(np.int32) > mine.astype(np.int32) + 1))
        rr, cc = np.nonzero(ok)
        level = their[rr, cc].astype(np.int32)
        level = np.where(mine_valid[rr, cc], np.maximum(level, mine[rr, cc].astype(np.int32)), level)
        rows.append(rr + r0); cols.append(cc + c0); vals.append(level / 100.0); imps.append(better[rr, cc])
    if not rows:
        return np.array([], int), np.array([], int), np.array([], float), np.array([], bool)
    rows, cols, vals, imps = (np.concatenate(rows), np.concatenate(cols), np.concatenate(vals),
                              np.concatenate(imps))
    if len(rows):  # a cell can sit in two neighbours' overlap only at corners; keep the highest
        order = np.lexsort((-vals, cols, rows))
        rows, cols, vals, imps = rows[order], cols[order], vals[order], imps[order]
        first = np.ones(len(rows), dtype=bool)
        first[1:] = (rows[1:] != rows[:-1]) | (cols[1:] != cols[:-1])
        rows, cols, vals, imps = rows[first], cols[first], vals[first], imps[first]
    return rows, cols, vals, imps


def tally(static: dict, depth: np.ndarray, thr: float, seps: list[str]) -> dict:
    """Per-block sums for one tile and run, sparse over the blocks present in the tile."""
    idx, area, sep, pop, inb = static["idx"], static["area"], static["sep"], static["pop"], static["inb"]
    ids = static["ids"]
    pos = np.searchsorted(ids, idx[inb])
    n = len(ids)
    d, a, s_, p_ = depth[inb], area[inb], sep[inb], pop[inb]
    wet = (d >= thr)
    main = wet & (s_ == 0)
    out = {"flooded": np.bincount(pos[main], weights=a[main], minlength=n),
           "depth_sum": np.bincount(pos[main], weights=(a * d)[main], minlength=n),
           "people": np.bincount(pos[main], weights=p_[main], minlength=n)}
    for k, key in enumerate(seps, start=1):
        w_ = wet & (s_ == k)
        out[f"sep_area::{key}"] = np.bincount(pos[w_], weights=a[w_], minlength=n)
        out[f"sep_people::{key}"] = np.bincount(pos[w_], weights=p_[w_], minlength=n)
    return out


def run_keys(spec: dict) -> list[tuple[str, str]]:
    """Every (scenario, bound) of the run: reference, scenarios x bounds, comparison runs."""
    keys = [REFERENCE] + [(sc["name"], b) for sc in level_runs(spec) for b in spec.get("bounds", BOUNDS)]
    return keys + [(cr["name"], COMPARISON) for cr in spec.get("comparison_runs", [])]


def load_blocks(spec: dict):
    """Blocks in the run's region (stable order), with their equal-area size."""
    import geopandas as gpd

    region = region_bounds(spec)
    blocks = gpd.read_file(spec["admin_dir"] / "blocks_4326.geojson")
    blocks = blocks.cx[region[0]:region[2], region[1]:region[3]].reset_index(drop=True)
    blocks["block_area_m2"] = blocks.to_crs(AREA_CRS).area
    return blocks


def core_slices(m: dict) -> tuple[slice, slice]:
    """Row and column slices of the tile core inside its mosaic."""
    c = m["core"]
    return (slice(int(c.row_off), int(c.row_off + c.height)), slice(int(c.col_off), int(c.col_off + c.width)))


def method_note(spec: dict, rate: float) -> str:
    """Plain description of the flooding method, stored in every depth raster."""
    if spec["flood_mode"] == "max_surface":
        how = f"connected bathtub, inland drop {rate} m/km"
    elif spec["local_level_interp"] == "shepard":
        how = "connected bathtub against each cell's own level, a smooth blend of nearby points (CHG-0957)"
    else:
        how = "connected bathtub against each cell's own nearest-point level (CHG-0956)"
    return how + "; DeltaDTM + GEDTM30 water union; cross-tile exchange"


def flood_tile(job: tuple) -> tuple[str, dict, list[dict]]:
    """Flood one tile for the given runs; write its depth and stored surface (process-pool worker).

    ``job`` = (spec, used point levels, tile, {run key: packed boundary seeds or None}, pass number).
    """
    spec, levels, tile, per_run, number = job
    t0 = time.monotonic()
    m = load_mosaic(spec, tile)
    nearest = nearest_point_index(m, levels)
    weights = local_idx = None
    if spec["flood_mode"] == "local_level":
        if spec["local_level_interp"] == "shepard":
            weights = level_weights(m, levels, spec)
        else:
            # every passable cell is judged against its own nearest point (same tree and
            # metric as the ocean seeds, so neighbouring tiles agree on shared cells)
            local_idx = nearest_point_index(m, levels, m["conduit"] | np.isfinite(m["ground"]))
    rates = {(cr["name"], COMPARISON): float(cr["rate_m_per_km"]) for cr in spec.get("comparison_runs", [])}
    info = dict(mosaic_shape=list(m["ground"].shape), ocean_cells=int(m["ocean"].sum()),
                conduit_cells=int(m["conduit"].sum()), gedtm_only_water_cells=m["gedtm_only_water"],
                load_seconds=round(time.monotonic() - t0, 1))
    core, timings = core_slices(m), []
    band = int(np.ceil(spec["halo_deg"] / m["transform"].a)) + 2
    passable = m["conduit"] | np.isfinite(m["ground"])
    for key, extra in per_run.items():
        t1 = time.monotonic()
        per_point = levels[f"level_egm2008_m__{key[0]}__{key[1]}"].to_numpy(float)
        seed = np.where(nearest >= 0, per_point[np.clip(nearest, 0, None)], np.nan)
        if extra is not None:
            extra = unpack_seeds(extra)
            seed = bathtub.with_boundary_seeds(seed, *extra)
        rate = rates.get(key, spec["rate_m_per_km"])
        if spec["flood_mode"] == "local_level":
            if weights is not None:
                local = local_level(weights, per_point)
            else:
                local = np.where(local_idx >= 0, per_point[np.clip(local_idx, 0, None)], np.nan)
            surface = bathtub.local_level_flood(m["ground"], local, m["conduit"], seed)
        else:
            surface = bathtub.attenuated_flood(m["ground"], seed, m["conduit"], m["dx"], m["dy"], rate)
        depth = bathtub.land_depth(surface, m["ground"], m["conduit"])[core]
        write_depth(spec["work_dir"] / "depth" / f"{key[0]}__{key[1]}" / f"{tile}.tif", depth, m,
                    dict(change_id=str(spec.get("change_id", "")), scenario=key[0], bound=key[1],
                         rate_m_per_km=str(rate), flood_mode=spec["flood_mode"],
                         local_level_interp=spec["local_level_interp"], method=method_note(spec, rate),
                         vertical_reference="EGM2008 (DeltaDTM)",
                         quality=("screening level; Climate Central-style connected bathtub (no inland drop)"
                                  if rate == 0 else "screening level; drop calibrated to SFINCS at Paradip only")
                                 + "; not observationally validated"))
        write_surface(surface_path(spec, key, tile), encode_surface(surface, passable, m["core"], band), m)
        timings.append(dict(tile=tile, scenario=key[0], bound=key[1], seconds=round(time.monotonic() - t1, 1),
                            pass_number=number, boundary_cells=0 if extra is None else int(len(extra[0]))))
    return tile, info, timings


def pack_seeds(rows: np.ndarray, cols: np.ndarray, vals: np.ndarray) -> tuple:
    """Boundary water as a compressed bitmap plus whole-centimetre levels (lossless, CHG-1267).

    Raw arrays reached 3.6 GB per tile at 29 runs and broke the Windows pipe between processes.
    Expects the cells in row-major order, as ``boundary_improvements`` returns them.
    """
    shape = (int(rows.max()) + 1, int(cols.max()) + 1)
    mask = np.zeros(shape, dtype=bool)
    mask[rows, cols] = True
    level = np.rint(vals * 100.0).astype(np.int32)
    return shape, zlib.compress(np.packbits(mask).tobytes(), 1), zlib.compress(level.tobytes(), 1)


def unpack_seeds(packed: tuple) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Rows, columns and levels (m) stored by ``pack_seeds``."""
    shape, bits, level = packed
    mask = np.unpackbits(np.frombuffer(zlib.decompress(bits), np.uint8), count=shape[0] * shape[1])
    rows, cols = np.nonzero(mask.reshape(shape))
    return rows, cols, np.frombuffer(zlib.decompress(level), np.int32) / 100.0


def _improvements(job: tuple) -> tuple[str, dict]:
    """Boundary water a tile would gain from its neighbours, per run (process-pool worker)."""
    spec, tile, keys, tile_set = job
    out = {}
    for key in keys:
        rows, cols, vals, better = boundary_improvements(spec, tile, key, tile_set)
        if better.any():
            out[key] = pack_seeds(rows, cols, vals)
    return tile, out


def _map(function, jobs: list, workers: int):
    """Yield ``function(job)`` in order, in a process pool when ``workers`` > 1."""
    if workers <= 1 or len(jobs) <= 1:
        yield from map(function, jobs)
        return
    with ProcessPoolExecutor(min(workers, len(jobs))) as pool:
        yield from pool.map(function, jobs)


def tiles_to_reflood(spec: dict, levels: pd.DataFrame, previous: pd.DataFrame,
                     previous_regions: list | None = None) -> list[str]:
    """Tiles whose water levels differ from an earlier run, plus their neighbours (CHG-1254).

    Levels are compared on a 0.05 degree grid over each tile and its halo: the smooth blend
    and the nearest point's level, for every run. A tile is affected when any differs by more
    than ``reuse_tolerance_m`` (default 0.001 m). When the level regions differ from the
    earlier run's (``previous_regions``), every tile touching a region of either is affected.
    """
    from tools.coastal.national_sources import tile_bounds

    now, old = used_points(levels), used_points(previous)
    if len(now) != len(old) or not np.allclose(now[["lon", "lat"]], old[["lon", "lat"]]):
        raise ValueError("The reused run was made with different water-level points")
    cols = [f"level_egm2008_m__{n}__{b}" for n, b in run_keys(spec)]
    missing = [c for c in cols if c not in old]
    if missing:
        raise ValueError(f"The reused run lacks {missing}")
    change = np.abs(now[cols].to_numpy(float) - old[cols].to_numpy(float)).max(axis=1)
    tol, affected = float(spec.get("reuse_tolerance_m", 0.001)), set()
    for tile in spec["tiles"]:
        w, s, e, n = tile_bounds(tile, spec["halo_deg"])
        lon, lat = np.meshgrid(np.append(np.arange(w, e, 0.05), e), np.append(np.arange(s, n, 0.05), n))
        idx, wt = shepard_weights(lon.ravel(), lat.ravel(), now, spec["local_level_radii_deg"],
                                  spec["local_level_weak_weight"], spec["local_level_k"])
        if max((wt * change[idx]).sum(axis=1).max(), change[idx[:, 0]].max()) > tol:
            affected.add(tile)
    regions, old_regions = spec.get("level_regions") or [], previous_regions or []
    if regions != old_regions:
        for west, south, east, north in (r["box"] for r in regions + old_regions):
            for tile in spec["tiles"]:
                w, s, e, n = tile_bounds(tile, spec["halo_deg"])
                if w < east and e > west and s < north and n > south:
                    affected.add(tile)
    tiles = set(spec["tiles"])
    ring = {nb for tile in affected for nb in neighbours(tile, tiles)}
    return [tile for tile in spec["tiles"] if tile in affected | ring]


def copy_reused(spec: dict, tiles: list[str]) -> None:
    """Copy depth and surface rasters of unchanged tiles from ``reuse_run`` into this run."""
    for key in run_keys(spec):
        name = f"{key[0]}__{key[1]}"
        for kind in ("depth", "surface"):
            target = spec["work_dir"] / kind / name
            target.mkdir(parents=True, exist_ok=True)
            for tile in tiles:
                shutil.copy2(spec["reuse_run"] / kind / name / f"{tile}.tif", target / f"{tile}.tif")


def check_reusable(spec: dict) -> list:
    """Refuse to reuse a run whose flooding settings differ; return its level regions."""
    old = json.loads((spec["reuse_run"] / "run.json").read_text())["spec"]
    differ = [k for k in REUSE_KEYS if str(spec.get(k)) != str(old.get(k))]
    if differ:
        raise ValueError(f"The reused run has different settings: {differ}")
    return ast.literal_eval(old.get("level_regions", "[]"))


def nearest_outside_block(spec: dict, m: dict, blocks, idx: np.ndarray) -> np.ndarray:
    """Nearest block for each core cell outside every block; -1 inside blocks, abroad or too far.

    A cell counts as Indian only if a block is nearer than any other country's land
    (``outside_blocks.foreign_land``) and within ``outside_blocks.max_km`` (default 20 km).
    Distances are measured inside the tile's mosaic (core plus halo).
    """
    import geopandas as gpd
    from rasterio.features import rasterize
    from rasterio.transform import array_bounds
    from rasterio.windows import Window
    from scipy import ndimage

    h, w = m["conduit"].shape
    whole, _ = admin_raster(spec, {**m, "core": Window(0, 0, w, h)}, blocks)
    out = np.full(idx.shape, -1, dtype=np.int32)
    if not (whole >= 0).any():
        return out
    step = (float(m["dy"]), float(np.mean(m["dx"])))
    dist, (rr, cc) = ndimage.distance_transform_edt(whole < 0, sampling=step, return_indices=True)
    land = gpd.read_file(spec["outside_blocks"]["foreign_land"], bbox=array_bounds(h, w, m["transform"]))
    land = land[land["ADM0_A3"] != "IND"]
    allowed = dist <= float(spec["outside_blocks"].get("max_km", 20.0)) * 1000.0
    if len(land):
        foreign = rasterize(((g, 1) for g in land.geometry), out_shape=(h, w), transform=m["transform"],
                            fill=0, dtype="uint8") > 0
        if foreign.any():
            allowed &= dist < ndimage.distance_transform_edt(~foreign, sampling=step)
    core = core_slices(m)
    pick = (idx < 0) & allowed[core]
    out[pick] = whole[rr[core], cc[core]][pick]
    return out


def tabulate_tile(job: tuple) -> tuple[str, np.ndarray, np.ndarray, dict]:
    """Per-block sums of one tile from its saved rasters (process-pool worker).

    Returns ``(tile, block ids, modelled land m2 per id, {run key: sums per id})``.
    """
    import rasterio
    from scipy import ndimage

    spec, levels, tile = job
    m, blocks, seps = load_mosaic(spec, tile), load_blocks(spec), list(spec.get("separate_areas", {}))
    idx, area = admin_raster(spec, m, blocks)
    core, thr = core_slices(m), spec["depth_threshold_m"]
    pop = people_grid(spec, m, area) if spec.get("population") else np.zeros(idx.shape)
    sep = separate_mask(spec, m) if seps else np.zeros(idx.shape, dtype=np.uint8)
    outside = nearest_outside_block(spec, m, blocks, idx) if spec.get("outside_blocks") else None
    ids = np.unique(np.concatenate([idx[idx >= 0]] + ([outside[outside >= 0]] if outside is not None else [])))
    static = dict(idx=idx, area=area, inb=idx >= 0, sep=sep, pop=pop, ids=ids)
    sel = static["inb"] & np.isfinite(m["ground"][core])
    modelled = np.bincount(np.searchsorted(ids, idx[sel]), weights=area[sel], minlength=len(ids))
    if spec.get("report_mask_water"):
        weights = level_weights(m, levels, spec)
        labels, _ = ndimage.label(m["conduit"])
        ground = m["mask_only_ground"][core]
        eligible = np.isfinite(ground) & static["inb"] & (sep == 0)
    sums = {}
    for key in run_keys(spec):
        with rasterio.open(spec["work_dir"] / "depth" / f"{key[0]}__{key[1]}" / f"{tile}.tif") as src:
            depth = src.read(1, masked=True).astype(float).filled(np.nan)
        out = tally(static, depth, thr, seps)
        if outside is not None:
            q = (outside >= 0) & (sep == 0) & (depth >= thr)
            pos = np.searchsorted(ids, outside[q])
            out["outside_area"] = np.bincount(pos, weights=area[q], minlength=len(ids))
            out["outside_people"] = np.bincount(pos, weights=pop[q], minlength=len(ids))
        if spec.get("report_mask_water"):
            with rasterio.open(surface_path(spec, key, tile)) as src:
                wet = src.read(1) >= SURF_MIN_VALID
            wet |= m["ocean"]
            wet[core] |= depth > 0
            local = local_level(weights, levels[f"level_egm2008_m__{key[0]}__{key[1]}"].to_numpy(float))[core]
            q = eligible & bathtub.wet_open_water(labels, wet)[core]
            q[q] = (local - ground)[q] >= thr
            out["mask_water"] = np.bincount(np.searchsorted(ids, idx[q]), weights=area[q], minlength=len(ids))
        sums[key] = out
    print(f"tabulated {tile}", flush=True)
    return tile, ids, modelled, sums


def tabulate(spec: dict, levels: pd.DataFrame, workers: int = 1) -> list[str]:
    """Write blocks.csv and districts.csv from the run's saved depth and surface rasters."""
    blocks, runs, seps = load_blocks(spec), run_keys(spec), list(spec.get("separate_areas", {}))
    modelled = np.zeros(len(blocks))
    totals: dict = {}
    for _, ids, land, sums in _map(tabulate_tile, [(spec, levels, t) for t in spec["tiles"]], workers):
        modelled[ids] += land
        for key, parts in sums.items():
            for name, values in parts.items():
                totals.setdefault((name, key), np.zeros(len(blocks)))[ids] += values
    extra = {}
    if spec.get("population"):
        extra.update({f"flooded_people__{n}__{b}": totals[("people", (n, b))] for n, b in runs})
    for key in seps:
        for n, b in runs:
            extra[f"separate_flooded_km2__{slugify(key)}__{n}__{b}"] = totals[(f"sep_area::{key}", (n, b))] / 1e6
            if spec.get("population"):
                extra[f"separate_flooded_people__{slugify(key)}__{n}__{b}"] = totals[(f"sep_people::{key}", (n, b))]
    for n, b in runs:
        if spec.get("outside_blocks"):
            extra[f"outside_blocks_flooded_km2__{n}__{b}"] = totals[("outside_area", (n, b))] / 1e6
            if spec.get("population"):
                extra[f"outside_blocks_flooded_people__{n}__{b}"] = totals[("outside_people", (n, b))]
        if spec.get("report_mask_water"):
            extra[f"mask_water_below_level_km2__{n}__{b}"] = totals[("mask_water", (n, b))] / 1e6
    return admin_tables(spec, blocks, runs, {k: totals[("flooded", k)] for k in runs},
                        {k: totals[("depth_sum", k)] for k in runs}, modelled, extra)


def check_resumable(spec: dict, levels: pd.DataFrame) -> None:
    """Refuse to resume unless pass 1 is complete and was made with these settings and levels."""
    work = spec["work_dir"]
    if not (work / "started.json").exists():
        raise FileNotFoundError(f"{work} holds no started run to resume")
    if json.loads((work / "started.json").read_text()) != {k: str(v) for k, v in spec.items()}:
        raise ValueError("The started run has different settings")
    old = pd.read_csv(work / "levels.csv")
    cols = [f"level_egm2008_m__{n}__{b}" for n, b in run_keys(spec)]
    if len(old) != len(levels) or not np.allclose(old[cols], levels[cols], atol=1e-9):
        raise ValueError("The started run has different water levels")
    missing = [p for key in run_keys(spec) for t in spec["tiles"]
               for p in (work / "depth" / f"{key[0]}__{key[1]}" / f"{t}.tif", surface_path(spec, key, t))
               if not p.exists()]
    if missing:
        raise FileNotFoundError(f"Pass 1 is not complete: {len(missing)} files missing, e.g. {missing[0]}")


def run(spec: dict, workers: int = 1, resume: bool = False) -> Path:
    """Execute every tile x run; exchange water between tiles until nothing changes; write outputs.

    Pass 1 floods each tile (core plus halo) from the sea in its own mosaic. Later
    passes (CHG-0813d) re-run a tile only for the runs where a neighbour's core
    surface is higher than this tile's surface on shared cells, seeding those cells
    with the neighbour's level. Surfaces only rise, so the passes converge on the
    result a single run over all tiles would give. Within a pass every tile is checked
    first and flooded afterwards, so tiles can run in parallel (CHG-1254). With
    ``reuse_run``, tiles whose levels did not change are copied instead of flooded. ``resume``
    continues a stopped run after its first pass: surfaces only rise and a tile's surface is
    written after its depth, so checking every tile again reaches the same result (CHG-1267).
    """
    work = spec["work_dir"]
    if (work / "run.json").exists():
        raise FileExistsError(f"{work} already holds a finished run")
    work.mkdir(parents=True, exist_ok=True)
    all_levels = point_levels(spec)
    if resume:
        check_resumable(spec, all_levels)
    else:
        all_levels.to_csv(work / "levels.csv", index=False)
        pipeline.save_json(work / "started.json", {k: str(v) for k, v in spec.items()})
    levels = used_points(all_levels)  # excluded points (CHG-0959) stay listed but set no level
    runs, tiles = run_keys(spec), list(spec["tiles"])
    tile_set, max_passes = set(tiles), int(spec.get("exchange_max_passes", 30))
    timings, tile_info, passes = [], {}, []

    def flood(jobs: list, label: str) -> None:
        for tile, info, times in _map(flood_tile, jobs, workers):
            tile_info.setdefault(tile, info)
            timings.extend(times)
            print(f"{label} {tile}: {len(times)} runs, {sum(x['seconds'] for x in times):.0f}s", flush=True)

    todo = tiles
    if spec.get("reuse_run") and not resume:
        regions = check_reusable(spec)
        todo = tiles_to_reflood(spec, all_levels, pd.read_csv(spec["reuse_run"] / "levels.csv"), regions)
        copy_reused(spec, [t for t in tiles if t not in todo])
        print(f"re-flooding {len(todo)} of {len(tiles)} tiles: {' '.join(todo)}", flush=True)
    t0 = time.monotonic()
    if not resume:
        flood([(spec, levels, t, dict.fromkeys(runs), 1) for t in todo], "pass 1")
    passes.append({"pass": 1, "resumed": resume, "tiles": len(todo), "tile_runs": len(todo) * len(runs),
                   "seconds": round(time.monotonic() - t0, 1)})

    # Later passes: pass water across tile edges until nothing changes. Copied tiles next to
    # a re-flooded one start as "changed" so that they hand their water over too.
    start = set(todo) | {nb for t in todo for nb in neighbours(t, tile_set)}
    changed = {key: set(start) for key in runs}
    for number in range(2, max_passes + 2):
        t0 = time.monotonic()
        checks = []
        for tile in tiles:
            near = neighbours(tile, tile_set)
            keys = [key for key in runs if any(nb in changed[key] for nb in near)]
            if keys:
                checks.append((spec, tile, keys, tile_set))
        gains = {tile: gain for tile, gain in _map(_improvements, checks, workers) if gain}
        if gains and number == max_passes + 1:
            raise RuntimeError(f"Cross-tile exchange did not converge in {max_passes} passes "
                               f"({sorted(gains)} still changing)")
        flood([(spec, levels, tile, gain, number) for tile, gain in gains.items()], f"pass {number}")
        changed = {key: {tile for tile, gain in gains.items() if key in gain} for key in runs}
        passes.append({"pass": number, "tiles": len(gains), "tile_runs": sum(len(g) for g in gains.values()),
                       "seconds": round(time.monotonic() - t0, 1)})
        print(f"pass {number}: {len(gains)} tiles updated in {time.monotonic() - t0:.0f}s", flush=True)
        if not gains:
            break

    tables = tabulate(spec, levels, workers)
    pipeline.save_json(work / "run.json", {
        "change_id": str(spec.get("change_id", "")), "spec": {k: str(v) for k, v in spec.items()},
        "reflooded_tiles": todo, "tiles": tile_info, "timings": timings, "passes": passes,
        "total_flood_seconds": round(sum(t["seconds"] for t in timings), 1),
        "outputs": {p: pipeline.digest(work / p) for p in ("levels.csv", *tables)},
    })
    return work


def slugify(name: str) -> str:
    """Column-safe lower-case slug of a separate-area name."""
    return "".join(ch if ch.isalnum() else "_" for ch in name.lower()).strip("_")


def admin_tables(spec, blocks, runs, flooded, depth_sum, modelled, extra: dict | None = None) -> list[str]:
    """Write block and district tables (requested states only) with the co-exposure flag.

    Main ``flooded_*`` columns exclude any separate areas; ``extra`` holds per-block
    columns (people, separate-area areas) that are summed to districts as they are.
    """
    main = [r for r in runs if r[1] != COMPARISON]
    base = blocks[["state_name", "district_name", "block_name", "block_key", "block_lgd_code",
                   "dist_lgd_code", "block_area_m2"]].copy()
    base["modelled_land_km2"] = modelled / 1e6
    cols = {}
    for name, bound in runs:
        a = flooded[(name, bound)]
        cols[f"flooded_km2__{name}__{bound}"] = a / 1e6
        cols[f"flooded_share__{name}__{bound}"] = a / base.block_area_m2.to_numpy()
        with np.errstate(invalid="ignore", divide="ignore"):
            cols[f"mean_depth_m__{name}__{bound}"] = np.where(a > 0, depth_sum[(name, bound)] / a, np.nan)
    base = pd.concat([base, pd.DataFrame(cols, index=base.index)], axis=1)
    ref = base[f"flooded_km2__{REFERENCE[0]}__{REFERENCE[1]}"]
    beyond = {f"flooded_beyond_yearly_km2__{n}__{b}": (base[f"flooded_km2__{n}__{b}"] - ref).clip(lower=0)
              for n, b in main[1:]}
    base = pd.concat([base, pd.DataFrame(extra or {}, index=base.index), pd.DataFrame(beyond)], axis=1)
    base = base[base.state_name.isin(spec["states"])].copy()
    # Riverine co-exposure (JRC RP100 extent = share of block area flooded by rivers).
    riv = pd.concat([pd.read_parquet(spec["riverine_extent_dir"] / f"state={s}.parquet") for s in spec["states"]])
    col = [c for c in riv.columns if c.startswith("jrc_flood_extent_rp100__")][0]
    riv["k"] = riv.state.str.lower() + "|" + riv.district.str.lower() + "|" + riv.block.str.lower()
    base["k"] = base.state_name.str.lower() + "|" + base.district_name.str.lower() + "|" + base.block_name.str.lower()
    base = base.merge(riv[["k", col]].rename(columns={col: "riverine_rp100_extent_share"}), on="k", how="left")
    thr = spec["coexposure_min_share"]
    co = {}
    # The river extent is a 100-year flood, so only 100-year coastal runs are compared with it.
    same_rp = {sc["name"] for sc in level_runs(spec) if sc["return_period"] == DEFAULT_RETURN_PERIOD}
    for name, bound in main[1:]:
        if name not in same_rp:
            continue
        coastal = base[f"flooded_share__{name}__{bound}"] >= thr
        river = base.riverine_rp100_extent_share >= thr
        co[f"coexposed__{name}__{bound}"] = np.where(base.riverine_rp100_extent_share.isna(), np.nan,
                                                     (coastal & river).astype(float))
    base = pd.concat([base, pd.DataFrame(co, index=base.index)], axis=1)
    base = base.drop(columns="k")
    base.to_csv(spec["work_dir"] / "blocks.csv", index=False)
    area_cols = [c for c in base.columns if c.startswith(("flooded_km2__", "flooded_beyond_yearly_km2__"))]
    area_cols += list(extra or {}) + ["modelled_land_km2", "block_area_m2"]
    dist = base.groupby(["state_name", "district_name", "dist_lgd_code"], as_index=False)[area_cols].sum()
    dist = pd.concat([dist, pd.DataFrame({f"flooded_share__{n}__{b}": dist[f"flooded_km2__{n}__{b}"] * 1e6 / dist.block_area_m2
                                          for n, b in runs})], axis=1)
    dist.rename(columns={"block_area_m2": "district_area_m2"}).to_csv(spec["work_dir"] / "districts.csv", index=False)
    unmatched = int(base.riverine_rp100_extent_share.isna().sum())
    print(f"blocks: {len(base)} ({unmatched} without a riverine match)", flush=True)
    return ["blocks.csv", "districts.csv"]


def main() -> None:
    """CLI entry point."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--dry-run", action="store_true", help="Compute and print point levels; run no flooding")
    parser.add_argument("--workers", type=int, default=1, help="tiles processed at once (about 3 GB of memory each)")
    parser.add_argument("--resume", action="store_true", help="continue a stopped run whose first pass finished")
    args = parser.parse_args()
    spec = read_spec(args.spec)
    if args.dry_run:
        lv = point_levels(spec)
        cols = ["coast_rp_index", "proxy_site", "proxy_distance_km", "state", "lat", "lon", "rp100_m", "uplift_m", "tide_correction_m", "upper_tide_correction_m",
                "msl_above_geoid_m",
                "msl_offset_sea_cells", "msl_above_geoid_raw_m", "msl_offset_replaced", "slr_district",
                "slr_m__ssp585_2050"]
        print(lv[[c for c in cols if c in lv.columns]].to_string())
        if lv.excluded.any():
            print("EXCLUDED (set no level):\n" + lv.loc[lv.excluded, ["coast_rp_index", "lat", "lon", "exclude_reason"]].to_string())
        print(f"{len(spec['tiles'])} tiles x {len(run_keys(spec))} runs: {[f'{n}__{b}' for n, b in run_keys(spec)]}")
        return
    print(json.dumps({"work_dir": str(run(spec, max(1, args.workers), args.resume))}))


if __name__ == "__main__":
    main()
