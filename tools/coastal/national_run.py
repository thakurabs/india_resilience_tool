"""National static coastal inundation run (CHG-0812): levels, flooding, admin tables.

For each COAST-RP point near the requested tiles the design water level, in the
terrain's EGM2008 reference, is

    level = RP100 (+ INCOIS uplift for the upper estimate)
            + (DTU21 mean sea surface - EGM2008 geoid) + epoch offset
            + AR6 relative sea-level rise for the scenario (0 for the baseline)

Each ocean cell takes the level of its nearest COAST-RP point. Where COAST-RP has
no nearby point (Lakshadweep, CHG-0813), the spec's ``proxy_points`` place flagged
copies of a named COAST-RP point on each island, so the vertical offset, sea-level
rise and island uplift are taken at the islands themselves. Flooding uses
``tools.coastal.bathtub.attenuated_flood`` at the calibrated drop rate on
DeltaDTM terrain, with open water = DeltaDTM water classes plus the GEDTM30 water
mask. Tiles are run with a halo from neighbouring tiles so water can cross tile
edges; only each tile's core is written and counted.

Outputs in ``work_dir`` (git-ignored scratch):
    levels.csv                          per COAST-RP point, every scenario and bound
    depth/{scenario}__{bound}/{tile}.tif   max depth on land, m (0 dry, NoData water/unknown)
    blocks.csv, districts.csv           flooded area/share per admin unit, area already
                                        wet at yearly high water (COAST-RP RP1) and the
                                        area beyond it, plus the riverine co-exposure
                                        flag (blocks)
    run.json                            inputs, hashes, settings and timings

Optional spec blocks (CHG-0813c):
    mdt_outlier       replace MSL-offset outliers by the median of neighbouring points
    separate_areas    polygons (e.g. the Rann of Kutch salt flats) whose flooding is
                      reported in separate columns and left out of the main areas
    population        WorldPop raster; adds people on flooded land per run
    comparison_runs   extra runs (e.g. annual flood + SLR, with or without the inland
                      drop) for comparison with published screening studies

Usage:
    python -m tools.coastal.national_run --spec examples/coastal/national_odisha.yml [--dry-run]
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from tools.coastal import bathtub, pipeline

PERIOD_YEAR = {"2020-2040": 2030, "2040-2060": 2050, "2060-2080": 2070}
BOUNDS = ("lower", "upper")
COMPARISON = "comparison"
REFERENCE = ("yearly_high_water", "rp1")
NODATA = -9999.0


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
    if not spec["tiles"] or spec["rate_m_per_km"] < 0 or spec["halo_deg"] <= 0:
        raise ValueError("Need tiles, a non-negative rate and a positive halo")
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
    pts["uplift_m"] = bathtub.upper_uplift(pts.to_dict("records"), gauges)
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
    pts[f"level_msl_m__{REFERENCE[0]}__{REFERENCE[1]}"] = pts["1"].astype(float)
    pts[f"level_egm2008_m__{REFERENCE[0]}__{REFERENCE[1]}"] = pts["1"].astype(float) + pts.msl_above_geoid_m
    for sc in scenarios(spec):
        if sc["ssp"] is None:
            slr_m = np.zeros(len(pts))
        else:
            col = f"relative_sea_level_change_mm__{sc['ssp']}__{sc['period']}__median"
            slr_m = pts[col].to_numpy(float) / 1000.0
            if not np.isfinite(slr_m).all():
                raise ValueError(f"Missing sea-level rise for {sc['name']} at some points")
        pts[f"slr_m__{sc['name']}"] = slr_m
        for bound in BOUNDS:
            above_msl = pts.rp100_m + (pts.uplift_m if bound == "upper" else 0.0) + slr_m
            pts[f"level_msl_m__{sc['name']}__{bound}"] = above_msl
            pts[f"level_egm2008_m__{sc['name']}__{bound}"] = above_msl + pts.msl_above_geoid_m
    for cr in spec.get("comparison_runs", []):
        slr_m = np.zeros(len(pts))
        if cr.get("ssp"):
            slr_m = pts[f"relative_sea_level_change_mm__{cr['ssp']}__{cr['period']}__median"].to_numpy(float) / 1000.0
            if not np.isfinite(slr_m).all():
                raise ValueError(f"Missing sea-level rise for comparison run {cr['name']}")
        above_msl = pts[str(cr["return_period"])].astype(float) + slr_m
        pts[f"level_msl_m__{cr['name']}__{COMPARISON}"] = above_msl
        pts[f"level_egm2008_m__{cr['name']}__{COMPARISON}"] = above_msl + pts.msl_above_geoid_m
    return pts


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
    """People per tile-core cell from the population raster, spread evenly within source cells."""
    import rasterio
    from rasterio.warp import Resampling, reproject
    from rasterio.windows import from_bounds

    c = m["core"]
    t = m["transform"] * m["transform"].translation(int(c.col_off), int(c.row_off))
    h, w = int(c.height), int(c.width)
    west, north = t.c, t.f
    east, south = west + w * t.a, north + h * t.e
    density = np.zeros((h, w), dtype=float)
    with rasterio.open(spec["population"]) as src:
        win = from_bounds(west - 0.02, south - 0.02, east + 0.02, north + 0.02, src.transform).round_offsets().round_lengths()
        pop = src.read(1, window=win, masked=True, boundless=True, fill_value=0).astype(float).filled(0.0)
        st = src.window_transform(win)
        lat = st.f + (np.arange(pop.shape[0]) + 0.5) * st.e
        cell = (abs(st.a) * 111_320.0 * np.cos(np.radians(lat)))[:, None] * (abs(st.e) * 110_574.0)
        reproject(np.clip(pop, 0, None) / cell, density, src_transform=st, src_crs=src.crs, dst_transform=t,
                  dst_crs=m["crs"], resampling=Resampling.average)
    return density * area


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
    ground[conduit] = np.nan
    lat = transform.f + (np.arange(height) + 0.5) * transform.e
    dy = res * 110_574.0
    dx = res * 111_320.0 * np.cos(np.radians(lat))
    tb = tile_bounds(tile)
    core = from_bounds(*tb, transform).round_offsets().round_lengths()
    return dict(ground=ground, ocean=ocean, conduit=conduit, transform=transform, crs=crs,
                dx=dx, dy=dy, lat=lat, core=core, covered=covered,
                gedtm_only_water=int(((gm == 2) & covered & ~np.isin(classes, (1, 2, 3))).sum()))


def nearest_point_index(m: dict, pts: pd.DataFrame) -> np.ndarray:
    """Index of the nearest COAST-RP point for every ocean cell (-1 elsewhere)."""
    from scipy.spatial import cKDTree

    rows, cols = np.nonzero(m["ocean"])
    lon = m["transform"].c + (cols + 0.5) * m["transform"].a
    lat = m["lat"][rows]
    k = np.cos(np.radians(np.nanmean(pts.lat)))
    tree = cKDTree(np.column_stack([pts.lon.to_numpy() * k, pts.lat.to_numpy()]))
    _, idx = tree.query(np.column_stack([lon * k, lat]))
    out = np.full(m["ocean"].shape, -1, dtype=np.int32)
    out[rows, cols] = idx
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


def run(spec: dict) -> Path:
    """Execute every tile x scenario x bound; write rasters, tables and a receipt."""
    import geopandas as gpd

    work = spec["work_dir"]
    work.mkdir(parents=True, exist_ok=True)
    levels = point_levels(spec)
    levels.to_csv(work / "levels.csv", index=False)
    blocks = gpd.read_file(spec["admin_dir"] / "blocks_4326.geojson")
    region = region_bounds(spec)
    blocks = blocks.cx[region[0]:region[2], region[1]:region[3]].reset_index(drop=True)
    blocks["block_area_m2"] = blocks.to_crs("EPSG:7755").area
    runs = [REFERENCE] + [(sc["name"], b) for sc in scenarios(spec) for b in BOUNDS]
    runs += [(cr["name"], COMPARISON) for cr in spec.get("comparison_runs", [])]
    rates = {(cr["name"], COMPARISON): float(cr["rate_m_per_km"]) for cr in spec.get("comparison_runs", [])}
    flooded = {r: np.zeros(len(blocks)) for r in runs}
    depth_sum = {r: np.zeros(len(blocks)) for r in runs}
    people = {r: np.zeros(len(blocks)) for r in runs}
    seps = list(spec.get("separate_areas", {}))
    sep_area = {(k, r): np.zeros(len(blocks)) for k in seps for r in runs}
    sep_people = {(k, r): np.zeros(len(blocks)) for k in seps for r in runs}
    modelled = np.zeros(len(blocks))
    timings, tile_info = [], {}
    thr = spec["depth_threshold_m"]
    for tile in spec["tiles"]:
        t0 = time.monotonic()
        m = load_mosaic(spec, tile)
        nearest = nearest_point_index(m, levels)
        idx, area = admin_raster(spec, m, blocks)
        c = m["core"]
        rs, cs = slice(int(c.row_off), int(c.row_off + c.height)), slice(int(c.col_off), int(c.col_off + c.width))
        land_core = np.isfinite(m["ground"][rs, cs])
        inb = idx >= 0
        sep = separate_mask(spec, m) if seps else np.zeros(idx.shape, dtype=np.uint8)
        pop = people_grid(spec, m, area) if spec.get("population") else np.zeros(idx.shape)
        modelled += np.bincount(idx[inb & land_core], weights=area[inb & land_core], minlength=len(blocks))
        tile_info[tile] = dict(mosaic_shape=list(m["ground"].shape), ocean_cells=int(m["ocean"].sum()),
                               conduit_cells=int(m["conduit"].sum()), gedtm_only_water_cells=m["gedtm_only_water"],
                               load_seconds=round(time.monotonic() - t0, 1))
        for name, bound in runs:
            t1 = time.monotonic()
            per_point = levels[f"level_egm2008_m__{name}__{bound}"].to_numpy(float)
            seed = np.where(nearest >= 0, per_point[np.clip(nearest, 0, None)], np.nan)
            rate = rates.get((name, bound), spec["rate_m_per_km"])
            surface = bathtub.attenuated_flood(m["ground"], seed, m["conduit"], m["dx"], m["dy"], rate)
            depth = bathtub.land_depth(surface, m["ground"], m["conduit"])[rs, cs]
            write_depth(work / "depth" / f"{name}__{bound}" / f"{tile}.tif", depth, m,
                        dict(change_id="CHG-0812", scenario=name, bound=bound,
                             rate_m_per_km=str(rate),
                             method="connected attenuated bathtub; DeltaDTM + GEDTM30 water union",
                             vertical_reference="EGM2008 (DeltaDTM)",
                             quality="screening level; calibrated to SFINCS at Paradip only; not observationally validated"))
            for k, key in enumerate(seps, start=1):
                w = inb & (depth >= thr) & (sep == k)
                sep_area[(key, (name, bound))] += np.bincount(idx[w], weights=area[w], minlength=len(blocks))
                sep_people[(key, (name, bound))] += np.bincount(idx[w], weights=pop[w], minlength=len(blocks))
            wet = inb & (depth >= thr) & (sep == 0)
            flooded[(name, bound)] += np.bincount(idx[wet], weights=area[wet], minlength=len(blocks))
            depth_sum[(name, bound)] += np.bincount(idx[wet], weights=(area * depth)[wet], minlength=len(blocks))
            people[(name, bound)] += np.bincount(idx[wet], weights=pop[wet], minlength=len(blocks))
            timings.append(dict(tile=tile, scenario=name, bound=bound, seconds=round(time.monotonic() - t1, 1)))
        print(f"{tile}: {tile_info[tile]} total {time.monotonic() - t0:.0f}s", flush=True)
    extra = {}
    if spec.get("population"):
        extra.update({f"flooded_people__{n}__{b}": people[(n, b)] for n, b in runs})
    for key in seps:
        slug = slugify(key)
        for n, b in runs:
            extra[f"separate_flooded_km2__{slug}__{n}__{b}"] = sep_area[(key, (n, b))] / 1e6
            if spec.get("population"):
                extra[f"separate_flooded_people__{slug}__{n}__{b}"] = sep_people[(key, (n, b))]
    tables = admin_tables(spec, blocks, runs, flooded, depth_sum, modelled, extra)
    pipeline.save_json(work / "run.json", {
        "change_id": "CHG-0812", "spec": {k: str(v) for k, v in spec.items()},
        "tiles": tile_info, "timings": timings,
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
    for name, bound in main[1:]:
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
    args = parser.parse_args()
    spec = read_spec(args.spec)
    if args.dry_run:
        lv = point_levels(spec)
        cols = ["coast_rp_index", "proxy_site", "proxy_distance_km", "state", "lat", "lon", "rp100_m", "uplift_m", "msl_above_geoid_m",
                "msl_offset_sea_cells", "msl_above_geoid_raw_m", "msl_offset_replaced", "slr_district",
                "slr_m__ssp585_2050"]
        print(lv[[c for c in cols if c in lv.columns]].to_string())
        print(f"{len(spec['tiles'])} tiles x {len(scenarios(spec))} scenarios x 2 bounds")
        return
    print(json.dumps({"work_dir": str(run(spec))}))


if __name__ == "__main__":
    main()
