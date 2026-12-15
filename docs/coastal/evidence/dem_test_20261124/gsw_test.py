"""Observational test of yearly-high-water extent: our offsets vs DTU-UH22, against JRC Global Surface Water.

Per tile (single-tile local_level_flood, Shepard levels, Hooghly excluded), yearly high water (COAST-RP RP1).
Observed 'tidally wet' land = GSW occurrence 5-95 % (seen wet regularly, not permanent water); 'never wet' =
occurrence 0. Scored on India land in the tile core, Rann of Kutch polygons excluded (monsoon, not tide).
hit = model wet & obs tidal; miss = obs tidal & model dry; false = model wet & never wet. CSI = hit/(hit+miss+false).
Read-only; scratch.
"""
import os, sys
sys.path.insert(0, os.getcwd())
from pathlib import Path
import numpy as np, pandas as pd, geopandas as gpd, rasterio
from rasterio.warp import reproject, Resampling
from tools.coastal import bathtub, national_run as nr

spec = nr.read_spec(Path("examples/coastal/national_india.yml"))
lv = nr.used_points(nr.flag_excluded_points(pd.read_csv("scratch/coastal/national_india_20261122_v5/levels.csv"), spec["exclude_points"]))
uh = pd.read_csv("scratch/coastal/dem_test/offset_impact/point_offsets.csv")
assert len(uh) == len(lv) and np.allclose(uh.lon, lv.lon)
D = uh.delta.to_numpy(float)
pp = lv["level_egm2008_m__yearly_high_water__rp1"].to_numpy(float)
blocks = gpd.read_file(spec["admin_dir"] / "blocks_4326.geojson")
reg = nr.region_bounds(spec); blocks = blocks.cx[reg[0]:reg[2], reg[1]:reg[3]].reset_index(drop=True)
GSW = r"D:/projects/irt_data/surface_water/gsw_occurrence_india.vrt"
TILES = {"Kutch": ["N22E068", "N22E069", "N22E070", "N23E068", "N23E069", "N23E070"], "Gulf of Khambhat": ["N21E072", "N22E072"],
         "Mumbai": ["N19E072"], "Odisha": ["N20E086"], "Andhra (Godavari-Krishna)": ["N16E081", "N16E082"], "West Bengal": ["N21E088"],
         "Tamil Nadu (Cauvery)": ["N10E079"], "Kerala": ["N09E076"]}
rows = []
for region, tiles in TILES.items():
    for tile in tiles:
        m = nr.load_mosaic(spec, tile)
        cw = nr.coarse_level_weights(m, lv, spec)
        near = nr.nearest_point_index(m, lv)
        idx_b, area = nr.admin_raster(spec, m, blocks)
        sep = nr.separate_mask(spec, m)
        cr = m["core"]; rs = slice(int(cr.row_off), int(cr.row_off + cr.height)); cs = slice(int(cr.col_off), int(cr.col_off + cr.width))
        t_core = m["transform"] * m["transform"].translation(int(cr.col_off), int(cr.row_off))
        occ = np.full(area.shape, np.nan, "float32")
        with rasterio.open(GSW) as g:
            reproject(rasterio.band(g, 1), occ, dst_transform=t_core, dst_crs=m["crs"], dst_nodata=np.nan, resampling=Resampling.nearest)
        land = np.isfinite(m["ground"][rs, cs]) & (idx_b >= 0) & (sep == 0)
        occ = np.nan_to_num(occ, nan=0.0)
        tidal = land & (occ >= 5) & (occ < 95); never = land & (occ == 0)
        for src, pts in (("ours", pp), ("uh22", pp + D)):
            seed = np.where(near >= 0, pts[np.clip(near, 0, None)], np.nan)
            L = nr.smooth_local_level(cw, pts)
            wet = (bathtub.land_depth(bathtub.local_level_flood(m["ground"], L, m["conduit"], seed), m["ground"], m["conduit"])[rs, cs] >= 0.10) & land
            a = area / 1e6
            rows.append(dict(region=region, tile=tile, src=src, model_km2=a[wet].sum(), obs_tidal_km2=a[tidal].sum(),
                             hit=a[wet & tidal].sum(), miss=a[tidal & ~wet].sum(), false=a[wet & never].sum()))
        print(tile, flush=True)
df = pd.DataFrame(rows); df.to_csv("scratch/coastal/dem_test/offset_impact/gsw_test.csv", index=False)
g = df.groupby(["region", "src"])[["model_km2", "obs_tidal_km2", "hit", "miss", "false"]].sum()
g["hit_rate_%"] = 100 * g.hit / g.obs_tidal_km2
g["false_share_%"] = 100 * g["false"] / g.model_km2
g["CSI"] = g.hit / (g.hit + g.miss + g["false"])
pd.set_option("display.width", 200); print(g.round(2).to_string())
