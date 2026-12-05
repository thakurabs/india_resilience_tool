"""Satellite-water test of full national runs: v6 vs terrain sensitivity (CHG-0961), yearly high water.
Same scoring as gsw_test.py (GSW occurrence 5-95 % = tidally wet; 0 = never wet; India land; Rann excluded)."""
import os, sys
sys.path.insert(0, os.getcwd())
from pathlib import Path
import numpy as np, pandas as pd, geopandas as gpd, rasterio
from rasterio.warp import reproject, Resampling
from tools.coastal import national_run as nr

spec = nr.read_spec(Path("examples/coastal/national_india.yml"))
blocks = gpd.read_file(spec["admin_dir"] / "blocks_4326.geojson")
reg = nr.region_bounds(spec); blocks = blocks.cx[reg[0]:reg[2], reg[1]:reg[3]].reset_index(drop=True)
GSW = r"D:/projects/irt_data/surface_water/gsw_occurrence_india.vrt"
RUNS = {"v6": "scratch/coastal/national_india_20261123_v6", "terrain": "scratch/coastal/national_india_20261124_v6_terrain"}
TILES = {"Kutch": ["N22E068", "N22E069", "N22E070", "N23E068", "N23E069", "N23E070"], "Gulf of Khambhat": ["N21E072", "N22E072"],
         "Mumbai": ["N19E072"], "Odisha": ["N20E086", "N19E085"], "Andhra (Godavari-Krishna)": ["N16E081", "N16E082"],
         "West Bengal": ["N21E088"], "Tamil Nadu (Cauvery)": ["N10E079", "N11E079"], "Kerala": ["N09E076", "N10E076"],
         "Goa-Karnataka": ["N15E073", "N14E074"], "Andamans": ["N11E092", "N12E092"]}
rows = []
for region, tiles in TILES.items():
    for tile in tiles:
        if not Path(f"{RUNS['v6']}/depth/yearly_high_water__rp1/{tile}.tif").exists():
            continue
        m = nr.load_mosaic(spec, tile)
        idx_b, area = nr.admin_raster(spec, m, blocks); sep = nr.separate_mask(spec, m)
        cr = m["core"]; t_core = m["transform"] * m["transform"].translation(int(cr.col_off), int(cr.row_off))
        occ = np.full(area.shape, np.nan, "float32")
        with rasterio.open(GSW) as g:
            reproject(rasterio.band(g, 1), occ, dst_transform=t_core, dst_crs=m["crs"], dst_nodata=np.nan, resampling=Resampling.nearest)
        occ = np.nan_to_num(occ)
        for name, wd in RUNS.items():
            with rasterio.open(f"{wd}/depth/yearly_high_water__rp1/{tile}.tif") as s:
                d = s.read(1); land_d = d != s.nodata
            land = land_d & (idx_b >= 0) & (sep == 0)
            wet = land & (d >= 0.10); tidal = land & (occ >= 5) & (occ < 95); never = land & (occ == 0)
            a = area / 1e6
            rows.append(dict(region=region, tile=tile, run=name, model_km2=a[wet].sum(), obs_tidal_km2=a[tidal].sum(),
                             hit=a[wet & tidal].sum(), miss=a[tidal & ~wet].sum(), false=a[wet & never].sum()))
        print(tile, flush=True)
df = pd.DataFrame(rows); df.to_csv("scratch/coastal/dem_test/gsw_test_runs.csv", index=False)
g = df.groupby(["region", "run"])[["model_km2", "obs_tidal_km2", "hit", "miss", "false"]].sum()
g["hit_rate_%"] = 100 * g.hit / g.obs_tidal_km2; g["false_share_%"] = 100 * g["false"] / g.model_km2
g["CSI"] = g.hit / (g.hit + g.miss + g["false"])
pd.set_option("display.width", 200); print(g.round(2).to_string())
