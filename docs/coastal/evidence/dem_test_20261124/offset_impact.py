"""CHG-0962 impact check: our MSL offsets vs DTU-UH22 MDT, everywhere. Read-only; scratch. Resumable.

Per tile (all 96):
 (a) ICESat-2-implied offset on bare ground: DeltaDTM(EGM2008) - GLL_DTM v2 (above MSL), 0.01-deg cells,
     >=90 % land, GLL >=3 samples and <10 m, |Copernicus DSM - DeltaDTM| < 0.3 m; with both offset fields
     (CHG-0957 Shepard blend, Hooghly points excluded) at each cell.
 (b) flood impact: local_level_flood (tile-local, mosaic halo, no cross-tile exchange) with our offsets and
     with DTU-UH22 offsets (all levels shifted by delta = DTU-UH22 - ours per point), runs: yearly high water,
     today lower/upper, 2050 SSP5-8.5 lower; India land only (blocks raster), area and people by state.
"""
import os, sys, time
sys.path.insert(0, os.getcwd())
from pathlib import Path
import numpy as np, pandas as pd, geopandas as gpd, rasterio
from rasterio.windows import from_bounds
from rasterio.warp import reproject, Resampling
from scipy.spatial import cKDTree
from tools.coastal import bathtub, national_run as nr

OUT = Path("scratch/coastal/dem_test/offset_impact"); OUT.mkdir(parents=True, exist_ok=True)
GLL = Path("scratch/coastal/dem_test/downloads/gll_dtm/x/TIF_IN/GLL_DTM_v2")
COP = "/vsicurl/https://copernicus-dem-30m.s3.amazonaws.com/Copernicus_DSM_COG_10_{ns}{lat:02d}_00_E{lon:03d}_00_DEM/Copernicus_DSM_COG_10_{ns}{lat:02d}_00_E{lon:03d}_00_DEM.tif"
os.environ.setdefault("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")
spec = nr.read_spec(Path("examples/coastal/national_india.yml"))
lv = nr.used_points(nr.flag_excluded_points(pd.read_csv("scratch/coastal/national_india_20261122_v5/levels.csv"),
                                            spec["exclude_points"]))

# DTU-UH22 offset per point: median of sea values 10-30 km away (nearest sea value if none), as for ours
def read_grd(p):
    with open(p) as f:
        hdr = np.array(f.readline().split(), float); v = np.array(f.read().split(), float)
    la0, la1, lo0, lo1, dla, dlo = hdr
    nla, nlo = int(round((la1 - la0) / dla)) + 1, int(round((lo1 - lo0) / dlo)) + 1
    g = v.reshape(nla, nlo); g[(g > 900) | (g < -900)] = np.nan
    return la1 - np.arange(nla) * dla, lo0 + np.arange(nlo) * dlo, g
la, lo, g = read_grd("scratch/coastal/dem_test/downloads/dtu22/dtuuh22mdt.grd")
LA, LO = np.meshgrid(la, lo, indexing="ij")
sea = np.isfinite(g) & (LA > -5) & (LA < 30) & (LO > 60) & (LO < 100)
kx = np.cos(np.radians(20)); sx, sy, sv = LO[sea] * kx, LA[sea], g[sea]
tree = cKDTree(np.c_[sx, sy])
uh = []
for x, y in zip(lv.lon, lv.lat):
    idx = np.array(tree.query_ball_point([x * kx, y], r=30 / 111.0), int)
    dd = np.hypot(sx[idx] - x * kx, sy[idx] - y) * 111.0 if len(idx) else np.array([])
    sel = idx[dd >= 10] if len(idx) else idx
    uh.append(np.median(sv[sel]) if len(sel) else sv[tree.query([x * kx, y])[1]])
lv["offset_uh22"] = uh
lv["delta"] = lv.offset_uh22 - lv.msl_above_geoid_m
lv[["coast_rp_index", "proxy_site", "state", "lon", "lat", "msl_above_geoid_m", "offset_uh22", "delta",
    "msl_offset_replaced"]].to_csv(OUT / "point_offsets.csv", index=False)
RUNS = {"yearly": "yearly_high_water__rp1", "today_lower": "baseline__lower", "today_upper": "baseline__upper",
        "ssp585_2050_lower": "ssp585_2050__lower"}
P = {k: lv[f"level_egm2008_m__{v}"].to_numpy(float) for k, v in RUNS.items()}
D = lv.delta.to_numpy(float)
blocks = gpd.read_file(spec["admin_dir"] / "blocks_4326.geojson")
reg = nr.region_bounds(spec)
blocks = blocks.cx[reg[0]:reg[2], reg[1]:reg[3]].reset_index(drop=True)
state_col = next(c for c in ("state_name", "STATE", "state") if c in blocks.columns)
done = set(pd.read_csv(OUT / "flood.csv").tile) if (OUT / "flood.csv").exists() else set()
for tile in spec["tiles"]:
    if tile in done:
        continue
    t0 = time.monotonic()
    lat0, lon0 = int(tile[1:3]), int(tile[4:7])
    m = nr.load_mosaic(spec, tile)
    cw = nr.coarse_level_weights(m, lv, spec)
    near = nr.nearest_point_index(m, lv)
    idx_b, area = nr.admin_raster(spec, m, blocks)
    pop = nr.people_grid(spec, m, area)
    india = idx_b >= 0
    st = np.where(india, blocks[state_col].to_numpy()[np.clip(idx_b, 0, None)], "")
    cr = m["core"]; rs = slice(int(cr.row_off), int(cr.row_off + cr.height)); cs = slice(int(cr.col_off), int(cr.col_off + cr.width))
    rows = []
    off_ours = nr.smooth_local_level(cw, lv.msl_above_geoid_m.to_numpy(float))
    off_uh = nr.smooth_local_level(cw, lv.offset_uh22.to_numpy(float))
    for run, pp in P.items():
        for src, pts in (("ours", pp), ("uh22", pp + D)):
            seed = np.where(near >= 0, pts[np.clip(near, 0, None)], np.nan)
            L = nr.smooth_local_level(cw, pts)
            wet = (bathtub.land_depth(bathtub.local_level_flood(m["ground"], L, m["conduit"], seed), m["ground"], m["conduit"])[rs, cs] >= 0.10) & india
            for s_ in np.unique(st[wet]):
                k = wet & (st == s_)
                rows.append(dict(tile=tile, run=run, src=src, state=s_, km2=float(area[k].sum() / 1e6), people=float(pop[k].sum())))
    pd.DataFrame(rows).to_csv(OUT / "flood.csv", mode="a", header=not (OUT / "flood.csv").exists(), index=False)
    # (a) implied offset on bare 1 km cells
    try:
        g_ = rasterio.open(GLL / "GLL_DTM_v2_220608.tif"); c_ = rasterio.open(GLL / "GLL_DTM_v2_220608_counts.tif")
        w_ = from_bounds(lon0, lat0, lon0 + 1, lat0 + 1, g_.transform).round_offsets().round_lengths()
        gl = g_.read(1, window=w_).astype(float)[:100, :100]; cn = c_.read(1, window=w_).astype(float)[:100, :100]
        gl[gl == g_.nodata] = np.nan
        dt = m["ground"][rs, cs][:3600, :3600]
        land = np.isfinite(dt) & ~m["conduit"][rs, cs][:3600, :3600]
        with rasterio.open(COP.format(ns="N", lat=lat0, lon=lon0)) as cop:
            cp = np.full(dt.shape, np.nan, "float32")
            t_core = m["transform"] * m["transform"].translation(int(cr.col_off), int(cr.row_off))
            reproject(rasterio.band(cop, 1), cp, dst_transform=t_core, dst_crs=m["crs"], dst_nodata=np.nan, resampling=Resampling.bilinear)
        f = 36
        def bm(a):
            a = np.where(land, a, np.nan).reshape(100, f, 100, f)
            with np.errstate(invalid="ignore"):
                return np.nanmean(a, axis=(1, 3))
        dtm_c, cop_c = bm(dt), bm(cp)
        lf = land.reshape(100, f, 100, f).mean(axis=(1, 3))
        oo = off_ours[rs, cs][:3600, :3600].reshape(100, f, 100, f).mean(axis=(1, 3))
        ou = off_uh[rs, cs][:3600, :3600].reshape(100, f, 100, f).mean(axis=(1, 3))
        ok = np.isfinite(gl) & (cn >= 3) & (gl < 10) & (lf >= 0.9) & np.isfinite(dtm_c) & np.isfinite(cop_c) & (np.abs(cop_c - dtm_c) < 0.3)
        r_, c2 = np.nonzero(ok)
        pd.DataFrame(dict(tile=tile, lat=lat0 + 1 - (r_ + 0.5) * 0.01, lon=lon0 + (c2 + 0.5) * 0.01,
                          implied=(dtm_c - gl)[ok], ours=oo[ok], uh22=ou[ok])).to_csv(
            OUT / "implied.csv", mode="a", header=not (OUT / "implied.csv").exists(), index=False)
    except Exception as ex:  # tiles without Copernicus/GLL coverage
        print(tile, "implied skipped:", ex, flush=True)
    print(tile, f"{time.monotonic() - t0:.0f}s", flush=True)
print("DONE", flush=True)
