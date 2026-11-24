"""Score coastal DEMs against GLL_DTM v2 (ICESat-2 lidar lowland DTM, 0.01 deg) in Indian hotspots (CHG-0958).

Each 30 m DEM is averaged into GLL's 0.01-deg cells (36 x 36 one-arcsecond cells); FABDEM and
CoastalDEM v2 come already at 0.01 deg in the same package. Cells scored: GLL valid with >= MIN_COUNT
lidar samples, GLL < 10 m, >= 90 % land (DeltaDTM water classes and GEDTM30/sea excluded), every DEM valid.
Heights in metres; GLL, DeltaDTM, DiluviumDEM, GEDTM30, Copernicus, FABDEM taken as EGM2008;
GLL_DTM and CoastalDEM are EGM96 (GLL v1 paper, sec. 2.5); every other DEM is EGM2008, so GLL is
moved to EGM2008 per cell (H08 = H96 + N96 - N08, bilinear geoid grids from cdn.proj.org) before
EGM2008 DEMs are scored; CoastalDEM v2 is scored against GLL in EGM96.
Read-only towards the repo; writes CSV next to this script.
"""
import os
from pathlib import Path
import numpy as np, pandas as pd, rasterio
from rasterio.windows import from_bounds
from rasterio.warp import reproject, Resampling

ROOT = Path(os.getcwd())
DL = ROOT / "scratch/coastal/dem_test/downloads"
GLL = DL / "gll_dtm/x/TIF_IN"
DELTA = ROOT / "scratch/coastal/national_sources/deltadtm"
GEDTM = "/vsicurl/https://s3.opengeohub.org/global/dtm/v1.2/gedtm_rf_m_30m_s_20060101_20151231_go_epsg.4326.3855_v1.2.tif"
COP = "/vsicurl/https://copernicus-dem-30m.s3.amazonaws.com/Copernicus_DSM_COG_10_N{lat:02d}_00_E{lon:03d}_00_DEM/Copernicus_DSM_COG_10_N{lat:02d}_00_E{lon:03d}_00_DEM.tif"
os.environ.setdefault("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")
MIN_COUNT = 3
REGIONS = {"Odisha deltas": ["N20E086", "N21E086"], "Sundarbans-Kolkata": ["N21E088", "N22E088"],
           "Kutch": ["N22E069", "N22E070", "N23E069", "N23E070"], "Kerala (Kochi-Alappuzha)": ["N09E076", "N10E076"],
           "Cauvery delta": ["N10E079", "N11E079"], "Mumbai-South Gujarat": ["N18E072", "N19E072", "N19E073", "N20E072", "N20E073"]}


def onto(path, ref, scale=1.0):
    with rasterio.open(path) as s:
        l, b, r, t = ref.bounds
        win = from_bounds(l - 0.01, b - 0.01, r + 0.01, t + 0.01, s.transform).round_offsets().round_lengths()
        a = s.read(1, window=win, masked=True).astype("float32").filled(np.nan) * scale
        out = np.full(ref.shape, np.nan, "float32")
        reproject(a, out, src_transform=s.window_transform(win), src_crs=s.crs or "EPSG:4326", src_nodata=np.nan,
                  dst_transform=ref.transform, dst_crs=ref.crs, dst_nodata=np.nan, resampling=Resampling.bilinear)
    return out


def block_mean(a, land, f=36):
    h, w = (a.shape[0] // f) * f, (a.shape[1] // f) * f
    a = np.where(land, a, np.nan)[:h, :w].reshape(h // f, f, w // f, f)
    with np.errstate(invalid="ignore"):
        return np.nanmean(a, axis=(1, 3))


def coarse(path, lat, lon):
    with rasterio.open(path) as s:
        w = from_bounds(lon, lat, lon + 1, lat + 1, s.transform).round_offsets().round_lengths()
        a = s.read(1, window=w).astype(float)
        a[a == s.nodata] = np.nan
    return a[:100, :100]


from scipy.interpolate import RegularGridInterpolator
def geoid_interp(url):
    with rasterio.open(url) as s_:
        w_ = from_bounds(60, 0, 100, 35, s_.transform).round_offsets().round_lengths()
        a_ = s_.read(1, window=w_).astype(float); tr = s_.window_transform(w_)
    lat_ = tr.f + (np.arange(a_.shape[0]) + 0.5) * tr.e; lon_ = tr.c + (np.arange(a_.shape[1]) + 0.5) * tr.a
    return RegularGridInterpolator((lat_[::-1], lon_), a_[::-1], bounds_error=False)
N96 = geoid_interp("/vsicurl/https://cdn.proj.org/us_nga_egm96_15.tif")
N08 = geoid_interp("/vsicurl/https://cdn.proj.org/us_nga_egm08_25.tif")
rows = []
for region, tiles in REGIONS.items():
    for t in tiles:
        lat, lon = int(t[1:3]), int(t[4:7])
        with rasterio.open(DELTA / t / f"terrain_{t}.tif") as ref, rasterio.open(DELTA / t / f"mask_{t}.tif") as mk:
            dtm = ref.read(1, masked=True).astype("float32").filled(np.nan)
            water = np.isin(mk.read(1), (1, 2, 3))
            dil = DL / f"diluviumdem/x/DiluviumDEM_N{lat:02d}_00_E{lon:03d}_00.tif"
            dems = {"DeltaDTM": dtm,
                    "DiluviumDEM": onto(str(dil), ref) if dil.exists() else np.full(dtm.shape, np.nan, "float32"),
                    "GEDTM30": onto(GEDTM, ref),
                    "Copernicus DSM": onto(COP.format(lat=lat, lon=lon), ref)}
        land = np.isfinite(dtm) & ~water
        f = 36
        h = (land.shape[0] // f) * f
        landfrac = land[:h, :h].reshape(h // f, f, h // f, f).mean(axis=(1, 3))
        cell = {k: block_mean(v, land) for k, v in dems.items()}
        g = coarse(GLL / "GLL_DTM_v2/GLL_DTM_v2_220608.tif", lat, lon)
        cnt = coarse(GLL / "GLL_DTM_v2/GLL_DTM_v2_220608_counts.tif", lat, lon)
        cell["FABDEM (1 km)"] = coarse(GLL / "FABDEM/FABDEM_SRTM_extent.tif", lat, lon)
        cell["CoastalDEM v2 (1 km)"] = coarse(GLL / "CoastalDEMv2/CoastalDEMv2_SRTM_extent.tif", lat, lon)
        n = min(g.shape[0], landfrac.shape[0])
        clat = lat + 1 - (np.arange(n) + 0.5) * 0.01; clon = lon + (np.arange(n) + 0.5) * 0.01
        LA, LO = np.meshgrid(clat, clon, indexing="ij")
        q = np.column_stack([LA.ravel(), LO.ravel()])
        shift = (N96(q) - N08(q)).reshape(n, n)          # GLL96 + shift = GLL in EGM2008
        g96 = g[:n, :n]; g08 = g96 + shift
        for name, v in cell.items():
            v = v[:n, :n]
            ref = g96 if name.startswith("CoastalDEM") else g08
            ok = np.isfinite(g96) & (cnt[:n, :n] >= MIN_COUNT) & (g96 < 10) & (landfrac[:n, :n] >= 0.9) & np.isfinite(v) & np.isfinite(shift)
            for e, gg, la_, lo_ in zip((v - ref)[ok], ref[ok], LA[ok], LO[ok]):
                rows.append((region, t, name, e, gg, la_, lo_))
        print(t, flush=True)
df = pd.DataFrame(rows, columns=["region", "tile", "dem", "err", "gll", "lat", "lon"])
# score only cells every DEM covers (fair comparison): key on region/tile/gll value position
df["cellid"] = df.groupby(["tile", "dem"]).cumcount()
df.to_csv(Path(__file__).with_name("dem_errors_vs_gll_geoidcorr.csv"), index=False)
def stats(x):
    return pd.Series({"cells": len(x), "bias_median_m": x.err.median(), "bias_m": x.err.mean(), "MAE_m": x.err.abs().mean(),
                      "RMSE_m": np.sqrt((x.err ** 2).mean()), "within_0.5m_%": 100 * (x.err.abs() <= 0.5).mean()})
s = df.groupby(["region", "dem"])[["err", "gll"]].apply(stats).round(2)
s.to_csv(Path(__file__).with_name("dem_scores_vs_gll_geoidcorr.csv"))
pd.set_option("display.width", 200)
print(s.to_string())
print(df.groupby("dem")[["err", "gll"]].apply(stats).round(2).to_string())
