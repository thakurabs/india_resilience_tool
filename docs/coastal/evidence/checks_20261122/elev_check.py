"""Independent-elevation check of the v4 coastal run: Odisha deltas and Kolkata core.

Compares DeltaDTM (the run's terrain) with GEDTM30 (OpenGeoHub, independent ML DTM) and
the Copernicus GLO-30 DSM (surface model DeltaDTM was derived from), all EGM2008 metres,
plus JRC Global Surface Water occurrence (1984-2021). Read-only; writes CSV/PNG here.
"""
from __future__ import annotations
import json, os, sys
from pathlib import Path
import numpy as np, pandas as pd, rasterio
from rasterio.warp import reproject, Resampling
from rasterio.windows import from_bounds

os.environ.setdefault("GDAL_DISABLE_READDIR_ON_OPEN", "EMPTY_DIR")
os.environ.setdefault("GDAL_HTTP_MAX_RETRY", "4")
ROOT = Path(__file__).resolve().parents[3]
SRC = ROOT / "scratch/coastal/national_sources/deltadtm"
RUN = ROOT / "scratch/coastal/national_india_20261110_v4/depth"
GSW = Path(r"D:/projects/irt_data/surface_water/gsw_occurrence_india.vrt")
GEDTM = "/vsicurl/https://s3.opengeohub.org/global/dtm/v1.2/gedtm_rf_m_30m_s_20060101_20151231_go_epsg.4326.3855_v1.2.tif"
COP = "/vsicurl/https://copernicus-dem-30m.s3.amazonaws.com/Copernicus_DSM_COG_10_{ns}{lat:02d}_00_E{lon:03d}_00_DEM/Copernicus_DSM_COG_10_{ns}{lat:02d}_00_E{lon:03d}_00_DEM.tif"
OUT = Path(__file__).resolve().parent


def onto(src_path: str, ref, resampling=Resampling.bilinear, scale: float | None = None) -> np.ndarray:
    """Read src over ref's bounds and resample onto ref's grid."""
    with rasterio.open(src_path) as s:
        l, b, r, t = ref.bounds
        pad = 0.01
        win = from_bounds(l - pad, b - pad, r + pad, t + pad, s.transform).round_offsets().round_lengths()
        a = s.read(1, window=win, masked=True).astype("float32").filled(np.nan)
        if scale is None:
            scale = s.scales[0] if s.scales and s.scales[0] else 1.0
        a = a * scale
        dst = np.full(ref.shape, np.nan, dtype="float32")
        reproject(a, dst, src_transform=s.window_transform(win), src_crs=s.crs, src_nodata=np.nan,
                  dst_transform=ref.transform, dst_crs=ref.crs, dst_nodata=np.nan, resampling=resampling)
    return dst


def tile(t: str) -> dict[str, np.ndarray]:
    lat, lon = int(t[1:3]), int(t[4:7])
    p = SRC / t / f"terrain_{t}.tif"
    with rasterio.open(p) as ref:
        dtm = ref.read(1, masked=True).astype("float32").filled(np.nan)
        cache = OUT / f"cache_{t}.npz"
        if cache.exists():
            z = np.load(cache); ged, cop, gsw = z["ged"], z["cop"], z["gsw"]
        else:
            ged = onto(GEDTM, ref, scale=1.0)  # raw values are metres; the 0.1 scale tag is wrong (checked: Delhi 209.5, Shimla 2200.7)
            cop = onto(COP.format(ns="N", lat=lat, lon=lon), ref, scale=1.0)
            gsw = onto(str(GSW), ref, Resampling.nearest, scale=1.0)
            np.savez_compressed(cache, ged=ged, cop=cop, gsw=gsw)
        rows, cols = np.indices(ref.shape)
        lon_g, lat_g = rasterio.transform.xy(ref.transform, rows[:, :1].ravel(), np.zeros(ref.shape[0], int))
        lon_c, _ = rasterio.transform.xy(ref.transform, np.zeros(ref.shape[1], int), cols[0])
    out = {"dtm": dtm, "ged": ged, "cop": cop, "gsw": gsw,
           "lat": np.repeat(np.asarray(lat_g)[:, None], dtm.shape[1], 1),
           "lon": np.repeat(np.asarray(lon_c)[None, :], dtm.shape[0], 0)}
    for run in ("yearly_high_water__rp1", "baseline__lower", "baseline__upper"):
        with rasterio.open(RUN / run / f"{t}.tif") as s:
            d = s.read(1).astype("float32")
            out[run] = np.where(d == s.nodata, np.nan, d)
    return out


def cell_km2(lat: np.ndarray) -> np.ndarray:
    return (30.87 * 30.87 * np.cos(np.radians(lat))) / 1e6


def summarise(name: str, T: dict, sel: np.ndarray, run: str) -> dict:
    d = T[run]
    surf = T["dtm"] + d  # local water surface, EGM2008 m
    ok = sel & np.isfinite(T["ged"]) & np.isfinite(T["cop"])
    a = cell_km2(T["lat"][ok])
    f = lambda m: float(a[m[ok]].sum() / a.sum()) if a.sum() else np.nan
    gsw = T["gsw"]
    return {
        "area": name, "run": run, "km2": round(float(a.sum()), 1),
        "median_dtm_m": round(float(np.nanmedian(T["dtm"][ok])), 2),
        "median_gedtm_m": round(float(np.nanmedian(T["ged"][ok])), 2),
        "median_cop_dsm_m": round(float(np.nanmedian(T["cop"][ok])), 2),
        "median_gedtm_minus_dtm_m": round(float(np.nanmedian((T["ged"] - T["dtm"])[ok])), 2),
        "median_dsm_minus_dtm_m": round(float(np.nanmedian((T["cop"] - T["dtm"])[ok])), 2),
        "median_water_surface_m": round(float(np.nanmedian(surf[ok])), 2),
        "share_below_surface_gedtm": round(f(T["ged"] < surf), 3),
        "share_below_surface_dsm": round(f(T["cop"] < surf), 3),
        "share_never_water_gsw": round(f(np.nan_to_num(gsw, nan=0) == 0), 3),
        "share_water_ge50pct_gsw": round(f(np.nan_to_num(gsw, nan=0) >= 50), 3),
    }


def main() -> None:
    rows = []
    # Odisha deltas: tiles N20E086 (Mahanadi/Brahmani) and N21E086 (Baitarani, Bhadrak)
    for t in ("N20E086", "N21E086"):
        T = tile(t)
        for run in ("yearly_high_water__rp1", "baseline__lower"):
            wet = T[run] >= 0.10
            land = np.nan_to_num(T["gsw"], nan=0) < 50  # leave out permanent water
            rows.append(summarise(f"Odisha {t} flooded land", T, wet & land, run))
            # by distance-from-coast proxy: longitude band inland of the shoreline is irregular,
            # so split by latitude rows instead for the N20 tile only
        if t == "N20E086":
            wet = (T["yearly_high_water__rp1"] >= 0.10) & (np.nan_to_num(T["gsw"], nan=0) < 50)
            for lo, hi, lab in ((86.0, 86.4, "86.0-86.4E (inland Cuttack-Jagatsinghpur)"),
                                (86.4, 86.7, "86.4-86.7E (mid delta)"),
                                (86.7, 87.0, "86.7-87.0E (coast)")):
                band = (T["lon"] >= lo) & (T["lon"] < hi)
                rows.append(summarise(f"Odisha {t} {lab}", T, wet & band, "yearly_high_water__rp1"))
    # Kolkata
    T = tile("N22E088")
    core = (T["lon"] >= 88.30) & (T["lon"] <= 88.42) & (T["lat"] >= 22.50) & (T["lat"] <= 22.62)
    land = np.nan_to_num(T["gsw"], nan=0) < 50
    wide = (T["lon"] >= 88.20) & (T["lon"] <= 88.55) & (T["lat"] >= 22.40) & (T["lat"] <= 22.75)
    for run in ("baseline__lower", "baseline__upper"):
        wet = T[run] >= 0.10
        surf = float(np.nanmedian((T["dtm"] + T[run])[wet & wide]))
        r = {"area": "Kolkata core 88.30-88.42E 22.50-22.62N (all land)", "run": run,
             "km2": round(float(cell_km2(T["lat"][core & land]).sum()), 1),
             "median_dtm_m": round(float(np.nanmedian(T["dtm"][core & land])), 2),
             "median_gedtm_m": round(float(np.nanmedian(T["ged"][core & land])), 2),
             "median_cop_dsm_m": round(float(np.nanmedian(T["cop"][core & land])), 2),
             "median_gedtm_minus_dtm_m": round(float(np.nanmedian((T["ged"] - T["dtm"])[core & land])), 2),
             "median_dsm_minus_dtm_m": round(float(np.nanmedian((T["cop"] - T["dtm"])[core & land])), 2),
             "median_water_surface_m": round(surf, 2)}
        a = cell_km2(T["lat"])
        for k, dem in (("dtm", T["dtm"]), ("gedtm", T["ged"]), ("dsm", T["cop"])):
            m = core & land & np.isfinite(dem)
            r[f"share_below_surface_{k}"] = round(float(a[m & (dem < surf)].sum() / a[m].sum()), 3)
        r["share_flooded_in_run"] = round(float(a[core & land & (T[run] >= 0.10)].sum() / a[core & land].sum()), 3)
        rows.append(r)
    df = pd.DataFrame(rows)
    df.to_csv(OUT / "elev_check.csv", index=False)
    pd.set_option("display.width", 250)
    print(df.T.to_string())


if __name__ == "__main__":
    main()
