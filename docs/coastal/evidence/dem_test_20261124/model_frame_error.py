"""Error of terrain in the FLOOD MODEL's frame: (DEM_EGM2008 - our MSL offset) - GLL (height above MSL).

GLL_DTM heights are above local mean sea level (EGM96 geoid minus CNES-CLS MDT; Vernimmen et al.
2020 sec. 2.5). Our model floods where DEM_EGM2008 < level_MSL + offset, offset = DTU21 MSS - EGM2008
blended from COAST-RP points (CHG-0957 weights). So DEM - offset is our terrain above MSL. The
geoid-corrected CSV's err = DEM - (GLL + N96 - N08); raw DEM - GLL = err + (N96 - N08).
CoastalDEM/FABDEM in the GLL package are compared as delivered (already referenced like GLL).
"""
import os, sys
sys.path.insert(0, os.getcwd())
import numpy as np, pandas as pd, rasterio
from rasterio.windows import from_bounds
from scipy.interpolate import RegularGridInterpolator
from tools.coastal import national_run as nr

d = pd.read_csv("scratch/coastal/dem_test/scripts/dem_errors_vs_gll_geoidcorr.csv")
def gi(url):
    with rasterio.open(url) as s:
        w = from_bounds(60, 0, 100, 35, s.transform).round_offsets().round_lengths()
        a = s.read(1, window=w).astype(float); t = s.window_transform(w)
    la = t.f + (np.arange(a.shape[0]) + 0.5) * t.e; lo = t.c + (np.arange(a.shape[1]) + 0.5) * t.a
    return RegularGridInterpolator((la[::-1], lo), a[::-1], bounds_error=False)
N96, N08 = gi("/vsicurl/https://cdn.proj.org/us_nga_egm96_15.tif"), gi("/vsicurl/https://cdn.proj.org/us_nga_egm08_25.tif")
q = d[["lat", "lon"]].to_numpy()
raw = d.err + (N96(q) - N08(q))                     # DEM - GLL, as delivered
gll_msl = d.gll - (N96(q) - N08(q))                 # undo the shift applied to the reference
from pathlib import Path
spec = nr.read_spec(Path("examples/coastal/national_india.yml"))
lv = nr.used_points(nr.flag_excluded_points(pd.read_csv("scratch/coastal/national_india_20261122_v5/levels.csv"),
                                            spec["exclude_points"]))   # CHG-0959 offsets
idx, w = nr.shepard_weights(d.lon.to_numpy(), d.lat.to_numpy(), lv)
offset = (w * lv.msl_above_geoid_m.to_numpy()[idx]).sum(1)
egm08 = ~d.dem.str.contains("1 km")
d["model_err"] = np.where(egm08, raw - offset, raw)   # 30 m DEMs: our frame; 1 km products as delivered
d["offset"] = offset
def st(x):
    e = x.model_err
    return pd.Series({"cells": len(x), "median_m": e.median(), "mean_m": e.mean(), "MAE_m": e.abs().mean(),
                      "RMSE_m": np.sqrt((e ** 2).mean()), "within_0.5m_%": 100 * (e.abs() <= 0.5).mean()})
pd.set_option("display.width", 200)
r = d.groupby(["region", "dem"])[["model_err"]].apply(st).round(2)
print(r.to_string())
print(d.groupby("dem")[["model_err"]].apply(st).round(2).to_string())
print(d[d.dem == "DeltaDTM"].groupby("region").offset.median().round(2).to_string())
r.to_csv("scratch/coastal/dem_test/scripts/dem_scores_model_frame.csv")
