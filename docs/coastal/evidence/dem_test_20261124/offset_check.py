"""CHG-0960: our mean-sea-level offsets (DTU21 MSS - EGM2008, 10-30 km annulus) vs DTU22 / DTU-UH22 MDT,
and vs the offset implied by ICESat-2 lowland heights on bare ground. Read-only; scratch.

MDT products are relative to their own geoids; MSL above EGM2008 differs from MDT by (N_their - N_EGM08).
DTU22MDT = DTU21MSS minus a combined geoid (OGMOC/XGM-type); we take it as an approximation of MSL above
geoid and report the comparison as indicative only.
Implied offset (bare ground): DeltaDTM(EGM2008) - GLL(above MSL) where |Copernicus DSM - DeltaDTM| < 0.3 m.
"""
import os, sys
sys.path.insert(0, os.getcwd())
from pathlib import Path
import numpy as np, pandas as pd
from scipy.spatial import cKDTree
from tools.coastal import national_run as nr

D = Path("scratch/coastal/dem_test/downloads/dtu22")
def read_grd(p):
    with open(p) as f:
        hdr = np.array(f.readline().split(), float)
        v = np.array(f.read().split(), float)
    la0, la1, lo0, lo1, dla, dlo = hdr
    nla, nlo = int(round((la1 - la0) / dla)) + 1, int(round((lo1 - lo0) / dlo)) + 1
    assert v.size == nla * nlo, (v.size, nla, nlo)
    g = v.reshape(nla, nlo)
    lat = la1 - np.arange(nla) * dla        # DTU grd rows run north to south
    lon = lo0 + np.arange(nlo) * dlo
    g[(g > 900) | (g < -900)] = np.nan
    return lat, lon, g
spec = nr.read_spec(Path("examples/coastal/national_india.yml"))
lv = nr.flag_excluded_points(pd.read_csv("scratch/coastal/national_india_20261122_v5/levels.csv"), spec["exclude_points"])
lv = lv[~lv.excluded & lv.proxy_site.isna()].copy()
for name in ("dtu22mdt", "dtuuh22mdt"):
    lat, lon, g = read_grd(D / f"{name}.grd")
    LA, LO = np.meshgrid(lat, lon, indexing="ij")
    sea = np.isfinite(g) & (LA > 0) & (LA < 30) & (LO > 60) & (LO < 100)
    k = np.cos(np.radians(20))
    tree = cKDTree(np.c_[LO[sea] * k, LA[sea]])
    vals = g[sea]
    out = []
    for x, y in zip(lv.lon, lv.lat):   # median of sea values 10-30 km from the point, as for our offset
        idx = tree.query_ball_point([x * k, y], r=30 / 111.0)
        dd = np.hypot((LO[sea][idx] - x) * k, LA[sea][idx] - y) * 111.0 if idx else np.array([])
        sel = np.array(idx)[(dd >= 10)] if len(idx) else []
        if len(sel) == 0:
            _, j = tree.query([x * k, y]); sel = [j]
        out.append(np.median(vals[sel]))
    lv[name] = out
lv["diff_dtu22"] = lv.msl_above_geoid_m - lv.dtu22mdt
lv["diff_dtuuh22"] = lv.msl_above_geoid_m - lv.dtuuh22mdt
seg = {"Kutch / Gulf of Kutch": (68, 22.2, 71, 24), "Gulf of Khambhat": (71.5, 20.5, 73.2, 22.5),
       "Mumbai-Konkan": (72.5, 15.5, 73.6, 20.5), "Kerala": (74.8, 8, 77, 12.8), "Tamil Nadu (incl. Palk Bay)": (77, 8, 80.5, 13.5),
       "Andhra": (80, 13.5, 85, 19), "Odisha": (84.5, 19, 87.5, 21.8), "West Bengal": (87.5, 21.4, 89.2, 23)}
rows = []
for n, (w, s, e, nn) in seg.items():
    q = lv[(lv.lon >= w) & (lv.lon <= e) & (lv.lat >= s) & (lv.lat <= nn)]
    rows.append(dict(segment=n, points=len(q), ours=q.msl_above_geoid_m.median(), dtu22mdt=q.dtu22mdt.median(),
                     dtuuh22mdt=q.dtuuh22mdt.median()))
seg_df = pd.DataFrame(rows)
# implied offset from ICESat-2 lowland heights over bare ground
e = pd.read_csv("scratch/coastal/dem_test/scripts/dem_errors_vs_gll_geoidcorr.csv")
from scipy.interpolate import RegularGridInterpolator
import rasterio
from rasterio.windows import from_bounds
def gi(url):
    with rasterio.open(url) as s_:
        w_ = from_bounds(60, 0, 100, 35, s_.transform).round_offsets().round_lengths()
        a_ = s_.read(1, window=w_).astype(float); t = s_.window_transform(w_)
    la_ = t.f + (np.arange(a_.shape[0]) + 0.5) * t.e; lo_ = t.c + (np.arange(a_.shape[1]) + 0.5) * t.a
    return RegularGridInterpolator((la_[::-1], lo_), a_[::-1], bounds_error=False)
N96, N08 = gi("/vsicurl/https://cdn.proj.org/us_nga_egm96_15.tif"), gi("/vsicurl/https://cdn.proj.org/us_nga_egm08_25.tif")
e["raw"] = e.err + (N96(e[["lat", "lon"]].to_numpy()) - N08(e[["lat", "lon"]].to_numpy()))
p = e.pivot_table(index=["region", "lat", "lon"], columns="dem", values="raw").reset_index()
bare = p[(p["Copernicus DSM"] - p["DeltaDTM"]).abs() < 0.3]
imp = bare.groupby("region").agg(bare_cells=("DeltaDTM", "size"), implied_offset=("DeltaDTM", "median")).reset_index()
idx, w = nr.shepard_weights(bare.lon.to_numpy(), bare.lat.to_numpy(), lv.reset_index(drop=True))
bare = bare.assign(ours=(w * lv.msl_above_geoid_m.to_numpy()[idx]).sum(1))
imp = imp.merge(bare.groupby("region").ours.median().rename("our_offset_there").reset_index(), on="region")
pd.set_option("display.width", 200)
print(seg_df.round(2).to_string(index=False)); print()
print(imp.round(2).to_string(index=False))
seg_df.to_csv("scratch/coastal/dem_test/scripts/offset_check_segments.csv", index=False)
imp.to_csv("scratch/coastal/dem_test/scripts/offset_check_implied.csv", index=False)
lv[["coast_rp_index", "lon", "lat", "state", "msl_above_geoid_m", "dtu22mdt", "dtuuh22mdt", "msl_offset_replaced"]].to_csv(
    "scratch/coastal/dem_test/scripts/offset_check_points.csv", index=False)
