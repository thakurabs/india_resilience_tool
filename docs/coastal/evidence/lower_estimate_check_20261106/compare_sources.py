"""CHG-0816: check the lower estimate (COAST-RP RP100) against GTSM-ERA5-E and UHSLC gauges.

Run from the repository root:  python docs/coastal/evidence/lower_estimate_check_20261106/compare_sources.py
Inputs (git-ignored, see sources.json for URLs and hashes): scratch/coastal/refs_20261106/.
Writes gauge_comparison.csv and uhslc_gauges.csv next to this script.
"""
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr
from scipy.stats import genextreme

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
REFS = ROOT / "scratch/coastal/refs_20261106"

ds = xr.open_dataset(REFS / "gtsm_era5e/ds_GTSM-ERA5-E_1950-2024_stats.nc", engine="h5netcdf")
lon, lat = ds.lon.values, ds.lat.values
sel = (lon > 66) & (lon < 99) & (lat > 4) & (lat < 25)
st = pd.DataFrame({"lon": lon[sel], "lat": lat[sel], "idx": np.flatnonzero(sel)})
best, lo5, hi95 = ds.wl_extreme_bestfit.values, ds.wl_extreme_5perc.values, ds.wl_extreme_95perc.values
rp = list(ds.return_period.values)
i1, i100 = rp.index(1), rp.index(100)


def nearest(la, lo):
    """Nearest GTSM-ERA5-E station index and distance (km)."""
    d = np.hypot((st.lon - lo) * np.cos(np.radians(la)), st.lat - la) * 111
    j = d.idxmin()
    return int(st.idx[j]), float(d[j])


g = pd.read_csv(ROOT / "docs/coastal/evidence/national_phase0_20261106/forcing_comparison.csv")
rows = []
for _, r in g.iterrows():
    k, dkm = nearest(r.lat, r.lon)
    rows.append(dict(gauge=r.station, coast_rp_rp1=r.coast_rp_rp1, coast_rp_rp100=r.coast_rp_rp100,
                     gtsm_era5_rp1=best[k, i1], gtsm_era5_rp100=best[k, i100],
                     gtsm_era5_rp100_5pc=lo5[k, i100], gtsm_era5_rp100_95pc=hi95[k, i100],
                     gtsm_era5_station_dist_km=dkm, incois_high_tide=r.tide,
                     incois_esl100_minus_2020_msl=r.esl - r.msl))
pd.DataFrame(rows).round(3).to_csv(HERE / "gauge_comparison.csv", index=False)

rows = []
for sid, name, la, lo in [(157, "Visakhapatnam", 17.683, 83.283), (174, "Cochin", 9.967, 76.267), (153, "Minicoy", 8.117, 73.05)]:
    h = pd.read_csv(REFS / f"uhslc/h{sid}.csv", header=None, names=["y", "m", "d", "h", "mm"])
    h = h[h.mm > -32000].assign(v=lambda x: x.mm / 1000.0)
    good = h.groupby("y").v.count().loc[lambda c: c >= 0.8 * 8760].index
    hh = h[h.y.isin(good)]
    amax = hh.groupby("y").v.max() - hh.groupby("y").v.mean()   # detrended like GTSM-ERA5-E
    c, loc, sc = genextreme.fit(amax.values)
    rng = np.random.default_rng(0)
    bs = []
    for _ in range(500):
        s = rng.choice(amax.values, len(amax), replace=True)
        cc, ll, ss = genextreme.fit(s)
        bs.append(genextreme.isf(0.01, cc, ll, ss))
    bs = np.asarray(bs)
    bs = bs[np.isfinite(bs)]
    k, dkm = nearest(la, lo)
    rows.append(dict(gauge=name, uhslc_id=sid, complete_years=len(amax), first_year=int(amax.index.min()),
                     last_year=int(amax.index.max()), observed_yearly_max_mean_m=amax.mean(),
                     observed_highest_m=amax.max(), observed_highest_year=int(amax.idxmax()),
                     gev_rp100_m=genextreme.isf(0.01, c, loc, sc),
                     gev_rp100_bootstrap_p5_m=np.percentile(bs, 5), gev_rp100_bootstrap_p95_m=np.percentile(bs, 95),
                     gtsm_era5_rp1=best[k, i1], gtsm_era5_rp100=best[k, i100]))
pd.DataFrame(rows).round(3).to_csv(HERE / "uhslc_gauges.csv", index=False)
print(pd.read_csv(HERE / "gauge_comparison.csv").to_string(index=False))
print(pd.read_csv(HERE / "uhslc_gauges.csv").T.to_string())
