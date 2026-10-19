"""Station humidity check of the ERA5 wet-bulb reference (CHG-0714).

Read-only diagnostic. Question: is ERA5's humidity right where wet-bulb QDM moves the map most --
above all western Rajasthan, where the corrected twb_days_ge_28 rises ~5x because ERA5 is ~8 RH
points more humid than NEX in Jun-Sep (qdm_twb_rajasthan.py)?

Inputs: NOAA ISD-Lite station files (isd_lite_get.py; T and Td, tenths of degC, UTC), the hourly
ERA5 t2m/d2m (era5_hourly_get.py), the daily ERA5 reference on the NEX grid (era5_daily_ref_build.py)
and raw NEX tas/hurs (historical 1990-2010, 5 models).

Method, as in the reference: RH per observation from T and Td (Magnus 6.112/17.62/243.12), IST days
(UTC + 5:30), daily mean T and daily mean RH, Stull Twb. QC drops observations with T > 51 C or
Td > 33 C. A station day is valid with >= 4 observations having both T and Td that fall in at least 3
of the 4 six-hour blocks of the IST day (Barmer reports only at 00/06/12/18 UTC); a station-year is
used when >= 80% of its days are valid. ERA5 is sampled at the station's hours, so the rule does not
bias the comparison. Sources, all on the
same valid station days unless noted:
  station            ISD observations at the station's reporting hours
  ERA5 cell sampled  4-point mean around the NEX cell, ERA5 hours matched to the station's hours
  ERA5 point sampled nearest ERA5 point to the station, same hours
  ERA5 reference     the CHG-0709 daily reference cell (all 24 h) = what QDM was trained on
  NEX raw <model>    raw NEX cell, all days 1990-2010 (model days are not real days)
station - ERA5 cell sampled is ERA5's error at the site with sampling removed; ERA5 reference -
ERA5 cell sampled is the sampling effect.

A second table needs no daily rule: every Jun-Sep station observation is paired with ERA5 at the same
UTC hour (cell = mean of the 4 points' RH; point = nearest), giving the hour-matched RH and Td bias.

Caches ERA5 point series in .scratch/qdm_applicability/out_twb_stations/era5_points.parquet; writes
station_check.csv, station_years.csv and station_hours.csv there.

Usage: qdm_twb_stations.py [--workers W]
"""
from __future__ import annotations

import argparse
import gzip
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

sys.path.insert(0, "docs/diagnostics/qdm_applicability/scripts")
import qdm_applicability as Q  # noqa: E402

ISD = Path("D:/projects/irt_data/isd_lite_india")
HOURLY = Path("D:/projects/irt_data/era5_hourly_india")
REF = Path("D:/projects/irt_data/era5_daily_ref_nexgrid")
NEX = Path("D:/projects/irt_data/r1i1p1f1/historical")
OUT = Path(".scratch/qdm_applicability/out_twb_stations")
MODELS = ["ACCESS-CM2", "EC-Earth3", "GFDL-ESM4", "MIROC6", "MPI-ESM1-2-LR"]
YEARS = range(1990, 2011)
# name: (USAF id, lat, lon, role) -- coordinates from isd-history.csv
STATIONS = {
    "jaisalmer": ("423280", 26.900, 70.917, "W Rajasthan (rises ~5x)"),
    "barmer": ("424350", 25.750, 71.383, "W Rajasthan (rises ~5x)"),
    "bikaner": ("421650", 28.000, 73.300, "NW Rajasthan"),
    "phalodi": ("422370", 27.133, 72.367, "W Rajasthan"),
    "kolkata": ("428090", 22.655, 88.447, "stays top"),
    "lucknow": ("423690", 26.761, 80.889, "Gangetic plain"),
    "bhubaneswar": ("429710", 20.244, 85.818, "Odisha (rises)"),
    "tezpur": ("424150", 26.617, 92.783, "Assam (falls)"),
}
MIN_OBS, MIN_BLOCKS, MIN_YEAR_FRAC = 4, 3, 0.8
T_MAX, TD_MAX = 51.0, 33.0


def es(t):
    return 6.112 * np.exp(17.62 * t / (243.12 + t))


def cell(la: float, lo: float) -> tuple[float, float]:
    """Centre of the NEX 0.25-degree cell containing the point."""
    return np.floor(la * 4) / 4 + 0.125, np.floor(lo * 4) / 4 + 0.125


def corners(c: tuple[float, float]) -> list[tuple[float, float]]:
    return [(c[0] + a, c[1] + b) for a in (-0.125, 0.125) for b in (-0.125, 0.125)]


def nearest(la: float, lo: float) -> tuple[float, float]:
    return round(la * 4) / 4, round(lo * 4) / 4


def read_isd(usaf: str) -> pd.DataFrame:
    """All ISD-Lite observations with both T and Td, indexed by UTC hour."""
    rows = []
    for y in YEARS:
        f = ISD / f"{usaf}-99999-{y}.gz"
        if not f.exists():
            continue
        with gzip.open(f, "rt") as g:
            a = np.loadtxt(g, usecols=range(6), dtype=float, ndmin=2)
        rows.append(a)
    a = np.vstack(rows)
    d = pd.DataFrame({"t": a[:, 4], "td": a[:, 5]},
                     index=pd.to_datetime(dict(year=a[:, 0], month=a[:, 1], day=a[:, 2], hour=a[:, 3])))
    d = d[(d.t > -9999) & (d.td > -9999)] / 10.0
    d = d[(d.td <= d.t + 0.05) & d.t.between(-30, T_MAX) & (d.td <= TD_MAX)]
    return d[~d.index.duplicated()]


def era5_file(job):
    """t2m and d2m (degC) at the requested ERA5 points for one monthly hourly file."""
    f, pts = job
    la = xr.DataArray([p[0] for p in pts], dims="p"); lo = xr.DataArray([p[1] for p in pts], dims="p")
    with xr.open_dataset(f, engine="h5netcdf") as ds:
        s = ds[["t2m", "d2m"]].sel(latitude=la, longitude=lo).load()
        t = pd.DatetimeIndex(s.valid_time.values)
        return {p: pd.DataFrame({"t": s.t2m.values[:, i] - 273.15, "td": s.d2m.values[:, i] - 273.15}, index=t)
                for i, p in enumerate(pts)}


def daily(h: pd.DataFrame) -> pd.DataFrame:
    """IST daily mean T, mean RH (from hourly T, Td), observation count, Stull Twb."""
    h = h.assign(rh=100 * es(h.td) / es(h.t))
    h.index = h.index + pd.Timedelta(hours=5, minutes=30)
    h["blk"] = h.index.hour // 6
    d = h.resample("D").agg({"t": "mean", "rh": "mean", "td": "count", "blk": "nunique"}).rename(columns={"td": "n"})
    d["twb"] = Q.stull(d.t.values, d.rh.values)
    return d[(d.index.year >= YEARS[0]) & (d.index.year <= YEARS[-1])]


def stats(t: pd.Series, rh: pd.Series, twb: pd.Series, months: pd.Index) -> dict:
    """Metrics on a set of days; day counts are scaled to days per 365.25."""
    j = np.asarray(months.isin([6, 7, 8, 9]))
    tw = np.asarray(twb); k = 365.25 / len(tw)
    return dict(n_days=len(tw), T_JJAS=np.mean(np.asarray(t)[j]), RH_JJAS=np.mean(np.asarray(rh)[j]),
                twb_mean=tw.mean(), twb_JJAS=tw[j].mean(), twb_p99=np.percentile(tw, 99),
                d_26_28=k * ((tw >= 26) & (tw < 28)).sum(), d_27_28=k * ((tw >= 27) & (tw < 28)).sum(),
                d_ge_28=k * (tw >= 28).sum(), d_ge_30=k * (tw >= 30).sum())


def nex(c: tuple[float, float]) -> dict:
    """Raw NEX daily tas (degC), hurs and Twb at a cell, 1990-2010, per model."""
    out = {}
    for m in MODELS:
        v = {}
        for var in ("tas", "hurs"):
            parts = []
            for y in YEARS:
                with xr.open_dataset(NEX / var / m / f"{y}.nc", use_cftime=True) as ds:
                    s = ds[var].sel(lat=c[0], lon=c[1], method="nearest")
                    assert abs(float(s.lat) - c[0]) < 1e-3 and abs(float(s.lon) - c[1]) < 1e-3
                    parts.append(pd.Series(s.values.astype(float), index=[(t.month) for t in s.time.values]))
            v[var] = pd.concat(parts)
        t = v["tas"] - 273.15
        out[m] = (t, v["hurs"], pd.Series(Q.stull(t.values, v["hurs"].values)), pd.Index(t.index))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=16)
    workers = ap.parse_args().workers
    OUT.mkdir(parents=True, exist_ok=True)

    cells = {s: cell(la, lo) for s, (_, la, lo, _) in STATIONS.items()}
    near = {s: nearest(la, lo) for s, (_, la, lo, _) in STATIONS.items()}
    pts = sorted({p for c in cells.values() for p in corners(c)} | set(near.values()))

    cache = OUT / "era5_points.parquet"
    if cache.exists():
        E = pd.read_parquet(cache)
    else:
        files = [HOURLY / "198912.nc"] + [HOURLY / f"{y}{m:02d}.nc" for y in YEARS for m in range(1, 13)]
        acc = {p: [] for p in pts}
        with ProcessPoolExecutor(workers) as ex:
            for r in ex.map(era5_file, [(f, pts) for f in files]):
                for p, df in r.items():
                    acc[p].append(df)
        E = pd.concat({f"{p[0]:.3f}_{p[1]:.3f}": pd.concat(v) for p, v in acc.items()}, axis=1)
        E.columns = [f"{a}|{b}" for a, b in E.columns]
        E.to_parquet(cache)
    era = lambda p: E[[f"{p[0]:.3f}_{p[1]:.3f}|t", f"{p[0]:.3f}_{p[1]:.3f}|td"]].set_axis(["t", "td"], axis=1)

    ref = xr.open_mfdataset([REF / f"{y}.nc" for y in YEARS], engine="h5netcdf", combine="by_coords")

    rows, yrs, hrs, hm = [], [], [], []
    for s, (usaf, la, lo, role) in STATIONS.items():
        obs = read_isd(usaf)
        if len(obs) < 1000:
            rows.append(dict(station=s, usaf=usaf, role=role, years_used=0, source="station",
                             note=f"only {len(obs)} observations; not compared"))
            continue
        hrs.append(pd.Series(obs.index.hour).value_counts().sort_index().rename(s))
        j = obs[obs.index.month.isin([6, 7, 8, 9])]
        rhp = lambda x: 100 * es(x.td) / es(x.t)
        e4 = [era(p).reindex(j.index) for p in corners(cells[s])]
        en = era(near[s]).reindex(j.index)
        ok = ~(sum(e.t for e in e4).isna() | en.t.isna())
        hm.append(dict(station=s, role=role, obs_JJAS=int(ok.sum()), years=int(j[ok].index.year.nunique()),
                       RH_station=rhp(j[ok]).mean(), RH_era5_cell=(sum(rhp(e[ok]) for e in e4) / 4).mean(),
                       RH_era5_point=rhp(en[ok]).mean(), Td_station=j[ok].td.mean(),
                       Td_era5_cell=(sum(e[ok].td for e in e4) / 4).mean(), T_station=j[ok].t.mean(),
                       T_era5_cell=(sum(e[ok].t for e in e4) / 4).mean()))
        sd = daily(obs)
        valid = sd[(sd.n >= MIN_OBS) & (sd.blk >= MIN_BLOCKS)]
        cov = (valid.groupby(valid.index.year).size()
               / pd.Series({y: (366 if pd.Timestamp(y, 12, 31).dayofyear == 366 else 365) for y in YEARS}))
        cov = cov.reindex(YEARS).fillna(0)
        good = [y for y in YEARS if cov[y] >= MIN_YEAR_FRAC]
        yrs.append(cov.rename(s))
        days = valid.index[valid.index.year.isin(good)]
        print(f"{s:12s} {usaf}  obs {len(obs):6d}  valid days {len(valid):5d}  years >= {MIN_YEAR_FRAC:.0%}: {len(good)}"
              f"  median obs/day {valid.n.median():.0f}", flush=True)
        base = dict(station=s, usaf=usaf, role=role, years_used=len(good))
        if len(good) < 5:
            rows.append(base | dict(source="station", note=f"only {len(good)} usable years; not compared"))
            continue
        mo = days.month

        st = sd.loc[days]
        rows.append(base | dict(source="station") | stats(st.t, st.rh, st.twb, mo))

        hours = obs.index                                                      # station's UTC reporting times
        four = [daily(era(p).reindex(hours).dropna()) for p in corners(cells[s])]
        cs = sum(f.loc[days, ["t", "rh"]] for f in four) / 4
        rows.append(base | dict(source="ERA5 cell sampled") | stats(cs.t, cs.rh, pd.Series(Q.stull(cs.t.values, cs.rh.values)), mo))
        ps = daily(era(near[s]).reindex(hours).dropna()).loc[days]
        rows.append(base | dict(source="ERA5 point sampled") | stats(ps.t, ps.rh, ps.twb, mo))

        r = ref.sel(lat=cells[s][0], lon=cells[s][1]).load()
        r = pd.DataFrame({"t": r.tas.values, "rh": r.hurs.values}, index=pd.DatetimeIndex(r.time.values)).loc[days]
        rows.append(base | dict(source="ERA5 reference (all h)") | stats(r.t, r.rh, pd.Series(Q.stull(r.t.values, r.rh.values)), mo))

        nx = nex(cells[s])
        ms = [stats(*nx[m]) for m in MODELS]
        for m, v in zip(MODELS, ms):
            rows.append(base | dict(source=f"NEX raw {m}") | v)
        rows.append(base | dict(source="NEX raw 5-model mean") | pd.DataFrame(ms).mean().to_dict())

    res = pd.DataFrame(rows)
    res.to_csv(OUT / "station_check.csv", index=False)
    pd.concat(yrs, axis=1).round(3).to_csv(OUT / "station_years.csv")
    pd.concat(hrs, axis=1).fillna(0).astype(int).to_csv(OUT / "station_hours.csv")
    hm = pd.DataFrame(hm)
    hm["RH_bias_cell"] = hm.RH_station - hm.RH_era5_cell
    hm["RH_bias_point"] = hm.RH_station - hm.RH_era5_point
    hm["Td_bias_cell"] = hm.Td_station - hm.Td_era5_cell
    hm["T_bias_cell"] = hm.T_station - hm.T_era5_cell
    hm.to_csv(OUT / "station_hour_matched.csv", index=False)

    pd.set_option("display.width", 250, "display.max_rows", 200)
    show = ["station", "source", "years_used", "T_JJAS", "RH_JJAS", "twb_mean", "twb_JJAS", "twb_p99",
            "d_26_28", "d_27_28", "d_ge_28", "d_ge_30"]
    keep = res[~res.source.str.startswith("NEX raw ") | (res.source == "NEX raw 5-model mean")]
    print("\n" + keep.reindex(columns=show).round(2).to_string(index=False))
    print("\nHOUR-MATCHED Jun-Sep (station - ERA5 at the same UTC hours)\n" + hm.round(2).to_string(index=False))
    print("\nUTC observation hours (count over 1990-2010)\n" + pd.concat(hrs, axis=1).fillna(0).astype(int).to_string())


if __name__ == "__main__":
    main()
