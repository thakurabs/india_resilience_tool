"""National station check of the ERA5 wet-bulb reference and of the corrected model (CHG-0716).

Read-only diagnostic. Extends CHG-0714 (qdm_twb_stations.py, 7 stations) to every Indian ISD-Lite
station below 30N that passed the screen (isd_lite_get.py --screen / --full; screen.csv). Same
station method: QC (T <= 51 C, Td <= 33 C), RH per observation (Magnus), IST days, daily mean T and
RH, Stull Twb; a day is valid with >= 4 observations in >= 3 of the 4 six-hour blocks; a year is
used when >= 80% of its days are valid.

Three tests per station:
  1. Hour-matched Jun-Sep RH, Td and T: every station observation paired with ERA5 at the same UTC
     hour (cell = mean of the 4 ERA5 points around the NEX cell; point = nearest).
  2. Full period 1990-2010 (used years): station vs ERA5 reference cell (CHG-0709, all 24 h) on the
     same days, and vs ERA5 sampled at the station's hours (sampling effect).
  3. Holdout 2003-2010, the numbers that would ship: station vs raw NEX vs QDM-corrected NEX, 5 models.
     The correction is the deployed test design: additive QDM on daily Twb, 31-day window, trained
     on ERA5 reference vs NEX 1990-2002, applied to NEX 2003-2010 (qdm_applicability.corrector).
     Station and ERA5 use the station's valid days in used years 2003-2010 (>= 4 such years); model
     days are not real days, so NEX uses all days 2003-2010. Counts are days per 365.25.

Flags: elev_diff = station elevation (isd-history) minus GMTED2010 mean elevation of the NEX cell;
|elev_diff| > 300 m is excluded from the headline. land_cell = the NEX cell is one of test B's 4,625
scored land cells (False for islands and some coastal cells).

Caches ERA5 points and NEX tas/hurs at the station cells in .scratch/qdm_applicability/
out_twb_stations_national/; writes station_rows.csv (long), station_summary.csv (one row per
station), region_summary.csv and bias_map.png there.

--models all (CHG-0717): the same tests with every NEX model that has historical tas and hurs
(22; BCC-CSM2-MR and NESM3 have no hurs). Writes to out_twb_stations_national_allmodels/ and reuses
the 5-model caches (ERA5 points, NEX cells) from the default output directory read-only. Adds
model_summary.csv (one row per model: holdout errors over the headline stations, rank agreement with
the stations, monsoon wet-bulb bias) and model_named_stations.csv (each model at the 7 CHG-0714
stations). The ensemble columns in station_summary.csv are then the 22-model mean.

Usage: qdm_twb_stations_national.py [--workers W] [--models five|all]
"""
from __future__ import annotations

import argparse
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

sys.path.insert(0, "docs/diagnostics/qdm_applicability/scripts")
import qdm_applicability as Q  # noqa: E402
import qdm_twb_stations as S  # noqa: E402
from qdm_twb_national import region  # noqa: E402

ISD = Path("D:/projects/irt_data/isd_lite_india")
NEX = Path("D:/projects/irt_data/r1i1p1f1/historical")
GMTED = Path("scratch/wbgt_outdoor_pilot_qc/elevation")
LAND = Path(".scratch/qdm_applicability/series_twb_national_s1/cells.csv")
STATES = "D:/projects/irt_data/states_4326.geojson"
OUT = Path(".scratch/qdm_applicability/out_twb_stations_national")
OUT_ALL = Path(".scratch/qdm_applicability/out_twb_stations_national_allmodels")
MODELS = S.MODELS
MODELS_ALL = sorted(p.name for p in (NEX / "hurs").iterdir()
                    if p.is_dir() and all((NEX / v / p.name / f"{y}.nc").exists() for v in ("tas", "hurs") for y in S.YEARS))
YEARS, TRAIN, TEST = list(S.YEARS), list(range(1990, 2003)), list(range(2003, 2011))
ELEV_MAX = 300.0
MIN_TEST_YEARS = 4


def key(c: tuple[float, float]) -> str:
    return f"{c[0]:.3f}_{c[1]:.3f}"


def nex_model(job):
    """Raw NEX daily tas (degC) and hurs at the station cells, 1990-2010, for one model."""
    model, cells = job
    la = np.array([c[0] for c in cells]); lo = np.array([c[1] for c in cells])
    blocks = []
    for y in YEARS:
        v = {}
        for var in ("tas", "hurs"):
            with xr.open_dataset(NEX / var / model / f"{y}.nc", use_cftime=True) as ds:
                ii = np.abs(ds.lat.values[None, :] - la[:, None]).argmin(1)
                jj = np.abs(ds.lon.values[None, :] - lo[:, None]).argmin(1)
                assert np.allclose(ds.lat.values[ii], la) and np.allclose(ds.lon.values[jj], lo)
                g = ds[var].transpose("time", "lat", "lon").values
                v[var] = np.asarray(g[:, ii, jj], float)
                mo = [t.month for t in ds.time.values]; dy = [t.day for t in ds.time.values]
        df = pd.DataFrame({f"{key(c)}|tas": v["tas"][:, i] - 273.15 for i, c in enumerate(cells)}
                          | {f"{key(c)}|hurs": v["hurs"][:, i] for i, c in enumerate(cells)})
        df.insert(0, "day", dy); df.insert(0, "month", mo); df.insert(0, "year", y)
        blocks.append(df)
    return model, pd.concat(blocks, ignore_index=True)


def cell_elev(cells: list[tuple[float, float]]) -> dict:
    """GMTED2010 mean elevation (m) of each 0.25-degree cell box."""
    import rasterio
    from rasterio.windows import from_bounds
    tiles = [rasterio.open(p) for p in sorted(GMTED.glob("*_gmted_mea300.tif"))]
    out = {}
    for c in cells:
        b = (c[1] - 0.125, c[0] - 0.125, c[1] + 0.125, c[0] + 0.125)
        for t in tiles:                                   # tile holding the cell centre; edge rows read boundless
            if t.bounds.left <= c[1] < t.bounds.right and t.bounds.bottom <= c[0] < t.bounds.top:
                a = t.read(1, window=from_bounds(*b, transform=t.transform), boundless=True,
                           fill_value=t.nodata).astype(float)
                a[a == t.nodata] = np.nan
                out[c] = float(np.nanmean(a))
                break
        else:
            out[c] = np.nan
    return out


def twb_stats(tw: np.ndarray, months: np.ndarray) -> dict:
    tw = np.asarray(tw, float); j = np.isin(months, [6, 7, 8, 9]); k = 365.25 / len(tw)
    return dict(n_days=len(tw), twb_mean=tw.mean(), twb_JJAS=tw[j].mean(), twb_p99=np.percentile(tw, 99),
                d_26_28=k * ((tw >= 26) & (tw < 28)).sum(), d_27_28=k * ((tw >= 27) & (tw < 28)).sum(),
                d_ge_28=k * (tw >= 28).sum(), d_ge_30=k * (tw >= 30).sum())


def frame(year, month, day, twb) -> pd.DataFrame:
    return Q._finish(pd.DataFrame({"year": year, "month": month, "day": day, "twb": twb}))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--models", choices=["five", "all"], default="five")
    args = ap.parse_args()
    workers = args.workers
    global OUT, MODELS
    seed = OUT                                             # 5-model caches, read only
    if args.models == "all":
        OUT, MODELS = OUT_ALL, MODELS_ALL
    OUT.mkdir(parents=True, exist_ok=True)
    cached = lambda name: OUT / name if (OUT / name).exists() or not (seed / name).exists() else seed / name
    print(f"models ({len(MODELS)}): {', '.join(MODELS)}", flush=True)

    st = pd.read_csv(ISD / "screen.csv", dtype={"USAF": str, "WBAN": str})
    st = st[st.passes].reset_index(drop=True)
    st["cell"] = [S.cell(a, b) for a, b in zip(st.LAT, st.LON)]
    st["near"] = [S.nearest(a, b) for a, b in zip(st.LAT, st.LON)]
    cells = sorted(set(st.cell))
    land = set(key((a, b)) for a, b in pd.read_csv(LAND)[["lat", "lon"]].itertuples(index=False))
    elev = cell_elev(cells)
    print(f"stations {len(st)}, cells {len(cells)}", flush=True)

    # ERA5 hourly at the 4 corners of each cell and each station's nearest point
    cache = cached("era5_points.parquet")
    pts = sorted({p for c in cells for p in S.corners(c)} | set(st.near))
    if cache.exists():
        E = pd.read_parquet(cache)
    else:
        files = [S.HOURLY / "198912.nc"] + [S.HOURLY / f"{y}{m:02d}.nc" for y in YEARS for m in range(1, 13)]
        acc = {p: [] for p in pts}
        with ProcessPoolExecutor(workers) as ex:
            for r in ex.map(S.era5_file, [(f, pts) for f in files]):
                for p, df in r.items():
                    acc[p].append(df)
        E = pd.concat({key(p): pd.concat(v) for p, v in acc.items()}, axis=1)
        E.columns = [f"{a}|{b}" for a, b in E.columns]
        E.to_parquet(cache)
    era = lambda p: E[[f"{key(p)}|t", f"{key(p)}|td"]].set_axis(["t", "td"], axis=1)
    print("ERA5 points ready", flush=True)

    # Raw NEX tas/hurs at the cells
    N = {}
    todo = [m for m in MODELS if not cached(f"nex_{m}.parquet").exists()]
    with ProcessPoolExecutor(max(1, min(workers, len(todo)))) as ex:
        for m, df in ex.map(nex_model, [(m, cells) for m in todo]):
            df.to_parquet(OUT / f"nex_{m}.parquet")
    for m in MODELS:
        N[m] = pd.read_parquet(cached(f"nex_{m}.parquet"))
    print("NEX cells ready", flush=True)

    ref = xr.open_mfdataset([S.REF / f"{y}.nc" for y in YEARS], engine="h5netcdf", combine="by_coords")
    ref = ref.sel(lat=xr.DataArray([c[0] for c in cells], dims="c"), lon=xr.DataArray([c[1] for c in cells], dims="c")).load()
    rt = pd.DatetimeIndex(ref.time.values)
    R = {c: pd.DataFrame({"t": ref.tas.values[:, i], "rh": ref.hurs.values[:, i]}, index=rt) for i, c in enumerate(cells)}
    print("ERA5 reference ready", flush=True)

    Q.KW = dict(nquantiles=Q.NQUANTILES, window=31)
    corr = Q.corrector([], ["twb"])
    rows, summ = [], []
    for s in st.itertuples():
        c = s.cell
        info = dict(usaf=s.USAF, name=s.NAME, lat=s.LAT, lon=s.LON, region=region(s.LAT, s.LON),
                    elev_station=s.ELEV, elev_cell=elev[c], elev_diff=s.ELEV - elev[c], land_cell=key(c) in land,
                    cell_lat=c[0], cell_lon=c[1])
        obs = S.read_isd(s.USAF)
        rhp = lambda x: 100 * S.es(x.td) / S.es(x.t)

        # 1. hour-matched Jun-Sep
        j = obs[obs.index.month.isin([6, 7, 8, 9])]
        e4 = [era(p).reindex(j.index) for p in S.corners(c)]
        en = era(s.near).reindex(j.index)
        ok = ~(sum(e.t for e in e4).isna() | en.t.isna())
        hm = dict(hm_obs=int(ok.sum()), RH_station=rhp(j[ok]).mean(), RH_era5=(sum(rhp(e[ok]) for e in e4) / 4).mean(),
                  RH_era5_point=rhp(en[ok]).mean(), Td_station=j[ok].td.mean(), Td_era5=(sum(e[ok].td for e in e4) / 4).mean(),
                  T_station=j[ok].t.mean(), T_era5=(sum(e[ok].t for e in e4) / 4).mean())

        # daily station series, used years
        sd = S.daily(obs)
        valid = sd[(sd.n >= S.MIN_OBS) & (sd.blk >= S.MIN_BLOCKS)]
        ndays = pd.Series({y: 366 if pd.Timestamp(y, 12, 31).dayofyear == 366 else 365 for y in YEARS})
        cov = (valid.groupby(valid.index.year).size() / ndays).reindex(YEARS).fillna(0)
        good = [y for y in YEARS if cov[y] >= S.MIN_YEAR_FRAC]
        good_test = [y for y in good if y in TEST]
        info |= dict(years_used=len(good), test_years_used=len(good_test))
        summ_row = info | hm

        # 2. full period, station vs ERA5 reference (same days) and ERA5 sampled at station hours
        if len(good) >= 5:
            days = valid.index[valid.index.year.isin(good)]
            mo = np.asarray(days.month)
            r = R[c].loc[days]
            four = [S.daily(era(p).reindex(obs.index).dropna()) for p in S.corners(c)]
            cs = sum(f.loc[days, ["t", "rh"]] for f in four) / 4
            for src, tw in [("station", sd.loc[days].twb.values), ("ERA5 reference", Q.stull(r.t.values, r.rh.values)),
                            ("ERA5 sampled", Q.stull(cs.t.values, cs.rh.values))]:
                rows.append(info | dict(period="1990-2010", source=src) | twb_stats(tw, mo))

        # 3. holdout 2003-2010: station vs raw and corrected NEX
        if len(good_test) >= MIN_TEST_YEARS:
            days = valid.index[valid.index.year.isin(good_test)]
            mo = np.asarray(days.month)
            r = R[c].loc[days]
            rows.append(info | dict(period="2003-2010", source="station") | twb_stats(sd.loc[days].twb.values, mo))
            rows.append(info | dict(period="2003-2010", source="ERA5 reference") | twb_stats(Q.stull(r.t.values, r.rh.values), mo))
            rr = R[c]
            reff = frame(rr.index.year, rr.index.month, rr.index.day, Q.stull(rr.t.values, rr.rh.values))
            for m in MODELS:
                d = N[m]
                hist = frame(d.year.values, d.month.values, d.day.values,
                             Q.stull(d[f"{key(c)}|tas"].values, d[f"{key(c)}|hurs"].values))
                tr_ref, tr_hist = reff[reff.year.isin(TRAIN)], hist[hist.year.isin(TRAIN)]
                hold = corr(tr_ref, tr_hist, hist)
                h, q = hist[hist.year.isin(TEST)], hold[hold.year.isin(TEST)]
                rows.append(info | dict(period="2003-2010", source=f"NEX raw {m}") | twb_stats(h.twb.values, h.month.values))
                rows.append(info | dict(period="2003-2010", source=f"NEX corrected {m}") | twb_stats(q.twb.values, q.month.values))
        summ.append(summ_row)
        print(f"{s.NAME[:30]:30s} {s.USAF} years {len(good):2d} test {len(good_test)}  RH st-ERA5 "
              f"{hm['RH_station'] - hm['RH_era5']:+.1f}  elev diff {info['elev_diff']:+.0f} m", flush=True)

    L = pd.DataFrame(rows)
    L.to_csv(OUT / "station_rows.csv", index=False)
    W = pd.DataFrame(summ)
    W["RH_bias"] = W.RH_station - W.RH_era5
    W["Td_bias"] = W.Td_station - W.Td_era5
    W["T_bias"] = W.T_station - W.T_era5

    # per-station wide: full-period ERA5 error; holdout errors for raw/corrected ensemble means
    met = ["twb_mean", "twb_JJAS", "twb_p99", "d_27_28", "d_ge_28"]
    piv = {}
    for (u, per, src), g in L.groupby(["usaf", "period", "source"]):
        piv[(u, per, src)] = g[met].iloc[0]
    def get(u, per, src):
        return piv.get((u, per, src), pd.Series(np.nan, index=met))
    for i, u in enumerate(W.usaf):
        stf, e5 = get(u, "1990-2010", "station"), get(u, "1990-2010", "ERA5 reference")
        for mm in met:
            W.loc[i, f"full_station_{mm}"] = stf[mm]; W.loc[i, f"full_era5_err_{mm}"] = e5[mm] - stf[mm]
        sth = get(u, "2003-2010", "station")
        raw = pd.concat([get(u, "2003-2010", f"NEX raw {m}") for m in MODELS], axis=1).mean(axis=1)
        cor = pd.concat([get(u, "2003-2010", f"NEX corrected {m}") for m in MODELS], axis=1).mean(axis=1)
        e5h = get(u, "2003-2010", "ERA5 reference")
        for mm in met:
            W.loc[i, f"hold_station_{mm}"] = sth[mm]
            W.loc[i, f"hold_raw_err_{mm}"] = raw[mm] - sth[mm]
            W.loc[i, f"hold_corr_err_{mm}"] = cor[mm] - sth[mm]
            W.loc[i, f"hold_era5_err_{mm}"] = e5h[mm] - sth[mm]
    W["headline"] = W.elev_diff.abs() <= ELEV_MAX
    W.to_csv(OUT / "station_summary.csv", index=False)

    pd.set_option("display.width", 250, "display.max_rows", 200, "display.max_columns", 40)
    H = W[W.headline]
    print(f"\nstations {len(W)}; headline (|elev diff| <= {ELEV_MAX:.0f} m) {len(H)}; "
          f"with full-period days {int(H.full_station_d_ge_28.notna().sum())}; with holdout {int(H.hold_station_d_ge_28.notna().sum())}")

    def block(g: pd.DataFrame) -> pd.Series:
        o = dict(n=len(g), RH_bias_median=g.RH_bias.median(), RH_bias_p10=g.RH_bias.quantile(0.1),
                 RH_bias_p90=g.RH_bias.quantile(0.9), RH_within_5=(g.RH_bias.abs() <= 5).mean(),
                 Td_bias_median=g.Td_bias.median(), T_bias_median=g.T_bias.median())
        for mm in ["twb_mean", "d_ge_28", "d_27_28"]:
            o[f"full_era5_err_{mm}_median"] = g[f"full_era5_err_{mm}"].median()
            for k in ("raw", "corr", "era5"):
                o[f"hold_{k}_abserr_{mm}_median"] = g[f"hold_{k}_err_{mm}"].abs().median()
            v = g[[f"hold_raw_err_{mm}", f"hold_corr_err_{mm}"]].dropna()
            o[f"hold_corr_closer_{mm}"] = (v.iloc[:, 1].abs() < v.iloc[:, 0].abs()).mean() if len(v) else np.nan
        return pd.Series(o)
    reg = H.groupby("region").apply(block)
    reg.loc["ALL (headline)"] = block(H)
    reg.loc["ALL incl. elevation-flagged"] = block(W)
    reg.round(2).to_csv(OUT / "region_summary.csv")
    print("\n" + reg.round(2).T.to_string())

    show = ["name", "region", "elev_diff", "RH_bias", "full_station_d_ge_28", "full_era5_err_d_ge_28",
            "hold_station_d_ge_28", "hold_raw_err_d_ge_28", "hold_corr_err_d_ge_28"]
    print("\nPER STATION (sorted by latitude)\n" + W.sort_values("lat")[show].round(1).to_string(index=False))

    import geopandas as gpd
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    sts = gpd.read_file(STATES)
    fig, ax = plt.subplots(1, 3, figsize=(18, 7))
    for a, col, lab, lim in [(ax[0], "RH_bias", "Jun-Sep RH: station - ERA5 (pts, hour-matched)", 8),
                             (ax[1], "hold_raw_err_d_ge_28", "Twb>=28 days/yr 2003-10: raw model - station", 60),
                             (ax[2], "hold_corr_err_d_ge_28", "Twb>=28 days/yr 2003-10: corrected - station", 60)]:
        sts.boundary.plot(ax=a, color="0.7", lw=0.4)
        g = W[W[col].notna()]
        sc = a.scatter(g.lon, g.lat, c=g[col].clip(-lim, lim), cmap="RdBu_r", vmin=-lim, vmax=lim, s=45,
                       edgecolor=np.where(g.headline, "k", "m"), linewidth=0.6)
        fig.colorbar(sc, ax=a, shrink=0.7); a.set_title(lab, fontsize=10); a.set_xlim(67, 98); a.set_ylim(6, 31)
    fig.suptitle(f"CHG-0716 station check, {len(MODELS)} models (magenta edge = |station - cell elevation| > 300 m)")
    fig.tight_layout(); fig.savefig(OUT / "bias_map.png", dpi=120)

    if args.models == "all":
        model_tables(L, W)


def model_tables(L: pd.DataFrame, W: pd.DataFrame) -> None:
    """CHG-0717: per-model holdout skill over the headline stations, and each model at the 7 named stations."""
    from scipy.stats import spearmanr
    H = L[(L.period == "2003-2010") & L.usaf.isin(W.usaf[W.headline])]
    st = H[H.source == "station"].set_index("usaf")
    met = ["twb_JJAS", "twb_p99", "d_ge_28"]
    out = []
    for m in MODELS:
        o = {"model": m}
        for k in ("raw", "corrected"):
            g = H[H.source == f"NEX {k} {m}"].set_index("usaf").reindex(st.index)
            for mm in met:
                e = g[mm] - st[mm]
                o[f"{k}_abserr_{mm}_median"] = e.abs().median()
                o[f"{k}_err_{mm}_median"] = e.median()
                o[f"{k}_rho_{mm}"] = spearmanr(g[mm], st[mm], nan_policy="omit").statistic
            hot = st.d_ge_28 >= 3                          # stations where >=28 C days are common
            o[f"{k}_err_d_ge_28_median_hot"] = (g.d_ge_28 - st.d_ge_28)[hot].median()
        o["n_stations"] = len(st)
        out.append(o)
    M = pd.DataFrame(out)
    for mm in met:                                         # robust z of each model's corrected error vs the others
        v = M[f"corrected_abserr_{mm}_median"]
        mad = (v - v.median()).abs().median()
        M[f"corrected_abserr_{mm}_z"] = (v - v.median()) / (1.4826 * mad) if mad > 0 else 0.0
    M["stands_out"] = (M[[f"corrected_abserr_{mm}_z" for mm in met]] > 3).any(axis=1)
    M.round(3).to_csv(OUT / "model_summary.csv", index=False)
    print("\nPER MODEL (holdout 2003-10, headline stations)\n" + M[["model", "n_stations",
          "raw_abserr_d_ge_28_median", "corrected_abserr_d_ge_28_median", "corrected_err_d_ge_28_median_hot",
          "raw_rho_d_ge_28", "corrected_rho_d_ge_28", "raw_err_twb_JJAS_median", "corrected_err_twb_JJAS_median",
          "corrected_rho_twb_JJAS", "stands_out"]].round(2).to_string(index=False))

    named = {v[0]: n for n, v in S.STATIONS.items()}
    N7 = L[(L.period == "2003-2010") & L.usaf.isin(named)].copy()
    N7["station"] = N7.usaf.map(named)
    N7 = N7.pivot_table(index="source", columns="station", values="d_ge_28")
    N7.round(2).to_csv(OUT / "model_named_stations.csv")
    print("\nTwb >= 28 C DAYS/YR 2003-10 AT THE NAMED STATIONS\n" + N7.round(1).to_string())


if __name__ == "__main__":
    main()
