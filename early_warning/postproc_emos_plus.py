"""Rainfall post-processing study, EMOS+ (CHG-1050, 2026-11-29): neighbourhood predictors and seasons.

Local research code; nothing here is used by the daily job. Builds on phase 1 (``postproc_emos``):
same data, same CSGD maths, same three folds by monsoon year, same held-out site-days.

What is new
-----------
1. Neighbourhood predictors at every point. For each member, the wettest value in the 3x3 block of
   IMD/ECMWF 0.25 deg grid points centred on the point (all within ~40 km). A 25 km radius cannot be
   used at grid points: neighbours are ~27 km apart, so it would contain only the point itself.
   ``nb_q90`` = 90th percentile across members of that wettest value (the NMEP idea of Schwartz and
   Sobash 2017, at the point); ``nb_md`` = mean absolute difference across members of it. Points on
   the edge of the stored 100 km window have a truncated block (fewer than 9 points); site cells are
   always well inside it.
2. Wider links (10 parameters; reduce exactly to phase 1 when a5 = b3 = b4 = 0):
       mu    = c_obs / a1 * log1p(expm1(a1) * (a2 + a3 * POP + a4 * M / c_fc + a5 * NB_Q90 / c_fc))
       sigma = b1 * sqrt(mu * c_obs) + b2 * MD + b3 * max(NB_Q90 - M, 0) + b4 * NB_MD
   so the spread can widen when nearby rain in the members is much heavier than the cell mean.
3. Seasons: separate parameters for SW monsoon (Jun-Sep), NE monsoon (Oct-Dec) and dry (Jan-May),
   for the semi-local and regional variants (a single site cell split three ways has too few heavy days).

Variants scored on the same held-out site-days as phase 1:
    raw, nmep (site NMEP-25 km, as in the bulletin), p1_site / p1_semilocal / p1_regional (phase 1),
    plus_semilocal / plus_regional          new predictors, one set of parameters all year
    plusseas_semilocal / plusseas_regional  new predictors and seasonal parameters

Tail is judged on wet days (obs >= 2.5 mm) and heavy days (obs >= 20 mm), not all days (dry days
with zero rain distort all-day quantile exceedance): share of observations above q75 / q90 / q95
(ideal 25 / 10 / 5 %), reliability tables at 10 and 20 mm, and needless "possible >= 10 mm" on dry days.
Units: mm per 24 h ending 08:30 IST. Missing ECMWF members are dropped (50 or 51 used); days without
an IMD grid are skipped; points with missing IMD values are dropped (as phase 1).

Example:
    ~/.venvs/postproc/bin/python -m early_warning.postproc_emos_plus             # build cache + run
    ~/.venvs/postproc/bin/python -m early_warning.postproc_emos_plus --workers 24
"""
from __future__ import annotations

import argparse
import glob
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import optimize, stats

from .postproc_emos import FOLDS, ROOT, add_climatology, build_features, csgd_crps, fold_of
from .verify_day1 import IMD_LAT0, IMD_LON0, IMD_STEP, km

SEASONS = {"sw": (6, 7, 8, 9), "ne": (10, 11, 12), "dry": (1, 2, 3, 4, 5)}
THRESHOLDS = (2.5, 10.0, 20.0)
QUANTILES = (0.25, 0.75, 0.9, 0.95)
WET_MM, HEAVY_MM, DRY_MM, POSSIBLE_MM = 2.5, 20.0, 2.5, 10.0
PRED = ("m", "pop", "md", "c_obs", "c_fc", "nb_q90", "nb_md")
#               a1          a2           a3         a4         a5         b1           b2         b3         b4         d
BOUNDS = [(0.05, 5.0), (1e-4, 5.0), (0.0, 10.0), (0.0, 10.0), (0.0, 10.0), (0.01, 5.0), (0.0, 5.0), (0.0, 5.0), (0.0, 5.0), (-5.0, 0.0)]
P0 = np.array([1.0, 0.05, 0.5, 0.8, 0.0, 0.8, 0.3, 0.0, 0.0, -0.5])


# ---------------------------------------------------------------- neighbourhood features
def block_neighbours(lat: np.ndarray, lon: np.ndarray) -> np.ndarray:
    """(n_points, 9) indices of the 3x3 block around each point, padded with the point itself."""
    ii = np.round((lat - IMD_LAT0) / IMD_STEP).astype(int)
    jj = np.round((lon - IMD_LON0) / IMD_STEP).astype(int)
    where = {(a, b): n for n, (a, b) in enumerate(zip(ii, jj))}
    nb = np.empty((len(lat), 9), dtype=int)
    for n, (a, b) in enumerate(zip(ii, jj)):
        idx = [where[(a + da, b + db)] for da in (-1, 0, 1) for db in (-1, 0, 1) if (a + da, b + db) in where]
        nb[n] = idx + [n] * (9 - len(idx))
    return nb


def mean_abs_difference(x: np.ndarray) -> np.ndarray:
    """Mean absolute difference between members (axis 0), via the sorted-sum formula."""
    n = len(x)
    if n < 2:
        return np.zeros(x.shape[1:])
    return (2 * np.arange(1, n + 1) - n - 1) @ np.sort(x, axis=0) * 2 / (n * (n - 1))


def neighbourhood_stats(rain: np.ndarray, nb: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(nb_q90, nb_md) per point from members x points ``rain`` and the block index ``nb``."""
    wettest = rain[:, nb].max(axis=2)                    # members x points
    return np.percentile(wettest, 90, axis=0), mean_abs_difference(wettest)


def build_nb_features(root: Path = ROOT) -> pd.DataFrame:
    """(day, pt, nb_q90, nb_md) for every stored point-day; cached as features_points_nb.parquet."""
    fp = root / "features_points_nb.parquet"
    if fp.exists():
        return pd.read_parquet(fp)
    files = sorted(glob.glob(str(root / "ecmwf_day1" / "month=*.npz")))
    z0 = np.load(files[0])
    nb = block_neighbours(z0["lat"], z0["lon"])
    parts = []
    for f in files:
        z = np.load(f)
        for d, r in zip(z["days"], z["rain"]):
            r = r[~np.isnan(r[:, 0])]
            q90, md = neighbourhood_stats(r, nb)
            parts.append(pd.DataFrame({"day": d, "pt": np.arange(r.shape[1]), "nb_q90": q90, "nb_md": md}))
    out = pd.concat(parts, ignore_index=True)
    out.to_parquet(fp)
    return out


# ---------------------------------------------------------------- CSGD with wider links
def season_of(day: pd.Series) -> pd.Series:
    """'sw' (Jun-Sep), 'ne' (Oct-Dec) or 'dry' (Jan-May) from the forecast day."""
    month = pd.to_datetime(day).dt.month
    out = pd.Series("dry", index=day.index)
    for name, months in SEASONS.items():
        out[month.isin(months)] = name
    return out


def params(p: np.ndarray, X: dict) -> tuple[np.ndarray, np.ndarray, float]:
    """(k, theta, delta) of the CSGD from the 10 parameters and predictors X."""
    a1, a2, a3, a4, a5, b1, b2, b3, b4, d = p
    arg = np.clip(a2 + a3 * X["pop"] + (a4 * X["m"] + a5 * X["nb_q90"]) / X["c_fc"], 1e-6, None)
    mu = np.clip(X["c_obs"] / a1 * np.log1p(np.expm1(a1) * arg), 1e-3, None)
    sigma = np.clip(b1 * np.sqrt(mu * X["c_obs"]) + b2 * X["md"] + b3 * np.maximum(X["nb_q90"] - X["m"], 0.0)
                    + b4 * X["nb_md"], 1e-3, None)
    return (mu / sigma) ** 2, sigma ** 2 / mu, float(d)


def fit(X: dict, y: np.ndarray, max_rows: int = 250_000, seed: int = 0) -> np.ndarray:
    """Parameters minimising mean closed-form CRPS (L-BFGS-B); large sets are subsampled."""
    if len(y) > max_rows:
        idx = np.random.default_rng(seed).choice(len(y), max_rows, replace=False)
        X, y = {k: v[idx] for k, v in X.items()}, y[idx]

    def loss(p):
        v = csgd_crps(y, *params(p, X))
        return float(np.mean(v)) if np.all(np.isfinite(v)) else 1e6
    return optimize.minimize(loss, P0, method="L-BFGS-B", bounds=BOUNDS, options={"maxiter": 300}).x


def predict(p: np.ndarray, X: dict, y: np.ndarray | None = None) -> dict:
    """Threshold probabilities, quantiles and (if ``y`` is given) CRPS."""
    k, theta, d = params(p, X)
    out = {f"p{t:g}": 1 - stats.gamma.cdf(t - d, k, scale=theta) for t in THRESHOLDS}
    p0 = stats.gamma.cdf(-d, k, scale=theta)
    for q in QUANTILES:
        out[f"q{round(q * 100)}"] = np.where(q <= p0, 0.0, np.maximum(0.0, d + stats.gamma.ppf(q, k, scale=theta)))
    if y is not None:
        out["crps"] = csgd_crps(y, k, theta, d)
    return out


def _X(df: pd.DataFrame) -> dict:
    return {k: df[k].to_numpy(float) for k in PRED}


def _fit_df(df: pd.DataFrame) -> np.ndarray:
    return fit(_X(df), df["obs"].to_numpy(float))


# ---------------------------------------------------------------- study
_G: dict = {}


def _init(P: pd.DataFrame, near: dict) -> None:
    _G["P"], _G["near"] = P, near


def _site_job(args: tuple) -> tuple[str, str, dict]:
    """Fit the semi-local variants for one (fold, site); returns seasonal and all-year parameters."""
    fold, sid = args
    P, near = _G["P"], _G["near"]
    train = P[(P["fold"] != fold) & P["pt"].isin(near[sid])]
    tr = add_climatology(P[P["fold"] != fold], train)
    out = {"all": _fit_df(tr)}
    for s in SEASONS:
        out[s] = _fit_df(tr[tr["season"] == s])
    return fold, sid, out


def _apply(rows: pd.DataFrame, test: pd.DataFrame, name: str, p_all: np.ndarray, p_seas: dict) -> None:
    """Write predictions of the all-year (plus_*) and seasonal (plusseas_*) fits into ``rows``."""
    y = test["obs"].to_numpy(float)
    for variant, pick in ((f"plus_{name}", None), (f"plusseas_{name}", test["season"].to_numpy())):
        cols: dict[str, np.ndarray] = {}
        for s in (["all"] if pick is None else list(SEASONS)):
            mask = np.ones(len(test), bool) if pick is None else pick == s
            if not mask.any():
                continue
            pr = predict(p_all if pick is None else p_seas[s], {k: v[mask] for k, v in _X(test).items()}, y[mask])
            for key, v in pr.items():
                cols.setdefault(key, np.full(len(test), np.nan))[mask] = v
        for key, v in cols.items():
            rows.loc[test.index, f"{key}_{variant}"] = v


def run(P: pd.DataFrame, S: pd.DataFrame, workers: int = 24) -> pd.DataFrame:
    """Held-out predictions of the four EMOS+ variants at the site cells (rows of S, all folds)."""
    from .sites import load_units

    units = {u.site_id: u for u in load_units()}
    z0 = np.load(sorted(glob.glob(str(ROOT / "ecmwf_day1" / "month=*.npz")))[0])
    lat, lon = z0["lat"], z0["lon"]
    near = {sid: [i for i, (a, b) in enumerate(zip(lat, lon)) if km(u.latitude, u.longitude, a, b) <= 100.0]
            for sid, u in units.items() if sid in set(S["site_id"])}
    R = S.copy()
    t0 = time.time()
    jobs = [(f, sid) for f in FOLDS for sid in sorted(S.loc[S["fold"] == f, "site_id"].unique())]
    with ProcessPoolExecutor(workers, initializer=_init, initargs=(P, near)) as ex:
        semi = {}
        for n, (fold, sid, ps) in enumerate(ex.map(_site_job, jobs), 1):
            semi[(fold, sid)] = ps
            if n in (1, 10) or n % 25 == 0 or n == len(jobs):
                print(f"  semi-local fits {n}/{len(jobs)} ({time.time() - t0:.0f} s)", flush=True)
    for fold in FOLDS:
        tr_all = P[P["fold"] != fold]
        reg = {}
        for r in sorted(tr_all["region"].unique()):
            tr = add_climatology(tr_all, tr_all[tr_all["region"] == r])
            reg[r] = {"all": _fit_df(tr), **{s: _fit_df(tr[tr["season"] == s]) for s in SEASONS}}
        print(f"  fold {fold}: regional fits done ({time.time() - t0:.0f} s)", flush=True)
        for sid, rows in R[R["fold"] == fold].groupby("site_id"):
            test = add_climatology(tr_all, rows).set_axis(rows.index)
            ps = semi[(fold, sid)]
            _apply(R, test, "semilocal", ps["all"], ps)
            pr = reg[rows["region"].iloc[0]]
            _apply(R, test, "regional", pr["all"], pr)
    return R


# ---------------------------------------------------------------- scores
METHODS = ("raw", "nmep", "p1_site", "p1_semilocal", "p1_regional",
           "plus_semilocal", "plus_regional", "plusseas_semilocal", "plusseas_regional")


def _share_above(R: pd.DataFrame, col: str, mask: pd.Series) -> float:
    return 100 * float((R.loc[mask, "obs"] > R.loc[mask, col]).mean()) if col in R and mask.any() else np.nan


def scores(R: pd.DataFrame) -> pd.DataFrame:
    """One row per method: CRPS, Brier, wet/heavy-day quantile exceedance, warnings."""
    wet, heavy, dry = R["obs"] >= WET_MM, R["obs"] >= HEAVY_MM, R["obs"] < DRY_MM
    rows = []
    for name in METHODS:
        if f"q90_{name}" not in R:
            continue
        r = {"method": name, "n_days": len(R), "n_heavy": int(heavy.sum())}
        if f"crps_{name}" in R:
            r["CRPS"] = R[f"crps_{name}"].mean()
            r["CRPSS_vs_raw_%"] = 100 * (1 - R[f"crps_{name}"].mean() / R["crps_raw"].mean())
        for t in THRESHOLDS:
            if f"p{t:g}_{name}" in R:
                r[f"Brier_{t:g}"] = ((R[f"p{t:g}_{name}"] - (R["obs"] >= t)) ** 2).mean()
        for q in (75, 90, 95):
            r[f"wet>q{q}_%"] = _share_above(R, f"q{q}_{name}", wet)
            r[f"heavy>q{q}_%"] = _share_above(R, f"q{q}_{name}", heavy)
        q90 = R[f"q90_{name}"]
        for t in (10, 20):
            r[f"warned_{t}_%"] = 100 * (q90[R["obs"] >= t] >= POSSIBLE_MM).mean()
        r["needless_%dry"] = 100 * (q90[dry] >= POSSIBLE_MM).mean()
        rows.append(r)
    return pd.DataFrame(rows)


def reliability(R: pd.DataFrame, bins=(0, .05, .15, .3, .5, .7, .85, 1.0001)) -> pd.DataFrame:
    """Forecast-probability bins vs observed frequency at 10 and 20 mm, per method."""
    out = []
    for name in METHODS:
        for t in (10, 20):
            col = f"p{t}_{name}"
            if col not in R:
                continue
            b = pd.cut(R[col], bins, right=False)
            g = R.assign(ev=(R["obs"] >= t).astype(float)).groupby(b, observed=True)
            out.append(pd.DataFrame({"method": name, "mm": t, "bin": g.size().index.astype(str), "n": g.size().values,
                                     "mean_forecast": g[col].mean().values, "observed": g["ev"].mean().values}))
    return pd.concat(out, ignore_index=True)


def load_phase1(R: pd.DataFrame, root: Path = ROOT) -> pd.DataFrame:
    """Join phase 1 held-out predictions (renamed p1_*) onto the site-day rows."""
    H = pd.read_parquet(root / "heldout_sites.parquet")
    keep = {c: f"{c.rsplit('_', 1)[0]}_p1_{c.rsplit('_', 1)[1]}" for c in H.columns
            if c.rsplit("_", 1)[-1] in ("site", "semilocal", "regional") and c.split("_")[0] != "site"}
    return R.merge(H[["day", "site_id", *keep]].rename(columns=keep), on=["day", "site_id"], how="left")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--workers", type=int, default=24, help="processes for the semi-local fits (default 24)")
    a = ap.parse_args(argv)
    t0 = time.time()
    P, S = build_features()
    nbf = build_nb_features()
    print(f"neighbourhood features: {len(nbf):,} point-days ({time.time() - t0:.0f} s)", flush=True)
    P = P.merge(nbf, on=["day", "pt"], how="left")
    S = S.merge(nbf, on=["day", "pt"], how="left")
    for df in (P, S):
        if df[["nb_q90", "nb_md"]].isna().any().any():
            raise SystemExit("missing neighbourhood features for some point-days")
        df["fold"], df["season"] = fold_of(df["day"]), season_of(df["day"])
    R = load_phase1(run(P, S, a.workers))
    R.to_parquet(ROOT / "heldout_sites_plus.parquet")
    pd.set_option("display.width", 260)
    pd.set_option("display.max_columns", 40)
    pd.set_option("display.float_format", "{:.3f}".format)
    s = scores(R)
    s.to_csv(ROOT / "scores_plus_overall.csv", index=False)
    print("\nheld-out scores at the site cells, all folds:\n" + s.to_string(index=False))
    by = pd.concat([scores(g).assign(fold=f) for f, g in R.groupby("fold")]
                   + [scores(g).assign(season=s_) for s_, g in R.groupby("season")])
    by.to_csv(ROOT / "scores_plus_by_fold_season.csv", index=False)
    rel = reliability(R)
    rel.to_csv(ROOT / "reliability_plus.csv", index=False)
    cols = ["CRPSS_vs_raw_%", "heavy>q90_%", "needless_%dry"]
    for key in ("fold", "season"):
        sub = by[by[key].notna()]
        print(f"\nby {key}:\n" + sub.pivot(index="method", columns=key, values=cols).to_string())
    print(f"\ntotal {time.time() - t0:.0f} s", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
