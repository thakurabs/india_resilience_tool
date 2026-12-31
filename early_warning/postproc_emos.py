"""Rainfall post-processing study, phase 1: CSGD-EMOS with year-by-year cross-validation (2026-11-29).

Local research code; nothing here is used by the daily job.

Data: ECMWF ensemble day-1 rain (IMD's window, 08:30-08:30 IST) at the 1,244 IMD grid points within
100 km of the sites (``training_data``), paired with IMD real-time gridded rainfall at the same
points, 2 Feb 2024 - 28 Nov 2026.

Model: EMOS with a censored, shifted gamma distribution (CSGD; Scheuerer and Hamill 2015, Mon. Wea.
Rev. 143, 4578-4596, https://doi.org/10.1175/MWR-D-15-0061.1). For each point-day the predictive
distribution is a gamma (mean mu, sd sigma) shifted by delta < 0 and censored at 0, so
P(rain = 0) = G(-delta). Links (adapted from the paper; climatologies from the TRAINING years only):
    mu    = c_obs / a1 * log1p(expm1(a1) * (a2 + a3 * POP + a4 * M / c_fc))
    sigma = b1 * sqrt(mu * c_obs) + b2 * MD
    delta = d (fitted, bounded to [-5, 0] mm)
M = ensemble mean, POP = fraction of members above 0.2 mm, MD = mean absolute difference between
members, c_obs / c_fc = observed / forecast mean rain of the point in that calendar month (training
years, floor 0.1 mm). Fitted by minimising the closed-form CRPS (L-BFGS-B, bounded parameters).

Variants (each predicts at the 36 site cells):
    site       trained on the site's own grid cell only
    semilocal  trained on every point within 100 km of the site
    regional   trained on all points of the site's region (south, east, west, north, northeast)

Cross-validation: three folds by monsoon year (A: 2 Feb 2024-31 May 2025, B: 1 Jun 2025-31 May
2026, C: 1 Jun 2026-28 Nov 2026); each is held out in turn and the model trains on the other two.
Splits are by date only, so neighbouring points of the same day are never split across train/test.

Scores on held-out days at the site cells: CRPS (and skill vs the raw ensemble), Brier score for
>= 2.5, 10 and 20 mm, share of observations above the 75th / 90th percentile (ideal 25 % / 10 %),
and for "up to N mm possible" (90th percentile) the same measures as the NMEP backtest: 10/20 mm
events warned (possible >= 10 mm) and needless warnings on dry days (< 2.5 mm, possible >= 10 mm).
The raw ensemble and NMEP-25 km are scored on the same days.

Example:
    python -m early_warning.postproc_emos                # build features (cached) and run the study
"""
from __future__ import annotations

import argparse
import glob
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy import optimize, special, stats

from .config import DATA_DIR

ROOT = DATA_DIR / "experiments" / "postproc"
FOLDS = {"A": ("2024-02-02", "2025-05-31"), "B": ("2025-06-01", "2026-05-31"), "C": ("2026-06-01", "2026-11-28")}
THRESHOLDS = (2.5, 10.0, 20.0)
REGION = {"Tamil Nadu": "south", "Karnataka": "south", "Andhra Pradesh": "south", "Telangana": "south", "Kerala": "south",
          "West Bengal": "east", "Odisha": "east", "Jharkhand": "east", "Bihar": "east", "Chhattisgarh": "east",
          "Maharashtra": "west", "Gujarat": "west", "Rajasthan": "west", "Madhya Pradesh": "west",
          "Delhi": "north", "Uttar Pradesh": "north", "Punjab": "north", "Jammu & Kashmir": "north", "Haryana": "north",
          "Assam": "northeast", "Tripura": "northeast"}
POP_MM = 0.2


# ---------------------------------------------------------------- CSGD
def csgd_crps(y, k, theta, delta):
    """Closed-form CRPS of the censored, shifted gamma (Scheuerer and Hamill 2015, eq. 5)."""
    yt, ct = (y - delta) / theta, -delta / theta
    G = special.gammainc
    gk_c, gk1_c, gk_y, gk1_y = G(k, ct), G(k + 1, ct), G(k, yt), G(k + 1, yt)
    beta = np.exp(special.betaln(0.5, k + 0.5))
    return theta * (yt * (2 * gk_y - 1) - ct * gk_c ** 2
                    + k * (1 + 2 * gk_c * gk1_c - gk_c ** 2 - 2 * gk1_y)
                    - k / np.pi * beta * (1 - G(2 * k, 2 * ct)))


def csgd_params(p, X):
    """(k, theta, delta, mu, sigma) from parameters ``p`` and predictors X (dict of arrays)."""
    a1, a2, a3, a4, b1, b2, d = p
    arg = np.clip(a2 + a3 * X["pop"] + a4 * X["m"] / X["c_fc"], 1e-6, None)
    mu = np.clip(X["c_obs"] / a1 * np.log1p(np.expm1(a1) * arg), 1e-3, None)
    sigma = np.clip(b1 * np.sqrt(mu * X["c_obs"]) + b2 * X["md"], 1e-3, None)
    k = (mu / sigma) ** 2
    theta = sigma ** 2 / mu
    return k, theta, d, mu, sigma


BOUNDS = [(0.05, 5.0), (1e-4, 5.0), (0.0, 10.0), (0.0, 10.0), (0.01, 5.0), (0.0, 5.0), (-5.0, 0.0)]
P0 = np.array([1.0, 0.05, 0.5, 0.8, 0.8, 0.3, -0.5])


def fit(X: dict, y: np.ndarray, max_rows: int = 250_000, seed: int = 0) -> np.ndarray:
    """Parameters minimising mean CRPS on (X, y); large sets are subsampled for speed."""
    if len(y) > max_rows:
        idx = np.random.default_rng(seed).choice(len(y), max_rows, replace=False)
        X, y = {k: v[idx] for k, v in X.items()}, y[idx]

    def loss(p):
        k, theta, d, _mu, _s = csgd_params(p, X)
        v = csgd_crps(y, k, theta, d)
        return float(np.mean(v)) if np.all(np.isfinite(v)) else 1e6
    res = optimize.minimize(loss, P0, method="L-BFGS-B", bounds=BOUNDS, options={"maxiter": 300})
    return res.x


def predict(p, X: dict) -> dict:
    """CSGD probabilities of the thresholds and the 25th/75th/90th percentiles."""
    k, theta, d, _mu, _s = csgd_params(p, X)
    out = {f"p{t:g}": 1 - stats.gamma.cdf(t - d, k, scale=theta) for t in THRESHOLDS}
    p0 = stats.gamma.cdf(-d, k, scale=theta)
    for q in (0.25, 0.75, 0.9):
        out[f"q{int(q * 100)}"] = np.where(q <= p0, 0.0, np.maximum(0.0, d + stats.gamma.ppf(q, k, scale=theta)))
    out["k"], out["theta"], out["delta"] = k, theta, np.full_like(k, d)
    return out


# ---------------------------------------------------------------- features
def build_features(root: Path = ROOT) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Point-day features (all points) and site-cell rows with NMEP-25 km; cached as parquet."""
    from .sites import load_units
    from .verify_day1 import IMD_LAT0, IMD_LON0, IMD_STEP, imd_grid, km

    fp, fs = root / "features_points.parquet", root / "features_sites.parquet"
    if fp.exists() and fs.exists():
        return pd.read_parquet(fp), pd.read_parquet(fs)
    files = sorted(glob.glob(str(root / "ecmwf_day1" / "month=*.npz")))
    z0 = np.load(files[0])
    lat, lon = z0["lat"], z0["lon"]
    units = load_units()
    nearest = [min(units, key=lambda u: km(u.latitude, u.longitude, a, b)) for a, b in zip(lat, lon)]
    region = np.array([REGION.get(u.state, "other") for u in nearest])
    ii, jj = np.round((lat - IMD_LAT0) / IMD_STEP).astype(int), np.round((lon - IMD_LON0) / IMD_STEP).astype(int)
    site_cell = {u.site_id: int(np.argmin([(a - round(u.latitude / .25) * .25) ** 2 + (b - round(u.longitude / .25) * .25) ** 2
                                           for a, b in zip(lat, lon)])) for u in units}
    nb25 = {u.site_id: np.where([km(u.latitude, u.longitude, a, b) <= 25.0 for a, b in zip(lat, lon)])[0] for u in units}
    pts, sites = [], []
    for f in files:
        z = np.load(f)
        for d, r in zip(z["days"], z["rain"]):
            g = imd_grid(pd.Timestamp(d) + pd.Timedelta(days=1))
            if g is None:
                continue
            r = r[~np.isnan(r[:, 0])]                         # members present (50 or 51)
            obs = g[ii, jj]
            srt = np.sort(r, axis=0)
            n = len(r)
            md = (2 * np.arange(1, n + 1) - n - 1) @ srt * 2 / (n * (n - 1)) if n > 1 else np.zeros(r.shape[1])
            mae = np.mean(np.abs(r - obs), axis=0)
            pts.append(pd.DataFrame({
                "day": d, "pt": np.arange(len(lat)), "region": region, "obs": obs, "m": r.mean(0), "pop": (r > POP_MM).mean(0),
                "md": md, "crps_raw": mae - 0.5 * md, "q25_raw": np.percentile(r, 25, 0), "q75_raw": np.percentile(r, 75, 0),
                "q90_raw": np.percentile(r, 90, 0), **{f"p{t:g}_raw": (r >= t).mean(0) for t in THRESHOLDS}}))
            for sid, c in site_cell.items():
                nmep = np.percentile(r[:, nb25[sid]].max(axis=1), 90) if len(nb25[sid]) else np.nan
                sites.append((d, sid, c, nmep))
    P = pd.concat(pts, ignore_index=True).dropna(subset=["obs"])
    S = pd.DataFrame(sites, columns=["day", "site_id", "pt", "q90_nmep"])
    S = S.merge(P, on=["day", "pt"], how="inner")
    root.mkdir(parents=True, exist_ok=True)
    P.to_parquet(fp)
    S.to_parquet(fs)
    return P, S


def fold_of(day: pd.Series) -> pd.Series:
    d = pd.to_datetime(day)
    out = pd.Series("", index=day.index)
    for name, (a, b) in FOLDS.items():
        out[(d >= a) & (d <= b)] = name
    return out


def add_climatology(train: pd.DataFrame, rows: pd.DataFrame) -> pd.DataFrame:
    """c_obs / c_fc per point and calendar month from the training rows (floor 0.1 mm)."""
    c = train.assign(month=pd.to_datetime(train["day"]).dt.month).groupby(["pt", "month"]).agg(
        c_obs=("obs", "mean"), c_fc=("m", "mean")).reset_index()
    r = rows.assign(month=pd.to_datetime(rows["day"]).dt.month).merge(c, on=["pt", "month"], how="left")
    for col in ("c_obs", "c_fc"):
        r[col] = r[col].fillna(r[col].median()).clip(lower=0.1)
    return r


def _X(df: pd.DataFrame) -> dict:
    return {k: df[k].to_numpy(float) for k in ("m", "pop", "md", "c_obs", "c_fc")}


# ---------------------------------------------------------------- study
def run(P: pd.DataFrame, S: pd.DataFrame) -> pd.DataFrame:
    """Held-out predictions at the site cells for the three EMOS variants (rows of S, all folds)."""
    from .sites import load_units
    from .verify_day1 import km

    units = {u.site_id: u for u in load_units()}
    P = P.assign(fold=fold_of(P["day"]))
    S = S.assign(fold=fold_of(S["day"]))
    pts_ll = P.drop_duplicates("pt").set_index("pt")
    lat_lon = None
    out = []
    for fold in FOLDS:
        train_all, test_sites = P[P["fold"] != fold], S[S["fold"] == fold]
        print(f"fold {fold}: train {len(train_all):,} point-days, test {len(test_sites):,} site-days", flush=True)
        reg_params = {}
        for reg in sorted(train_all["region"].unique()):
            tr = add_climatology(train_all, train_all[train_all["region"] == reg])
            reg_params[reg] = fit(_X(tr), tr["obs"].to_numpy(float))
        for sid, rows in test_sites.groupby("site_id"):
            u = units[sid]
            cell = int(rows["pt"].iloc[0])
            test = add_climatology(train_all, rows)
            preds = {}
            own = add_climatology(train_all, train_all[train_all["pt"] == cell])
            preds["site"] = predict(fit(_X(own), own["obs"].to_numpy(float)), _X(test))
            if lat_lon is None:
                from .training_data import grid_points
                lat_lon = grid_points(list(units.values()))
            near = [i for i, (a, b) in enumerate(zip(*lat_lon)) if km(u.latitude, u.longitude, a, b) <= 100.0]
            semi = add_climatology(train_all, train_all[train_all["pt"].isin(near)])
            preds["semilocal"] = predict(fit(_X(semi), semi["obs"].to_numpy(float)), _X(test))
            preds["regional"] = predict(reg_params[rows["region"].iloc[0]], _X(test))
            res = rows.copy()
            for name, pr in preds.items():
                for key in ("p2.5", "p10", "p20", "q25", "q75", "q90"):
                    res[f"{key}_{name}"] = pr[key]
                res[f"crps_{name}"] = csgd_crps(res["obs"].to_numpy(float), pr["k"], pr["theta"], pr["delta"])
            out.append(res)
    return pd.concat(out, ignore_index=True)


def scores(R: pd.DataFrame) -> pd.DataFrame:
    rows = []
    dry = R["obs"] < 2.5
    for name in ("raw", "nmep", "site", "semilocal", "regional"):
        r = {"method": name}
        if f"crps_{name}" in R:
            r["CRPS"] = R[f"crps_{name}"].mean()
            r["CRPSS_vs_raw_%"] = 100 * (1 - R[f"crps_{name}"].mean() / R["crps_raw"].mean())
            for t in THRESHOLDS:
                r[f"Brier_{t:g}"] = ((R[f"p{t:g}_{name}"] - (R["obs"] >= t)) ** 2).mean()
            r["obs>q75_%"] = 100 * (R["obs"] > R[f"q75_{name}"]).mean()
        q90 = R[f"q90_{name}"]
        r["obs>q90_%"] = 100 * (R["obs"] > q90).mean()
        for t in (10, 20):
            ev = R["obs"] >= t
            r[f"warned_{t}_%"] = 100 * (q90[ev] >= 10).mean()
        r["needless_%dry"] = 100 * (q90[dry] >= 10).mean()
        rows.append(r)
    return pd.DataFrame(rows)


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter).parse_args(argv)
    P, S = build_features()
    print(f"features: {len(P):,} point-days, {len(S):,} site-days", flush=True)
    R = run(P, S)
    R.to_parquet(ROOT / "heldout_sites.parquet")
    pd.set_option("display.width", 240)
    pd.set_option("display.float_format", "{:.3f}".format)
    s = scores(R)
    s.to_csv(ROOT / "scores_overall.csv", index=False)
    print("\nheld-out scores at the 36 site cells, all three folds:\n" + s.to_string(index=False))
    by_fold = pd.concat([scores(g).assign(fold=f) for f, g in R.groupby("fold")])
    by_fold.to_csv(ROOT / "scores_by_fold.csv", index=False)
    print("\nby fold (CRPSS vs raw, %):\n" + by_fold.pivot(index="method", columns="fold", values="CRPSS_vs_raw_%").to_string())
    return 0


if __name__ == "__main__":
    sys.exit(main())
