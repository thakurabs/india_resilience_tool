"""AIFS vs IFS day-1 rain against IMD at the sites (CHG-1052, 2026-11-29). Local research code.

Question: on "Bargur-like" days (IMD >= 20 mm at a site cell while the IFS ensemble's "possible"
value was below 20 mm), did ECMWF's machine-learning ensemble (AIFS ENS) see more? Judged on ALL
days, so a model that just forecasts more rain pays for its needless warnings.

Data
    IFS ENS: ``experiments/postproc/ecmwf_day1`` (``training_data``), exact IMD window 03-03 UTC.
    AIFS ENS: the 12 UTC run of D-1 from ECMWF open data (Google, then AWS), control (``-cf`` file)
    and 50 perturbed members (``-pf``), operational from 1 Jul 2025. AIFS has 6-hourly steps only,
    so the IMD window 03 UTC D -> 03 UTC D+1 (steps 15 -> 39) is approximated by averaging the
    accumulations either side: tp(15) ~ (tp(12) + tp(18)) / 2, tp(39) ~ (tp(36) + tp(42)) / 2,
    exact when rain is uniform within those 6 h. To measure the cost of that approximation, IFS is
    also fetched the same 6-hourly way on every 10th day (``ifs6h_day1``).
    Rain in mm per 24 h; points are the 1,244 IMD/ECMWF 0.25 deg points within 100 km of the sites.
    Missing members are NaN and dropped; a day missing on both mirrors is left out and reported.

Scores, raw ensembles only (no post-processing), at the 36 site cells, IMD real-time grid as truth:
    CRPS, Brier and ROC area at 2.5 / 10 / 20 mm (chance = share of members at or above), and for
    "possible" (NMEP-25 km, as in the bulletin): days shown (>= 10 mm), observed above it when
    shown, 20 mm events warned, needless warnings on dry days (< 2.5 mm). Models: IFS, AIFS and
    the two combined (all members pooled). Breakdowns: the Bargur-like cases, the reverse (AIFS
    "possible" >= 20 mm and IMD < 10 mm), and Bargur on 26-27 Nov 2026.

Examples:
    ~/.venvs/ews/bin/python -m early_warning.aifs_compare download --start 2025-07-02 --end 2026-11-28
    ~/.venvs/ews/bin/python -m early_warning.aifs_compare compare
"""
from __future__ import annotations

import argparse
import glob
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

from .config import DATA_DIR
from .training_data import AWS, GOOGLE, MEMBERS, _get, flat_index, grid_points

ROOT = DATA_DIR / "experiments" / "postproc"
AIFS_DIR, IFS_DIR, IFS6_DIR = ROOT / "aifs_day1", ROOT / "ecmwf_day1", ROOT / "ifs6h_day1"
STEPS_6H = (12, 18, 36, 42)
THRESHOLDS = (2.5, 10.0, 20.0)
POSSIBLE_MM, DRY_MM, HEAVY_MM = 10.0, 2.5, 20.0
IFS6_EVERY = 10


# ---------------------------------------------------------------- download
def aifs_paths(run: pd.Timestamp, step: int) -> list[str]:
    """Open-data paths (no extension) of the AIFS ENS control and perturbed files for one step."""
    d = f"{run:%Y%m%d}"
    return [f"{d}/12z/aifs-ens/0p25/enfo/{d}120000-{step}h-enfo-{kind}" for kind in ("cf", "pf")]


def ifs_paths(run: pd.Timestamp, step: int) -> list[str]:
    """Open-data path of the IFS ENS file (control and perturbed together) for one step."""
    d = f"{run:%Y%m%d}"
    return [f"{d}/12z/ifs/0p25/enfo/{d}120000-{step}h-enfo-ef"]


def _fields(paths: list[str], flat: np.ndarray, threads: int = 24) -> dict[int, np.ndarray]:
    """member -> tp (mm since run start) at the flat indices, from every file in ``paths``."""
    import eccodes

    jobs = []
    for path in paths:
        for base in (GOOGLE, AWS):
            try:
                idx = [json.loads(l) for l in _get(f"{base}/{path}.index").text.splitlines() if l]
            except RuntimeError:
                continue
            jobs += [(base, path, e) for e in idx if e.get("param") == "tp"]
            break
        else:
            raise RuntimeError(f"no index for {path}")

    def one(job):
        base, path, e = job
        blob = _get(f"{base}/{path}.grib2", {"Range": f"bytes={e['_offset']}-{e['_offset'] + e['_length'] - 1}"}).content
        g = eccodes.codes_new_from_message(blob)
        try:
            vals = np.asarray(eccodes.codes_get_double_elements(g, "values", flat.tolist()))
            scale = 1000.0 if eccodes.codes_get(g, "units") == "m" else 1.0     # IFS m, AIFS kg m-2 (= mm)
            return int(eccodes.codes_get(g, "number")), vals * scale
        finally:
            eccodes.codes_release(g)
    with ThreadPoolExecutor(threads) as pool:
        return dict(pool.map(one, jobs))


def window_from_6h(t12: np.ndarray, t18: np.ndarray, t36: np.ndarray, t42: np.ndarray) -> np.ndarray:
    """Rain 03 -> 03 UTC (steps 15 -> 39) from 6-hourly accumulations, by averaging either side."""
    return np.clip((t36 + t42) / 2.0 - (t12 + t18) / 2.0, 0.0, None)


def day_rain_6h(day: pd.Timestamp, flat: np.ndarray, paths=aifs_paths) -> np.ndarray:
    """members x points rain (mm) over IMD's day starting 03 UTC on ``day``, from 6-hourly steps."""
    run = (day - pd.Timedelta(days=1) + pd.Timedelta(hours=12)).tz_localize("UTC")
    f = [_fields(paths(run, s), flat) for s in STEPS_6H]
    out = np.full((MEMBERS, len(flat)), np.nan, dtype="float32")
    for m in set(f[0]) & set(f[1]) & set(f[2]) & set(f[3]):
        if 0 <= m < MEMBERS:
            out[m] = window_from_6h(*(x[m] for x in f))
    return out


def download(start: str, end: str, out: Path, paths=aifs_paths, every: int = 1) -> None:
    """Monthly ``month=YYYY-MM.npz`` files (same layout as ``training_data``); done months are skipped."""
    from .sites import load_units

    out.mkdir(parents=True, exist_ok=True)
    lat, lon = grid_points(load_units())
    flat = flat_index(lat, lon)
    t0 = time.time()
    all_days = pd.date_range(start, end, freq="D")[::every]
    for month, days in pd.Series(all_days).groupby(all_days.to_period("M")):
        path = out / f"month={month}.npz"
        if path.exists():
            print(f"{month}: done before, skipped", flush=True)
            continue
        got, arrays, missing = [], [], []
        for day in days:
            try:
                arrays.append(day_rain_6h(pd.Timestamp(day), flat, paths))
                got.append(f"{day:%Y%m%d}")
            except Exception as exc:  # missing on both mirrors: leave it out, say so
                missing.append(f"{day:%Y%m%d} ({exc!s:.80})")
        if arrays:
            np.savez_compressed(path, days=np.array(got), lat=lat, lon=lon, rain=np.stack(arrays))
        print(f"{month}: {len(got)} days, {len(missing)} missing {missing[:3]} | {(time.time() - t0) / 60:.1f} min",
              flush=True)


# ---------------------------------------------------------------- features
def load_rain(folder: Path) -> tuple[dict[str, np.ndarray], np.ndarray, np.ndarray]:
    """day -> members x points (members present only), plus lat/lon of the points."""
    out, lat, lon = {}, None, None
    for f in sorted(glob.glob(str(folder / "month=*.npz"))):
        z = np.load(f)
        lat, lon = z["lat"], z["lon"]
        for d, r in zip(z["days"], z["rain"]):
            out[str(d)] = r[~np.isnan(r).all(axis=1)]              # drop missing member slots
    return out, lat, lon


def ensemble_features(r: np.ndarray, cell: int, nb: np.ndarray, obs: float) -> dict:
    """Raw-ensemble numbers at one site cell: chances, quantiles, NMEP-25 km and CRPS."""
    x = r[:, cell]
    n = len(x)
    srt = np.sort(x)
    md = (2 * np.arange(1, n + 1) - n - 1) @ srt * 2 / (n * (n - 1)) if n > 1 else 0.0
    return {"n": n, "m": x.mean(), **{f"p{t:g}": (x >= t).mean() for t in THRESHOLDS},
            "q90": np.percentile(x, 90),
            "nmep": np.percentile(r[:, nb].max(axis=1), 90) if len(nb) else np.nan,
            "crps": np.abs(x - obs).mean() - 0.5 * md}


def site_rows(S: pd.DataFrame, models: dict[str, dict[str, np.ndarray]], lat, lon) -> pd.DataFrame:
    """One row per (day, site) with every model's features; only days present in all models."""
    from .sites import load_units
    from .verify_day1 import km

    units = {u.site_id: u for u in load_units()}
    nb25 = {sid: np.where([km(u.latitude, u.longitude, a, b) <= 25.0 for a, b in zip(lat, lon)])[0]
            for sid, u in units.items()}
    days = set.intersection(*(set(m) for m in models.values()))
    rows = []
    for rec in S[S["day"].isin(days)].itertuples(index=False):
        row = {"day": rec.day, "site_id": rec.site_id, "obs": rec.obs}
        for name, rain in models.items():
            for k, v in ensemble_features(rain[rec.day], int(rec.pt), nb25[rec.site_id], rec.obs).items():
                row[f"{k}_{name}"] = v
        rows.append(row)
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- scores
def roc_area(p: np.ndarray, event: np.ndarray) -> float:
    """Area under the ROC curve (Mann-Whitney, ties counted half); NaN without both classes."""
    p, event = np.asarray(p, float), np.asarray(event, bool)
    n1, n0 = event.sum(), (~event).sum()
    if n1 == 0 or n0 == 0:
        return np.nan
    ranks = pd.Series(p).rank(method="average").to_numpy()
    return float((ranks[event].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))


def scores(R: pd.DataFrame, names: list[str], ref: str = "ifs") -> pd.DataFrame:
    """One row per model: CRPS (skill vs ``ref``), Brier, ROC area and "possible" statistics."""
    dry, out = R["obs"] < DRY_MM, []
    for name in names:
        r = {"model": name, "site_days": len(R)}
        if f"crps_{name}" in R:
            r["CRPS"] = R[f"crps_{name}"].mean()
            r[f"CRPSS_vs_{ref}_%"] = 100 * (1 - R[f"crps_{name}"].mean() / R[f"crps_{ref}"].mean())
        for t in THRESHOLDS:
            ev = R["obs"] >= t
            r[f"Brier_{t:g}"] = ((R[f"p{t:g}_{name}"] - ev) ** 2).mean()
            r[f"ROC_{t:g}"] = roc_area(R[f"p{t:g}_{name}"], ev)
        pos = R[f"nmep_{name}"]
        shown = pos >= POSSIBLE_MM
        r["possible_shown_%"] = 100 * shown.mean()
        r["obs_above_when_shown_%"] = 100 * (R["obs"] > pos)[shown].mean()
        r["warned_20_%"] = 100 * shown[R["obs"] >= HEAVY_MM].mean()
        r["needless_%dry"] = 100 * shown[dry].mean()
        out.append(r)
    return pd.DataFrame(out)


def combine(a: dict[str, np.ndarray], b: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
    """Pool the members of two ensembles day by day (days in both)."""
    return {d: np.vstack([a[d], b[d]]) for d in set(a) & set(b)}


def compare(root: Path = ROOT) -> int:
    S = pd.read_parquet(root / "features_sites.parquet", columns=["day", "site_id", "pt", "obs"])
    ifs, lat, lon = load_rain(IFS_DIR)
    aifs, lat2, lon2 = load_rain(AIFS_DIR)
    if not (np.array_equal(lat, lat2) and np.array_equal(lon, lon2)):
        raise SystemExit("AIFS and IFS files hold different grid points")
    print(f"days: IFS {len(ifs)}, AIFS {len(aifs)}", flush=True)
    R = site_rows(S, {"ifs": ifs, "aifs": aifs, "both": combine(ifs, aifs)}, lat, lon)
    R.to_parquet(root / "aifs_vs_ifs_sites.parquet")
    names = ["ifs", "aifs", "both"]
    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 30)
    pd.set_option("display.float_format", "{:.3f}".format)
    s = scores(R, names)
    s.to_csv(root / "aifs_vs_ifs_scores.csv", index=False)
    print(f"\nall {R['day'].nunique()} days x {R['site_id'].nunique()} sites:\n" + s.to_string(index=False))
    mon = pd.to_datetime(R["day"]).dt.month
    for label, mask in (("SW monsoon Jun-Sep", mon.between(6, 9)), ("NE monsoon Oct-Dec", mon >= 10),
                        ("dry Jan-May", mon <= 5)):
        if mask.any():
            print(f"\n{label}:\n" + scores(R[mask], names).to_string(index=False))

    like = (R["obs"] >= HEAVY_MM) & (R["nmep_ifs"] < HEAVY_MM)
    L = R[like]
    print(f"\nBargur-like cases (IMD >= 20 mm, IFS possible < 20 mm): {len(L)} site-days on {L['day'].nunique()} days")
    print(pd.DataFrame({n: {"possible >= 20 mm %": 100 * (L[f"nmep_{n}"] >= 20).mean(),
                            "possible >= 10 mm %": 100 * (L[f"nmep_{n}"] >= 10).mean(),
                            "mean chance >= 20 mm %": 100 * L[f"p20_{n}"].mean(),
                            "mean chance >= 2.5 mm %": 100 * L[f"p2.5_{n}"].mean(),
                            "median possible mm": L[f"nmep_{n}"].median()} for n in names}).to_string())
    for n in ("ifs", "aifs"):
        fa = (R[f"nmep_{n}"] >= HEAVY_MM) & (R["obs"] < 10)
        print(f"reverse ({n} possible >= 20 mm, IMD < 10 mm): {fa.sum()} site-days")
    b = R[(R["site_id"] == "BARGUR") & R["day"].isin(["20261126", "20261127"])]
    cols = ["day", "obs"] + [f"{k}_{n}" for n in names for k in ("p2.5", "p20", "q90", "nmep")]
    print("\nBargur:\n" + b[cols].T.to_string())

    if IFS6_DIR.exists():                      # cost of the 6-hourly approximation, measured on IFS
        ifs6, _, _ = load_rain(IFS6_DIR)
        sub = {d: ifs[d] for d in ifs6 if d in ifs}
        Q = site_rows(S, {"ifs": sub, "ifs6h": {d: ifs6[d] for d in sub}}, lat, lon)
        print(f"\n6-hourly approximation on IFS ({Q['day'].nunique()} days):\n"
              + scores(Q, ["ifs", "ifs6h"]).to_string(index=False))
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("download", help="fetch AIFS ENS (and every 10th day of IFS the 6-hourly way)")
    d.add_argument("--start", default="2025-07-02")
    d.add_argument("--end", default="2026-11-28")
    d.add_argument("--what", choices=["aifs", "ifs6h", "both"], default="both")
    sub.add_parser("compare", help="score IFS, AIFS and both against IMD at the sites")
    a = ap.parse_args(argv)
    if a.cmd == "download":
        if a.what in ("aifs", "both"):
            download(a.start, a.end, AIFS_DIR, aifs_paths)
        if a.what in ("ifs6h", "both"):
            download(a.start, a.end, IFS6_DIR, ifs_paths, every=IFS6_EVERY)
        return 0
    return compare()


if __name__ == "__main__":
    sys.exit(main())
