"""National findings and model agreement for the IRT launch deck (slide 6).

Reads the published ``processed_optimised`` bundle only (no computation of new
metrics, no writes outside ``--out``). For each finding it reports:

* the ensemble figure as published (district masters, ``__mean`` statistic), and
* model agreement, recomputed from ``yearly_models``: each model's own period
  means (baseline 1990-2010, future window inclusive), giving a per-model
  national count / median and the share of models that agree on the direction.

Missing data: districts or blocks with NaN in either period are dropped from
that model's count; the support size is printed. Units: days/year, mm, degC.

Run (Windows irt env, from the repo root)::

    python docs/presentations/irt_launch/analysis/national_findings.py \
        --bundle D:/projects/irt_data/processed_optimised \
        --out docs/presentations/irt_launch/analysis/national_findings.json
"""
from __future__ import annotations

import argparse
import glob
import json
import os

import numpy as np
import pandas as pd

BASE = ("historical", 1990, 2010)
MID = (2040, 2060)
LATE = (2060, 2080)
SCEN = ("ssp245", "ssp585")
EXCLUDE: set[str] = set()  # set from --exclude-models


def masters(bundle: str, metric: str, level: str = "district") -> pd.DataFrame:
    """Concatenate the per-State master parquets for one metric and level."""
    files = glob.glob(os.path.join(bundle, "metrics", metric, "masters", "admin", level, "*.parquet"))
    if not files:
        raise FileNotFoundError(f"no masters for {metric}/{level} under {bundle}")
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def model_period_means(bundle: str, metric: str, level: str = "district") -> pd.DataFrame:
    """Per model x unit period means: columns base, <scen>_mid, <scen>_late."""
    files = glob.glob(os.path.join(bundle, "metrics", metric, "yearly_models", "admin", level, "*.parquet"))
    if not files:
        raise FileNotFoundError(f"no yearly_models for {metric}/{level} under {bundle}")
    y = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    key = [c for c in y.columns if c.endswith("_key")][0]
    out = {}
    b = y[(y.scenario == BASE[0]) & y.year.between(BASE[1], BASE[2])]
    out["base"] = b.groupby(["model", key]).value.mean()
    for s in SCEN:
        for lab, (a, z) in (("mid", MID), ("late", LATE)):
            f = y[(y.scenario == s) & y.year.between(a, z)]
            out[f"{s}_{lab}"] = f.groupby(["model", key]).value.mean()
    df = pd.DataFrame(out).reset_index().rename(columns={key: "unit_key"})
    return df[~df.model.isin(EXCLUDE)]


def ensemble_from_models(pm: pd.DataFrame, thresholds=(), fut_lab: str = "mid") -> dict:
    """Ensemble mean of per-model period means (reproduces the masters' __mean
    when no model is excluded), with national threshold counts."""
    e = pm.groupby("unit_key")[[c for c in pm.columns if c not in ("model", "unit_key")]].mean()
    res = {"n_units": int(len(e)), "n_models": int(pm.model.nunique()), "base_median": float(e.base.median())}
    for s in SCEN:
        f, h = e[f"{s}_{fut_lab}"], e.base
        ch = f - h
        r = {"fut_median": float(f.median()), "median_change": float(ch.median()),
             "median_pct_change": float((100 * ch / h.where(h > 0)).median()),
             "share_up": float((ch > 0).mean())}
        for t in thresholds:
            r[f"ge_{t}"] = [int((h >= t).sum()), int((f >= t).sum())]
        res[s] = r
    return res


def by_state(pm: pd.DataFrame, threshold: float, fut_lab: str = "mid") -> dict:
    """Ensemble-mean units at/above a threshold, counted by State (unit_key = 'state|district')."""
    e = pm.groupby("unit_key")[[c for c in pm.columns if c not in ("model", "unit_key")]].mean()
    st = e.index.str.split("|").str[0]
    out = {"base": e.base.ge(threshold).groupby(st).sum()}
    for s in SCEN:
        out[s] = e[f"{s}_{fut_lab}"].ge(threshold).groupby(st).sum()
    t = pd.DataFrame(out).astype(int)
    t = t[(t > 0).any(axis=1)].sort_values("ssp585", ascending=False)
    return t.to_dict(orient="index")


def per_model_summary(pm: pd.DataFrame, fut: str, threshold: float | None = None) -> dict:
    """Per-model national statistics for one future column, plus agreement."""
    rows = []
    for model, g in pm.dropna(subset=["base", fut]).groupby("model"):
        ch = g[fut] - g["base"]
        r = {"model": model, "n_units": int(len(g)),
             "median_change": float(ch.median()),
             "share_units_up": float((ch > 0).mean())}
        if threshold is not None:
            r["units_base_ge"] = int((g["base"] >= threshold).sum())
            r["units_fut_ge"] = int((g[fut] >= threshold).sum())
        rows.append(r)
    t = pd.DataFrame(rows)
    res = {"n_models": int(len(t)),
           "models_median_up": int((t.median_change > 0).sum()),
           "median_change_range": [float(t.median_change.min()), float(t.median_change.max())]}
    # Per-unit agreement: share of models whose change is positive, per unit.
    pmu = pm.dropna(subset=["base", fut]).assign(up=lambda d: d[fut] > d["base"])
    share = pmu.groupby("unit_key").up.mean()
    res["units_with_ge80pct_models_up"] = int((share >= 0.8).sum())
    res["units_total"] = int(len(share))
    if threshold is not None:
        res["threshold"] = threshold
        res["models_more_units_ge"] = int((t.units_fut_ge > t.units_base_ge).sum())
        res["units_fut_ge_range"] = [int(t.units_fut_ge.min()), int(t.units_fut_ge.max())]
        res["units_base_ge_range"] = [int(t.units_base_ge.min()), int(t.units_base_ge.max())]
        res["units_fut_ge_median"] = float(t.units_fut_ge.median())
    return res


def ensemble(bundle: str, metric: str, prefix: str, fut_period: str, thresholds=()) -> dict:
    """Published ensemble (masters, __mean) national statistics."""
    d = masters(bundle, metric)
    h = d[f"{prefix}__historical__1990-2010__mean"]
    res = {"n_districts": int(len(d)), "base_median": float(h.median())}
    for s in SCEN:
        f = d[f"{prefix}__{s}__{fut_period}__mean"]
        ch = f - h
        r = {"fut_median": float(f.median()), "median_change": float(ch.median()),
             "median_pct_change": float((100 * ch / h.where(h > 0)).median()),
             "share_up": float((ch > 0).mean())}
        for t in thresholds:
            r[f"ge_{t}"] = [int((h >= t).sum()), int((f >= t).sum())]
        res[s] = r
    return res


def city_wbgt(bundle: str, repo: str) -> dict:
    """Model agreement for the World Cities Day WBGT figure (block level, late, SSP5-8.5)."""
    cities = pd.read_csv(os.path.join(repo, "docs", "figures", "wbgt_city_tiers", "city_comparison.csv"))
    cities = cities[cities.exclusion_reason == "eligible"]
    pm = model_period_means(bundle, "wbgt_outdoor_route_b_days_ge_32", level="block")
    keys = set(pm.unit_key)
    cand = cities.block_key.str.lower()
    hit = cand.isin(keys)
    if hit.mean() < 0.9:  # yearly_models key format may differ from block_key
        cand = cities.join_key
        hit = cand.isin(keys)
    cities = cities.assign(unit_key=cand)[hit]
    m = cities[["id", "unit_key"]].merge(pm, on="unit_key", how="left")
    rows = []
    for model, g in m.dropna(subset=["base", "ssp585_late"]).groupby("model"):
        rows.append({"model": model, "n": int(len(g)),
                     "base_ge150": int((g.base >= 150).sum()),
                     "late_ge150": int((g.ssp585_late >= 150).sum())})
    t = pd.DataFrame(rows)
    e = m.groupby("id")[["base", "ssp585_late"]].mean().dropna()
    return {"ensemble_base_ge150": int((e.base >= 150).sum()),
            "ensemble_late_ge150": int((e.ssp585_late >= 150).sum()),
            "ensemble_n_cities": int(len(e)),
            "cities_matched": int(hit.sum()), "cities_eligible": int(len(hit)),
            "n_models": int(len(t)),
            "models_more_cities": int((t.late_ge150 > t.base_ge150).sum()),
            "base_ge150_range": [int(t.base_ge150.min()), int(t.base_ge150.max())],
            "late_ge150_range": [int(t.late_ge150.min()), int(t.late_ge150.max())],
            "late_ge150_median": float(t.late_ge150.median()),
            "per_model": rows}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--bundle", required=True)
    ap.add_argument("--repo", default=".")
    ap.add_argument("--out", required=True)
    ap.add_argument("--exclude-models", default="", help="comma-separated model names to drop")
    a = ap.parse_args()
    EXCLUDE.update(m for m in a.exclude_models.split(",") if m)
    B = a.bundle
    res: dict = {"baseline": "1990-2010", "mid": "2040-2060", "late": "2060-2080",
                 "excluded_models": sorted(EXCLUDE)}

    # Finding 1: heat. 35C days (>=100 days/yr) and hottest day of the year (TXx).
    res["txge35"] = {"ensemble": ensemble(B, "txge35_extreme_heat_days", "days_tx_ge_35C", "2040-2060", (100, 150))}
    pm = model_period_means(B, "txge35_extreme_heat_days")
    res["txge35"]["models"] = {s: per_model_summary(pm, f"{s}_mid", 100) for s in SCEN}
    res["txge35"]["ensemble_from_models"] = ensemble_from_models(pm, (100, 150))
    res["txx"] = {"ensemble": ensemble(B, "txx_annual_max", "txx_annual_max_C", "2040-2060", (43, 44, 45, 46))}
    pm = model_period_means(B, "txx_annual_max")
    res["txx"]["models"] = {s: per_model_summary(pm, f"{s}_mid", 45) for s in SCEN}
    res["txx"]["ensemble_from_models"] = ensemble_from_models(pm, (43, 44, 45, 46))
    res["txx"]["ge45_by_state"] = by_state(pm, 45)

    # Candidate replacement for finding 3: warm nights (min temperature > 25C).
    pm = model_period_means(B, "tasmin_tropical_nights_gt25")
    res["tropical_nights_gt25"] = {"models": {s: per_model_summary(pm, f"{s}_mid", 120) for s in SCEN},
                                   "ensemble_from_models": ensemble_from_models(pm, (60, 120, 180))}

    # Finding 3: rain heavier, dry spells unchanged.
    for metric, prefix in (("pr_max_1day_precip", "max_1day_precip_mm"),
                           ("r20mm_very_heavy_precip_days", "r20mm_days"),
                           ("pr_consecutive_dry_days_lt1mm", "consecutive_dry_days")):
        pm = model_period_means(B, metric)
        res[metric] = {"ensemble": ensemble(B, metric, prefix, "2040-2060"),
                       "models": {s: per_model_summary(pm, f"{s}_mid") for s in SCEN},
                       "ensemble_from_models": ensemble_from_models(pm)}

    # Finding 2: World Cities Day WBGT figure, model agreement.
    res["wbgt_cities"] = city_wbgt(B, a.repo)

    with open(a.out, "w", encoding="utf-8") as fh:
        json.dump(res, fh, indent=2, default=lambda o: o.item() if isinstance(o, np.generic) else str(o))
    print(json.dumps({k: (v if k != "wbgt_cities" else {kk: vv for kk, vv in v.items() if kk != "per_model"})
                      for k, v in res.items()}, indent=1))


if __name__ == "__main__":
    main()
