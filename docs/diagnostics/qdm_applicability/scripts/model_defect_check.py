"""CMCC-CM2-SR5 and TaiESM1 temperature files: map the defect on disk and its effect on the dashboard (CHG-0719).

Read-only diagnostic. Two parts:

  --part disk       India land-mean annual tas, tasmax, tasmin, hurs and diurnal range (tasmax - tasmin)
                    for every model, historical 1960/1990/2010 and ssp245/ssp585 2030/2060/2090. Each
                    model-variable-period is compared with the median and robust spread (MAD) of the
                    other models; |robust z| > 3 is flagged. Also records each file's NEX version
                    attribute. Writes disk_means.csv and disk_flags.csv.
  --part published  For every metric in processed/ that stores per-model district values
                    (values_per_model), the district ensemble mean with all models vs without
                    CMCC-CM2-SR5 and TaiESM1, for every scenario-period. Reports per metric and
                    period: median and max absolute change, median relative change, and the share of
                    districts that change national quintile. Composites store only the mean, so they
                    are not measured here. Writes published_impact.csv.

Outputs in .scratch/qdm_applicability/out_model_defect/ (new directory; nothing else is written).

Usage: model_defect_check.py --part disk|published [--workers W]
"""
from __future__ import annotations

import argparse
import json
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd
import xarray as xr

NEX = Path("D:/projects/irt_data/r1i1p1f1")
PROCESSED = Path("D:/projects/irt_data/processed")
OUT = Path(".scratch/qdm_applicability/out_model_defect")
SUSPECT = ["CMCC-CM2-SR5", "TaiESM1"]
VARS = ["tas", "tasmax", "tasmin", "hurs"]
YEARS = {"historical": [1960, 1990, 2010], "ssp245": [2030, 2060, 2090], "ssp585": [2030, 2060, 2090]}


def land_mean(job: tuple[str, str, str, int]) -> dict:
    """Annual mean over all valid India cells of one model-variable-scenario-year file."""
    model, var, scen, year = job
    f = NEX / scen / var / model / f"{year}.nc"
    if not f.exists():
        return dict(model=model, var=var, scenario=scen, year=year, value=np.nan, version=None)
    with xr.open_dataset(f, engine="h5netcdf", decode_times=False) as ds:
        v = float(ds[var].mean().values)
        ver = str(ds.attrs.get("version"))
    if var != "hurs":
        v -= 273.15
    return dict(model=model, var=var, scenario=scen, year=year, value=v, version=ver)


def part_disk(workers: int) -> None:
    models = sorted(p.name for p in (NEX / "historical" / "tas").iterdir() if p.is_dir())
    jobs = [(m, v, s, y) for m in models for v in VARS for s, ys in YEARS.items() for y in ys]
    print(f"models {len(models)}, files {len(jobs)}", flush=True)
    with ProcessPoolExecutor(workers) as ex:
        rows = list(ex.map(land_mean, jobs, chunksize=8))
    d = pd.DataFrame(rows)
    w = d.pivot_table(index=["model", "scenario", "year"], columns="var", values="value").reset_index()
    w["dtr"] = w.tasmax - w.tasmin
    w["tas_minus_midpoint"] = w.tas - (w.tasmax + w.tasmin) / 2
    w.to_csv(OUT / "disk_means.csv", index=False)
    print("versions on disk:", d.version.value_counts(dropna=False).to_dict(), flush=True)

    flags = []
    for col in ["tas", "tasmax", "tasmin", "hurs", "dtr", "tas_minus_midpoint"]:
        for (s, y), g in w.groupby(["scenario", "year"]):
            g = g.dropna(subset=[col])
            for m in g.model:
                others = g[g.model != m][col]
                med = others.median()
                mad = 1.4826 * (others - med).abs().median()
                x = float(g.loc[g.model == m, col].iloc[0])
                flags.append(dict(model=m, quantity=col, scenario=s, year=y, value=x, others_median=med,
                                  others_min=others.min(), others_max=others.max(),
                                  robust_z=(x - med) / mad if mad > 0 else np.nan))
    F = pd.DataFrame(flags)
    F.round(3).to_csv(OUT / "disk_flags.csv", index=False)
    pd.set_option("display.width", 250, "display.max_rows", 400)
    bad = F[F.robust_z.abs() > 3]
    print("\nFLAGGED (|robust z| > 3) BY MODEL AND QUANTITY: count of scenario-years")
    print(bad.groupby(["model", "quantity"]).size().unstack(fill_value=0).to_string())
    print("\nSUSPECT MODELS vs OTHERS (value / others median [min..max])")
    S = F[F.model.isin(SUSPECT)].copy()
    S["show"] = S.apply(lambda r: f"{r.value:6.1f} / {r.others_median:5.1f} [{r.others_min:5.1f}..{r.others_max:5.1f}]", axis=1)
    print(S.pivot_table(index=["scenario", "year"], columns=["model", "quantity"], values="show", aggfunc="first")
          .reindex(columns=["tas", "tasmax", "tasmin", "dtr", "hurs"], level=1).to_string())


def part_published() -> None:
    rows = []
    metrics = sorted(p.name for p in PROCESSED.iterdir() if p.is_dir() and not p.name.startswith("_"))
    for met in metrics:
        files = sorted((PROCESSED / met).glob("*/master_metrics_by_district.parquet"))
        if not files:
            continue
        first = pd.read_parquet(files[0])
        vcols = [c for c in first.columns if c.endswith("__values_per_model")]
        if not vcols:
            continue
        D = pd.concat([pd.read_parquet(f, columns=["state", "district"] + vcols) for f in files], ignore_index=True)
        for c in vcols:
            vals = D[c].dropna().map(json.loads)
            if vals.empty or not any(s in vals.iloc[0] for s in SUSPECT):
                continue
            allm = vals.map(lambda v: np.nanmean([x for x in v.values() if x is not None]))
            excl = vals.map(lambda v: np.nanmean([x for k, x in v.items() if k not in SUSPECT and x is not None]))
            diff = excl - allm
            ok = allm.notna() & excl.notna()
            q_all = pd.qcut(allm[ok].rank(method="first"), 5, labels=False)
            q_exc = pd.qcut(excl[ok].rank(method="first"), 5, labels=False)
            scale = allm[ok].abs().median()
            _, scen, period, _ = c.rsplit("__", 3)
            rows.append(dict(metric=met, column=c.rsplit("__values_per_model", 1)[0], scenario=scen, period=period,
                             n_districts=int(ok.sum()), median_all=allm[ok].median(),
                             median_abs_change=diff[ok].abs().median(), max_abs_change=diff[ok].abs().max(),
                             median_rel_change_pct=100 * diff[ok].median() / scale if scale > 0 else np.nan,
                             share_quintile_changed=float((q_all != q_exc).mean())))
        print(f"{met}: {len(vcols)} columns", flush=True)
    R = pd.DataFrame(rows)
    R.round(4).to_csv(OUT / "published_impact.csv", index=False)
    pd.set_option("display.width", 250, "display.max_rows", 400)
    key = R[(R.scenario == "ssp245") & (R.period == "2040-2060")].sort_values("share_quintile_changed", ascending=False)
    print("\nssp245 2040-2060, all metrics with per-model values, sorted by share of districts changing quintile")
    print(key[["metric", "median_all", "median_abs_change", "max_abs_change", "median_rel_change_pct",
               "share_quintile_changed"]].round(3).to_string(index=False))
    hist = R[R.scenario == "historical"].sort_values("share_quintile_changed", ascending=False).head(25)
    print("\nhistorical 1990-2010, top 25 by share changing quintile")
    print(hist[["metric", "median_all", "median_abs_change", "median_rel_change_pct", "share_quintile_changed"]]
          .round(3).to_string(index=False))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--part", choices=["disk", "published"], required=True)
    ap.add_argument("--workers", type=int, default=12)
    a = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)
    if a.part == "disk":
        part_disk(a.workers)
    else:
        part_published()


if __name__ == "__main__":
    main()
