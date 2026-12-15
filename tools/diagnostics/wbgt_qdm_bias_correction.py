"""CarbonPlan notebook 06, reproduced and cross-validated on six Indian sites.

CarbonPlan bias-correct their *derived* WBGT -- not the raw inputs -- against an
ERA5-derived daily WBGT reference, using Quantile Delta Mapping::

    from xclim.sdba.adjustment import QuantileDeltaMapping
    group = sdba.Grouper("time.dayofyear", window=31)
    QuantileDeltaMapping.train(ref_ts, model_ts, nquantiles=100, kind="+", group=group)

trained once on the historical overlap and applied unchanged to every scenario.
Their reference is UHE-daily (Tuholske et al.), itself an ERA5 product; the
stand-in here is this repo's own hourly-Liljegren-then-daily-max ERA5 series,
which is the same kind of quantity computed with the method Lemke and Kjellstrom
recommend.

QDM is implemented inline rather than through ``xclim``, which is not in this
environment -- adding a dependency needs explicit approval, and a sixty-line
implementation of a published algorithm is auditable in a way an import is not.
The algorithm is Cannon et al. (2015), additive form: for a value at quantile
``tau`` of its own period's distribution, the model's departure from its own
historical quantile is preserved and added to the reference's quantile::

    delta     = x - F_hist^-1(tau)
    corrected = F_ref^-1(tau) + delta

That construction is why QDM is claimed to leave a warming signal intact, and
claim (4) below tests the claim rather than trusting it.

Four questions are asked, because a correction scored on the window it was
trained on answers none of them:

  (1) TEMPORAL CV   train 1990-2002, score blind on 2003-2010.
  (2) WARM TRANSFER train on the coolest historical years, score on the warmest.
      This is the closest thing the historical record holds to applying a
      calibration fitted in one climate to a hotter one, and it is the question
      that matters after the intercept refit was found to drift with state.
  (3) TAIL + COUNTS does it fix p99 and the >=28/30/32 C day counts, which are
      the numbers actually published, or only the mean?
  (4) SIGNAL        applied to ssp585 2071-2080, is the model's own warming
      delta preserved, and does the correction collapse inter-model spread?

Reads the six-site ERA5 cache and the local NEX archives. Writes only under
``--out-dir`` and a site-series cache under ``scratch/``. Nothing under
``IRT_DATA_DIR`` is modified.

    python -m tools.diagnostics.wbgt_qdm_bias_correction --dry-run
    python -m tools.diagnostics.wbgt_qdm_bias_correction
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path
from typing import Iterable, Sequence

import numpy as np
import pandas as pd

from tools.diagnostics.wbgt_deployed_vs_reference import (
    build_daily_frame,
    build_hourly_frame,
    load_site_hourly,
    parse_years,
    select_sites,
)
from tools.diagnostics.wbgt_method_validation import (
    DEFAULT_PEAK_LAG_FACTOR,
    Site,
    daily_peak_rsds_from_mean,
    sun_adjustment_c,
)
from tools.diagnostics.wbgt_tier2_probe import (
    irt_wbgt_shade_stull_c,
    relative_humidity_at_tasmax_pct,
)

DEFAULT_OUT_DIR = Path("docs/diagnostics/wbgt_qdm_bias_correction")
DEFAULT_SERIES_CACHE = Path("scratch/wbgt_qdm_site_series")
DEFAULT_ERA5_CACHE = Path("scratch/wbgt_deployed_vs_reference_cache")

#: Five models spanning all three NEX grid labels and three of the four
#: calendars. Every one carries tas/tasmax/hurs (v1.0) and rsds/sfcWind (v2.0).
DEFAULT_MODELS = ("ACCESS-CM2", "EC-Earth3", "GFDL-ESM4", "MIROC6", "MPI-ESM1-2-LR")

#: The NEX historical years for which rsds/sfcWind were acquired (CHG-0555).
HIST_YEARS = tuple(range(1990, 2011))
#: Split for question (1). Training gets the earlier two thirds.
CV_TRAIN_YEARS = tuple(range(1990, 2003))
CV_TEST_YEARS = tuple(range(2003, 2011))
#: Future decade for question (4).
FUTURE_YEARS = tuple(range(2071, 2081))
FUTURE_EXPERIMENT = "ssp585"

DAY_COUNT_THRESHOLDS_C = (28.0, 30.0, 32.0)

#: CarbonPlan's exact QDM settings.
NQUANTILES = 100
GROUP_WINDOW_DAYS = 31

V1_ROOT_ENV = "IRT_NEX_V1_ROOT"
V2_ROOT_ENV = "IRT_NEX_V2_ROOT"
DEFAULT_V1_ROOT = Path("D:/projects/irt_data/r1i1p1f1")
DEFAULT_V2_ROOT = Path("D:/projects/irt_data/nex_gddp_cmip6_v2_wbgt/r1i1p1f1")

#: Cumulative days before each month in a fixed 365-day year. Day-of-year is
#: derived from (month, day) rather than read off the time axis, because the
#: roster spans 365_day, 360_day, standard and proleptic_gregorian calendars and
#: a raw ordinal would not mean the same thing in each.
_MONTH_OFFSET = np.array([0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334])


def pseudo_doy(month: np.ndarray, day: np.ndarray) -> np.ndarray:
    """Calendar-agnostic day-of-year in [1, 365], with 29 February folded onto 28."""

    month = np.asarray(month, dtype=int)
    day = np.minimum(np.asarray(day, dtype=int), 28 + (month != 2) * 3)
    return np.clip(_MONTH_OFFSET[month - 1] + day, 1, 365)


# --------------------------------------------------------------------------
# Quantile Delta Mapping (Cannon et al. 2015), additive
# --------------------------------------------------------------------------


def _group_members(doy: int, window: int) -> np.ndarray:
    """The pseudo-day-of-year values inside a centred rolling window."""

    half = window // 2
    return ((np.arange(doy - half, doy + half + 1) - 1) % 365) + 1


def quantile_table(
    values: np.ndarray, doys: np.ndarray, *, nquantiles: int, window: int
) -> np.ndarray:
    """Empirical quantiles per day-of-year group, shape ``(365, nquantiles)``.

    Groups that hold no data return NaN; the caller treats such a day as
    uncorrectable rather than silently passing it through.
    """

    levels = (np.arange(nquantiles) + 0.5) / nquantiles
    table = np.full((365, nquantiles), np.nan, dtype=float)
    order = np.argsort(doys, kind="stable")
    sorted_doys = doys[order]
    sorted_values = values[order]
    starts = np.searchsorted(sorted_doys, np.arange(1, 366), side="left")
    ends = np.searchsorted(sorted_doys, np.arange(1, 366), side="right")

    for doy in range(1, 366):
        members = _group_members(doy, window)
        chunks = [sorted_values[starts[m - 1] : ends[m - 1]] for m in members]
        sample = np.concatenate(chunks) if chunks else np.empty(0)
        sample = sample[np.isfinite(sample)]
        if sample.size >= nquantiles // 4:
            table[doy - 1] = np.quantile(sample, levels)
    return table


def qdm_adjust(
    sim: np.ndarray,
    sim_doys: np.ndarray,
    *,
    q_ref: np.ndarray,
    q_hist: np.ndarray,
    nquantiles: int,
    window: int,
) -> np.ndarray:
    """Apply additive QDM to ``sim`` given trained reference/model quantiles.

    The quantile ``tau`` of each value is taken within its own period's
    distribution, which is what separates QDM from plain quantile mapping and
    is what allows a shifted future distribution to keep its shift.
    """

    levels = (np.arange(nquantiles) + 0.5) / nquantiles
    q_sim = quantile_table(sim, sim_doys, nquantiles=nquantiles, window=window)
    out = np.full(sim.shape, np.nan, dtype=float)

    for doy in range(1, 366):
        mask = sim_doys == doy
        if not mask.any():
            continue
        ref_q, hist_q, sim_q = q_ref[doy - 1], q_hist[doy - 1], q_sim[doy - 1]
        if not (np.isfinite(ref_q).all() and np.isfinite(hist_q).all()):
            continue
        if not np.isfinite(sim_q).all():
            continue
        x = sim[mask]
        # tau of x within its own period's distribution for this group.
        tau = np.interp(x, sim_q, levels)
        delta = x - np.interp(tau, levels, hist_q)
        out[mask] = np.interp(tau, levels, ref_q) + delta
    return out


# --------------------------------------------------------------------------
# Series assembly
# --------------------------------------------------------------------------


def _root(env: str, default: Path) -> Path:
    return Path(os.environ.get(env, str(default)))


def extract_nex_site_series(
    sites: Sequence[Site],
    model: str,
    experiment: str,
    years: Sequence[int],
    *,
    v1_root: Path,
    v2_root: Path,
) -> pd.DataFrame:
    """Nearest-cell daily series of the five WBGT drivers, for every site.

    One file is opened once and sampled for all sites, because the per-file open
    dominates and the sites are a handful of cells inside the same grid.
    """

    import xarray as xr

    lats = np.array([s.lat for s in sites], dtype=float)
    lons = np.array([s.lon for s in sites], dtype=float)
    names = [s.name for s in sites]

    plan = {
        "tas": v1_root,
        "tasmax": v1_root,
        "hurs": v1_root,
        "rsds": v2_root,
        "sfcWind": v2_root,
    }

    per_variable: dict[str, pd.DataFrame] = {}
    for variable, root in plan.items():
        blocks: list[pd.DataFrame] = []
        for year in years:
            path = root / experiment / variable / model / f"{year}.nc"
            if not path.exists():
                raise FileNotFoundError(path)
            with xr.open_dataset(path, use_cftime=True) as ds:
                picked = ds[variable].sel(
                    lat=xr.DataArray(lats, dims="site"),
                    lon=xr.DataArray(lons, dims="site"),
                    method="nearest",
                )
                values = np.asarray(picked.values, dtype=float)  # (time, site)
                months = np.array([t.month for t in ds["time"].values], dtype=int)
                days = np.array([t.day for t in ds["time"].values], dtype=int)
            blocks.append(
                pd.DataFrame(
                    {
                        "year": year,
                        "month": months,
                        "day": days,
                        **{names[i]: values[:, i] for i in range(len(names))},
                    }
                )
            )
        frame = pd.concat(blocks, ignore_index=True)
        per_variable[variable] = frame.melt(
            id_vars=["year", "month", "day"], var_name="site", value_name=variable
        )

    merged = per_variable["tas"]
    for variable in ("tasmax", "hurs", "rsds", "sfcWind"):
        merged = merged.merge(
            per_variable[variable], on=["year", "month", "day", "site"], how="inner"
        )
    merged["model"] = model
    merged["experiment"] = experiment
    return merged


def nex_outdoor_wbgt(frame: pd.DataFrame, sites: Sequence[Site]) -> pd.DataFrame:
    """Attach the current best outdoor-WBGT chain to a NEX site series.

    The chain is CHG-0554's ``rh_at_tasmax`` variant: shade WBGT evaluated at
    ``tasmax`` with humidity re-expressed at ``tasmax``, then the shipped
    Kong and Huber sun adjustment on disaggregated peak ``rsds`` and daily-mean
    wind. Bias-correcting the *derived* WBGT is what notebook 06 does, so the
    chain must be built before the correction, not after.
    """

    by_name = {s.name: s for s in sites}
    out: list[pd.DataFrame] = []
    for name, block in frame.groupby("site", sort=False):
        site = by_name[name]
        block = block.sort_values(["year", "month", "day"]).reset_index(drop=True)
        tas_c = block["tas"].to_numpy(dtype=float) - 273.15
        tasmax_c = block["tasmax"].to_numpy(dtype=float) - 273.15
        hurs = block["hurs"].to_numpy(dtype=float)
        rh_at_max, _ = relative_humidity_at_tasmax_pct(tas_c, hurs, tasmax_c)

        days = pd.to_datetime(
            dict(
                year=block["year"],
                month=block["month"],
                day=np.minimum(block["day"], 28 + (block["month"] != 2) * 3),
            )
        )
        rsds_peak = daily_peak_rsds_from_mean(
            block["rsds"].to_numpy(dtype=float),
            lat_deg=site.lat,
            lon_deg=site.lon,
            days=pd.DatetimeIndex(days),
            peak_lag_factor=DEFAULT_PEAK_LAG_FACTOR,
        )
        shade = irt_wbgt_shade_stull_c(tasmax_c, rh_at_max)
        adjustment = sun_adjustment_c(rsds_peak, block["sfcWind"].to_numpy(dtype=float))
        block = block.assign(
            tasmax_c=tasmax_c,
            wbgt_raw_c=shade - adjustment,
            doy=pseudo_doy(block["month"].to_numpy(), block["day"].to_numpy()),
        )
        out.append(block)
    return pd.concat(out, ignore_index=True)


def era5_reference(
    sites: Sequence[Site], years: Sequence[int], *, cache_dir: Path
) -> pd.DataFrame:
    """The ERA5 reference: hourly Liljegren, then the daily maximum."""

    blocks: list[pd.DataFrame] = []
    for site in sites:
        raw = load_site_hourly(site, list(years), cache_dir=cache_dir, verbose=False)
        daily = build_daily_frame(build_hourly_frame(site, raw))
        index = pd.DatetimeIndex(daily.index)
        blocks.append(
            pd.DataFrame(
                {
                    "site": site.name,
                    "year": index.year,
                    "month": index.month,
                    "day": index.day,
                    "doy": pseudo_doy(index.month.to_numpy(), index.day.to_numpy()),
                    "reference_c": daily["liljegren_daily_max"].to_numpy(dtype=float),
                }
            )
        )
        print(f"  ERA5 {site.name}: {len(blocks[-1])} days", flush=True)
    return pd.concat(blocks, ignore_index=True)


# --------------------------------------------------------------------------
# Scoring
# --------------------------------------------------------------------------


def score_pair(reference: np.ndarray, candidate: np.ndarray) -> dict[str, float]:
    """Bias, spread, tail and threshold counts for one candidate series."""

    paired = np.isfinite(reference) & np.isfinite(candidate)
    ref, cand = reference[paired], candidate[paired]
    if ref.size == 0:
        return {}
    diff = cand - ref
    row: dict[str, float] = {
        "n": int(ref.size),
        "bias_c": float(diff.mean()),
        "median_abs_c": float(np.median(np.abs(diff))),
        "rmse_c": float(np.sqrt(np.mean(diff**2))),
        "r": float(np.corrcoef(ref, cand)[0, 1]) if ref.size > 1 else np.nan,
        "p99_bias_c": float(np.quantile(cand, 0.99) - np.quantile(ref, 0.99)),
        "p01_bias_c": float(np.quantile(cand, 0.01) - np.quantile(ref, 0.01)),
    }
    years = ref.size / 365.0
    for threshold in DAY_COUNT_THRESHOLDS_C:
        row[f"days_ge_{int(threshold)}_ref"] = float((ref >= threshold).sum() / years)
        row[f"days_ge_{int(threshold)}_cand"] = float((cand >= threshold).sum() / years)
    return row


def run_split(
    merged: pd.DataFrame,
    *,
    train_years: Sequence[int],
    test_years: Sequence[int],
    label: str,
) -> list[dict[str, object]]:
    """Train QDM on one set of years, score raw and corrected on another."""

    rows: list[dict[str, object]] = []
    for (site, model), block in merged.groupby(["site", "model"], sort=False):
        train = block[block["year"].isin(train_years)]
        test = block[block["year"].isin(test_years)]
        if train.empty or test.empty:
            continue

        q_ref = quantile_table(
            train["reference_c"].to_numpy(dtype=float),
            train["doy"].to_numpy(dtype=int),
            nquantiles=NQUANTILES,
            window=GROUP_WINDOW_DAYS,
        )
        q_hist = quantile_table(
            train["wbgt_raw_c"].to_numpy(dtype=float),
            train["doy"].to_numpy(dtype=int),
            nquantiles=NQUANTILES,
            window=GROUP_WINDOW_DAYS,
        )
        corrected = qdm_adjust(
            test["wbgt_raw_c"].to_numpy(dtype=float),
            test["doy"].to_numpy(dtype=int),
            q_ref=q_ref,
            q_hist=q_hist,
            nquantiles=NQUANTILES,
            window=GROUP_WINDOW_DAYS,
        )
        reference = test["reference_c"].to_numpy(dtype=float)
        for variant, series in (
            ("raw", test["wbgt_raw_c"].to_numpy(dtype=float)),
            ("qdm_corrected", corrected),
        ):
            row = score_pair(reference, series)
            if row:
                rows.append({"split": label, "site": site, "model": model,
                             "variant": variant, **row})
    return rows


def warm_cool_split(merged: pd.DataFrame) -> tuple[list[int], list[int]]:
    """Split historical years into a cool training half and a warm test third.

    Ranking is on the ensemble-mean annual ``tasmax`` so that every site and
    model sees the same split, which keeps the comparison a climate-state
    transfer rather than six different experiments.
    """

    annual = merged.groupby("year")["tasmax_c"].mean().sort_values()
    years = list(annual.index)
    cool = sorted(years[: int(len(years) * 0.6)])
    warm = sorted(years[int(len(years) * 0.7) :])
    return cool, warm


def signal_rows(
    hist: pd.DataFrame, future: pd.DataFrame, *, train_years: Sequence[int]
) -> list[dict[str, object]]:
    """Question (4): is the model's own warming delta preserved by QDM?"""

    rows: list[dict[str, object]] = []
    for (site, model), fut in future.groupby(["site", "model"], sort=False):
        train = hist[
            (hist["site"] == site)
            & (hist["model"] == model)
            & (hist["year"].isin(train_years))
        ]
        if train.empty or fut.empty:
            continue
        q_ref = quantile_table(
            train["reference_c"].to_numpy(dtype=float),
            train["doy"].to_numpy(dtype=int),
            nquantiles=NQUANTILES,
            window=GROUP_WINDOW_DAYS,
        )
        q_hist = quantile_table(
            train["wbgt_raw_c"].to_numpy(dtype=float),
            train["doy"].to_numpy(dtype=int),
            nquantiles=NQUANTILES,
            window=GROUP_WINDOW_DAYS,
        )
        corrected_future = qdm_adjust(
            fut["wbgt_raw_c"].to_numpy(dtype=float),
            fut["doy"].to_numpy(dtype=int),
            q_ref=q_ref,
            q_hist=q_hist,
            nquantiles=NQUANTILES,
            window=GROUP_WINDOW_DAYS,
        )
        corrected_hist = qdm_adjust(
            train["wbgt_raw_c"].to_numpy(dtype=float),
            train["doy"].to_numpy(dtype=int),
            q_ref=q_ref,
            q_hist=q_hist,
            nquantiles=NQUANTILES,
            window=GROUP_WINDOW_DAYS,
        )
        raw_delta = float(
            np.nanmean(fut["wbgt_raw_c"].to_numpy(dtype=float))
            - np.nanmean(train["wbgt_raw_c"].to_numpy(dtype=float))
        )
        corrected_delta = float(
            np.nanmean(corrected_future) - np.nanmean(corrected_hist)
        )
        rows.append(
            {
                "site": site,
                "model": model,
                "raw_warming_delta_c": raw_delta,
                "qdm_warming_delta_c": corrected_delta,
                "signal_change_c": corrected_delta - raw_delta,
                "raw_future_mean_c": float(
                    np.nanmean(fut["wbgt_raw_c"].to_numpy(dtype=float))
                ),
                "qdm_future_mean_c": float(np.nanmean(corrected_future)),
            }
        )
    return rows


def spread_rows(rows: pd.DataFrame) -> pd.DataFrame:
    """Inter-model spread of the site mean, before and after correction."""

    pivot = rows.pivot_table(
        index=["split", "site"], columns="variant", values="bias_c", aggfunc="std"
    ).reset_index()
    pivot.columns.name = None
    return pivot.rename(
        columns={"raw": "intermodel_sd_raw_c", "qdm_corrected": "intermodel_sd_qdm_c"}
    )


# --------------------------------------------------------------------------
# Reporting
# --------------------------------------------------------------------------


def _fmt(table: pd.DataFrame, floats: int = 3) -> str:
    def cell(value: object) -> str:
        if isinstance(value, (float, np.floating)):
            return "n/a" if not np.isfinite(value) else f"{value:.{floats}f}"
        if isinstance(value, (int, np.integer)):
            return str(int(value))
        return str(value)

    header = "| " + " | ".join(str(c) for c in table.columns) + " |"
    rule = "| " + " | ".join("---" for _ in table.columns) + " |"
    body = [
        "| " + " | ".join(cell(v) for v in row) + " |"
        for row in table.itertuples(index=False, name=None)
    ]
    return "\n".join([header, rule, *body])


def summarise(rows: pd.DataFrame, split: str) -> pd.DataFrame:
    """Per-site ensemble summary of the metrics that decide the question."""

    block = rows[rows["split"] == split]
    keep = [
        "bias_c",
        "median_abs_c",
        "rmse_c",
        "r",
        "p99_bias_c",
        "days_ge_32_ref",
        "days_ge_32_cand",
    ]
    out = (
        block.groupby(["site", "variant"])[keep]
        .mean()
        .reset_index()
        .sort_values(["site", "variant"])
    )
    return out


def render_markdown(
    *,
    cv_rows: pd.DataFrame,
    warm_rows: pd.DataFrame,
    cool_years: Sequence[int],
    warm_years: Sequence[int],
    signal: pd.DataFrame,
    spread: pd.DataFrame,
    models: Sequence[str],
) -> str:
    return f"""# CarbonPlan notebook 06 (QDM) on six Indian sites

Quantile Delta Mapping, additive, `nquantiles={NQUANTILES}`, day-of-year groups
with a {GROUP_WINDOW_DAYS}-day window — CarbonPlan's exact settings, implemented
inline (no `xclim`). The corrected quantity is the **derived outdoor WBGT**, as
in notebook 06, not the raw temperature fields.

Reference: hourly Liljegren on ERA5, then the daily maximum.
Models: {", ".join(models)}. Historical window {min(HIST_YEARS)}-{max(HIST_YEARS)}.

## 1. Temporal cross-validation — train {min(CV_TRAIN_YEARS)}-{max(CV_TRAIN_YEARS)}, score {min(CV_TEST_YEARS)}-{max(CV_TEST_YEARS)}

Ensemble mean over {len(models)} models, per site.

{_fmt(summarise(cv_rows, "temporal_cv"))}

## 2. Warm transfer — train on cool years {cool_years}, score on warm years {warm_years}

The question the intercept refit failed. A correction fitted in a cooler climate
and applied to a hotter one either holds or it does not.

{_fmt(summarise(warm_rows, "warm_transfer"))}

## 3. Inter-model spread of the bias, before and after

{_fmt(spread)}

## 4. Warming-signal preservation — {FUTURE_EXPERIMENT} {min(FUTURE_YEARS)}-{max(FUTURE_YEARS)}

QDM is constructed to preserve each model's own quantile delta. `signal_change_c`
is how much of that warming the correction actually moved.

{_fmt(signal)}

---

Reads the ERA5 cache and the local NEX archives; writes nothing under
`IRT_DATA_DIR`.
"""


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sites", default=None)
    parser.add_argument("--models", default=",".join(DEFAULT_MODELS))
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--series-cache", type=Path, default=DEFAULT_SERIES_CACHE)
    parser.add_argument("--era5-cache", type=Path, default=DEFAULT_ERA5_CACHE)
    parser.add_argument("--skip-future", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    return parser


def _load_or_build(
    cache: Path,
    key: str,
    sites: Sequence[Site],
    model: str,
    experiment: str,
    years: Sequence[int],
    *,
    v1_root: Path,
    v2_root: Path,
) -> pd.DataFrame:
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / f"{key}.parquet"
    if path.exists():
        return pd.read_parquet(path)
    frame = extract_nex_site_series(
        sites, model, experiment, years, v1_root=v1_root, v2_root=v2_root
    )
    frame.to_parquet(path, index=False)
    return frame


def main(argv: Iterable[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    sites = select_sites(args.sites)
    models = [m.strip() for m in args.models.split(",") if m.strip()]
    v1_root, v2_root = _root(V1_ROOT_ENV, DEFAULT_V1_ROOT), _root(
        V2_ROOT_ENV, DEFAULT_V2_ROOT
    )

    if args.dry_run:
        print(f"sites   {[s.name for s in sites]}")
        print(f"models  {models}")
        print(f"v1 root {v1_root}\nv2 root {v2_root}")
        print(f"would read  {args.era5_cache}")
        print(f"would write {args.out_dir}/README.md and 4 csv files")
        return 0

    print("building ERA5 reference ...", flush=True)
    reference = era5_reference(sites, HIST_YEARS, cache_dir=args.era5_cache)

    hist_blocks: list[pd.DataFrame] = []
    future_blocks: list[pd.DataFrame] = []
    for model in models:
        print(f"extracting {model} historical ...", flush=True)
        block = _load_or_build(
            args.series_cache, f"{model}_historical", sites, model, "historical",
            HIST_YEARS, v1_root=v1_root, v2_root=v2_root,
        )
        hist_blocks.append(nex_outdoor_wbgt(block, sites))
        if not args.skip_future:
            print(f"extracting {model} {FUTURE_EXPERIMENT} ...", flush=True)
            fblock = _load_or_build(
                args.series_cache, f"{model}_{FUTURE_EXPERIMENT}", sites, model,
                FUTURE_EXPERIMENT, FUTURE_YEARS, v1_root=v1_root, v2_root=v2_root,
            )
            future_blocks.append(nex_outdoor_wbgt(fblock, sites))

    hist = pd.concat(hist_blocks, ignore_index=True)
    merged = hist.merge(reference, on=["site", "year", "month", "day", "doy"], how="inner")
    print(f"paired historical rows: {len(merged)}", flush=True)

    cv_rows = pd.DataFrame(
        run_split(merged, train_years=CV_TRAIN_YEARS, test_years=CV_TEST_YEARS,
                  label="temporal_cv")
    )
    cool_years, warm_years = warm_cool_split(merged)
    warm_rows = pd.DataFrame(
        run_split(merged, train_years=cool_years, test_years=warm_years,
                  label="warm_transfer")
    )
    all_rows = pd.concat([cv_rows, warm_rows], ignore_index=True)

    if future_blocks:
        future = pd.concat(future_blocks, ignore_index=True)
        signal = pd.DataFrame(
            signal_rows(merged, future, train_years=HIST_YEARS)
        )
    else:
        signal = pd.DataFrame()

    args.out_dir.mkdir(parents=True, exist_ok=True)
    cv_rows.to_csv(args.out_dir / "temporal_cv.csv", index=False)
    warm_rows.to_csv(args.out_dir / "warm_transfer.csv", index=False)
    spread = spread_rows(all_rows)
    spread.to_csv(args.out_dir / "intermodel_spread.csv", index=False)
    if not signal.empty:
        signal.to_csv(args.out_dir / "signal_preservation.csv", index=False)

    signal_summary = (
        signal.groupby("site")[
            ["raw_warming_delta_c", "qdm_warming_delta_c", "signal_change_c"]
        ]
        .mean()
        .reset_index()
        if not signal.empty
        else pd.DataFrame({"note": ["future skipped"]})
    )

    (args.out_dir / "README.md").write_text(
        render_markdown(
            cv_rows=cv_rows,
            warm_rows=warm_rows,
            cool_years=cool_years,
            warm_years=warm_years,
            signal=signal_summary,
            spread=spread,
            models=models,
        ),
        encoding="utf-8",
    )
    print(f"wrote {args.out_dir / 'README.md'}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
