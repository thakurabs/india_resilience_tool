"""Is the Tier-2 sun-adjustment intercept a constant, or does it move?

CHG-0554 measured a residual against hourly Liljegren that was cold by a
near-constant -0.9 to -1.3 C at five of six sites, across climates as different
as the humid Malabar coast and the Thar desert. A residual that flat under
predictors that vary that much is the signature of a wrong *anchor* rather than
wrong *slopes*, which is why an intercept refit is the obvious next move.

"Obvious" is not "safe". The intercept of

    adjustment = a + b * rsds_max + c * sfcWind        (a = -2.1564)
    WBGT_sun   = WBGT_shade - adjustment

is not a physical quantity. At zero radiation and zero wind the sun-shade
difference must be zero by definition, so a genuinely physical intercept would
be 0.0, not -2.16. What the term actually holds is the anchor of a tangent
plane fitted over rsds in [300, 900] and wind in [0.5, 3.0] onto a surface that
curves (globe-air coupling goes as v^0.6), plus every effect the two predictors
omit: the fit's single thermodynamic state (Ta = 35 C, RH = 50 %), the 10 m
versus 2 m wind-height convention, and the globe's own geometry and emissivity.

A catch-all constant is only safe to recalibrate if it is actually constant.
This probe asks that question three ways, because the three have different
consequences for the product:

space     A per-site intercept, and leave-one-out cross-validation across the
          six sites: fit the correction on five, apply it blind to the sixth.
          If the intercept is a function of place, a single national constant
          re-ranks districts under the frozen CDF ruler -- the same failure mode
          the daily-mean aggregation bias already has.

period    A per-year intercept and its trend over the ten-year record. A drift
          here is a drift in time with the climate held (near) fixed.

scenario  ERA5 has no SSPs, so a scenario cannot be scored directly and this
          probe does not pretend to. What a scenario *is*, mechanically, is a
          shift in the joint distribution of the state variables. Because the
          adjustment model takes neither temperature nor humidity as input,
          every bit of its thermodynamic dependence sits in the intercept --
          so any slope of the residual against tasmax or RH means the intercept
          WILL move under warming. That slope is measurable inside the historical
          record, and it is reported as an implied intercept drift per degree of
          warming, together with a warm-tercile versus cool-tercile split as a
          within-record analogue of a hotter climate.

A fourth question comes free: refitting the intercept ALONE presumes the slopes
are right. So the same leave-one-out protocol also scores a full three-parameter
refit (intercept + rsds + wind). If the three-parameter fit does not beat the
one-parameter fit out of sample, the "wrong anchor, right slopes" reading is
confirmed by measurement rather than by argument.

Reads only ``scratch/wbgt_deployed_vs_reference_cache`` (the CHG-0546 pull).
Downloads nothing and writes nothing under ``IRT_DATA_DIR``.

    python -m tools.diagnostics.wbgt_intercept_refit --dry-run
    python -m tools.diagnostics.wbgt_intercept_refit
"""

from __future__ import annotations

import argparse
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
    ACCEPT_MEDIAN_ABS_BIAS_C,
    ACCEPT_RMSE_C,
    ADJ_INTERCEPT,
    ADJ_RSDS_CLIP,
    ADJ_RSDS_COEF,
    ADJ_WIND_CLIP,
    ADJ_WIND_COEF,
    Site,
)
from tools.diagnostics.wbgt_tier2_probe import build_tier2_frame, extend_daily

DEFAULT_YEARS = "2005-2014"
DEFAULT_OUT_DIR = Path("docs/diagnostics/wbgt_intercept_refit")
DEFAULT_CACHE_DIR = Path("scratch/wbgt_deployed_vs_reference_cache")

#: The reference every candidate is scored against: hourly Liljegren physics,
#: then the daily peak. Unchanged from CHG-0546/0553/0554.
REFERENCE = "liljegren_daily_max"

#: The candidate whose residual is being re-anchored. CHG-0554 established this
#: as the best humidity treatment (r improves in all six regimes), leaving a
#: level error behind -- which is exactly what an intercept can address.
CANDIDATE = "tier2_rh_at_tasmax"

#: Pre-monsoon is the season the product is actually read for, so it is broken
#: out rather than averaged away. Months are local (IST) calendar months.
SEASONS: tuple[tuple[str, tuple[int, ...]], ...] = (
    ("pre-monsoon (Mar-May)", (3, 4, 5)),
    ("monsoon (Jun-Sep)", (6, 7, 8, 9)),
    ("post/winter (Oct-Feb)", (10, 11, 12, 1, 2)),
)


# --------------------------------------------------------------------------
# The residual, and the refit it implies
# --------------------------------------------------------------------------


def refit_intercept(residual: np.ndarray) -> float:
    """Return the intercept that zeroes the mean residual.

    ``WBGT_sun = shade - adjustment``, so shifting ``a`` by ``delta`` moves the
    candidate by ``-delta``. A candidate running cold by ``mean(residual) < 0``
    is therefore corrected by ``a -> a + mean(residual)``, which makes the
    adjustment more negative and the uplift larger.
    """

    finite = np.asarray(residual, dtype=float)
    finite = finite[np.isfinite(finite)]
    if finite.size == 0:
        return float("nan")
    return float(ADJ_INTERCEPT + finite.mean())


def clipped_predictors(frame: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Return the rsds and wind values *as the adjustment actually sees them*.

    ``sun_adjustment_c`` clips both inputs to the fit domain before using them,
    so a refit performed on unclipped values would not be refitting the shipped
    model. The clip is reproduced here rather than assumed away.
    """

    rsds = np.clip(
        frame["rsds_max_disaggregated"].to_numpy(dtype=float), *ADJ_RSDS_CLIP
    )
    wind = np.clip(frame["wind_daily_mean_ms"].to_numpy(dtype=float), *ADJ_WIND_CLIP)
    return rsds, wind


def score(residual: np.ndarray) -> dict[str, float]:
    """Bias, median absolute error, RMSE and n for a residual array."""

    r = np.asarray(residual, dtype=float)
    r = r[np.isfinite(r)]
    if r.size == 0:
        return {"n": 0, "bias_c": np.nan, "median_abs_c": np.nan, "rmse_c": np.nan}
    return {
        "n": int(r.size),
        "bias_c": float(r.mean()),
        "median_abs_c": float(np.median(np.abs(r))),
        "rmse_c": float(np.sqrt(np.mean(r**2))),
    }


def acceptance_flag(median_abs: float, rmse: float) -> str:
    """The Stage A bar, fixed before any result was seen and applied unchanged."""

    if not np.isfinite(median_abs) or not np.isfinite(rmse):
        return "n/a"
    passed = median_abs < ACCEPT_MEDIAN_ABS_BIAS_C and rmse < ACCEPT_RMSE_C
    return "PASS" if passed else "FAIL"


# --------------------------------------------------------------------------
# The three questions
# --------------------------------------------------------------------------


def per_site_rows(frames: dict[str, pd.DataFrame], sites: Sequence[Site]) -> pd.DataFrame:
    """SPACE: one refitted intercept per site, alongside its regime."""

    regimes = {site.name: site.regime for site in sites}
    elevations = {site.name: site.elevation_m for site in sites}
    rows: list[dict[str, object]] = []
    for name, frame in frames.items():
        residual = (frame[CANDIDATE] - frame[REFERENCE]).to_numpy(dtype=float)
        stats = score(residual)
        rows.append(
            {
                "site": name,
                "regime": regimes.get(name, ""),
                "elevation_m": elevations.get(name, np.nan),
                "n_days": stats["n"],
                "residual_bias_c": stats["bias_c"],
                "refit_intercept": refit_intercept(residual),
                "shift_from_shipped_c": refit_intercept(residual) - ADJ_INTERCEPT,
            }
        )
    return pd.DataFrame(rows)


def per_year_rows(frames: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """PERIOD: one refitted intercept per calendar year, pooled over sites."""

    pooled = pooled_frame(frames)
    rows: list[dict[str, object]] = []
    for year, block in pooled.groupby(pooled["day"].dt.year):
        residual = block["residual_c"].to_numpy(dtype=float)
        rows.append(
            {
                "year": int(year),
                "n_days": int(np.isfinite(residual).sum()),
                "residual_bias_c": score(residual)["bias_c"],
                "refit_intercept": refit_intercept(residual),
            }
        )
    return pd.DataFrame(rows)


def per_season_rows(frames: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """PERIOD (within-year): one refitted intercept per season, per site."""

    rows: list[dict[str, object]] = []
    for name, frame in frames.items():
        months = pd.DatetimeIndex(frame.index).month
        residual = (frame[CANDIDATE] - frame[REFERENCE]).to_numpy(dtype=float)
        for label, wanted in SEASONS:
            mask = np.isin(months, wanted)
            stats = score(residual[mask])
            rows.append(
                {
                    "site": name,
                    "season": label,
                    "n_days": stats["n"],
                    "residual_bias_c": stats["bias_c"],
                    "refit_intercept": refit_intercept(residual[mask]),
                }
            )
    return pd.DataFrame(rows)


def pooled_frame(frames: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """Flatten the per-site frames into one long table of residuals + state."""

    blocks: list[pd.DataFrame] = []
    for name, frame in frames.items():
        rsds, wind = clipped_predictors(frame)
        block = pd.DataFrame(
            {
                "site": name,
                "day": pd.DatetimeIndex(frame.index),
                "residual_c": (frame[CANDIDATE] - frame[REFERENCE]).to_numpy(
                    dtype=float
                ),
                "tasmax_c": frame["tasmax_c"].to_numpy(dtype=float),
                "hurs_at_tasmax_pct": frame["hurs_at_tasmax_pct"].to_numpy(dtype=float),
                "rsds_clipped": rsds,
                "wind_clipped": wind,
                "shade_rh_at_tasmax_c": frame["shade_rh_at_tasmax_c"].to_numpy(
                    dtype=float
                ),
                "reference_c": frame[REFERENCE].to_numpy(dtype=float),
            }
        )
        blocks.append(block)
    pooled = pd.concat(blocks, ignore_index=True)
    return pooled.dropna(subset=["residual_c"])


def state_dependence_rows(frames: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """SCENARIO PROXY: does the residual slope against temperature or humidity?

    The adjustment model takes neither as input, so a non-zero slope here means
    the intercept is a function of the thermodynamic state -- and therefore of
    any scenario or period that shifts that state. Slopes are estimated per site
    (so a between-site gradient cannot masquerade as a within-site one) and
    pooled with site fixed effects.
    """

    pooled = pooled_frame(frames)
    rows: list[dict[str, object]] = []

    for name, block in pooled.groupby("site"):
        rows.append(_ols_row(name, block))

    # Pooled with site dummies: the within-site slope, averaged.
    design_cols = ["tasmax_c", "hurs_at_tasmax_pct"]
    dummies = pd.get_dummies(pooled["site"], prefix="site", dtype=float)
    design = np.column_stack(
        [pooled[design_cols].to_numpy(dtype=float), dummies.to_numpy(dtype=float)]
    )
    coef, *_ = np.linalg.lstsq(design, pooled["residual_c"].to_numpy(dtype=float), None)
    rows.append(
        {
            "site": "POOLED (site fixed effects)",
            "n_days": int(len(pooled)),
            "d_residual_d_tasmax_c_per_c": float(coef[0]),
            "d_residual_d_rh_c_per_pct": float(coef[1]),
            "tasmax_range_c": float(
                pooled["tasmax_c"].quantile(0.99) - pooled["tasmax_c"].quantile(0.01)
            ),
        }
    )
    return pd.DataFrame(rows)


def _ols_row(name: str, block: pd.DataFrame) -> dict[str, object]:
    """Least-squares slope of the residual on tasmax and RH, for one site."""

    design = np.column_stack(
        [
            np.ones(len(block)),
            block["tasmax_c"].to_numpy(dtype=float),
            block["hurs_at_tasmax_pct"].to_numpy(dtype=float),
        ]
    )
    target = block["residual_c"].to_numpy(dtype=float)
    coef, *_ = np.linalg.lstsq(design, target, None)
    return {
        "site": name,
        "n_days": int(len(block)),
        "d_residual_d_tasmax_c_per_c": float(coef[1]),
        "d_residual_d_rh_c_per_pct": float(coef[2]),
        "tasmax_range_c": float(
            block["tasmax_c"].quantile(0.99) - block["tasmax_c"].quantile(0.01)
        ),
    }


def tercile_rows(frames: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """SCENARIO PROXY: refit the intercept on the coolest and hottest thirds.

    A hotter climate is, to first order, more of the warm tercile and less of
    the cool one. If the two terciles want different intercepts, a constant
    fitted on the historical mix will be wrong for a projected one.
    """

    rows: list[dict[str, object]] = []
    for name, frame in frames.items():
        tasmax = frame["tasmax_c"].to_numpy(dtype=float)
        residual = (frame[CANDIDATE] - frame[REFERENCE]).to_numpy(dtype=float)
        lo, hi = np.nanquantile(tasmax, [1 / 3, 2 / 3])
        cool = refit_intercept(residual[tasmax <= lo])
        warm = refit_intercept(residual[tasmax >= hi])
        rows.append(
            {
                "site": name,
                "tasmax_p33_c": float(lo),
                "tasmax_p67_c": float(hi),
                "refit_intercept_cool_third": cool,
                "refit_intercept_warm_third": warm,
                "warm_minus_cool_c": warm - cool,
            }
        )
    return pd.DataFrame(rows)


def loo_rows(frames: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """SPACE, out of sample: fit on five sites, score blind on the sixth.

    Two refits are compared under the identical protocol: intercept only, and
    all three parameters. If the three-parameter fit does not win out of sample,
    the slopes were already right and only the anchor was wrong.
    """

    pooled = pooled_frame(frames)
    rows: list[dict[str, object]] = []

    for held_out in sorted(pooled["site"].unique()):
        train = pooled[pooled["site"] != held_out]
        test = pooled[pooled["site"] == held_out]

        # --- incumbent (no refit) -------------------------------------------
        base = score(test["residual_c"].to_numpy(dtype=float))

        # --- intercept-only refit -------------------------------------------
        delta = float(train["residual_c"].mean())
        intercept_only = test["residual_c"].to_numpy(dtype=float) - delta

        # --- full three-parameter refit -------------------------------------
        design_train = np.column_stack(
            [
                np.ones(len(train)),
                train["rsds_clipped"].to_numpy(dtype=float),
                train["wind_clipped"].to_numpy(dtype=float),
            ]
        )
        # Target: the adjustment that would have zeroed the residual, i.e. the
        # shipped adjustment plus the residual the shipped one left behind.
        shipped_train = (
            ADJ_INTERCEPT
            + ADJ_RSDS_COEF * train["rsds_clipped"].to_numpy(dtype=float)
            + ADJ_WIND_COEF * train["wind_clipped"].to_numpy(dtype=float)
        )
        target_train = shipped_train + train["residual_c"].to_numpy(dtype=float)
        coef, *_ = np.linalg.lstsq(design_train, target_train, None)

        shipped_test = (
            ADJ_INTERCEPT
            + ADJ_RSDS_COEF * test["rsds_clipped"].to_numpy(dtype=float)
            + ADJ_WIND_COEF * test["wind_clipped"].to_numpy(dtype=float)
        )
        refit_test = (
            coef[0]
            + coef[1] * test["rsds_clipped"].to_numpy(dtype=float)
            + coef[2] * test["wind_clipped"].to_numpy(dtype=float)
        )
        # candidate = shade - adjustment, so a larger adjustment lowers it.
        full_residual = test["residual_c"].to_numpy(dtype=float) - (
            refit_test - shipped_test
        )

        one = score(intercept_only)
        full = score(full_residual)
        rows.append(
            {
                "held_out_site": held_out,
                "n_test_days": base["n"],
                "train_intercept": ADJ_INTERCEPT + delta,
                "incumbent_bias_c": base["bias_c"],
                "incumbent_medabs_c": base["median_abs_c"],
                "incumbent_rmse_c": base["rmse_c"],
                "incumbent_verdict": acceptance_flag(
                    base["median_abs_c"], base["rmse_c"]
                ),
                "intercept_only_bias_c": one["bias_c"],
                "intercept_only_medabs_c": one["median_abs_c"],
                "intercept_only_rmse_c": one["rmse_c"],
                "intercept_only_verdict": acceptance_flag(
                    one["median_abs_c"], one["rmse_c"]
                ),
                "full_refit_a": float(coef[0]),
                "full_refit_b_rsds": float(coef[1]),
                "full_refit_c_wind": float(coef[2]),
                "full_refit_bias_c": full["bias_c"],
                "full_refit_medabs_c": full["median_abs_c"],
                "full_refit_rmse_c": full["rmse_c"],
                "full_refit_verdict": acceptance_flag(
                    full["median_abs_c"], full["rmse_c"]
                ),
            }
        )
    return pd.DataFrame(rows)


def tail_rows(frames: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """What an intercept cannot fix: the p99 tail, before and after the shift."""

    pooled = pooled_frame(frames)
    delta = float(pooled["residual_c"].mean())
    rows: list[dict[str, object]] = []
    for name, block in pooled.groupby("site"):
        residual = block["residual_c"].to_numpy(dtype=float)
        rows.append(
            {
                "site": name,
                "p99_residual_before_c": float(np.quantile(residual, 0.99)),
                "p99_residual_after_c": float(np.quantile(residual - delta, 0.99)),
                "p01_residual_before_c": float(np.quantile(residual, 0.01)),
                "p01_residual_after_c": float(np.quantile(residual - delta, 0.01)),
                "residual_spread_p01_p99_c": float(
                    np.quantile(residual, 0.99) - np.quantile(residual, 0.01)
                ),
            }
        )
    return pd.DataFrame(rows)


# --------------------------------------------------------------------------
# Reporting
# --------------------------------------------------------------------------


def _fmt(table: pd.DataFrame, floats: int = 3) -> str:
    """Render a frame as a GitHub markdown table.

    Written out rather than delegated to ``DataFrame.to_markdown`` because that
    path needs ``tabulate``, which is not in this environment and adding a
    dependency needs explicit approval.
    """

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


def render_markdown(
    *,
    years: Sequence[int],
    sites: pd.DataFrame,
    years_table: pd.DataFrame,
    seasons: pd.DataFrame,
    state: pd.DataFrame,
    terciles: pd.DataFrame,
    loo: pd.DataFrame,
    tails: pd.DataFrame,
    pooled_intercept: float,
) -> str:
    """Render the findings, leading with the three questions that were asked."""

    span = f"{min(years)}-{max(years)}"
    site_spread = (
        sites["refit_intercept"].max() - sites["refit_intercept"].min()
        if not sites.empty
        else float("nan")
    )
    year_spread = (
        years_table["refit_intercept"].max() - years_table["refit_intercept"].min()
        if not years_table.empty
        else float("nan")
    )
    return f"""# Is the Tier-2 intercept a constant?

Candidate `{CANDIDATE}` scored against `{REFERENCE}`, {span}, hourly ERA5 from
the CHG-0546 cache. The shipped intercept is **{ADJ_INTERCEPT:+.4f}**; the
pooled refit over every site and day is **{pooled_intercept:+.4f}**.

The intercept is not a physical quantity — at zero radiation and zero wind the
sun–shade difference must be zero by definition. It is the anchor of a tangent
plane fitted over `rsds` ∈ {ADJ_RSDS_CLIP} and `wind` ∈ {ADJ_WIND_CLIP}, and it
absorbs everything the two predictors omit, including the fit's single
thermodynamic state (Ta = 35 °C, RH = 50 %). Recalibrating it is legitimate
**only if it is actually constant**. Three tests follow.

## 1. SPACE — does the intercept depend on place?

Per-site refit. Spread across the six sites: **{site_spread:.3f} °C**.

{_fmt(sites)}

### Out of sample: leave one site out

Fit on five sites, apply blind to the sixth. Acceptance is the Stage A bar fixed
before any result was seen: median |bias| < {ACCEPT_MEDIAN_ABS_BIAS_C} °C and
RMSE < {ACCEPT_RMSE_C} °C.

{_fmt(loo)}

The `full_refit_*` columns run the identical protocol on all three parameters.
If they do not beat `intercept_only_*` out of sample, the slopes were already
right and only the anchor was wrong — which is the claim an intercept-only
refit rests on.

## 2. PERIOD — does it depend on when?

Per calendar year, pooled across sites. Spread: **{year_spread:.3f} °C**.

{_fmt(years_table)}

Within the year, by season:

{_fmt(seasons)}

## 3. SCENARIO — does it depend on the climate state?

ERA5 has no SSPs, so this is not scored directly. But a scenario is mechanically
a shift in the joint distribution of the state variables, and the adjustment
model takes **neither temperature nor humidity as input** — so all of its
thermodynamic dependence sits in the intercept. Any slope of the residual
against `tasmax` therefore means the intercept moves under warming.

{_fmt(state, floats=4)}

Read `d_residual_d_tasmax_c_per_c` as the implied intercept drift per degree of
warming. Multiply by the warming a scenario delivers to get the drift the
constant would carry into it.

Warm versus cool tercile, a within-record analogue of a hotter climate:

{_fmt(terciles)}

## 4. What an intercept cannot fix

A constant shifts the whole distribution; it cannot change its shape. The tail
that CHG-0554 flagged is unaffected in spread:

{_fmt(tails)}

---

Reads `{DEFAULT_CACHE_DIR}` only. No downloads, no writes under `IRT_DATA_DIR`.
"""


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--years", default=DEFAULT_YEARS)
    parser.add_argument("--sites", default=None, help="comma-separated site names")
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    parser.add_argument("--cache-dir", type=Path, default=DEFAULT_CACHE_DIR)
    parser.add_argument("--dry-run", action="store_true")
    return parser


def main(argv: Iterable[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    years = parse_years(args.years)
    sites = select_sites(args.sites)

    if args.dry_run:
        print(f"would read  {args.cache_dir} ({len(sites)} sites x {len(years)} years)")
        for name in (
            "README.md",
            "per_site.csv",
            "per_year.csv",
            "per_season.csv",
            "state_dependence.csv",
            "terciles.csv",
            "leave_one_out.csv",
            "tails.csv",
        ):
            print(f"would write {args.out_dir / name}")
        return 0

    frames: dict[str, pd.DataFrame] = {}
    for site in sites:
        raw = load_site_hourly(site, years, cache_dir=args.cache_dir)
        hourly = build_hourly_frame(site, raw)
        daily = extend_daily(hourly, build_daily_frame(hourly))
        frames[site.name] = build_tier2_frame(daily, lat=site.lat, lon=site.lon)
        print(f"  {site.name}: {len(frames[site.name])} days")

    pooled = pooled_frame(frames)
    pooled_intercept = refit_intercept(pooled["residual_c"].to_numpy(dtype=float))

    tables = {
        "per_site.csv": per_site_rows(frames, sites),
        "per_year.csv": per_year_rows(frames),
        "per_season.csv": per_season_rows(frames),
        "state_dependence.csv": state_dependence_rows(frames),
        "terciles.csv": tercile_rows(frames),
        "leave_one_out.csv": loo_rows(frames),
        "tails.csv": tail_rows(frames),
    }

    args.out_dir.mkdir(parents=True, exist_ok=True)
    for name, table in tables.items():
        table.to_csv(args.out_dir / name, index=False)
        print(f"wrote {args.out_dir / name}")

    (args.out_dir / "README.md").write_text(
        render_markdown(
            years=years,
            sites=tables["per_site.csv"],
            years_table=tables["per_year.csv"],
            seasons=tables["per_season.csv"],
            state=tables["state_dependence.csv"],
            terciles=tables["terciles.csv"],
            loo=tables["leave_one_out.csv"],
            tails=tables["tails.csv"],
            pooled_intercept=pooled_intercept,
        ),
        encoding="utf-8",
    )
    print(f"wrote {args.out_dir / 'README.md'}")
    print(f"\npooled refit intercept: {pooled_intercept:+.4f} (shipped {ADJ_INTERCEPT:+.4f})")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
