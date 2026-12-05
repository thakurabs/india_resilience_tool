"""Offline builder for the ``r95p_interannual_variability`` admin masters.

``r95p_interannual_variability`` is the coefficient of variation (std with
``ddof=0`` divided by ``|mean|``) of annual R95p values (``r95p_very_wet_precip``)
within each future period, plus one historical baseline column over the
baseline window shared by the Rx5day and CDD source masters. It is a selectable
Asset Risk (Hydropower Plants) metric.

Ensemble method (CHG-1041, methodology change): the CV is computed for each
climate model from that model's own yearly series, and the ensemble mean and
median of those per-model CVs are published, like every other metric. Before
CHG-1041 the CV was taken of the year-by-year ensemble-mean series; averaging
models whose wet and dry years fall at different times cancels most of the
year-to-year swings, so that CV was about four times too small (Maharashtra,
SSP2-4.5 2040-2060: 0.15 against 0.63) and ranked units differently.

Missing data: a model contributes a CV for a window only when it has at least
two finite yearly values in that window; a unit with no contributing model is
NaN, never zero.

The computation was moved unchanged out of the retired proposal-bundle builder
(CHG-0778); only the module, CLI and state discovery are new.

Author: Abu Bakar Siddiqui Thakur
Email: absthakur@resilience.org.in
"""

from __future__ import annotations

import argparse
import glob
from pathlib import Path
from typing import Optional, Sequence

import numpy as np
import pandas as pd

from india_resilience_tool.app.geography import list_available_states_from_processed_root
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
from india_resilience_tool.config.paths import get_paths_config, resolve_processed_root
from india_resilience_tool.data.master_columns import find_baseline_column_for_metric
from india_resilience_tool.data.master_loader import (
    load_master_csv,
    normalize_master_columns,
    resolve_preferred_master_path,
)
from india_resilience_tool.utils.naming import alias


LEGACY_MASTER_FILENAMES = {
    "district": "master_metrics_by_district.csv",
    "block": "master_metrics_by_block.csv",
}
ID_COLUMNS_BY_LEVEL = {
    "district": ("state", "district", "district_key"),
    "block": ("state", "district", "block", "block_key"),
}
SUPPORTED_SCENARIOS = ("ssp245", "ssp585")
SUPPORTED_PERIODS = ("2020-2040", "2040-2060", "2060-2080")
SUPPORTED_STAT = "mean"
#: Ensemble statistics of the per-model CVs written for every selection (CHG-1041).
ENSEMBLE_STATS = ("mean", "median")
PERIOD_YEAR_WINDOWS = {
    "2020-2040": (2020, 2040),
    "2040-2060": (2040, 2060),
    "2060-2080": (2060, 2080),
}
BASELINE_TOKENS = ("1990-2010", "1995-2014", "1995_2014", "1985-2014")
BASELINE_YEAR_WINDOWS = {
    "1990-2010": (1990, 2010),
    "1995-2014": (1995, 2014),
    "1985-2014": (1985, 2014),
}
HELPER_METRIC_SLUG = "r95p_interannual_variability"
HELPER_SOURCE_METRIC_SLUG = "r95p_very_wet_precip"
HELPER_BASELINE_SOURCE_METRIC_SLUGS = ("pr_max_5day_precip", "pr_consecutive_dry_days_lt1mm")


class TargetBuildError(RuntimeError):
    """Raised when one state/level target cannot be built safely."""


def _level_selection(level: str) -> tuple[str, ...]:
    value = str(level or "").strip().lower()
    if value in {"admin", "all"}:
        return ("district", "block")
    if value not in {"district", "block"}:
        raise ValueError(f"Unsupported r95p variability level selection: {level!r}")
    return (value,)


def _required_id_columns(level: str) -> tuple[str, ...]:
    if level not in ID_COLUMNS_BY_LEVEL:
        raise ValueError(f"Unsupported r95p variability level: {level!r}")
    return ID_COLUMNS_BY_LEVEL[level]


def _canonical_key_column(level: str) -> str:
    return "district_key" if level == "district" else "block_key"


def _normalize_frame_identifiers(df: pd.DataFrame, *, level: str) -> pd.DataFrame:
    out = df.copy()
    rename_map: dict[str, str] = {}
    if "state" not in out.columns and "state_name" in out.columns:
        rename_map["state_name"] = "state"
    if "district" not in out.columns and "district_name" in out.columns:
        rename_map["district_name"] = "district"
    if level == "block" and "block" not in out.columns and "block_name" in out.columns:
        rename_map["block_name"] = "block"
    if rename_map:
        out = out.rename(columns=rename_map)
    return out


def _ensure_required_id_columns(df: pd.DataFrame, *, level: str) -> pd.DataFrame:
    out = _normalize_frame_identifiers(df, level=level)
    if "state" in out.columns:
        out["state"] = out["state"].astype("string").fillna("").str.strip()
    if "district" in out.columns:
        out["district"] = out["district"].astype("string").fillna("").str.strip()
    if level == "block" and "block" in out.columns:
        out["block"] = out["block"].astype("string").fillna("").str.strip()

    if "district_key" not in out.columns and {"state", "district"}.issubset(out.columns):
        out["district_key"] = (
            out["state"].map(alias).astype("string").str.cat(out["district"].map(alias).astype("string"), sep="|")
        )
    if level == "block" and "block_key" not in out.columns and {"state", "district", "block"}.issubset(out.columns):
        out["block_key"] = (
            out["state"]
            .map(alias)
            .astype("string")
            .str.cat(out["district"].map(alias).astype("string"), sep="|")
            .str.cat(out["block"].map(alias).astype("string"), sep="|")
        )

    required = set(_required_id_columns(level))
    if not required.issubset(out.columns):
        missing = sorted(required.difference(out.columns))
        raise TargetBuildError(f"Missing canonical ID columns for level={level!r}: {missing}")
    return out


def _sample_identifier_records(df: pd.DataFrame, *, level: str, limit: int = 5) -> list[dict[str, str]]:
    cols = ["state", "district", "district_key"] if level == "district" else ["state", "district", "block", "block_key"]
    available = [col for col in cols if col in df.columns]
    if not available:
        return []
    sample = df.loc[:, available].head(limit).fillna("")
    return [{col: str(row[col]) for col in available} for _, row in sample.iterrows()]


def _validate_unique_canonical_keys(
    df: pd.DataFrame,
    *,
    level: str,
    context: str,
) -> pd.DataFrame:
    key_col = _canonical_key_column(level)
    if key_col not in df.columns:
        raise TargetBuildError(f"{context} is missing canonical key column {key_col!r}.")

    dup_mask = df[key_col].astype("string").fillna("").duplicated(keep=False)
    if dup_mask.any():
        duplicate_rows = df.loc[dup_mask].copy()
        duplicate_count = int(len(duplicate_rows))
        duplicate_keys = int(duplicate_rows[key_col].nunique(dropna=False))
        sample = _sample_identifier_records(duplicate_rows, level=level)
        raise TargetBuildError(
            f"{context} contains duplicate canonical keys on {key_col!r}: "
            f"duplicate_rows={duplicate_count}, duplicate_keys={duplicate_keys}, sample={sample}"
        )
    return df


def _load_metric_master(metric_slug: str, *, level: str, state_name: str, data_dir: Path) -> pd.DataFrame:
    source_path = resolve_processed_root(metric_slug, data_dir=data_dir, mode="portfolio") / state_name / LEGACY_MASTER_FILENAMES[level]
    preferred = resolve_preferred_master_path(source_path)
    if not preferred.exists():
        raise TargetBuildError(
            f"Missing mandatory master for metric={metric_slug!r}, level={level!r}, state={state_name!r}: {source_path}"
        )
    frame = normalize_master_columns(load_master_csv(preferred))
    frame = _ensure_required_id_columns(frame, level=level)
    return _validate_unique_canonical_keys(
        frame,
        level=level,
        context=f"Source master metric={metric_slug!r}, level={level!r}, state={state_name!r}",
    )


def _resolve_baseline_column(df: pd.DataFrame, metric_slug: str) -> Optional[str]:
    metric_base = METRICS_BY_SLUG[metric_slug].periods_metric_col or METRICS_BY_SLUG[metric_slug].value_col or metric_slug
    return find_baseline_column_for_metric(
        list(df.columns),
        base_metric=metric_base,
        preferred_period_tokens=BASELINE_TOKENS,
    )


def _cv(values: pd.Series) -> float:
    """Coefficient of variation (population std / |mean|); NaN below two finite values."""
    finite = pd.to_numeric(values, errors="coerce").dropna()
    if len(finite) < 2:
        return float("nan")
    mean_value = float(finite.mean())
    std_value = float(finite.std(ddof=0))
    return std_value if abs(mean_value) < 1e-6 else std_value / abs(mean_value)


def _unit_directory_index(metric_slug: str, *, level: str, state_name: str, data_dir: Path) -> dict[tuple, Path]:
    """Map normalised (district,) or (district, block) names to their per-model folders.

    Folder names use underscores for spaces (``Mumbai_Suburban``); master rows use spaces.
    """
    state_root = resolve_processed_root(metric_slug, data_dir=data_dir, mode="portfolio") / state_name
    index: dict[tuple, Path] = {}
    if level == "district":
        for folder in (state_root / "districts").glob("*"):
            if folder.is_dir() and folder.name != "ensembles":
                index[(alias(folder.name.replace("_", " ")),)] = folder
    else:
        for district in (state_root / "blocks").glob("*"):
            if district.is_dir() and district.name != "ensembles":
                for block in district.glob("*"):
                    if block.is_dir():
                        index[(alias(district.name.replace("_", " ")), alias(block.name.replace("_", " ")))] = block
    return index


def _load_model_yearly_series(unit_dir: Optional[Path]) -> pd.DataFrame:
    """Read every model's yearly values for one unit: columns ``model, scenario, year, value``.

    Files are ``<unit>/<model>/<scenario>/<unit>_yearly.csv``. A missing folder or file
    contributes nothing (the unit is then NaN, as for a coverage-gated unit).
    """
    columns = ["model", "scenario", "year", "value"]
    if unit_dir is None or not unit_dir.is_dir():
        return pd.DataFrame(columns=columns)
    frames = []
    # Escape the unit name: folder names such as "Shankarampet[A]" contain glob metacharacters.
    for path in unit_dir.glob(f"*/*/{glob.escape(unit_dir.name)}_yearly.csv"):
        frame = pd.read_csv(path, usecols=lambda c: c in ("year", "value"))
        frame["model"], frame["scenario"] = path.parent.parent.name, path.parent.name
        frames.append(frame)
    if not frames:
        return pd.DataFrame(columns=columns)
    out = pd.concat(frames, ignore_index=True)
    out["year"] = pd.to_numeric(out["year"], errors="coerce")
    out["value"] = pd.to_numeric(out["value"], errors="coerce")
    return out.dropna(subset=["year"]).astype({"year": int})[columns]


def _ensemble_cv(series: pd.DataFrame, *, scenario: str, start_year: int, end_year: int) -> dict[str, float]:
    """Per-model CV over ``[start_year, end_year]``, summarised as ensemble mean and median."""
    window = series[(series["scenario"] == scenario) & series["year"].between(start_year, end_year)]
    per_model = window.groupby("model")["value"].apply(_cv).dropna()
    if per_model.empty:
        return {stat: float("nan") for stat in ENSEMBLE_STATS}
    return {"mean": float(per_model.mean()), "median": float(per_model.median())}


def _resolve_hydropower_baseline_token(*, level: str, state_name: str, data_dir: Path) -> str:
    """Return the shared historical baseline token for the R95p variability metric.

    The R95p variability baseline must use the same historical epoch as the
    Rx5day and CDD source masters so the Hydropower metrics' baselines are
    comparable. Both source masters must resolve a historical baseline column,
    agree on the period token, and that token must be a supported baseline
    window. Raises ``TargetBuildError`` otherwise.
    """
    tokens: dict[str, str] = {}
    for metric_slug in HELPER_BASELINE_SOURCE_METRIC_SLUGS:
        frame = _load_metric_master(metric_slug, level=level, state_name=state_name, data_dir=data_dir)
        baseline_column = _resolve_baseline_column(frame, metric_slug)
        if not baseline_column:
            raise TargetBuildError(
                f"Hydropower helper baseline token resolution failed: no historical baseline "
                f"column for metric={metric_slug!r}, level={level!r}, state={state_name!r}."
            )
        tokens[metric_slug] = str(baseline_column).split("__")[-2].replace("_", "-")
    distinct = set(tokens.values())
    if len(distinct) != 1:
        raise TargetBuildError(
            f"Hydropower helper baseline token mismatch across source masters for "
            f"level={level!r}, state={state_name!r}: {tokens}."
        )
    token = distinct.pop()
    if token not in BASELINE_YEAR_WINDOWS:
        raise TargetBuildError(
            f"Hydropower helper baseline token {token!r} is not a supported baseline window "
            f"{tuple(BASELINE_YEAR_WINDOWS)} for level={level!r}, state={state_name!r}."
        )
    return token


def compute_r95p_interannual_variability_master_frame(
    *,
    level: str,
    state_name: str,
    data_dir: Optional[Path] = None,
) -> pd.DataFrame:
    """Build one state/level master frame for R95p interannual variability."""
    if data_dir is None:
        data_dir = get_paths_config().data_dir
    source_frame = _load_metric_master(HELPER_SOURCE_METRIC_SLUG, level=level, state_name=state_name, data_dir=data_dir)
    id_columns = list(_required_id_columns(level))
    output = source_frame.loc[:, id_columns].drop_duplicates().reset_index(drop=True)

    baseline_token = _resolve_hydropower_baseline_token(level=level, state_name=state_name, data_dir=data_dir)
    hist_start, hist_end = BASELINE_YEAR_WINDOWS[baseline_token]

    folders = _unit_directory_index(HELPER_SOURCE_METRIC_SLUG, level=level, state_name=state_name, data_dir=data_dir)
    windows = [(scenario, period, *PERIOD_YEAR_WINDOWS[period])
               for scenario in SUPPORTED_SCENARIOS for period in SUPPORTED_PERIODS]
    windows.append(("historical", baseline_token, hist_start, hist_end))
    columns: dict[str, list[float]] = {
        f"{HELPER_METRIC_SLUG}__{scenario}__{period}__{stat}": []
        for scenario, period, _, _ in windows for stat in ENSEMBLE_STATS
    }
    for _, row in output.iterrows():
        key = (alias(str(row["district"])),) if level == "district" else (alias(str(row["district"])), alias(str(row["block"])))
        # CHG-0177: a coverage-gated unit has no yearly files and stays NaN.
        series = _load_model_yearly_series(folders.get(key))
        for scenario, period, first, last in windows:
            stats = _ensemble_cv(series, scenario=scenario, start_year=first, end_year=last)
            for stat in ENSEMBLE_STATS:
                columns[f"{HELPER_METRIC_SLUG}__{scenario}__{period}__{stat}"].append(stats[stat])
    for name, values in columns.items():
        output[name] = values
    hist_values = output[f"{HELPER_METRIC_SLUG}__historical__{baseline_token}__{SUPPORTED_STAT}"]
    hist_window = f"{hist_start}-{hist_end}"
    if not np.isfinite(pd.Series(hist_values, dtype=float)).any():
        raise TargetBuildError(
            f"Hydropower helper historical values for metric={HELPER_SOURCE_METRIC_SLUG!r}, "
            f"level={level!r}, state={state_name!r}, window={hist_window!r} contain no finite values."
        )

    if not _resolve_baseline_column(output, HELPER_METRIC_SLUG):
        raise TargetBuildError(
            f"Hydropower helper frame is missing a resolvable historical baseline column for "
            f"level={level!r}, state={state_name!r}; expected token {baseline_token!r}."
        )
    return output


def _write_master_frame(
    df: pd.DataFrame,
    *,
    level: str,
    state_name: str,
    data_dir: Path,
    overwrite: bool,
    dry_run: bool,
) -> Path:
    target_root = resolve_processed_root(HELPER_METRIC_SLUG, data_dir=data_dir, mode="portfolio")
    target_path = target_root / state_name / LEGACY_MASTER_FILENAMES[level]
    if dry_run:
        return target_path
    if target_path.exists() and not overwrite:
        return target_path
    target_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(target_path, index=False)
    df.to_parquet(target_path.with_suffix(".parquet"), index=False)
    return target_path


def discover_states(*, data_dir: Path) -> list[str]:
    """Return states that have processed outputs for every source metric.

    Matches the state set the retired Hydropower proposal bundle used: the
    intersection of the R95p, Rx5day and CDD processed roots.
    """
    per_root_states: list[set[str]] = []
    for metric_slug in (HELPER_SOURCE_METRIC_SLUG, *HELPER_BASELINE_SOURCE_METRIC_SLUGS):
        root = resolve_processed_root(metric_slug, data_dir=data_dir, mode="portfolio")
        per_root_states.append(set(list_available_states_from_processed_root(str(root))))
    return sorted(set.intersection(*per_root_states))


def build_r95p_interannual_variability(
    *,
    levels: Sequence[str],
    states: Optional[Sequence[str]] = None,
    data_dir: Optional[Path] = None,
    overwrite: bool = False,
    dry_run: bool = False,
    quiet: bool = False,
) -> tuple[list[Path], list[str]]:
    """Build ``r95p_interannual_variability`` admin masters under ``processed/``.

    Returns the written (or, with ``dry_run``, planned) target paths and the
    per-target failure messages. Existing targets are kept unless ``overwrite``.
    """
    if data_dir is None:
        data_dir = get_paths_config().data_dir

    requested_levels: list[str] = []
    for level in (levels or ("admin",)):
        requested_levels.extend(_level_selection(level))
    levels_resolved = tuple(dict.fromkeys(requested_levels))

    requested_states = [str(state).strip() for state in states or () if str(state).strip()]
    if not requested_states:
        requested_states = discover_states(data_dir=data_dir)

    written: list[Path] = []
    failures: list[str] = []
    for level in levels_resolved:
        for state_name in requested_states:
            try:
                frame = compute_r95p_interannual_variability_master_frame(
                    level=level,
                    state_name=state_name,
                    data_dir=data_dir,
                )
                target = _write_master_frame(
                    frame,
                    level=level,
                    state_name=state_name,
                    data_dir=data_dir,
                    overwrite=overwrite,
                    dry_run=dry_run,
                )
                written.append(target)
                if not quiet and not dry_run:
                    print(f"[r95p-variability] wrote {target}")
            except TargetBuildError as exc:
                failures.append(str(exc))
                if not quiet:
                    print(f"[r95p-variability-error] {exc}")
    return written, failures


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """Parse CLI flags for the R95p variability builder."""
    parser = argparse.ArgumentParser(
        description="Build r95p_interannual_variability admin masters: per-model CV of r95p_very_wet_precip yearly values, ensemble mean and median (CHG-1041)."
    )
    parser.add_argument(
        "--level",
        action="append",
        default=None,
        help="Output level: district, block, admin, or all. Repeatable. Default: admin.",
    )
    parser.add_argument(
        "--state",
        action="append",
        default=None,
        help="Optional repeatable admin state filter. Default: every state with all source metrics.",
    )
    parser.add_argument("--overwrite", action="store_true", help="Rewrite existing masters.")
    parser.add_argument("--dry-run", action="store_true", help="Compute and print target paths without writing.")
    parser.add_argument("--quiet", action="store_true", help="Suppress per-file logging.")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """CLI entrypoint for the R95p variability builder."""
    args = parse_args(argv)
    written, failures = build_r95p_interannual_variability(
        levels=args.level or ("admin",),
        states=args.state,
        overwrite=bool(args.overwrite),
        dry_run=bool(args.dry_run),
        quiet=bool(args.quiet),
    )
    if args.dry_run and not args.quiet:
        for path in written:
            print(f"[r95p-variability-dry-run] {path}")
    return 1 if failures else 0
