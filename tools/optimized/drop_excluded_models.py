"""Rebuild published metrics without the climate models the model policy excludes (CHG-1332).

The published bundle holds every model's yearly values, and the processed masters hold every model's period values
(``values_per_model``). That is enough to take a model out of the ensemble without recomputing climate data. For each
metric that depends on daily temperature (``config/model_policy.py``) the tool writes, to a separate staging folder:

- masters: ``mean``, ``median`` and ``n_models`` recomputed from the remaining models; every other column as published;
- yearly_models: the excluded models' rows removed;
- yearly_ensemble: ``mean``, ``median`` and ``n_models`` recomputed from the remaining models' yearly values.

**Gate.** Each file is first rebuilt with *all* models and compared with what is published. A file that does not match
is not written, and the run ends with an error. So the only difference in a staged file is the removed models.

**Missing data.** A published blank stays blank (Lakshadweep aridity was blanked by hand, CHG-0793). A place left with no
model becomes blank, never zero. WBGT counts a model in a period only when it has every year of it, as its publisher does.

Three gap-filled Lakshadweep blocks have no per-model yearly rows for the temperature metrics. Theirs are aggregated again
from the pipeline's cached yearly grids (``processed/_internal``) with the pipeline's area weights and island fill. The
same is done for a whole file when its yearly_models rows cannot rebuild
the published trend (``hwa_heatwave_amplitude`` in Lakshadweep, where they lack some island-filled years). The gate
applies to all of these.

**Aridity is the exception.** The published values (18 September 2026, 14:39) predate the recompute with days of
tasmin > tasmax treated as missing (CHG-0526, committed 17:58), so they cannot match the corrected method. Aridity is
aggregated from that recompute's monthly cubes. Its report row gives ``gap``, the largest effect of the corrected method
with all models in, and the run refuses a period value that moves more than ``ARIDITY_LIMIT``; single years may move
more (``yearly_gap``). Values blanked by hand stay blank.

State values are rebuilt afterwards with ``tools.optimized.build_state_values --data-dir <stage>``. The tool never writes
to the source bundle.

Usage:
    python -m tools.optimized.drop_excluded_models --stage C:/irt_drop_models --dry-run
    python -m tools.optimized.drop_excluded_models --stage C:/irt_drop_models --workers 8
"""

from __future__ import annotations

import argparse
import json
import sys
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path
from typing import Optional, Sequence

import numpy as np
import pandas as pd
import xarray as xr

from india_resilience_tool.compute.drought_risk_gridfirst import annual_aridity_index_grid, period_rollup_grid
from india_resilience_tool.compute.gridfirst_spatial import subcell_idw_fill
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
from india_resilience_tool.config.model_policy import excluded_models
from india_resilience_tool.config.paths import get_paths_config
from india_resilience_tool.utils.naming import alias

LEVELS = ("district", "block")
#: Largest accepted difference from the published value, relative to the column's largest value (at least 1). Published
#: values are stored as float32, about seven significant digits.
TOLERANCE = 1e-5
STATISTICS = ("mean", "median", "n_models")
ARIDITY = "aridity_index_p_over_pet"
#: Largest accepted effect of the corrected aridity method on a published value (P/PET). The largest is Okhamandal
#: (Dwarka), a coastal block published at 1.00 and corrected to 0.35 in 1990-2010 (checked 2026-12-31).
ARIDITY_LIMIT = 0.75


class ReproductionError(ValueError):
    """The published values could not be rebuilt with all models, so removing models would not be a clean change."""


def value_columns(master: pd.DataFrame) -> dict[tuple[str, str, str], dict[str, str]]:
    """Map (prefix, scenario, period) to its statistic columns; refuse a statistic the tool cannot rebuild."""
    windows: dict[tuple[str, str, str], dict[str, str]] = {}
    for column in master.columns:
        parts = str(column).split("__")
        if len(parts) != 4:
            continue
        if parts[3] not in STATISTICS:
            raise ReproductionError(f"cannot rebuild the statistic in column {column!r}")
        windows.setdefault((parts[0], parts[1], parts[2]), {})[parts[3]] = column
    return windows


def ensemble(per_model: pd.DataFrame, index: pd.Index, excluded: frozenset[str]) -> pd.DataFrame:
    """Mean, median and model count per place, from a place x model table, without ``excluded``."""
    kept = per_model.drop(columns=[m for m in per_model.columns if m in excluded]).reindex(index)
    return pd.DataFrame({"mean": kept.mean(axis=1), "median": kept.median(axis=1), "n_models": kept.notna().sum(axis=1)})


def period_table(annual: pd.DataFrame, key: str, scenario: str, period: str, *, complete: bool) -> pd.DataFrame:
    """Each model's period mean per place. With ``complete`` a model needs every year of the period."""
    first, last = (int(year) for year in period.split("-"))
    window = annual[(annual["scenario"] == scenario) & annual["year"].between(first, last)].dropna(subset=["value"])
    grouped = window.groupby([key, "model"])["value"]
    means = grouped.mean()
    if complete:
        means = means[grouped.count() == last - first + 1]
    return means.unstack("model")


def stored_table(cells: Sequence[object], index: pd.Index) -> pd.DataFrame:
    """Place x model table from the processed masters' ``values_per_model`` JSON."""
    rows = [json.loads(cell) if isinstance(cell, str) and cell else {} for cell in cells]
    return pd.DataFrame(rows, index=index, dtype="float64")


def compare(rebuilt: pd.Series, published: pd.Series, label: str, *, limit: Optional[float] = None) -> tuple[float, int]:
    """Check a rebuilt column against the published one.

    Returns the largest difference and how many places are blank in the published column only. Raises when a value
    differs, or when a published value cannot be rebuilt. ``limit`` replaces the exact-match tolerance (aridity only).
    """
    new, old = rebuilt.astype("float64").to_numpy(), pd.to_numeric(published, errors="coerce").astype("float64").to_numpy()
    lost = int((np.isnan(new) & ~np.isnan(old)).sum())
    if lost:
        raise ReproductionError(f"{label}: {lost} published value(s) cannot be rebuilt")
    both = ~np.isnan(new) & ~np.isnan(old)
    gap = float(np.abs(new[both] - old[both]).max()) if both.any() else 0.0
    allowed = limit if limit is not None else TOLERANCE * max(1.0, float(np.abs(old[both]).max()) if both.any() else 1.0)
    if gap > allowed:
        raise ReproductionError(f"{label}: rebuilt values differ by up to {gap:.6g}")
    return gap, int((~np.isnan(new) & np.isnan(old)).sum())


def rebuild_master(master: pd.DataFrame, tables: dict[tuple[str, str, str], pd.DataFrame], key: str,
                   excluded: frozenset[str], *, limit: Optional[float] = None) -> tuple[pd.DataFrame, dict[str, object]]:
    """Return the master without ``excluded`` models, after checking that all models reproduce it."""
    result = master.copy()
    index = pd.Index(master[key])
    if index.has_duplicates:
        raise ReproductionError(f"duplicate {key} in the published master")
    gap, blank_kept, new_blank = 0.0, 0, 0
    for window, columns in value_columns(master).items():
        table = tables[window]
        before, after = ensemble(table, index, frozenset()), ensemble(table, index, excluded)
        blank = pd.to_numeric(master[columns["mean"]], errors="coerce").isna().to_numpy()
        for statistic, column in columns.items():
            if statistic == "n_models":
                if not np.array_equal(before["n_models"].to_numpy()[~blank], master[column].to_numpy()[~blank]):
                    raise ReproductionError(f"{column}: model counts differ")
                result[column] = np.where(blank, master[column], after["n_models"]).astype(master[column].dtype)
                continue
            found, kept = compare(before[statistic], master[column], column, limit=limit)
            gap = max(gap, found)
            blank_kept += kept if statistic == "mean" else 0
            values = np.where(blank, np.nan, after[statistic].to_numpy())
            new_blank += int((np.isnan(values) & ~blank).sum()) if statistic == "mean" else 0
            result[column] = values.astype(master[column].dtype)
    return result, {"gap": gap, "blank_kept": blank_kept, "new_blank": new_blank}


def rebuild_yearly(annual: pd.DataFrame, published: pd.DataFrame, key: str,
                   excluded: frozenset[str], *, limit: Optional[float] = None) -> tuple[pd.DataFrame, float]:
    """Return the yearly ensemble without ``excluded`` models, after checking that all models reproduce it."""
    by = [key, "scenario", "year"]
    values = annual.dropna(subset=["value"])
    index = pd.MultiIndex.from_frame(published[by])
    if index.has_duplicates:
        raise ReproductionError("duplicate rows in the published yearly ensemble")

    def statistics(frame: pd.DataFrame) -> pd.DataFrame:
        found = frame.groupby(by)["value"].agg(mean="mean", median="median", n_models="count")
        return found.reindex(index)

    before, after = statistics(values), statistics(values[~values["model"].isin(excluded)])
    result, gap = published.copy(), 0.0
    for statistic in STATISTICS:
        if statistic not in published:
            continue
        found, _ = compare(before[statistic].fillna(0) if statistic == "n_models" else before[statistic],
                           published[statistic], f"yearly_ensemble {statistic}", limit=limit)
        gap = max(gap, found)
        column = after[statistic].fillna(0) if statistic == "n_models" else after[statistic]
        if statistic != "n_models":
            column = column.where(published[statistic].notna().to_numpy())
        result[statistic] = column.to_numpy().astype(published[statistic].dtype)
    return result, gap


def cached_yearly(processed: Path, slug: str, level: str, state: str, places: Optional[set[str]] = None,
                  windows: Sequence[tuple[str, str]] = ()) -> pd.DataFrame:
    """Per-model yearly values aggregated from the pipeline's cached yearly grids.

    Follows the pipeline: the area-weighted mean of finite cells (``aggregate_cell_values``), blank below the coverage
    floor for the drought family only (``aggregate_grid_values_with_retention``), and ``subcell_idw_fill`` for islands
    smaller than a grid cell. ``places`` limits the rows to those keys. For aridity, ``windows`` (scenario, period)
    adds period rows, with the period in ``year``, rolled up per grid cell first as the pipeline does.
    """
    internal, tag = processed / "_internal", state.lower()
    weight_files = []
    for sidecar in (internal / "spatial_weights").glob(f"{level}__*.parquet.json"):
        described = json.loads(sidecar.read_text())
        if str(described.get("state", "")).lower() == tag and described.get("level") == level:
            weight_files.append((sidecar.with_suffix(""), described["grid_id"]))
    if len(weight_files) != 1:
        raise ReproductionError(f"expected one weights file for {level} {state}, found {len(weight_files)}")
    weights, grid_id = pd.read_parquet(weight_files[0][0]), weight_files[0][1]
    roots = [p for p in internal.glob(f"*/grid_metrics/{slug}") if p.is_dir()]
    if len(roots) != 1:
        raise ReproductionError(f"expected one grid cache for {slug}, found {len(roots)}")
    keys = {unit: "|".join(alias(part) for part in (state, *str(unit).split("||"))) for unit in weights["unit_key"].unique()}
    if places is not None:
        weights = weights[weights["unit_key"].map(keys).isin(places)].reset_index(drop=True)
    codes, units = pd.factorize(weights["unit_key"])
    cells, area = weights["cell_index"].to_numpy(dtype=int), weights["area_m2"].to_numpy(dtype=float)
    total, names = np.bincount(codes, area, len(units)), [keys[unit] for unit in units]
    value_name = METRICS_BY_SLUG[slug].value_col
    floor = 0.0
    if roots[0].parents[1].name == "drought_risk":
        floor = float((METRICS_BY_SLUG[slug].params or {}).get("min_polygon_cell_weight_fraction", 0.5))

    def aggregate(field: xr.DataArray, year: object, scenario: str, model: str) -> pd.DataFrame:
        flat = np.asarray(field.values, dtype=float).ravel()[cells]
        finite = np.isfinite(flat)
        kept = np.bincount(codes, np.where(finite, area, 0.0), len(units))
        summed = np.bincount(codes, np.where(finite, flat * area, 0.0), len(units))
        with np.errstate(divide="ignore", invalid="ignore"):
            values = pd.Series(np.where((kept > 0) & (kept / total >= floor), summed / kept, np.nan), index=units)
        if (kept == 0).any():
            for unit, filled in subcell_idw_fill(field, weights).items():
                values[unit] = filled
        return pd.DataFrame({f"{level}_key": names, "value": values.to_numpy(), "year": year,
                             "scenario": scenario, "model": model})

    def read_year(path: Path) -> list[pd.DataFrame]:
        with xr.open_dataset(path) as dataset:
            field = dataset[value_name if value_name in dataset else "value"].load().squeeze(drop=True)
        return [aggregate(field, int(path.stem), path.parent.name, path.parents[2].name)]

    def read_cube(path: Path) -> list[pd.DataFrame]:
        params = METRICS_BY_SLUG[slug].params or {}
        with xr.open_dataset(path) as pet, xr.open_dataset(path.with_name("pr_monthly.nc")) as rain:
            annual = annual_aridity_index_grid(rain["pr_monthly"].load(), pet["pet_monthly"].load(),
                                               min_months_per_year=int(params.get("min_months_per_year", 12)))["value"]
        scenario, model = path.parents[1].name, path.parents[3].name
        frames = [aggregate(annual.sel(year=year), int(year), scenario, model) for year in annual["year"].values]
        for found, period in windows:
            if found == scenario:
                first, last = (int(year) for year in period.split("-"))
                rolled = period_rollup_grid(annual, period_name=period, years=(first, last), rollup="period_mean",
                                            min_years_per_period_fraction=float(params.get("min_years_per_period_fraction", 0.75)))
                frames.append(aggregate(rolled["value"].squeeze(drop=True), period, scenario, model))
        return frames

    if slug == ARIDITY:  # Six monthly cubes per model hold what 236 yearly grids do.
        files = sorted((internal / "drought_risk" / "monthly_cube").glob(f"*/{grid_id}/*/*/pet_monthly.nc"))
        read = read_cube
    else:
        files = [p for model in sorted(roots[0].iterdir()) for p in sorted((model / grid_id).glob("*/*.nc")) if p.stem.isdigit()]
        read = read_year
    if not files:
        raise ReproductionError(f"no cached grids for {slug} {state}")
    with ThreadPoolExecutor(max_workers=6) as pool:
        return pd.concat([frame for frames in pool.map(read, files) for frame in frames], ignore_index=True)


def _shard(root: Path, slug: str, family: str, level: str, state: str) -> Path:
    return root / "metrics" / slug / family / "admin" / level / f"state={state}.parquet"


def _write(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False, compression="zstd")  # As the bundle builder writes.


def process(job: tuple[str, str, str, str, str, Optional[str]]) -> dict[str, object]:
    """Check and rebuild one metric, level and state. ``stage`` None checks only."""
    slug, level, state, source_text, processed_text, stage_text = job
    source, key, excluded = Path(source_text), f"{level}_key", excluded_models(slug)
    row: dict[str, object] = {"metric": slug, "level": level, "state": state, "status": "ok", "detail": ""}
    try:
        master = pd.read_parquet(_shard(source, slug, "masters", level, state))
        annual_path = _shard(source, slug, "yearly_models", level, state)
        annual = pd.read_parquet(annual_path) if annual_path.is_file() else None
        windows = value_columns(master)
        if slug == ARIDITY:
            cubes = cached_yearly(Path(processed_text), slug, level, state, windows=[(w[1], w[2]) for w in windows])
            is_period = cubes["year"].map(lambda year: isinstance(year, str))
            periods = cubes[is_period]
            tables = {w: periods[(periods["scenario"] == w[1]) & (periods["year"] == w[2])]
                      .pivot(index=key, columns="model", values="value") for w in windows}
            corrected = cubes[~is_period].assign(year=lambda frame: frame["year"].astype("int64"))
        elif slug.startswith("wbgt_"):
            if annual is None:
                raise ReproductionError("no per-model yearly values")
            tables = {w: period_table(annual.assign(value=annual["value"].astype("float64")), key, w[1], w[2], complete=True) for w in windows}
        else:
            stored = pd.read_parquet(Path(processed_text) / slug / state / f"master_metrics_by_{level}.parquet")
            names = ["district"] + (["block"] if level == "block" else [])
            if stored.duplicated(names).any():
                raise ReproductionError("duplicate places in the processed master")
            aligned = master[names].merge(stored, on=names, how="left", validate="one_to_one")
            index = pd.Index(master[key])
            tables = {w: stored_table(aligned["__".join((*w, "values_per_model"))], index) for w in windows}
        found = set().union(*(set(table.columns) for table in tables.values()))
        if annual is not None:
            found |= set(annual["model"].dropna().unique())
        limit = ARIDITY_LIMIT if slug == ARIDITY else None
        rebuilt, report = rebuild_master(master, tables, key, excluded, limit=limit)
        row.update(report, models_before=len(found), models_after=len(found - excluded))
        published = pd.read_parquet(_shard(source, slug, "yearly_ensemble", level, state))
        columns = [key, "scenario", "year", "model", "value"]
        numeric = annual.assign(value=annual["value"].astype("float64"))[columns] if annual is not None else None
        if slug == ARIDITY:
            numeric = corrected[columns]
            row["detail"] = "corrected method (CHG-0526) from monthly cubes"
            if annual is not None:  # The per-model file moves to the corrected method too; blanked places stay blank.
                order = [key, "scenario", "model", "year"]
                values = numeric.set_index(order)["value"].reindex(pd.MultiIndex.from_frame(annual[order]))
                kept = annual["value"].notna().to_numpy()
                annual = annual.assign(value=np.where(kept, values.to_numpy(), np.nan).astype(annual["value"].dtype))
        absent = set(published[key]) - (set(numeric[key]) if numeric is not None else set())
        if absent:
            cached = cached_yearly(Path(processed_text), slug, level, state, absent)[columns]
            numeric = cached if numeric is None else pd.concat([numeric, cached], ignore_index=True)
            row["detail"] = f"{len(absent)} place(s) from cached grids"
        try:
            yearly, row["yearly_gap"] = rebuild_yearly(
                numeric, published, key, excluded, limit=float("inf") if slug == ARIDITY else None)
        except ReproductionError:
            if slug.startswith("wbgt_") or slug == ARIDITY:
                raise
            numeric = cached_yearly(Path(processed_text), slug, level, state)[columns]
            row["detail"] = "all places from cached grids"
            yearly, row["yearly_gap"] = rebuild_yearly(numeric, published, key, excluded)
        if stage_text is not None:
            stage = Path(stage_text)
            _write(rebuilt, _shard(stage, slug, "masters", level, state))
            _write(yearly, _shard(stage, slug, "yearly_ensemble", level, state))
            if annual is not None:
                _write(annual[~annual["model"].isin(excluded)].reset_index(drop=True),
                       _shard(stage, slug, "yearly_models", level, state))
    except (ReproductionError, FileNotFoundError, KeyError, ValueError) as error:
        row.update(status="failed", detail=f"{type(error).__name__}: {error}")
    return row


def affected_metrics(source: Path) -> list[str]:
    """Published metrics whose per-model yearly values still contain an excluded model."""
    found = []
    for root in sorted((source / "metrics").iterdir()):
        try:
            excluded = excluded_models(root.name)
        except KeyError:
            continue  # Not a registered climate metric.
        if not excluded:
            continue
        for path in sorted((root / "yearly_models" / "admin" / "district").glob("state=*.parquet")):
            models = pd.read_parquet(path, columns=["model"])["model"]
            if models.empty:
                continue
            if models.isin(excluded).any():
                found.append(root.name)
            break
    return found


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Command-line entry point."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--stage", type=Path, required=True, help="Staging data folder; writes <stage>/processed_optimised.")
    parser.add_argument("--data-dir", type=Path, default=None, help="Source data folder (default: IRT_DATA_DIR).")
    parser.add_argument("--metric", action="append", help="Metric slug (repeatable). Default: every affected metric.")
    parser.add_argument("--level", choices=(*LEVELS, "all"), default="all")
    parser.add_argument("--state", action="append", help="State (repeatable). Default: all.")
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--dry-run", action="store_true", help="Check that published values can be rebuilt; write nothing.")
    args = parser.parse_args(argv)
    data_dir = (args.data_dir or get_paths_config().data_dir).resolve()
    source, stage = data_dir / "processed_optimised", args.stage.resolve() / "processed_optimised"
    if stage == source or stage.is_relative_to(data_dir) or data_dir.is_relative_to(args.stage.resolve()):
        parser.error("--stage must be outside the source data folder")
    metrics = args.metric or affected_metrics(source)
    clean = [slug for slug in metrics if not excluded_models(slug)]
    if clean:
        parser.error(f"no model is excluded from: {', '.join(clean)}")
    levels = LEVELS if args.level == "all" else (args.level,)
    jobs = []
    for slug in metrics:
        for level in levels:
            for path in sorted((source / "metrics" / slug / "masters" / "admin" / level).glob("state=*.parquet")):
                state = path.stem.removeprefix("state=")
                if not args.state or state in args.state:
                    jobs.append((slug, level, state, str(source), str(data_dir / "processed"),
                                 None if args.dry_run else str(stage)))
    if not jobs:
        parser.error("nothing matches the given metrics, levels and states")
    print(f"{len(metrics)} metrics, {len(jobs)} files | source {source} | "
          f"{'dry run, nothing written' if args.dry_run else f'stage {stage}'}", flush=True)
    rows: list[dict[str, object]] = []
    for slug in metrics:  # New workers for each metric: memory kept by long-lived ones ran a 128 GB machine out.
        batch = [job for job in jobs if job[0] == slug]
        with ProcessPoolExecutor(max_workers=max(1, min(args.workers, len(batch) or 1))) as pool:
            for row in pool.map(process, batch):
                rows.append(row)
                if row["status"] != "ok":
                    print(f"FAILED {row['metric']} {row['level']} {row['state']}: {row['detail']}", flush=True)
        print(f"{slug}: {len(rows)}/{len(jobs)} files", flush=True)
    report = pd.DataFrame(rows)
    if not args.dry_run:
        stage.parent.mkdir(parents=True, exist_ok=True)
        report_path = stage.parent / "drop_excluded_models_report.csv"
        if report_path.is_file():  # A stage may be filled in several runs; the latest result per file counts.
            report = pd.concat([pd.read_csv(report_path, keep_default_na=False, na_values=["nan"]), report])
            report = report.drop_duplicates(["metric", "level", "state"], keep="last")
        report.to_csv(report_path, index=False)
        report = pd.DataFrame(rows)
    failed = int((report["status"] != "ok").sum())
    good = report[report["status"] == "ok"]
    if not good.empty:
        print(good.groupby(["metric", "level"]).agg(
            files=("state", "size"), before=("models_before", "max"), after=("models_after", "max"), gap=("gap", "max"),
            new_blank=("new_blank", "sum"), blank_kept=("blank_kept", "sum")).to_string())
        print(f"yearly values taken partly from cached grids: {int((good['detail'] != '').sum())} files")
    print(f"files ok {len(good)}, failed {failed}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
