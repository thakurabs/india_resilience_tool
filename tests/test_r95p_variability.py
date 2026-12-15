"""Tests for the r95p_interannual_variability builder (CHG-0778; per-model ensemble CHG-1041).

The six computation tests moved here unchanged from the retired proposal-bundle
builder tests; the builder test covers the new state discovery and write path.

Author: Abu Bakar Siddiqui Thakur
Email: absthakur@resilience.org.in
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

import india_resilience_tool.compute.r95p_variability as r95p_module
from india_resilience_tool.compute.r95p_variability import (
    TargetBuildError,
    build_r95p_interannual_variability,
    compute_r95p_interannual_variability_master_frame,
)
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG


def _write_master(
    tmp_path: Path,
    *,
    slug: str,
    state_name: str,
    level: str,
    df: pd.DataFrame,
) -> None:
    root = tmp_path / "processed" / slug / state_name
    root.mkdir(parents=True, exist_ok=True)
    filename = "master_metrics_by_block.csv" if level == "block" else "master_metrics_by_district.csv"
    df.to_csv(root / filename, index=False)


def _write_district_yearly(
    tmp_path: Path,
    *,
    slug: str,
    state_name: str,
    district_name: str,
    scenario: str,
    rows: list[dict[str, object]],
) -> None:
    """Write per-model yearly files: ``districts/<D>/<model>/<scenario>/<D>_yearly.csv`` (CHG-1041).

    Rows carry ``year``, ``mean`` (the yearly value), ``scenario`` and an optional ``model``
    (default ``M1``). Folder names use underscores for spaces, as the pipeline writes them.
    """
    folder = district_name.replace(" ", "_")
    frame = pd.DataFrame(rows)
    if "model" not in frame:
        frame["model"] = "M1"
    for (model, scen), group in frame.groupby(["model", "scenario"]):
        root = tmp_path / "processed" / slug / state_name / "districts" / folder / str(model) / str(scen)
        root.mkdir(parents=True, exist_ok=True)
        group.rename(columns={"mean": "value"})[["year", "value"]].to_csv(root / f"{folder}_yearly.csv", index=False)


def _seed_hydropower_baseline_source_masters(
    tmp_path: Path,
    *,
    ids: pd.DataFrame,
    state_name: str,
    baseline_token: str = "1990-2010",
) -> None:
    """Seed the Rx5day/CDD source masters with a shared historical baseline.

    CHG-0059 resolves the R95p helper baseline epoch from the Rx5day and CDD
    source masters (they must agree on the historical period token), so the
    helper builder needs both masters present with a resolvable
    ``__historical__{token}__mean`` column.
    """
    n = len(ids)
    for slug in ("pr_max_5day_precip", "pr_consecutive_dry_days_lt1mm"):
        base = METRICS_BY_SLUG[slug].periods_metric_col or METRICS_BY_SLUG[slug].value_col or slug
        df = ids.copy()
        df[f"{base}__ssp245__2020-2040__mean"] = [10.0] * n
        df[f"{base}__historical__{baseline_token}__mean"] = [5.0] * n
        _write_master(tmp_path, slug=slug, state_name=state_name, level="district", df=df)


def _write_r95p_yearly_with_historical(
    tmp_path: Path,
    *,
    state_name: str,
    district_name: str,
    future_rows: list[dict[str, object]],
    historical_rows: list[dict[str, object]],
) -> None:
    _write_district_yearly(
        tmp_path,
        slug="r95p_very_wet_precip",
        state_name=state_name,
        district_name=district_name,
        scenario="ignored",
        rows=future_rows + historical_rows,
    )


def test_compute_r95p_interannual_variability_master_frame_uses_cv_and_nan_for_insufficient_points(tmp_path: Path) -> None:
    state_name = "Telangana"
    ids = pd.DataFrame(
        {
            "state": [state_name, state_name],
            "district": ["A", "B"],
            "district_key": ["telangana|a", "telangana|b"],
        }
    )
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    _seed_hydropower_baseline_source_masters(tmp_path, ids=ids, state_name=state_name)
    _write_r95p_yearly_with_historical(
        tmp_path,
        state_name=state_name,
        district_name="A",
        future_rows=[
            {"year": 2020, "mean": 10.0, "scenario": "ssp245"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp245"},
            {"year": 2020, "mean": 10.0, "scenario": "ssp585"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp585"},
        ],
        historical_rows=[
            {"year": 1995, "mean": 8.0, "scenario": "historical"},
            {"year": 1996, "mean": 12.0, "scenario": "historical"},
        ],
    )
    _write_r95p_yearly_with_historical(
        tmp_path,
        state_name=state_name,
        district_name="B",
        future_rows=[
            {"year": 2020, "mean": 5.0, "scenario": "ssp245"},
            {"year": 2020, "mean": 5.0, "scenario": "ssp585"},
        ],
        historical_rows=[
            {"year": 1995, "mean": 5.0, "scenario": "historical"},
        ],
    )

    out = compute_r95p_interannual_variability_master_frame(
        level="district",
        state_name=state_name,
        data_dir=tmp_path,
    )

    col = "r95p_interannual_variability__ssp245__2020-2040__mean"
    values = dict(zip(out["district"], out[col]))
    assert round(float(values["A"]), 6) == round((5.0 / 15.0), 6)
    assert pd.isna(values["B"])


def test_compute_r95p_helper_emits_resolvable_canonical_historical_baseline(tmp_path: Path) -> None:
    """CHG-0059: the helper frame carries one hyphenated historical baseline
    column whose value is the CV over the chosen baseline window, and which is
    resolvable by the proposal-bundle baseline resolver."""
    state_name = "Telangana"
    ids = pd.DataFrame(
        {
            "state": [state_name],
            "district": ["A"],
            "district_key": ["telangana|a"],
        }
    )
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    _seed_hydropower_baseline_source_masters(tmp_path, ids=ids, state_name=state_name)
    _write_r95p_yearly_with_historical(
        tmp_path,
        state_name=state_name,
        district_name="A",
        future_rows=[
            {"year": 2020, "mean": 10.0, "scenario": "ssp245"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp245"},
            {"year": 2020, "mean": 10.0, "scenario": "ssp585"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp585"},
        ],
        historical_rows=[
            {"year": 1995, "mean": 10.0, "scenario": "historical"},
            {"year": 1996, "mean": 20.0, "scenario": "historical"},
        ],
    )

    out = compute_r95p_interannual_variability_master_frame(
        level="district",
        state_name=state_name,
        data_dir=tmp_path,
    )

    hist_col = "r95p_interannual_variability__historical__1990-2010__mean"
    assert hist_col in out.columns
    # CV over historical window [10, 20]: std(ddof=0)=5, mean=15 -> 5/15.
    assert round(float(out[hist_col].iloc[0]), 6) == round((5.0 / 15.0), 6)
    # The resolver used by the blended change lens must find this column.
    assert r95p_module._resolve_baseline_column(out, "r95p_interannual_variability") == hist_col


def test_compute_r95p_helper_keeps_legacy_historical_baseline_fallback(tmp_path: Path) -> None:
    """Legacy Hydropower source epochs remain tolerated when 1990-2010 is absent."""
    state_name = "Telangana"
    ids = pd.DataFrame(
        {
            "state": [state_name],
            "district": ["A"],
            "district_key": ["telangana|a"],
        }
    )
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    _seed_hydropower_baseline_source_masters(
        tmp_path,
        ids=ids,
        state_name=state_name,
        baseline_token="1995-2014",
    )
    _write_r95p_yearly_with_historical(
        tmp_path,
        state_name=state_name,
        district_name="A",
        future_rows=[
            {"year": 2020, "mean": 10.0, "scenario": "ssp245"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp245"},
            {"year": 2020, "mean": 10.0, "scenario": "ssp585"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp585"},
        ],
        historical_rows=[
            {"year": 1995, "mean": 10.0, "scenario": "historical"},
            {"year": 1996, "mean": 20.0, "scenario": "historical"},
        ],
    )

    out = compute_r95p_interannual_variability_master_frame(
        level="district",
        state_name=state_name,
        data_dir=tmp_path,
    )

    hist_col = "r95p_interannual_variability__historical__1995-2014__mean"
    assert hist_col in out.columns
    assert r95p_module._resolve_baseline_column(out, "r95p_interannual_variability") == hist_col


def test_compute_r95p_helper_raises_when_historical_window_has_no_finite_values(tmp_path: Path) -> None:
    state_name = "Telangana"
    ids = pd.DataFrame(
        {
            "state": [state_name],
            "district": ["A"],
            "district_key": ["telangana|a"],
        }
    )
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    _seed_hydropower_baseline_source_masters(tmp_path, ids=ids, state_name=state_name)
    _write_r95p_yearly_with_historical(
        tmp_path,
        state_name=state_name,
        district_name="A",
        future_rows=[
            {"year": 2020, "mean": 10.0, "scenario": "ssp245"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp245"},
            {"year": 2020, "mean": 10.0, "scenario": "ssp585"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp585"},
        ],
        historical_rows=[
            {"year": 1990, "mean": 10.0, "scenario": "historical"},
        ],
    )

    with pytest.raises(
        TargetBuildError,
        match="r95p_very_wet_precip.*level='district'.*state='Telangana'.*window='1990-2010'",
    ):
        compute_r95p_interannual_variability_master_frame(
            level="district",
            state_name=state_name,
            data_dir=tmp_path,
        )


def test_compute_r95p_helper_coverage_gated_unit_is_nan_not_raise(tmp_path: Path) -> None:
    """CHG-0177: the Hydropower R95p-variability helper must tolerate a
    coverage-gated unit whose ensemble yearly series is empty (a polygon that
    retains no precip grid cell, e.g. tiny Lakshadweep islands like Andrott).
    Such a unit scores NaN — as it already does for every other metric —
    instead of hard-raising and failing the whole Hydropower bundle for the
    state. A populated unit in the same state still yields a finite value, and
    the historical finite-guard still protects a genuinely uncomputed state.
    """
    state_name = "Lakshadweep"
    ids = pd.DataFrame(
        {
            "state": [state_name, state_name],
            "district": ["Kavaratti", "Andrott"],
            "district_key": ["lakshadweep|kavaratti", "lakshadweep|andrott"],
        }
    )
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    _seed_hydropower_baseline_source_masters(tmp_path, ids=ids, state_name=state_name)
    # Only the covered unit gets a yearly ensemble file; the coverage-gated unit
    # (Andrott) has no files, so it has no per-model series.
    _write_r95p_yearly_with_historical(
        tmp_path,
        state_name=state_name,
        district_name="Kavaratti",
        future_rows=[
            {"year": 2020, "mean": 10.0, "scenario": "ssp245"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp245"},
            {"year": 2020, "mean": 10.0, "scenario": "ssp585"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp585"},
        ],
        historical_rows=[
            {"year": 1995, "mean": 10.0, "scenario": "historical"},
            {"year": 1996, "mean": 20.0, "scenario": "historical"},
        ],
    )

    out = compute_r95p_interannual_variability_master_frame(
        level="district",
        state_name=state_name,
        data_dir=tmp_path,
    )

    future_col = "r95p_interannual_variability__ssp245__2020-2040__mean"
    hist_col = "r95p_interannual_variability__historical__1990-2010__mean"
    future_by_unit = dict(zip(out["district"], out[future_col]))
    hist_by_unit = dict(zip(out["district"], out[hist_col]))
    # Covered unit: CV over [10, 20] -> std(ddof=0)=5, mean=15 -> 5/15.
    assert round(float(future_by_unit["Kavaratti"]), 6) == round((5.0 / 15.0), 6)
    assert round(float(hist_by_unit["Kavaratti"]), 6) == round((5.0 / 15.0), 6)
    # Coverage-gated unit: NaN, not a hard error.
    assert pd.isna(future_by_unit["Andrott"])
    assert pd.isna(hist_by_unit["Andrott"])


def test_compute_r95p_helper_raises_when_source_baseline_tokens_disagree(tmp_path: Path) -> None:
    """CHG-0036 fail-fast: if Rx5day and CDD resolve to different historical
    baseline tokens, the helper builder refuses to emit a cosmetic change lens."""
    state_name = "Telangana"
    ids = pd.DataFrame(
        {
            "state": [state_name],
            "district": ["A"],
            "district_key": ["telangana|a"],
        }
    )
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    rx_base = METRICS_BY_SLUG["pr_max_5day_precip"].periods_metric_col or METRICS_BY_SLUG["pr_max_5day_precip"].value_col
    cdd_base = (
        METRICS_BY_SLUG["pr_consecutive_dry_days_lt1mm"].periods_metric_col
        or METRICS_BY_SLUG["pr_consecutive_dry_days_lt1mm"].value_col
    )
    rx_df = ids.copy()
    rx_df[f"{rx_base}__historical__1995-2014__mean"] = [5.0]
    _write_master(tmp_path, slug="pr_max_5day_precip", state_name=state_name, level="district", df=rx_df)
    cdd_df = ids.copy()
    cdd_df[f"{cdd_base}__historical__1985-2014__mean"] = [5.0]
    _write_master(tmp_path, slug="pr_consecutive_dry_days_lt1mm", state_name=state_name, level="district", df=cdd_df)

    with pytest.raises(TargetBuildError, match="baseline token mismatch"):
        compute_r95p_interannual_variability_master_frame(
            level="district",
            state_name=state_name,
            data_dir=tmp_path,
        )


def test_build_r95p_discovers_states_with_all_sources_and_writes_masters(tmp_path: Path) -> None:
    state_name = "Telangana"
    ids = pd.DataFrame(
        {
            "state": [state_name],
            "district": ["A"],
            "district_key": ["telangana|a"],
        }
    )
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    _seed_hydropower_baseline_source_masters(tmp_path, ids=ids, state_name=state_name)
    _write_r95p_yearly_with_historical(
        tmp_path,
        state_name=state_name,
        district_name="A",
        future_rows=[
            {"year": 2020, "mean": 10.0, "scenario": "ssp245"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp245"},
            {"year": 2020, "mean": 10.0, "scenario": "ssp585"},
            {"year": 2021, "mean": 20.0, "scenario": "ssp585"},
        ],
        historical_rows=[
            {"year": 1995, "mean": 10.0, "scenario": "historical"},
            {"year": 1996, "mean": 20.0, "scenario": "historical"},
        ],
    )
    # A state missing one source metric (no CDD master) is not discovered.
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name="Goa", level="district", df=ids)

    assert r95p_module.discover_states(data_dir=tmp_path) == [state_name]

    target = tmp_path / "processed" / "r95p_interannual_variability" / state_name / "master_metrics_by_district.csv"
    planned, failures = build_r95p_interannual_variability(
        levels=("district",), data_dir=tmp_path, dry_run=True, quiet=True
    )
    assert failures == []
    assert planned == [target]
    assert not target.exists()

    written, failures = build_r95p_interannual_variability(levels=("district",), data_dir=tmp_path, quiet=True)
    assert failures == []
    assert written == [target]
    assert target.with_suffix(".parquet").exists()
    out = pd.read_csv(target)
    hist_col = "r95p_interannual_variability__historical__1990-2010__mean"
    assert round(float(out[hist_col].iloc[0]), 6) == round(5.0 / 15.0, 6)


def _seed_state(tmp_path: Path, state_name: str, districts: list[str]) -> None:
    ids = pd.DataFrame({"state": state_name, "district": districts,
                        "district_key": [f"{state_name.lower()}|{d.lower()}" for d in districts]})
    _write_master(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, level="district", df=ids)
    _seed_hydropower_baseline_source_masters(tmp_path, ids=ids, state_name=state_name)


def _model_rows(model: str, values: list[float], start: int = 2020) -> list[dict[str, object]]:
    rows = [{"year": start + i, "mean": v, "scenario": scen, "model": model}
            for scen in ("ssp245", "ssp585") for i, v in enumerate(values)]
    return rows + [{"year": 1995 + i, "mean": v, "scenario": "historical", "model": model} for i, v in enumerate(values)]


def test_cv_is_computed_per_model_before_the_ensemble_summary(tmp_path: Path) -> None:
    # CHG-1041 regression guard: two models with opposite wet and dry years. The old method took the
    # CV of the year-by-year ensemble mean ([15, 15] -> 0); each model's own CV is 5/15.
    state_name = "Telangana"
    _seed_state(tmp_path, state_name, ["A"])
    _write_district_yearly(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, district_name="A",
                           scenario="ignored", rows=_model_rows("M1", [10.0, 20.0]) + _model_rows("M2", [20.0, 10.0]))
    out = compute_r95p_interannual_variability_master_frame(level="district", state_name=state_name, data_dir=tmp_path)
    for stat in ("mean", "median"):
        assert round(float(out[f"r95p_interannual_variability__ssp245__2020-2040__{stat}"].iloc[0]), 6) == round(5 / 15, 6)


def test_ensemble_mean_and_median_of_per_model_cvs_differ_for_a_skewed_ensemble(tmp_path: Path) -> None:
    state_name = "Telangana"
    _seed_state(tmp_path, state_name, ["A"])
    rows = (_model_rows("M1", [10.0, 10.0]) + _model_rows("M2", [10.0, 10.0])  # CV 0, 0
            + _model_rows("M3", [10.0, 30.0]))  # CV 10/20 = 0.5
    _write_district_yearly(tmp_path, slug="r95p_very_wet_precip", state_name=state_name, district_name="A",
                           scenario="ignored", rows=rows)
    out = compute_r95p_interannual_variability_master_frame(level="district", state_name=state_name, data_dir=tmp_path)
    assert float(out["r95p_interannual_variability__ssp245__2020-2040__median"].iloc[0]) == 0.0
    assert round(float(out["r95p_interannual_variability__ssp245__2020-2040__mean"].iloc[0]), 6) == round(0.5 / 3, 6)
    assert "r95p_interannual_variability__historical__1990-2010__median" in out.columns


def test_unit_folders_with_underscores_match_names_with_spaces(tmp_path: Path) -> None:
    state_name = "Maharashtra"
    _seed_state(tmp_path, state_name, ["Mumbai Suburban"])
    _write_district_yearly(tmp_path, slug="r95p_very_wet_precip", state_name=state_name,
                           district_name="Mumbai Suburban", scenario="ignored", rows=_model_rows("M1", [10.0, 20.0]))
    out = compute_r95p_interannual_variability_master_frame(level="district", state_name=state_name, data_dir=tmp_path)
    assert round(float(out["r95p_interannual_variability__ssp245__2020-2040__mean"].iloc[0]), 6) == round(5 / 15, 6)


def test_unit_names_with_glob_characters_are_read(tmp_path: Path) -> None:
    # CHG-1041 regression: Telangana blocks "Shankarampet[A]"/"[R]" were blank because "[A]" was read as a pattern.
    state_name = "Telangana"
    _seed_state(tmp_path, state_name, ["Shankarampet[A]"])
    _write_district_yearly(tmp_path, slug="r95p_very_wet_precip", state_name=state_name,
                           district_name="Shankarampet[A]", scenario="ignored", rows=_model_rows("M1", [10.0, 20.0]))
    out = compute_r95p_interannual_variability_master_frame(level="district", state_name=state_name, data_dir=tmp_path)
    assert round(float(out["r95p_interannual_variability__ssp245__2020-2040__mean"].iloc[0]), 6) == round(5 / 15, 6)
