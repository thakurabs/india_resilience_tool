"""The metrics of CHG-1345: days >= 40 C, start of the 40 C season and its shift, rainfall totals, monsoon dry spell."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from india_resilience_tool.compute.extreme_rainfall_gridfirst import (
    annual_extreme_rainfall_grid, is_extreme_rainfall_gridfirst,
)
from india_resilience_tool.compute.heat_risk_gridfirst import (
    build_regular_season_mask, compute_heat_risk_rows_for_metric, first_threshold_run_doy, is_heat_risk_gridfirst,
    load_regular_season_mask,
)
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG, PIPELINE_METRICS_RAW
from india_resilience_tool.config.model_policy import excluded_models
from tools.pipeline import compute_indices_multiprocess as CMP

HEAT = ("txge40_very_hot_days", "heat_season_start_tx40", "heat_season_days_earlier_tx40")
RAIN = ("pr_annual_total", "pr_jjas_total", "pr_jjas_consecutive_dry_days_lt1mm")
T40 = 40.0 + 273.15
RAW = {m["slug"]: m for m in PIPELINE_METRICS_RAW}


def _year(year: int, cells: int = 1, fill: float = 300.0, name: str = "tasmax", units: str = "K") -> xr.DataArray:
    time = pd.date_range(f"{year}-01-01", f"{year}-12-31", freq="D")
    return xr.DataArray(
        np.full((time.size, 1, cells), fill), dims=("time", "lat", "lon"), name=name, attrs={"units": units},
        coords={"time": time, "lat": [0.5], "lon": [0.5 + i for i in range(cells)]},
    )


def _set(da: xr.DataArray, start: str, end: str, value: float, cell: int = 0) -> xr.DataArray:
    da.loc[{"time": slice(start, end), "lon": 0.5 + cell}] = value
    return da


def _start(da: xr.DataArray) -> np.ndarray:
    return first_threshold_run_doy(da, thresh_k=T40).values.reshape(-1)


def test_season_starts_on_the_first_day_of_the_first_three_day_run() -> None:
    da = _set(_year(2001), "2001-03-01", "2001-03-02", T40 + 5)  # two days do not count
    _set(da, "2001-04-20", "2001-04-22", T40)  # exactly 40 C counts
    _set(da, "2001-05-10", "2001-05-30", T40 + 3)
    assert _start(da)[0] == 110.0


def test_season_start_is_the_same_day_number_in_a_leap_year() -> None:
    assert _start(_set(_year(2004), "2004-04-20", "2004-04-22", T40))[0] == 110.0


def test_season_start_handles_360_day_and_noleap_calendars() -> None:
    for calendar, days in (("360_day", 360), ("noleap", 365)):
        time = xr.date_range("2001-01-01", periods=days, calendar=calendar, use_cftime=True)
        da = xr.DataArray(np.full((days, 1, 1), 300.0), dims=("time", "lat", "lon"),
                          coords={"time": time, "lat": [0.5], "lon": [0.5]})
        da[{"time": (da.time.dt.month == 4) & (da.time.dt.day >= 20) & (da.time.dt.day <= 22)}] = T40
        assert _start(da)[0] == 110.0, calendar


def test_season_start_blank_without_a_run_for_sea_cells_and_a_gap_breaks_a_run() -> None:
    assert np.isnan(_start(_year(2001))[0])
    assert np.isnan(_start(_year(2001, fill=np.nan))[0])
    da = _set(_year(2001), "2001-04-20", "2001-04-23", T40)
    _set(da, "2001-04-21", "2001-04-21", np.nan)
    assert np.isnan(_start(da)[0])


def test_season_start_sees_runs_at_both_ends_of_the_year() -> None:
    assert _start(_set(_year(2001), "2001-01-01", "2001-01-03", T40))[0] == 1.0
    assert _start(_set(_year(2001), "2001-12-29", "2001-12-31", T40))[0] == 363.0


BASE = range(1990, 2011)
START, EARLIER = RAW["heat_season_start_tx40"], RAW["heat_season_days_earlier_tx40"]


def _model(root: Path, name: str, hot: dict[int, dict[int, str]], cells: int, sea: tuple[int, ...] = ()) -> dict[int, Path]:
    """Write one model's years; ``hot[year][cell]`` is the first day (MM-DD) of a ten-day run at 41 C."""
    out: dict[int, Path] = {}
    (root / name).mkdir(parents=True, exist_ok=True)
    for year in [*BASE, 2050]:
        da = _year(year, cells)
        for cell, day in hot.get(year, {}).items():
            first = pd.Timestamp(f"{year}-{day}")
            _set(da, str(first.date()), str((first + pd.Timedelta(days=9)).date()), T40 + 1, cell)
        for cell in sea:
            _set(da, f"{year}-01-01", f"{year}-12-31", np.nan, cell)
        out[year] = root / name / f"{year}.nc"
        da.to_dataset().to_netcdf(out[year])
    return out


def _weights(units: dict[str, list[tuple[int, float]]]) -> pd.DataFrame:
    return pd.DataFrame([{"unit_key": u, "cell_index": c, "area_m2": a, "lat": 0.5, "lon": 0.5 + c}
                         for u, cells in units.items() for c, a in cells])


def _values(metric: dict, files: dict[int, Path], years: list[int], units: dict, mask: xr.DataArray | None) -> dict:
    paths = {year: {"tasmax": path} for year, path in files.items()}
    rows = compute_heat_risk_rows_for_metric(
        metric=metric, model="M", scenario="s", year_to_paths={y: paths[y] for y in years},
        baseline_year_to_paths={y: p for y, p in paths.items() if y in BASE}, weights=_weights(units), regular_season=mask,
    )
    return {(str(r["district"]), r["year"]): r["value"] for r in rows}


def _mask(root: Path, models: dict[str, dict[int, Path]]) -> xr.DataArray:
    build_regular_season_mask(models, var="tasmax", params=START["params"], cache_root=root / "cache")
    return load_regular_season_mask(root / "cache", START["params"])


def test_rule_is_judged_on_all_models_together(tmp_path: Path) -> None:
    """Regression guard: testing each model alone gave some places a date from 2 of 21 models."""
    # cell 0: 21 + 17 of 42 years (90.5 %) passes though model B alone would not; cell 1: 21 + 16 (88 %) fails for both.
    a = _model(tmp_path, "A", {y: {0: "04-20", 1: "04-20"} for y in [*BASE, 2050]}, 2)
    b = _model(tmp_path, "B", {y: {c: "04-20" for c, n in ((0, 17), (1, 16)) if y - 1990 < n} for y in BASE}, 2)
    mask = _mask(tmp_path, {"A": a, "B": b})
    assert mask.values.reshape(-1).tolist() == [True, False]
    for files in (a, b):  # both models give a date in the place that passes, neither in the other
        out = _values(START, files, list(BASE), {"in": [(0, 1.0)], "out": [(1, 1.0)]}, mask)
        assert np.nanmean([out["in", y] for y in BASE]) == 110.0
        assert all(np.isnan(out["out", y]) for y in BASE)


def test_mask_needs_every_baseline_year_and_is_rebuilt_when_models_change(tmp_path: Path) -> None:
    a = _model(tmp_path, "A", {y: {0: "04-20"} for y in BASE}, 1)
    b = _model(tmp_path, "B", {}, 1)
    assert _mask(tmp_path, {"A": a}).values.all()
    assert not _mask(tmp_path, {"A": a, "B": b}).values.any()
    with pytest.raises(ValueError, match="lacks baseline years.*2003"):
        _mask(tmp_path, {"A": {y: p for y, p in a.items() if y != 2003}})
    with pytest.raises(FileNotFoundError):
        load_regular_season_mask(tmp_path / "nothing", START["params"])


def test_season_metrics_refuse_to_run_without_the_mask(tmp_path: Path) -> None:
    a = _model(tmp_path, "A", {y: {0: "04-20"} for y in [*BASE, 2050]}, 1)
    for metric in (START, EARLIER):
        with pytest.raises(ValueError, match="regular-season mask"):
            _values(metric, a, [2050], {"D": [(0, 1.0)]}, None)


def test_place_needs_half_its_area_and_blanks_are_not_filled_from_neighbours(tmp_path: Path) -> None:
    a = _model(tmp_path, "A", {y: {0: "04-20", **({1: "04-20"} if y == 2050 else {})} for y in [*BASE, 2050]}, 2)
    units = {"half": [(0, 1.0), (1, 1.0)], "third": [(0, 1.0), (1, 2.0)], "tiny": [(1, 0.01)], "newly_hot": [(1, 1.0)]}
    for metric, expected in ((START, 110.0), (EARLIER, 0.0)):
        out = _values(metric, a, [2050], units, _mask(tmp_path, {"A": a}))
        assert out["half", 2050] == expected
        assert all(np.isnan(out[u, 2050]) for u in ("third", "tiny", "newly_hot"))


def test_days_earlier_is_measured_from_the_models_own_baseline(tmp_path: Path) -> None:
    hot = {y: {0: "04-20" if y % 2 else "04-30"} for y in BASE}  # days 110 and 120
    a = _model(tmp_path, "A", {**hot, 2050: {0: "04-05"}}, 1)  # day 95
    mask, units = _mask(tmp_path, {"A": a}), {"D": [(0, 1.0)]}
    start, earlier = (_values(m, a, [*BASE, 2050], units, mask) for m in (START, EARLIER))
    base = np.mean([start["D", y] for y in BASE])
    assert earlier["D", 2050] == pytest.approx(base - 95.0) and earlier["D", 2050] > 0
    assert np.mean([earlier["D", y] for y in BASE]) == pytest.approx(0.0, abs=1e-9)


def test_sea_cells_do_not_lower_days_above_40(tmp_path: Path) -> None:
    a = _model(tmp_path, "A", {2050: {0: "04-20"}}, 2, sea=(1,))
    assert _values(RAW["txge40_very_hot_days"], a, [2050], {"coast": [(0, 1.0), (1, 1.0)]}, None)["coast", 2050] == 10.0


def _rain(slug: str, da: xr.DataArray) -> float:
    return float(annual_extreme_rainfall_grid(da, slug=slug)["value"].isel(lat=0, lon=0))


def test_rainfall_totals_count_every_day_and_only_their_season() -> None:
    da = _year(2001, fill=0.5, name="pr", units="mm/day")  # below 1 mm still counts
    assert _rain("pr_annual_total", da) == pytest.approx(182.5)
    assert _rain("pr_jjas_total", da) == pytest.approx(61.0)  # 122 days
    flux = _year(2001, fill=2.0 / 86400.0, name="pr", units="kg m-2 s-1")
    assert _rain("pr_jjas_total", flux) == pytest.approx(244.0)
    assert _rain("pr_annual_total", _year(2004, fill=1.0, name="pr", units="mm/day")) == 365.0  # 29 February dropped


def test_monsoon_dry_spell_stays_inside_june_to_september() -> None:
    da = _year(2001, fill=5.0, name="pr", units="mm/day")
    _set(da, "2001-01-01", "2001-06-04", 0.0)  # the dry season ends on 4 June: 4 days count
    _set(da, "2001-07-10", "2001-07-19", 0.99)
    _set(da, "2001-09-26", "2001-12-31", 0.0)
    assert _rain("pr_jjas_consecutive_dry_days_lt1mm", da) == 10.0
    assert _rain("pr_consecutive_dry_days_lt1mm", da) == 155.0  # the all-year metric is unchanged
    assert _rain("pr_jjas_consecutive_dry_days_lt1mm", _year(2001, fill=1.0, name="pr", units="mm/day")) == 0.0


def test_coverage_is_judged_on_the_season_for_seasonal_metrics() -> None:
    da = _set(_year(2001, fill=2.0, name="pr", units="mm/day"), "2001-06-01", "2001-06-20", np.nan)
    assert np.isnan(_rain("pr_jjas_total", da)) and np.isfinite(_rain("pr_annual_total", da))
    assert all(np.isnan(_rain(slug, _year(2001, fill=np.nan, name="pr", units="mm/day"))) for slug in RAIN)


@pytest.mark.parametrize("slug", HEAT + RAIN)
def test_registration_dispatch_models_and_direction(slug: str) -> None:
    spec = METRICS_BY_SLUG[slug]
    dispatch = is_heat_risk_gridfirst if slug in HEAT else is_extreme_rainfall_gridfirst
    assert dispatch(slug, "district") and dispatch(slug, "block") and not dispatch(slug, "basin")
    assert callable(getattr(CMP, spec.compute))
    assert bool(excluded_models(slug)) == (slug in HEAT)
    lower_is_worse = {"heat_season_start_tx40", "pr_annual_total", "pr_jjas_total"}
    assert spec.rank_higher_is_worse is (slug not in lower_is_worse)


def test_days_earlier_reads_the_historical_baseline() -> None:
    roles = CMP._metric_role_varnames(metric=EARLIER, scenario="ssp245", level="district")
    assert roles["baseline"] == ("tasmax",)


def test_pipeline_builds_the_mask_from_all_allowed_models_even_in_a_filtered_run(tmp_path: Path, monkeypatch) -> None:
    files = {m: _model(tmp_path, m, {y: {0: "04-20"} for y in BASE}, 1) for m in ("A", "B")}
    monkeypatch.setattr(CMP, "BASE_OUTPUT_ROOT", tmp_path / "out")
    monkeypatch.setattr(CMP, "_get_models", lambda: ["A", "B", "TaiESM1", "NoTemperature"])
    monkeypatch.setattr(CMP, "var_data_dir", lambda root, subdir, var, model: tmp_path / model)
    monkeypatch.setattr(CMP, "validated_year_files_for_var", lambda d, var: (files[Path(d).name], {}))
    task = CMP.ProcessingTask(metric_idx=0, slug="heat_season_start_tx40", model="A", scenario="ssp245", scenario_conf={},
                              task_id=0, total_tasks=1)
    CMP._prepare_regular_season_masks([task], num_workers=1)
    sidecar = next((tmp_path / "out").rglob("*.nc.json"))
    assert '"models": [\n    "A",\n    "B"\n  ]' in sidecar.read_text()
