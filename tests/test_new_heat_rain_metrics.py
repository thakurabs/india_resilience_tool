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


# --- Display (CHG-1345 publication) ---------------------------------------------------------------------------------

def test_season_start_is_shown_as_a_date_everywhere_values_are_formatted() -> None:
    from india_resilience_tool.viz.formatting import (
        format_day_of_year, format_metric_compact, format_metric_number, format_metric_value, get_metric_display_units,
    )

    slug = "heat_season_start_tx40"
    assert [format_day_of_year(v) for v in (1, 59, 60, 110, 110.4, 365)] == [
        "1 Jan", "28 Feb", "1 Mar", "20 Apr", "20 Apr", "31 Dec"]  # 365-day calendar: day 60 is always 1 March
    assert format_day_of_year(None) == format_day_of_year(float("nan")) == "—" and format_day_of_year(400) == "400"
    for fmt in (format_metric_value, format_metric_compact, format_metric_number):
        assert fmt(110.0, metric_slug=slug) == "20 Apr"
    assert get_metric_display_units(metric_slug=slug) == "date"
    assert format_metric_value(12.0, metric_slug="heat_season_days_earlier_tx40") != "12 Jan"  # the shift stays in days


def test_legend_and_charts_label_days_of_year_as_dates() -> None:
    from india_resilience_tool.viz.charts import create_trend_figure_for_index_plotly, make_scenario_comparison_figure_plotly
    from india_resilience_tool.viz.colors import build_compact_binned_legend_card_html
    from india_resilience_tool.viz.formatting import format_day_of_year

    html = build_compact_binned_legend_card_html(vmin=91, vmax=121, cmap_name="Reds", nlevels=2,
                                                 value_formatter=format_day_of_year)
    assert "1 Apr - 16 Apr" in html and "16 Apr - 1 May" in html
    assert "91.0" in build_compact_binned_legend_card_html(vmin=91, vmax=121, cmap_name="Reds", nlevels=2)

    hist = pd.DataFrame({"year": range(1990, 2011), "mean": [110.0] * 21})
    trend = create_trend_figure_for_index_plotly(hist, hist.assign(year=hist.year + 50, mean=95.0), "Start", "ssp245",
                                                 units="date", compare_period_label="1990-2010", compare_period_mean=110.0)
    assert "15 Apr" in trend.layout.yaxis.ticktext and trend.data[0].text[0] == "20 Apr"
    assert "days" in trend.data[-1].hovertemplate
    panel = pd.DataFrame({"scenario": ["historical", "ssp245"], "period": ["1990-2010", "2040-2060"], "value": [110.0, 95.0]})
    bars = make_scenario_comparison_figure_plotly(panel, "Start", "ssp245", "2040-2060", "mean", "D", units="date")
    assert [t.text[0] for t in bars.data] == ["20 Apr", "5 Apr"] and "1 Apr" in bars.layout.yaxis.ticktext
    plain = create_trend_figure_for_index_plotly(hist, hist, "Days", "ssp245", units="days")
    assert plain.layout.yaxis.ticktext is None


def test_new_metrics_are_in_the_menus_and_no_sector_list_changes() -> None:
    from india_resilience_tool.config.metrics_registry import get_menu_metrics_for_domain

    heat = get_menu_metrics_for_domain("Heat Risk", spatial_family="admin", level="district")
    drought = get_menu_metrics_for_domain("Drought Risk", spatial_family="admin", level="block")
    assert heat[heat.index("txge35_extreme_heat_days") + 1:][:3] == [
        "txge40_very_hot_days", "heat_season_days_earlier_tx40", "heat_season_start_tx40"]
    assert {"pr_jjas_consecutive_dry_days_lt1mm", "pr_jjas_total", "pr_annual_total"} <= set(drought)
    assert METRICS_BY_SLUG["heat_season_start_tx40"].supports_baseline_comparison is False
    assert METRICS_BY_SLUG["heat_season_days_earlier_tx40"].supported_scenarios == ("ssp245", "ssp585")


def test_a_state_with_no_values_gets_the_same_columns_as_the_others(tmp_path: Path) -> None:
    """Regression guard: Kerala has no 40 C season anywhere, and the dashboard reported a missing build."""
    from tools.optimized.build_processed_optimised import fill_blank_state_master_columns

    cols = ["x__historical__1990-2010__mean", "x__historical__1990-2010__median", "x__ssp245__2040-2060__mean"]
    full = pd.DataFrame({"district": ["A"], "state": ["S1"], **{c: [1.0] for c in cols}, "climate_fill_method": ["native"]})
    blank = pd.DataFrame({"district": ["B", "C"], "state": ["S2", "S2"], "climate_fill_method": ["native"] * 2})
    full.to_parquet(tmp_path / "state=S1.parquet"); blank.to_parquet(tmp_path / "state=S2.parquet")
    before = (tmp_path / "state=S1.parquet").read_bytes()
    paths = sorted(tmp_path.glob("state=*.parquet"))
    assert fill_blank_state_master_columns(paths, supported_stats=("mean", "median")) == [tmp_path / "state=S2.parquet"]
    out = pd.read_parquet(tmp_path / "state=S2.parquet")
    assert list(out.columns) == ["district", "state", *cols, "climate_fill_method"] and out[cols].isna().all().all()
    assert (tmp_path / "state=S1.parquet").read_bytes() == before
    assert fill_blank_state_master_columns(paths, supported_stats=("mean", "median")) == []  # nothing left to fill


def test_blank_season_units_carry_a_reason_the_dashboard_shows_instead_of_an_error() -> None:
    from india_resilience_tool.analysis.map_enrichment import summarise_missing_selection
    from tools.optimized.build_processed_optimised import add_blank_unit_reason

    frame = pd.DataFrame({"district": ["A", "B"], "state": ["S", "S"],
                          "v__historical__1990-2010__mean": [110.0, np.nan], "v__ssp245__2040-2060__mean": [96.0, np.nan]})
    out = add_blank_unit_reason(frame, slug="heat_season_start_tx40", supported_stats=("mean",))
    assert out["exclusion_reason"].tolist() == ["eligible", "heat_season_not_regular"]
    assert "exclusion_reason" not in add_blank_unit_reason(frame, slug="txge40_very_hot_days", supported_stats=("mean",))
    message = summarise_missing_selection(out.iloc[[1]])
    assert message.startswith("No data for this selection.") and "40°C is not reached here almost every year" in message
    assert summarise_missing_selection(out) == ""  # a selection with a value is mapped, not explained away
