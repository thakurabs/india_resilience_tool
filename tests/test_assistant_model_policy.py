"""Regression guards for CHG-1001: defective temperature models stay out of assistant answers."""

from __future__ import annotations

import json
import math
from pathlib import Path

import pandas as pd
import pytest

from india_resilience_tool.assistant.catalogue import ALL_METRICS
from india_resilience_tool.assistant.data import BundleReader, Place, recompute_master
from india_resilience_tool.assistant.model_policy import (
    DEFECTIVE_TEMPERATURE_MODELS, daily_excluded_models, excluded_models,
)
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG
from india_resilience_tool.data.daily_climate import DailyClimateReader

HEAT = "txge35_extreme_heat_days"
RAIN = "pr_max_5day_precip"
KEY = "alpha|one"


def test_policy_covers_temperature_metrics_only() -> None:
    temperature = {slug for slug in ALL_METRICS
                   if METRICS_BY_SLUG[slug].var in ("tas", "tasmax", "tasmin") or slug.startswith("wbgt_")}
    # Aridity divides rainfall by temperature-driven evaporation; it was missed before CHG-1331.
    temperature.add("aridity_index_p_over_pet")
    assert {slug for slug in ALL_METRICS if excluded_models(slug)} == temperature
    assert excluded_models(RAIN) == frozenset() and excluded_models("spi3_count_months_lt_minus1") == frozenset()
    assert excluded_models("jrc_flood_depth_rp100") == frozenset()


def _annual(models: dict[str, float], years: range, scenario: str = "ssp245") -> pd.DataFrame:
    return pd.DataFrame([{"district_key": KEY, "model": model, "scenario": scenario, "year": year, "value": value}
                         for model, value in models.items() for year in years])


def test_recompute_master_drops_excluded_models_and_incomplete_periods() -> None:
    prefix = METRICS_BY_SLUG[HEAT].periods_metric_col
    master = pd.DataFrame({"state": ["Alpha"], "district": ["One"], "district_key": [KEY],
                           f"{prefix}__ssp245__2040-2042__mean": [999.0],
                           f"{prefix}__ssp245__2040-2042__median": [999.0],
                           f"{prefix}__ssp245__2040-2042__n_models": [4],
                           f"{prefix}__ssp245__2040-2042__p90": [999.0]})
    annual = pd.concat([
        _annual({"A": 10.0, "B": 20.0, "C": 60.0, "TaiESM1": 300.0, "CMCC-CM2-SR5": 250.0}, range(2040, 2043)),
        _annual({"D": 1000.0}, range(2040, 2042)),  # one year short: not a complete period
    ])
    result = recompute_master(master, annual, key="district_key", excluded=DEFECTIVE_TEMPERATURE_MODELS)
    assert result[f"{prefix}__ssp245__2040-2042__mean"].iloc[0] == pytest.approx(30.0)
    assert result[f"{prefix}__ssp245__2040-2042__median"].iloc[0] == pytest.approx(20.0)
    assert result[f"{prefix}__ssp245__2040-2042__n_models"].iloc[0] == 3
    assert f"{prefix}__ssp245__2040-2042__p90" not in result
    assert list(result[["state", "district", "district_key"]].iloc[0]) == ["Alpha", "One", KEY]


def test_recompute_master_leaves_unit_without_models_missing() -> None:
    prefix = METRICS_BY_SLUG[HEAT].periods_metric_col
    master = pd.DataFrame({"state": ["Alpha"], "district": ["One"], "district_key": [KEY],
                           f"{prefix}__ssp245__2040-2041__mean": [5.0]})
    annual = _annual({"TaiESM1": 300.0}, range(2040, 2042))
    result = recompute_master(master, annual, key="district_key", excluded=DEFECTIVE_TEMPERATURE_MODELS)
    assert math.isnan(result[f"{prefix}__ssp245__2040-2041__mean"].iloc[0])


def _write_metric(root: Path, slug: str, annual: pd.DataFrame) -> None:
    prefix = METRICS_BY_SLUG[slug].periods_metric_col
    base = root / "metrics" / slug
    for family, frame in (
        ("masters", pd.DataFrame({"state": ["Alpha"], "district": ["One"], "district_key": [KEY],
                                  f"{prefix}__ssp245__2040-2041__mean": [999.0]})),
        ("yearly_models", annual),
        ("yearly_ensemble", pd.DataFrame({"year": [2040], "mean": [999.0], "median": [999.0],
                                          "scenario": ["ssp245"], "district_key": [KEY]})),
    ):
        path = base / family / "admin" / "district" / "state=Alpha.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path)


def test_reader_excludes_defective_models_for_temperature_metrics_only(tmp_path: Path) -> None:
    annual = _annual({"A": 10.0, "B": 30.0, "TaiESM1": 300.0}, range(2040, 2042))
    _write_metric(tmp_path, HEAT, annual)
    _write_metric(tmp_path, RAIN, annual)
    reader, place = BundleReader(tmp_path), Place("Alpha", "One", KEY)
    prefix = METRICS_BY_SLUG[HEAT].periods_metric_col

    assert set(reader.yearly_models(HEAT, place)["model"]) == {"A", "B"}
    assert set(reader.yearly_models(RAIN, place)["model"]) == {"A", "B", "TaiESM1"}
    windows = reader.model_windows(HEAT, state="Alpha", scenario="ssp245", period="2040-2041")
    assert set(windows["model"]) == {"A", "B"}
    assert reader.master(HEAT, "Alpha")[f"{prefix}__ssp245__2040-2041__mean"].iloc[0] == pytest.approx(20.0)
    rain_prefix = METRICS_BY_SLUG[RAIN].periods_metric_col
    assert reader.master(RAIN, "Alpha")[f"{rain_prefix}__ssp245__2040-2041__mean"].iloc[0] == 999.0
    ensemble = reader.yearly_ensemble(HEAT, place).set_index("year")
    assert ensemble.loc[2040, "median"] == pytest.approx(20.0)


def test_reader_uses_published_master_when_excluded_models_are_absent(tmp_path: Path) -> None:
    _write_metric(tmp_path, HEAT, _annual({"A": 10.0, "B": 30.0}, range(2040, 2042)))
    prefix = METRICS_BY_SLUG[HEAT].periods_metric_col
    master = BundleReader(tmp_path).master(HEAT, "Alpha")
    assert master[f"{prefix}__ssp245__2040-2041__mean"].iloc[0] == 999.0


def test_daily_reader_drops_excluded_models_from_inventory_and_rows(tmp_path: Path) -> None:
    rows = pd.DataFrame([{"unit_key": KEY, "state": "Alpha", "district": "One", "block": None, "model": model,
                          "calendar": "standard", "year": 2040, "month": 1, "day": 1, "value": 30.0,
                          "valid_area_fraction": 1.0} for model in ("A", "TaiESM1")])
    rows.to_parquet(tmp_path / "projection-ssp245-tasmax.parquet")
    rows.to_parquet(tmp_path / "projection-ssp245-pr.parquet")
    product = {"source_kind": "projection", "source": "test", "scenario": "ssp245", "level": "district",
               "models": ["A", "TaiESM1"], "years": [2040], "unit_keys": [KEY]}
    (tmp_path / "manifest.json").write_text(json.dumps({"schema_version": 1, "products": [
        {**product, "variable": "tasmax", "path": "projection-ssp245-tasmax.parquet"},
        {**product, "variable": "pr", "path": "projection-ssp245-pr.parquet"},
    ]}), encoding="utf-8")
    reader = DailyClimateReader(tmp_path, excluded_models=daily_excluded_models())
    tasmax, rain = sorted(reader.products, key=lambda p: p.variable != "tasmax")
    assert tasmax.models == ["A"] and set(reader.read(tasmax, KEY, 2040, 2040)["model"]) == {"A"}
    assert rain.models == ["A", "TaiESM1"] and set(reader.read(rain, KEY, 2040, 2040)["model"]) == {"A", "TaiESM1"}


@pytest.mark.parametrize("models, warns", [({"A": 10.0, "TaiESM1": 300.0}, True), ({"A": 10.0}, False)])
def test_block_level_without_per_model_file_reads_as_published(tmp_path: Path, caplog, models: dict[str, float],
                                                               warns: bool) -> None:
    """Block aridity has no per-model file: it is still answered, with a warning while the release holds the models."""
    slug = "aridity_index_p_over_pet"
    _write_metric(tmp_path, slug, _annual(models, range(2040, 2042)))
    column = f"{METRICS_BY_SLUG[slug].periods_metric_col}__ssp245__2040-2041__mean"
    path = tmp_path / "metrics" / slug / "masters" / "admin" / "block" / "state=Alpha.parquet"
    path.parent.mkdir(parents=True)
    pd.DataFrame({"state": ["Alpha"], "district": ["One"], "block": ["B"], "block_key": ["alpha|one|b"],
                  column: [0.7]}).to_parquet(path)
    master = BundleReader(tmp_path).master(slug, "Alpha", level="block")
    assert master[column].iloc[0] == pytest.approx(0.7)
    assert ("no per-model block file" in caplog.text) is warns
