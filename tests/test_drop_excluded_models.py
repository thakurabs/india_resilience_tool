"""Tests for taking excluded climate models out of published metrics (CHG-1332)."""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xarray as xr

from tools.optimized import drop_excluded_models as D

HEAT, WBGT, RAIN = "txx_annual_max", "wbgt_outdoor_route_b_days_ge_30", "pr_max_1day_precip"
KEYS = {"One": "alpha|one", "Two": "alpha|two"}
YEARS = range(1990, 2011)
WINDOW = "v__historical__1990-2010"


def _bundle(tmp: Path, slug: str, models: dict[str, float], *, published_mean: float | None = None,
            short: tuple[str, ...] = (), counts: bool = False) -> Path:
    """Write a one-state bundle: district One holds ``models``, district Two is blank. ``short`` models miss a year."""
    rows = [{"year": y, "value": v, "scenario": "historical", "model": m, "district_key": KEYS["One"]}
            for m, v in models.items() for y in (list(YEARS)[1:] if m in short else YEARS)]
    annual = pd.DataFrame(rows)
    period = {m: v for m, v in models.items() if not (m in short and slug.startswith("wbgt_"))}
    values = np.array(list(period.values()))
    mean = float(values.mean()) if published_mean is None else published_mean
    master = pd.DataFrame({"district": ["One", "Two"], "state": "Alpha", f"{WINDOW}__mean": [mean, np.nan],
                           f"{WINDOW}__median": [float(np.median(values)), np.nan], "district_key": list(KEYS.values())})
    master = master.astype({f"{WINDOW}__mean": "float32", f"{WINDOW}__median": "float32"})
    if counts:
        master[f"{WINDOW}__n_models"] = [len(period), 0]
    yearly = annual.groupby(["year", "scenario", "district_key"])["value"].agg(["mean", "median"]).reset_index()
    data = tmp / "data"
    for family, frame in (("masters", master), ("yearly_models", annual), ("yearly_ensemble", yearly)):
        path = D._shard(data / "processed_optimised", slug, family, "district", "Alpha")
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_parquet(path, index=False)
    stored = data / "processed" / slug / "Alpha" / "master_metrics_by_district.parquet"
    stored.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"district": ["One", "Two"], f"{WINDOW}__values_per_model": [json.dumps(models), None]}).to_parquet(stored)
    return data


def _run(data: Path, slug: str, stage: Path | None) -> dict[str, object]:
    return D.process((slug, "district", "Alpha", str(data / "processed_optimised"), str(data / "processed"),
                      str(stage / "processed_optimised") if stage else None))


def _staged(stage: Path, slug: str, family: str) -> pd.DataFrame:
    return pd.read_parquet(D._shard(stage / "processed_optimised", slug, family, "district", "Alpha"))


def test_master_and_yearly_files_lose_only_the_excluded_models(tmp_path: Path) -> None:
    data = _bundle(tmp_path, HEAT, {"A": 10.0, "B": 20.0, "C": 60.0, "TaiESM1": 300.0, "CMCC-CM2-SR5": 250.0})
    row = _run(data, HEAT, tmp_path / "stage")
    assert row["status"] == "ok" and (row["models_before"], row["models_after"]) == (5, 3)
    master = _staged(tmp_path / "stage", HEAT, "masters")
    assert master[f"{WINDOW}__mean"].iloc[0] == pytest.approx(30.0)
    assert master[f"{WINDOW}__median"].iloc[0] == pytest.approx(20.0)
    assert np.isnan(master[f"{WINDOW}__mean"].iloc[1])  # a blank stays blank, never zero
    published = pd.read_parquet(D._shard(data / "processed_optimised", HEAT, "masters", "district", "Alpha"))
    assert list(master.columns) == list(published.columns) and (master.dtypes == published.dtypes).all()
    assert set(_staged(tmp_path / "stage", HEAT, "yearly_models")["model"]) == {"A", "B", "C"}
    yearly = _staged(tmp_path / "stage", HEAT, "yearly_ensemble")
    assert yearly["mean"].tolist() == pytest.approx([30.0] * len(YEARS))


def test_nothing_is_written_when_published_values_cannot_be_rebuilt(tmp_path: Path) -> None:
    data = _bundle(tmp_path, HEAT, {"A": 10.0, "TaiESM1": 300.0}, published_mean=99.0)
    row = _run(data, HEAT, tmp_path / "stage")
    assert row["status"] == "failed" and "differ" in str(row["detail"])
    assert not (tmp_path / "stage").exists()


def test_wbgt_counts_only_models_with_every_year(tmp_path: Path) -> None:
    data = _bundle(tmp_path, WBGT, {"A": 10.0, "B": 30.0, "C": 1000.0, "TaiESM1": 300.0}, short=("C",), counts=True)
    row = _run(data, WBGT, tmp_path / "stage")
    assert row["status"] == "ok", row["detail"]
    master = _staged(tmp_path / "stage", WBGT, "masters")
    assert master[f"{WINDOW}__mean"].iloc[0] == pytest.approx(20.0)
    assert master[f"{WINDOW}__n_models"].tolist() == [2, 0]


def test_a_place_left_without_models_becomes_blank(tmp_path: Path) -> None:
    data = _bundle(tmp_path, HEAT, {"TaiESM1": 300.0})
    row = _run(data, HEAT, tmp_path / "stage")
    assert row["status"] == "ok" and row["new_blank"] == 1
    assert _staged(tmp_path / "stage", HEAT, "masters")[f"{WINDOW}__mean"].isna().all()


def test_values_blanked_by_hand_stay_blank(tmp_path: Path) -> None:
    data = _bundle(tmp_path, HEAT, {"A": 10.0, "TaiESM1": 300.0})
    path = D._shard(data / "processed_optimised", HEAT, "masters", "district", "Alpha")
    master = pd.read_parquet(path)
    master.loc[0, [f"{WINDOW}__mean", f"{WINDOW}__median"]] = np.nan
    master.to_parquet(path, index=False)
    row = _run(data, HEAT, tmp_path / "stage")
    assert row["status"] == "ok" and row["blank_kept"] == 1
    assert _staged(tmp_path / "stage", HEAT, "masters")[f"{WINDOW}__mean"].isna().all()


def _cache(data: Path, slug: str, models: dict[str, float]) -> None:
    """Pipeline caches: two cells for district One, the second blank in every grid and covering 40 % of its area."""
    internal = data / "processed" / "_internal"
    weights = internal / "spatial_weights" / "district__alpha__g1.parquet"
    weights.parent.mkdir(parents=True)
    pd.DataFrame({"unit_key": ["One", "One"], "cell_index": [0, 1], "lat_index": [0, 0], "lon_index": [0, 1],
                  "area_m2": [6.0, 4.0]}).to_parquet(weights)
    weights.with_name(weights.name + ".json").write_text(json.dumps({"state": "Alpha", "level": "district", "grid_id": "g1"}))
    for model, value in models.items():
        for year in YEARS:
            path = internal / "heat_risk" / "grid_metrics" / slug / model / "g1" / "historical" / f"{year}.nc"
            path.parent.mkdir(parents=True, exist_ok=True)
            xr.Dataset({"value": (("lat", "lon"), [[value, np.nan]])}, coords={"lat": [10.0], "lon": [75.0, 75.25]}).to_netcdf(path)


def test_missing_yearly_models_come_from_the_cached_grids(tmp_path: Path) -> None:
    models = {"A": 10.0, "B": 20.0, "TaiESM1": 300.0}
    data = _bundle(tmp_path, HEAT, models)
    D._shard(data / "processed_optimised", HEAT, "yearly_models", "district", "Alpha").unlink()
    row = _run(data, HEAT, tmp_path / "none")
    assert row["status"] == "failed" and not (tmp_path / "none").exists()  # no cache: refused, not guessed
    _cache(data, HEAT, models)
    row = _run(data, HEAT, tmp_path / "stage")
    assert row["status"] == "ok", row["detail"]
    assert _staged(tmp_path / "stage", HEAT, "yearly_ensemble")["mean"].tolist() == pytest.approx([15.0] * len(YEARS))
    assert not D._shard(tmp_path / "stage" / "processed_optimised", HEAT, "yearly_models", "district", "Alpha").exists()


def test_cached_grids_that_disagree_with_the_published_trend_are_refused(tmp_path: Path) -> None:
    data = _bundle(tmp_path, HEAT, {"A": 10.0, "TaiESM1": 300.0})
    D._shard(data / "processed_optimised", HEAT, "yearly_models", "district", "Alpha").unlink()
    _cache(data, HEAT, {"A": 11.0, "TaiESM1": 300.0})
    assert _run(data, HEAT, tmp_path / "stage")["status"] == "failed"


def test_affected_metrics_and_stage_guard(tmp_path: Path) -> None:
    data = _bundle(tmp_path, HEAT, {"A": 1.0, "TaiESM1": 2.0})
    _bundle(tmp_path, RAIN, {"A": 1.0, "TaiESM1": 2.0})
    _bundle(tmp_path, "twb_annual_mean", {"A": 1.0, "B": 2.0})
    assert D.affected_metrics(data / "processed_optimised") == [HEAT]
    with pytest.raises(SystemExit):
        D.main(["--data-dir", str(data), "--stage", str(data)])
    with pytest.raises(SystemExit):
        D.main(["--data-dir", str(data), "--stage", str(tmp_path / "s"), "--metric", RAIN])


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    data = _bundle(tmp_path, HEAT, {"A": 1.0, "TaiESM1": 2.0})
    assert D.main(["--data-dir", str(data), "--stage", str(tmp_path / "stage"), "--dry-run", "--workers", "1"]) == 0
    assert not (tmp_path / "stage").exists()


def test_aridity_comes_from_the_corrected_cubes_within_a_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The published aridity predates CHG-0526, so it may differ a little from the cubes; hand-made blanks survive."""
    slug, models = D.ARIDITY, {"A": 0.5, "B": 0.7, "TaiESM1": 1.2}
    data = _bundle(tmp_path, slug, {m: v - 0.01 for m, v in models.items()})

    def cubes(processed: Path, name: str, level: str, state: str, places=None, windows=()) -> pd.DataFrame:
        times = [*YEARS, *(period for _, period in windows)]
        return pd.DataFrame([{"district_key": key, "scenario": "historical", "model": m, "year": t, "value": v}
                             for m, v in models.items() for t in times for key in KEYS.values()])

    monkeypatch.setattr(D, "cached_yearly", cubes)
    row = _run(data, slug, tmp_path / "stage")
    assert row["status"] == "ok", row["detail"]
    assert row["gap"] == pytest.approx(0.01, abs=1e-6) and row["blank_kept"] == 1
    master = _staged(tmp_path / "stage", slug, "masters")
    assert master[f"{WINDOW}__mean"].iloc[0] == pytest.approx(0.6) and np.isnan(master[f"{WINDOW}__mean"].iloc[1])
    yearly = _staged(tmp_path / "stage", slug, "yearly_models")
    assert set(yearly["model"]) == {"A", "B"} and yearly["value"].max() == pytest.approx(0.7)
    monkeypatch.setattr(D, "ARIDITY_LIMIT", 0.001)
    assert _run(data, slug, None)["status"] == "failed"
