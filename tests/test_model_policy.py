"""Model-exclusion policy and its enforcement points (CHG-0723; contract §1.7, §7 Policy)."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from india_resilience_tool.compute import master_builder as MB
from india_resilience_tool.config import model_policy as MP
from india_resilience_tool.config.metrics_registry import PIPELINE_METRICS_RAW
from tools.pipeline import compute_indices_multiprocess as CMP

EXCLUDED = sorted(MP.TEMPERATURE_EXCLUDED_MODELS)


# ---------------------------------------------------------------------------
# policy content
# ---------------------------------------------------------------------------
def test_excluded_models_are_the_two_ruled_models() -> None:
    assert EXCLUDED == ["CMCC-CM2-SR5", "TaiESM1"]


@pytest.mark.parametrize(
    "slug, excluded",
    [
        ("txx_annual_max", True),  # tasmax
        ("tnn_annual_min", True),  # tasmin
        ("tas_annual_mean", True),  # tas only (drop_only)
        ("twb_days_ge_28", True),  # tas ancestry through Stull
        ("aridity_index_p_over_pet", True),  # pr + tasmax/tasmin
        ("wbgt_outdoor_route_b_days_ge_30", True),  # declared dependencies (no registry vars)
        ("wbgt_shade_stull_days_ge_30", True),
        ("spi3_count_months_lt_minus1", False),  # precipitation only keeps both models
        ("r99p_extreme_wet_precip", False),
    ],
)
def test_exclusion_follows_scientific_dependencies(slug: str, excluded: bool) -> None:
    assert (MP.excluded_models(slug) == frozenset(EXCLUDED)) is excluded
    assert MP.allowed_models(slug, ["ACCESS-CM2", *EXCLUDED]) == (
        ["ACCESS-CM2"] if excluded else ["ACCESS-CM2", *EXCLUDED]
    )


def test_twb_keeps_tas_ancestry_even_when_read_as_twb() -> None:
    assert {"tas", "hurs"} <= MP.scientific_dependencies("twb_annual_mean")
    assert MP.metric_dependencies({"slug": "x", "var": "twb"}) >= {"twb", "tas", "hurs"}


def test_unknown_slug_fails_closed() -> None:
    with pytest.raises(KeyError):
        MP.excluded_models("not_a_metric")


def test_every_pipeline_metric_resolves() -> None:
    for metric in PIPELINE_METRICS_RAW:
        MP.scientific_dependencies(metric["slug"])  # never raises for a registered slug


def test_declared_dependencies_cover_exactly_the_varless_pipeline_metrics() -> None:
    varless = {m["slug"] for m in PIPELINE_METRICS_RAW if not (m.get("vars") or m.get("var"))}
    assert varless == set(MP.DECLARED_DEPENDENCIES)


def test_validate_roster_rejects_excluded_models() -> None:
    MP.validate_roster("txx_annual_max", ["ACCESS-CM2"])
    MP.validate_roster("spi3_count_months_lt_minus1", ["ACCESS-CM2", "TaiESM1"])
    with pytest.raises(MP.ModelPolicyError, match="TaiESM1"):
        MP.validate_roster("txx_annual_max", ["ACCESS-CM2", "TaiESM1"])


def test_policy_hash_is_stable() -> None:
    assert MP.model_policy_hash() == MP.model_policy_hash()
    assert len(MP.model_policy_hash()) == 64


# ---------------------------------------------------------------------------
# planner
# ---------------------------------------------------------------------------
def _configure_planner(monkeypatch, tmp_path: Path, metrics: list[dict], models: list[str]) -> None:
    """Stub the planner's source inventory: every model has one valid 1990 file per variable."""
    from india_resilience_tool.data.source_inventory import InventoryYearRecord, SourceInventoryShard

    monkeypatch.setattr(CMP, "BASE_OUTPUT_ROOT", tmp_path / "processed")
    monkeypatch.setattr(CMP, "METRICS", metrics)
    monkeypatch.setattr(CMP, "SCENARIOS", {"historical": {"subdir": "historical/tas", "periods": {}}})
    monkeypatch.setattr(CMP, "_get_models", lambda: list(models))
    monkeypatch.setattr(CMP, "_inventory_path_engines", {})
    monkeypatch.setattr(CMP, "var_data_dir", lambda _root, sub, var, model: tmp_path / sub.split("/")[0] / var / model)
    for metric in metrics:
        for model in models:
            (tmp_path / "historical" / metric["var"] / model).mkdir(parents=True, exist_ok=True)

    def _loader(_cache_root, *, data_dir: Path, scenario: str, varname: str, model: str, allow_write: bool, engines=()):
        data_dir.mkdir(parents=True, exist_ok=True)
        path = data_dir / "1990.nc"
        path.touch()
        record = InventoryYearRecord(year=1990, path=path, size=10, mtime_ns=1, engine="netcdf4",
                                     open_status=True, validation_reason="ok", var_present=True)
        return SourceInventoryShard(schema_version=1, scenario=scenario, varname=varname, model=model,
                                    records=(record,), source_signature=f"{scenario}:{varname}:{model}")

    monkeypatch.setattr(CMP, "load_or_refresh_inventory_shard", _loader)


def test_planner_drops_excluded_models_for_temperature_but_keeps_them_for_precip(monkeypatch, tmp_path) -> None:
    metrics = [{"slug": "tas_metric", "var": "tas"}, {"slug": "pr_metric", "var": "pr"}]
    _configure_planner(monkeypatch, tmp_path, metrics, ["ModelA", "CMCC-CM2-SR5"])
    plan = CMP.build_processing_task_plan(level="district", state="Telangana")
    pairs = {(t.slug, t.model) for t in plan.tasks}
    assert ("tas_metric", "ModelA") in pairs
    assert ("tas_metric", "CMCC-CM2-SR5") not in pairs
    assert ("pr_metric", "CMCC-CM2-SR5") in pairs
    assert plan.skipped_counts_by_reason[CMP.SKIP_REASON_DEFECTIVE_TEMPERATURE_INPUTS] == 1
    assert CMP.SKIP_REASON_DEFECTIVE_TEMPERATURE_INPUTS in plan.skipped_reasons_by_metric["tas_metric"]


# ---------------------------------------------------------------------------
# ensemble step and master builder: stale folders are ignored, never deleted
# ---------------------------------------------------------------------------
def _district_tree(root: Path, models: dict[str, float], level: str = "district") -> Path:
    base = root / "Telangana" / ("districts" if level == "district" else "blocks")
    for model, value in models.items():
        unit = base / "Alpha" / model / "historical" if level == "district" else base / "Alpha" / "Beta" / model / "historical"
        unit.mkdir(parents=True, exist_ok=True)
        name = "Alpha" if level == "district" else "Beta"
        pd.DataFrame({"year": [2000], "value": [value]}).to_csv(unit / f"{name}_yearly.csv", index=False)
        pd.DataFrame({"period": ["1990-2010"], "value": [value]}).to_csv(unit / f"{name}_periods.csv", index=False)
    return base


@pytest.mark.parametrize("level", ["district", "block"])
def test_ensemble_ignores_stale_excluded_model_folder(tmp_path: Path, level: str) -> None:
    root = tmp_path / "txx_annual_max"
    level_root = _district_tree(root, {"ModelA": 1.0, "ModelB": 3.0, "CMCC-CM2-SR5": 100.0}, level)
    ens = level_root / "ensembles"
    ens.mkdir()
    fn = CMP._compute_district_ensembles if level == "district" else CMP._compute_block_ensembles
    kwargs = {} if level == "district" else {"yearly_cleanup_policy": "preserve"}
    fn(level_root, ens, slug="txx_annual_max", **kwargs)
    out = next(ens.rglob("*_yearly_ensemble.csv"))
    frame = pd.read_csv(out)
    assert frame["ensemble_mean"].iloc[0] == pytest.approx(2.0)
    stale = next(level_root.rglob("CMCC-CM2-SR5"))
    assert stale.is_dir() and any(stale.rglob("*_yearly.csv"))  # filtered out, never deleted


def test_ensemble_keeps_excluded_model_for_precip(tmp_path: Path) -> None:
    root = tmp_path / "r99p_extreme_wet_precip"
    level_root = _district_tree(root, {"ModelA": 1.0, "CMCC-CM2-SR5": 3.0})
    ens = level_root / "ensembles"
    ens.mkdir()
    CMP._compute_district_ensembles(level_root, ens, slug="r99p_extreme_wet_precip")
    frame = pd.read_csv(next(ens.rglob("*_yearly_ensemble.csv")))
    assert frame["ensemble_mean"].iloc[0] == pytest.approx(2.0)


@pytest.mark.parametrize("level", ["district", "block"])
def test_master_collectors_skip_excluded_models(tmp_path: Path, level: str) -> None:
    root = tmp_path / "processed"
    _district_tree(root, {"ModelA": 1.0, "TaiESM1": 9.0}, level)
    collect = MB._collect_district_data if level == "district" else MB._collect_block_data
    periods, yearly = collect(root / "Telangana", "Telangana", ["value"], verbose=False, metric_slug="txx_annual_max")
    assert set(periods["model"]) == {"ModelA"} and set(yearly["model"]) == {"ModelA"}
    periods, _ = collect(root / "Telangana", "Telangana", ["value"], verbose=False,
                         metric_slug="r99p_extreme_wet_precip")
    assert set(periods["model"]) == {"ModelA", "TaiESM1"}


def test_master_collectors_require_metric_slug(tmp_path: Path) -> None:
    with pytest.raises(TypeError):
        MB._collect_district_data(tmp_path, "Telangana", ["value"], verbose=False)  # type: ignore[call-arg]


def test_build_master_infers_slug_from_root_and_drops_excluded(tmp_path: Path) -> None:
    root = tmp_path / "txx_annual_max"
    _district_tree(root, {"ModelA": 1.0, "ModelB": 3.0, "CMCC-CM2-SR5": 100.0})
    master = MB.build_master_metrics(str(root), "Telangana", metric_col_in_periods="v",
                                     out_path=str(tmp_path / "m.csv"), verbose=False, level="district")
    assert int(master["v__historical__1990-2010__n_models"].iloc[0]) == 2
    assert set(json.loads(master["v__historical__1990-2010__values_per_model"].iloc[0])) == {"ModelA", "ModelB"}


# ---------------------------------------------------------------------------
# WBGT tools
# ---------------------------------------------------------------------------
def test_wbgt_ensemble_is_sixteen_policy_clean_models() -> None:
    from tools.diagnostics.wbgt_route_b_prepare import ENSEMBLE_MODELS

    assert len(ENSEMBLE_MODELS) == 16
    assert not set(ENSEMBLE_MODELS) & set(EXCLUDED)


@pytest.mark.parametrize(
    "module, argv",
    [
        ("tools.pipeline.publish_route_b_outdoor", ["--models", "ACCESS-CM2", "CMCC-CM2-SR5"]),
        ("tools.pipeline.publish_carbonplan_shade", ["--models", "ACCESS-CM2", "TaiESM1"]),
    ],
)
def test_wbgt_publishers_refuse_excluded_models(module: str, argv: list[str], capsys) -> None:
    import importlib

    main = importlib.import_module(module).main
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 2
    assert "excluded for defective temperature inputs" in capsys.readouterr().err


def test_optimised_builder_refuses_masters_with_excluded_models() -> None:
    """Old processed masters still hold the faulty models; publishing one would bring them back (CHG-1333)."""
    from tools.optimized.build_processed_optimised import _refuse_excluded_models

    column = "v__historical__1990-2010__values_per_model"
    old = pd.DataFrame({column: [json.dumps({"ACCESS-CM2": 1.0, "TaiESM1": 2.0}), None]})
    with pytest.raises(ValueError, match="build_master_metrics"):
        _refuse_excluded_models(old, slug="txx_annual_max")
    _refuse_excluded_models(old, slug="r99p_extreme_wet_precip")
    _refuse_excluded_models(old, slug="population_total")
    _refuse_excluded_models(pd.DataFrame({column: [json.dumps({"CMCC-ESM2": 1.0})]}), slug="txx_annual_max")


def test_optimised_builder_skips_yearly_files_of_excluded_models(tmp_path: Path) -> None:
    from tools.optimized.build_processed_optimised import _iter_yearly_csv_paths

    _district_tree(tmp_path, {"ModelA": 1.0, "TaiESM1": 2.0})
    state = tmp_path / "Telangana"
    assert len(_iter_yearly_csv_paths(state, level="district", slug="txx_annual_max")) == 1
    assert len(_iter_yearly_csv_paths(state, level="district", slug="r99p_extreme_wet_precip")) == 2
