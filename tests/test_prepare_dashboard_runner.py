from __future__ import annotations

import argparse
import io
import subprocess
from contextlib import redirect_stdout
from pathlib import Path

import pytest

from tools.runs.prepare_dashboard import (
    _resolve_bundle_metrics,
    BundleRuntimeScope,
    ClimateLevelReadiness,
    ClimateRuntimeScope,
    DEFAULT_VALIDATION_TESTS,
    PlannedCommand,
    build_aqueduct_plan,
    build_blocks_geojson_plan,
    build_climate_hazards_plan,
    build_command_plan,
    build_built_up_area_plan,
    build_dashboard_package_plan,
    build_groundwater_plan,
    build_jrc_flood_depth_plan,
    build_lulc_plan,
    build_population_plan,
    build_rural_facilities_plan,
    build_cli,
    execute_plan,
    main,
)


def _climate_scope(*, levels: list[str], pending_by_level: dict[str, list[str]]) -> ClimateRuntimeScope:
    by_level: dict[str, ClimateLevelReadiness] = {}
    for level in levels:
        pending = tuple(pending_by_level.get(level, []))
        selected = tuple(pending_by_level.get(level, []))
        by_level[level] = ClimateLevelReadiness(
            level=level,
            selected_metrics=selected,
            runnable_metrics=selected,
            compute_pending_metrics=pending,
            masters_pending_metrics=pending,
            optimized_pending_metrics=pending,
            complete_metrics=tuple(),
            unrunnable_metrics=tuple(),
            unrunnable_reasons_by_metric={},
        )
    return ClimateRuntimeScope(levels=tuple(levels), by_level=by_level, global_issues=())


def test_aqueduct_bundle_builds_expected_default_steps() -> None:
    args = argparse.Namespace(
        overwrite=True,
        plan_only=False,
        dry_run=False,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        prepare_baseline=False,
        source_gdb=None,
        baseline_csv=None,
        metric_slug=None,
        skip_validation=False,
    )
    scope = BundleRuntimeScope(
        selected_metrics=["aq_water_stress"],
        pending_metrics=["aq_water_stress"],
        has_global_issues=False,
    )
    plan = build_aqueduct_plan(args, runtime_scope=scope)
    labels = [step.label for step in plan]
    assert labels == [
        "blocks-geojson",
        "aqueduct-admin-crosswalk",
        "aqueduct-block-crosswalk",
        "aqueduct-admin-masters",
        "aqueduct-validate",
        "processed-optimised-build",
        "processed-optimised-state-values",
        "processed-optimised-audit",
    ]
    build_step = plan[labels.index("processed-optimised-build")]
    assert "--overwrite" in build_step.argv
    assert "--prune-scope" not in build_step.argv
    assert "--full-rebuild" not in build_step.argv
    assert "--metric" in build_step.argv
    assert "--skip-audit" in build_step.argv


def test_aqueduct_bundle_requires_inputs_when_prepare_baseline_enabled() -> None:
    args = argparse.Namespace(
        overwrite=True,
        prepare_baseline=True,
        source_gdb=None,
        baseline_csv=None,
        metric_slug=None,
        skip_validation=False,
    )
    try:
        build_aqueduct_plan(args, include_runtime=False)
    except SystemExit as exc:
        assert "requires both --source-gdb and --baseline-csv" in str(exc)
    else:
        raise AssertionError("Expected baseline-prep validation failure")


def test_climate_hazards_bundle_expands_admin_levels_and_adds_runtime_steps() -> None:
    args = argparse.Namespace(
        level="admin",
        state=["Telangana", "Karnataka"],
        metrics=["tas_annual_mean"],
        models=None,
        scenarios=None,
        workers=4,
        verbose=False,
        spi_legacy=False,
        spi_distribution=None,
        skip_compute=False,
        skip_masters=False,
        overwrite=False,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
    )
    scope = _climate_scope(
        levels=["district", "block"],
        pending_by_level={
            "district": ["tas_annual_mean"],
            "block": ["tas_annual_mean"],
        },
    )
    plan = build_climate_hazards_plan(args, runtime_scope=scope)
    labels = [step.label for step in plan]
    assert labels == [
        "climate-compute:district:Telangana",
        "climate-compute:district:Karnataka",
        "climate-compute:block:Telangana",
        "climate-compute:block:Karnataka",
        "climate-masters:district",
        "climate-masters:block",
        "composite-masters:district",
        "composite-masters:block",
        "processed-optimised-build:district+block",
        "processed-optimised-audit",
    ]
    assert any("--state" in step.argv for step in plan[:4])
    assert "--skip-existing" in plan[0].argv
    assert "--skip-existing" in plan[4].argv
    assert plan[6].argv[-1] == "--quiet"
    assert plan[7].argv[-1] == "--quiet"
    assert plan[8].argv.count("--level") == 2
    # Backward-compat guard: the climate composite step passes neither the metrics
    # override nor force_overwrite, so no "--overwrite" must leak in (overwrite=False here).
    assert "--overwrite" not in plan[6].argv
    assert "--overwrite" not in plan[7].argv


def test_climate_hazards_audit_only_only_runs_audit() -> None:
    args = argparse.Namespace(
        level="all",
        state=None,
        metrics=["tas_annual_mean"],
        models=None,
        scenarios=None,
        workers=None,
        verbose=False,
        spi_legacy=False,
        spi_distribution=None,
        skip_compute=False,
        skip_masters=False,
        overwrite=False,
        audit_only=True,
        skip_optimised=False,
        skip_audit=False,
    )
    scope = _climate_scope(
        levels=["district", "block"],
        pending_by_level={"district": ["tas_annual_mean"]},
    )
    plan = build_climate_hazards_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == ["processed-optimised-audit"]
    assert plan[0].argv.count("--level") == 2


def test_climate_hazards_skip_optimised_removes_only_build_stage() -> None:
    args = argparse.Namespace(
        level="admin",
        state=None,
        metrics=["tas_annual_mean"],
        models=None,
        scenarios=None,
        workers=None,
        verbose=False,
        spi_legacy=False,
        spi_distribution=None,
        skip_compute=False,
        skip_masters=False,
        overwrite=False,
        audit_only=False,
        skip_optimised=True,
        skip_audit=False,
    )
    scope = _climate_scope(
        levels=["district", "block"],
        pending_by_level={
            "district": ["tas_annual_mean"],
            "block": ["tas_annual_mean"],
        },
    )
    plan = build_climate_hazards_plan(args, runtime_scope=scope)
    assert [step.label for step in plan][-1] == "processed-optimised-audit"
    assert "processed-optimised-build" not in [step.label for step in plan]


def test_climate_hazards_skip_masters_skips_composite_stage() -> None:
    args = argparse.Namespace(
        level="admin",
        state=["Telangana"],
        metrics=["tas_annual_mean"],
        models=None,
        scenarios=None,
        workers=None,
        verbose=False,
        spi_legacy=False,
        spi_distribution=None,
        skip_compute=False,
        skip_masters=True,
        overwrite=False,
        audit_only=False,
        skip_optimised=True,
        skip_audit=False,
    )
    scope = _climate_scope(
        levels=["district", "block"],
        pending_by_level={"district": ["tas_annual_mean"], "block": ["tas_annual_mean"]},
    )

    plan = build_climate_hazards_plan(args, runtime_scope=scope)

    assert not any(step.label.startswith("composite-masters:") for step in plan)


def test_climate_hazards_overwrite_passes_flag_to_compute() -> None:
    args = argparse.Namespace(
        level="district",
        state=["Telangana"],
        metrics=["tas_annual_mean"],
        models=None,
        scenarios=None,
        workers=None,
        verbose=False,
        spi_legacy=False,
        spi_distribution=None,
        skip_compute=False,
        skip_masters=True,
        overwrite=True,
        audit_only=False,
        skip_optimised=True,
        skip_audit=False,
    )
    scope = _climate_scope(levels=["district"], pending_by_level={"district": ["tas_annual_mean"]})

    plan = build_climate_hazards_plan(args, runtime_scope=scope)

    assert plan[0].label == "climate-compute:district:Telangana"
    assert "--overwrite" in plan[0].argv
    assert "--skip-existing" not in plan[0].argv


def test_climate_hazards_overwrite_uses_single_optimised_rebuild_for_full_selected_scope() -> None:
    args = argparse.Namespace(
        level="all",
        state=None,
        metrics=["metric_a", "metric_b"],
        models=None,
        scenarios=None,
        workers=None,
        verbose=False,
        spi_legacy=False,
        spi_distribution=None,
        skip_compute=True,
        skip_masters=True,
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
    )
    scope = ClimateRuntimeScope(
        levels=("district", "block"),
        by_level={
            "district": ClimateLevelReadiness(
                level="district",
                selected_metrics=("metric_a", "metric_b"),
                runnable_metrics=("metric_a", "metric_b"),
                compute_pending_metrics=("metric_a",),
                masters_pending_metrics=("metric_a",),
                optimized_pending_metrics=("metric_a",),
                complete_metrics=("metric_b",),
                unrunnable_metrics=(),
                unrunnable_reasons_by_metric={},
            ),
            "block": ClimateLevelReadiness(
                level="block",
                selected_metrics=("metric_a", "metric_b"),
                runnable_metrics=("metric_a", "metric_b"),
                compute_pending_metrics=("metric_b",),
                masters_pending_metrics=("metric_b",),
                optimized_pending_metrics=("metric_b",),
                complete_metrics=("metric_a",),
                unrunnable_metrics=(),
                unrunnable_reasons_by_metric={},
            ),
        },
        global_issues=(),
    )

    plan = build_climate_hazards_plan(args, runtime_scope=scope)

    assert [step.label for step in plan] == [
        "processed-optimised-build:district+block",
        "processed-optimised-audit",
    ]
    assert plan[0].argv.count("--level") == 2
    assert "--overwrite" in plan[0].argv
    assert "--prune-scope" not in plan[0].argv
    assert "--full-rebuild" not in plan[0].argv
    assert plan[0].argv.count("--metric") == 9
    assert "composite_heat_risk" in plan[0].argv
    assert "composite_water_risk" in plan[0].argv
    assert "metric_a" in plan[0].argv
    assert "metric_b" in plan[0].argv


def test_dashboard_package_combines_bundle_stages_and_single_runtime_refresh(monkeypatch) -> None:
    parser = build_cli()
    args = parser.parse_args(
        [
            "dashboard-package",
            "--level",
            "admin",
            "--overwrite",
            "--include-pytest",
        ]
    )
    scope_map = {
        "aqueduct": BundleRuntimeScope(
            selected_metrics=["aq_water_stress"],
            pending_metrics=["aq_water_stress"],
            has_global_issues=False,
        ),
        "population-exposure": BundleRuntimeScope(
            selected_metrics=["population_total"],
            pending_metrics=["population_total"],
            has_global_issues=False,
        ),
        "built-up-area": BundleRuntimeScope(
            selected_metrics=["built_up_area_km2"],
            pending_metrics=["built_up_area_km2"],
            has_global_issues=False,
        ),
        "lulc": BundleRuntimeScope(
            selected_metrics=["lulc_agri_area_km2"],
            pending_metrics=["lulc_agri_area_km2"],
            has_global_issues=False,
        ),
        "groundwater": BundleRuntimeScope(
            selected_metrics=["gw_stage_extraction_pct"],
            pending_metrics=["gw_stage_extraction_pct"],
            has_global_issues=False,
        ),
    }
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: _climate_scope(
            levels=["district", "block"],
            pending_by_level={
                "district": ["tas_annual_mean"],
                "block": ["tas_annual_mean"],
            },
        ),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_composite_runtime_scope",
        lambda **_kwargs: BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_proposal_runtime_scope",
        lambda **_kwargs: BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_runtime_scope",
        lambda bundle, *_args, **_kwargs: scope_map[bundle],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_bundle_metrics",
        lambda bundle, _args: [
            "tas_annual_mean",
            "aq_water_stress",
            "population_total",
            "built_up_area_km2",
            "lulc_agri_area_km2",
            "gw_stage_extraction_pct",
        ]
        if bundle == "dashboard-package"
        else [],
    )
    plan = build_dashboard_package_plan(args)
    labels = [step.label for step in plan]
    assert labels[0:5] == [
        "blocks-geojson",
        "climate-compute:district:Telangana",
        "climate-compute:block:Telangana",
        "climate-masters:district",
        "climate-masters:block",
    ]
    assert labels.count("processed-optimised-build") == 1
    assert labels.count("processed-optimised-audit") == 1
    assert "population-admin-masters" in labels
    assert "built-up-area-admin-masters" in labels
    assert "lulc-admin-masters" in labels
    assert "groundwater-district-masters" in labels
    assert labels[-1] == "pytest-validation"


def test_dashboard_package_with_jrc_requires_prefixed_inputs_unless_audit_only() -> None:
    parser = build_cli()
    args = parser.parse_args(["dashboard-package", "--include-jrc-flood-depth"])
    with pytest.raises(SystemExit, match="requires --jrc-source-dir and --jrc-assume-units m"):
        build_dashboard_package_plan(args)


def test_dashboard_package_audit_only_allows_missing_jrc_inputs(monkeypatch) -> None:
    parser = build_cli()
    args = parser.parse_args(["dashboard-package", "--include-jrc-flood-depth", "--audit-only"])
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: _climate_scope(levels=["district"], pending_by_level={"district": ["tas_annual_mean"]}),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_composite_runtime_scope",
        lambda **_kwargs: BundleRuntimeScope(selected_metrics=["composite_heat_risk"], pending_metrics=["composite_heat_risk"], has_global_issues=False),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_proposal_runtime_scope",
        lambda **_kwargs: BundleRuntimeScope(selected_metrics=["composite_health_risk"], pending_metrics=["composite_health_risk"], has_global_issues=False),
    )
    scope_map = {
        "aqueduct": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "population-exposure": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "built-up-area": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "lulc": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "groundwater": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "jrc-flood-depth": BundleRuntimeScope(
            selected_metrics=["jrc_flood_depth_rp10"],
            pending_metrics=["jrc_flood_depth_rp10"],
            has_global_issues=False,
        ),
    }
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_runtime_scope",
        lambda bundle, *_args, **_kwargs: scope_map[bundle],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_bundle_metrics",
        lambda bundle, _args: ["tas_annual_mean", "jrc_flood_depth_rp10"] if bundle == "dashboard-package" else [],
    )
    plan = build_dashboard_package_plan(args)
    assert [step.label for step in plan] == ["processed-optimised-audit"]


def test_dashboard_package_with_jrc_merges_scope_and_keeps_single_runtime_refresh(monkeypatch) -> None:
    parser = build_cli()
    args = parser.parse_args(
        [
            "dashboard-package",
            "--level",
            "admin",
            "--overwrite",
            "--include-jrc-flood-depth",
            "--jrc-source-dir",
            "/tmp/jrc",
            "--jrc-assume-units",
            "m",
        ]
    )
    scope_map = {
        "aqueduct": BundleRuntimeScope(selected_metrics=["aq_water_stress"], pending_metrics=["aq_water_stress"], has_global_issues=False),
        "population-exposure": BundleRuntimeScope(selected_metrics=["population_total"], pending_metrics=["population_total"], has_global_issues=False),
        "built-up-area": BundleRuntimeScope(selected_metrics=["built_up_area_km2"], pending_metrics=["built_up_area_km2"], has_global_issues=False),
        "lulc": BundleRuntimeScope(selected_metrics=["lulc_agri_area_km2"], pending_metrics=["lulc_agri_area_km2"], has_global_issues=False),
        "groundwater": BundleRuntimeScope(selected_metrics=["gw_stage_extraction_pct"], pending_metrics=["gw_stage_extraction_pct"], has_global_issues=False),
        "jrc-flood-depth": BundleRuntimeScope(
            selected_metrics=["jrc_flood_depth_rp10", "jrc_flood_depth_rp50"],
            pending_metrics=["jrc_flood_depth_rp10", "jrc_flood_depth_rp50"],
            has_global_issues=False,
        ),
    }
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: _climate_scope(
            levels=["district", "block"],
            pending_by_level={"district": ["tas_annual_mean"], "block": ["tas_annual_mean"]},
        ),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_composite_runtime_scope",
        lambda **_kwargs: BundleRuntimeScope(
            selected_metrics=["composite_heat_risk", "composite_heat_stress"],
            pending_metrics=["composite_heat_risk", "composite_heat_stress"],
            has_global_issues=False,
        ),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_proposal_runtime_scope",
        lambda **_kwargs: BundleRuntimeScope(
            selected_metrics=["composite_health_risk", "composite_industrial_risk"],
            pending_metrics=["composite_health_risk", "composite_industrial_risk"],
            has_global_issues=False,
        ),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_runtime_scope",
        lambda bundle, *_args, **_kwargs: scope_map[bundle],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_bundle_metrics",
        lambda bundle, _args: [
            "tas_annual_mean",
            "aq_water_stress",
            "population_total",
            "built_up_area_km2",
            "lulc_agri_area_km2",
            "gw_stage_extraction_pct",
            "jrc_flood_depth_rp10",
            "jrc_flood_depth_rp50",
        ]
        if bundle == "dashboard-package"
        else [],
    )
    plan = build_dashboard_package_plan(args)
    labels = [step.label for step in plan]
    assert labels.count("blocks-geojson") == 1
    assert "proposal-bundles:district" in labels
    assert "proposal-bundles:block" in labels
    assert labels.index("proposal-bundles:district") > labels.index("composite-masters:block")
    assert labels.index("proposal-bundles:district") < labels.index("aqueduct-admin-crosswalk")
    assert "jrc-flood-depth-admin-masters" in labels
    assert labels.count("processed-optimised-build") == 1
    assert labels.count("processed-optimised-audit") == 1
    assert plan[labels.index("jrc-flood-depth-admin-masters")].argv.count("--dry-run") == 0


def test_population_bundle_builds_expected_steps() -> None:
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        population_raster=None,
    )
    scope = BundleRuntimeScope(
        selected_metrics=["population_total", "population_density"],
        pending_metrics=["population_total", "population_density"],
        has_global_issues=False,
    )
    plan = build_population_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == [
        "blocks-geojson",
        "population-admin-masters",
        "processed-optimised-build",
        "processed-optimised-state-values",
        "processed-optimised-audit",
    ]


def test_groundwater_bundle_builds_expected_steps() -> None:
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        groundwater_workbook=None,
        groundwater_alias_csv=None,
    )
    scope = BundleRuntimeScope(
        selected_metrics=["gw_stage_extraction_pct"],
        pending_metrics=["gw_stage_extraction_pct"],
        has_global_issues=False,
    )
    plan = build_groundwater_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == [
        "groundwater-district-masters",
        "processed-optimised-build",
        "processed-optimised-state-values",
        "processed-optimised-audit",
    ]


def test_jrc_bundle_builds_expected_steps_and_never_forwards_builder_dry_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("IRT_DATA_DIR", str(tmp_path))
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        source_dir="/tmp/jrc",
        assume_units="m",
        districts_path=None,
        blocks_path=None,
        qa_dir=None,
        dry_run=True,
        plan_only=False,
    )
    scope = BundleRuntimeScope(
        selected_metrics=[
            "jrc_flood_extent_rp100",
            "jrc_flood_depth_rp10",
            "jrc_flood_depth_rp50",
            "jrc_flood_depth_rp100",
            "jrc_flood_depth_rp500",
        ],
        pending_metrics=[
            "jrc_flood_extent_rp100",
            "jrc_flood_depth_rp10",
            "jrc_flood_depth_rp50",
            "jrc_flood_depth_rp100",
            "jrc_flood_depth_rp500",
        ],
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == [
        "blocks-geojson",
        "jrc-flood-depth-admin-masters",
        "processed-optimised-build",
        "processed-optimised-audit",
    ]
    assert "--source-dir" in plan[1].argv
    assert "--assume-units" in plan[1].argv
    assert "--overwrite" in plan[1].argv
    assert plan[1].argv.count("--dry-run") == 0
    assert "--overwrite" not in plan[2].argv


def test_jrc_bundle_builds_composite_master_before_optimised_audit() -> None:
    # Regression guard: the JRC plan must build the Riverine Flood composite master
    # from the freshly built JRC metric masters BEFORE the optimized publish + audit.
    # Without this the optimized build packages and the audit checks a stale/empty
    # composite_flood_jrc_depth master and the run fails.
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        source_dir="/tmp/jrc",
        assume_units="m",
        districts_path=None,
        blocks_path=None,
        qa_dir=None,
        # The JRC subcommand's --state is a single string (not an argparse nargs list).
        state="Telangana",
        verbose=False,
        dry_run=True,
        plan_only=False,
    )
    selected = [
        "composite_flood_jrc_depth",
        "jrc_flood_depth_index_rp100",
        "jrc_flood_extent_rp100",
        "jrc_flood_depth_rp100",
    ]
    scope = BundleRuntimeScope(
        selected_metrics=selected,
        pending_metrics=selected,
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, runtime_scope=scope)
    labels = [step.label for step in plan]
    # Order is the contract being protected (positional, not presence-based).
    assert (
        labels.index("jrc-flood-depth-admin-masters")
        < labels.index("composite-masters:district")
        < labels.index("composite-masters:block")
        < labels.index("processed-optimised-build")
        < labels.index("processed-optimised-audit")
    )
    composite_district = plan[labels.index("composite-masters:district")]
    assert "--metric" in composite_district.argv
    assert "composite_flood_jrc_depth" in composite_district.argv
    # force_overwrite=True: derived composite always rebuilt from just-built masters.
    assert "--overwrite" in composite_district.argv
    # Regression guard: a string --state must pass through whole, never char-split
    # (--state Telangana, not --state T --state e ...).
    state_idx = [i for i, tok in enumerate(composite_district.argv) if tok == "--state"]
    assert len(state_idx) == 1
    assert composite_district.argv[state_idx[0] + 1] == "Telangana"
    # Raw JRC metric slugs must never be passed to build_composite_metrics.
    for raw in ("jrc_flood_depth_index_rp100", "jrc_flood_extent_rp100", "jrc_flood_depth_rp100"):
        assert raw not in composite_district.argv


def test_jrc_bundle_composite_keeps_comma_named_ut_whole() -> None:
    # Regression guard (CHG-0115): the UT "Dadra, Nagar Haveli, Daman & Diu" is the
    # only Indian state/UT whose canonical name contains commas. The JRC composite
    # step must pass it WHOLE to build_composite_metrics; the prior _append_repeat /
    # _resolve_admin_states CSV split fractured it into three phantom states ("Dadra",
    # "Nagar Haveli", "Daman & Diu") with no source masters, yielding empty composite
    # parquets that failed the parity audit. Red/green: 3 --state tokens before, 1 after.
    ut = "Dadra, Nagar Haveli, Daman & Diu"
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        source_dir="/tmp/jrc",
        assume_units="m",
        districts_path=None,
        blocks_path=None,
        qa_dir=None,
        state=ut,
        verbose=False,
        dry_run=True,
        plan_only=False,
    )
    selected = [
        "composite_flood_jrc_depth",
        "jrc_flood_depth_index_rp100",
        "jrc_flood_extent_rp100",
        "jrc_flood_depth_rp100",
    ]
    scope = BundleRuntimeScope(
        selected_metrics=selected,
        pending_metrics=selected,
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, runtime_scope=scope)
    labels = [step.label for step in plan]

    # Both composite steps must carry exactly one --state token, the whole UT name.
    for label in ("composite-masters:district", "composite-masters:block"):
        argv = plan[labels.index(label)].argv
        state_idx = [i for i, tok in enumerate(argv) if tok == "--state"]
        assert len(state_idx) == 1, f"{label} fractured --state: {argv}"
        assert argv[state_idx[0] + 1] == ut

    # Writer/reader name parity pin: the admin-masters builder that writes the source
    # masters must key off the SAME whole name the composite reader will look up.
    builder = plan[labels.index("jrc-flood-depth-admin-masters")].argv
    builder_state_idx = [i for i, tok in enumerate(builder) if tok == "--state"]
    assert len(builder_state_idx) == 1
    assert builder[builder_state_idx[0] + 1] == ut


def test_jrc_bundle_metric_resolution_includes_derived_index_slug() -> None:
    args = argparse.Namespace(include_jrc_flood_depth=False, level="admin", metric_slug=None)

    metrics = _resolve_bundle_metrics("jrc-flood-depth", args)

    assert metrics == [
        "composite_flood_jrc_depth",
        "jrc_flood_depth_index_rp100",
        "jrc_flood_extent_rp100",
        "jrc_flood_depth_rp100",
    ]


def test_rural_facilities_bundle_metric_resolution_and_plan() -> None:
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        dry_run=True,
        plan_only=False,
        rural_facilities_source_dir="/tmp/rural",
        rural_facilities_qa_dir="/tmp/qa",
        rural_facilities_overlay_dir="/tmp/overlay",
    )
    metrics = _resolve_bundle_metrics("rural-facilities", args)
    assert metrics == [
        "rural_facilities_total_count",
        "rural_facilities_agro_count",
        "rural_facilities_education_count",
        "rural_facilities_health_count",
        "rural_facilities_service_count",
        "rural_facilities_total_count_per_100k",
        "rural_facilities_agro_count_per_100k",
        "rural_facilities_education_count_per_100k",
        "rural_facilities_health_count_per_100k",
        "rural_facilities_service_count_per_100k",
    ]
    scope = BundleRuntimeScope(selected_metrics=metrics, pending_metrics=metrics, has_global_issues=False)
    plan = build_rural_facilities_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == [
        "blocks-geojson",
        "rural-facilities-admin-masters",
        "admin-exposure-summary",
        "processed-optimised-build",
        "processed-optimised-state-values",
        "processed-optimised-audit",
    ]
    assert "--source-dir" in plan[1].argv
    assert "--qa-dir" in plan[1].argv
    assert "--overlay-dir" in plan[1].argv


def test_built_up_area_bundle_metric_resolution_and_plan() -> None:
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        dry_run=True,
        plan_only=False,
        built_up_raster="/tmp/built.tif",
        built_up_qa_dir="/tmp/qa",
        built_up_overlay_dir="/tmp/overlay",
    )
    metrics = _resolve_bundle_metrics("built-up-area", args)
    assert metrics == ["built_up_area_km2", "built_up_area_share_pct"]
    scope = BundleRuntimeScope(selected_metrics=metrics, pending_metrics=metrics, has_global_issues=False)
    plan = build_built_up_area_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == [
        "blocks-geojson",
        "built-up-area-admin-masters",
        "processed-optimised-build",
        "admin-exposure-summary",
        "processed-optimised-audit",
    ]
    assert "--raster" in plan[1].argv
    assert "--qa-dir" in plan[1].argv
    assert "--overlay-dir" in plan[1].argv


def test_lulc_bundle_metric_resolution_and_plan() -> None:
    args = argparse.Namespace(
        overwrite=True,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        dry_run=True,
        plan_only=False,
        lulc_raster="/tmp/lulc.tif",
        lulc_qa_dir="/tmp/qa",
        lulc_overlay_dir="/tmp/overlay",
        lulc_allow_total_outlier=True,
        lulc_allow_unexpected_values=True,
        lulc_allow_share_outlier=True,
    )
    metrics = _resolve_bundle_metrics("lulc", args)
    assert metrics == ["lulc_agri_area_km2", "lulc_agri_share_pct"]
    scope = BundleRuntimeScope(selected_metrics=metrics, pending_metrics=metrics, has_global_issues=False)
    plan = build_lulc_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == [
        "blocks-geojson",
        "lulc-admin-masters",
        "processed-optimised-build",
        "admin-exposure-summary",
        "processed-optimised-audit",
    ]
    assert "--raster" in plan[1].argv
    assert "--qa-dir" in plan[1].argv
    assert "--overlay-dir" in plan[1].argv
    assert "--allow-total-outlier" in plan[1].argv
    assert "--allow-unexpected-values" in plan[1].argv
    assert "--allow-share-outlier" in plan[1].argv


def test_dashboard_package_can_include_rural_facilities() -> None:
    args = argparse.Namespace(include_jrc_flood_depth=False, include_rural_facilities=True, level="admin", metric_slug=None)
    metrics = _resolve_bundle_metrics("dashboard-package", args)
    assert "rural_facilities_total_count" in metrics
    assert "rural_facilities_service_count_per_100k" in metrics
    assert "built_up_area_km2" in metrics
    assert "lulc_agri_area_km2" in metrics


def test_dashboard_package_jrc_scope_resolution_excludes_retired_index_slug() -> None:
    # CHG-0759: the severity index is retired from the dashboard, so the package
    # must not republish it into processed_optimised.
    args = argparse.Namespace(include_jrc_flood_depth=True, level="admin", metric_slug=None)

    metrics = _resolve_bundle_metrics("dashboard-package", args)

    assert "jrc_flood_depth_index_rp100" not in metrics
    assert "jrc_flood_extent_rp100" in metrics
    assert "jrc_flood_depth_rp100" in metrics


def test_jrc_bundle_requires_source_flags_for_plan_only() -> None:
    parser = build_cli()
    args = parser.parse_args(["jrc-flood-depth", "--plan-only"])
    with pytest.raises(SystemExit, match="requires --source-dir and --assume-units m"):
        build_command_plan(args)


def test_jrc_bundle_audit_only_does_not_require_source_flags() -> None:
    parser = build_cli()
    args = parser.parse_args(["jrc-flood-depth", "--audit-only"])
    scope = BundleRuntimeScope(
        selected_metrics=["jrc_flood_depth_rp10"],
        pending_metrics=["jrc_flood_depth_rp10"],
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, runtime_scope=scope)
    assert [step.label for step in plan] == ["processed-optimised-audit"]


def test_jrc_step_passthrough_includes_builder_inputs_but_not_builder_dry_run() -> None:
    parser = build_cli()
    args = parser.parse_args(
        [
            "jrc-flood-depth-admin-masters",
            "--source-dir",
            "/tmp/jrc",
            "--assume-units",
            "m",
            "--districts-path",
            "/tmp/districts.geojson",
            "--blocks-path",
            "/tmp/blocks.geojson",
            "--qa-dir",
            "/tmp/qa",
            "--overwrite",
            "--dry-run",
        ]
    )
    plan = build_command_plan(args)
    assert [step.label for step in plan] == ["jrc-flood-depth-admin-masters"]
    assert "--source-dir" in plan[0].argv
    assert "--districts-path" in plan[0].argv
    assert "--blocks-path" in plan[0].argv
    assert "--qa-dir" in plan[0].argv
    assert "--overwrite" in plan[0].argv
    assert plan[0].argv.count("--dry-run") == 0


def test_blocks_geojson_step_builds_expected_command() -> None:
    args = argparse.Namespace(overwrite=True)
    plan = build_blocks_geojson_plan(args)
    assert [step.label for step in plan] == ["blocks-geojson"]
    assert plan[0].argv[1:] == ["-m", "tools.geodata.build_blocks_geojson", "--overwrite"]


def test_execute_plan_dry_run_prints_commands_without_running() -> None:
    plan = [PlannedCommand(label="one", argv=["python", "-m", "example"])]
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = execute_plan(plan, dry_run=True, plan_only=False)
    text = buf.getvalue()
    assert rc == 0
    assert "DRY-RUN one" in text
    assert "python -m example" in text


def test_execute_plan_plan_only_uses_plan_prefix() -> None:
    plan = [PlannedCommand(label="one", argv=["python", "-m", "example"])]
    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = execute_plan(plan, dry_run=False, plan_only=True)
    text = buf.getvalue()
    assert rc == 0
    assert "PLAN one" in text


def test_execute_plan_returns_nonzero_and_prints_failed_step_summary(monkeypatch) -> None:
    plan = [PlannedCommand(label="climate-compute:block", argv=["python", "-m", "example"])]

    def _raise_called_process_error(*_args, **_kwargs):
        raise subprocess.CalledProcessError(returncode=7, cmd=["python", "-m", "example"])

    monkeypatch.setattr("tools.runs.prepare_dashboard.subprocess.run", _raise_called_process_error)

    buf = io.StringIO()
    with redirect_stdout(buf):
        rc = execute_plan(plan, dry_run=False, plan_only=False)
    text = buf.getvalue()

    assert rc == 7
    assert "STEP FAILED [1/1] climate-compute:block (exit=7)" in text


def test_main_returns_nonzero_when_climate_readiness_remains_incomplete(monkeypatch) -> None:
    scopes = [
        _climate_scope(levels=["district", "block"], pending_by_level={"block": ["tas_annual_mean"]}),
        _climate_scope(levels=["district", "block"], pending_by_level={"block": ["tas_annual_mean"]}),
    ]

    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: scopes.pop(0),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.build_climate_hazards_plan",
        lambda *args, **kwargs: [PlannedCommand(label="noop", argv=["python", "-m", "noop"])],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.execute_plan",
        lambda *args, **kwargs: 0,
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._collect_climate_failure_diagnostics",
        lambda *_args, **_kwargs: (),
    )

    rc = main(["climate-hazards", "--level", "admin"])

    assert rc == 1


def test_main_skips_post_run_readiness_when_execute_plan_fails(
    monkeypatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    resolve_calls = 0

    def _resolve_scope(*_args, **_kwargs):
        nonlocal resolve_calls
        resolve_calls += 1
        if resolve_calls > 1:
            raise AssertionError("post-run readiness should be skipped after a failed step")
        return _climate_scope(levels=["district", "block"], pending_by_level={"block": ["tas_annual_mean"]})

    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        _resolve_scope,
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.build_climate_hazards_plan",
        lambda *args, **kwargs: [PlannedCommand(label="noop", argv=["python", "-m", "noop"])],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.execute_plan",
        lambda *args, **kwargs: 2,
    )

    rc = main(["climate-hazards", "--level", "admin"])

    captured = capsys.readouterr().out
    assert rc == 2
    assert resolve_calls == 1
    assert "POST-RUN CLIMATE READINESS" not in captured


def test_main_returns_zero_when_climate_readiness_becomes_complete(monkeypatch) -> None:
    scopes = [
        _climate_scope(levels=["district", "block"], pending_by_level={"block": ["tas_annual_mean"]}),
        ClimateRuntimeScope(
            levels=("district", "block"),
            by_level={
                "district": ClimateLevelReadiness(
                    level="district",
                    selected_metrics=("tas_annual_mean",),
                    runnable_metrics=("tas_annual_mean",),
                    compute_pending_metrics=(),
                    masters_pending_metrics=(),
                    optimized_pending_metrics=(),
                    complete_metrics=("tas_annual_mean",),
                    unrunnable_metrics=(),
                    unrunnable_reasons_by_metric={},
                ),
                "block": ClimateLevelReadiness(
                    level="block",
                    selected_metrics=("tas_annual_mean",),
                    runnable_metrics=("tas_annual_mean",),
                    compute_pending_metrics=(),
                    masters_pending_metrics=(),
                    optimized_pending_metrics=(),
                    complete_metrics=("tas_annual_mean",),
                    unrunnable_metrics=(),
                    unrunnable_reasons_by_metric={},
                ),
            },
            global_issues=(),
        ),
    ]

    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: scopes.pop(0),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.build_climate_hazards_plan",
        lambda *args, **kwargs: [PlannedCommand(label="noop", argv=["python", "-m", "noop"])],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.execute_plan",
        lambda *args, **kwargs: 0,
    )

    rc = main(["climate-hazards", "--level", "admin"])

    assert rc == 0


def test_main_returns_zero_when_only_skipped_stage_pending_remains(
    monkeypatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    scopes = [
        _climate_scope(levels=["district"], pending_by_level={"district": ["tas_annual_mean"]}),
        ClimateRuntimeScope(
            levels=("district",),
            by_level={
                "district": ClimateLevelReadiness(
                    level="district",
                    selected_metrics=("tas_annual_mean",),
                    runnable_metrics=("tas_annual_mean",),
                    compute_pending_metrics=(),
                    masters_pending_metrics=("tas_annual_mean",),
                    optimized_pending_metrics=("tas_annual_mean",),
                    complete_metrics=(),
                    unrunnable_metrics=(),
                    unrunnable_reasons_by_metric={},
                )
            },
            global_issues=(),
        ),
    ]

    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: scopes.pop(0),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.build_climate_hazards_plan",
        lambda *args, **kwargs: [PlannedCommand(label="noop", argv=["python", "-m", "noop"])],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.execute_plan",
        lambda *args, **kwargs: 0,
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._collect_climate_failure_diagnostics",
        lambda *_args, **_kwargs: (),
    )

    rc = main(["climate-hazards", "--level", "district", "--skip-masters", "--skip-optimised"])

    captured = capsys.readouterr().out
    assert rc == 0
    assert "POST-RUN CLIMATE READINESS" in captured
    assert "informational district: masters_pending=1 (--skip-masters)" in captured
    assert "informational district: optimized_pending=1 (--skip-optimised)" in captured


def test_main_keeps_compute_pending_blocking_even_when_later_stages_are_skipped(monkeypatch) -> None:
    scopes = [
        _climate_scope(levels=["district"], pending_by_level={"district": ["tas_annual_mean"]}),
        ClimateRuntimeScope(
            levels=("district",),
            by_level={
                "district": ClimateLevelReadiness(
                    level="district",
                    selected_metrics=("tas_annual_mean",),
                    runnable_metrics=("tas_annual_mean",),
                    compute_pending_metrics=("tas_annual_mean",),
                    masters_pending_metrics=("tas_annual_mean",),
                    optimized_pending_metrics=("tas_annual_mean",),
                    complete_metrics=(),
                    unrunnable_metrics=(),
                    unrunnable_reasons_by_metric={},
                )
            },
            global_issues=(),
        ),
    ]

    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: scopes.pop(0),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.build_climate_hazards_plan",
        lambda *args, **kwargs: [PlannedCommand(label="noop", argv=["python", "-m", "noop"])],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.execute_plan",
        lambda *args, **kwargs: 0,
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._collect_climate_failure_diagnostics",
        lambda *_args, **_kwargs: (),
    )

    rc = main(["climate-hazards", "--level", "district", "--skip-masters", "--skip-optimised"])

    assert rc == 1


def test_main_prints_post_run_failure_diagnostics(
    monkeypatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    scopes = [
        _climate_scope(levels=["district"], pending_by_level={"district": ["tas_annual_mean"]}),
        ClimateRuntimeScope(
            levels=("district",),
            by_level={
                "district": ClimateLevelReadiness(
                    level="district",
                    selected_metrics=("tas_annual_mean",),
                    runnable_metrics=("tas_annual_mean",),
                    compute_pending_metrics=("tas_annual_mean",),
                    masters_pending_metrics=("tas_annual_mean",),
                    optimized_pending_metrics=("tas_annual_mean",),
                    complete_metrics=(),
                    unrunnable_metrics=(),
                    unrunnable_reasons_by_metric={},
                )
            },
            global_issues=(),
        ),
    ]

    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_args, **_kwargs: scopes.pop(0),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.build_climate_hazards_plan",
        lambda *args, **kwargs: [PlannedCommand(label="noop", argv=["python", "-m", "noop"])],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard.execute_plan",
        lambda *args, **kwargs: 0,
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._collect_climate_failure_diagnostics",
        lambda *_args, **_kwargs: (
            "district/tas_annual_mean/Telangana: compute marker invalid for ACCESS-CM2/historical: compute_marker_output_count_mismatch",
        ),
    )

    rc = main(["climate-hazards", "--level", "district"])

    captured = capsys.readouterr().out
    assert rc == 1
    assert "POST-RUN CLIMATE FAILURE DETAILS" in captured
    assert "compute_marker_output_count_mismatch" in captured




def test_climate_runtime_scope_passes_filter_scope_to_ensemble_marker_validation(monkeypatch) -> None:
    parser = build_cli()
    args = parser.parse_args([
        "climate-hazards",
        "--level",
        "district",
        "--metrics",
        "tas_annual_mean",
        "--models",
        "ACCESS-CM2",
        "--scenarios",
        "historical",
    ])

    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_admin_states",
        lambda _state: ("Telangana",),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_metrics_for_level",
        lambda _args, level: (["tas_annual_mean"], []),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._legacy_master_ready",
        lambda **_kwargs: True,
    )

    monkeypatch.setattr(
        "tools.optimized.build_processed_optimised.audit_processed_optimised_parity",
        lambda **_kwargs: {"issues": []},
    )

    class _Task:
        slug = "tas_annual_mean"

    class _Plan:
        tasks = [_Task()]
        skipped_reasons_by_metric = {}

    monkeypatch.setattr(
        "tools.pipeline.compute_indices_multiprocess.build_processing_task_plan",
        lambda **_kwargs: _Plan(),
    )
    monkeypatch.setattr(
        "tools.pipeline.compute_indices_multiprocess.task_completion_marker_valid",
        lambda _task: True,
    )

    calls: list[dict[str, object]] = []

    def _fake_ensemble_completion_marker_valid(**kwargs):
        calls.append(kwargs)
        return True

    monkeypatch.setattr(
        "tools.pipeline.compute_indices_multiprocess.ensemble_completion_marker_valid",
        _fake_ensemble_completion_marker_valid,
    )

    from tools.runs.prepare_dashboard import _resolve_climate_runtime_scope

    scope = _resolve_climate_runtime_scope(args, levels=["district"])

    readiness = scope.by_level["district"]
    assert readiness.compute_pending_metrics == ()
    assert readiness.complete_metrics == ("tas_annual_mean",)
    assert len(calls) == 1
    assert calls[0]["allowed_models"] == ["ACCESS-CM2"]
    assert calls[0]["allowed_scenarios"] == ["historical"]


def test_validate_bundle_with_pytest_uses_default_targets() -> None:
    parser = build_cli()
    args = parser.parse_args(["validate", "--overwrite", "--include-pytest"])
    plan = build_command_plan(args)
    assert plan[-1].label == "pytest-validation"
    for test_path in DEFAULT_VALIDATION_TESTS:
        assert test_path in plan[-1].argv


# --- CHG-0064: JRC state parameterization + same-run publish ------------------

def _jrc_standalone_args(**overrides) -> argparse.Namespace:
    base = dict(
        overwrite=False,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        state="Maharashtra",
        source_manifest=None,
        rp100_only=False,
        source_dir="/tmp/jrc",
        assume_units="m",
        districts_path=None,
        blocks_path=None,
        qa_dir=None,
        overlay_dir=None,
        dry_run=False,
        plan_only=False,
    )
    base.update(overrides)
    return argparse.Namespace(**base)


def test_jrc_state_is_forwarded_to_builder() -> None:
    args = _jrc_standalone_args(overlay_dir="/tmp/ov")
    scope = BundleRuntimeScope(
        selected_metrics=["jrc_flood_depth_rp10"],
        pending_metrics=["jrc_flood_depth_rp10"],
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, include_blocks_geojson=False, runtime_scope=scope)
    builder = next(s for s in plan if s.label == "jrc-flood-depth-admin-masters")
    argv = builder.argv
    assert "--state" in argv and argv[argv.index("--state") + 1] == "Maharashtra"
    assert "--overlay-dir" in argv and argv[argv.index("--overlay-dir") + 1] == "/tmp/ov"
    assert "--allow-unversioned-source" in argv


def test_jrc_strict_rp100_manifest_is_forwarded_to_builder() -> None:
    args = _jrc_standalone_args(
        source_manifest="/tmp/source_manifest.json",
        rp100_only=True,
        source_dir=None,
        assume_units=None,
    )
    scope = BundleRuntimeScope(
        selected_metrics=["jrc_flood_depth_rp100", "jrc_flood_extent_rp100", "jrc_flood_depth_index_rp100"],
        pending_metrics=[],
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, include_blocks_geojson=False, runtime_scope=scope)
    builder = next(s for s in plan if s.label == "jrc-flood-depth-admin-masters")
    argv = builder.argv
    assert "--source-manifest" in argv
    assert argv[argv.index("--source-manifest") + 1] == "/tmp/source_manifest.json"
    assert "--rp100-only" in argv
    assert "--source-dir" not in argv
    assert "--allow-unversioned-source" not in argv


def test_jrc_source_manifest_requires_rp100_only() -> None:
    args = _jrc_standalone_args(
        source_manifest="/tmp/source_manifest.json",
        rp100_only=False,
        source_dir=None,
        assume_units=None,
    )
    scope = BundleRuntimeScope(
        selected_metrics=["jrc_flood_depth_rp100"],
        pending_metrics=["jrc_flood_depth_rp100"],
        has_global_issues=False,
    )
    with pytest.raises(SystemExit, match="requires --rp100-only with --source-manifest"):
        build_jrc_flood_depth_plan(args, include_blocks_geojson=False, runtime_scope=scope)


def test_jrc_explicit_state_forces_builder_and_publishes_full_set_when_audit_clean() -> None:
    # Pre-build audit is clean (Telangana already published) -> pending empty ->
    # runtime_needed False. A non-default --state must still force the builder AND
    # publish the FULL JRC metric set in the same run (regression guard for the
    # "_select_metrics_for_execution would return []" trap).
    args = _jrc_standalone_args()
    selected = [
        "jrc_flood_depth_rp10",
        "jrc_flood_depth_rp50",
        "jrc_flood_depth_rp100",
        "jrc_flood_depth_rp500",
        "jrc_flood_extent_rp100",
    ]
    scope = BundleRuntimeScope(selected_metrics=selected, pending_metrics=[], has_global_issues=False)
    assert scope.runtime_needed is False
    plan = build_jrc_flood_depth_plan(args, include_blocks_geojson=False, runtime_scope=scope)
    labels = [s.label for s in plan]
    assert labels == [
        "jrc-flood-depth-admin-masters",
        "processed-optimised-build",
        "processed-optimised-audit",
    ]
    build_step = plan[labels.index("processed-optimised-build")]
    assert build_step.argv.count("--metric") == len(selected)
    for slug in selected:
        assert slug in build_step.argv
    # The optimised step must not force --overwrite here (overwrite=False).
    assert "--overwrite" not in build_step.argv


def test_jrc_skips_blocks_geojson_when_canonical_blocks_exist(tmp_path) -> None:
    # CHG-0065: a no-overwrite run with an existing canonical blocks file must NOT
    # schedule blocks-geojson (the JRC builder only reads it).
    blocks = tmp_path / "blocks_4326.geojson"
    blocks.write_text("{}", encoding="utf-8")
    args = _jrc_standalone_args(overwrite=False, blocks_path=str(blocks))
    scope = BundleRuntimeScope(
        selected_metrics=["jrc_flood_depth_rp10"],
        pending_metrics=["jrc_flood_depth_rp10"],
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, runtime_scope=scope)
    labels = [s.label for s in plan]
    assert "blocks-geojson" not in labels
    assert labels[0] == "jrc-flood-depth-admin-masters"


def test_jrc_builds_blocks_geojson_when_canonical_blocks_missing(tmp_path) -> None:
    # CHG-0065: if the canonical blocks file is absent, it must still be built first.
    missing = tmp_path / "does_not_exist" / "blocks_4326.geojson"
    args = _jrc_standalone_args(overwrite=False, blocks_path=str(missing))
    scope = BundleRuntimeScope(
        selected_metrics=["jrc_flood_depth_rp10"],
        pending_metrics=["jrc_flood_depth_rp10"],
        has_global_issues=False,
    )
    plan = build_jrc_flood_depth_plan(args, runtime_scope=scope)
    assert [s.label for s in plan][0] == "blocks-geojson"


def test_dashboard_package_maps_jrc_state_and_overlay_dir(monkeypatch) -> None:
    # Guards the synthetic-namespace dict-update: --jrc-state / --jrc-overlay-dir
    # must reach the builder without colliding with the package-level --state.
    parser = build_cli()
    args = parser.parse_args(
        [
            "dashboard-package",
            "--level",
            "admin",
            "--overwrite",
            "--include-jrc-flood-depth",
            "--jrc-source-dir",
            "/tmp/jrc",
            "--jrc-assume-units",
            "m",
            "--jrc-state",
            "Maharashtra",
            "--jrc-overlay-dir",
            "/tmp/ov",
        ]
    )
    scope_map = {
        "aqueduct": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "population-exposure": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "built-up-area": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "lulc": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "groundwater": BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
        "jrc-flood-depth": BundleRuntimeScope(
            selected_metrics=["jrc_flood_depth_rp10"],
            pending_metrics=["jrc_flood_depth_rp10"],
            has_global_issues=False,
        ),
    }
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_climate_runtime_scope",
        lambda *_a, **_k: _climate_scope(levels=["district"], pending_by_level={"district": []}),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_composite_runtime_scope",
        lambda **_k: BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_proposal_runtime_scope",
        lambda **_k: BundleRuntimeScope(selected_metrics=[], pending_metrics=[], has_global_issues=False),
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_runtime_scope",
        lambda bundle, *_a, **_k: scope_map[bundle],
    )
    monkeypatch.setattr(
        "tools.runs.prepare_dashboard._resolve_bundle_metrics",
        lambda bundle, _a: ["jrc_flood_depth_rp10"] if bundle == "dashboard-package" else [],
    )
    plan = build_dashboard_package_plan(args)  # must not raise (dict-update fix)
    builder = next(s for s in plan if s.label == "jrc-flood-depth-admin-masters")
    argv = builder.argv
    assert argv[argv.index("--state") + 1] == "Maharashtra"
    assert argv[argv.index("--overlay-dir") + 1] == "/tmp/ov"


def test_climate_metrics_exclude_water_and_composites() -> None:
    from india_resilience_tool.config.metrics_registry import get_metric_spec, is_climate_compute_metric
    from tools.runs.prepare_dashboard import _resolve_climate_metrics_for_level

    args = argparse.Namespace(level="district", metrics=None, scenarios=None)
    selected, _ = _resolve_climate_metrics_for_level(args, level="district")
    # No externally sourced water metrics and no composites leak into climate compute.
    assert not any(slug.startswith("water_scarcity") for slug in selected)
    assert not any(slug.startswith("composite_") for slug in selected)
    # Everything that remains satisfies the positive compute contract.
    assert all(is_climate_compute_metric(get_metric_spec(slug)) for slug in selected)


def test_water_availability_plan_builds_expected_district_only_steps() -> None:
    from tools.runs.prepare_dashboard import build_water_availability_plan

    args = argparse.Namespace(
        overwrite=True,
        plan_only=False,
        dry_run=False,
        audit_only=False,
        skip_optimised=False,
        skip_audit=False,
        verbose=False,
        state=["Telangana"],
        water_workbook=None,
    )
    scope = BundleRuntimeScope(
        selected_metrics=[
            "composite_water_risk",
            "water_scarcity_percapita",
            "water_scarcity_percapita_2050",
            "water_scarcity_deterioration_2050",
        ],
        pending_metrics=[
            "composite_water_risk",
            "water_scarcity_percapita",
            "water_scarcity_percapita_2050",
            "water_scarcity_deterioration_2050",
        ],
        has_global_issues=False,
    )
    plan = build_water_availability_plan(args, runtime_scope=scope)
    labels = [step.label for step in plan]
    assert labels == [
        "water-availability-district-masters",
        "composite-masters:district",
        "processed-optimised-build",
        "processed-optimised-state-values",
        "processed-optimised-audit",
    ]
    # The composite step is targeted to composite_water_risk only, district level.
    composite_step = plan[labels.index("composite-masters:district")]
    assert "--metric" in composite_step.argv
    assert "composite_water_risk" in composite_step.argv
    assert "--level" in composite_step.argv
    assert "district" in composite_step.argv
    assert "block" not in composite_step.argv
