"""
Smoke tests for config modules.

Author: Abu Bakar Siddiqui Thakur
Email: absthakur@resilience.org.in
"""

from __future__ import annotations


def test_config_variables_imports() -> None:
    """Test that the variables config module imports correctly."""
    from india_resilience_tool.config import variables

    assert variables is not None
    assert hasattr(variables, "VARIABLES")
    assert hasattr(variables, "INDEX_GROUP_LABELS")
    assert hasattr(variables, "get_pillars")
    assert hasattr(variables, "get_domains_for_pillar")


def test_config_variables_exports() -> None:
    """Test that VARIABLES contains expected structure."""
    from india_resilience_tool.config.variables import VARIABLES, INDEX_GROUP_LABELS

    assert isinstance(VARIABLES, dict)
    assert len(VARIABLES) > 0

    # Check at least one entry has expected keys
    first_key = next(iter(VARIABLES))
    first_entry = VARIABLES[first_key]
    assert "label" in first_entry
    assert "group" in first_entry
    assert "periods_metric_col" in first_entry


def test_config_constants_imports() -> None:
    """Test that the constants config module imports correctly."""
    from india_resilience_tool.config import constants

    assert constants is not None
    assert hasattr(constants, "SIMPLIFY_TOL_ADM2")
    assert hasattr(constants, "FIG_SIZE_PANEL")


def test_config_helper_functions() -> None:
    """Test helper functions in variables module."""
    from india_resilience_tool.config.variables import get_index_groups, get_indices_for_group

    groups = get_index_groups()
    assert isinstance(groups, list)
    assert "temperature" in groups

    temp_indices = get_indices_for_group("temperature")
    assert isinstance(temp_indices, list)
    assert len(temp_indices) > 0


def test_aqueduct_metrics_are_fully_removed_from_dashboard_variables() -> None:
    """Aqueduct was retired; no aq_* slug may remain in the variable registry."""
    from india_resilience_tool.config.variables import VARIABLES

    assert not [slug for slug in VARIABLES if str(slug).startswith("aq_")]


def test_population_metrics_are_exposed_as_static_admin_layers() -> None:
    """Population metrics should appear as fixed-snapshot exposure layers."""
    from india_resilience_tool.config.variables import VARIABLES

    for slug, label, units in [
        ("population_total", "Total Population", "people"),
        ("population_density", "Population Density", "people/km2"),
    ]:
        cfg = VARIABLES[slug]
        assert cfg["label"] == label
        assert cfg["source_type"] == "external"
        assert cfg["selection_mode"] == "static_snapshot"
        assert cfg["fixed_scenario"] == "snapshot"
        assert cfg["fixed_period"] == "2025"
        assert cfg["supported_scenarios"] == ["snapshot"]
        assert cfg["supported_levels"] == ["district", "block"]
        assert cfg["supported_spatial_families"] == ["admin"]
        assert cfg["supported_statistics"] == ["mean"]
        assert cfg["supports_baseline_comparison"] is False
        assert cfg["supports_scenario_comparison"] is False
        assert cfg["units"] == units
        assert "Population Exposure" in cfg["domains"]
        # CHG-0273: exposure domains are unhomed from UI pillars (kept in DOMAINS
        # for the pipeline), so the metric no longer resolves to any pillar.
        assert cfg["pillars"] == []


def test_retired_groundwater_metrics_stay_registered_but_off_the_dashboard() -> None:
    """CHG-0759: groundwater layers are retired from the dashboard.

    They stay in the registry and the Groundwater domain so the groundwater
    builder still resolves them, but are excluded from VARIABLES so neither the
    UI nor routine optimized builds offer or republish them.
    """
    from india_resilience_tool.config.metrics_registry import (
        DASHBOARD_EXCLUDED_METRICS,
        METRICS_BY_SLUG,
        get_metrics_for_domain,
    )
    from india_resilience_tool.config.variables import VARIABLES

    slugs = [
        "gw_stage_extraction_pct",
        "gw_future_availability_ham",
        "gw_extractable_resource_ham",
        "gw_total_extraction_ham",
    ]
    for slug in slugs:
        assert slug in METRICS_BY_SLUG
        assert slug in DASHBOARD_EXCLUDED_METRICS
        assert slug not in VARIABLES
    assert get_metrics_for_domain("Groundwater Status & Availability") == slugs


def test_jrc_metrics_are_exposed_as_static_admin_layers() -> None:
    """JRC metrics should appear as static admin layers without hard-coded state gating."""
    from india_resilience_tool.config.variables import VARIABLES

    from india_resilience_tool.config.metrics_registry import DASHBOARD_EXCLUDED_METRICS

    # CHG-0759: the severity index and the RP-10/50/500 depths are retired.
    for slug in (
        "jrc_flood_depth_index_rp100",
        "jrc_flood_depth_rp10",
        "jrc_flood_depth_rp50",
        "jrc_flood_depth_rp500",
    ):
        assert slug in DASHBOARD_EXCLUDED_METRICS
        assert slug not in VARIABLES

    for slug, label in [
        ("jrc_flood_extent_rp100", "RP-100 Flood Extent"),
        ("jrc_flood_depth_rp100", "RP-100 Flood Depth"),
    ]:
        cfg = VARIABLES[slug]
        assert cfg["label"] == label
        assert cfg["source_type"] == "external"
        assert cfg["selection_mode"] == "static_snapshot"
        assert cfg["fixed_scenario"] == "snapshot"
        assert cfg["fixed_period"] == "Current"
        assert cfg["supported_scenarios"] == ["snapshot"]
        assert cfg["supported_levels"] == ["district", "block"]
        assert cfg["supported_spatial_families"] == ["admin"]
        assert cfg["supported_statistics"] == ["mean"]
        assert cfg["supports_yearly_trend"] is False
        assert cfg["supports_baseline_comparison"] is False
        assert cfg["supports_scenario_comparison"] is False
        assert cfg["supported_admin_states"] == []
        if slug == "jrc_flood_extent_rp100":
            assert cfg["units"] == "fraction"
            assert cfg["display_units"] == "%"
            assert cfg["display_scale"] == 100.0
        else:
            assert cfg["units"] == "m"
        assert "Riverine Flood" in cfg["domains"]
        # CHG-0273: Riverine Flood was re-homed from Bio-physical into Climate Hazards.
        assert "Climate Hazards" in cfg["pillars"]


def test_r95p_interannual_variability_is_exposed_as_dashboard_derived_metric() -> None:
    from india_resilience_tool.config.variables import VARIABLES

    cfg = VARIABLES["r95p_interannual_variability"]
    assert cfg["label"] == "Very Wet Day Precipitation Interannual Variability (R95p CV)"
    assert cfg["source_type"] == "derived"
    assert cfg["selection_mode"] == "scenario_period"
    assert cfg["supported_levels"] == ["district", "block"]
    assert cfg["supported_spatial_families"] == ["admin"]
    assert cfg["supported_statistics"] == ["mean", "median"]  # per-model ensemble (CHG-1041)
    assert cfg["supports_yearly_trend"] is False
    assert cfg["supports_baseline_comparison"] is False
    assert cfg["supports_scenario_comparison"] is False
    assert cfg["supported_scenarios"] == ["ssp245", "ssp585"]
    assert cfg["units"] == "ratio"
    assert cfg["display_units"] == "ratio"
    assert cfg["display_scale"] == 1.0
    assert cfg["admin_rebuild_command"] == "python -m tools.pipeline.build_r95p_interannual_variability"
    assert "Asset Risk (Hydropower Plants)" in cfg["domains"]


def test_current_period_display_label_is_stable() -> None:
    from india_resilience_tool.viz.charts import period_display_label

    assert period_display_label("Current") == "Current"
