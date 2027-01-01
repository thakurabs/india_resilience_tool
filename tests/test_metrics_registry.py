"""
Unit tests for the shared metrics registry.

Author: Abu Bakar Siddiqui Thakur
Email: absthakur@resilience.org.in
"""

from __future__ import annotations

from india_resilience_tool.config.metrics_registry import (
    METRICS_BY_SLUG,
    PIPELINE_METRICS,
    PIPELINE_METRICS_RAW,
    build_registry_from_pipeline,
    find_duplicate_slugs,
    get_default_domain,
    get_default_pillar,
    get_bundles,
    get_domain_description,
    get_domains_for_metric,
    get_domains_for_pillar,
    get_metrics_for_domain,
    get_metrics_for_bundle,
    get_pillar_for_domain,
    get_pillars,
    get_pipeline_bundles,
    validate_registry_against_pipeline,
)
from india_resilience_tool.compute.extreme_rainfall_gridfirst import (
    EXTREME_RAINFALL_GRIDFIRST_SLUGS,
    R95P_BASELINE_YEARS,
    R95P_QUANTILE_METHOD,
    R95P_STRICT_EXCEEDANCE,
    is_extreme_rainfall_gridfirst,
)
from india_resilience_tool.compute.heat_risk_gridfirst import HEAT_RISK_GRIDFIRST_SLUGS, is_heat_risk_gridfirst
from india_resilience_tool.compute.heat_stress_gridfirst import HEAT_STRESS_GRIDFIRST_SLUGS


def test_pipeline_metrics_present() -> None:
    assert isinstance(PIPELINE_METRICS_RAW, list)
    assert len(PIPELINE_METRICS_RAW) > 0
    assert len(PIPELINE_METRICS) == len(PIPELINE_METRICS_RAW)


def test_default_periods_metric_col_matches_value_col() -> None:
    for spec in PIPELINE_METRICS:
        if spec.value_col:
            assert spec.periods_metric_col == spec.value_col


def test_duplicate_detection_is_stable() -> None:
    # Do not rely on real registry contents having duplicates; validate the helper
    # against a small synthetic list.
    pipeline = [
        {"slug": "a", "value_col": "a_val"},
        {"slug": "b", "value_col": "b_val"},
        {"slug": "a", "value_col": "a_val"},
        {"slug": ""},  # ignored
        {},  # ignored
    ]
    dupes = find_duplicate_slugs(pipeline)
    assert dupes == ["a"]


def test_validate_registry_against_pipeline_reports_duplicates_but_no_mismatch() -> None:
    pipeline = [
        {"slug": "x", "name": "X", "var": "tas", "value_col": "x_val"},
        {"slug": "y", "name": "Y", "var": "tas", "value_col": "y_val"},
        {"slug": "x", "name": "X duplicate", "var": "tas", "value_col": "x_val"},
    ]
    reg = build_registry_from_pipeline(pipeline)
    issues = validate_registry_against_pipeline(reg, pipeline)
    assert any("Duplicate pipeline metric slugs detected" in s for s in issues)
    assert not any("periods_metric_col" in s and "value_col" in s for s in issues)


def test_validate_registry_against_pipeline_flags_invalid_class_display_contracts() -> None:
    pipeline = [
        {
            "slug": "bad_codes",
            "name": "Bad codes",
            "var": "tas",
            "value_col": "bad_codes",
            "class_labels": {1: "Low", 3: "High"},
            "class_display_mode": "label_with_score",
            "supports_baseline_comparison": False,
        },
        {
            "slug": "bad_baseline",
            "name": "Bad baseline",
            "var": "tas",
            "value_col": "bad_baseline",
            "class_labels": {0: "No change", 1: "Worse"},
            "class_display_mode": "label_only",
            "supports_baseline_comparison": True,
        },
    ]
    reg = build_registry_from_pipeline(pipeline)

    issues = validate_registry_against_pipeline(reg, pipeline)

    assert any("bad_codes" in issue and "contiguous integer codes" in issue for issue in issues)
    assert any("bad_baseline" in issue and "supports_baseline_comparison=False" in issue for issue in issues)


def test_real_class_display_metrics_have_valid_codes_and_no_baseline_mode() -> None:
    issues = validate_registry_against_pipeline(METRICS_BY_SLUG, PIPELINE_METRICS_RAW)

    class_contract_issues = [
        issue
        for issue in issues
        if issue.startswith("Class-display metric")
    ]
    assert class_contract_issues == []


def test_tropical_nights_gt25_metric_is_registered_for_heat_risk() -> None:
    assert "tasmin_tropical_nights_gt25" in METRICS_BY_SLUG

    metric = METRICS_BY_SLUG["tasmin_tropical_nights_gt25"]
    assert metric.value_col == "tropical_nights_gt_25C"
    assert metric.params["thresh_k"] == 25.0 + 273.15

    heat_risk_metrics = set(get_metrics_for_bundle("Heat Risk", spatial_family="admin", level="district"))
    assert "tasmin_tropical_nights_gt25" in heat_risk_metrics
    assert "tasmin_tropical_nights_gt20" not in heat_risk_metrics


def test_heat_risk_warm_percentile_metrics_use_linear_quantile_and_strict_exceedance() -> None:
    audited = {
        "tx90p_hot_days_pct",
        "tn90p_warm_nights_pct",
        "wsdi_warm_spell_days",
        "hwfi_tmean_90p",
        "hwfi_events_tmean_90p",
        "hwa_heatwave_amplitude",
    }

    assert audited < HEAT_RISK_GRIDFIRST_SLUGS
    for slug in audited:
        spec = METRICS_BY_SLUG[slug]
        assert spec.params["quantile_method"] == "linear"
        assert spec.params["exceed_ge"] is False


def test_heat_stress_metrics_and_bundle_membership_are_registered() -> None:
    assert "twb_summer_mean" in METRICS_BY_SLUG
    assert "tasmin_tropical_nights_gt28" in METRICS_BY_SLUG
    assert "twb_days_ge_28" in METRICS_BY_SLUG

    summer = METRICS_BY_SLUG["twb_summer_mean"]
    tropical_nights = METRICS_BY_SLUG["tasmin_tropical_nights_gt28"]
    threshold = METRICS_BY_SLUG["twb_days_ge_28"]

    assert summer.compute == "wet_bulb_seasonal_mean_stull"
    assert summer.params["months"] == [3, 4, 5]
    assert tropical_nights.params["thresh_k"] == 28.0 + 273.15
    assert threshold.compute == "wet_bulb_days_ge_threshold_stull"
    assert threshold.params["thresh_c"] == 28.0

    heat_stress_metrics = get_metrics_for_bundle("Heat Stress", spatial_family="admin", level="district")
    assert heat_stress_metrics == [
        "twb_annual_mean",
        "twb_summer_mean",
        "twb_annual_max",
        "twb_days_ge_28",
        "twb_days_ge_30",
        "tasmin_tropical_nights_gt28",
        "tn90p_warm_nights_pct",
        "wsdi_warm_spell_days",
        "wbgt_shade_stull_annual_mean",
        "wbgt_shade_stull_days_ge_28",
        "wbgt_shade_stull_days_ge_30",
        "wbgt_shade_stull_days_ge_32",
        "wbgt_outdoor_route_b_annual_mean",
        "wbgt_outdoor_route_b_annual_max",
        "wbgt_outdoor_route_b_days_ge_28",
        "wbgt_outdoor_route_b_days_ge_30",
        "wbgt_outdoor_route_b_days_ge_32",
    ]
    assert "wbd_le_6" not in heat_stress_metrics


def test_heat_stress_gridfirst_slugs_do_not_overlap_heat_risk_gridfirst_slugs() -> None:
    assert HEAT_STRESS_GRIDFIRST_SLUGS & HEAT_RISK_GRIDFIRST_SLUGS == set()


def test_wbgt_and_swbgt_metrics_registered_with_distinct_dashboard_visibility() -> None:
    expected = {
        "wbgt_shade_stull_annual_mean": ("Shaded WBGT (Annual Mean)", None, "wbgt_shade_stull_annual_mean_C"),
        "wbgt_shade_stull_days_ge_28": ("Shaded WBGT Days (≥ 28°C)", None, "wbgt_shade_stull_days_ge_28_days"),
        "wbgt_shade_stull_days_ge_30": ("Shaded WBGT Days (≥ 30°C)", None, "wbgt_shade_stull_days_ge_30_days"),
        "wbgt_shade_stull_days_ge_32": ("Shaded WBGT Days (≥ 32°C)", None, "wbgt_shade_stull_days_ge_32_days"),
        "swbgt_empirical_annual_mean": (
            "Empirical sWBGT (Annual Mean)",
            "swbgt_empirical_annual_mean",
            "swbgt_empirical_annual_mean_C",
        ),
        "swbgt_empirical_days_ge_28": (
            "Empirical sWBGT Days (≥ 28°C)",
            "swbgt_empirical_days_ge_threshold",
            "swbgt_empirical_days_ge_28_days",
        ),
        "swbgt_empirical_days_ge_30": (
            "Empirical sWBGT Days (≥ 30°C)",
            "swbgt_empirical_days_ge_threshold",
            "swbgt_empirical_days_ge_30_days",
        ),
        "swbgt_empirical_days_ge_32": (
            "Empirical sWBGT Days (≥ 32°C)",
            "swbgt_empirical_days_ge_threshold",
            "swbgt_empirical_days_ge_32_days",
        ),
    }

    heat_stress_metrics = set(get_metrics_for_bundle("Heat Stress", spatial_family="admin", level="district"))

    for slug, (label, compute, value_col) in expected.items():
        assert slug in METRICS_BY_SLUG
        assert (slug in heat_stress_metrics) == slug.startswith("wbgt_shade_")

        spec = METRICS_BY_SLUG[slug]
        assert spec.label == label
        assert spec.var == "tas"
        assert spec.compute == compute
        assert spec.value_col == value_col
        assert spec.description is not None
        assert "tas" in spec.description
        if slug.startswith("wbgt_shade"):
            # CarbonPlan-aligned shade (CHG-0701): built offline from the Route B QDM
            # cache, so external, never recomputed by the pipeline, and fed by huss.
            assert spec.source_type == "external"
            assert list(spec.vars or []) == ["tas", "tasmax", "huss"]
            assert "huss" in spec.description and "hurs" not in spec.description
            assert "carbonplan" in spec.description.lower()
            assert "quantile delta mapping" in spec.description.lower()
            assert "direct solar radiation" in spec.description.lower()
            assert spec.retained_master_statistics == ("n_models",)
            assert spec.admin_rebuild_command and "publish_carbonplan_shade" in spec.admin_rebuild_command
        else:
            assert list(spec.vars or []) == ["tas", "hurs"]
            assert "hurs" in spec.description
            assert "outdoor heat-stress screening indicator" in spec.description.lower()
            assert "wbgt-style estimate" in spec.description.lower()
            assert "vapour pressure" in spec.description
            assert "solar radiation" in spec.description.lower()
            assert "wind speed" in spec.description.lower()
            assert "black-globe temperature" in spec.description.lower()


def test_cold_risk_metrics_and_bundle_membership_are_registered() -> None:
    assert "tasmin_winter_min" in METRICS_BY_SLUG
    assert "tnle10_cold_nights" in METRICS_BY_SLUG
    assert "tnle5_severe_cold_nights" in METRICS_BY_SLUG
    assert "txle15_cold_days" in METRICS_BY_SLUG
    assert "tnle10_consecutive_cold_nights" in METRICS_BY_SLUG

    winter_min = METRICS_BY_SLUG["tasmin_winter_min"]
    cold_nights = METRICS_BY_SLUG["tnle10_cold_nights"]
    severe_nights = METRICS_BY_SLUG["tnle5_severe_cold_nights"]
    cold_days = METRICS_BY_SLUG["txle15_cold_days"]
    consecutive = METRICS_BY_SLUG["tnle10_consecutive_cold_nights"]

    assert winter_min.compute == "seasonal_min"
    assert winter_min.params["months"] == [12, 1, 2]
    assert cold_nights.compute == "count_days_le_threshold"
    assert cold_nights.params["thresh_k"] == 10.0 + 273.15
    assert severe_nights.params["thresh_k"] == 5.0 + 273.15
    assert cold_days.compute == "count_days_le_threshold"
    assert cold_days.params["thresh_k"] == 15.0 + 273.15
    assert consecutive.compute == "longest_consecutive_run_le_threshold"
    assert consecutive.params["min_len"] == 1

    cold_risk_metrics = get_metrics_for_bundle("Cold Risk", spatial_family="admin", level="district")
    assert cold_risk_metrics == [
        "tas_winter_mean",
        "tasmin_winter_mean",
        "tnn_annual_min",
        "tasmin_winter_min",
        "tnle10_cold_nights",
        "tnle5_severe_cold_nights",
        "txle15_cold_days",
        "tx10p_cool_days_pct",
        "tn10p_cool_nights_pct",
        "csdi_cold_spell_days",
        "tnle10_consecutive_cold_nights",
    ]
    assert "fd_frost_days" not in cold_risk_metrics
    assert "tnlt2_cold_nights" not in cold_risk_metrics


def test_drought_risk_metrics_and_bundle_membership_are_registered() -> None:
    from india_resilience_tool.compute.drought_risk_gridfirst import (
        ARIDITY_GRIDFIRST_SLUGS,
        DROUGHT_GRIDFIRST_SLUGS,
        is_aridity_gridfirst,
        is_drought_gridfirst,
    )

    assert "spi3_count_events_lt_minus1" in METRICS_BY_SLUG
    assert "spi6_count_events_lt_minus1" in METRICS_BY_SLUG
    assert "spi12_count_events_lt_minus1" in METRICS_BY_SLUG

    spi3 = METRICS_BY_SLUG["spi3_count_events_lt_minus1"]
    spi6 = METRICS_BY_SLUG["spi6_count_events_lt_minus1"]
    spi12 = METRICS_BY_SLUG["spi12_count_events_lt_minus1"]

    assert spi3.compute == "standardised_precipitation_index"
    assert spi3.params["scale_months"] == 3
    assert spi3.params["annual_aggregation"] == "count_events_lt"
    assert spi3.params["threshold"] == -1.0
    assert spi6.params["scale_months"] == 6
    assert spi12.params["scale_months"] == 12

    drought_metrics = get_metrics_for_bundle("Drought Risk", spatial_family="admin", level="district")
    # CDD carries the published headline; the SPI metrics are the anomaly lens.
    # The aridity index is the absolute water-balance statement CDD cannot make.
    assert drought_metrics == [
        "pr_consecutive_dry_days_lt1mm",
        "pr_jjas_consecutive_dry_days_lt1mm",  # CHG-1345
        "pr_jjas_total",
        "pr_annual_total",
        "aridity_index_p_over_pet",
        "spi3_count_events_lt_minus1",
        "spi6_count_events_lt_minus1",
        "spi12_count_events_lt_minus1",
        "spi3_max_spell_lt_minus1",
        "spi6_max_spell_lt_minus1",
        "spi12_max_spell_lt_minus1",
    ]
    spi_metrics = [slug for slug in drought_metrics if slug.startswith("spi")]
    assert len(spi_metrics) == 6
    for slug in spi_metrics:
        params = METRICS_BY_SLUG[slug].params
        assert int(params["min_event_months"]) > 0
    for slug in ("spi3_max_spell_lt_minus1", "spi6_max_spell_lt_minus1", "spi12_max_spell_lt_minus1"):
        assert METRICS_BY_SLUG[slug].params["period_rollup"] == "period_max"
    assert set(spi_metrics) == set(DROUGHT_GRIDFIRST_SLUGS)
    # CDD reaches the bundle through the extreme-rainfall grid-first path, not
    # the drought one, so it must not have been added to DROUGHT_GRIDFIRST_SLUGS.
    assert "pr_consecutive_dry_days_lt1mm" not in DROUGHT_GRIDFIRST_SLUGS
    assert is_drought_gridfirst("spi3_count_events_lt_minus1", "district") is True
    assert is_drought_gridfirst("spi3_count_events_lt_minus1", "basin") is False

    # The aridity index is grid-first dispatched but is not an SPI metric: it needs
    # no standardisation baseline, so it must stay out of DROUGHT_GRIDFIRST_SLUGS
    # or the pipeline would resolve a baseline role it never reads.
    aridity = METRICS_BY_SLUG["aridity_index_p_over_pet"]
    assert aridity.vars == ("pr", "tasmax", "tasmin")
    assert aridity.rank_higher_is_worse is False
    assert "aridity_index_p_over_pet" not in DROUGHT_GRIDFIRST_SLUGS
    assert ARIDITY_GRIDFIRST_SLUGS == frozenset({"aridity_index_p_over_pet"})
    assert is_drought_gridfirst("aridity_index_p_over_pet", "district") is True
    assert is_aridity_gridfirst("aridity_index_p_over_pet", "block") is True
    assert is_aridity_gridfirst("spi3_count_events_lt_minus1", "district") is False


def test_flood_bundle_membership_remains_the_current_six_metric_set() -> None:
    flood_metrics = get_metrics_for_bundle(
        "Extreme Rainfall | Flash Flood Risk",
        spatial_family="admin",
        level="district",
    )
    assert flood_metrics == [
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        "r20mm_very_heavy_precip_days",
        "r95p_very_wet_precip",
        "r95ptot_contribution_pct",
        "cwd_consecutive_wet_days",
    ]
    assert set(flood_metrics[1:]).issubset(EXTREME_RAINFALL_GRIDFIRST_SLUGS)


def test_extreme_rainfall_v2_keeps_registry_and_admin_semantics_explicit() -> None:
    r20 = METRICS_BY_SLUG["r20mm_very_heavy_precip_days"]
    r95p = METRICS_BY_SLUG["r95p_very_wet_precip"]
    r95ptot = METRICS_BY_SLUG["r95ptot_contribution_pct"]

    assert r20.params["thresh_mm"] == 20.0
    assert r20.params["exceed_ge"] is True
    assert r95p.params["baseline_years"] == (1981, 2010)
    assert r95p.params["quantile_method"] == "nearest"
    assert r95p.params["exceed_ge"] is True
    assert r95ptot.params["baseline_years"] == (1981, 2010)
    assert r95ptot.params["quantile_method"] == "nearest"
    assert r95ptot.params["exceed_ge"] is True
    assert R95P_BASELINE_YEARS == (1990, 2010)
    assert R95P_QUANTILE_METHOD == "linear"
    assert R95P_STRICT_EXCEEDANCE is True


def test_proposal_pipeline_metrics_are_registered_without_changing_dashboard_domains() -> None:
    assert "r99p_extreme_wet_precip" in METRICS_BY_SLUG

    r99p = METRICS_BY_SLUG["r99p_extreme_wet_precip"]

    assert r99p.compute == "percentile_precipitation_total"
    assert r99p.params["percentile"] == 99
    assert r99p.params["quantile_method"] == "nearest"
    assert r99p.params["exceed_ge"] is True
    assert "r99p_extreme_wet_precip" in EXTREME_RAINFALL_GRIDFIRST_SLUGS
    assert is_extreme_rainfall_gridfirst("r99p_extreme_wet_precip", "district") is True
    assert is_extreme_rainfall_gridfirst("r99p_extreme_wet_precip", "basin") is False

    flood_metrics = get_metrics_for_bundle(
        "Extreme Rainfall | Flash Flood Risk",
        spatial_family="admin",
        level="district",
    )
    assert "r99p_extreme_wet_precip" not in flood_metrics


def test_heat_risk_admin_only_gridfirst_metrics_keep_hydro_legacy_dispatch() -> None:
    assert is_heat_risk_gridfirst("txx_annual_max", "basin") is True
    assert is_heat_risk_gridfirst("tas_annual_mean", "district") is True
    assert is_heat_risk_gridfirst("tas_annual_mean", "basin") is False
    assert is_heat_risk_gridfirst("tas_summer_mean", "sub_basin") is False


def test_spi3_count_months_metric_has_explicit_gridfirst_period_and_coverage_params() -> None:
    spec = METRICS_BY_SLUG["spi3_count_months_lt_minus1"]

    assert spec.params["annual_aggregation"] == "count_months_lt"
    assert spec.params["min_months_per_year"] == 9
    assert spec.params["period_rollup"] == "period_mean"
    assert spec.params["min_years_per_period_fraction"] == 0.75
    assert spec.params["min_baseline_years_per_calendar_month_fraction"] == 0.83
    assert spec.params["min_polygon_cell_weight_fraction"] == 0.50


def test_agricultural_risk_bundle_membership_uses_final_seven_metric_mix_and_legacy_alias() -> None:
    agriculture_metrics = get_metrics_for_bundle(
        "Agricultural Risk",
        spatial_family="admin",
        level="district",
    )
    assert agriculture_metrics == [
        "txx_annual_max",
        "txge35_extreme_heat_days",
        "wsdi_warm_spell_days",
        "spi3_count_events_lt_minus1",
        "spi3_max_spell_lt_minus1",
        "pr_max_5day_precip",
        "tnle10_cold_nights",
    ]
    assert get_metrics_for_bundle(
        "Agriculture & Growing Conditions",
        spatial_family="admin",
        level="district",
    ) == agriculture_metrics


def test_composites_are_no_longer_registered() -> None:
    """Composites are retired (CHG-0779): no registry entry, domain slot or variable."""
    from india_resilience_tool.config.metrics_registry import DOMAINS
    from india_resilience_tool.config.variables import VARIABLES

    assert not [slug for slug in METRICS_BY_SLUG if slug.startswith("composite_")]
    assert not [slug for slug in VARIABLES if slug.startswith("composite_")]
    assert not [slug for slugs in DOMAINS.values() for slug in slugs if slug.startswith("composite_")]


def test_dashboard_only_metrics_do_not_leak_into_pipeline_bundles() -> None:
    pipeline_bundles = get_pipeline_bundles()
    dashboard_only = {
        "jrc_flood_depth_index_rp100",
        "jrc_flood_extent_rp100",
        "jrc_flood_depth_rp10",
        "jrc_flood_depth_rp50",
        "jrc_flood_depth_rp100",
        "jrc_flood_depth_rp500",
    }
    assert dashboard_only.isdisjoint({slug for slugs in pipeline_bundles.values() for slug in slugs})
    for slug in dashboard_only:
        assert slug in METRICS_BY_SLUG


def test_sector_wise_domains_expand_to_source_metrics_in_exact_order() -> None:
    assert get_metrics_for_domain(
        "Infrastructure Risk",
        spatial_family="admin",
        level="district",
    ) == [
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        "txx_annual_max",
    ]
    assert get_metrics_for_domain(
        "Infrastructure Risk",
        spatial_family="admin",
        level="block",
    ) == [
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        "txx_annual_max",
    ]
    assert get_metrics_for_domain(
        "Health Risk",
        spatial_family="admin",
        level="district",
    ) == [
        "txx_annual_max",
        "wsdi_warm_spell_days",
        "tnx_annual_max",
        "pr_max_1day_precip",
        "cwd_consecutive_wet_days",
    ]


def test_sector_wise_domains_remain_hidden_in_unsupported_contexts() -> None:
    assert get_metrics_for_domain(
        "Health Risk",
        spatial_family="admin",
        level="basin",
    ) == []
    assert get_metrics_for_domain(
        "Health Risk",
        spatial_family="hydro",
        level="basin",
    ) == []


def test_sector_wise_reverse_membership_is_context_aware() -> None:
    district_domains = get_domains_for_metric(
        "pr_max_1day_precip",
        spatial_family="admin",
        level="district",
    )
    assert "Extreme Rainfall | Flash Flood Risk" in district_domains
    assert "Health Risk" in district_domains
    assert "Industrial Risk" in district_domains
    assert "Infrastructure Risk" in district_domains
    assert "Life & Livelihood Loss Risk" in district_domains
    assert "Agricultural Risk" in get_domains_for_metric(
        "pr_max_5day_precip",
        spatial_family="admin",
        level="district",
    )

    block_domains = get_domains_for_metric(
        "pr_max_1day_precip",
        spatial_family="admin",
        level="block",
    )
    assert "Life & Livelihood Loss Risk" in block_domains

    hydro_domains = get_domains_for_metric(
        "pr_max_1day_precip",
        spatial_family="hydro",
        level="basin",
    )
    assert "Health Risk" not in hydro_domains
    assert "Infrastructure Risk" not in hydro_domains


def test_hydropower_sector_bundle_includes_helper_metric() -> None:
    assert get_metrics_for_domain(
        "Asset Risk (Hydropower Plants)",
        spatial_family="admin",
        level="district",
    ) == [
        "pr_max_5day_precip",
        "pr_consecutive_dry_days_lt1mm",
        "r95p_interannual_variability",
    ]


def test_get_pipeline_bundles_remains_static_for_sector_wise_domains() -> None:
    pipeline_bundles = get_pipeline_bundles()
    assert "Health Risk" not in pipeline_bundles
    assert "Infrastructure Risk" not in pipeline_bundles
    assert "Life & Livelihood Loss Risk" not in pipeline_bundles


def test_taxonomy_exposes_single_climate_hazards_pillar() -> None:
    # CHG-0273: the taxonomy was collapsed to a single Climate Hazards pillar.
    # Bio-physical Hazards and Exposure are no longer pillars; their exposure
    # domains stay in DOMAINS (pipeline contract) but are unhomed from UI nav.
    pillars = get_pillars(spatial_family="admin", level="district")
    assert pillars == ["Climate Hazards"]
    assert "Bio-physical Hazards" not in pillars
    assert "Exposure" not in pillars
    assert get_default_pillar(spatial_family="admin", level="district") == "Climate Hazards"


def test_riverine_flood_is_homed_under_climate_hazards() -> None:
    # CHG-0273: Riverine Flood (the JRC flood-depth domain) was moved from
    # Bio-physical into Climate Hazards to preserve the flood-depth feature.
    assert get_pillar_for_domain("Riverine Flood") == "Climate Hazards"
    assert "Riverine Flood" in get_domains_for_pillar(
        "Climate Hazards", spatial_family="admin", level="district"
    )


def test_sea_level_rise_metric_contract() -> None:
    # CHG-0749/0750: externally processed AR6 relative sea-level change. Values are
    # already changes vs 1995-2014 and there is no historical slice, so baseline
    # comparison must stay off and only the two SSPs may be offered.
    spec = METRICS_BY_SLUG["relative_sea_level_change_mm"]
    assert spec.units == "mm"
    assert spec.source_type == "external"
    assert spec.supports_baseline_comparison is False
    assert spec.supports_yearly_trend is False
    assert tuple(spec.supported_scenarios) == ("ssp245", "ssp585")
    assert tuple(spec.supported_statistics) == ("mean", "median")
    assert get_metrics_for_domain("Sea Level Rise", spatial_family="admin", level="block") == [
        "relative_sea_level_change_mm"
    ]
    assert get_pillar_for_domain("Sea Level Rise") == "Climate Hazards"


def test_default_domain_remains_heat_risk_for_climate_hazards() -> None:
    assert get_default_domain(
        pillar="Climate Hazards",
        spatial_family="admin",
        level="district",
    ) == "Heat Risk"


def test_exposure_domains_are_unhomed_but_still_resolve_metrics() -> None:
    # CHG-0273 (option b): the exposure domains are hidden from UI pillar
    # navigation (unhomed) but remain in DOMAINS so the data-prep pipelines keep
    # resolving them by domain name. Preserve that domain->metric contract here.
    assert "Exposure" not in get_pillars(spatial_family="admin", level="district")
    for domain in (
        "Population Exposure",
        "Rural Facilities Exposure",
        "Built-up Area Exposure",
        "Agricultural LULC Exposure",
    ):
        assert get_pillar_for_domain(domain) == ""
        assert get_metrics_for_domain(domain), domain

    admin_metrics = set(get_metrics_for_bundle("Population Exposure", spatial_family="admin", level="block"))
    assert admin_metrics == {"population_total", "population_density"}
    rural_metrics = set(get_metrics_for_bundle("Rural Facilities Exposure", spatial_family="admin", level="block"))
    assert "rural_facilities_total_count" in rural_metrics
    assert "rural_facilities_total_count_per_100k" in rural_metrics
    built_metrics = set(get_metrics_for_bundle("Built-up Area Exposure", spatial_family="admin", level="block"))
    assert built_metrics == {"built_up_area_km2", "built_up_area_share_pct"}
    assert METRICS_BY_SLUG["built_up_area_km2"].fixed_scenario == "snapshot"
    assert METRICS_BY_SLUG["built_up_area_share_pct"].fixed_period == "Current"


def test_groundwater_domain_is_admin_district_only() -> None:
    # CHG-0273: Groundwater is now unhomed (kept in DOMAINS for the pipeline);
    # its district-only metric-resolution contract is preserved.
    assert get_pillar_for_domain("Groundwater Status & Availability") == ""
    admin_metrics = set(
        get_metrics_for_bundle("Groundwater Status & Availability", spatial_family="admin", level="district")
    )
    assert admin_metrics == {
        "gw_stage_extraction_pct",
        "gw_future_availability_ham",
        "gw_extractable_resource_ham",
        "gw_total_extraction_ham",
    }

    # Groundwater is district-only: it resolves no metrics at block level.
    assert get_metrics_for_bundle(
        "Groundwater Status & Availability", spatial_family="admin", level="block"
    ) == []


def test_jrc_flood_depth_domain_is_admin_only_and_telangana_restricted() -> None:
    district_metrics = get_metrics_for_bundle(
        "Riverine Flood",
        spatial_family="admin",
        level="district",
    )
    block_metrics = get_metrics_for_bundle(
        "Riverine Flood",
        spatial_family="admin",
        level="block",
    )
    # CHG-0759: the severity index was retired; only RP-100 extent and depth remain.
    assert district_metrics == [
        "jrc_flood_extent_rp100",
        "jrc_flood_depth_rp100",
    ]
    assert block_metrics == district_metrics
    assert get_metrics_for_bundle(
        "Riverine Flood",
        spatial_family="hydro",
        level="basin",
    ) == []
    extent_spec = METRICS_BY_SLUG["jrc_flood_extent_rp100"]
    assert extent_spec.units == "fraction"
    assert extent_spec.display_units == "%"
    assert extent_spec.display_scale == 100.0


def test_aqueduct_metrics_and_domain_are_fully_retired() -> None:
    """Aqueduct was dropped; no aq_* slug or 'Aqueduct' domain may survive.

    Regression guard for CHG-0072/0073: removal must be complete across slugs,
    bundles, domain order/descriptions, and legacy aliases so the dashboard never
    surfaces a dangling Aqueduct selector or maps to a missing domain.
    """
    from india_resilience_tool.config import metrics_registry as mr

    # No Aqueduct metric slugs remain.
    assert not [slug for slug in METRICS_BY_SLUG if slug.startswith("aq_")]

    # No Aqueduct domain remains anywhere it is enumerated.
    assert "Aqueduct Water Risk" not in get_bundles()
    assert "Aqueduct Water Risk" not in mr.DOMAIN_ORDER
    assert "Aqueduct Water Risk" not in mr.DOMAIN_DESCRIPTIONS
    assert "Aqueduct Water Risk" not in mr.DOMAIN_TO_PILLAR
    assert "Aqueduct Water Risk" not in mr.LEGACY_DOMAIN_ALIASES.values()

    # The orphaned Aqueduct-only scenarios are gone from display/help maps.
    from india_resilience_tool.config import constants as cst

    for scenario in ("bau", "opt", "pes"):
        assert scenario not in cst.SCENARIO_DISPLAY
        assert scenario not in cst.SCENARIO_UI_LABEL
        assert scenario not in cst.SCENARIO_HELP_MD


def test_get_metric_spec_returns_spec_or_none() -> None:
    from india_resilience_tool.config.metrics_registry import get_metric_spec

    assert get_metric_spec("water_scarcity_percapita") is not None
    assert get_metric_spec("definitely_not_a_metric") is None


def test_is_climate_compute_metric_positive_contract() -> None:
    from india_resilience_tool.config.metrics_registry import (
        get_metric_spec,
        is_climate_compute_metric,
    )

    # pipeline / scenario_period metric qualifies
    assert is_climate_compute_metric(get_metric_spec("tas_annual_mean")) is True
    # externally sourced static snapshots do not (water scarcity, JRC flood)
    assert is_climate_compute_metric(get_metric_spec("water_scarcity_percapita")) is False
    assert is_climate_compute_metric(get_metric_spec("water_scarcity_deterioration_2050")) is False
    assert is_climate_compute_metric(get_metric_spec("jrc_flood_depth_index_rp100")) is False
    # None (unknown slug) is safely not-climate-compute
    assert is_climate_compute_metric(None) is False


def test_route_b_outdoor_metrics_are_display_only_and_offline_sourced() -> None:
    """CHG-0660: the outdoor Route B slugs must stay out of compute and out of scoring.

    They are produced offline by ``tools.pipeline.publish_route_b_outdoor`` from the
    validated diagnostic assembly, so the climate pipeline must not try to compute
    them, and they must not inherit the empirical metrics' scoring calibration
    merely because the units look similar.
    """
    from india_resilience_tool.config.metrics_registry import (
        PIPELINE_SLUGS,
        is_climate_compute_metric,
    )

    slugs = [
        "wbgt_outdoor_route_b_annual_mean",
        "wbgt_outdoor_route_b_annual_max",
        "wbgt_outdoor_route_b_days_ge_28",
        "wbgt_outdoor_route_b_days_ge_30",
        "wbgt_outdoor_route_b_days_ge_32",
    ]
    for slug in slugs:
        spec = METRICS_BY_SLUG[slug]
        assert spec.source_type == "external", slug
        assert spec.compute is None, f"{slug} must not be wired to a compute function"
        assert not is_climate_compute_metric(spec), slug
        assert spec.supports_yearly_trend is True, slug
        assert spec.supported_scenarios == ("historical", "ssp245", "ssp585"), slug
        assert slug not in PIPELINE_SLUGS or spec.source_type == "external"

    # The empirical slugs they sit beside are untouched: no rename, no removal.
    for slug in ("swbgt_empirical_annual_mean", "swbgt_empirical_days_ge_28",
                 "swbgt_empirical_days_ge_30", "swbgt_empirical_days_ge_32"):
        assert slug in METRICS_BY_SLUG, slug
        assert is_climate_compute_metric(METRICS_BY_SLUG[slug]), slug


def test_only_empirical_swbgt_metrics_are_absent_from_dashboard_options() -> None:
    """Exclude empirical sWBGT while retaining CarbonPlan-oriented WBGT."""
    from india_resilience_tool.config.metrics_registry import (
        get_dashboard_variables, get_domains, get_metric_options_for_domain,
    )
    from india_resilience_tool.config.variables import VARIABLES, get_indices_for_group

    retired = {slug for slug in METRICS_BY_SLUG if slug.startswith("swbgt_")}
    assert len(retired) == 4
    retained = {slug for slug in METRICS_BY_SLUG if slug.startswith("wbgt_")}
    assert len(retained) == 9
    assert retained <= get_dashboard_variables().keys()
    assert retained <= VARIABLES.keys()
    assert retired.isdisjoint(get_dashboard_variables())
    assert retired.isdisjoint(VARIABLES)
    assert retired.isdisjoint(get_indices_for_group("temperature"))
    for level in ("district", "block"):
        assert retained <= set(get_metrics_for_domain("Heat Stress", spatial_family="admin", level=level))
        for domain in get_domains(spatial_family="admin", level=level):
            assert retired.isdisjoint(get_metrics_for_domain(domain, spatial_family="admin", level=level))
            assert retired.isdisjoint(
                slug for slug, _ in get_metric_options_for_domain(
                    domain, spatial_family="admin", level=level
                )
            )
    assert "twb_annual_mean" in VARIABLES
    assert "composite_heat_stress" not in VARIABLES


def test_no_composite_is_selectable_in_any_admin_domain() -> None:
    from india_resilience_tool.config.metrics_registry import DOMAIN_ORDER
    for level in ("district", "block"):
        for domain in DOMAIN_ORDER:
            slugs = get_metrics_for_domain(domain, spatial_family="admin", level=level)
            assert not any(slug.startswith("composite_") for slug in slugs), (domain, level)


SECTOR_WISE_DOMAIN_METRICS: dict[str, list[str]] = {
    "Agricultural Risk": [
        "txx_annual_max",
        "txge35_extreme_heat_days",
        "wsdi_warm_spell_days",
        "spi3_count_events_lt_minus1",
        "spi3_max_spell_lt_minus1",
        "pr_max_5day_precip",
        "tnle10_cold_nights",
    ],
    "Health Risk": [
        "txx_annual_max",
        "wsdi_warm_spell_days",
        "tnx_annual_max",
        "pr_max_1day_precip",
        "cwd_consecutive_wet_days",
    ],
    "Industrial Risk": [
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        "pr_consecutive_dry_days_lt1mm",
        "txx_annual_max",
    ],
    "Investment / Financial Risk": [
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        "r99p_extreme_wet_precip",
        "pr_consecutive_dry_days_lt1mm",
        "hwfi_tmean_90p",
    ],
    "Infrastructure Risk": [
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        "txx_annual_max",
    ],
    "Asset Risk (Thermal Power Plants)": [
        "pr_consecutive_dry_days_lt1mm",
        "txx_annual_max",
        "spi3_count_months_lt_minus1",
    ],
    "Asset Risk (Hydropower Plants)": [
        "pr_max_5day_precip",
        "pr_consecutive_dry_days_lt1mm",
        "r95p_interannual_variability",
    ],
    "Life & Livelihood Loss Risk": [
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        "pr_consecutive_dry_days_lt1mm",
        "wsdi_warm_spell_days",
    ],
}


def test_sector_wise_domain_metric_lists_are_pinned() -> None:
    """Sector-wise lists live in DOMAINS, not in proposal-bundle rules (CHG-0762).

    Regression guard for the move: the lists and their order must match what the
    proposal-bundle rules exposed before the composite code was removed.
    """
    for level in ("district", "block"):
        for domain, expected in SECTOR_WISE_DOMAIN_METRICS.items():
            assert get_metrics_for_domain(domain, spatial_family="admin", level=level) == expected, (
                domain,
                level,
            )


def test_sector_wise_domains_stay_admin_district_and_block_only() -> None:
    for domain in SECTOR_WISE_DOMAIN_METRICS:
        assert get_metrics_for_domain(domain, spatial_family="admin", level="state") == []
        assert get_metrics_for_domain(domain, spatial_family="hydro", level="district") == []


def test_hidden_metrics_leave_the_menus_but_stay_in_the_pipeline() -> None:
    """Near-duplicates and misleading metrics are not offered, but are still computed and published (CHG-1343)."""
    from india_resilience_tool.config.metrics_registry import (
        DOMAINS, MENU_HIDDEN_METRICS, get_dashboard_variables, get_menu_metrics_for_domain, get_metric_options_for_domain,
    )
    from tools.runs.prepare_dashboard import _metrics_for_domain

    assert len(MENU_HIDDEN_METRICS) == 8
    for domain in DOMAINS:
        for level in ("district", "block"):
            menu = get_menu_metrics_for_domain(domain, spatial_family="admin", level=level)
            full = get_metrics_for_domain(domain, spatial_family="admin", level=level)
            assert menu == [slug for slug in full if slug not in MENU_HIDDEN_METRICS]
            assert bool(menu) == bool(full), domain  # no domain is emptied
            options = [slug for slug, _ in get_metric_options_for_domain(domain, spatial_family="admin", level=level)]
            assert options == menu
    assert MENU_HIDDEN_METRICS <= {slug for slugs in DOMAINS.values() for slug in slugs}
    assert MENU_HIDDEN_METRICS <= get_dashboard_variables().keys()
    assert "hwa_heatwave_amplitude" in _metrics_for_domain("Heat Risk")
    for domain, slugs in SECTOR_WISE_DOMAIN_METRICS.items():  # sector lists stay as they are (WR-20)
        assert MENU_HIDDEN_METRICS.isdisjoint(slugs), domain
