"""Metrics Ask IRT may use: the metrics published in the web tool (CHG-1013).

The assistant must not answer from metrics the web tool does not display (user ruling,
2026-11-24). The source is the vendor delivery ``shared_data_20261029``: the folder
``irt_data/shared_data_20261029/processed_optimised/metrics`` and the zip of the same
name list the same 60 metrics. The local ``processed_optimised`` bundle holds more.

Update this list when a metric is added to the published tool. Check it against a
delivery with ``python -m tools.optimized.assistant_permitted_metrics --help``.
"""

from __future__ import annotations

#: Vendor delivery the list was taken from.
SOURCE_DELIVERY = "shared_data_20261029"

PERMITTED_METRICS: frozenset[str] = frozenset({
    "aridity_index_p_over_pet",
    "csdi_cold_spell_days",
    "cwd_consecutive_wet_days",
    "hwa_heatwave_amplitude",
    "hwfi_events_tmean_90p",
    "hwfi_tmean_90p",
    "jrc_flood_depth_rp100",
    "jrc_flood_extent_rp100",
    "pr_consecutive_dry_days_lt1mm",
    "pr_max_1day_precip",
    "pr_max_5day_precip",
    "r20mm_very_heavy_precip_days",
    "r95p_interannual_variability",
    "r95p_very_wet_precip",
    "r95ptot_contribution_pct",
    "r99p_extreme_wet_precip",
    "relative_sea_level_change_mm",
    "spi12_count_events_lt_minus1",
    "spi12_max_spell_lt_minus1",
    "spi3_count_events_lt_minus1",
    "spi3_count_months_lt_minus1",
    "spi3_max_spell_lt_minus1",
    "spi6_count_events_lt_minus1",
    "spi6_max_spell_lt_minus1",
    "tas_annual_mean",
    "tas_summer_mean",
    "tas_winter_mean",
    "tasmax_summer_mean",
    "tasmin_tropical_nights_gt25",
    "tasmin_tropical_nights_gt28",
    "tasmin_winter_mean",
    "tasmin_winter_min",
    "tn10p_cool_nights_pct",
    "tn90p_warm_nights_pct",
    "tnle10_cold_nights",
    "tnle10_consecutive_cold_nights",
    "tnle5_severe_cold_nights",
    "tnn_annual_min",
    "tnx_annual_max",
    "twb_annual_max",
    "twb_annual_mean",
    "twb_days_ge_28",
    "twb_days_ge_30",
    "twb_summer_mean",
    "tx10p_cool_days_pct",
    "tx90p_hot_days_pct",
    "txge30_hot_days",
    "txge35_extreme_heat_days",
    "txle15_cold_days",
    "txx_annual_max",
    "wbgt_outdoor_route_b_annual_max",
    "wbgt_outdoor_route_b_annual_mean",
    "wbgt_outdoor_route_b_days_ge_28",
    "wbgt_outdoor_route_b_days_ge_30",
    "wbgt_outdoor_route_b_days_ge_32",
    "wbgt_shade_stull_annual_mean",
    "wbgt_shade_stull_days_ge_28",
    "wbgt_shade_stull_days_ge_30",
    "wbgt_shade_stull_days_ge_32",
    "wsdi_warm_spell_days",
})


class MetricNotPermitted(ValueError):
    """Raised when the assistant is asked to read a metric the web tool does not publish."""


def require_permitted(slug: str) -> None:
    """Raise ``MetricNotPermitted`` unless ``slug`` is published in the web tool."""
    if slug not in PERMITTED_METRICS:
        raise MetricNotPermitted(f"{slug} is not published in the IRT web tool, so Ask IRT does not use it")
