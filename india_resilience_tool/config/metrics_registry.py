"""
Shared metrics registry for the India Resilience Tool (IRT).

This module unifies:
- Dashboard metric registry needs (slug/label/group/periods_metric_col + discovery templates)
- Pipeline metric specs (var/value_col/compute/params/units)
- Dashboard taxonomy metadata (assessment pillars + domains)

Includes all standard Climdex indices plus custom IRT indices.

Author: Abu Bakar Siddiqui Thakur
Email: absthakur@resilience.org.in
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping, Optional, Sequence

from india_resilience_tool.config.dashboard_bundles import get_dashboard_bundle_spec


def infer_group_from_var(var: str) -> str:
    """
    Infer a registry group from the CMIP variable name.
    """
    v = (var or "").strip().lower()
    if v in {"tas", "tasmax", "tasmin", "tmean"}:
        return "temperature"
    if v in {"pr", "precip", "precipitation"}:
        return "rain"
    return "other"


#: Units of a metric stored as a day of the year on a 365-day calendar (1 = 1 January, 110 = 20 April); the dashboard shows
#: it as a date (CHG-1345).
DAY_OF_YEAR_UNITS = "day of year"
DAY_OF_YEAR_DISPLAY_UNITS = "date"

#: Metrics that are blank by design in some places, with the reason the bundle builder records for each blank unit in
#: ``exclusion_reason`` ("eligible" where there is a value). The dashboard shows it instead of an error (CHG-1346).
BLANK_UNIT_REASONS: dict[str, str] = {
    "heat_season_start_tx40": "heat_season_not_regular",
    "heat_season_days_earlier_tx40": "heat_season_not_regular",
}


SEVERITY_CLASS_LABELS: dict[int, str] = {
    1: "VeryLow",
    2: "Low",
    3: "Moderate",
    4: "High",
    5: "Extreme",
}


# Per-capita water-scarcity ordinal classes (code -> display label; higher = worse).
WATER_SCARCITY_CLASS_LABELS: dict[int, str] = {
    1: "No Stress",
    2: "Stress",
    3: "Scarcity",
    4: "Absolute scarcity",
}


# 2050-vs-2025 water-scarcity deterioration: a delta of class steps (0..3), NOT a
# scarcity class. Rendered label-only (no numeric suffix) via class_display_mode.
WATER_DETERIORATION_LABELS: dict[int, str] = {
    0: "No change",
    1: "Worsens by 1 class",
    2: "Worsens by 2 classes",
    3: "Worsens by 3 classes",
}


@dataclass(frozen=True)
class MetricSpec:
    """
    Unified metric specification used by both dashboard and pipeline.
    """

    slug: str
    label: str
    group: str
    periods_metric_col: str

    # Ranking metadata (dashboard "Position in state" / risk quick-glance)
    # If True: higher values are ranked as worse (rank 1 = highest value).
    # If False: lower values are ranked as worse (rank 1 = lowest value).
    rank_higher_is_worse: bool = True

    # Pipeline fields
    var: Optional[str] = None
    vars: Optional[Sequence[str]] = None
    value_col: Optional[str] = None
    units: Optional[str] = None
    display_units: Optional[str] = None
    display_scale: float = 1.0
    class_labels: Optional[Mapping[int, str]] = None
    class_display_mode: Optional[str] = None
    compute: Optional[str] = None
    params: Mapping[str, Any] = field(default_factory=dict)

    # Optional metadata
    name: Optional[str] = None
    description: Optional[str] = None
    aliases: Sequence[str] = field(default_factory=tuple)
    source_type: str = "pipeline"
    supports_yearly_trend: bool = True
    selection_mode: str = "scenario_period"
    fixed_scenario: Optional[str] = None
    fixed_period: Optional[str] = None
    supported_statistics: Sequence[str] = field(default_factory=lambda: ("mean", "median"))
    #: Extra ``__<stat>`` master columns to carry into the optimized bundle **without**
    #: offering them as selectable statistics. ``supported_statistics`` populates the
    #: ribbon's Statistic dropdown, so a count of contributing models cannot be added
    #: there: it is provenance about a published value, not a value a user would map.
    #: Default empty, so no existing metric's bundle or dropdown changes.
    retained_master_statistics: Sequence[str] = field(default_factory=tuple)
    #: Plain (non-``__<stat>``) master columns to carry into the optimized bundle,
    #: like the pipeline's own ``climate_fill_method``. Used for per-unit provenance
    #: that explains a value rather than being one. Default empty.
    retained_master_columns: Sequence[str] = field(default_factory=tuple)
    supports_baseline_comparison: bool = True
    supports_scenario_comparison: bool = True
    admin_rebuild_command: Optional[str] = None
    supported_scenarios: Sequence[str] = field(default_factory=tuple)
    preferred_period_order: Sequence[str] = field(default_factory=tuple)
    supported_spatial_families: Sequence[str] = field(default_factory=tuple)
    supported_levels: Sequence[str] = field(default_factory=tuple)
    supported_admin_states: Sequence[str] = field(default_factory=tuple)

    # Discovery templates
    district_yearly_candidates: Optional[Sequence[str]] = None
    state_yearly_candidates: Optional[Sequence[str]] = None

    @staticmethod
    def from_pipeline_dict(d: Mapping[str, Any]) -> "MetricSpec":
        """Create a MetricSpec from a pipeline metric dict."""
        slug = str(d["slug"])
        var = str(d.get("var", "") or "")
        vars_raw = d.get("vars")
        vars_list = [str(v) for v in vars_raw] if isinstance(vars_raw, (list, tuple)) else None
        value_col = str(d.get("value_col", "") or "")
        label = str(d.get("label") or d.get("name") or slug)
        group = str(d.get("group") or infer_group_from_var(var))
        periods_metric_col = str(d.get("periods_metric_col") or value_col)

        return MetricSpec(
            slug=slug,
            label=label,
            group=group,
            periods_metric_col=periods_metric_col,
            rank_higher_is_worse=bool(d.get("rank_higher_is_worse", True)),
            var=var or None,
            vars=tuple(vars_list) if vars_list else None,
            value_col=value_col or None,
            units=str(d.get("units") or "") or None,
            display_units=str(d.get("display_units") or "") or None,
            display_scale=float(d.get("display_scale", 1.0) or 1.0),
            class_labels=d.get("class_labels"),
            class_display_mode=str(d.get("class_display_mode") or "").strip() or None,
            compute=str(d.get("compute") or "") or None,
            params=d.get("params") or {},
            name=str(d.get("name") or "") or None,
            description=str(d.get("description") or "") or None,
            aliases=tuple(d.get("aliases") or ()),
            source_type=str(d.get("source_type") or "pipeline").strip() or "pipeline",
            supports_yearly_trend=bool(d.get("supports_yearly_trend", True)),
            selection_mode=str(d.get("selection_mode") or "scenario_period").strip() or "scenario_period",
            fixed_scenario=str(d.get("fixed_scenario") or "").strip() or None,
            fixed_period=str(d.get("fixed_period") or "").strip() or None,
            supported_statistics=tuple(
                str(v) for v in (d.get("supported_statistics") or ("mean", "median"))
            ),
            retained_master_statistics=tuple(
                str(v) for v in (d.get("retained_master_statistics") or ())
            ),
            retained_master_columns=tuple(
                str(v) for v in (d.get("retained_master_columns") or ())
            ),
            supports_baseline_comparison=bool(d.get("supports_baseline_comparison", True)),
            supports_scenario_comparison=bool(d.get("supports_scenario_comparison", True)),
            admin_rebuild_command=str(d.get("admin_rebuild_command") or "").strip() or None,
            supported_scenarios=tuple(str(v) for v in (d.get("supported_scenarios") or ())),
            preferred_period_order=tuple(str(v) for v in (d.get("preferred_period_order") or ())),
            supported_spatial_families=tuple(str(v) for v in (d.get("supported_spatial_families") or ())),
            supported_levels=tuple(str(v) for v in (d.get("supported_levels") or ())),
            supported_admin_states=tuple(str(v) for v in (d.get("supported_admin_states") or ())),
            district_yearly_candidates=d.get("district_yearly_candidates"),
            state_yearly_candidates=d.get("state_yearly_candidates"),
        )


def find_duplicate_slugs(pipeline_metrics: Sequence[Mapping[str, Any]]) -> list[str]:
    """Return a sorted list of slugs that appear more than once."""
    counts: dict[str, int] = {}
    for m in pipeline_metrics:
        slug = str(m.get("slug", "")).strip()
        if not slug:
            continue
        counts[slug] = counts.get(slug, 0) + 1
    return sorted([s for s, c in counts.items() if c > 1])


def build_registry_from_pipeline(
    pipeline_metrics: Sequence[Mapping[str, Any]],
) -> dict[str, MetricSpec]:
    """Build a slug -> MetricSpec mapping from pipeline metrics."""
    out: dict[str, MetricSpec] = {}
    for m in pipeline_metrics:
        spec = MetricSpec.from_pipeline_dict(m)
        out[spec.slug] = spec
    return out


def validate_registry_against_pipeline(
    registry_by_slug: Mapping[str, MetricSpec],
    pipeline_metrics: Sequence[Mapping[str, Any]],
) -> list[str]:
    """Validate registry/pipeline consistency."""
    issues: list[str] = []

    dupes = find_duplicate_slugs(pipeline_metrics)
    if dupes:
        issues.append(
            "Duplicate pipeline metric slugs detected: " + ", ".join(dupes)
        )

    for pm in pipeline_metrics:
        slug = str(pm.get("slug", "")).strip()
        if not slug:
            issues.append("Pipeline metric missing slug.")
            continue

        if slug not in registry_by_slug:
            issues.append(f"Pipeline slug '{slug}' missing from registry.")
            continue

        reg = registry_by_slug[slug]
        pm_value_col = str(pm.get("value_col") or "").strip()
        if pm_value_col and reg.periods_metric_col != pm_value_col:
            issues.append(
                f"Mismatch for slug '{slug}': registry periods_metric_col='{reg.periods_metric_col}' "
                f"but pipeline value_col='{pm_value_col}'."
            )

    class_display_modes = {"label_with_score", "label_only"}
    for slug, spec in sorted(registry_by_slug.items()):
        class_labels = dict(spec.class_labels or {})
        class_display_mode = str(spec.class_display_mode or "").strip().lower()
        if not class_labels or class_display_mode not in class_display_modes:
            continue

        try:
            class_codes = sorted(int(code) for code in class_labels)
        except (TypeError, ValueError):
            issues.append(
                f"Class-display metric '{slug}' has non-integer class_labels keys."
            )
            continue

        if class_codes != list(range(class_codes[0], class_codes[-1] + 1)):
            issues.append(
                f"Class-display metric '{slug}' class_labels must use contiguous integer codes."
            )

        if spec.supports_baseline_comparison:
            issues.append(
                f"Class-display metric '{slug}' must set supports_baseline_comparison=False."
            )

    return issues


# -----------------------------------------------------------------------------
# PIPELINE METRICS (single source of truth)
# -----------------------------------------------------------------------------
# Organized by category:
#   1. HEAT RISK / THERMAL STRESS INDICES
#   2. COLD RISK INDICES
#   3. PRECIPITATION / FLOOD-RELATED INDICES
#   4. DROUGHT / DRYNESS INDICES
#   5. OTHER USEFUL INDICES

PIPELINE_METRICS_RAW: list[dict[str, Any]] = [
    # =========================================================================
    # 1. HEAT RISK / THERMAL STRESS INDICES
    # =========================================================================
    
    # --- Temperature Extremes ---
    {
        "name": "Annual Maximum Temperature (TXx)",
        "slug": "txx_annual_max",
        "var": "tasmax",
        "value_col": "txx_annual_max_C",
        "units": "°C",
        "compute": "annual_max_temperature",
        "params": {},
        "group": "temperature",
        "description": (
            "The highest daily maximum temperature recorded in the year (°C). "
            "Climdex index TXx."
        ),
    },
    {
        "name": "Warmest Night ",
        "slug": "tnx_annual_max",
        "var": "tasmin",
        "value_col": "tnx_annual_max_C",
        "units": "°C",
        "compute": "annual_max_temperature",
        "params": {},
        "group": "temperature",
        "description": (
            "The highest daily minimum temperature recorded in the year (°C). "
            "Indicates warmest night. Climdex index TNx."
        ),
    },
    # {
    #     "name": "Annual Minimum of Daily Maximum Temperature (TXn)",
    #     "slug": "txn_annual_min",
    #     "var": "tasmax",
    #     "value_col": "txn_annual_min_C",
    #     "units": "°C",
    #     "compute": "annual_min_temperature",
    #     "params": {},
    #     "group": "temperature",
    #     "description": (
    #         "The lowest daily maximum temperature recorded in the year (°C). "
    #         "Indicates coldest daytime. Climdex index TXn."
    #     ),
    # },
    {
        "name": "Annual Minimum of Daily Minimum Temperature (TNn)",
        "slug": "tnn_annual_min",
        "rank_higher_is_worse": False,
        "var": "tasmin",
        "value_col": "tnn_annual_min_C",
        "units": "°C",
        "compute": "annual_min_temperature",
        "params": {},
        "group": "temperature",
        "description": (
            "The lowest daily minimum temperature recorded in the year (°C). "
            "Indicates coldest night. Climdex index TNn. "
            "Direction: lower values indicate higher cold risk."
        ),
    },
    
    # --- Percentile-based Temperature Indices ---
    {
        "name": "Hot Days (TX90p)",
        "slug": "tx90p_hot_days_pct",
        "var": "tasmax",
        "value_col": "tx90p_pct",
        "units": "%",
        # ETCCDI-aligned TX90p (calendar-day percentile threshold using a moving window)
        "compute": "tx90p_etccdi",
        "params": {
            "percentile": 90,
            "baseline_years": (1981, 2010),
            "window_days": 5,
            # Heat Risk v2: linear quantile + strict > per docs/heat_risk_methodology_v2.md
            "quantile_method": "linear",
            "exceed_ge": False,
            # "smooth": 5,
        },
        "group": "temperature",
        "description": (
            "Percentage of days when daily maximum temperature exceeds the 90th "
            "percentile threshold computed per calendar day from the baseline period "
            "using a moving window (ETCCDI TX90p). "
            "Note: because each district is measured against its own baseline "
            "threshold, this index sits near 10% everywhere in the historical "
            "baseline and carries little spatial signal there. Its meaningful signal "
            "appears under future warming scenarios (SSP2-4.5 / SSP5-8.5), where "
            "exceedance climbs well above 10%."
        ),
    },
    {
        "name": "Warm Nights (TN90p)",
        "slug": "tn90p_warm_nights_pct",
        "var": "tasmin",
        "value_col": "tn90p_pct",
        "units": "%",
        # Route through the ETCCDI multi-year baseline workflow (same as TX90p)
        "compute": "tx90p_etccdi",
        "params": {
            "percentile": 90,
            "baseline_years": (1981, 2010),
            "window_days": 5,
            # Heat Risk v2: linear quantile + strict > per docs/heat_risk_methodology_v2.md
            "quantile_method": "linear",
            "exceed_ge": False,
            # "smooth": 5,
        },
        "group": "temperature",
        "description": (
            "Percentage of days when daily minimum temperature exceeds the 90th "
            "percentile threshold computed per calendar day from the baseline period "
            "using a moving window (ETCCDI TN90p-style). "
            "Note: because each district is measured against its own baseline "
            "threshold, this index sits near 10% everywhere in the historical "
            "baseline and carries little spatial signal there. Its meaningful signal "
            "appears under future warming scenarios (SSP2-4.5 / SSP5-8.5), where "
            "exceedance climbs well above 10%."
        ),
    },
    {
        "name": "Cool Days (TX10p)",
        "slug": "tx10p_cool_days_pct",
        "var": "tasmax",
        "value_col": "tx10p_pct",
        "units": "%",
        # ETCCDI-aligned TX10p using the same multi-year baseline workflow as TX90p
        "compute": "tx90p_etccdi",
        "params": {
            "percentile": 10,
            "baseline_years": (1990, 2010),
            "window_days": 5,
            "quantile_method": "nearest",
            # For "below-percentile" indices, exceed_ge=False means strict (< threshold),
            # which matches the ETCCDI canonical TX10p convention.
            "exceed_ge": False,
            "direction": "below",
            # "smooth": 5,
        },
        "group": "temperature",
        "description": (
            "Percentage of days when daily maximum temperature is strictly below the "
            "10th percentile threshold computed per calendar day from the baseline period "
            "(1990-2010) using a 5-day moving window (ETCCDI TX10p). "
            "Note: because each district is measured against its own baseline "
            "threshold, this index sits near 10% everywhere in the historical "
            "baseline and carries little spatial signal there. Its meaningful signal "
            "appears under future warming scenarios (SSP2-4.5 / SSP5-8.5), where "
            "cool-day frequency falls below 10%."
        ),
    },
    {
        "name": "Cool Nights (TN10p)",
        "slug": "tn10p_cool_nights_pct",
        "var": "tasmin",
        "value_col": "tn10p_pct",
        "units": "%",
        # ETCCDI-aligned TN10p using the same multi-year baseline workflow as TN90p
        "compute": "tx90p_etccdi",
        "params": {
            "percentile": 10,
            "baseline_years": (1990, 2010),
            "window_days": 5,
            "quantile_method": "nearest",
            # For "below-percentile" indices, exceed_ge=False means strict (< threshold),
            # which matches the ETCCDI canonical TN10p convention.
            "exceed_ge": False,
            "direction": "below",
            # "smooth": 5,
        },
        "group": "temperature",
        "description": (
            "Percentage of days when daily minimum temperature is strictly below the "
            "10th percentile threshold computed per calendar day from the baseline period "
            "(1990-2010) using a 5-day moving window (ETCCDI TN10p). "
            "Note: because each district is measured against its own baseline "
            "threshold, this index sits near 10% everywhere in the historical "
            "baseline and carries little spatial signal there. Its meaningful signal "
            "appears under future warming scenarios (SSP2-4.5 / SSP5-8.5), where "
            "cool-night frequency falls below 10%."
        ),
    },
    
    # --- Threshold-based Heat Indices ---
    # {
    #     "name": "Summer Days (SU, TX > 25°C)",
    #     "slug": "su_summer_days_gt25",
    #     "var": "tasmax",
    #     "value_col": "su_days_gt_25C",
    #     "units": "days",
    #     "compute": "count_days_above_threshold",
    #     "params": {"thresh_k": 25.0 + 273.15},
    #     "group": "temperature",
    #     "description": (
    #         "Number of days when daily maximum temperature exceeds 25°C. "
    #         "Standard Climdex SU index."
    #     ),
    # },
    # {
    #     "name": "Summer Days (TX > 32°C)",
    #     "slug": "tas_gt32",
    #     "var": "tasmax",
    #     "value_col": "days_gt_32C",
    #     "units": "days",
    #     "compute": "count_days_above_threshold",
    #     "params": {"thresh_k": 32.0 + 273.15},
    #     "group": "temperature",
    #     "description": (
    #         "Number of days when daily maximum temperature exceeds 32°C. "
    #         "India-specific higher threshold for summer days."
    #     ),
    # },
{
    "name": "Wet-Bulb Temperature (Annual Mean)",
    "slug": "twb_annual_mean",
    "var": "tas",
    "vars": ["tas", "hurs"],
    "value_col": "twb_annual_mean_C",
    "units": "°C",
    "compute": "wet_bulb_annual_mean_stull",
    "params": {},
    "group": "temperature",
    "description": (
        "Annual mean wet-bulb temperature (°C) derived from near-surface air temperature (tas) "
        "and relative humidity (hurs) using the Stull (2011) approximation."
    ),
},
{
    "name": "Wet-Bulb Temperature (Summer Mean; MAM Mean)",
    "slug": "twb_summer_mean",
    "var": "tas",
    "vars": ["tas", "hurs"],
    "value_col": "summer_twb_mean_C",
    "units": "°C",
    "compute": "wet_bulb_seasonal_mean_stull",
    "params": {"months": [3, 4, 5]},
    "group": "temperature",
    "description": (
        "Mean wet-bulb temperature (°C) during summer (March-May), derived from "
        "near-surface air temperature (tas) and relative humidity (hurs) using "
        "the Stull (2011) approximation."
    ),
},
{
    "name": "Wet-Bulb Temperature (Annual Max)",
    "slug": "twb_annual_max",
    "var": "tas",
    "vars": ["tas", "hurs"],
    "value_col": "twb_annual_max_C",
    "units": "°C",
    "compute": "wet_bulb_annual_max_stull",
    "params": {},
    "group": "temperature",
    "description": (
        "Annual maximum wet-bulb temperature (°C) derived from near-surface air temperature (tas) "
        "and relative humidity (hurs) using the Stull (2011) approximation."
    ),
},
{
    "name": "Wet-Bulb Days (Twb ≥ 30°C)",
    "slug": "twb_days_ge_30",
    "var": "tas",
    "vars": ["tas", "hurs"],
    "value_col": "twb_days_ge_30_days",
    "units": "days",
    "compute": "wet_bulb_days_ge_threshold_stull",
    "params": {"thresh_c": 30.0},
    "group": "temperature",
    "description": (
        "Number of days per year with wet-bulb temperature ≥ 30°C, derived from tas and hurs "
        "using the Stull (2011) approximation."
    ),
},
    {
        "name": "Hot Days (TX ≥ 30°C)",
        "slug": "txge30_hot_days",
        "var": "tasmax",
        "value_col": "days_tx_ge_30C",
        "units": "days",
        "compute": "count_days_ge_threshold",
        "params": {"thresh_k": 30.0 + 273.15},
        "group": "temperature",
        "description": (
            "Number of days when daily maximum temperature is at or above 30°C. "
            "Climdex index TXge30."
        ),
    },
    {
        "name": "Extreme Heat Days (TX ≥ 35°C)",
        "slug": "txge35_extreme_heat_days",
        "var": "tasmax",
        "value_col": "days_tx_ge_35C",
        "units": "days",
        "compute": "count_days_ge_threshold",
        "params": {"thresh_k": 35.0 + 273.15},
        "group": "temperature",
        "description": (
            "Number of days when daily maximum temperature is at or above 35°C. "
            "Climdex index TXge35. Critical for heat stress."
        ),
    },
    {
        "name": "Very Hot Days (TX ≥ 40°C)",
        "slug": "txge40_very_hot_days",
        "var": "tasmax",
        "value_col": "days_tx_ge_40C",
        "units": "days",
        "compute": "count_days_ge_threshold",
        "params": {"thresh_k": 40.0 + 273.15, "min_valid_fraction": 0.90},
        "group": "temperature",
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "description": (
            "Number of days in the year when the daily maximum temperature is at or above 40°C. Against observations, about "
            "10 days too few in Delhi and 10 too many in Punjab."
        ),
    },
    {
        "name": "Start of the 40°C Season",
        "slug": "heat_season_start_tx40",
        "rank_higher_is_worse": False,
        "var": "tasmax",
        "value_col": "heat_season_start_doy",
        "units": DAY_OF_YEAR_UNITS,
        "display_units": DAY_OF_YEAR_DISPLAY_UNITS,
        "compute": "first_threshold_run_doy",
        "params": {
            "thresh_k": 40.0 + 273.15,
            "min_run_days": 3,
            "min_valid_fraction": 0.90,
            "baseline_years": (1990, 2010),
            "min_baseline_years_fraction": 0.90,
        },
        "group": "temperature",
        # The change is its own metric (heat_season_days_earlier_tx40), so the date has no change view.
        "supports_baseline_comparison": False,
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "description": (
            "The day of the year on which the first run of three or more days at or above 40°C begins (110 is 20 April). "
            "An earlier start is worse. Blank where 40°C is not regular: a place needs half its area to have such a run "
            "in at least 90% of the years 1990-2010, counted over all climate models together. In Delhi, Haryana and "
            "north-east Rajasthan the models start one to two weeks later than observations. This is the tool's own "
            "definition, not an IMD heatwave season."
        ),
    },
    {
        "name": "40°C Season: Days Earlier than 1990-2010",
        "slug": "heat_season_days_earlier_tx40",
        "var": "tasmax",
        "value_col": "heat_season_days_earlier",
        "units": "days",
        "compute": "first_threshold_run_days_earlier",
        "params": {
            "thresh_k": 40.0 + 273.15,
            "min_run_days": 3,
            "min_valid_fraction": 0.90,
            "baseline_years": (1990, 2010),
            "min_baseline_years_fraction": 0.90,
        },
        "group": "temperature",
        "supports_baseline_comparison": False,
        "supported_scenarios": ("ssp245", "ssp585"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "description": (
            "How many days earlier the first run of three or more days at or above 40°C begins, compared with each "
            "climate model's own 1990-2010 average for the place. Blank where 40°C was not regular in 1990-2010. The "
            "change may be overstated around Delhi, Haryana and north-east Rajasthan, where the models start late."
        ),
    },
    {
        "name": "Tropical Nights (TR, TN > 25°C)",
        "slug": "tasmin_tropical_nights_gt25",
        "var": "tasmin",
        "value_col": "tropical_nights_gt_25C",
        "units": "days",
        "compute": "count_days_above_threshold",
        "params": {"thresh_k": 25.0 + 273.15},
        "group": "temperature",
        "description": (
            "Number of nights when daily minimum temperature exceeds 25°C. "
            "This higher tropical-nights threshold is used for the Indian Heat Risk bundle context."
        ),
    },
    {
        "name": "Tropical Nights (TR, TN > 28°C)",
        "slug": "tasmin_tropical_nights_gt28",
        "var": "tasmin",
        "value_col": "tropical_nights_gt_28C",
        "units": "days",
        "compute": "count_days_above_threshold",
        "params": {"thresh_k": 28.0 + 273.15},
        "group": "temperature",
        "description": (
            "Number of nights when daily minimum temperature exceeds 28°C. "
            "This higher threshold is used for the Heat Stress bundle's night-time heat component."
        ),
    },
    {
        "name": "Heat Stress Days (Twb ≥ 28°C)",
        "slug": "twb_days_ge_28",
        "var": "tas",
        "vars": ["tas", "hurs"],
        "value_col": "twb_days_ge_28_days",
        "units": "days",
        "compute": "wet_bulb_days_ge_threshold_stull",
        "params": {"thresh_c": 28.0},
        "group": "temperature",
        "description": (
            "Number of days per year with wet-bulb temperature >= 28°C, derived from tas "
            "and hurs using the Stull (2011) approximation."
        ),
    },
    {
        "name": "Shaded WBGT (Annual Mean)",
        "slug": "wbgt_shade_stull_annual_mean",
        "var": "tas",
        "vars": ["tas", "tasmax", "huss"],
        "value_col": "wbgt_shade_stull_annual_mean_C",
        "units": "°C",
        "group": "temperature",
        # CarbonPlan-aligned shade WBGT (CHG-0700/0701). Built offline from the
        # Route B QDM cache by tools.pipeline.publish_carbonplan_shade, so it is
        # external like Route B and never recomputed by the climate pipeline. The
        # dashboard verifies each artifact's identity and describes the deployed
        # legacy data with its own text until cutover (wbgt_contract).
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        "retained_master_statistics": ("n_models",),
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_carbonplan_shade --run "
            "--stage scratch/wbgt_shade_carbonplan_release"
        ),
        "description": (
            "Annual mean of daily peak (maximum) shaded WBGT (°C). "
            "Shaded WBGT reproducing CarbonPlan's shade formula from tas, tasmax and huss, with surface pressure derived from cell elevation, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014. It describes heat stress in shade: it does not include direct solar radiation (see the Route B outdoor WBGT metrics for that). "
            "Complete cell-years only; an incomplete year is missing, not a low count. Produced offline from the Route B QDM cache, so it carries 18 complete-input models with yearly values over historical 1985-2014 (baseline period 1990-2010) and SSP245/SSP585 2020-2080. Units whose UHE reference support falls below the 0.95 area gate are missing, never zero. In the 2000-2010 out-of-sample holdout it reduced error against UHE-Daily nationally, but days >= 32°C worsened in some states (see the release notes)."
        ),
    },
    {
        "name": "Shaded WBGT Days (≥ 28°C)",
        "slug": "wbgt_shade_stull_days_ge_28",
        "var": "tas",
        "vars": ["tas", "tasmax", "huss"],
        "value_col": "wbgt_shade_stull_days_ge_28_days",
        "units": "days",
        "group": "temperature",
        # CarbonPlan-aligned shade WBGT (CHG-0700/0701). Built offline from the
        # Route B QDM cache by tools.pipeline.publish_carbonplan_shade, so it is
        # external like Route B and never recomputed by the climate pipeline. The
        # dashboard verifies each artifact's identity and describes the deployed
        # legacy data with its own text until cutover (wbgt_contract).
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        "retained_master_statistics": ("n_models",),
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_carbonplan_shade --run "
            "--stage scratch/wbgt_shade_carbonplan_release"
        ),
        "description": (
            "Number of days per year with daily peak shaded WBGT ≥ 28°C. "
            "Shaded WBGT reproducing CarbonPlan's shade formula from tas, tasmax and huss, with surface pressure derived from cell elevation, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014. It describes heat stress in shade: it does not include direct solar radiation (see the Route B outdoor WBGT metrics for that). "
            "Counts are area-weighted cell exceedance days: each cell-day is thresholded, reduced annually per cell, then area-weighted, so a value may be fractional. "
            "Complete cell-years only; an incomplete year is missing, not a low count. Produced offline from the Route B QDM cache, so it carries 18 complete-input models with yearly values over historical 1985-2014 (baseline period 1990-2010) and SSP245/SSP585 2020-2080. Units whose UHE reference support falls below the 0.95 area gate are missing, never zero. In the 2000-2010 out-of-sample holdout it reduced error against UHE-Daily nationally, but days >= 32°C worsened in some states (see the release notes)."
        ),
    },
    {
        "name": "Shaded WBGT Days (≥ 30°C)",
        "slug": "wbgt_shade_stull_days_ge_30",
        "var": "tas",
        "vars": ["tas", "tasmax", "huss"],
        "value_col": "wbgt_shade_stull_days_ge_30_days",
        "units": "days",
        "group": "temperature",
        # CarbonPlan-aligned shade WBGT (CHG-0700/0701). Built offline from the
        # Route B QDM cache by tools.pipeline.publish_carbonplan_shade, so it is
        # external like Route B and never recomputed by the climate pipeline. The
        # dashboard verifies each artifact's identity and describes the deployed
        # legacy data with its own text until cutover (wbgt_contract).
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        "retained_master_statistics": ("n_models",),
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_carbonplan_shade --run "
            "--stage scratch/wbgt_shade_carbonplan_release"
        ),
        "description": (
            "Number of days per year with daily peak shaded WBGT ≥ 30°C. "
            "Shaded WBGT reproducing CarbonPlan's shade formula from tas, tasmax and huss, with surface pressure derived from cell elevation, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014. It describes heat stress in shade: it does not include direct solar radiation (see the Route B outdoor WBGT metrics for that). "
            "Counts are area-weighted cell exceedance days: each cell-day is thresholded, reduced annually per cell, then area-weighted, so a value may be fractional. "
            "Complete cell-years only; an incomplete year is missing, not a low count. Produced offline from the Route B QDM cache, so it carries 18 complete-input models with yearly values over historical 1985-2014 (baseline period 1990-2010) and SSP245/SSP585 2020-2080. Units whose UHE reference support falls below the 0.95 area gate are missing, never zero. In the 2000-2010 out-of-sample holdout it reduced error against UHE-Daily nationally, but days >= 32°C worsened in some states (see the release notes)."
        ),
    },
    {
        "name": "Shaded WBGT Days (≥ 32°C)",
        "slug": "wbgt_shade_stull_days_ge_32",
        "var": "tas",
        "vars": ["tas", "tasmax", "huss"],
        "value_col": "wbgt_shade_stull_days_ge_32_days",
        "units": "days",
        "group": "temperature",
        # CarbonPlan-aligned shade WBGT (CHG-0700/0701). Built offline from the
        # Route B QDM cache by tools.pipeline.publish_carbonplan_shade, so it is
        # external like Route B and never recomputed by the climate pipeline. The
        # dashboard verifies each artifact's identity and describes the deployed
        # legacy data with its own text until cutover (wbgt_contract).
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        "retained_master_statistics": ("n_models",),
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_carbonplan_shade --run "
            "--stage scratch/wbgt_shade_carbonplan_release"
        ),
        "description": (
            "Number of days per year with daily peak shaded WBGT ≥ 32°C. "
            "Shaded WBGT reproducing CarbonPlan's shade formula from tas, tasmax and huss, with surface pressure derived from cell elevation, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014. It describes heat stress in shade: it does not include direct solar radiation (see the Route B outdoor WBGT metrics for that). "
            "Counts are area-weighted cell exceedance days: each cell-day is thresholded, reduced annually per cell, then area-weighted, so a value may be fractional. "
            "Complete cell-years only; an incomplete year is missing, not a low count. Produced offline from the Route B QDM cache, so it carries 18 complete-input models with yearly values over historical 1985-2014 (baseline period 1990-2010) and SSP245/SSP585 2020-2080. Units whose UHE reference support falls below the 0.95 area gate are missing, never zero. In the 2000-2010 out-of-sample holdout it reduced error against UHE-Daily nationally, but days >= 32°C worsened in some states (see the release notes)."
        ),
    },
    {
        "name": "Empirical sWBGT (Annual Mean)",
        "slug": "swbgt_empirical_annual_mean",
        "var": "tas",
        "vars": ["tas", "hurs"],
        "value_col": "swbgt_empirical_annual_mean_C",
        "units": "°C",
        "compute": "swbgt_empirical_annual_mean",
        "params": {},
        "group": "temperature",
        "description": (
            "Annual mean Empirical sWBGT (°C), computed from tas and hurs as a simplified "
            "temperature-humidity-based WBGT-style estimate: "
            "0.567 × near-surface air temperature + 0.393 × vapour pressure + 3.94. "
            "It should be treated as an outdoor heat-stress screening indicator rather "
            "than a full open-sky WBGT calculation because it does not directly model "
            "solar radiation, wind speed, or black-globe temperature."
        ),
    },
    {
        "name": "Empirical sWBGT Days (≥ 28°C)",
        "slug": "swbgt_empirical_days_ge_28",
        "var": "tas",
        "vars": ["tas", "hurs"],
        "value_col": "swbgt_empirical_days_ge_28_days",
        "units": "days",
        "compute": "swbgt_empirical_days_ge_threshold",
        "params": {"thresh_c": 28.0},
        "group": "temperature",
        "description": (
            "Number of days per year with Empirical sWBGT ≥ 28°C, computed from tas and "
            "hurs via vapour pressure as a simplified temperature-humidity-based "
            "WBGT-style estimate. It should be treated as an outdoor heat-stress "
            "screening indicator rather than a full open-sky WBGT calculation because it "
            "does not directly model solar radiation, wind speed, or black-globe "
            "temperature."
        ),
    },
    {
        "name": "Empirical sWBGT Days (≥ 30°C)",
        "slug": "swbgt_empirical_days_ge_30",
        "var": "tas",
        "vars": ["tas", "hurs"],
        "value_col": "swbgt_empirical_days_ge_30_days",
        "units": "days",
        "compute": "swbgt_empirical_days_ge_threshold",
        "params": {"thresh_c": 30.0},
        "group": "temperature",
        "description": (
            "Number of days per year with Empirical sWBGT ≥ 30°C, computed from tas and "
            "hurs via vapour pressure as a simplified temperature-humidity-based "
            "WBGT-style estimate. It should be treated as an outdoor heat-stress "
            "screening indicator rather than a full open-sky WBGT calculation because it "
            "does not directly model solar radiation, wind speed, or black-globe "
            "temperature."
        ),
    },
    {
        "name": "Empirical sWBGT Days (≥ 32°C)",
        "slug": "swbgt_empirical_days_ge_32",
        "var": "tas",
        "vars": ["tas", "hurs"],
        "value_col": "swbgt_empirical_days_ge_32_days",
        "units": "days",
        "compute": "swbgt_empirical_days_ge_threshold",
        "params": {"thresh_c": 32.0},
        "group": "temperature",
        "description": (
            "Number of days per year with Empirical sWBGT ≥ 32°C, computed from tas and "
            "hurs via vapour pressure as a simplified temperature-humidity-based "
            "WBGT-style estimate. It should be treated as an outdoor heat-stress "
            "screening indicator rather than a full open-sky WBGT calculation because it "
            "does not directly model solar radiation, wind speed, or black-globe "
            "temperature."
        ),
    },

    # --- Outdoor WBGT, Route B (CHG-0660) ---
    # Produced offline by tools.pipeline.publish_route_b_outdoor from the
    # validated Route B assembly, so source_type is 'external' and
    # is_climate_compute_metric() keeps them out of the climate pipeline.
    # Display-only under Heat Stress, like the eight existing WBGT/sWBGT
    # diagnostics: not scored in composite_heat_stress, no bundle weight,
    # and no colour_scale.json entry. The empirical metrics are NOT renamed
    # or removed here; retirement is a separate, explicit decision.
    {
        "name": "Outdoor WBGT Days (≥ 28°C, Route B)",
        "slug": "wbgt_outdoor_route_b_days_ge_28",
        "value_col": "wbgt_outdoor_route_b_days_ge_28_days",
        "units": "days",
        "group": "temperature",
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        # The master carries a per-slice count of contributing models, retained in the
        # bundle as provenance but never offered as a selectable statistic (CHG-0673).
        "retained_master_statistics": ("n_models",),
        # Per-unit provenance so a missing value can say why (CHG-0674).
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_route_b_outdoor --run "
            "--assembly-dir scratch/wbgt_route_b_national/assembly"
        ),
        "description": (
            "Number of days per year with outdoor WBGT ≥ 28°C. "
            "Outdoor Wet Bulb Globe Temperature reproducing CarbonPlan's shade formula from tas, tasmax and huss, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014, then adjusted for direct solar load using rsds and sfcWind. Unlike the empirical sWBGT screening indicator it does model solar radiation and wind. "
            "Counts are area-weighted cell exceedance days: each cell-day is thresholded, reduced annually per cell, then area-weighted, so a value may be fractional. It is not the count of days on which the district-average WBGT crossed the threshold, which is a different quantity. "
            "Complete cell-years only; an incomplete year is missing, not a low count. "
            "Produced offline by the Route B diagnostic chain, not by the climate compute pipeline, so it carries 18 complete-input models over historical 1990-2010 and SSP245/SSP585 2020-2080 rather than the empirical metrics' 22 models and wider year span. Coastal and insular units whose UHE reference support falls below the 0.95 area gate are missing, never zero."
        ),
    },
    {
        "name": "Outdoor WBGT Days (≥ 30°C, Route B)",
        "slug": "wbgt_outdoor_route_b_days_ge_30",
        "value_col": "wbgt_outdoor_route_b_days_ge_30_days",
        "units": "days",
        "group": "temperature",
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        # The master carries a per-slice count of contributing models, retained in the
        # bundle as provenance but never offered as a selectable statistic (CHG-0673).
        "retained_master_statistics": ("n_models",),
        # Per-unit provenance so a missing value can say why (CHG-0674).
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_route_b_outdoor --run "
            "--assembly-dir scratch/wbgt_route_b_national/assembly"
        ),
        "description": (
            "Number of days per year with outdoor WBGT ≥ 30°C. "
            "Outdoor Wet Bulb Globe Temperature reproducing CarbonPlan's shade formula from tas, tasmax and huss, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014, then adjusted for direct solar load using rsds and sfcWind. Unlike the empirical sWBGT screening indicator it does model solar radiation and wind. "
            "Counts are area-weighted cell exceedance days: each cell-day is thresholded, reduced annually per cell, then area-weighted, so a value may be fractional. It is not the count of days on which the district-average WBGT crossed the threshold, which is a different quantity. "
            "Complete cell-years only; an incomplete year is missing, not a low count. "
            "Produced offline by the Route B diagnostic chain, not by the climate compute pipeline, so it carries 18 complete-input models over historical 1990-2010 and SSP245/SSP585 2020-2080 rather than the empirical metrics' 22 models and wider year span. Coastal and insular units whose UHE reference support falls below the 0.95 area gate are missing, never zero."
        ),
    },
    {
        "name": "Outdoor WBGT Days (≥ 32°C, Route B)",
        "slug": "wbgt_outdoor_route_b_days_ge_32",
        "value_col": "wbgt_outdoor_route_b_days_ge_32_days",
        "units": "days",
        "group": "temperature",
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        # The master carries a per-slice count of contributing models, retained in the
        # bundle as provenance but never offered as a selectable statistic (CHG-0673).
        "retained_master_statistics": ("n_models",),
        # Per-unit provenance so a missing value can say why (CHG-0674).
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_route_b_outdoor --run "
            "--assembly-dir scratch/wbgt_route_b_national/assembly"
        ),
        "description": (
            "Number of days per year with outdoor WBGT ≥ 32°C. "
            "Outdoor Wet Bulb Globe Temperature reproducing CarbonPlan's shade formula from tas, tasmax and huss, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014, then adjusted for direct solar load using rsds and sfcWind. Unlike the empirical sWBGT screening indicator it does model solar radiation and wind. "
            "Counts are area-weighted cell exceedance days: each cell-day is thresholded, reduced annually per cell, then area-weighted, so a value may be fractional. It is not the count of days on which the district-average WBGT crossed the threshold, which is a different quantity. "
            "Complete cell-years only; an incomplete year is missing, not a low count. "
            "Produced offline by the Route B diagnostic chain, not by the climate compute pipeline, so it carries 18 complete-input models over historical 1990-2010 and SSP245/SSP585 2020-2080 rather than the empirical metrics' 22 models and wider year span. Coastal and insular units whose UHE reference support falls below the 0.95 area gate are missing, never zero."
        ),
    },
    {
        "name": "Outdoor WBGT (Annual Mean, Route B)",
        "slug": "wbgt_outdoor_route_b_annual_mean",
        "value_col": "wbgt_outdoor_route_b_annual_mean_C",
        "units": "°C",
        "group": "temperature",
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        # The master carries a per-slice count of contributing models, retained in the
        # bundle as provenance but never offered as a selectable statistic (CHG-0673).
        "retained_master_statistics": ("n_models",),
        # Per-unit provenance so a missing value can say why (CHG-0674).
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_route_b_outdoor --run "
            "--assembly-dir scratch/wbgt_route_b_national/assembly"
        ),
        "description": (
            "Annual mean outdoor WBGT (°C). "
            "Outdoor Wet Bulb Globe Temperature reproducing CarbonPlan's shade formula from tas, tasmax and huss, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014, then adjusted for direct solar load using rsds and sfcWind. Unlike the empirical sWBGT screening indicator it does model solar radiation and wind. "
            "The annual mean is the one estimand that commutes with area weighting, "
            "so cell-first and region-first aggregation give the same value. "
            "Produced offline by the Route B diagnostic chain, not by the climate compute pipeline, so it carries 18 complete-input models over historical 1990-2010 and SSP245/SSP585 2020-2080 rather than the empirical metrics' 22 models and wider year span. Coastal and insular units whose UHE reference support falls below the 0.95 area gate are missing, never zero."
        ),
    },
    {
        "name": "Outdoor WBGT (Annual Maximum, Route B)",
        "slug": "wbgt_outdoor_route_b_annual_max",
        "value_col": "wbgt_outdoor_route_b_annual_max_C",
        "units": "°C",
        "group": "temperature",
        "source_type": "external",
        "selection_mode": "scenario_period",
        "supports_yearly_trend": True,
        "supported_scenarios": ("historical", "ssp245", "ssp585"),
        "preferred_period_order": ("1990-2010", "2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
        # The master carries a per-slice count of contributing models, retained in the
        # bundle as provenance but never offered as a selectable statistic (CHG-0673).
        "retained_master_statistics": ("n_models",),
        # Per-unit provenance so a missing value can say why (CHG-0674).
        "retained_master_columns": ("support_coverage", "support_gap_kind", "exclusion_reason"),
        "admin_rebuild_command": (
            "python -m tools.pipeline.publish_route_b_outdoor --run "
            "--assembly-dir scratch/wbgt_route_b_national/assembly"
        ),
        "description": (
            "Annual maximum outdoor WBGT (°C), area-weighted across each unit's "
            "cell annual maxima. "
            "Outdoor Wet Bulb Globe Temperature reproducing CarbonPlan's shade formula from tas, tasmax and huss, bias-corrected per grid cell by additive quantile delta mapping against the UHE-Daily reference over 1985-2014, then adjusted for direct solar load using rsds and sfcWind. Unlike the empirical sWBGT screening indicator it does model solar radiation and wind. "
            "Maximum and spatial mean do not commute, so this is the area-weighted "
            "mean of per-cell annual peaks, not the peak of the unit's average day. "
            "Produced offline by the Route B diagnostic chain, not by the climate compute pipeline, so it carries 18 complete-input models over historical 1990-2010 and SSP245/SSP585 2020-2080 rather than the empirical metrics' 22 models and wider year span. Coastal and insular units whose UHE reference support falls below the 0.95 area gate are missing, never zero."
        ),
    },

    # --- Warm/Heat Spell Indices ---
    {
        "name": "Warm Spell Duration Index (WSDI)",
        "slug": "wsdi_warm_spell_days",
        "var": "tasmax",
        "value_col": "wsdi_days",
        "units": "days",
        "compute": "warm_spell_duration_index",
        "params": {
            "baseline_years": (1981, 2010),
            "percentile": 90,
            "window_days": 5,
            # Heat Risk v2: linear quantile + strict > per docs/heat_risk_methodology_v2.md
            "quantile_method": "linear",
            "exceed_ge": False,
            "smooth": None,
            "min_spell_days": 6,
            "direction": "above",
        },
        "group": "temperature",
        "description": (
            "Annual count of days contributing to warm spells, where a warm spell "
            "is ≥6 consecutive days with TX > 90th percentile. Climdex WSDI."
        ),
    },
    # {
    #     "name": "Consecutive Summer Days (TX > 30°C)",
    #     "slug": "tasmax_csd_gt30",
    #     "var": "tasmax",
    #     "value_col": "consec_summer_days_gt_30C",
    #     "units": "days",
    #     "compute": "longest_consecutive_run_above_threshold",
    #     "params": {"thresh_k": 30.0 + 273.15},
    #     "group": "temperature",
    #     "description": (
    #         "Maximum length of consecutive days when daily maximum temperature "
    #         "exceeds 30°C."
    #     ),
    # },
    # {
    #     "name": "Consecutive Summer Day Events (TX > 30°C)",
    #     "slug": "tasmax_csd_events_gt30",
    #     "var": "tasmax",
    #     "value_col": "csd_events_gt_30C",
    #     "units": "events",
    #     "compute": "consecutive_run_events_above_threshold",
    #     "params": {"thresh_k": 30.0 + 273.15, "min_event_days": 6},
    #     "group": "temperature",
    #     "description": (
    #         "Number of distinct spells of ≥6 consecutive days when daily maximum "
    #         "temperature exceeds 30°C."
    #     ),
    # },
    # {
    #     "name": "Heat Wave Duration Index (HWDI, #Days)",
    #     "slug": "hwdi_tasmax_plus5C",
    #     "var": "tasmax",
    #     "value_col": "hwdi_spell_days",
    #     "units": "days",
    #     "compute": "heatwave_duration_index",
    #     "params": {
    #         "baseline_years": (1981, 2010),
    #         "delta_c": 5.0,
    #         "abs_thresh_k": 313.15,
    #         "min_spell_days": 5,
    #     },
    #     "group": "temperature",
    #     "description": (
    #         "Total days inside heat-wave spells (≥5 consecutive days) where TX "
    #         "exceeds max(absolute threshold, baseline mean + 5°C), with the baseline "
    #         "mean computed from the historical reference period."
    #     ),
    # },
    {
        "name": "Heat Wave Frequency Index (HWFI, #Days)",
        "slug": "hwfi_tmean_90p",
        "var": "tas",
        "value_col": "hwfi_days_in_spells",
        "units": "days",
        "compute": "heatwave_frequency_percentile",
        "params": {
            "baseline_years": (1981, 2010),
            "pct": 90,
            "window_days": 5,
            # Heat Risk v2: linear quantile + strict > per docs/heat_risk_methodology_v2.md
            "quantile_method": "linear",
            "exceed_ge": False,
            "smooth": None,
            "min_spell_days": 5,
        },
        "group": "temperature",
        "description": (
            "Total days inside heat-wave spells, where spells are consecutive days "
            "with mean temperature above a 90th-percentile threshold calibrated from "
            "the baseline period (multi-year ETCCDI-style day-of-year thresholds)."
        ),
    },
    # {
    #     "name": "Heat Wave Duration Index (HWDI, #Events)",
    #     "slug": "hwdi_events_tasmax_plus5C",
    #     "var": "tasmax",
    #     "value_col": "hwdi_events_count",
    #     "units": "events",
    #     "compute": "heatwave_event_count",
    #     "params": {
    #         "baseline_years": (1981, 2010),
    #         "delta_c": 5.0,
    #         "abs_thresh_k": 313.15,
    #         "min_spell_days": 5,
    #     },
    #     "group": "temperature",
    #     "description": (
    #         "Number of distinct heat-wave spells per year where TX exceeds "
    #         "max(absolute threshold, baseline mean + 5°C) for ≥5 consecutive days."
    #     ),
    # },
    {
        "name": "Heat Wave Frequency (tasmax 90p, #Events)",
        "slug": "hwfi_events_tmean_90p",
        "var": "tasmax",
        "value_col": "hwfi_events_count",
        "units": "events",
        "compute": "heatwave_event_count_percentile",
        "params": {
            "baseline_years": (1981, 2010),
            "pct": 90,
            "window_days": 5,
            # Heat Risk v2: linear quantile + strict > per docs/heat_risk_methodology_v2.md
            # Slug name is historical; metric uses tasmax per IMD heatwave criteria.
            "quantile_method": "linear",
            "exceed_ge": False,
            "smooth": None,
            "min_spell_days": 5,
        },
        "group": "temperature",
        "description": (
            "Number of distinct heatwave spells per year, where spells are runs of "
            ">= 5 consecutive days with daily maximum temperature (tasmax) above a "
            "baseline-calibrated day-of-year 90th-percentile threshold (moving-window, "
            "multi-year baseline)."
        ),
    },
    # {
    #     "name": "Heatwave Intensity (mean exceedance)",
    #     "slug": "hwm_heatwave_magnitude",
    #     "var": "tasmax",
    #     "value_col": "hwm_mean_exceedance_C",
    #     "units": "°C above threshold",
    #     "compute": "heatwave_magnitude",
    #     "params": {
    #         "baseline_years": (1981, 2010),
    #         "pct": 90,
    #         "window_days": 5,
    #         "quantile_method": "nearest",
    #         "exceed_ge": True,
    #         "smooth": None,
    #         "min_spell_days": 5,
    #     },
    #     "group": "temperature",
    #     "description": (
    #         "Maximum mean exceedance (°C above threshold) across heatwave spells of "
    #         ">= 5 consecutive days, where the threshold is the baseline-calibrated "
    #         "day-of-year 90th-percentile (tasmax, moving-window, multi-year baseline)."
    #     ),
    # },
    {
        "name": "Heatwave Amplitude (peak day)",
        "slug": "hwa_heatwave_amplitude",
        "var": "tasmax",
        "value_col": "hwa_peak_temp_C",
        "units": "°C",
        "compute": "heatwave_amplitude",
        "params": {
            "baseline_years": (1981, 2010),
            "pct": 90,
            "window_days": 5,
            # Heat Risk v2: linear quantile + strict > per docs/heat_risk_methodology_v2.md
            "quantile_method": "linear",
            "exceed_ge": False,
            "smooth": None,
            "min_spell_days": 5,
        },
        "group": "temperature",
        "description": (
            "Peak daily maximum temperature (°C) within the hottest heatwave spell "
            "(the spell with the highest mean exceedance above the baseline DOY 90p "
            "threshold), using tasmax and >= 5-day spells."
        ),
    },    
    # --- Mean Temperature Indices ---
    # {
    #     "name": "Annual Max Temperature (Mean)",
    #     "slug": "tasmax_annual_mean",
    #     "var": "tasmax",
    #     "value_col": "annual_tasmax_mean_C",
    #     "units": "°C",
    #     "compute": "annual_mean",
    #     "params": {},
    #     "group": "temperature",
    #     "description": (
    #         "Annual mean of daily maximum temperature (°C). Climdex TXm."
    #     ),
    # },
    {
        "name": "Summer Max Temperature (MAM Mean)",
        "slug": "tasmax_summer_mean",
        "var": "tasmax",
        "value_col": "summer_tasmax_mean_C",
        "units": "°C",
        "compute": "seasonal_mean",
        "params": {"months": [3, 4, 5]},
        "group": "temperature",
        "description": (
            "Mean of daily maximum temperature during summer (March–May)."
        ),
    },
    {
        "name": "Annual Mean Temperature (TM Mean)",
        "slug": "tas_annual_mean",
        "var": "tas",
        "value_col": "annual_tas_mean_C",
        "units": "°C",
        "compute": "annual_mean",
        "params": {},
        "group": "temperature",
        "description": (
            "Annual mean of daily mean near-surface air temperature (°C). "
            "This is the mean daily mean temperature (TM)."
        ),
    },
    {
        "name": "Summer Mean Temperature (TM; MAM Mean)",
        "slug": "tas_summer_mean",
        "var": "tas",
        "value_col": "summer_tas_mean_C",
        "units": "°C",
        "compute": "seasonal_mean",
        "params": {"months": [3, 4, 5]},
        "group": "temperature",
        "description": (
            "Mean of daily mean temperature during summer (March–May). "
            "This is the seasonal TM mean."
        ),
    },
    {
        "name": "Winter Mean Temperature (TM; DJF Mean)",
        "slug": "tas_winter_mean",
        "rank_higher_is_worse": False,
        "var": "tas",
        "value_col": "winter_tas_mean_C",
        "units": "°C",
        "compute": "seasonal_mean",
        "params": {"months": [12, 1, 2]},
        "group": "temperature",
        "description": (
            "Mean of daily mean temperature during winter using the meteorological "
            "DJF window: December of the prior year combined with January–February of "
            "the current year. Direction: lower values indicate higher cold risk."
        ),
    },
    # {
    #     "name": "Annual Min Temperature (Mean)",
    #     "slug": "tasmin_annual_mean",
    #     "var": "tasmin",
    #     "value_col": "annual_tasmin_mean_C",
    #     "units": "°C",
    #     "compute": "annual_mean",
    #     "params": {},
    #     "group": "temperature",
    #     "description": (
    #         "Annual mean of daily minimum temperature (°C). Climdex TNm."
    #     ),
    # },
    {
        "name": "Winter Min Temperature (DJF Mean)",
        "slug": "tasmin_winter_mean",
        "rank_higher_is_worse": False,
        "var": "tasmin",
        "value_col": "winter_tasmin_mean_C",
        "units": "°C",
        "compute": "seasonal_mean",
        "params": {"months": [12, 1, 2]},
        "group": "temperature",
        "description": (
            "Mean of daily minimum temperature during winter using the meteorological "
            "DJF window: December of the prior year combined with January–February of "
            "the current year. Direction: lower values indicate higher cold risk."
        ),
    },
    {
        "name": "Winter Minimum Tmin (DJF Min TN)",
        "slug": "tasmin_winter_min",
        "rank_higher_is_worse": False,
        "var": "tasmin",
        "value_col": "winter_tasmin_min_C",
        "units": "°C",
        "compute": "seasonal_min",
        "params": {"months": [12, 1, 2]},
        "group": "temperature",
        "description": (
            "Minimum of daily minimum temperature during winter using the meteorological "
            "DJF window: December of the prior year combined with January–February of "
            "the current year. Captures the coldest winter night in the season. "
            "Direction: lower values indicate higher cold risk."
        ),
    },
    # =========================================================================
    # 2. COLD RISK INDICES
    # =========================================================================
    # {
    #     "name": "Icing Days (ID, TX < 0°C)",
    #     "slug": "id_icing_days",
    #     "var": "tasmax",
    #     "value_col": "icing_days",
    #     "units": "days",
    #     "compute": "count_days_below_threshold",
    #     "params": {"thresh_k": 0.0 + 273.15},
    #     "group": "temperature",
    #     "description": (
    #         "Number of days when daily maximum temperature is below 0°C. "
    #         "Climdex ID index. Indicates severe cold."
    #     ),
    # },
    {
        "name": "Cold Nights (TN <= 10°C)",
        "slug": "tnle10_cold_nights",
        "var": "tasmin",
        "value_col": "days_tn_le_10C",
        "units": "days",
        "compute": "count_days_le_threshold",
        "params": {"thresh_k": 10.0 + 273.15},
        "group": "temperature",
        "description": (
            "Number of days when daily minimum temperature is at or below 10°C. "
            "This workbook-aligned threshold captures cold nights relevant to plains and central India."
        ),
    },
    {
        "name": "Severe Cold Nights (TN <= 5°C)",
        "slug": "tnle5_severe_cold_nights",
        "var": "tasmin",
        "value_col": "days_tn_le_5C",
        "units": "days",
        "compute": "count_days_le_threshold",
        "params": {"thresh_k": 5.0 + 273.15},
        "group": "temperature",
        "description": (
            "Number of days when daily minimum temperature is at or below 5°C. "
            "This workbook-aligned threshold captures more severe night-time cold."
        ),
    },
    {
        "name": "Cold Days (TX <= 15°C)",
        "slug": "txle15_cold_days",
        "var": "tasmax",
        "value_col": "days_tx_le_15C",
        "units": "days",
        "compute": "count_days_le_threshold",
        "params": {"thresh_k": 15.0 + 273.15},
        "group": "temperature",
        "description": (
            "Number of days when daily maximum temperature is at or below 15°C. "
            "This workbook-aligned daytime cold metric strengthens the threshold-based cold group."
        ),
    },
    {
        "name": "Consecutive Cold Nights (TN <= 10°C)",
        "slug": "tnle10_consecutive_cold_nights",
        "var": "tasmin",
        "value_col": "tn_le_10C_consecutive_days",
        "units": "days",
        "compute": "longest_consecutive_run_le_threshold",
        "params": {"thresh_k": 10.0 + 273.15, "min_len": 1},
        "group": "temperature",
        "description": (
            "Maximum consecutive run length of nights when daily minimum temperature is at "
            "or below 10°C."
        ),
    },
    # {
    #     "name": "Very Cold Nights (TN < -2°C)",
    #     "slug": "tnltm2_very_cold_nights",
    #     "var": "tasmin",
    #     "value_col": "days_tn_lt_m2C",
    #     "units": "days",
    #     "compute": "count_days_below_threshold",
    #     "params": {"thresh_k": -2.0 + 273.15},
    #     "group": "temperature",
    #     "description": (
    #         "Number of days when daily minimum temperature is below -2°C. "
    #         "Climdex TNltm2 index."
    #     ),
    # },
    {
        "name": "Cold Spell Duration Index (CSDI)",
        "slug": "csdi_cold_spell_days",
        "var": "tasmin",
        "value_col": "csdi_days",
        "units": "days",
        "compute": "cold_spell_duration_index",
        "params": {
            "baseline_years": (1990, 2010),
            "percentile": 10,
            "window_days": 5,
            "quantile_method": "nearest",
            # ETCCDI canonical CSDI uses strict TN < p10 (exceed_ge=False).
            "exceed_ge": False,
            "smooth": None,
            "min_spell_days": 6,
            "direction": "below",
        },
        "group": "temperature",
        "description": (
            "Annual count of days contributing to cold spells, where a cold spell "
            "is ≥6 consecutive days with TN strictly below the 10th percentile threshold "
            "computed per calendar day from the baseline period (1990-2010). Climdex CSDI."
        ),
    },
    # =========================================================================
    # 3. PRECIPITATION / FLOOD-RELATED INDICES
    # =========================================================================
    
    # --- Precipitation Extremes ---
    {
        "name": "Maximum 1-day Precipitation (Rx1day)",
        "slug": "pr_max_1day_precip",
        "var": "pr",
        "value_col": "max_1day_precip_mm",
        "units": "mm",
        "compute": "rx1day",
        "params": {},
        "group": "rain",
        "description": (
            "Maximum precipitation recorded on any single day in the year. "
            "Climdex Rx1day index."
        ),
    },
    {
        "name": "Maximum 5-day Precipitation (Rx5day)",
        "slug": "pr_max_5day_precip",
        "var": "pr",
        "value_col": "max_5day_precip_mm",
        "units": "mm",
        "compute": "rx5day",
        "params": {},
        "group": "rain",
        "description": (
            "Maximum total precipitation over any consecutive 5-day period. "
            "Climdex Rx5day index."
        ),
    },

    # --- Precipitation Threshold Indices ---
    # {
    #     "name": "Heavy Precipitation Days (R10mm)",
    #     "slug": "pr_heavy_precip_days_gt10mm",
    #     "var": "pr",
    #     "value_col": "heavy_precip_days_gt_10mm",
    #     "units": "days",
    #     "compute": "count_rainy_days",
    #     "params": {"thresh_mm": 10.0},
    #     "group": "rain",
    #     "description": (
    #         "Number of days with precipitation ≥ 10mm. Climdex R10mm index."
    #     ),
    # },
    {
        "name": "Very Heavy Precipitation Days (R20mm)",
        "slug": "r20mm_very_heavy_precip_days",
        "var": "pr",
        "value_col": "r20mm_days",
        "units": "days",
        "compute": "count_rainy_days",
        "params": {"thresh_mm": 20.0, "exceed_ge": True},
        "group": "rain",
        "description": (
            "Number of days with precipitation ≥ 20mm. Climdex R20mm index."
        ),
    },
    # {
    #     "name": "Extreme Precipitation Days (PR > 25mm)",
    #     "slug": "pr_very_heavy_precip_days_gt25mm",
    #     "var": "pr",
    #     "value_col": "very_heavy_precip_days_gt_25mm",
    #     "units": "days",
    #     "compute": "count_rainy_days",
    #     "params": {"thresh_mm": 25.0},
    #     "group": "rain",
    #     "description": (
    #         "Number of days with precipitation exceeding 25mm."
    #     ),
    # },
    
    # --- Percentile-based Precipitation Indices ---
    {
        "name": "Very Wet Day Precipitation (R95p)",
        "slug": "r95p_very_wet_precip",
        "var": "pr",
        "value_col": "r95p_mm",
        "units": "mm",
        "compute": "percentile_precipitation_total",
        "params": {
            "percentile": 95,
            "baseline_years": (1981, 2010),
            "quantile_method": "nearest",
            # exceed_ge=True means include ties (>= threshold) for wet-day exceedance
            "exceed_ge": True,
            # ETCCDI wet-day threshold convention (mm/day)
            "wet_day_mm": 1.0,
        },
        "group": "rain",
        "description": (
            "Total precipitation from very wet days, defined as days with precipitation "
            "exceeding the 95th percentile of wet-day precipitation in the baseline period "
            "(ETCCDI R95p)."
        ),
    },
    {
        "name": "Extremely Wet Day Precipitation (R99p)",
        "slug": "r99p_extreme_wet_precip",
        "var": "pr",
        "value_col": "r99p_mm",
        "units": "mm",
        "compute": "percentile_precipitation_total",
        "params": {
            "percentile": 99,
            "baseline_years": (1981, 2010),
            "quantile_method": "nearest",
            "exceed_ge": True,
            "wet_day_mm": 1.0,
        },
        "group": "rain",
        "description": (
            "Total precipitation from extremely wet days, defined as days with precipitation "
            "exceeding the 99th percentile of wet-day precipitation in the baseline period "
            "(ETCCDI R99p)."
        ),
    },
    {
        "name": "Very Wet Day Contribution (R95pTOT)",
        "slug": "r95ptot_contribution_pct",
        "var": "pr",
        "value_col": "r95ptot_pct",
        "units": "%",
        "compute": "percentile_precipitation_contribution",
        "params": {
            "percentile": 95,
            "baseline_years": (1981, 2010),
            "quantile_method": "nearest",
            "exceed_ge": True,
            "wet_day_mm": 1.0,
        },
        "group": "rain",
        "description": (
            "Percentage of wet-day precipitation contributed by very wet days, where "
            "very wet days exceed the 95th percentile of baseline wet-day precipitation "
            "(ETCCDI R95pTOT)."
        ),
    },
    # {
    #     "name": "Extremely Wet Day Contribution (R99pTOT)",
    #     "slug": "r99ptot_contribution_pct",
    #     "var": "pr",
    #     "value_col": "r99ptot_pct",
    #     "units": "%",
    #     "compute": "percentile_precipitation_contribution",
    #     "params": {"percentile": 99, "baseline_years": (1981, 2010)},
    #     "group": "rain",
    #     "description": (
    #         "Percentage of total precipitation from extremely wet days (> 99th pctl). "
    #         "Climdex R99pTOT = 100 × R99p / PRCPTOT."
    #     ),
    # },
    
    # --- Wet/Dry Spell Indices ---
    {
        "name": "Consecutive Wet Days (CWD)",
        "slug": "cwd_consecutive_wet_days",
        "var": "pr",
        "value_col": "cwd_max_spell_len",
        "units": "days",
        "compute": "consecutive_wet_days",
        "params": {"wet_thresh_mm": 1.0},
        "group": "rain",
        "description": (
            "Maximum length of consecutive days with precipitation ≥ 1mm. "
            "Climdex CWD index."
        ),
    },
    # {
    #     "name": "Consecutive 5-day Precipitation Events (> 50mm)",
    #     "slug": "pr_5day_precip_events_gt50mm",
    #     "var": "pr",
    #     "value_col": "consec_5day_precip_events",
    #     "units": "events",
    #     "compute": "rx5day_events_over_threshold",
    #     "params": {"event_thresh_mm": 50.0},
    #     "group": "rain",
    #     "description": (
    #         "Number of 5-day periods where total precipitation exceeds 50mm."
    #     ),
    # },
    
    # =========================================================================
    # 4. DROUGHT / DRYNESS INDICES
    # =========================================================================
    {
        "name": "Consecutive Dry Days (CDD)",
        "slug": "pr_consecutive_dry_days_lt1mm",
        "var": "pr",
        "value_col": "consecutive_dry_days",
        "units": "days",
        "compute": "consecutive_dry_days",
        "params": {"dry_thresh_mm": 1.0},
        "group": "rain",
        "description": (
            "Maximum consecutive days with precipitation < 1mm. Climdex CDD index."
        ),
    },
    {
        "name": "Longest Monsoon Dry Spell (June-September)",
        "slug": "pr_jjas_consecutive_dry_days_lt1mm",
        "var": "pr",
        "value_col": "jjas_consecutive_dry_days",
        "units": "days",
        "compute": "seasonal_consecutive_dry_days",
        "params": {"dry_thresh_mm": 1.0, "months": [6, 7, 8, 9]},
        "group": "rain",
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "description": (
            "The longest run of days with under 1 mm of rain within 1 June to 30 September. A dry spell that began "
            "before June is counted from 1 June. June to September is not the main rainy season in Tamil Nadu. Models "
            "project more monsoon rain, so this changes little; that does not mean drought risk is unchanged."
        ),
    },
    {
        "name": "June-September Rainfall",
        "slug": "pr_jjas_total",
        "rank_higher_is_worse": False,
        "var": "pr",
        "value_col": "jjas_precip_total_mm",
        "units": "mm",
        "compute": "precipitation_total",
        "params": {"months": [6, 7, 8, 9]},
        "group": "rain",
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "description": (
            "Total rainfall from 1 June to 30 September, all days included. Lower is ranked as worse (less water). "
            "June to September is not the main rainy season in Tamil Nadu, where it brings about a third of the year's rain. "
            "Below observations in Goa, Arunachal Pradesh and Sikkim, above them in Mizoram and Manipur."
        ),
    },
    {
        "name": "Annual Rainfall",
        "slug": "pr_annual_total",
        "rank_higher_is_worse": False,
        "var": "pr",
        "value_col": "annual_precip_total_mm",
        "units": "mm",
        "compute": "precipitation_total",
        "params": {},
        "group": "rain",
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "description": (
            "Total rainfall in the year, all days included. Lower is ranked as worse (less water). Below observations in some "
            "wet hill and coastal states (Goa about half, Arunachal Pradesh and Sikkim about a third less) and above them in "
            "Mizoram and Manipur."
        ),
    },
    # {
    #     "name": "Consecutive Dry Day Events (> 5 days)",
    #     "slug": "pr_consecutive_dry_day_events_gt5",
    #     "var": "pr",
    #     "value_col": "consecutive_dry_day_events",
    #     "units": "events",
    #     "compute": "consecutive_dry_day_events",
    #     "params": {"dry_thresh_mm": 1.0, "min_event_days": 6},
    #     "group": "rain",
    #     "description": (
    #         "Number of dry spells lasting more than 5 consecutive days."
    #     ),
    # },
{
        "name": "Standardised Precipitation Index 3-month (SPI3)",
        "slug": "spi3_drought_index",
        "rank_higher_is_worse": False,
        "var": "pr",
        "value_col": "spi3_index",
        "units": "index",
        "compute": "standardised_precipitation_index",
        "params": {"scale_months": 3, "baseline_years": (1981, 2010)},
        "group": "rain",
        "description": (
            "3-month Standardised Precipitation Index. Measures short-term "
            "drought conditions. Climdex SPI."
        ),
    },
    {
        "name": "Standardised Precipitation Index 6-month (SPI6)",
        "slug": "spi6_drought_index",
        "rank_higher_is_worse": False,
        "var": "pr",
        "value_col": "spi6_index",
        "units": "index",
        "compute": "standardised_precipitation_index",
        "params": {"scale_months": 6, "baseline_years": (1981, 2010)},
        "group": "rain",
        "description": (
            "6-month Standardised Precipitation Index. Measures medium-term "
            "drought conditions. Climdex SPI."
        ),
    },
    {
        "name": "Standardised Precipitation Index 12-month (SPI12)",
        "slug": "spi12_drought_index",
        "rank_higher_is_worse": False,
        "var": "pr",
        "value_col": "spi12_index",
        "units": "index",
        "compute": "standardised_precipitation_index",
        "params": {"scale_months": 12, "baseline_years": (1981, 2010)},
        "group": "rain",
        "description": (
            "12-month Standardised Precipitation Index. Measures long-term "
            "drought conditions. Climdex SPI."
        ),
    },

    # ------------------------------------------------------------------
    # SPI persistence metrics: annual count of months crossing thresholds
    # (computed from monthly SPI using climate-indices adapter)
    # ------------------------------------------------------------------

    # SPI3 counts
    {
        "name": "SPI3: Count of months with SPI < -1 (moderate drought)",
        "slug": "spi3_count_months_lt_minus1",
        "var": "pr",
        "value_col": "spi3_months_lt_minus1",
        "units": "months",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 3,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_months_lt",
            "threshold": -1.0,
            "min_months_per_year": 9,
            "period_rollup": "period_mean",
            "min_years_per_period_fraction": 0.75,
            "min_baseline_years_per_calendar_month_fraction": 0.83,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": "Annual count of months with SPI3 below -1 (moderate meteorological drought persistence).",
    },
    {
        "name": "SPI3: Count of drought events with SPI < -1",
        "slug": "spi3_count_events_lt_minus1",
        "var": "pr",
        "value_col": "spi3_events_lt_minus1",
        "units": "events",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 3,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_events_lt",
            "threshold": -1.0,
            "min_months_per_year": 9,
            "min_event_months": 1,
            "period_rollup": "period_mean",
            "min_years_per_period_fraction": 0.75,
            "min_baseline_years_per_calendar_month_fraction": 0.83,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": "Annual count of contiguous SPI3 drought events below -1 (moderate seasonal drought episodes).",
    },
    {
        "name": "SPI3: Maximum drought spell length with SPI < -1",
        "slug": "spi3_max_spell_lt_minus1",
        "var": "pr",
        "value_col": "spi3_max_spell_lt_minus1",
        "periods_metric_col": "spi3_max_spell_lt_minus1",
        "units": "months",
        "rank_higher_is_worse": True,
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 3,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "max_spell_lt",
            "threshold": -1.0,
            "min_months_per_year": 9,
            "min_event_months": 1,
            "period_rollup": "period_max",
            "min_years_per_period_fraction": 0.75,
            "min_baseline_years_per_calendar_month_fraction": 0.83,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": "Longest within-year SPI3 drought spell below -1, rolled up by period maximum.",
    },
    {
        "name": "SPI3: Count of months with SPI < -2 (severe drought)",
        "slug": "spi3_count_months_lt_minus2",
        "var": "pr",
        "value_col": "spi3_months_lt_minus2",
        "units": "months",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 3,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_months_lt",
            "threshold": -2.0,
        },
        "group": "rain",
        "description": "Annual count of months with SPI3 below -2 (severe meteorological drought persistence).",
    },

    # SPI6 counts
    {
        "name": "SPI6: Count of months with SPI < -1 (moderate drought)",
        "slug": "spi6_count_months_lt_minus1",
        "var": "pr",
        "value_col": "spi6_months_lt_minus1",
        "units": "months",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 6,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_months_lt",
            "threshold": -1.0,
        },
        "group": "rain",
        "description": "Annual count of months with SPI6 below -1 (moderate meteorological drought persistence).",
    },
    {
        "name": "SPI6: Count of drought events with SPI < -1",
        "slug": "spi6_count_events_lt_minus1",
        "var": "pr",
        "value_col": "spi6_events_lt_minus1",
        "units": "events",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 6,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_events_lt",
            "threshold": -1.0,
            "min_months_per_year": 9,
            "min_event_months": 1,
            "period_rollup": "period_mean",
            "min_years_per_period_fraction": 0.75,
            "min_baseline_years_per_calendar_month_fraction": 0.83,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": "Annual count of contiguous SPI6 drought events below -1 (meteorological drought episodes).",
    },
    {
        "name": "SPI6: Maximum drought spell length with SPI < -1",
        "slug": "spi6_max_spell_lt_minus1",
        "var": "pr",
        "value_col": "spi6_max_spell_lt_minus1",
        "periods_metric_col": "spi6_max_spell_lt_minus1",
        "units": "months",
        "rank_higher_is_worse": True,
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 6,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "max_spell_lt",
            "threshold": -1.0,
            "min_months_per_year": 9,
            "min_event_months": 1,
            "period_rollup": "period_max",
            "min_years_per_period_fraction": 0.75,
            "min_baseline_years_per_calendar_month_fraction": 0.83,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": "Longest within-year SPI6 drought spell below -1, rolled up by period maximum.",
    },
    {
        "name": "SPI6: Count of months with SPI < -2 (severe drought)",
        "slug": "spi6_count_months_lt_minus2",
        "var": "pr",
        "value_col": "spi6_months_lt_minus2",
        "units": "months",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 6,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_months_lt",
            "threshold": -2.0,
        },
        "group": "rain",
        "description": "Annual count of months with SPI6 below -2 (severe meteorological drought persistence).",
    },

    # SPI12 counts
    {
        "name": "SPI12: Count of months with SPI < -1 (moderate drought)",
        "slug": "spi12_count_months_lt_minus1",
        "var": "pr",
        "value_col": "spi12_months_lt_minus1",
        "units": "months",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 12,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_months_lt",
            "threshold": -1.0,
        },
        "group": "rain",
        "description": "Annual count of months with SPI12 below -1 (moderate long-term drought persistence).",
    },
    {
        "name": "SPI12: Count of drought events with SPI < -1",
        "slug": "spi12_count_events_lt_minus1",
        "var": "pr",
        "value_col": "spi12_events_lt_minus1",
        "units": "events",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 12,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_events_lt",
            "threshold": -1.0,
            "min_months_per_year": 9,
            "min_event_months": 1,
            "period_rollup": "period_mean",
            "min_years_per_period_fraction": 0.75,
            "min_baseline_years_per_calendar_month_fraction": 0.83,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": "Annual count of contiguous SPI12 drought events below -1 (long-term drought episodes).",
    },
    {
        "name": "SPI12: Maximum drought spell length with SPI < -1",
        "slug": "spi12_max_spell_lt_minus1",
        "var": "pr",
        "value_col": "spi12_max_spell_lt_minus1",
        "periods_metric_col": "spi12_max_spell_lt_minus1",
        "units": "months",
        "rank_higher_is_worse": True,
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 12,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "max_spell_lt",
            "threshold": -1.0,
            "min_months_per_year": 9,
            "min_event_months": 1,
            "period_rollup": "period_max",
            "min_years_per_period_fraction": 0.75,
            "min_baseline_years_per_calendar_month_fraction": 0.83,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": "Longest within-year SPI12 drought spell below -1, rolled up by period maximum.",
    },
    {
        "name": "SPI12: Count of months with SPI < -2 (severe drought)",
        "slug": "spi12_count_months_lt_minus2",
        "var": "pr",
        "value_col": "spi12_months_lt_minus2",
        "units": "months",
        "compute": "standardised_precipitation_index",
        "params": {
            "scale_months": 12,
            "baseline_years": (1981, 2010),
            "annual_aggregation": "count_months_lt",
            "threshold": -2.0,
        },
        "group": "rain",
        "description": "Annual count of months with SPI12 below -2 (severe long-term drought persistence).",
    },
    {
        "name": "Aridity Index (P/PET)",
        "slug": "aridity_index_p_over_pet",
        "vars": ["pr", "tasmax", "tasmin"],
        "value_col": "aridity_index_p_over_pet",
        "periods_metric_col": "aridity_index_p_over_pet",
        "units": "ratio",
        # Higher P/PET is a wetter place, so a high value is a LOW drought risk.
        # This is the same orientation SPI carries and the frozen ruler inverts.
        "rank_higher_is_worse": False,
        "compute": "aridity_index_p_over_pet",
        "params": {
            "min_daily_coverage": 0.90,
            "min_months_per_year": 12,
            "period_rollup": "period_mean",
            "min_years_per_period_fraction": 0.75,
            "min_polygon_cell_weight_fraction": 0.50,
        },
        "group": "rain",
        "description": (
            "Annual precipitation divided by annual potential evapotranspiration: water supply "
            "against atmospheric demand. PET is Hargreaves-Samani (FAO-56 eq. 52), which needs "
            "only daily tasmax, tasmin and latitude and is the FAO-recommended estimator when "
            "wind, humidity and measured radiation are unavailable. The UNEP/FAO drylands classes "
            "are fixed physical thresholds -- hyper-arid below 0.05, arid 0.05-0.20, semi-arid "
            "0.20-0.50, dry sub-humid 0.50-0.65 -- so the index is absolute rather than referenced "
            "to each unit's own baseline. Unlike CDD it separates aridity from seasonality: a "
            "sharply seasonal but adequately watered regime scores far from a true desert. "
            "Computed grid-first, then area-weighted to admin units. Requires tasmax/tasmin, so "
            "the ensemble is 21 models rather than the 24 available for precipitation-only "
            "metrics."
        ),
    },
    # {
    #     "name": "Standardised Precip-Evapotranspiration Index 3-month (SPEI3)",
    #     "slug": "spei3_drought_index",
    #     "var": "pr",  # Also requires tasmax/tasmin for ET calculation
    #     "value_col": "spei3_index",
    #     "units": "index",
    #     "compute": "standardised_precipitation_evapotranspiration_index",
    #     "params": {"scale_months": 3, "baseline_years": (1981, 2010)},
    #     "group": "rain",
    #     "description": (
    #         "3-month SPEI incorporating evapotranspiration. More comprehensive "
    #         "drought measure than SPI. Climdex SPEI."
    #     ),
    # },
    # {
    #     "name": "Standardised Precip-Evapotranspiration Index 6-month (SPEI6)",
    #     "slug": "spei6_drought_index",
    #     "var": "pr",
    #     "value_col": "spei6_index",
    #     "units": "index",
    #     "compute": "standardised_precipitation_evapotranspiration_index",
    #     "params": {"scale_months": 6, "baseline_years": (1981, 2010)},
    #     "group": "rain",
    #     "description": (
    #         "6-month SPEI incorporating evapotranspiration. Climdex SPEI."
    #     ),
    # },
    # {
    #     "name": "Standardised Precip-Evapotranspiration Index 12-month (SPEI12)",
    #     "slug": "spei12_drought_index",
    #     "var": "pr",
    #     "value_col": "spei12_index",
    #     "units": "index",
    #     "compute": "standardised_precipitation_evapotranspiration_index",
    #     "params": {"scale_months": 12, "baseline_years": (1981, 2010)},
    #     "group": "rain",
    #     "description": (
    #         "12-month SPEI incorporating evapotranspiration. Climdex SPEI."
    #     ),
    # },
]

# Dashboard-only source-backed metrics that do not participate in the climate
# compute pipeline. These still use the same wide-master contract so the app can
# treat them like first-class metrics.
DASHBOARD_ONLY_METRICS_RAW: list[dict[str, Any]] = [
    {
        "name": "Total Population",
        "slug": "population_total",
        "label": "Total Population",
        "group": "other",
        "value_col": "population_total",
        "periods_metric_col": "population_total",
        "units": "people",
        "description": (
            "2025 population totals aggregated from the 1 km population raster onto "
            "canonical district and block units."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_population_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Population Density",
        "slug": "population_density",
        "label": "Population Density",
        "group": "other",
        "value_col": "population_density",
        "periods_metric_col": "population_density",
        "units": "people/km2",
        "description": (
            "2025 population density derived from raster-aggregated population totals "
            "and canonical district/block polygon area."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_population_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Population Aged 65+",
        "slug": "population_age_65plus_count",
        "label": "Population Aged 65+",
        "group": "other",
        "value_col": "population_age_65plus_count",
        "periods_metric_col": "population_age_65plus_count",
        "units": "people",
        "description": (
            "2025 population aged 65 and over, summed from WorldPop age-sex bands. WorldPop applies one State-level age proportion to every grid cell, so this carries no sub-state variation and must not drive a district or block map fill."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_worldpop_agesex_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Population Aged 65+ Share",
        "slug": "population_age_65plus_share_pct",
        "label": "Population Aged 65+ Share",
        "group": "other",
        "value_col": "population_age_65plus_share_pct",
        "periods_metric_col": "population_age_65plus_share_pct",
        "units": "percent",
        "description": (
            "Percent of 2025 population aged 65 and over. WorldPop applies one State-level age proportion to every grid cell, so this carries no sub-state variation and must not drive a district or block map fill."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_worldpop_agesex_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Population Under 5",
        "slug": "population_age_under5_count",
        "label": "Population Under 5",
        "group": "other",
        "value_col": "population_age_under5_count",
        "periods_metric_col": "population_age_under5_count",
        "units": "people",
        "description": (
            "2025 population under 5 years, summed from WorldPop age-sex bands. WorldPop applies one State-level age proportion to every grid cell, so this carries no sub-state variation and must not drive a district or block map fill."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_worldpop_agesex_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Population Under 5 Share",
        "slug": "population_age_under5_share_pct",
        "label": "Population Under 5 Share",
        "group": "other",
        "value_col": "population_age_under5_share_pct",
        "periods_metric_col": "population_age_under5_share_pct",
        "units": "percent",
        "description": (
            "Percent of 2025 population under 5 years. WorldPop applies one State-level age proportion to every grid cell, so this carries no sub-state variation and must not drive a district or block map fill."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_worldpop_agesex_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Cropland Area (LGRIP30)",
        "slug": "lgrip_cropland_area_km2",
        "label": "Cropland Area (LGRIP30)",
        "group": "other",
        "value_col": "lgrip_cropland_area_km2",
        "periods_metric_col": "lgrip_cropland_area_km2",
        "units": "km2",
        "description": (
            "Cropland extent from LGRIP30 V001 (irrigated plus rainfed classes), 30 m Landsat-derived, nominal 2015. DOI 10.5067/Community/LGRIP/LGRIP30.001."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_lgrip_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Cropland Share (LGRIP30)",
        "slug": "lgrip_cropland_share_pct",
        "label": "Cropland Share (LGRIP30)",
        "group": "other",
        "value_col": "lgrip_cropland_share_pct",
        "periods_metric_col": "lgrip_cropland_share_pct",
        "units": "percent",
        "description": (
            "Cropland extent as a percent of full unit area in EPSG:6933, from LGRIP30 V001. Attributable replacement candidate for lulc_agri_share_pct (BL-0027)."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_lgrip_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Permanent Surface Water Area",
        "slug": "surface_water_permanent_area_km2",
        "label": "Permanent Surface Water Area",
        "group": "other",
        "value_col": "surface_water_permanent_area_km2",
        "periods_metric_col": "surface_water_permanent_area_km2",
        "units": "km2",
        "description": (
            "Inland water present in at least 75 percent of valid observations, from JRC Global Surface Water v1.4 occurrence (1984-2021, 30 m). Marine water is removed by a connectivity mask; see tools/geodata/build_gsw_admin_masters.py."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_gsw_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Permanent Surface Water Share",
        "slug": "surface_water_permanent_share_pct",
        "label": "Permanent Surface Water Share",
        "group": "other",
        "value_col": "surface_water_permanent_share_pct",
        "periods_metric_col": "surface_water_permanent_share_pct",
        "units": "percent",
        "description": (
            "Permanent inland water as a percent of full unit area in EPSG:6933, from JRC Global Surface Water v1.4 occurrence. The 75 percent occurrence threshold is a stated choice, not a product definition."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_gsw_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Seasonal Surface Water Area",
        "slug": "surface_water_seasonal_area_km2",
        "label": "Seasonal Surface Water Area",
        "group": "other",
        "value_col": "surface_water_seasonal_area_km2",
        "periods_metric_col": "surface_water_seasonal_area_km2",
        "units": "km2",
        "description": (
            "Inland water present in 25 to 74 percent of valid observations, from JRC Global Surface Water v1.4 occurrence. Captures monsoon-filled tanks, floodplain and salt marsh such as the Rann of Kachchh."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_gsw_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Seasonal Surface Water Share",
        "slug": "surface_water_seasonal_share_pct",
        "label": "Seasonal Surface Water Share",
        "group": "other",
        "value_col": "surface_water_seasonal_share_pct",
        "periods_metric_col": "surface_water_seasonal_share_pct",
        "units": "percent",
        "description": (
            "Seasonal inland water as a percent of full unit area in EPSG:6933, from JRC Global Surface Water v1.4 occurrence."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_gsw_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Built-up Area",
        "slug": "built_up_area_km2",
        "label": "Built-up Area",
        "group": "other",
        "value_col": "built_up_area_km2",
        "periods_metric_col": "built_up_area_km2",
        "units": "km2",
        "description": (
            "Current built-up surface area aggregated from the cleaned India built-surface "
            "raster onto canonical district and block units. Source zero values are valid "
            "no-built-up cells; 65535 is excluded as invalid/background."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_built_up_area_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Built-up Area Share",
        "slug": "built_up_area_share_pct",
        "label": "Built-up Area Share",
        "group": "other",
        "value_col": "built_up_area_share_pct",
        "periods_metric_col": "built_up_area_share_pct",
        "units": "%",
        "description": (
            "Current built-up area as a share of full polygon area in EPSG:6933. "
            "Raster-supported denominators are emitted only as QA and do not replace "
            "the canonical geometry-based share."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_built_up_area_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Agricultural LULC Area",
        "slug": "lulc_agri_area_km2",
        "label": "Agricultural LULC Area",
        "group": "other",
        "value_col": "lulc_agri_area_km2",
        "periods_metric_col": "lulc_agri_area_km2",
        "units": "km2",
        "description": (
            "Current agricultural land-cover area aggregated from the binary "
            "LULC_2_Agri.tif raster onto canonical district and block units. "
            "Only value 1 is interpreted as agricultural LULC; value 0 is "
            "nodata/background."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_lulc_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Agricultural LULC Share",
        "slug": "lulc_agri_share_pct",
        "label": "Agricultural LULC Share",
        "group": "other",
        "value_col": "lulc_agri_share_pct",
        "periods_metric_col": "lulc_agri_share_pct",
        "units": "%",
        "description": (
            "Current agricultural LULC area as a share of full polygon area in "
            "EPSG:6933. Higher ranks indicate higher exposed agricultural "
            "land-cover share for climate-risk screening."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_lulc_admin_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    *[
        {
            "name": label,
            "slug": slug,
            "label": label,
            "group": "other",
            "value_col": slug,
            "periods_metric_col": slug,
            "units": units,
            "description": (
                "2019-2021 rural facilities snapshot assigned to canonical blocks and "
                "rolled up to districts. Higher ranks indicate higher facility "
                "exposure/concentration, not service adequacy."
            ),
            "source_type": "external",
            "supports_yearly_trend": False,
            "selection_mode": "static_snapshot",
            "fixed_scenario": "snapshot",
            "fixed_period": "2019-2021",
            "supported_statistics": ("mean",),
            "supports_baseline_comparison": False,
            "supports_scenario_comparison": False,
            "admin_rebuild_command": "python -m tools.geodata.build_rural_facilities_admin_masters --overwrite",
            "supported_scenarios": ("snapshot",),
            "preferred_period_order": ("2019-2021",),
            "supported_spatial_families": ("admin",),
            "supported_levels": ("district", "block"),
            "rank_higher_is_worse": True,
        }
        for slug, label, units in (
            ("rural_facilities_total_count", "Total Rural Facilities", "facilities"),
            ("rural_facilities_agro_count", "Agro Infrastructure Facilities", "facilities"),
            ("rural_facilities_education_count", "Education Infrastructure Facilities", "facilities"),
            ("rural_facilities_health_count", "Health Infrastructure Facilities", "facilities"),
            ("rural_facilities_service_count", "Service Infrastructure Facilities", "facilities"),
            ("rural_facilities_total_count_per_100k", "Total Rural Facilities per 100k People", "facilities/100k people"),
            ("rural_facilities_agro_count_per_100k", "Agro Infrastructure Facilities per 100k People", "facilities/100k people"),
            ("rural_facilities_education_count_per_100k", "Education Infrastructure Facilities per 100k People", "facilities/100k people"),
            ("rural_facilities_health_count_per_100k", "Health Infrastructure Facilities per 100k People", "facilities/100k people"),
            ("rural_facilities_service_count_per_100k", "Service Infrastructure Facilities per 100k People", "facilities/100k people"),
        )
    ],
    {
        "name": "Stage of Ground Water Extraction",
        "slug": "gw_stage_extraction_pct",
        "label": "Stage of Ground Water Extraction",
        "group": "water",
        "value_col": "gw_stage_extraction_pct",
        "periods_metric_col": "gw_stage_extraction_pct",
        "units": "%",
        "description": (
            "2024-2025 GEC district snapshot of total stage of groundwater extraction."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2024-2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_groundwater_district_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2024-2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district",),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Net Annual Ground Water Availability for Future Use",
        "slug": "gw_future_availability_ham",
        "label": "Net Annual Ground Water Availability for Future Use",
        "group": "water",
        "value_col": "gw_future_availability_ham",
        "periods_metric_col": "gw_future_availability_ham",
        "units": "ham",
        "description": (
            "2024-2025 GEC district snapshot of net annual groundwater availability for future use."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2024-2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_groundwater_district_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2024-2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district",),
        "rank_higher_is_worse": False,
    },
    {
        "name": "Annual Extractable Ground Water Resource",
        "slug": "gw_extractable_resource_ham",
        "label": "Annual Extractable Ground Water Resource",
        "group": "water",
        "value_col": "gw_extractable_resource_ham",
        "periods_metric_col": "gw_extractable_resource_ham",
        "units": "ham",
        "description": (
            "2024-2025 GEC district snapshot of annual extractable groundwater resource."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2024-2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_groundwater_district_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2024-2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district",),
        "rank_higher_is_worse": False,
    },
    {
        "name": "Ground Water Extraction for All Uses",
        "slug": "gw_total_extraction_ham",
        "label": "Ground Water Extraction for All Uses",
        "group": "water",
        "value_col": "gw_total_extraction_ham",
        "periods_metric_col": "gw_total_extraction_ham",
        "units": "ha.m",
        "description": (
            "2024-2025 GEC district snapshot of total groundwater extraction for all uses."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "2024-2025",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.geodata.build_groundwater_district_masters --overwrite",
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("2024-2025",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district",),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Flood Severity Index (RP-100)",
        "slug": "jrc_flood_depth_index_rp100",
        "label": "Flood Severity Index (RP-100)",
        "group": "water",
        "value_col": "jrc_flood_depth_index_rp100",
        "periods_metric_col": "jrc_flood_depth_index_rp100",
        "units": "severity class (1-5)",
        "display_units": "",
        "class_labels": SEVERITY_CLASS_LABELS,
        "class_display_mode": "label_with_score",
        "description": (
            "Ordinal severity class derived from RP-100 JRC flood depth "
            "and RP-100 flood extent using a fixed 5x5 depth-by-extent scoring matrix. "
            "Depth uses flooded-cell p95 block depth and flooded-area-weighted district "
            "depth; extent uses the share of total polygon area covered by positive "
            "modeled depth. Class 1 is VeryLow and class 5 is Extreme. This is an "
            "externally sourced snapshot severity index, not a climate scenario projection."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard jrc-flood-depth --state <STATE> "
            "--source-dir <JRC_DIR> --assume-units m --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "RP-100 Flood Extent",
        "slug": "jrc_flood_extent_rp100",
        "label": "RP-100 Flood Extent",
        "group": "water",
        "value_col": "jrc_flood_extent_rp100",
        "periods_metric_col": "jrc_flood_extent_rp100",
        "units": "fraction",
        "display_units": "%",
        "display_scale": 100.0,
        "description": (
            "JRC RP-100 flood extent, defined as the share of total polygon "
            "area covered by positive modeled flood depth. Block and district values are "
            "both based on total polygon area, while raster-supported area is retained as QA."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard jrc-flood-depth --state <STATE> "
            "--source-dir <JRC_DIR> --assume-units m --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "RP-10 Flood Depth",
        "slug": "jrc_flood_depth_rp10",
        "label": "RP-10 Flood Depth",
        "group": "water",
        "value_col": "jrc_flood_depth_rp10",
        "periods_metric_col": "jrc_flood_depth_rp10",
        "units": "m",
        "description": (
            "JRC flood-depth snapshot for the 10-year return period. "
            "Block values use flooded-cell p95 depth and district values use flooded-area-"
            "weighted means of child block flooded-cell p95 depth. This is an externally "
            "sourced inundation layer, not a climate scenario projection."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard jrc-flood-depth --state <STATE> "
            "--source-dir <JRC_DIR> --assume-units m --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "RP-50 Flood Depth",
        "slug": "jrc_flood_depth_rp50",
        "label": "RP-50 Flood Depth",
        "group": "water",
        "value_col": "jrc_flood_depth_rp50",
        "periods_metric_col": "jrc_flood_depth_rp50",
        "units": "m",
        "description": (
            "JRC flood-depth snapshot for the 50-year return period. "
            "Block values use flooded-cell p95 depth and district values use flooded-area-"
            "weighted means of child block flooded-cell p95 depth. This is an externally "
            "sourced inundation layer, not a climate scenario projection."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard jrc-flood-depth --state <STATE> "
            "--source-dir <JRC_DIR> --assume-units m --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "RP-100 Flood Depth",
        "slug": "jrc_flood_depth_rp100",
        "label": "RP-100 Flood Depth",
        "group": "water",
        "value_col": "jrc_flood_depth_rp100",
        "periods_metric_col": "jrc_flood_depth_rp100",
        "units": "m",
        "description": (
            "JRC flood-depth snapshot for the 100-year return period. "
            "Block values use flooded-cell p95 depth and district values use flooded-area-"
            "weighted means of child block flooded-cell p95 depth. This is an externally "
            "sourced inundation layer, not a climate scenario projection."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard jrc-flood-depth --state <STATE> "
            "--source-dir <JRC_DIR> --assume-units m --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "RP-500 Flood Depth",
        "slug": "jrc_flood_depth_rp500",
        "label": "RP-500 Flood Depth",
        "group": "water",
        "value_col": "jrc_flood_depth_rp500",
        "periods_metric_col": "jrc_flood_depth_rp500",
        "units": "m",
        "description": (
            "JRC flood-depth snapshot for the 500-year return period. "
            "Block values use flooded-cell p95 depth and district values use flooded-area-"
            "weighted means of child block flooded-cell p95 depth. This is an externally "
            "sourced inundation layer, not a climate scenario projection."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard jrc-flood-depth --state <STATE> "
            "--source-dir <JRC_DIR> --assume-units m --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Very Wet Day Precipitation Interannual Variability (R95p CV)",
        "slug": "r95p_interannual_variability",
        "label": "Very Wet Day Precipitation Interannual Variability (R95p CV)",
        "group": "rain",
        "value_col": "r95p_interannual_variability",
        "periods_metric_col": "r95p_interannual_variability",
        "units": "ratio",
        "display_units": "ratio",
        "display_scale": 1.0,
        "description": (
            "Coefficient of variation of annual R95p values within the selected future period, "
            "computed for each climate model and summarised as the ensemble mean or median "
            "(CHG-1041); used as the hydropower-sector variability input."
        ),
        "source_type": "derived",
        "supports_yearly_trend": False,
        "selection_mode": "scenario_period",
        "supported_statistics": ("mean", "median"),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": "python -m tools.pipeline.build_r95p_interannual_variability",
        "supported_scenarios": ("ssp245", "ssp585"),
        "preferred_period_order": ("2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "supported_admin_states": (),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Per-Capita Water Scarcity (2025)",
        "slug": "water_scarcity_percapita",
        "label": "Per-Capita Water Scarcity (2025)",
        "group": "water",
        "value_col": "water_scarcity_percapita",
        "periods_metric_col": "water_scarcity_percapita",
        "units": "scarcity class (1-4)",
        "display_units": "",
        "class_labels": WATER_SCARCITY_CLASS_LABELS,
        "class_display_mode": "label_with_score",
        "description": (
            "Present-day (2025) per-capita water-availability scarcity class from the "
            "NITI Aayog ICED district dataset. Ordinal 1-4 (1=No Stress, 2=Stress, "
            "3=Scarcity, 4=Absolute scarcity), where higher is worse. Externally sourced "
            "district snapshot, not a climate scenario projection."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard water-availability --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district",),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Per-Capita Water Scarcity (2050 projection)",
        "slug": "water_scarcity_percapita_2050",
        "label": "Per-Capita Water Scarcity (2050 projection)",
        "group": "water",
        "value_col": "water_scarcity_percapita_2050",
        "periods_metric_col": "water_scarcity_percapita_2050",
        "units": "scarcity class (1-4)",
        "display_units": "",
        "class_labels": WATER_SCARCITY_CLASS_LABELS,
        "class_display_mode": "label_with_score",
        "description": (
            "Projected 2050 per-capita water-availability scarcity class from the NITI "
            "Aayog ICED district dataset. Same ordinal 1-4 encoding as the 2025 class; "
            "the projection is monotone (every district stays the same or worsens). "
            "Carried as an inline attribute alongside the scored 2025 headline."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard water-availability --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district",),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Water Scarcity Deterioration (2025->2050)",
        "slug": "water_scarcity_deterioration_2050",
        "label": "Water Scarcity Deterioration (2025->2050)",
        "group": "water",
        "value_col": "water_scarcity_deterioration_2050",
        "periods_metric_col": "water_scarcity_deterioration_2050",
        "units": "class steps (0-3)",
        "display_units": "",
        "class_labels": WATER_DETERIORATION_LABELS,
        "class_display_mode": "label_only",
        "description": (
            "Projected worsening of the per-capita water-scarcity class from 2025 to 2050, "
            "expressed as the number of class steps (0=No change to 3=Worsens by 3 classes). "
            "This is a delta of ordinal class steps, NOT a scarcity class, so it uses its own "
            "delta labels and renders label-only. Carried as an inline attribute."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "static_snapshot",
        "fixed_scenario": "snapshot",
        "fixed_period": "Current",
        "supported_statistics": ("mean",),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": False,
        "admin_rebuild_command": (
            "python -m tools.runs.prepare_dashboard water-availability --overwrite"
        ),
        "supported_scenarios": ("snapshot",),
        "preferred_period_order": ("Current",),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district",),
        "rank_higher_is_worse": True,
    },
    {
        "name": "Relative Sea-Level Change",
        "slug": "relative_sea_level_change_mm",
        "label": "Relative Sea-Level Change",
        "group": "water",
        "value_col": "relative_sea_level_change_mm",
        "periods_metric_col": "relative_sea_level_change_mm",
        "units": "mm",
        "description": (
            "IPCC AR6 total relative sea-level change (medium confidence, median q50 "
            "projection), in mm relative to the AR6 1995-2014 reference period, so every "
            "value is already a change. Period labels carry single AR6 years, not 20-year "
            "averages: 2020-2040 = 2030, 2040-2060 = 2050, 2060-2080 = 2070. Only coastal "
            "units (within 1 km of the Natural Earth 1:10m coastline) carry values; inland "
            "units are blank, not zero. Mean and median summarise the AR6 grid interpolated "
            "to coastline points sampled every ~5 km within the unit; they are NOT model "
            "ensemble statistics or AR6 uncertainty quantiles. This is sea-level change at "
            "the coast, not an inundation depth or flood extent. Externally processed and "
            "published directly to processed_optimised."
        ),
        "source_type": "external",
        "supports_yearly_trend": False,
        "selection_mode": "scenario_period",
        "supported_statistics": ("mean", "median"),
        "supports_baseline_comparison": False,
        "supports_scenario_comparison": True,
        "supported_scenarios": ("ssp245", "ssp585"),
        "preferred_period_order": ("2020-2040", "2040-2060", "2060-2080"),
        "supported_spatial_families": ("admin",),
        "supported_levels": ("district", "block"),
        "rank_higher_is_worse": True,
    },
]

ALL_METRICS_RAW: list[dict[str, Any]] = PIPELINE_METRICS_RAW + DASHBOARD_ONLY_METRICS_RAW
PIPELINE_SLUGS: set[str] = {str(m.get("slug", "")).strip() for m in PIPELINE_METRICS_RAW if str(m.get("slug", "")).strip()}

# Typed views derived from metric registries
PIPELINE_METRICS: list[MetricSpec] = [MetricSpec.from_pipeline_dict(m) for m in PIPELINE_METRICS_RAW]
METRICS_BY_SLUG: dict[str, MetricSpec] = build_registry_from_pipeline(ALL_METRICS_RAW)


def get_metric_spec(slug: str) -> Optional[MetricSpec]:
    """Return the MetricSpec for ``slug``, or ``None`` if unknown."""
    return METRICS_BY_SLUG.get(slug)


def is_climate_compute_metric(spec: Optional[MetricSpec]) -> bool:
    """Return True when a metric enters the climate-compute pipeline.

    A positive compute contract: only pipeline-sourced, scenario/period metrics
    are computed by the climate pipeline. Externally sourced snapshots (JRC flood,
    groundwater, water scarcity, ...) are excluded even when they surface under the
    Climate Hazards pillar. Accepts ``None`` (unknown slug -> not climate-compute)
    so callers can compose ``is_climate_compute_metric(get_metric_spec(slug))``.
    """
    return bool(spec) and spec.source_type == "pipeline" and spec.selection_mode == "scenario_period"


# -----------------------------------------------------------------------------
# DASHBOARD TAXONOMY
# -----------------------------------------------------------------------------
# The dashboard now uses:
#   Assessment pillar -> Domain -> Metric
#
# The older bundle terminology is kept as a compatibility alias because portfolio,
# exports, and some helper functions still reference "bundles".

# Retained in the offline registry for artifact compatibility, excluded from all
# dashboard variables and metric selection (CHG-0705).
DASHBOARD_EXCLUDED_METRICS: frozenset[str] = frozenset({
    "swbgt_empirical_annual_mean",
    "swbgt_empirical_days_ge_28",
    "swbgt_empirical_days_ge_30",
    "swbgt_empirical_days_ge_32",
    # CHG-0759: retired from the dashboard and deleted from processed_optimised.
    # Registry entries stay so the groundwater and JRC builder tools keep working;
    # exclusion also keeps routine optimized builds from republishing them.
    "gw_stage_extraction_pct",
    "gw_future_availability_ham",
    "gw_extractable_resource_ham",
    "gw_total_extraction_ham",
    "jrc_flood_depth_rp10",
    "jrc_flood_depth_rp50",
    "jrc_flood_depth_rp500",
    "jrc_flood_depth_index_rp100",
    # CHG-0763: Water Risk is retired from the dashboard. The domain and registry
    # entries stay so `prepare_dashboard water-availability` still resolves them.
    "water_scarcity_percapita",
    "water_scarcity_percapita_2050",
    "water_scarcity_deterioration_2050",
})

#: Metrics left out of the metric menus (CHG-1343, user decision 2026-12-31). They stay in ``DOMAINS``, so the pipeline
#: still computes and publishes them; only ``get_menu_metrics_for_domain`` drops them. The comment names the metric to
#: use instead, with the Spearman correlation across districts (SSP2-4.5, 2040-2060).
MENU_HIDDEN_METRICS: frozenset[str] = frozenset({
    "tnle10_consecutive_cold_nights",  # tnle10_cold_nights, 0.999
    "tasmin_winter_min",  # tnn_annual_min, 0.999
    "tas_winter_mean",  # tasmin_winter_mean, 0.985
    "wbgt_shade_stull_annual_mean",  # wbgt_outdoor_route_b_days_ge_28, 0.984
    "twb_summer_mean",  # twb_annual_mean, 0.982
    "wbgt_outdoor_route_b_annual_mean",  # wbgt_outdoor_route_b_days_ge_28, 0.978
    "hwa_heatwave_amplitude",  # txx_annual_max; the name misleads (a 12 C "heatwave peak" in Lahul & Spiti)
    "twb_days_ge_30",  # twb_days_ge_28; zero in 95 % of districts in 1990-2010
})

DOMAINS: dict[str, list[str]] = {
    "Heat Risk": [
        "tas_annual_mean",
        "txx_annual_max",        
        # Heat thresholds (absolute temperature thresholds)
        # "tas_gt32",
        "txge30_hot_days",
        
        "txge35_extreme_heat_days",
        # CHG-1345: days >= 40 C and the 40 C season; the shift is the main value, the date supporting detail.
        "txge40_very_hot_days",
        "heat_season_days_earlier_tx40",
        "heat_season_start_tx40",
        # "su_summer_days_gt25",
        "tasmin_tropical_nights_gt25",
        # Wet-bulb thermal stress
        
        
        
        # Heat percentiles (relative to baseline)
        "tx90p_hot_days_pct",
        "tn90p_warm_nights_pct",
        # Heatwaves & persistence
        "wsdi_warm_spell_days",
        # "tasmax_csd_gt30",
        # "tasmax_csd_events_gt30",
        # "hwdi_tasmax_plus5C",
        "hwfi_tmean_90p",
        # "hwdi_events_tasmax_plus5C",
        "hwfi_events_tmean_90p",
        # "hwm_heatwave_magnitude",
        "hwa_heatwave_amplitude",
        # Heat baseline context (annual/seasonal means and extremes)
        
        "tnx_annual_max",
        
        "tasmax_summer_mean",
        
        "tas_summer_mean",
        # "tasmax_annual_mean",
        # "tasmin_annual_mean",
    ],
    "Heat Stress": [
        "twb_annual_mean",
        "twb_summer_mean",
        "twb_annual_max",
        "twb_days_ge_28",
        "twb_days_ge_30",
        "tasmin_tropical_nights_gt28",
        "tn90p_warm_nights_pct",
        "wsdi_warm_spell_days",
        # CarbonPlan-aligned WBGT diagnostics remain visible, outside composite scoring.
        "wbgt_shade_stull_annual_mean",
        "wbgt_shade_stull_days_ge_28",
        "wbgt_shade_stull_days_ge_30",
        "wbgt_shade_stull_days_ge_32",
        "wbgt_outdoor_route_b_annual_mean",
        "wbgt_outdoor_route_b_annual_max",
        "wbgt_outdoor_route_b_days_ge_28",
        "wbgt_outdoor_route_b_days_ge_30",
        "wbgt_outdoor_route_b_days_ge_32",
    ],
    "Cold Risk": [
        "tas_winter_mean",
        "tasmin_winter_mean",
        "tnn_annual_min",
        "tasmin_winter_min",
        # Threshold-based cold days
        "tnle10_cold_nights",
        "tnle5_severe_cold_nights",
        "txle15_cold_days",
        # Relative cold
        "tx10p_cool_days_pct",
        "tn10p_cool_nights_pct",
        # Cold spell characteristics
        "csdi_cold_spell_days",
        "tnle10_consecutive_cold_nights",
    ],
    "Extreme Rainfall | Flash Flood Risk": [
        # Peak intensity
        "pr_max_1day_precip",
        "pr_max_5day_precip",
        # Heavy rain day frequency
        # "pr_heavy_precip_days_gt10mm",
        "r20mm_very_heavy_precip_days",
        # "pr_very_heavy_precip_days_gt25mm",
        # "rain_gt_2p5mm",
        # Very wet / extremely wet contribution
        "r95p_very_wet_precip",
        # "r99p_extreme_wet_precip",
        "r95ptot_contribution_pct",
        # "r99ptot_contribution_pct",
        # Wet-spell persistence
        "cwd_consecutive_wet_days",
        # "pr_5day_precip_events_gt50mm",
    ],
    "Drought Risk": [
        # The absolute headline: the longest run of days with under 1mm, i.e. the
        # interval soil moisture, wells and tanks must carry with no recharge.
        # Same 1mm convention as CWD in the flash-flood bundle, opposite sign.
        "pr_consecutive_dry_days_lt1mm",
        # CHG-1345: dry spells within the monsoon, and how much rain falls.
        "pr_jjas_consecutive_dry_days_lt1mm",
        "pr_jjas_total",
        "pr_annual_total",
        # Supply against atmospheric demand. Separates aridity from seasonality,
        # which CDD alone conflates.
        "aridity_index_p_over_pet",
        "spi3_count_events_lt_minus1",
        "spi6_count_events_lt_minus1",
        "spi12_count_events_lt_minus1",
        "spi3_max_spell_lt_minus1",
        "spi6_max_spell_lt_minus1",
        "spi12_max_spell_lt_minus1",
    ],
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
    "Population Exposure": [
        "population_total",
        "population_density",
    ],
    "Rural Facilities Exposure": [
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
    ],
    "Built-up Area Exposure": [
        "built_up_area_km2",
        "built_up_area_share_pct",
    ],
    "Agricultural LULC Exposure": [
        "lulc_agri_area_km2",
        "lulc_agri_share_pct",
    ],
    "Groundwater Status & Availability": [
        "gw_stage_extraction_pct",
        "gw_future_availability_ham",
        "gw_extractable_resource_ham",
        "gw_total_extraction_ham",
    ],
    "Riverine Flood": [
        "jrc_flood_extent_rp100",
        "jrc_flood_depth_rp100",
    ],
    "Water Risk": [
        "water_scarcity_percapita",
        "water_scarcity_percapita_2050",
        "water_scarcity_deterioration_2050",
    ],
    "Sea Level Rise": [
        "relative_sea_level_change_mm",
    ],
}

# Domain display order for UI
DOMAIN_ORDER: list[str] = [
    "Heat Risk",
    "Drought Risk",
    "Extreme Rainfall | Flash Flood Risk",
    "Riverine Flood",
    "Heat Stress",
    "Cold Risk",
    "Agricultural Risk",
    "Health Risk",
    "Industrial Risk",
    "Investment / Financial Risk",
    "Infrastructure Risk",
    "Asset Risk (Thermal Power Plants)",
    "Asset Risk (Hydropower Plants)",
    "Life & Livelihood Loss Risk",
    "Population Exposure",
    "Rural Facilities Exposure",
    "Built-up Area Exposure",
    "Agricultural LULC Exposure",
    "Groundwater Status & Availability",
    "Water Risk",
    "Sea Level Rise",
]

PILLAR_DOMAINS: dict[str, list[str]] = {
    "Climate Hazards": [
        "Heat Risk",
        "Drought Risk",
        "Extreme Rainfall | Flash Flood Risk",
        "Riverine Flood",
        "Heat Stress",
        "Cold Risk",
        "Agricultural Risk",
        "Health Risk",
        "Industrial Risk",
        "Investment / Financial Risk",
        "Infrastructure Risk",
        "Asset Risk (Thermal Power Plants)",
        "Asset Risk (Hydropower Plants)",
        "Life & Livelihood Loss Risk",
        "Sea Level Rise",
    ],
    # NOTE: Population/Rural/Built-up/LULC/Groundwater exposure domains are
    # intentionally NOT homed under any pillar. They stay in DOMAINS/DOMAIN_ORDER
    # so the data-prep pipelines (tools/runs/prepare_dashboard.py) keep resolving
    # them by domain name, but they are hidden from UI pillar navigation.
}

PILLAR_ORDER: list[str] = [
    "Climate Hazards",
]

DOMAIN_TO_PILLAR: dict[str, str] = {
    domain: pillar
    for pillar, domains in PILLAR_DOMAINS.items()
    for domain in domains
}

LEGACY_DOMAIN_ALIASES: dict[str, str] = {
    "Agriculture & Growing Conditions": "Agricultural Risk",
}

# Defaults for single-focus mode
DEFAULT_PILLAR: str = "Climate Hazards"
DEFAULT_DOMAIN: str = "Heat Risk"

# Domain descriptions for UI tooltips/help text
DOMAIN_DESCRIPTIONS: dict[str, str] = {
    "Population Exposure": (
        "Static population exposure layers derived from the 2025 population raster "
        "and aggregated onto canonical district and block units."
    ),
    "Rural Facilities Exposure": (
        "Static rural facilities exposure/concentration layers from the 2019-2021 "
        "rural facilities snapshot, assigned deterministically to canonical blocks "
        "and rolled up to districts."
    ),
    "Built-up Area Exposure": (
        "Static built-up surface exposure layers from the cleaned India built-surface "
        "raster. Metrics use Current snapshot semantics and geometry-based polygon "
        "area denominators for shares."
    ),
    "Agricultural LULC Exposure": (
        "Static agricultural land-cover exposure layers from the binary LULC agriculture "
        "raster. Metrics use Current snapshot semantics, EPSG:6933 equal-area tabulation, "
        "and geometry-based polygon area denominators for shares."
    ),
    "Groundwater Status & Availability": (
        "District groundwater assessment layers from the 2024-2025 GEC workbook, "
        "covering extraction stage, extractable resource, total extraction, and "
        "future groundwater availability."
    ),
    "Riverine Flood": (
        "JRC flood snapshot domain covering RP-100 Flood Extent and RP-100 Flood Depth. "
        "Flood extent uses total polygon area; depth uses flooded-cell p95 block depth "
        "and flooded-area-weighted district rollups. State availability depends on which "
        "state-scoped JRC masters have been built and published."
    ),
    "Water Risk": (
        "District per-capita water-scarcity snapshot from the NITI Aayog ICED dataset: "
        "the present-day (2025) scarcity class (1-4, higher worse), the 2050 projection "
        "and its class-step deterioration. District-only."
    ),
    "Sea Level Rise": (
        "IPCC AR6 projected relative sea-level change (mm, relative to 1995-2014) for "
        "coastal districts and blocks under SSP2-4.5 and SSP5-8.5. Inland units carry no "
        "value. Sea-level change at the coast only; not inundation or flood depth."
    ),
    "Heat Risk": (
        "Metrics related to extreme heat, heatwaves, and thermal stress. "
        "Includes threshold-based indices, percentile extremes, and heatwave persistence."
    ),
    "Cold Risk": (
        "Metrics related to cold extremes, frost, and cold spells. "
        "Includes frost days, icing days, and cold spell duration."
    ),
    "Extreme Rainfall | Flash Flood Risk": (
        "Metrics related to extreme precipitation events and flood risk. "
        "Includes peak intensity, heavy rain frequency, and wet spell persistence."
    ),
    "Drought Risk": (
        "Metrics related to dry spells and drought conditions: absolute dry-spell "
        "length (CDD) over the year and within June-September, rainfall totals, SPI "
        "indices of drying relative to a unit's own past, and the P/PET aridity index."
    ),
    "Agricultural Risk": (
        "Climate metrics relevant to agriculture: peak and threshold heat, warm spells, short-term (SPI-3) drought, multi-day rainfall extremes and cold nights."
    ),
    "Health Risk": (
        "Climate metrics relevant to health: peak day and night temperatures, warm spells, single-day rainfall extremes and wet-spell persistence."
    ),
    "Industrial Risk": (
        "Climate metrics relevant to industry: single- and multi-day rainfall extremes, dry-spell length and peak heat."
    ),
    "Investment / Financial Risk": (
        "Climate metrics relevant to investment and financial exposure: rainfall extremes, very wet days, dry-spell length and heatwave frequency."
    ),
    "Infrastructure Risk": (
        "Climate metrics relevant to infrastructure: single- and multi-day rainfall extremes and peak heat."
    ),
    "Asset Risk (Thermal Power Plants)": (
        "Climate metrics relevant to thermal power assets: dry-spell length, peak heat and short-term (SPI-3) drought months."
    ),
    "Asset Risk (Hydropower Plants)": (
        "Climate metrics relevant to hydropower assets: multi-day rainfall extremes, dry-spell length and year-to-year variability of very wet rainfall (R95p)."
    ),
    "Life & Livelihood Loss Risk": (
        "Climate metrics relevant to life and livelihood loss: single- and multi-day rainfall extremes, dry-spell length and warm spells."
    ),
}

PILLAR_DESCRIPTIONS: dict[str, str] = {
    "Climate Hazards": (
        "Climate-model-derived hazard and climate-condition layers, including heat, "
        "cold, rainfall, flood, drought, and variability metrics."
    ),
}

# Compatibility aliases (older code still imports bundle names/constants)
BUNDLES: dict[str, list[str]] = DOMAINS
BUNDLE_ORDER: list[str] = DOMAIN_ORDER
DEFAULT_BUNDLE: str = DEFAULT_DOMAIN
BUNDLE_DESCRIPTIONS: dict[str, str] = DOMAIN_DESCRIPTIONS


# -----------------------------------------------------------------------------
# DASHBOARD DISCOVERY TEMPLATES
# -----------------------------------------------------------------------------
# These templates define where to look for yearly ensemble CSVs.
# The actual data structure is:
#   {root}/{state}/districts/ensembles/{district}/{scenario}/{district}_yearly_ensemble.csv
DEFAULT_DISTRICT_YEARLY_CANDIDATES = [
    # NEW structure (current data layout)
    "{root}/{state}/districts/ensembles/{district}/{scenario}/{district}_yearly_ensemble.csv",
    "{root}/{state}/districts/ensembles/{district_underscored}/{scenario}/{district_underscored}_yearly_ensemble.csv",
    # OLD structure (legacy fallback)
    "{root}/{state}/{district_underscored}/ensembles/{scenario}/{district_underscored}_yearly_ensemble.csv",
    "{root}/{state}/{district}/ensembles/{scenario}/{district}_yearly_ensemble.csv",
    # Legacy single-file structure
    "{root}/{state}/{district_underscored}/district_yearly_ensemble_stats.csv",
    "{root}/{state}/{district}/district_yearly_ensemble_stats.csv",
]

DEFAULT_STATE_YEARLY_CANDIDATES = [
    "{root}/{state}/state_yearly_ensemble_stats_{level}.csv",
]


def get_dashboard_variables() -> dict[str, dict[str, Any]]:
    """
    Generate the VARIABLES dict for the dashboard from the unified registry.

    Notes:
        The dashboard primarily needs:
          - label/group (UI)
          - periods_metric_col (master CSV schema)
          - units (axis/legend/tooltip formatting)
          - discovery templates (yearly files)

        Adding keys here is backwards compatible for callers that only read a subset.
    """
    variables: dict[str, dict[str, Any]] = {}
    for slug, spec in METRICS_BY_SLUG.items():
        if slug in DASHBOARD_EXCLUDED_METRICS:
            continue
        units = str(spec.units or "").strip()
        domains_for_slug = get_domains_for_metric(slug)
        pillars_for_slug = list(
            dict.fromkeys(
                get_pillar_for_domain(domain)
                for domain in domains_for_slug
                if get_pillar_for_domain(domain)
            )
        )
        district_yearly_candidates = (
            list(spec.district_yearly_candidates)
            if spec.district_yearly_candidates is not None
            else ([] if not spec.supports_yearly_trend else list(DEFAULT_DISTRICT_YEARLY_CANDIDATES))
        )
        state_yearly_candidates = (
            list(spec.state_yearly_candidates)
            if spec.state_yearly_candidates is not None
            else ([] if not spec.supports_yearly_trend else list(DEFAULT_STATE_YEARLY_CANDIDATES))
        )
        variables[slug] = {
            "label": spec.label,
            "group": spec.group,
            "periods_metric_col": spec.periods_metric_col,
            "rank_higher_is_worse": bool(spec.rank_higher_is_worse),
            # Backwards compatible: some codepaths look for "unit"
            "units": units,
            "unit": units,
            "display_units": str(spec.display_units or "").strip(),
            "display_scale": float(spec.display_scale),
            "class_labels": dict(spec.class_labels or {}),
            "class_display_mode": spec.class_display_mode,
            "description": spec.description or "",
            "source_type": spec.source_type,
            "supports_yearly_trend": bool(spec.supports_yearly_trend),
            "selection_mode": spec.selection_mode,
            "fixed_scenario": spec.fixed_scenario,
            "fixed_period": spec.fixed_period,
            "supported_statistics": list(spec.supported_statistics),
            "retained_master_statistics": list(spec.retained_master_statistics),
            "retained_master_columns": list(spec.retained_master_columns),
            "supports_baseline_comparison": bool(spec.supports_baseline_comparison),
            "supports_scenario_comparison": bool(spec.supports_scenario_comparison),
            "admin_rebuild_command": spec.admin_rebuild_command,
            "supported_scenarios": list(spec.supported_scenarios),
            "preferred_period_order": list(spec.preferred_period_order),
            "supported_spatial_families": list(spec.supported_spatial_families),
            "supported_levels": list(spec.supported_levels),
            "supported_admin_states": list(spec.supported_admin_states),
            "domains": domains_for_slug,
            "pillars": pillars_for_slug,
            "district_yearly_candidates": district_yearly_candidates,
            "state_yearly_candidates": state_yearly_candidates,
        }
    return variables

def get_metrics_by_group() -> dict[str, list[str]]:
    """Return metrics organized by group."""
    groups: dict[str, list[str]] = {}
    for slug, spec in METRICS_BY_SLUG.items():
        group = spec.group or "other"
        if group not in groups:
            groups[group] = []
        groups[group].append(slug)
    return groups


def _metric_supported_in_context(
    spec: MetricSpec,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> bool:
    """Return True when a metric is valid for the requested app context."""
    family = str(spatial_family or "").strip().lower()
    level_norm = str(level or "").strip().lower()

    if spec.supported_spatial_families:
        allowed_families = {str(v).strip().lower() for v in spec.supported_spatial_families if str(v).strip()}
        if family and family not in allowed_families:
            return False

    if spec.supported_levels:
        allowed_levels = {str(v).strip().lower() for v in spec.supported_levels if str(v).strip()}
        if level_norm and level_norm not in allowed_levels:
            return False

    return True


def _domain_supported_in_context(
    domain: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> bool:
    """Return False when a Sector-wise domain is requested outside its admin levels.

    Sector-wise domains are offered only for the admin family at the levels their
    dashboard spec supports; every other domain is gated per metric.
    """
    spec = get_dashboard_bundle_spec(domain)
    if spec is None or spec.group_key != "sector_wise":
        return True
    family = str(spatial_family or "").strip().lower()
    level_norm = str(level or "").strip().lower()
    if family and family != "admin":
        return False
    supported_levels = {str(value).strip().lower() for value in spec.supported_levels if str(value).strip()}
    return not (level_norm and level_norm not in supported_levels)


def get_pipeline_bundles() -> dict[str, list[str]]:
    """Return bundle contents restricted to pipeline-backed metrics.

    Sector-wise domains only regroup metrics already listed under a hazard domain,
    so they are left out rather than repeating those metrics.
    """
    out: dict[str, list[str]] = {}
    for domain, slugs in DOMAINS.items():
        spec = get_dashboard_bundle_spec(domain)
        if spec is not None and spec.group_key == "sector_wise":
            continue
        filtered = [slug for slug in slugs if slug in PIPELINE_SLUGS]
        if filtered:
            out[domain] = filtered
    return out


def get_metric_count() -> dict[str, int]:
    """Return count of metrics per group."""
    groups = get_metrics_by_group()
    return {g: len(slugs) for g, slugs in groups.items()}


# -----------------------------------------------------------------------------
# TAXONOMY HELPER FUNCTIONS
# -----------------------------------------------------------------------------

def normalize_domain_name(domain: str) -> str:
    """Return the canonical domain name for legacy/alias input."""
    raw = str(domain or "").strip()
    return LEGACY_DOMAIN_ALIASES.get(raw, raw)


def get_pillars(
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Return populated assessment pillars for the current context."""
    pillars: list[str] = []
    for pillar in PILLAR_ORDER:
        if get_domains_for_pillar(pillar, spatial_family=spatial_family, level=level):
            pillars.append(pillar)
    return pillars


def get_domains_for_pillar(
    pillar: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Return populated domains for a pillar in display order."""
    canonical_pillar = str(pillar or "").strip()
    domains: list[str] = []
    for domain in PILLAR_DOMAINS.get(canonical_pillar, []):
        if get_metrics_for_domain(domain, spatial_family=spatial_family, level=level):
            domains.append(domain)
    return domains


def get_domains(
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Return populated domain names in display order."""
    domains: list[str] = []
    for domain in DOMAIN_ORDER:
        if get_metrics_for_domain(domain, spatial_family=spatial_family, level=level):
            domains.append(domain)
    return domains


def get_metrics_for_domain(
    domain: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Return metric slugs for a domain in the current context."""
    canonical_domain = normalize_domain_name(domain)
    if not _domain_supported_in_context(canonical_domain, spatial_family=spatial_family, level=level):
        return []

    filtered: list[str] = []
    for slug in DOMAINS.get(canonical_domain, []):
        spec = METRICS_BY_SLUG.get(slug)
        if spec is None:
            continue
        if _metric_supported_in_context(spec, spatial_family=spatial_family, level=level):
            filtered.append(slug)
    return filtered


def get_menu_metrics_for_domain(
    domain: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Return the metrics a menu offers for a domain: its metrics without ``MENU_HIDDEN_METRICS``."""
    slugs = get_metrics_for_domain(domain, spatial_family=spatial_family, level=level)
    return [slug for slug in slugs if slug not in MENU_HIDDEN_METRICS]


def get_domains_for_metric(
    slug: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Return populated domains containing a given metric slug."""
    spec = METRICS_BY_SLUG.get(slug)
    if spec is None or not _metric_supported_in_context(spec, spatial_family=spatial_family, level=level):
        return []
    return [
        domain
        for domain in DOMAIN_ORDER
        if slug in get_metrics_for_domain(domain, spatial_family=spatial_family, level=level)
    ]


def get_domain_description(domain: str) -> str:
    """Return description for a domain."""
    return DOMAIN_DESCRIPTIONS.get(normalize_domain_name(domain), "")


def get_pillar_for_domain(domain: str) -> str:
    """Return the assessment pillar containing a domain."""
    return DOMAIN_TO_PILLAR.get(normalize_domain_name(domain), "")


def get_pillar_description(pillar: str) -> str:
    """Return description for an assessment pillar."""
    return PILLAR_DESCRIPTIONS.get(str(pillar or "").strip(), "")


def get_default_pillar(
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> str:
    """Return the default populated pillar for the current context."""
    pillars = get_pillars(spatial_family=spatial_family, level=level)
    if DEFAULT_PILLAR in pillars:
        return DEFAULT_PILLAR
    return pillars[0] if pillars else DEFAULT_PILLAR


def get_default_domain(
    *,
    pillar: Optional[str] = None,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> str:
    """Return the default populated domain for the current context."""
    if pillar:
        domains = get_domains_for_pillar(pillar, spatial_family=spatial_family, level=level)
        if DEFAULT_DOMAIN in domains:
            return DEFAULT_DOMAIN
        return domains[0] if domains else DEFAULT_DOMAIN
    domains = get_domains(spatial_family=spatial_family, level=level)
    if DEFAULT_DOMAIN in domains:
        return DEFAULT_DOMAIN
    return domains[0] if domains else DEFAULT_DOMAIN


def get_metric_options_for_domain(
    domain: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[tuple[str, str]]:
    """Return (slug, label) tuples for the metrics a menu offers for a domain."""
    slugs = get_menu_metrics_for_domain(domain, spatial_family=spatial_family, level=level)
    options = []
    for slug in slugs:
        spec = METRICS_BY_SLUG.get(slug)
        if spec:
            options.append((slug, spec.label))
    return options


def get_bundles(
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Compatibility alias: return populated domains in display order."""
    return get_domains(spatial_family=spatial_family, level=level)


def get_metrics_for_bundle(
    bundle: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Compatibility alias for get_metrics_for_domain."""
    return get_metrics_for_domain(bundle, spatial_family=spatial_family, level=level)


def get_bundle_for_metric(
    slug: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[str]:
    """Compatibility alias for get_domains_for_metric."""
    return get_domains_for_metric(slug, spatial_family=spatial_family, level=level)


def get_bundle_description(bundle: str) -> str:
    """Compatibility alias for get_domain_description."""
    return get_domain_description(bundle)


def get_default_bundle(
    *,
    pillar: Optional[str] = None,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> str:
    """Compatibility alias for get_default_domain."""
    return get_default_domain(pillar=pillar, spatial_family=spatial_family, level=level)


def get_metric_options_for_bundle(
    bundle: str,
    *,
    spatial_family: Optional[str] = None,
    level: Optional[str] = None,
) -> list[tuple[str, str]]:
    """Compatibility alias for get_metric_options_for_domain."""
    return get_metric_options_for_domain(bundle, spatial_family=spatial_family, level=level)


def validate_domains() -> list[str]:
    """Validate that domain and pillar definitions are consistent with the registry."""
    issues: list[str] = []

    for domain, slugs in DOMAINS.items():
        for slug in slugs:
            if slug not in METRICS_BY_SLUG:
                issues.append(f"Domain '{domain}' references unknown slug: '{slug}'")

    for domain in DOMAIN_ORDER:
        if domain not in DOMAINS:
            issues.append(f"DOMAIN_ORDER contains unknown domain: '{domain}'")

    for domain in DOMAINS:
        if domain not in DOMAIN_ORDER:
            issues.append(f"Domain '{domain}' missing from DOMAIN_ORDER")

    for pillar in PILLAR_ORDER:
        if pillar not in PILLAR_DOMAINS:
            issues.append(f"PILLAR_ORDER contains unknown pillar: '{pillar}'")

    for pillar, domains in PILLAR_DOMAINS.items():
        if pillar not in PILLAR_ORDER:
            issues.append(f"Pillar '{pillar}' missing from PILLAR_ORDER")
        for domain in domains:
            if domain not in DOMAINS:
                issues.append(f"Pillar '{pillar}' references unknown domain: '{domain}'")
            elif DOMAIN_TO_PILLAR.get(domain) != pillar:
                issues.append(f"Domain '{domain}' is not mapped back to pillar '{pillar}'.")

    if DEFAULT_PILLAR not in PILLAR_DOMAINS:
        issues.append(f"DEFAULT_PILLAR '{DEFAULT_PILLAR}' not in PILLAR_DOMAINS")

    if DEFAULT_DOMAIN not in DOMAINS:
        issues.append(f"DEFAULT_DOMAIN '{DEFAULT_DOMAIN}' not in DOMAINS")

    return issues


def validate_bundles() -> list[str]:
    """Compatibility alias for validate_domains."""
    return validate_domains()


def print_bundle_summary() -> None:
    """Print a summary of the dashboard taxonomy."""
    print(f"\n{'='*60}")
    print("India Resilience Tool - Taxonomy Summary")
    print(f"{'='*60}")
    print(f"Total pillars: {len(PILLAR_ORDER)}")
    print(f"Default pillar: {DEFAULT_PILLAR}")
    print(f"Default domain: {DEFAULT_DOMAIN}")

    print(f"\n{'='*60}")
    print("Pillar -> domain contents:")
    print(f"{'='*60}")

    for pillar in PILLAR_ORDER:
        domains = PILLAR_DOMAINS.get(pillar, [])
        if not domains:
            continue
        print(f"\n{pillar}:")
        for domain in domains:
            slugs = DOMAINS.get(domain, [])
            print(f"  {domain} ({len(slugs)} metrics):")
            for slug in slugs:
                spec = METRICS_BY_SLUG.get(slug)
                label = spec.label if spec else "(unknown)"
                print(f"    - {label} ({slug})")


if __name__ == "__main__":
    # Run validation and print summary when executed directly
    print("Validating metrics registry...")
    issues = validate_bundles()
    if issues:
        print("Taxonomy validation issues found:")
        for issue in issues:
            print(f"  - {issue}")
    else:
        print("All taxonomy definitions validated successfully!")
    
    print_bundle_summary()
