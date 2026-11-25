"""Metric catalogue and interpretation registry for the prototype (ARCHITECTURE.md 15.3).

The catalogue states what each eligible metric is. Labels, units, descriptions and ranking
direction come from ``metrics_registry``. Exact scenario, period and statistic
combinations come from each state master's Parquet schema.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from pyarrow.parquet import read_schema

from india_resilience_tool.assistant.permitted_metrics import require_permitted
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

_DAILY_TEMPERATURE_COUNT = re.compile(
    r"\b(?P<unit>days|nights)\s+(?:(?:a|per|each)\s+year\s+|"
    r"(?:with|when)\s+(?:daily\s+)?(?P<variable>tmax|tmin|maximum temperature|minimum temperature)\s+)?"
    r"(?P<comparator>at or above|at least|above|over|greater than|at or below|at most|below|under|>=|<=|[≥≤<>])"
    r"\s*(?P<temperature>\d+(?:\.\d+)?)\s*(?:°\s*|degrees?\s*)C\b", re.IGNORECASE)
_TEMPERATURE_COUNT_COMPARATORS = {
    "at or above": "≥", "at least": "≥", ">=": "≥", "≥": "≥", "above": ">", "over": ">", "greater than": ">", ">": ">",
    "at or below": "≤", "at most": "≤", "<=": "≤", "≤": "≤", "below": "<", "under": "<", "<": "<",
}
_TEMPERATURE_COUNT_OPERATIONS = {
    "count_days_ge_threshold": "≥", "count_days_above_threshold": ">",
    "count_days_le_threshold": "≤", "count_days_below_threshold": "<",
}

#: Published indicators paired by the heat-and-drought screen.
SCREEN_HEAT_METRIC = "txge35_extreme_heat_days"
SCREEN_DROUGHT_METRIC = "spi3_count_months_lt_minus1"
HEATWAVE_DAYS = "hwfi_tmean_90p"
DAYTIME_HEAT_SCREEN = "daytime"


@dataclass(frozen=True)
class ShortlistPurpose:
    """One climate screening measure and the evidence needed for the decision."""

    label: str
    primary: str
    supporting: tuple[str, ...]
    rationale: str
    next_evidence: str
    highest_first: bool = True


SHORTLIST_PURPOSES = {
    DAYTIME_HEAT_SCREEN: ShortlistPurpose(
        "Daytime heat screening", SCREEN_HEAT_METRIC, (),
        "This preliminary screen measures how often daily maximum temperatures reach 35°C. "
        "Assessing impacts also requires evidence on who is exposed and how well they can cope.",
        "What decision should this shortlist inform? I can tailor it for hospital preparedness, "
        "outdoor-worker protection or data-centre siting."),
    "hazard": ShortlistPurpose(
        "General heatwave hazard screening", HEATWAVE_DAYS, (SCREEN_HEAT_METRIC,),
        "The ranking uses days in spells of at least five consecutive days above the local day-of-year "
        "90th percentile of daily mean temperature.",
        "To assess impacts, add local information on who or what is exposed."),
    "hospital": ShortlistPurpose(
        "Hospital surge preparedness", HEATWAVE_DAYS, ("tasmin_tropical_nights_gt25", "twb_days_ge_28"),
        "Days in sustained hot spells identify places to review for prolonged heat pressure. "
        "IRT defines these spells as at least five consecutive days above the local day-of-year "
        "90th percentile of daily mean temperature. A long spell can occur at a lower absolute temperature than elsewhere.",
        "Estimating bed shortfalls requires daily admissions, baseline occupancy, staffed surge beds, "
        "and referral catchments. For the coming season, use observed health data and operational heat warnings."),
    "outdoor": ShortlistPurpose(
        "Outdoor-worker protection", "wbgt_outdoor_route_b_days_ge_30", (),
        "Outdoor wet-bulb globe temperature (WBGT) accounts for outdoor heat conditions. "
        "The rank uses days when the published outdoor WBGT estimate reaches 30°C.",
        "Assess work hours, exertion, acclimatisation, and access to shade or cooling at the sites."),
    "dry": ShortlistPurpose(
        "Data-centre siting with dry heat rejection", "tas_summer_mean", ("txx_annual_max",),
        "Lower mean March–May dry-bulb temperature is the first-pass cooling-climate measure. "
        "Annual maximum temperature gives separate peak-heat context.",
        "Estimating the electricity bill requires hourly site weather, IT load, equipment performance, "
        "tariffs, and demand charges.", highest_first=False),
    "wet": ShortlistPurpose(
        "Data-centre siting with evaporative heat rejection", "twb_summer_mean", ("twb_annual_max",),
        "Lower mean March–May wet-bulb temperature is the first-pass climate measure for evaporative "
        "heat rejection. Annual maximum wet-bulb temperature gives separate peak-heat context.",
        "Check site water availability and use hourly site weather, IT load, equipment performance, "
        "tariffs, and demand charges to estimate operating costs.", highest_first=False),
}
SHORTLIST_METRICS = tuple(dict.fromkeys(
    slug for purpose in SHORTLIST_PURPOSES.values() for slug in (purpose.primary, *purpose.supporting)))

#: Metrics the prototype may use (heat family, district level).
HEAT_METRICS: tuple[str, ...] = (
    SCREEN_HEAT_METRIC,
    "txge30_hot_days",
    "txx_annual_max",
    "tasmin_tropical_nights_gt25",
    "tx90p_hot_days_pct",
    "twb_days_ge_28",
    "wbgt_outdoor_route_b_days_ge_30",
    "wbgt_shade_stull_days_ge_30",
)

#: Draft global defaults, disclosed in every answer that relies on them.
DEFAULTS: dict[str, str] = {
    "scenario": "ssp245",
    "period": "2040-2060",
    "statistic": "mean",
    "baseline_scenario": "historical",
    "baseline_period": "1990-2010",
}

SCENARIO_LABELS: dict[str, str] = {
    "historical": "historical model runs",
    "ssp245": "SSP2-4.5 (intermediate emissions)",
    "ssp585": "SSP5-8.5 (very high emissions)",
}

MasterSelection = tuple[str, str, str]


@dataclass(frozen=True)
class MetricEntry:
    """One catalogue record: what a metric is and what is published for it."""

    slug: str
    label: str
    units: str
    column_prefix: str
    higher_is_worse: bool
    description: str
    master_selections: dict[str, frozenset[MasterSelection]]
    has_yearly_ensemble: bool
    has_yearly_models: bool

    def column(self, scenario: str, period: str, statistic: str) -> str:
        """Return the master column name for a selection."""
        return f"{self.column_prefix}__{scenario}__{period}__{statistic}"

    @property
    def selections(self) -> frozenset[MasterSelection]:
        """Selections published in at least one state master."""
        return frozenset().union(*self.master_selections.values())

    def supports(self, scenario: str, period: str, statistic: str, *, state: Optional[str] = None) -> bool:
        """Check for the exact selection in a state, or in any state if omitted."""
        available = self.selections if state is None else self.master_selections.get(state, ())
        return (scenario, period, statistic) in available


@dataclass(frozen=True)
class Interpretation:
    """A draft mapping from a broad concern to one named metric (section 15.3b)."""

    id: str
    intent: str
    metric: str
    alternatives: tuple[str, ...] = field(default_factory=tuple)
    not_measured: str = ""
    status: str = "draft"


INTERPRETATIONS: tuple[Interpretation, ...] = (
    Interpretation(
        id="extreme_daytime_heat",
        intent="extreme or very hot days, daytime heat, hottest places",
        metric="txge35_extreme_heat_days",
        alternatives=("txx_annual_max", "txge30_hot_days"),
        not_measured="humidity, night-time heat, or who is exposed",
    ),
    Interpretation(
        id="peak_temperature",
        intent="highest temperature reached, peak or maximum temperature",
        metric="txx_annual_max",
        alternatives=("txge35_extreme_heat_days",),
        not_measured="how often hot days occur, humidity",
    ),
    Interpretation(
        id="hot_nights",
        intent="warm or hot nights, night-time heat, no relief at night",
        metric="tasmin_tropical_nights_gt25",
        not_measured="daytime heat or humidity",
    ),
    Interpretation(
        id="outdoor_work_heat_stress",
        intent="heat stress for outdoor workers, labour, physical work in the sun",
        metric="wbgt_outdoor_route_b_days_ge_30",
        alternatives=("twb_days_ge_28", "wbgt_shade_stull_days_ge_30"),
        not_measured="workplace conditions, clothing, acclimatisation or the number of workers",
    ),
    Interpretation(
        id="humid_heat",
        intent="humid heat, muggy heat, heat plus humidity",
        metric="twb_days_ge_28",
        alternatives=("wbgt_shade_stull_days_ge_30",),
        not_measured="solar radiation or wind",
    ),
)

_COLUMN_RE = re.compile(r"^(?P<prefix>.+?)__(?P<scenario>[a-z0-9]+)__(?P<period>\d{4}-\d{4})__(?P<stat>[a-z0-9_]+)$")


def parse_master_columns(columns: list[str], prefix: str) -> frozenset[MasterSelection]:
    """Return exact (scenario, period, statistic) tuples published under ``prefix``."""
    selections = set()
    for name in columns:
        match = _COLUMN_RE.fullmatch(name)
        if match and match.group("prefix") == prefix:
            selections.add((match.group("scenario"), match.group("period"), match.group("stat")))
    return frozenset(selections)


def build_catalogue(bundle_root: Path, slugs: tuple[str, ...] = HEAT_METRICS, *,
                    level: str = "district") -> dict[str, MetricEntry]:
    """Build catalogue entries from the registry and published master schemas.

    Raises:
        FileNotFoundError: if a metric has no published masters at the requested level.
    """
    entries: dict[str, MetricEntry] = {}
    for slug in slugs:
        require_permitted(slug)  # Only metrics published in the web tool (CHG-1013).
        spec = METRICS_BY_SLUG[slug]
        metric_root = bundle_root / "metrics" / slug
        masters = sorted((metric_root / "masters" / "admin" / level).glob("state=*.parquet"))
        if not masters:
            raise FileNotFoundError(f"No published {level} masters for {slug} under {metric_root}")
        # Only selectable statistics (provenance columns such as n_models are not values).
        selections = {
            path.stem.removeprefix("state="): frozenset(
                selection for selection in parse_master_columns(read_schema(path).names, spec.periods_metric_col)
                if selection[2] in spec.supported_statistics
            )
            for path in masters
        }
        entries[slug] = MetricEntry(
            slug=slug,
            label=spec.label,
            units=spec.display_units or spec.units or "",
            column_prefix=spec.periods_metric_col,
            higher_is_worse=bool(spec.rank_higher_is_worse),
            description=(spec.description or "").strip(),
            master_selections=selections,
            has_yearly_ensemble=(metric_root / "yearly_ensemble" / "admin" / level).is_dir(),
            has_yearly_models=(metric_root / "yearly_models" / "admin" / level).is_dir(),
        )
    return entries


def interpretation_by_id(interpretation_id: Optional[str]) -> Optional[Interpretation]:
    """Return the interpretation with ``interpretation_id``, or None."""
    return next((item for item in INTERPRETATIONS if item.id == interpretation_id), None)


def temperature_count_capability(
    question: str, catalogue: dict[str, MetricEntry],
) -> Optional[tuple[str, str, float, list[str]]]:
    """Match an explicit daily temperature count to registered, published metric definitions."""
    matches = list(_DAILY_TEMPERATURE_COUNT.finditer(question))
    if len(matches) != 1:
        return None
    match = matches[0]
    comparator = _TEMPERATURE_COUNT_COMPARATORS[match["comparator"].lower()]
    temperature = float(match["temperature"])
    variable = (match["variable"] or match["unit"]).lower()
    is_minimum = variable in ("nights", "tmin", "minimum temperature")
    field = "tasmin" if is_minimum else "tasmax"
    matching = []
    for slug in catalogue:
        spec = METRICS_BY_SLUG[slug]
        threshold = spec.params.get("thresh_k")
        if (spec.var == field and _TEMPERATURE_COUNT_OPERATIONS.get(spec.compute) == comparator
                and threshold is not None and abs(float(threshold) - 273.15 - temperature) < 1e-6):
            matching.append(slug)
    return ("nights" if is_minimum else "days", comparator, temperature, matching)
