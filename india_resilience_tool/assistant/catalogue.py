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

from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

#: Metrics the prototype may use (heat family, district level).
HEAT_METRICS: tuple[str, ...] = (
    "txge35_extreme_heat_days",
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


def build_catalogue(bundle_root: Path, slugs: tuple[str, ...] = HEAT_METRICS) -> dict[str, MetricEntry]:
    """Build catalogue entries from the registry and published district master schemas.

    Raises:
        FileNotFoundError: if a metric has no published district masters.
    """
    entries: dict[str, MetricEntry] = {}
    for slug in slugs:
        spec = METRICS_BY_SLUG[slug]
        metric_root = bundle_root / "metrics" / slug
        masters = sorted((metric_root / "masters" / "admin" / "district").glob("state=*.parquet"))
        if not masters:
            raise FileNotFoundError(f"No published district masters for {slug} under {metric_root}")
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
            has_yearly_ensemble=(metric_root / "yearly_ensemble" / "admin" / "district").is_dir(),
            has_yearly_models=(metric_root / "yearly_models" / "admin" / "district").is_dir(),
        )
    return entries


def interpretation_by_id(interpretation_id: Optional[str]) -> Optional[Interpretation]:
    """Return the interpretation with ``interpretation_id``, or None."""
    return next((item for item in INTERPRETATIONS if item.id == interpretation_id), None)
