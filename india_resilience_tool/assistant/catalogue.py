"""Metric catalogue: what each permitted metric is and what is published for it.

Labels, units, descriptions and ranking direction come from ``metrics_registry``. Exact
scenario, period and statistic combinations come from each state master's Parquet schema.
Only the metrics published in the web tool are catalogued (CHG-1013). Which metric answers
a question is chosen by the model from the metric cards (CHG-1015), not by code.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from pyarrow.parquet import read_schema

from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS, require_permitted
from india_resilience_tool.assistant.sources import DataSources, resolve_sources
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

#: Every metric the assistant may use, in a stable order.
ALL_METRICS: tuple[str, ...] = tuple(sorted(PERMITTED_METRICS))

#: Global defaults, disclosed in every answer that relies on them. Scenario and period are
#: drafts; the ensemble median is the user's choice (2026-11-28, CHG-1038): it matches the mean
#: for most metrics and is not pulled up by a few models for skewed counts of rare events.
DEFAULTS: dict[str, str] = {
    "scenario": "ssp245",
    "period": "2040-2060",
    "statistic": "median",
    "baseline_scenario": "historical",
    "baseline_period": "1990-2010",
}

#: Scenario and period of the present-day JRC flood snapshots.
SNAPSHOT = ("snapshot", "Current")

SCENARIO_LABELS: dict[str, str] = {
    "historical": "historical model runs",
    "ssp245": "SSP2-4.5 (intermediate emissions)",
    "ssp585": "SSP5-8.5 (very high emissions)",
    "snapshot": "present-day snapshot",
}

#: Fixed headline metrics for a place profile, one or two per hazard (user ruling 2026-11-25).
#: Reviewed by the user 2026-11-28 (CHG-1039): humid heat uses the wet-bulb annual maximum (the
#: >=28 °C day count is below 1 in 42% of districts); drought uses the longest dry spell, which
#: covers every district, compares across places and is first in the web tool's Drought Risk list
#: (SPI is relative to each place's own normal and blank in 23 districts). Order is the order shown.
PROFILE_HEADLINES: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("Daytime heat", ("txge35_extreme_heat_days",)),
    ("Night-time heat", ("tasmin_tropical_nights_gt25",)),
    ("Humid heat", ("twb_annual_max",)),
    ("Outdoor heat stress", ("wbgt_outdoor_route_b_days_ge_30",)),
    ("Extreme rainfall", ("pr_max_5day_precip",)),
    ("Drought", ("pr_consecutive_dry_days_lt1mm",)),
    ("Cold", ("tnle10_cold_nights",)),
    ("River flooding", ("jrc_flood_extent_rp100",)),
    ("Sea level", ("relative_sea_level_change_mm",)),
)
PROFILE_METRICS: tuple[str, ...] = tuple(slug for _, slugs in PROFILE_HEADLINES for slug in slugs)

#: Notes shown with a profile row (user-approved wording, 2026-11-29, CHG-1039).
PROFILE_ROW_NOTES: dict[str, str] = {
    "pr_consecutive_dry_days_lt1mm": (
        "Climate models project more monsoon rain for most of India, so yearly drought measures like this one "
        "show little change. This measure counts the longest dry run of the year, which always falls in the dry "
        "season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and "
        "water. A small change here does not mean drought risk will stay the same."),
}
#: Why a profile row is blank when the blank is expected (CHG-1039).
PROFILE_BLANK_NOTES: dict[str, str] = {
    "relative_sea_level_change_mm": "not coastal (sea level is published for coastal districts only)",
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

    @property
    def is_snapshot(self) -> bool:
        """True for present-day layers without scenarios or periods (JRC flood)."""
        return any(selection[:2] == SNAPSHOT for selection in self.selections)

    def supports(self, scenario: str, period: str, statistic: str, *, state: Optional[str] = None) -> bool:
        """Check for the exact selection in a state, or in any state if omitted."""
        available = self.selections if state is None else self.master_selections.get(state, ())
        return (scenario, period, statistic) in available


_COLUMN_RE = re.compile(
    r"^(?P<prefix>.+?)__(?P<scenario>[a-z0-9]+)__(?P<period>\d{4}-\d{4}|Current)__(?P<stat>[a-z0-9_]+)$")


def parse_master_columns(columns: list[str], prefix: str) -> frozenset[MasterSelection]:
    """Return exact (scenario, period, statistic) tuples published under ``prefix``."""
    selections = set()
    for name in columns:
        match = _COLUMN_RE.fullmatch(name)
        if match and match.group("prefix") == prefix:
            selections.add((match.group("scenario"), match.group("period"), match.group("stat")))
    return frozenset(selections)


def build_catalogue(bundle_root: "Path | DataSources", slugs: tuple[str, ...] = ALL_METRICS, *,
                    level: str = "district") -> dict[str, MetricEntry]:
    """Build catalogue entries from the registry and published master schemas.

    Metrics without published masters at ``level`` are left out. Paths come from ``DataSources``
    (CHG-1046); a plain bundle path is resolved the same way.

    Raises:
        MetricNotPermitted: if a slug is not published in the web tool.
    """
    sources = bundle_root if isinstance(bundle_root, DataSources) else resolve_sources(Path(bundle_root))
    entries: dict[str, MetricEntry] = {}
    for slug in slugs:
        require_permitted(slug)  # Only metrics published in the web tool (CHG-1013).
        spec = METRICS_BY_SLUG[slug]
        masters = [sources.metric_file(slug, "masters", state, level) for state in sources.states(slug, "masters", level)]
        if not masters:
            continue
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
            label=spec.label.strip(),
            units=spec.display_units or spec.units or "",
            column_prefix=spec.periods_metric_col,
            higher_is_worse=bool(spec.rank_higher_is_worse),
            description=(spec.description or "").strip(),
            master_selections=selections,
            has_yearly_ensemble=sources.metric_dir(slug, "yearly_ensemble", level).is_dir(),
            has_yearly_models=sources.metric_dir(slug, "yearly_models", level).is_dir(),
        )
    return entries
