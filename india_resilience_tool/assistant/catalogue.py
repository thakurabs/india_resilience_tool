"""Metric catalogue: what each permitted metric is and what is published for it.

Labels, units, descriptions, ranking direction and statistics come from ``metrics_registry``
(``ASSISTANT_LABELS`` overrides three labels: two colliding names, CHG-1069d, and the 30 °C hot-day
count, CHG-1106).
Scenario and period combinations are a fixed mapping (CHG-1064): on 2026-12-02 all 60
permitted metrics published the same combinations in every state, in three groups (standard,
present-day flood snapshot, sea level without historical runs). The catalogue therefore reads
no files; the reader checks each master it opens against this mapping and fails loudly if a
republish changed the columns (``missing_columns``). Only the metrics published in the web tool
are catalogued (CHG-1013). Which metric answers a question is chosen by the model from the
metric cards (CHG-1015), not by code.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional

from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS, require_permitted
from india_resilience_tool.assistant.plain_labels import plain_name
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

#: Published scenario-period pairs (CHG-1064). Statistics come from the registry's
#: ``supported_statistics``. Checked against every master the reader opens.
FUTURE_PERIODS: tuple[str, ...] = ("2020-2040", "2040-2060", "2060-2080")
FUTURE_PAIRS: tuple[tuple[str, str], ...] = tuple(
    (scenario, period) for scenario in ("ssp245", "ssp585") for period in FUTURE_PERIODS)
STANDARD_PAIRS: tuple[tuple[str, str], ...] = (("historical", "1990-2010"), *FUTURE_PAIRS)
#: Present-day layers with one value and no scenario (JRC river flood).
SNAPSHOT_METRICS = frozenset({"jrc_flood_depth_rp100", "jrc_flood_extent_rp100"})
#: Metrics published for future periods only (AR6 sea level has no historical model runs).
FUTURE_ONLY_METRICS = frozenset({"relative_sea_level_change_mm"})
#: Why a future-only metric is shown without the default 1990-2010 comparison (S1, CHG-1162): its values are
#: already a change from the measure's own reference period (metric card: from the 1995-2014 average).
FUTURE_ONLY_NOTES: dict[str, str] = {
    "relative_sea_level_change_mm": "Sea-level rise is published only as projections: each value is already the "
                                    "rise from the 1995–2014 average, so it is not compared with 1990–2010.",
}

SCENARIO_LABELS: dict[str, str] = {
    "historical": "historical model runs",
    "ssp245": "SSP2-4.5 (intermediate emissions)",
    "ssp585": "SSP5-8.5 (very high emissions)",
    "snapshot": "present-day snapshot",
}


def selection_words(scenario: Optional[str], period: Optional[str]) -> str:
    """A scenario and period in words for the reader, never as codes (CHG-1082 phase 1).

    ``("ssp585", "2040-2060")`` -> "2040-2060 under SSP5-8.5 (very high emissions)";
    ``("historical", "1990-2010")`` -> "1990-2010 (historical model runs)".
    """
    if scenario == "snapshot" or period in (None, "", "Current"):
        return SCENARIO_LABELS.get(scenario or "", scenario or "") or str(period or "")
    if scenario == "historical":
        return f"{period} ({SCENARIO_LABELS['historical']})"
    return f"{period} under {SCENARIO_LABELS.get(scenario or '', scenario or '')}"


def column_words(column: str) -> str:
    """A published master column (``metric__scenario__period__statistic``) in words, for method notes."""
    parts = column.split("__")
    if len(parts) != 4:
        return column
    _, scenario, period, statistic = parts
    return f"{selection_words(scenario, period)}, {statistic} of the climate models"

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

#: Why no per-model figures are given for a measure whose published period value is the longest spell in the period
#: (user-approved wording, 2026-12-24, CHG-1253; see ``yearly_models_match_published``).
PERIOD_MAX_NOTE = ("No model range or model count is given for this measure: its published value is the longest drought "
                   "in each period, which the yearly model values cannot reproduce.")
#: Notes shown with a profile row (user-approved wording, 2026-11-29, CHG-1039), and since CHG-1233 with every result
#: that uses the measure. CHG-1253 adds the SPI longest-spell measures (registry period rollup "period_max").
PROFILE_ROW_NOTES: dict[str, str] = {
    "pr_consecutive_dry_days_lt1mm": (
        "Climate models project more monsoon rain for most of India, so yearly drought measures like this one "
        "show little change. This measure counts the longest dry run of the year, which always falls in the dry "
        "season. It cannot show dry breaks during the monsoon, which are shorter but matter most for crops and "
        "water. A small change here does not mean drought risk will stay the same."),
    "spi3_max_spell_lt_minus1": PERIOD_MAX_NOTE,
    "spi6_max_spell_lt_minus1": PERIOD_MAX_NOTE,
    "spi12_max_spell_lt_minus1": PERIOD_MAX_NOTE,
}
#: CHG-1327: the same limit in short, for inside a write-up, which is pasted where the notes above do not follow.
WRITE_UP_LIMITS: dict[str, str] = {
    "pr_consecutive_dry_days_lt1mm": (
        "The longest dry spell of the year falls in the dry season. It cannot show dry breaks during the monsoon, and a "
        "small change in it does not mean that drought stays the same."),
}
#: Sea level blank inland. User decision 2026-12-17 (S1, CHG-1162): states the published rule (metric card: units
#: within 1 km of the coastline) instead of "not on the coast", which read wrongly for Kolkata on the tidal Hooghly.
#: Earlier wording (2026-12-13) replaced the district-only text of CHG-1039 for inland blocks such as Satyavedu.
SEA_LEVEL_BLANK_NOTE = ("outside the coastal band used for sea-level rise (values are published only for districts "
                        "and blocks within 1 km of the coastline)")
#: Why a profile row is blank when the blank is expected (CHG-1039).
PROFILE_BLANK_NOTES: dict[str, str] = {
    "relative_sea_level_change_mm": SEA_LEVEL_BLANK_NOTE,
}

#: Ask IRT-only labels where a registry label collides with another metric's everyday name (user ruling
#: 2026-12-04, CHG-1069d). "Hot days" are the absolute counts and "warm nights" the tropical-night counts
#: (label concepts A8 and A1); the percentile indices measure heat unusual for the place. Dashboard labels
#: are unchanged.
ASSISTANT_LABELS: dict[str, str] = {
    "tx90p_hot_days_pct": "Unusually Hot Days (TX90p)",
    "tn90p_warm_nights_pct": "Unusually Warm Nights (TN90p)",
    # "Hot days" is everyday wording for either absolute count (30 °C or 35 °C, concept A8), so it must not
    # name one of them: the model chooses and discloses (user decision D3, 2026-12-08, CHG-1106). In Nagpur
    # the 30 °C count is about 294 days a year, a measure that barely changes.
    "txge30_hot_days": "Days at or Above 30°C (TX ≥ 30°C)",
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

    @property
    def name(self) -> str:
        """The plain, code-free name users see (CHG-1119); ``label`` keeps the code for the model."""
        return plain_name(self.slug, self.label)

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


def published_selections(slug: str) -> frozenset[MasterSelection]:
    """The (scenario, period, statistic) combinations published for ``slug`` (CHG-1064 mapping)."""
    if slug in SNAPSHOT_METRICS:
        return frozenset({(*SNAPSHOT, "mean")})
    pairs = FUTURE_PAIRS if slug in FUTURE_ONLY_METRICS else STANDARD_PAIRS
    statistics = METRICS_BY_SLUG[slug].supported_statistics
    return frozenset((scenario, period, statistic) for scenario, period in pairs for statistic in statistics)


def missing_columns(slug: str, columns: Iterable[str]) -> list[str]:
    """Columns the mapping promises for ``slug`` that a published master lacks, sorted."""
    prefix = METRICS_BY_SLUG[slug].periods_metric_col
    expected = {f"{prefix}__{scenario}__{period}__{statistic}"
                for scenario, period, statistic in published_selections(slug)}
    return sorted(expected - set(columns))


def yearly_models_match_published(slug: str) -> bool:
    """Whether a metric's published period value is the mean of its yearly values (CHG-1253).

    Every per-model figure (the ranking's median across models and model range, models selecting a place, models
    showing an increase, paired differences between places, models_agree, model screening counts) is a period mean
    of the yearly model files. It describes the published value only when the registry rolls the yearly values up
    by their mean. The SPI longest-spell measures roll up by the period maximum ("period_max"), so a mean of their
    yearly values is another quantity under the same label (persona run g1q PD-07: Kodagu's longest 12-month drought
    ranked at 0.9 months, published 6.2). The registry's declared rollup decides, not the measure's name: the longest
    dry spell is a yearly mean and keeps its per-model figures.
    """
    return (METRICS_BY_SLUG[slug].params or {}).get("period_rollup", "period_mean") == "period_mean"


def build_catalogue(bundle_root: "Path | DataSources", slugs: tuple[str, ...] = ALL_METRICS, *,
                    level: str = "district") -> dict[str, MetricEntry]:
    """Build catalogue entries from the registry and the published-selection mapping.

    No metric file is opened (CHG-1064): the selections come from ``published_selections``
    and the states from the folder listing. Metrics without published masters at ``level``
    are left out. Paths come from ``DataSources`` (CHG-1046); a plain bundle path is
    resolved the same way.

    Raises:
        MetricNotPermitted: if a slug is not published in the web tool.
    """
    sources = bundle_root if isinstance(bundle_root, DataSources) else resolve_sources(Path(bundle_root))
    entries: dict[str, MetricEntry] = {}
    for slug in slugs:
        require_permitted(slug)  # Only metrics published in the web tool (CHG-1013).
        spec = METRICS_BY_SLUG[slug]
        states = sources.states(slug, "masters", level)
        if not states:
            continue
        published = published_selections(slug)
        selections = {state: published for state in states}
        entries[slug] = MetricEntry(
            slug=slug,
            label=ASSISTANT_LABELS.get(slug, spec.label.strip()),
            units=spec.display_units or spec.units or "",
            column_prefix=spec.periods_metric_col,
            higher_is_worse=bool(spec.rank_higher_is_worse),
            description=(spec.description or "").strip(),
            master_selections=selections,
            has_yearly_ensemble=sources.metric_dir(slug, "yearly_ensemble", level).is_dir(),
            # CHG-1253: per-model figures only where they describe the published value.
            has_yearly_models=(sources.metric_dir(slug, "yearly_models", level).is_dir()
                               and yearly_models_match_published(slug)),
        )
    return entries
