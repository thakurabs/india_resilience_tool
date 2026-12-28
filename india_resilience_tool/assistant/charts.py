"""Charts for Ask IRT answers in the CLI (BL-0046, CHG-1277; design ``assistant/design_charts_cli.md``).

Code picks one chart from the tool the model chose (decision D1): the tool already stands for the question type. A
chart is built only from the tool result: every plotted value is a value of the result's rows, and a model range
comes from the per-model values the tool read (``model_ranges``, never sent to the model). The model writes no
chart and passes no chart numbers.

This module describes a chart (``ChartSpec``) and holds the rules of design §4; ``chart_text`` draws it in the
terminal and ``chart_image`` draws it as an image with seaborn. No plotting imports here.

Phase 1: ``change_over_time`` (trend) and ``compare_places`` (comparison).
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Optional

from india_resilience_tool.assistant.catalogue import FUTURE_ONLY_NOTES

#: The tools that get a chart in this phase, by chart kind.
CHART_KINDS: dict[str, str] = {"change_over_time": "trend", "compare_places": "compare"}

#: Scenario columns of a ``change_over_time`` result, and their names in words first (C3).
SCENARIO_COLUMNS: dict[str, tuple[str, str]] = {
    "SSP2-4.5": ("ssp245", "intermediate emissions (SSP2-4.5)"),
    "SSP5-8.5": ("ssp585", "very high emissions (SSP5-8.5)"),
}
REFERENCE_SUFFIX = " (reference)"
MODEL_NOTE = "Model estimates, not observations."
SEA_LEVEL_SLUG = "relative_sea_level_change_mm"


@dataclass(frozen=True)
class Series:
    """One line or bar group: a label and one value per category (None where nothing is published)."""

    label: str
    values: tuple[Optional[float], ...]
    #: The lowest and highest model value per category, where the result carries them (images only, design D3).
    low: Optional[tuple[Optional[float], ...]] = None
    high: Optional[tuple[Optional[float], ...]] = None


@dataclass(frozen=True)
class Panel:
    """One set of axes: a measure with its units, categories along the axis, and the series drawn on them."""

    title: str
    units: str
    categories: tuple[str, ...]
    series: tuple[Series, ...]
    #: A threshold the user stated (``change_over_time``), drawn as a line.
    threshold: Optional[float] = None


@dataclass(frozen=True)
class ChartSpec:
    """A chart for one tool result: its kind, title, panels and the disclosures written under it."""

    kind: str
    title: str
    panels: tuple[Panel, ...]
    notes: tuple[str, ...] = field(default_factory=tuple)
    slug: str = ""

    def values(self) -> list[float]:
        """Every plotted value (not the model ranges), for the faithfulness check."""
        return [v for p in self.panels for s in p.series for v in s.values if v is not None]

    def as_dict(self) -> dict[str, Any]:
        """A JSON-safe form for ``Answer.chart``; ``points`` counts the plotted values (conversation log)."""
        return {**asdict(self), "points": len(self.values())}


def _number(value: Any) -> Optional[float]:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number else None  # NaN is not a value


def _notes(outcome: Any, entry: Any) -> tuple[str, ...]:
    """The disclosures every chart carries (design §4), written by code from the result."""
    payload = outcome.payload
    notes: list[str] = []
    statistic = payload.get("statistic") or getattr(outcome.plan, "statistic", None)
    if entry is not None and getattr(entry, "is_snapshot", False):
        notes.append("Present-day river-flood model (JRC); no future scenarios.")
    elif entry is not None and entry.slug == SEA_LEVEL_SLUG:
        notes.append("IPCC AR6 projections of relative sea-level change. " + FUTURE_ONLY_NOTES[SEA_LEVEL_SLUG]
                     + " Each period stands for one year: 2030, 2050 and 2070.")
    else:
        if statistic:
            notes.append(f"Each value is the {statistic} of the climate models.")
        notes.append(MODEL_NOTE)
    if entry is not None and not entry.higher_is_worse:
        notes.append("Lower values mean more hazard.")
    return tuple(notes)


def _trend(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    payload, plan = outcome.payload, outcome.plan
    entry = plan.metrics[0] if plan is not None and plan.metrics else None
    rows = payload.get("rows") or []
    columns = [c for c in payload.get("columns") or [] if c in SCENARIO_COLUMNS]
    if not rows or not columns:
        return None, "no scenario values to draw"
    categories = tuple(str(r.get("period", "")).replace(REFERENCE_SUFFIX, "") for r in rows)
    ranges = (getattr(outcome, "chart_data", None) or {}).get("model_ranges") or {}
    series = []
    for column in columns:
        code, words = SCENARIO_COLUMNS[column]
        values = tuple(_number(r.get(column)) for r in rows)
        keys = [("historical" if REFERENCE_SUFFIX in str(r.get("period", "")) else code) + "|" + period
                for r, period in zip(rows, categories)]
        low = tuple(ranges[k][0] if k in ranges else None for k in keys) if ranges else None
        high = tuple(ranges[k][1] if k in ranges else None for k in keys) if ranges else None
        series.append(Series(words, values, low, high))
    if all(sum(v is not None for v in s.values) < 2 for s in series):
        return None, "fewer than two periods have values"
    units = getattr(entry, "units", "") if entry is not None else ""
    name = entry.name if entry is not None else "Measure"
    place = plan.places[0].label if plan is not None and plan.places else ""
    threshold = _number((getattr(outcome.result, "facts", None) or {}).get("threshold"))
    title = f"{name}, {place}" if place else name
    panel = Panel(f"{name} ({units})" if units else name, units, categories, tuple(series), threshold)
    return ChartSpec("trend", title, (panel,), _notes(outcome, entry), getattr(entry, "slug", "")), None


def _compare(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    payload, plan = outcome.payload, outcome.plan
    rows = payload.get("rows") or []
    columns = payload.get("columns") or []
    periods = [c for c in columns if c not in ("indicator", "units", "place", "change")]
    if not rows or not periods:
        return None, "no values to draw"
    panels = []
    for indicator in dict.fromkeys(r.get("indicator") for r in rows):
        own = [r for r in rows if r.get("indicator") == indicator]
        places = tuple(str(r.get("place", "")) for r in own)
        series = tuple(Series(period, tuple(_number(r.get(period)) for r in own)) for period in periods)
        if sum(v is not None for s in series for v in s.values) < 2:
            continue
        units = str(own[0].get("units") or "")
        panels.append(Panel(f"{indicator} ({units})" if units else str(indicator), units, places, series))
    if not panels:
        return None, "fewer than two values to compare"
    entries = list(plan.metrics) if plan is not None and plan.metrics else []
    notes = list(_notes(outcome, entries[0] if entries else None))
    if any(not e.higher_is_worse for e in entries[1:]) and "Lower values mean more hazard." not in notes:
        notes.append("For some measures here, lower values mean more hazard.")
    if payload.get("scenario_in_words") and not any(getattr(e, "is_snapshot", False) for e in entries):
        notes.insert(0, f"Future values: {payload['scenario_in_words']}.")
    names = list(dict.fromkeys(str(r.get("place", "")).split(",")[0].strip() for r in rows))
    joined = names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]
    title = f"{joined}: {' and '.join(periods)}"
    return ChartSpec("compare", title, tuple(panels), tuple(notes),
                     ",".join(e.slug for e in entries)), None


def build_chart(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    """The chart for one tool result, or None and the reason it gets none (design §4)."""
    kind = CHART_KINDS.get(getattr(outcome, "name", ""))
    if kind is None:
        return None, "no chart for this tool"
    if getattr(outcome, "error", None):
        return None, "the tool call failed"
    builder = {"trend": _trend, "compare": _compare}[kind]
    return builder(outcome)


def main_chart(outcomes: list[Any]) -> tuple[Optional[ChartSpec], Optional[str]]:
    """The chart for a turn: the last successful result of a charted tool (one chart per reply, design D6)."""
    for outcome in reversed(outcomes):
        if getattr(outcome, "name", "") in CHART_KINDS and not getattr(outcome, "error", None):
            return build_chart(outcome)
    return None, None
