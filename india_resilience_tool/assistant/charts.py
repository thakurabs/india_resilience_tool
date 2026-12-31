"""Charts for Ask IRT answers in the CLI (BL-0046, CHG-1277; design ``assistant/design_charts_cli.md``).

Code picks the chart from the tool the model chose (decision D1): the tool already stands for the question type. A
chart is built only from the tool result: every plotted value is a value of the result's rows, and a model range
comes from the per-model values the tool read (``model_ranges``, never sent to the model). The model writes no
chart and passes no chart numbers.

This module describes a chart (``ChartSpec``) and holds the rules of design §4; ``chart_text`` draws it in the
terminal and ``chart_image`` draws it as an image with seaborn. No plotting imports here.

Phase 1 (CHG-1277): ``change_over_time`` (trend) and ``compare_places`` (comparison). Phase 2 (CHG-1278):
``rank_places`` (ranking), ``screen_places`` with two cutoffs (screen) and ``place_profile`` (profile). CHG-1282:
a reply with several charted results gets one chart per result (``turn_charts``), merged where they share measures,
at most three.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any, Optional

from india_resilience_tool.assistant.catalogue import FUTURE_ONLY_NOTES, PROFILE_HEADLINES
from india_resilience_tool.config.metrics_registry import METRICS_BY_SLUG

#: The tools that get a chart, by chart kind.
CHART_KINDS: dict[str, str] = {"change_over_time": "trend", "compare_places": "compare", "rank_places": "rank",
                               "screen_places": "screen", "place_profile": "profile"}
#: Design §4: at most this many bars or labelled points.
MAX_BARS = 15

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
    #: CHG-1278: categories to highlight (the asked place in a ranking; places meeting every cutoff in a screen).
    highlight: tuple[bool, ...] = ()
    #: CHG-1278 (screen): each series' cutoff and comparator, as the user stated them.
    cutoffs: tuple[Optional[float], ...] = ()
    comparators: tuple[str, ...] = ()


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


def spec_from_dict(chart: Any) -> Optional[ChartSpec]:
    """A ``ChartSpec`` back from its stored form (``ChartSpec.as_dict``, ``Answer.chart``, a persona turn record);
    None when ``chart`` is not an agent chart (CHG-1277; shared with the judge check since CHG-1279)."""
    if not isinstance(chart, dict) or "panels" not in chart:
        return None
    panels = tuple(Panel(p["title"], p["units"], tuple(p["categories"]),
                         tuple(Series(s["label"], tuple(s["values"]), tuple(s["low"]) if s.get("low") else None,
                                      tuple(s["high"]) if s.get("high") else None) for s in p["series"]),
                         p.get("threshold"), tuple(p.get("highlight") or ()), tuple(p.get("cutoffs") or ()),
                         tuple(p.get("comparators") or ())) for p in chart["panels"])
    return ChartSpec(chart["kind"], chart["title"], panels, tuple(chart.get("notes") or ()), chart.get("slug", ""))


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
            word = str(statistic).replace(" across models", "")  # a ranking's "median across models"
            notes.append(f"Each value is the {word} of the climate models.")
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


def _compare_wide(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    """A comparison table with one column per place (``compare_places`` without the 1990-2010 reference): one panel
    per measure, the places as bars, one series for the period shown (CHG-1281).

    The table's other columns (the paired model differences for two places) are not values of a place and are not
    drawn; read as periods they had drawn "matched models" as bars and left a blank category (persona run 8).
    """
    payload, plan = outcome.payload, outcome.plan
    rows = payload.get("rows") or []
    columns = payload.get("columns") or []
    labels = {p.label for p in (plan.places if plan is not None else [])}
    places = [c for c in columns if c in labels]
    if not rows or len(places) < 2:
        return None, "no values to draw"
    period = "present day" if getattr(plan, "snapshot", False) else str(getattr(plan, "period", None) or "")
    panels = []
    for row in rows:
        values = tuple(_number(row.get(place)) for place in places)
        if sum(v is not None for v in values) < 2:
            continue
        units = str(row.get("units") or "")
        indicator = str(row.get("indicator", ""))
        panels.append(Panel(f"{indicator} ({units})" if units else indicator, units, tuple(places),
                            (Series(period or "value", values),)))
    if not panels:
        return None, "fewer than two values to compare"
    entries = list(plan.metrics) if plan is not None and plan.metrics else []
    notes = list(_notes(outcome, entries[0] if entries else None))
    if any(not e.higher_is_worse for e in entries[1:]) and "Lower values mean more hazard." not in notes:
        notes.append("For some measures here, lower values mean more hazard.")
    if payload.get("scenario_in_words") and not any(getattr(e, "is_snapshot", False) for e in entries):
        notes.insert(0, f"Future values: {payload['scenario_in_words']}.")
    names = list(dict.fromkeys(p.split(",")[0].strip() for p in places))
    joined = ", ".join(names[:-1]) + " and " + names[-1]
    return ChartSpec("compare", f"{joined}: {period}" if period else joined, tuple(panels), tuple(notes),
                     ",".join(e.slug for e in entries)), None


def _compare(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    payload, plan = outcome.payload, outcome.plan
    rows = payload.get("rows") or []
    columns = payload.get("columns") or []
    if rows and "place" not in columns:
        return _compare_wide(outcome)
    # The columns of the table the user sees: the model's also hold a % change and a multiple (CHG-1333, review B48), not values.
    periods = [c for c in (getattr(outcome.result, "columns", None) or columns) if c not in ("indicator", "units", "place", "change")]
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


def _rank(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    payload, plan = outcome.payload, outcome.plan
    rows = payload.get("rows") or []
    if len(rows) < 2:
        return None, "fewer than two places ranked"
    if sum(_number(r.get("value")) is not None for r in rows) < 2:
        # CHG-1314 (review B32): ``models_agree`` ranks districts by a count of models, with no value of the measure
        # to draw; its empty bars crashed the text chart and ended the chat.
        return None, "no values to draw (the result counts models)"
    entry = plan.metrics[0] if plan is not None and plan.metrics else None
    name_column = "block" if "block" in (payload.get("columns") or []) else "district"
    shown = rows[:MAX_BARS]
    labels = tuple(str(r.get(name_column, "")) for r in shown)
    # Only an asked place at the ranked level is marked: a district that scopes a block ranking is not one of the
    # ranked blocks, even when a block shares its name (Bargarh block in Bargarh district).
    asked = {p.label.split(",")[0].strip() for p in (plan.places if plan is not None else [])
             if getattr(p, "level", None) == name_column}
    low = tuple(_number(r.get("Model minimum")) for r in shown)
    high = tuple(_number(r.get("Model maximum")) for r in shown)
    has_range = any(v is not None for v in low)
    series = Series(getattr(entry, "name", "value"), tuple(_number(r.get("value")) for r in shown),
                    low if has_range else None, high if has_range else None)
    units = getattr(entry, "units", "") if entry is not None else ""
    title = str((outcome.table or {}).get("title") or getattr(entry, "name", "Ranking"))
    if len(rows) > MAX_BARS:
        title += f" (top {MAX_BARS} of {len(rows)})"
    panel = Panel(f"{getattr(entry, 'name', '')} ({units})" if units else getattr(entry, "name", ""), units, labels,
                  (series,), highlight=tuple(label in asked for label in labels) if asked else ())
    notes = list(_notes(outcome, entry))
    if payload.get("scenario_in_words") and not getattr(entry, "is_snapshot", False):
        notes.insert(0, f"Scenario: {payload['scenario_in_words']}.")
    if has_range:
        notes.append("Whiskers: the lowest and highest climate model.")
    return ChartSpec("rank", title, (panel,), tuple(notes), getattr(entry, "slug", "")), None


def _screen(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    payload, plan = outcome.payload, outcome.plan
    conditions = list(getattr(plan, "conditions", None) or [])
    if len(conditions) != 2:
        return None, "a screen chart needs exactly two cutoffs"
    table = outcome.table or {}  # CHG-1313: every place screened; the model may have been sent fewer
    rows, columns = table.get("rows") or [], table.get("columns") or []
    measure_columns = []
    for entry, _ in conditions:
        column = next((c for c in columns if c.startswith(entry.name)), None)
        if column is None:
            return None, "a screened measure has no column"
        measure_columns.append(column)
    name_column = "block" if "block" in columns else "district"
    points = [r for r in rows if all(_number(r.get(c)) is not None for c in measure_columns)]
    if len(points) < 2:
        return None, "fewer than two places with both values"
    met = tuple(str(r.get("Criteria met", "")).startswith(f"{len(conditions)} of") for r in points)
    series = tuple(Series(c, tuple(_number(r.get(c)) for r in points)) for c in measure_columns)
    panel = Panel("", "", tuple(str(r.get(name_column, "")) for r in points), series, highlight=met,
                  cutoffs=tuple(float(cond.value) for _, cond in conditions),
                  comparators=tuple(cond.comparator for _, cond in conditions))
    entries = [entry for entry, _ in conditions]
    notes = list(_notes(outcome, entries[0]))
    if any(not e.higher_is_worse for e in entries) and "Lower values mean more hazard." not in notes:
        notes.append("For a measure here, lower values mean more hazard.")
    if payload.get("scenario_in_words"):
        notes.insert(0, f"Scenario: {payload['scenario_in_words']}.")
    notes.insert(0, f"{sum(met)} of {len(points)} places meet both cutoffs (the cutoffs are yours).")
    title = str((outcome.table or {}).get("title") or "Places meeting the cutoffs")
    return ChartSpec("screen", title, (panel,), tuple(notes), ",".join(e.slug for e in entries)), None


#: Headline hazard -> its measure's registry entry, for the profile's direction notes.
_PROFILE_SLUGS: dict[str, str] = {hazard: slugs[0] for hazard, slugs in PROFILE_HEADLINES}


def _profile(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    payload, plan = outcome.payload, outcome.plan
    rows = payload.get("rows") or []
    future = getattr(plan, "period", None) or "future"
    panels, skipped, lower = [], [], []
    for row in rows:
        reference, value = _number(row.get("reference")), _number(row.get("future"))
        hazard = str(row.get("hazard", ""))
        if reference is None or value is None:
            skipped.append(hazard)
            continue
        units = str(row.get("units") or "")
        spec = METRICS_BY_SLUG.get(_PROFILE_SLUGS.get(hazard, ""))
        if spec is not None and not spec.rank_higher_is_worse:
            lower.append(hazard)
        panels.append(Panel(f"{hazard}: {row.get('metric', '')}", units, ("1990-2010", future),
                            (Series("", (reference, value)),)))
    if len(panels) < 1:
        return None, "no hazard has both a 1990-2010 and a future value"
    notes = [f"Scenario: {payload['scenario_in_words']}."] if payload.get("scenario_in_words") else []
    notes += [n for n in _notes(outcome, None) if n != "Lower values mean more hazard."]
    notes.append("Each hazard has its own scale; compare the bars within a hazard, not across hazards.")
    if lower:
        notes.append(f"Lower values mean more hazard for: {', '.join(lower)}.")
    if skipped:
        notes.append(f"Not drawn (no 1990-2010 and future pair): {', '.join(skipped)}.")
    title = str((outcome.table or {}).get("title") or "Headline climate hazards") + f": 1990-2010 and {future}"
    return ChartSpec("profile", title, tuple(panels), tuple(notes)), None


def build_chart(outcome: Any) -> tuple[Optional[ChartSpec], Optional[str]]:
    """The chart for one tool result, or None and the reason it gets none (design §4)."""
    kind = CHART_KINDS.get(getattr(outcome, "name", ""))
    if kind is None:
        return None, "no chart for this tool"
    if getattr(outcome, "error", None):
        return None, "the tool call failed"
    builder = {"trend": _trend, "compare": _compare, "rank": _rank, "screen": _screen, "profile": _profile}[kind]
    return builder(outcome)


def main_chart(outcomes: list[Any]) -> tuple[Optional[ChartSpec], Optional[str]]:
    """The first chart of a turn (``turn_charts``), or None and why; kept for callers that draw one chart."""
    charts = turn_charts(outcomes)
    if charts.specs:
        return charts.specs[0], None
    return None, (charts.skipped[0] if charts.skipped else None)


#: CHG-1282: at most this many charts under one reply (user, 2026-12-28).
MAX_CHARTS = 3
_SCENARIO_NOTES = ("Future values:", "Scenario:")


@dataclass
class TurnCharts:
    """The charts of one reply (CHG-1282): one per charted result after merging, at most ``MAX_CHARTS``."""

    specs: list[ChartSpec]
    #: Charts left out by the cap (said under the charts).
    not_drawn: int = 0
    #: Why a charted result got no chart (design §4), in the order the results ran.
    skipped: list[str] = field(default_factory=list)


def _core_notes(spec: ChartSpec) -> tuple[str, ...]:
    """A chart's notes without the scenario line: two charts merge only when the rest (statistic, source) agree."""
    return tuple(n for n in spec.notes if not n.startswith(_SCENARIO_NOTES))


def _same_axes(a: ChartSpec, b: ChartSpec) -> bool:
    return a.kind == b.kind and [p.title for p in a.panels] == [p.title for p in b.panels] and \
        _core_notes(a) == _core_notes(b)


def _merge_places(a: ChartSpec, b: ChartSpec) -> Optional[ChartSpec]:
    """Two comparisons of the same measures, period and scenario for different places, as one chart of every place
    (PD-11 split seven districts over two calls). None when they are not such a pair."""
    if a.kind != "compare" or not _same_axes(a, b) or a.notes != b.notes:
        return None
    if any([s.label for s in pa.series] != [s.label for s in pb.series] for pa, pb in zip(a.panels, b.panels)):
        return None
    panels = []
    for pa, pb in zip(a.panels, b.panels):
        extra = [i for i, c in enumerate(pb.categories) if c not in pa.categories]
        if not extra:
            return None
        series = tuple(Series(sa.label, sa.values + tuple(sb.values[i] for i in extra))
                       for sa, sb in zip(pa.series, pb.series))
        panels.append(Panel(pa.title, pa.units, pa.categories + tuple(pb.categories[i] for i in extra), series))
    names = list(dict.fromkeys(c.split(",")[0].strip() for c in panels[0].categories))
    joined = ", ".join(names[:-1]) + " and " + names[-1]
    suffix = a.title.partition(": ")[2]
    slugs = ",".join(dict.fromkeys(x for x in (a.slug + "," + b.slug).split(",") if x))
    return ChartSpec("compare", f"{joined}: {suffix}" if suffix else joined, tuple(panels), a.notes, slugs)


def _merge_scenarios(a: ChartSpec, scenario_a: str, b: ChartSpec, scenario_b: str) -> Optional[ChartSpec]:
    """The same trend or comparison under two scenarios, as one chart with a series per scenario (PD-09 asked for
    both). A series both share with the same values (the 1990-2010 reference) is drawn once."""
    if a.kind not in ("trend", "compare") or not _same_axes(a, b) or a.title.partition(": ")[0] != \
            b.title.partition(": ")[0] or not scenario_a or not scenario_b or scenario_a == scenario_b:
        return None
    if a.kind == "trend" and a.title != b.title:
        return None
    panels = []
    for pa, pb in zip(a.panels, b.panels):
        if pa.categories != pb.categories:
            return None
        series = list(pa.series)
        labels = {s.label: s for s in pa.series}
        for sb in pb.series:
            same = labels.get(sb.label)
            if same is not None and same.values == sb.values:
                continue  # the reference, shared
            if same is not None:  # a future period under each scenario
                series = [Series(f"{s.label}, {scenario_a}", s.values, s.low, s.high) if s is same else s
                          for s in series]
                series.append(Series(f"{sb.label}, {scenario_b}", sb.values, sb.low, sb.high))
            else:
                series.append(sb)
        panels.append(Panel(pa.title, pa.units, pa.categories, tuple(series), pa.threshold))
    notes = [n for n in a.notes if not n.startswith(_SCENARIO_NOTES)]
    if a.kind == "compare":
        notes.insert(0, f"Future values: {scenario_a} and {scenario_b}, as each bar says.")
    return ChartSpec(a.kind, a.title, tuple(panels), tuple(notes), a.slug)


def turn_charts(outcomes: list[Any], limit: int = MAX_CHARTS) -> TurnCharts:
    """The charts of a turn (CHG-1282, user 2026-12-28): one per successful charted result in the order they ran,
    exact repeats drawn once, comparisons of the same measures for more places and trends or comparisons under
    another scenario merged into one chart, then at most ``limit`` charts.

    Merging only puts values of the results side by side; it computes nothing. Rankings, screens and profiles are
    never merged (a ranking in another area is another question).
    """
    entries: list[tuple[ChartSpec, str]] = []
    skipped: list[str] = []
    seen: set[str] = set()
    for outcome in outcomes:
        if getattr(outcome, "name", "") not in CHART_KINDS or getattr(outcome, "error", None):
            continue
        spec, why = build_chart(outcome)
        if spec is None:
            skipped.append(why or "no chart")
            continue
        key = repr(spec.as_dict())
        if key in seen:
            continue
        seen.add(key)
        scenario = str((getattr(outcome, "payload", None) or {}).get("scenario_in_words") or "")
        for index, (earlier, earlier_scenario) in enumerate(entries):
            merged = (_merge_places(earlier, spec) if earlier_scenario == scenario else
                      _merge_scenarios(earlier, earlier_scenario, spec, scenario))
            if merged is not None:
                entries[index] = (merged, earlier_scenario if earlier_scenario == scenario else "")
                break
        else:
            entries.append((spec, scenario))
    specs = [spec for spec, _ in entries]
    return TurnCharts(specs[:limit], max(0, len(specs) - limit), skipped)
