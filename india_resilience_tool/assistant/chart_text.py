"""Text charts for the CLI: a ``ChartSpec`` drawn as block bars (BL-0046, CHG-1277; design D2, D3).

Bars only, trends included: a four-period text line is coarse and cannot show the model spread, so each period is a
bar, grouped by scenario. Bars use eighth-block characters, so lengths are proportional to the values within one
panel. When a panel has a negative value the bars start at the panel's lowest value and say so.
"""

from __future__ import annotations

from typing import Optional

from rich.console import Group
from rich.text import Text

from india_resilience_tool.assistant.charts import MAX_BARS, ChartSpec, Panel
from india_resilience_tool.assistant.operations import decimals

#: Bar width in characters at the largest value of a panel.
WIDTH = 24
_EIGHTHS = " ▏▎▍▌▋▊▉"
FULL = "█"


def bar(value: float, low: float, high: float, width: int = WIDTH) -> str:
    """A block bar for ``value`` on a scale from ``low`` (empty) to ``high`` (``width`` full blocks).

    When every value is the same (``high <= low``) the bars are full, except for zero, which is drawn empty: a panel
    of zeros (no humid-heat days in any place, persona run 8 r8b PD-02) drew full bars for 0.0 (CHG-1281).
    """
    if high <= low:
        return FULL * width if value >= high and value != 0 else ""
    eighths = round(max(0.0, min(1.0, (value - low) / (high - low))) * width * 8)
    full, part = divmod(eighths, 8)
    return FULL * full + (_EIGHTHS[part] if part else "")


def _scale(panel: Panel) -> tuple[float, float, bool]:
    values = [v for s in panel.series for v in s.values if v is not None]
    low = min(values)
    if low >= 0:
        return 0.0, max(values), False
    return low, max(values), True


def _number(value: Optional[float], units: str = "") -> str:
    if value is None:
        return "no value"
    return f"{value:,.{decimals(units)}f}"


def _label_units(label: str) -> str:
    """The unit in a screen's column heading ("... (aridity) (ratio)"), as far as it decides the decimals."""
    return "ratio" if label.rstrip().endswith("(ratio)") else ""


def panel_lines(panel: Panel, *, by_series: bool) -> list[Text]:
    """The lines of one panel: a heading per series (trends) or per category (comparisons), then bars."""
    low, high, shifted = _scale(panel)
    # CHG-1281: a comparison with one series (one period) is one line per place, under the period's name.
    single = not by_series and len(panel.series) == 1
    label_width = (max(len(c) for c in panel.categories) if by_series or single
                   else max(len(s.label) for s in panel.series))
    unit = f" {panel.units}" if panel.units else ""
    lines = [Text(panel.title, style="bold")]
    if single:
        groups = [(panel.series[0].label, list(zip(panel.categories, panel.series[0].values)))]
    elif by_series:
        groups = [(s.label, [(c, v) for c, v in zip(panel.categories, s.values)]) for s in panel.series]
    else:
        groups = [(c, [(s.label, s.values[i]) for s in panel.series]) for i, c in enumerate(panel.categories)]
    for heading, items in groups:
        lines.append(Text(f"  {heading}", style="italic"))
        for label, value in items:
            drawn = bar(value, low, high) if value is not None else ""
            line = Text(f"  {label:<{label_width}}  ")
            line.append(drawn.ljust(WIDTH), style="cyan")
            line.append(f" {_number(value, panel.units)}{unit if value is not None else ''}")
            lines.append(line)
    if panel.threshold is not None:
        lines.append(Text(f"  Your threshold: {_number(panel.threshold, panel.units)}{unit}", style="yellow"))
    if shifted:
        lines.append(Text(f"  Bars start at the lowest value shown ({_number(low, panel.units)}{unit}), not at zero.",
                          style="dim"))
    return lines


def ranked_lines(panel: Panel, marker: str = "◀ asked") -> list[Text]:
    """A ranking (CHG-1278): one bar per place in rank order; a highlighted place is marked."""
    low, high, shifted = _scale(panel)
    series = panel.series[0]
    width = max(len(c) for c in panel.categories)
    unit = f" {panel.units}" if panel.units else ""
    lines = [Text(panel.title, style="bold")]
    for i, (label, value) in enumerate(zip(panel.categories, series.values)):
        flagged = bool(panel.highlight) and panel.highlight[i]
        line = Text(f"  {label:<{width}}  ")
        line.append((bar(value, low, high) if value is not None else "").ljust(WIDTH),
                    style="yellow" if flagged else "cyan")
        line.append(f" {_number(value, panel.units)}{unit if value is not None else ''}")
        if flagged:
            line.append(f"  {marker}", style="yellow")
        lines.append(line)
    if shifted:
        lines.append(Text(f"  Bars start at the lowest value shown ({_number(low, panel.units)}{unit}), not at zero.",
                          style="dim"))
    return lines


def screen_lines(panel: Panel) -> list[Text]:
    """A screen (CHG-1278): the places meeting every cutoff as bars on the first measure, furthest past its cutoff
    first (highest first for "at least", lowest first for "at most", CHG-1313).

    A text scatter is unreadable, so the text form lists the matches; the image draws both measures.
    """
    first, second = panel.series[0], panel.series[1]
    matched = [(c, first.values[i], second.values[i]) for i, c in enumerate(panel.categories)
               if panel.highlight and panel.highlight[i]]
    matched.sort(key=lambda m: m[1] or 0, reverse=panel.comparators[0] in (">", "≥"))
    rules = "; ".join(f"{s.label} {op} {value:g}" for s, op, value in zip(panel.series, panel.comparators,
                                                                           panel.cutoffs))
    lines = [Text(f"Your cutoffs: {rules}", style="bold")]
    if not matched:
        return [*lines, Text("  No place meets every cutoff.")]
    shown = matched[:MAX_BARS]
    values = [m[1] for m in shown if m[1] is not None]
    low, high = (0.0, max(values)) if values and min(values) >= 0 else (min(values), max(values))
    width = max(len(m[0]) for m in shown)
    lines.append(Text(f"  {first.label}", style="italic"))
    for label, x, y in shown:
        line = Text(f"  {label:<{width}}  ")
        line.append(bar(x, low, high).ljust(WIDTH), style="cyan")
        line.append(f" {_number(x, _label_units(first.label))}   "
                    f"({second.label}: {_number(y, _label_units(second.label))})")
        lines.append(line)
    if len(matched) > MAX_BARS:
        # CHG-1349 (review B36): not "in the table", which shows at most ten of them.
        lines.append(Text(f"  … and {len(matched) - MAX_BARS} more meet every cutoff.", style="dim"))
    return lines


def profile_lines(panel: Panel) -> list[Text]:
    """One hazard of a profile (CHG-1278): its 1990-2010 and future bars on the hazard's own scale."""
    low, high, shifted = _scale(panel)
    unit = f" {panel.units}" if panel.units else ""
    lines = [Text(panel.title + (f" ({panel.units})" if panel.units else ""), style="bold")]
    for label, value in zip(panel.categories, panel.series[0].values):
        line = Text(f"  {label:<9}  ")
        line.append((bar(value, low, high, 16) if value is not None else "").ljust(16), style="cyan")
        line.append(f" {_number(value, panel.units)}{unit if value is not None else ''}")
        lines.append(line)
    if shifted:
        lines.append(Text(f"  Bars start at {_number(low, panel.units)}{unit}, not at zero.", style="dim"))
    return lines


def _lines(spec: ChartSpec, panel: Panel) -> list[Text]:
    if spec.kind == "rank":
        return ranked_lines(panel)
    if spec.kind == "screen":
        return screen_lines(panel)
    if spec.kind == "profile":
        return profile_lines(panel)
    return panel_lines(panel, by_series=spec.kind == "trend")


def render_text_chart(spec: ChartSpec) -> Group:
    """The chart as a ``rich`` group: title, one block per panel, and the disclosures in grey."""
    parts: list[Text] = [Text(spec.title, style="bold underline")]
    for panel in spec.panels:
        parts += [Text(""), *_lines(spec, panel)]
    parts += [Text(note, style="dim") for note in spec.notes]
    return Group(*parts)


def plain_text_chart(spec: ChartSpec) -> str:
    """The same chart as plain text (no colour), for the plain renderer and the persona runs."""
    lines = [spec.title]
    for panel in spec.panels:
        lines += [""] + [t.plain for t in _lines(spec, panel)]
    return "\n".join([*lines, *spec.notes])
