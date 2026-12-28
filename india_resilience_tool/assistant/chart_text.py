"""Text charts for the CLI: a ``ChartSpec`` drawn as block bars (BL-0046, CHG-1277; design D2, D3).

Bars only, trends included: a four-period text line is coarse and cannot show the model spread, so each period is a
bar, grouped by scenario. Bars use eighth-block characters, so lengths are proportional to the values within one
panel. When a panel has a negative value the bars start at the panel's lowest value and say so.
"""

from __future__ import annotations

from typing import Optional

from rich.console import Group
from rich.text import Text

from india_resilience_tool.assistant.charts import ChartSpec, Panel

#: Bar width in characters at the largest value of a panel.
WIDTH = 24
_EIGHTHS = " ▏▎▍▌▋▊▉"
FULL = "█"


def bar(value: float, low: float, high: float, width: int = WIDTH) -> str:
    """A block bar for ``value`` on a scale from ``low`` (empty) to ``high`` (``width`` full blocks)."""
    if high <= low:
        return FULL * width if value >= high else ""
    eighths = round(max(0.0, min(1.0, (value - low) / (high - low))) * width * 8)
    full, part = divmod(eighths, 8)
    return FULL * full + (_EIGHTHS[part] if part else "")


def _scale(panel: Panel) -> tuple[float, float, bool]:
    values = [v for s in panel.series for v in s.values if v is not None]
    low = min(values)
    if low >= 0:
        return 0.0, max(values), False
    return low, max(values), True


def _number(value: Optional[float]) -> str:
    if value is None:
        return "no value"
    return f"{value:,.1f}"


def panel_lines(panel: Panel, *, by_series: bool) -> list[Text]:
    """The lines of one panel: a heading per series (trends) or per category (comparisons), then bars."""
    low, high, shifted = _scale(panel)
    label_width = max(len(c) for c in panel.categories) if by_series else max(len(s.label) for s in panel.series)
    unit = f" {panel.units}" if panel.units else ""
    lines = [Text(panel.title, style="bold")]
    groups = ([(s.label, [(c, v) for c, v in zip(panel.categories, s.values)]) for s in panel.series] if by_series
              else [(c, [(s.label, s.values[i]) for s in panel.series]) for i, c in enumerate(panel.categories)])
    for heading, items in groups:
        lines.append(Text(f"  {heading}", style="italic"))
        for label, value in items:
            drawn = bar(value, low, high) if value is not None else ""
            line = Text(f"  {label:<{label_width}}  ")
            line.append(drawn.ljust(WIDTH), style="cyan")
            line.append(f" {_number(value)}{unit if value is not None else ''}")
            lines.append(line)
    if panel.threshold is not None:
        lines.append(Text(f"  Your threshold: {_number(panel.threshold)}{unit}", style="yellow"))
    if shifted:
        lines.append(Text(f"  Bars start at the lowest value shown ({_number(low)}{unit}), not at zero.",
                          style="dim"))
    return lines


def render_text_chart(spec: ChartSpec) -> Group:
    """The chart as a ``rich`` group: title, one block per panel, and the disclosures in grey."""
    parts: list[Text] = [Text(spec.title, style="bold underline")]
    for panel in spec.panels:
        parts += [Text(""), *panel_lines(panel, by_series=spec.kind == "trend")]
    parts += [Text(note, style="dim") for note in spec.notes]
    return Group(*parts)


def plain_text_chart(spec: ChartSpec) -> str:
    """The same chart as plain text (no colour), for the plain renderer and the persona runs."""
    lines = [spec.title]
    for panel in spec.panels:
        lines += [""] + [t.plain for t in panel_lines(panel, by_series=spec.kind == "trend")]
    return "\n".join([*lines, *spec.notes])
