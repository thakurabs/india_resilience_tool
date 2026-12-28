"""Image charts for the CLI: a ``ChartSpec`` drawn with seaborn and saved as PNG, PDF or SVG (BL-0046, CHG-1277).

Design D4/D5 (``assistant/design_charts_cli.md``): seaborn draws only the values in the spec and computes nothing.
Line plots are called with ``estimator=None`` and ``errorbar=None``. Bar plots cannot take ``estimator=None``
(seaborn 0.13 raises), and with two rows for one bar they silently draw the mean, so the frame handed to a bar plot
has exactly one row per bar (checked, ``OneRowPerBarError``) and ``errorbar=None``. The model range is drawn from
the spec's ``low`` and ``high`` with matplotlib's ``fill_between``.

matplotlib and seaborn are imported only when an image is drawn, so the CLI starts as fast without them.
"""

from __future__ import annotations

import datetime as dt
import re
import textwrap
from pathlib import Path
from typing import Any

from india_resilience_tool.assistant.charts import ChartSpec, Panel

FORMATS = ("png", "pdf", "svg")
#: Print-quality resolution for PNG (user, 2026-12-28); PDF and SVG are vector.
PNG_DPI = 300


class OneRowPerBarError(ValueError):
    """A bar chart frame with two rows for one bar, which seaborn would average into a value no tool gave."""


def _frame(panel: Panel) -> Any:
    import pandas as pd
    rows = [{"category": c, "position": i, "series": s.label, "value": v}
            for s in panel.series for i, (c, v) in enumerate(zip(panel.categories, s.values)) if v is not None]
    return pd.DataFrame(rows, columns=["category", "position", "series", "value"])


def check_one_row_per_bar(frame: Any) -> None:
    """Refuse a frame where one bar (category and series) has more than one row."""
    if frame.duplicated(["category", "series"]).any():
        raise OneRowPerBarError("two values for one bar; seaborn would draw their mean")


def _trend(ax: Any, panel: Panel, palette: list) -> None:
    import seaborn as sns
    frame = _frame(panel)
    sns.lineplot(data=frame, x="position", y="value", hue="series", hue_order=[s.label for s in panel.series],
                 palette=palette[:len(panel.series)], marker="o", estimator=None, errorbar=None, sort=False, ax=ax)
    for series, colour in zip(panel.series, palette):
        if series.low is None or series.high is None:
            continue
        points = [(i, lo, hi) for i, (lo, hi) in enumerate(zip(series.low, series.high))
                  if lo is not None and hi is not None]
        if len(points) >= 2:
            ax.fill_between([p[0] for p in points], [p[1] for p in points], [p[2] for p in points],
                            color=colour, alpha=0.15, linewidth=0)
    if any(s.low for s in panel.series):
        ax.plot([], [], color="0.6", alpha=0.4, linewidth=8, label="range across climate models")
    if panel.threshold is not None:
        ax.axhline(panel.threshold, linestyle="--", color="0.35", linewidth=1, label="your threshold")
    ax.set_xticks(range(len(panel.categories)), panel.categories)
    ax.legend(frameon=False, fontsize=8)


def _bars(ax: Any, panel: Panel, palette: list) -> None:
    import seaborn as sns
    frame = _frame(panel)
    check_one_row_per_bar(frame)
    sns.barplot(data=frame, x="category", y="value", hue="series", hue_order=[s.label for s in panel.series],
                order=list(panel.categories), palette=palette[:len(panel.series)], errorbar=None, ax=ax)
    for container in ax.containers:
        ax.bar_label(container, fmt="%.1f", fontsize=7, padding=2)
    ax.legend(frameon=False, fontsize=8, title=None)
    ax.tick_params(axis="x", labelsize=8)


def _file_name(spec: ChartSpec, fmt: str) -> str:
    stem = re.sub(r"[^a-z0-9]+", "-", f"{spec.kind}-{spec.slug or spec.title}".lower()).strip("-")[:60]
    return f"{dt.datetime.now():%Y%m%d-%H%M%S}-{stem}.{fmt}"


def save_chart(spec: ChartSpec, folder: Path, fmt: str = "png") -> Path:
    """Draw ``spec`` with seaborn and save it in ``folder``; returns the file written.

    Raises:
        ValueError: for a format other than png, pdf or svg, or a bar frame with two rows for one bar.
        OSError: when the folder cannot be created or the file cannot be written.
    """
    if fmt not in FORMATS:
        raise ValueError(f"chart format must be one of {', '.join(FORMATS)}")
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import seaborn as sns

    sns.set_theme(style="whitegrid", context="notebook")
    palette = sns.color_palette("colorblind")
    count = len(spec.panels)
    figure, axes = plt.subplots(1, count, figsize=(max(6.5, 4.2 * count), 4.6), squeeze=False)
    for ax, panel in zip(axes[0], spec.panels):
        (_trend if spec.kind == "trend" else _bars)(ax, panel, palette)
        if count > 1:  # one panel: the figure title already names the measure
            ax.set_title(panel.title, fontsize=10, loc="left")
        ax.set_xlabel("")
        ax.set_ylabel(panel.units)
    title = spec.title if count > 1 else f"{spec.title} ({spec.panels[0].units})" if spec.panels[0].units else spec.title
    figure.suptitle(title, x=0.01, y=0.99, ha="left", fontsize=12, fontweight="bold")
    footer = "\n".join(textwrap.fill(n, 130) for n in spec.notes)
    lines = footer.count("\n") + 1
    figure.text(0.01, 0.01, footer, ha="left", va="bottom", fontsize=7, color="0.35")
    figure.subplots_adjust(left=0.09 if count == 1 else 0.06, right=0.98, top=0.88,
                           bottom=0.13 + 0.035 * lines, wspace=0.22)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / _file_name(spec, fmt)
    figure.savefig(path, dpi=PNG_DPI if fmt == "png" else None, bbox_inches="tight")
    plt.close(figure)
    return path
