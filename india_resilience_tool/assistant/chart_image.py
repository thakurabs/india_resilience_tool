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

from india_resilience_tool.assistant.charts import MAX_BARS, ChartSpec, Panel
from india_resilience_tool.assistant.operations import decimals

FORMATS = ("png", "pdf", "svg")
#: Print-quality resolution for PNG (user, 2026-12-28); PDF and SVG are vector.
PNG_DPI = 300
#: Characters per line of a wrapped place name under a comparison bar (CHG-1281).
LABEL_WRAP = 22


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
        ax.bar_label(container, fmt=f"%.{decimals(panel.units)}f", fontsize=7, padding=2)
    # CHG-1281: long place names ("Bhiwandi block, Thane district, Maharashtra") are wrapped so they do not run into
    # each other; one series (one period, named in the chart title) gets no legend, which could cover a value.
    ax.set_xticks(range(len(panel.categories)), [textwrap.fill(c, LABEL_WRAP) for c in panel.categories])
    if len(panel.series) == 1:
        if ax.get_legend() is not None:
            ax.get_legend().remove()
    else:
        ax.legend(frameon=False, fontsize=8, title=None)
    ax.margins(y=0.12)
    ax.tick_params(axis="x", labelsize=8)


def _ranked(ax: Any, panel: Panel, palette: list) -> None:
    """A ranking (CHG-1278): horizontal bars in rank order, model min-max whiskers, the asked place highlighted."""
    import seaborn as sns
    frame = _frame(panel)
    check_one_row_per_bar(frame)
    flags = list(panel.highlight) if panel.highlight else [False] * len(panel.categories)
    frame["asked"] = [flags[int(i)] for i in frame["position"]]
    sns.barplot(data=frame, x="value", y="category", hue="asked", order=list(panel.categories), dodge=False,
                palette={False: palette[0], True: palette[1]}, errorbar=None, legend=False, ax=ax)
    series = panel.series[0]
    if series.low is not None and series.high is not None:
        for i, (value, lo, hi) in enumerate(zip(series.values, series.low, series.high)):
            if value is not None and lo is not None and hi is not None:
                ax.errorbar(value, i, xerr=[[max(0.0, value - lo)], [max(0.0, hi - value)]], fmt="none", ecolor="0.3", capsize=3,
                            linewidth=1)
    for i, value in enumerate(series.values):
        if value is not None:  # past the whisker, so the label and the whisker do not overlap
            end = series.high[i] if series.high is not None and series.high[i] is not None else value
            ax.text(max(value, end), i, f"  {value:,.{decimals(panel.units)}f}", va="center", ha="left", fontsize=7, color="0.2")
    ax.margins(x=0.12)
    ax.set_ylabel("")
    ax.set_xlabel(panel.units)
    ax.tick_params(axis="y", labelsize=8)


def _scatter(ax: Any, panel: Panel, palette: list) -> None:
    """A two-cutoff screen (CHG-1278): every place on both measures, the user's cutoffs, matches highlighted."""
    import pandas as pd
    import seaborn as sns
    x, y = panel.series[0], panel.series[1]
    flags = list(panel.highlight) if panel.highlight else [False] * len(panel.categories)
    frame = pd.DataFrame({"place": panel.categories, "x": x.values, "y": y.values,
                          "meets every cutoff": ["yes" if f else "no" for f in flags]}).dropna()
    sns.scatterplot(data=frame, x="x", y="y", hue="meets every cutoff", hue_order=["yes", "no"],
                    palette={"yes": palette[1], "no": "0.7"}, s=40, ax=ax)
    for value, axis in zip(panel.cutoffs, ("x", "y")):
        (ax.axvline if axis == "x" else ax.axhline)(value, linestyle="--", color="0.35", linewidth=1)
    matches = frame[frame["meets every cutoff"] == "yes"]
    for _, row in matches.head(MAX_BARS).iterrows():
        ax.annotate(row["place"], (row["x"], row["y"]), fontsize=6, xytext=(3, 3), textcoords="offset points")
    ax.set_xlabel(f"{x.label} ({panel.comparators[0]} {panel.cutoffs[0]:g})", fontsize=9)
    ax.set_ylabel(f"{y.label} ({panel.comparators[1]} {panel.cutoffs[1]:g})", fontsize=9)
    ax.legend(frameon=False, fontsize=8, title="meets every cutoff", title_fontsize=8)


def _pair(ax: Any, panel: Panel, palette: list) -> None:
    """One hazard of a profile (CHG-1278): 1990-2010 and the future period on the hazard's own scale."""
    import seaborn as sns
    frame = _frame(panel)
    check_one_row_per_bar(frame)
    sns.barplot(data=frame, x="category", y="value", hue="category", order=list(panel.categories),
                palette=palette[:2], errorbar=None, legend=False, ax=ax)
    for container in ax.containers:
        ax.bar_label(container, fmt=f"%.{decimals(panel.units)}f", fontsize=7, padding=2)
    ax.tick_params(axis="both", labelsize=7)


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
    draw = {"trend": _trend, "compare": _bars, "rank": _ranked, "screen": _scatter, "profile": _pair}[spec.kind]
    columns = min(count, 3) if spec.kind == "profile" else count
    grid_rows = -(-count // columns)
    if spec.kind == "rank":
        size = (7.5, max(3.2, 0.42 * len(spec.panels[0].categories) + 1.6))
    elif spec.kind == "profile":
        size = (10.5, 2.9 * grid_rows + 1.2)
    else:
        size = (max(6.5, 4.2 * count), 4.6)
    figure, axes = plt.subplots(grid_rows, columns, figsize=size, squeeze=False)
    flat = [ax for row in axes for ax in row]
    for ax, panel in zip(flat, spec.panels):
        draw(ax, panel, palette)
        if spec.kind == "profile":  # hazard on one line, the measure and units under it
            hazard, _, measure = panel.title.partition(": ")
            detail = textwrap.fill(measure + (f" ({panel.units})" if panel.units else ""), 48)
            ax.set_title(f"{hazard}\n{detail}", fontsize=8, loc="left")
        elif count > 1:  # one panel: the figure title already names the measure
            ax.set_title(panel.title, fontsize=10, loc="left")
        if spec.kind in ("trend", "compare", "profile"):
            ax.set_xlabel("")
            ax.set_ylabel(panel.units if spec.kind != "profile" else "")
    for ax in flat[count:]:
        ax.set_visible(False)
    single_units = spec.panels[0].units if count == 1 and spec.kind in ("trend", "compare") else ""
    title = f"{spec.title} ({single_units})" if single_units else spec.title
    figure.suptitle(title, x=0.01, y=0.99, ha="left", fontsize=12, fontweight="bold")
    footer = "\n".join(textwrap.fill(n, 130) for n in spec.notes)
    lines = footer.count("\n") + 1
    # CHG-1281: room for wrapped place names under comparison bars, so they do not run into the notes.
    tick_lines = (max(textwrap.fill(c, LABEL_WRAP).count("\n") + 1 for p in spec.panels for c in p.categories)
                  if spec.kind == "compare" else 1)
    figure.text(0.01, 0.01, footer, ha="left", va="bottom", fontsize=7, color="0.35")
    height = size[1]
    figure.subplots_adjust(left=0.24 if spec.kind == "rank" else 0.09 if count == 1 else 0.06, right=0.97,
                           top=1 - (0.95 if spec.kind == "profile" else 0.55) / height,
                           bottom=(0.45 + 0.16 * lines + 0.17 * (tick_lines - 1)) / height,
                           wspace=0.25, hspace=0.6)
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / _file_name(spec, fmt)
    number = 2
    while path.exists():  # CHG-1282: two charts of one reply can share a second and a measure; never overwrite
        path = folder / f"{Path(_file_name(spec, fmt)).stem}-{number}.{fmt}"
        number += 1
    figure.savefig(path, dpi=PNG_DPI if fmt == "png" else None, bbox_inches="tight")
    plt.close(figure)
    return path
