"""District briefing: assembled from computed results, rendered as HTML and CSV (CHG-1111, capability C-05).

Specification: ``docs/briefing_templates.md`` (district briefing approved 2026-12-08, build choices 2026-12-09).
This module reads no data. ``loop.Assistant`` gathers the results with the existing operations (profile,
block rankings within the district, period values, model agreement) and passes them in as ``BriefingData``.
Every number shown is one of the gathered values; text is written by code from fixed templates.
"""

from __future__ import annotations

import base64
import csv
import html
import io
import math
import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Optional

#: Sections every district briefing carries, in order (journey labels check these names).
SECTIONS_HEAT = ("cover", "summary", "heat_profile", "hotspot_blocks", "trend_and_agreement", "not_yet_included",
                 "method_and_caveats", "data_appendix")
SECTIONS_ALL = tuple("hazard_profile" if s == "heat_profile" else s for s in SECTIONS_HEAT)
FORMATS = ("html", "csv")
GAPS = ("guidance", "observations")
#: The question asked when a briefing request names no hazard (decided 2026-12-08).
FOCUS_QUESTION = "Which hazards should the briefing cover?"
FOCUS_OPTIONS = ("All the headline hazards", "Heat only", "Something else")
_LOGO = Path(__file__).with_name("assets") / "irt_logo.png"


@dataclass
class ProfileRow:
    """One hazard row of the profile table."""

    hazard: str
    measure: str
    units: str
    reference: Optional[float]
    near: Optional[float]
    future: Optional[float]
    change: Optional[float]
    relative: Optional[float] = None
    model_low: Optional[float] = None
    model_high: Optional[float] = None
    note: str = ""


@dataclass
class BlockTable:
    """All blocks of the district for one measure, highest first."""

    hazard: str
    measure: str
    units: str
    rows: list[tuple[str, float, Optional[float], Optional[float]]]  # block, value, model low, model high

    def top_spread(self, n: int = 3) -> Optional[float]:
        """How far apart the top ``n`` blocks are."""
        values = [value for _, value, _, _ in self.rows[:n]]
        return round(max(values) - min(values), 1) if len(values) >= 2 else None

    def typical_model_range(self) -> Optional[float]:
        """Median across blocks of each block's lowest-to-highest model value."""
        widths = sorted(high - low for _, _, low, high in self.rows if low is not None and high is not None)
        if not widths:
            return None
        middle = len(widths) // 2
        return round(widths[middle] if len(widths) % 2 else (widths[middle - 1] + widths[middle]) / 2, 1)

    def order_uncertain(self) -> bool:
        """The approved ranking-honesty rule: the top blocks are closer than the models disagree."""
        spread, width = self.top_spread(), self.typical_model_range()
        return spread is not None and width is not None and spread < width


@dataclass
class TrendPoint:
    period: str
    value: Optional[float]
    low: Optional[float] = None
    high: Optional[float] = None


@dataclass
class Trend:
    """Values over the published periods for one measure, with the model range and agreement."""

    hazard: str
    measure: str
    units: str
    points: list[TrendPoint]
    models_increase: Optional[int] = None
    models_total: Optional[int] = None


@dataclass
class BriefingData:
    """Everything a district briefing shows; filled by the assistant from computed results."""

    place_label: str
    district: str
    state: str
    focus: str                      # "heat" or "all"
    focus_label: str                # "heat" or "all headline hazards"
    scenario_words: str             # "SSP2-4.5 (intermediate emissions)"
    period: str                     # "2040-2060"
    statistic: str                  # "median"
    selection_notes: list[str]      # selection-honesty lines from the assistant
    data_version: str
    produced: date
    profile: list[ProfileRow]
    blocks: list[BlockTable] = field(default_factory=list)
    trends: list[Trend] = field(default_factory=list)
    block_note: str = ""            # why a hazard has no block table, when one is missing
    sections: tuple[str, ...] = SECTIONS_HEAT

    @property
    def title(self) -> str:
        return f"Climate hazard briefing: {self.district} district, {self.state}"


# ----- text written by code ------------------------------------------------------------------------------------
def _num(value: Optional[float]) -> str:
    return "–" if value is None or (isinstance(value, float) and math.isnan(value)) else f"{value:g}"


def _about(value: float) -> str:
    """Whole number with "about", as the summary rule says (decision 2026-12-08)."""
    return f"about {round(value):g}"


def _dash(period: str) -> str:
    """"2040-2060" -> "2040–2060" for reading."""
    return period.replace("-", "–")


def _unit_words(units: str, measure: str = "") -> str:
    count = "nights" if "night" in measure.lower() else "days"
    return {"days": f"{count} a year", "days/year": f"{count} a year", "°C": "°C", "mm": "mm",
            "%": "%"}.get(units, units)


def _mid(name: str) -> str:
    """A measure name inside a sentence: first letter lower-case unless it starts an acronym (CHG-1128)."""
    return name if len(name) > 1 and name[1].isupper() else name[:1].lower() + name[1:]


def summary_sentences(data: BriefingData) -> list[str]:
    """Up to three findings, written from the gathered values only; fewer when a value is missing."""
    sentences: list[str] = []
    changing = [row for row in data.profile if row.reference is not None and row.future is not None
                and row.change is not None]
    counted = sorted((row for row in changing if row.relative is not None), key=lambda r: -abs(r.relative))
    if counted:
        row = counted[0]
        direction = "rise" if row.change > 0 else "fall"
        unit = _unit_words(row.units, row.measure)
        # Plain wording (CHG-1126): the largest change in proportion, with units and the scenario in words.
        sentences.append(
            f"{row.hazard} changes the most: {_mid(row.measure)} goes from {_about(row.reference)} {unit} in 1990–2010 to "
            f"{_about(row.future)} {unit} in {_dash(data.period)} under {data.scenario_words}, a {direction} of "
            f"{_about(abs(row.change))} {unit}.")
    if data.blocks:
        table = data.blocks[0]
        top, low = table.rows[0], table.rows[-1]
        block_unit = _unit_words(table.units, table.measure)
        text = (f"Across the district's {len(table.rows)} blocks, {_mid(table.measure)} ranges from "
                f"{_about(low[1])} {block_unit} ({low[0]}) to {_about(top[1])} {block_unit} ({top[0]}) in "
                f"{_dash(data.period)}.")
        if table.order_uncertain():
            text += (f" The top blocks are within {table.top_spread():g} {_unit_words(table.units)} of each other, "
                     "less than the climate models disagree about a single block, so their order is uncertain.")
        sentences.append(text)
    agreed = [t for t in data.trends if t.models_increase is not None and t.models_total]
    if agreed:
        trend = agreed[0]
        share = ("All" if trend.models_increase == trend.models_total else "None of the" if not trend.models_increase
                 else f"{trend.models_increase} of the") + f" {trend.models_total} climate models IRT uses"
        sentences.append(f"{share} show an increase in {_mid(trend.measure)} in {_dash(data.period)} compared with "
                         "1990–2010.")
    return sentences[:3]


def not_yet_included(data: BriefingData) -> list[str]:
    """What a reader might expect that the briefing does not contain, with what is planned where something is."""
    gaps = ["Official guidance: quoted passages from national and state plans are planned (needs the guidance "
            "library).",
            # Not planned: observed data is out of scope while the web tool has none (CHG-1112, 2026-12-09).
            "Observed recent seasons: not shown. Every value is a climate-model estimate."]
    if data.focus == "heat":
        gaps.append("Local heat-action thresholds above 35 °C: available only where daily data exists.")
    return gaps


def caveats(data: BriefingData) -> list[str]:
    """Method and caveats (template §1.3)."""
    return [
        "These values describe climate hazards, not risk: risk also depends on who and what is exposed and how "
        "well they can cope.",
        "Values for 1990–2010 are climate-model simulations; later values are projections. None are observed "
        "records.",
        f"Each value is the {data.statistic} of a set of global climate models (CMIP6). Two models are left out of "
        "temperature measures (CMCC-CM2-SR5 and TaiESM1).",
        "Block values are averages over the whole block, so places inside one block share a value.",
        "IRT cannot judge local conditions such as drainage, building types or water supply, and does not "
        "recommend actions.",
    ]


def appendix_rows(data: BriefingData) -> list[dict[str, object]]:
    """Every value shown, one row each, for the data appendix and the CSV."""
    rows: list[dict[str, object]] = []
    for row in data.profile:
        for period, value, scenario in (("1990-2010", row.reference, "historical model runs"),
                                        ("2020-2040", row.near, data.scenario_words),
                                        (data.period, row.future, data.scenario_words)):
            if value is not None:
                rows.append({"section": "profile", "measure": row.measure, "place": data.place_label,
                             "scenario": scenario, "period": period, "statistic": data.statistic,
                             "value": value, "units": row.units})
        if row.change is not None:
            rows.append({"section": "profile, change from 1990-2010", "measure": row.measure,
                         "place": data.place_label, "scenario": data.scenario_words, "period": data.period,
                         "statistic": data.statistic, "value": row.change, "units": row.units})
        if row.model_low is not None:
            rows.append({"section": "profile, model range", "measure": row.measure, "place": data.place_label,
                         "scenario": data.scenario_words, "period": data.period, "statistic": "lowest model",
                         "value": row.model_low, "units": row.units})
            rows.append({"section": "profile, model range", "measure": row.measure, "place": data.place_label,
                         "scenario": data.scenario_words, "period": data.period, "statistic": "highest model",
                         "value": row.model_high, "units": row.units})
    for table in data.blocks:
        for block, value, low, high in table.rows:
            rows.append({"section": "blocks", "measure": table.measure, "place": f"{block} block",
                         "scenario": data.scenario_words, "period": data.period, "statistic": data.statistic,
                         "value": value, "units": table.units})
        for statistic, value in (("spread of the top 3 blocks", table.top_spread()),
                                 ("typical range across models for one block", table.typical_model_range())):
            if value is not None:
                rows.append({"section": "blocks, order check", "measure": table.measure,
                             "place": f"blocks of {data.district} district", "scenario": data.scenario_words,
                             "period": data.period, "statistic": statistic, "value": value, "units": table.units})
    for trend in data.trends:
        for point in trend.points:
            if point.value is not None:
                scenario = "historical model runs" if point.period == "1990-2010" else data.scenario_words
                rows.append({"section": "trend", "measure": trend.measure, "place": data.place_label,
                             "scenario": scenario, "period": point.period, "statistic": data.statistic,
                             "value": point.value, "units": trend.units})
        if trend.models_total:
            rows.append({"section": "model agreement", "measure": trend.measure, "place": data.place_label,
                         "scenario": data.scenario_words, "period": data.period,
                         "statistic": "models showing an increase", "value": trend.models_increase,
                         "units": f"of {trend.models_total} models"})
    return rows


def appendix_csv(data: BriefingData) -> str:
    """The data appendix as CSV text."""
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=["section", "measure", "place", "scenario", "period", "statistic",
                                             "value", "units"])
    writer.writeheader()
    writer.writerows(appendix_rows(data))
    return out.getvalue()


# ----- HTML ----------------------------------------------------------------------------------------------------
def trend_svg(trend: Trend, width: int = 520, height: int = 200) -> str:
    """A small static chart: one dot per period with a bar for the model range (decision 2026-12-09)."""
    points = [p for p in trend.points if p.value is not None]
    if len(points) < 2:
        return ""
    values = [v for p in points for v in (p.value, p.low, p.high) if v is not None]
    lo, hi = min(values), max(values)
    pad = (hi - lo) * 0.1 or 1.0
    lo, hi = lo - pad, hi + pad
    left, right, top, bottom = 56, 44, 14, 34
    step = (width - left - right) / max(len(points) - 1, 1)

    def y(value: float) -> float:
        return top + (hi - value) / (hi - lo) * (height - top - bottom)

    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" role="img" '
             f'aria-label="{html.escape(trend.measure)} by period">',
             f'<line x1="{left}" y1="{height - bottom}" x2="{width - right}" y2="{height - bottom}" stroke="#999"/>']
    for tick in (lo + pad, (lo + hi) / 2, hi - pad):
        parts.append(f'<text x="{left - 6}" y="{y(tick) + 4:.1f}" text-anchor="end" font-size="11" '
                     f'fill="#555">{tick:.0f}</text>')
    for i, point in enumerate(points):
        x = left + i * step
        if point.low is not None and point.high is not None:
            parts.append(f'<line x1="{x:.1f}" y1="{y(point.low):.1f}" x2="{x:.1f}" y2="{y(point.high):.1f}" '
                         'stroke="#9bb7d4" stroke-width="6" stroke-linecap="round"/>')
        parts.append(f'<circle cx="{x:.1f}" cy="{y(point.value):.1f}" r="5" fill="#1f4e79"/>')
        parts.append(f'<text x="{x:.1f}" y="{height - bottom + 18}" text-anchor="middle" font-size="11" '
                     f'fill="#333">{point.period}</text>')
    parts.append("</svg>")
    return "".join(parts)


def _table(headers: list[str], rows: list[list[str]]) -> str:
    head = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
    body = "".join("<tr>" + "".join(f"<td>{html.escape(c)}</td>" for c in row) + "</tr>" for row in rows)
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def render_html(data: BriefingData) -> str:
    """The briefing as one self-contained HTML page (opens offline, prints to PDF from the browser)."""
    esc = html.escape
    logo = ""
    if _LOGO.is_file():
        logo = (f'<img class="logo" alt="IRT" src="data:image/png;base64,'
                f'{base64.b64encode(_LOGO.read_bytes()).decode("ascii")}">')
    profile_heading = "Heat profile" if data.focus == "heat" else "Hazard profile"
    profile = _table(
        ["Hazard", "Measure", "1990–2010", "2020–2040", data.period.replace("-", "–"), f"Change by {data.period}",
         "Range across models"],
        [[r.hazard, f"{r.measure} ({r.units})", _num(r.reference), _num(r.near), _num(r.future),
          ("+" if (r.change or 0) > 0 else "") + _num(r.change) if r.change is not None else "–",
          f"{_num(r.model_low)} to {_num(r.model_high)}" if r.model_low is not None else "–"]
         for r in data.profile])
    notes = "".join(f"<p class='note'>{esc(r.hazard)}: {esc(r.note)}</p>" for r in data.profile if r.note)
    blocks = ""
    for table in data.blocks:
        sentence = (f"The top blocks are within {table.top_spread():g} {_unit_words(table.units)} of each other, less "
                    f"than the climate models disagree about a single block (typically {table.typical_model_range():g}), "
                    "so their order is uncertain." if table.order_uncertain() else
                    f"Blocks span {_num(table.rows[-1][1])} to {_num(table.rows[0][1])} {_unit_words(table.units)}.")
        blocks += (f"<h3>{esc(table.hazard)}: {esc(table.measure)} ({esc(table.units)})</h3><p>{esc(sentence)}</p>"
                   + _table(["Block", data.period.replace("-", "–"), "Lowest model", "Highest model"],
                            [[b, _num(v), _num(lo), _num(hi)] for b, v, lo, hi in table.rows]))
    if data.block_note:
        blocks += f"<p class='note'>{esc(data.block_note)}</p>"
    trends = ""
    for trend in data.trends:
        agreement = (f"<p>{trend.models_increase} of {trend.models_total} climate models show an increase by "
                     f"{esc(data.period)}.</p>" if trend.models_total else "")
        trends += (f"<h3>{esc(trend.hazard)}: {esc(trend.measure)} ({esc(trend.units)})</h3>{trend_svg(trend)}"
                   f"<p class='note'>Dots: {esc(data.statistic)} of the climate models; bars: lowest to highest model."
                   f"</p>{agreement}")
    appendix = _table(["Section", "Measure", "Place", "Scenario", "Period", "Statistic", "Value", "Units"],
                      [[str(r[k]) for k in ("section", "measure", "place", "scenario", "period", "statistic",
                                            "value", "units")] for r in appendix_rows(data)])
    summary = "".join(f"<li>{esc(s)}</li>" for s in summary_sentences(data))
    gaps = "".join(f"<li>{esc(g)}</li>" for g in not_yet_included(data))
    method = "".join(f"<li>{esc(c)}</li>" for c in caveats(data))
    selections = "".join(f"<li>{esc(n)}</li>" for n in data.selection_notes)
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>{esc(data.title)}</title>
<style>
body {{ font-family: system-ui, -apple-system, "Segoe UI", sans-serif; color: #222; max-width: 860px; margin: 2rem auto;
       padding: 0 1rem; line-height: 1.45; }}
h1 {{ font-size: 1.6rem; margin: .4rem 0; }} h2 {{ font-size: 1.2rem; margin-top: 2rem; border-bottom: 1px solid #ddd; }}
h3 {{ font-size: 1rem; margin-top: 1.2rem; }} .logo {{ height: 56px; }} .cover p {{ margin: .2rem 0; }}
table {{ border-collapse: collapse; width: 100%; font-size: .9rem; margin: .5rem 0; }}
th, td {{ border: 1px solid #ddd; padding: .3rem .45rem; text-align: left; }} th {{ background: #f3f6f9; }}
.note {{ color: #555; font-size: .85rem; }} .disclaimer {{ color: #555; font-style: italic; }}
@media print {{ body {{ margin: 0; max-width: none; }} h2 {{ page-break-after: avoid; }} }}
</style></head><body>
<section class="cover">{logo}<h1>{esc(data.title)}</h1>
<p>Focus: {esc(data.focus_label)}.</p>
<p>{esc(data.scenario_words)}, {esc(data.period)}, {esc(data.statistic)} of the climate models; reference period 1990–2010.</p>
<p>Data version: {esc(data.data_version)}. Produced on {data.produced.isoformat()}.</p>
<p class="disclaimer">Prepared by IRT from published climate-model data. Not an official forecast or assessment.</p>
<ul class="note">{selections}</ul></section>
<h2>Summary</h2><ul>{summary}</ul>
<h2>{profile_heading}</h2>{profile}{notes}
<h2>Hotspot blocks</h2>{blocks or "<p>No block values are published for these measures.</p>"}
<h2>Trend and model agreement</h2>{trends or "<p>No per-model series are published for these measures.</p>"}
<h2>Not yet included</h2><ul>{gaps}</ul>
<h2>Method and caveats</h2><ul>{method}</ul>
<h2>Data appendix</h2>{appendix}
</body></html>
"""


# ----- files ---------------------------------------------------------------------------------------------------
def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def save(data: BriefingData, root: Path) -> dict[str, Path]:
    """Write the HTML and CSV into ``root/<date>_<district>_<focus>/``; returns the paths.

    Raises:
        OSError: when the folder or a file cannot be written.
    """
    folder = Path(root) / f"{data.produced.isoformat()}_{_slug(data.district)}_{_slug(data.focus)}"
    folder.mkdir(parents=True, exist_ok=True)
    stem = f"irt_briefing_{_slug(data.district)}_{_slug(data.focus)}"
    paths = {"html": folder / f"{stem}.html", "csv": folder / f"{stem}.csv"}
    paths["html"].write_text(render_html(data), encoding="utf-8")
    paths["csv"].write_text(appendix_csv(data), encoding="utf-8", newline="")
    return paths
