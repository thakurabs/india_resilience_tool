"""Build the case-study evidence charts (SVG) for the IRT 101 deck, slides 10-11.

Reads the published IRT bundle (processed_optimised) and writes one SVG per chart to
``assets/charts/``. ``build_standalone.py`` embeds them in clickable popups.

Charts:
  * dumbbells: 19 sugarcane-belt districts, 1990-2010 baseline vs SSP5-8.5 2060-2080
    (ensemble median, the same numbers quoted on the slides);
  * model strips: per-model change (2060-2080 mean minus 1990-2010 mean, SSP5-8.5)
    for each district, with the count of models showing an increase.

Usage (needs pandas + pyarrow, e.g. the Windows ``irt`` env):
    python docs/presentations/irt_101/make_case_charts.py [--data-root D:/projects/irt_data/processed_optimised]
"""

from __future__ import annotations

import argparse
import html
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
OUT = HERE / "assets" / "charts"

DISTRICTS: dict[str, list[str]] = {
    "Maharashtra": ["Ahmednagar", "Beed", "Kolhapur", "Latur", "Osmanabad", "Pune", "Sangli", "Satara", "Solapur"],
    "Uttar Pradesh": ["Bijnor", "Kheri", "Meerut", "Muzaffarnagar", "Saharanpur", "Shamli"],
    "Karnataka": ["Bagalkote", "Belagavi", "Mandya", "Vijayapura"],
}
BASE_COL = "#3D76AE"   # 1990-2010 (validated pair with FUT_COL: CVD dE 20.4, contrast >= 3:1)
FUT_COL = "#D2601A"    # SSP5-8.5, 2060-2080
INK, MUTED, GRID, SURF = "#14283A", "#5B6773", "#E2DCCF", "#FBFAF6"
FONT = "Inter, Arial, sans-serif"


def _load_master(root: Path, slug: str) -> pd.DataFrame:
    files = sorted((root / "metrics" / slug / "masters" / "admin" / "district").glob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No district masters for {slug} under {root}")
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def _pick(cols: list[str], *parts: str) -> str:
    hits = [c for c in cols if all(p in c for p in parts) and c.endswith("__median")]
    if len(hits) != 1:
        raise KeyError(f"Expected one column with {parts}, found {hits}")
    return hits[0]


def dumbbell_rows(root: Path, slug: str) -> list[tuple[str, str, float, float]]:
    """Return (state, district, baseline, future) rows in display order."""
    d = _load_master(root, slug)
    cols = list(d.columns)
    b, f = _pick(cols, "__historical__"), _pick(cols, "__ssp585__", "2060-2080")
    rows = []
    for state, names in DISTRICTS.items():
        for name in names:
            sel = d[(d["state"] == state) & (d["district"] == name)]
            if len(sel) != 1:
                raise KeyError(f"{slug}: {state}/{name} matched {len(sel)} rows")
            rows.append((state, name, float(sel[b].iloc[0]), float(sel[f].iloc[0])))
    return rows


def model_rows(root: Path, slug: str) -> list[tuple[str, str, list[float]]]:
    """Per-model change (SSP5-8.5 2060-2080 mean minus historical 1990-2010 mean)."""
    out = []
    for state, names in DISTRICTS.items():
        d = pd.read_parquet(root / "metrics" / slug / "yearly_models" / "admin" / "district" / f"state={state}.parquet")
        d["district"] = d["district_key"].str.split("|").str[1]
        for name in names:
            g = d[d["district"] == name.lower()]
            base = g[(g.scenario == "historical") & g.year.between(1990, 2010)].groupby("model")["value"].mean()
            fut = g[(g.scenario == "ssp585") & g.year.between(2060, 2080)].groupby("model")["value"].mean()
            ch = (fut - base).dropna()
            if ch.empty:
                raise ValueError(f"{slug}: no per-model data for {state}/{name}")
            out.append((state, name, sorted(ch.tolist())))
    return out


def _nice_ticks(lo: float, hi: float, n: int = 6) -> list[float]:
    span = hi - lo
    raw = span / max(n - 1, 1)
    mag = 10 ** int(f"{raw:e}".split("e")[1])
    step = min((s * mag for s in (1, 2, 2.5, 5, 10) if s * mag >= raw), default=raw)
    start = (lo // step) * step
    ticks, t = [], start
    while True:
        ticks.append(round(t, 10))
        if t >= hi - step * 0.001:
            break
        t += step
    return ticks


def _frame(title: str, subtitle: str, n_rows: int, ticks: list[float], fmt: str, legend: bool):
    W, L, R, TOP, ROW = 1400, 300, 1250, 118 if legend else 92, 34
    H = TOP + n_rows * ROW + len(DISTRICTS) * 30 + 70
    lo, hi = ticks[0], ticks[-1]
    x = lambda v: L + (v - lo) / (hi - lo) * (R - L)  # noqa: E731
    parts = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="100%" role="img" '
             f'aria-label="{html.escape(title)}" style="font-family:{FONT};background:{SURF}">',
             f'<text x="24" y="40" font-size="26" font-weight="700" fill="{INK}">{html.escape(title)}</text>',
             f'<text x="24" y="70" font-size="18" fill="{MUTED}">{html.escape(subtitle)}</text>']
    if legend:
        parts += [f'<circle cx="34" cy="96" r="8" fill="{BASE_COL}"/><text x="50" y="102" font-size="18" fill="{INK}">1990–2010 baseline</text>',
                  f'<circle cx="250" cy="96" r="8" fill="{FUT_COL}"/><text x="266" y="102" font-size="18" fill="{INK}">2060–2080, SSP5-8.5 (pessimistic)</text>']
    for t in ticks:
        parts.append(f'<line x1="{x(t):.1f}" x2="{x(t):.1f}" y1="{TOP - 8}" y2="{H - 52}" stroke="{GRID}" stroke-width="1"/>')
        parts.append(f'<text x="{x(t):.1f}" y="{H - 28}" font-size="16" fill="{MUTED}" text-anchor="middle">{fmt.format(t)}</text>')
    return parts, x, TOP, ROW, H


def dumbbell_svg(rows, title: str, subtitle: str, fmt: str, unit: str, pct: bool) -> str:
    vals = [v for r in rows for v in r[2:4]]
    lo, hi = min(vals), max(vals)
    pad = (hi - lo) * 0.06
    ticks = _nice_ticks(max(0.0, lo - pad) if lo >= 0 else lo - pad, hi + pad)
    parts, x, y0, ROW, _ = _frame(title, subtitle, len(rows), ticks, fmt, legend=True)
    y = y0
    for state in DISTRICTS:
        y += 30
        parts.append(f'<text x="24" y="{y - 8}" font-size="16" font-weight="700" fill="{MUTED}" letter-spacing="1.5">{state.upper()}</text>')
        for st, name, b, f in [r for r in rows if r[0] == state]:
            cy = y + ROW / 2
            ch = (f - b) / b * 100 if pct and b else f - b
            ch_txt = f"{ch:+.0f}%" if pct else f"{ch:+.1f} {unit}".strip()
            tip = f"{name}: {fmt.format(b)} → {fmt.format(f)} {unit} ({ch_txt})"
            parts.append(f'<g><title>{html.escape(tip)}</title>'
                         f'<rect x="0" y="{y:.1f}" width="1400" height="{ROW}" fill="transparent"/>'
                         f'<text x="40" y="{cy + 6:.1f}" font-size="18" fill="{INK}">{html.escape(name)}</text>'
                         f'<line x1="{x(b):.1f}" x2="{x(f):.1f}" y1="{cy:.1f}" y2="{cy:.1f}" stroke="{MUTED}" stroke-width="2"/>'
                         f'<circle cx="{x(b):.1f}" cy="{cy:.1f}" r="8" fill="{BASE_COL}" stroke="{SURF}" stroke-width="2"/>'
                         f'<circle cx="{x(f):.1f}" cy="{cy:.1f}" r="8" fill="{FUT_COL}" stroke="{SURF}" stroke-width="2"/>'
                         f'<text x="1270" y="{cy + 6:.1f}" font-size="17" fill="{INK}">{html.escape(ch_txt)}</text></g>')
            y += ROW
    parts.append("</svg>")
    return "".join(parts)


def strip_svg(rows, title: str, subtitle: str, fmt: str, unit: str) -> str:
    vals = [v for r in rows for v in r[2]] + [0.0]
    lo, hi = min(vals), max(vals)
    pad = (hi - lo) * 0.05
    ticks = _nice_ticks(lo - pad, hi + pad)
    parts, x, y0, ROW, H = _frame(title, subtitle, len(rows), ticks, fmt, legend=False)
    parts.append(f'<line x1="{x(0):.1f}" x2="{x(0):.1f}" y1="{y0 - 8}" y2="{H - 52}" stroke="{INK}" stroke-width="2"/>')
    parts.append(f'<text x="{x(0) + 6:.1f}" y="{y0 + 14}" font-size="15" fill="{INK}">no change</text>')
    y = y0
    for state in DISTRICTS:
        y += 30
        parts.append(f'<text x="24" y="{y - 8}" font-size="16" font-weight="700" fill="{MUTED}" letter-spacing="1.5">{state.upper()}</text>')
        for st, name, changes in [r for r in rows if r[0] == state]:
            cy = y + ROW / 2
            up = sum(c > 0 for c in changes)
            parts.append(f'<text x="40" y="{cy + 6:.1f}" font-size="18" fill="{INK}">{html.escape(name)}</text>')
            for c in changes:
                parts.append(f'<circle cx="{x(c):.1f}" cy="{cy:.1f}" r="5" fill="{FUT_COL}" fill-opacity="0.75" stroke="{SURF}" stroke-width="1">'
                             f'<title>{html.escape(name)}: one model, {fmt.format(c)} {unit}</title></circle>')
            parts.append(f'<text x="1270" y="{cy + 6:.1f}" font-size="17" fill="{INK}">{up} of {len(changes)} up</text>')
            y += ROW
    parts.append("</svg>")
    return "".join(parts)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-root", default="D:/projects/irt_data/processed_optimised")
    root = Path(ap.parse_args().data_root)
    OUT.mkdir(parents=True, exist_ok=True)
    sub = "19 sugarcane-belt districts · ensemble median · hover a row for values"
    charts = {
        "aridity": dumbbell_svg(dumbbell_rows(root, "aridity_index_p_over_pet"), "Aridity index (rainfall ÷ evaporation demand): higher is wetter", sub, "{:.2f}", "", True),
        "spi6": dumbbell_svg(dumbbell_rows(root, "spi6_count_events_lt_minus1"), "6-month drought events (SPI-6 < −1) per year", sub, "{:.2f}", "events/yr", True),
        "aridity_models": strip_svg(model_rows(root, "aridity_index_p_over_pet"), "Change in aridity index by model, 2060–2080 vs 1990–2010 (SSP5-8.5)", "Each dot is one climate model · right of the line = wetter", "{:+.2f}", ""),
        "tasmax": dumbbell_svg(dumbbell_rows(root, "tasmax_summer_mean"), "Average summer maximum temperature (°C)", sub, "{:.1f}", "°C", False),
        "r20mm": dumbbell_svg(dumbbell_rows(root, "r20mm_very_heavy_precip_days"), "Very heavy rain days (≥ 20 mm) per year", sub, "{:.1f}", "days", True),
        "txge35_models": strip_svg(model_rows(root, "txge35_extreme_heat_days"), "Change in days above 35 °C by model, 2060–2080 vs 1990–2010 (SSP5-8.5)", "Each dot is one climate model · right of the line = more hot days", "{:+.0f}", "days"),
    }
    for key, svg in charts.items():
        (OUT / f"{key}.svg").write_text(svg, encoding="utf-8")
        print(f"wrote {OUT / (key + '.svg')} ({len(svg):,} bytes)")


if __name__ == "__main__":
    main()
