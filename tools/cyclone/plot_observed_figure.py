"""Static figure of observed cyclones near each district, with tracks, as a PDF (CHG-0998).

Reads the mockup payload written by ``tools.cyclone.build_mockup`` (observed counts and tracks) and the
district/state boundaries; writes one PDF page. No computation beyond drawing.

Examples::

    python -m tools.cyclone.plot_observed_figure --dry-run
    python -m tools.cyclone.plot_observed_figure

Reads: ``IRT_DATA_DIR/cyclone/derived/cyclone_mockup_payload.json``, ``IRT_DATA_DIR/districts_4326.geojson``,
``IRT_DATA_DIR/states_4326.geojson``. Writes (replaces): ``--out`` (default
``docs/cyclone/cyclone_observed_tracks.pdf``).
"""
from __future__ import annotations

import argparse
import json
import sys
import textwrap
from pathlib import Path

import geopandas as gpd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.collections import LineCollection  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402

from india_resilience_tool.config.paths import get_paths_config  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT = REPO_ROOT / "docs" / "cyclone" / "cyclone_observed_tracks.pdf"

# Same classes and colours as the mockup (district fill bins; deeper IMD colours for track lines)
COUNT_BINS = [(0, 0, "None", "#eef5f4"), (1, 2, "1–2", "#bfe0da"), (3, 5, "3–5", "#7fc1b5"),
              (6, 10, "6–10", "#3f9b8c"), (11, 20, "11–20", "#1f7364"), (21, 10**6, "21 or more", "#0c4a40")]
TRACK_CLASSES = [("SuCS", 120, "Super Cyclonic Storm", "#4a0a33"), ("ESCS", 90, "Extremely Severe Cyclonic Storm", "#9c1220"),
                 ("VSCS", 64, "Very Severe Cyclonic Storm", "#cc3f17"), ("SCS", 48, "Severe Cyclonic Storm", "#e8781a"),
                 ("CS", 34, "Cyclonic Storm", "#c9971c")]
WEAK = "#4d6178"
INK, INK3, SEA, LAND_OUT = "#12283d", "#5f7690", "#e9f1f8", "#f4f6f8"


def _track_class(kt0: int | None, kt1: int | None) -> str | None:
    """Class of a track stretch from the weaker of its two endpoints; None below 34 kt or unknown."""
    if kt0 is None or kt1 is None:
        return None
    k = min(kt0, kt1)
    for code, lo, _, _ in TRACK_CLASSES:
        if k >= lo:
            return code
    return None


def draw(payload: dict, districts: gpd.GeoDataFrame, states: gpd.GeoDataFrame, out: Path,
         preview: Path | None = None) -> None:
    """Draw the national observed-cyclone map with tracks and save it as a PDF."""
    counts = {uid: len(d.get("obs", [])) for uid, d in payload["districts"].items()}
    districts = districts.copy()
    # full-resolution boundaries make a ~38 MB PDF; 0.005 deg (~500 m) is invisible on an A4 national map
    districts["geometry"] = districts.geometry.simplify(0.005, preserve_topology=True)
    states = states.copy()
    states["geometry"] = states.geometry.simplify(0.005, preserve_topology=True)
    districts["uid"] = [f"d{i:04d}" for i in range(len(districts))]
    districts["n"] = districts.uid.map(counts).fillna(0).astype(int)
    districts["fill"] = districts.n.map(lambda n: next(c for lo, hi, _, c in COUNT_BINS if lo <= n <= hi))

    fig = plt.figure(figsize=(8.27, 11.69))  # A4 portrait
    ax = fig.add_axes([0.04, 0.165, 0.92, 0.70])
    ax.set_anchor("N")
    ax.set_facecolor(SEA)
    districts.plot(ax=ax, color=districts.fill, edgecolor="#8e9ba8", linewidth=0.12)
    states.boundary.plot(ax=ax, color="#3a5570", linewidth=0.45)

    weak_segs, cls_segs = [], {c[0]: [] for c in TRACK_CLASSES}
    for t in payload.get("tracks", []):
        pts = t["pts"]
        for a, b in zip(pts[:-1], pts[1:]):
            seg = [(a[0], a[1]), (b[0], b[1])]
            c = _track_class(a[2], b[2])
            (weak_segs if c is None else cls_segs[c]).append(seg)
    ax.add_collection(LineCollection(weak_segs, colors=WEAK, linewidths=0.35, linestyles=(0, (2, 2)), alpha=0.55, zorder=3))
    for code, _, _, col in reversed(TRACK_CLASSES):  # strongest drawn last, on top
        ax.add_collection(LineCollection(cls_segs[code], colors=col, linewidths=0.8, alpha=0.9, zorder=4,
                                         capstyle="round"))
    ax.set_xlim(66, 99.5)
    ax.set_ylim(5.5, 37.5)
    ax.set_aspect(1 / 0.92)  # ~cos(23 deg)
    ax.set_xticks([]); ax.set_yticks([])
    for s in ax.spines.values():
        s.set_edgecolor("#d7e4ef")

    n_tracks = len(payload.get("tracks", []))
    n_states = len({payload["districts"][u]["state"] for u, n in counts.items() if n > 0})
    fig.text(0.04, 0.955, "Cyclones observed near each district, 1980–2025", fontsize=17, fontweight="bold", color=INK)
    sub = (f"Number of cyclones that passed within 93 km (50 nautical miles) of the district while still at cyclonic "
           f"storm strength or stronger. Lines show all {n_tracks} cyclone tracks, coloured by the cyclone's strength "
           f"along its path; dashed grey where it had weakened below cyclone strength (not counted). {n_states} states "
           f"and union territories have at least one district with an observed cyclone.")
    fig.text(0.04, 0.937, textwrap.fill(sub, 118), fontsize=9.5, color=INK, va="top", linespacing=1.45)
    fill_handles = [Patch(facecolor=c, edgecolor="#8e9ba8", linewidth=0.4, label=lab) for _, _, lab, c in reversed(COUNT_BINS)]
    fig.legend(handles=fill_handles, title="Cyclones passing within 93 km", loc="lower left",
                      bbox_to_anchor=(0.04, 0.04), frameon=False, fontsize=8.5, title_fontsize=9, alignment="left")
    track_handles = [Line2D([0], [0], color=col, lw=2.2, label=name) for _, _, name, col in TRACK_CLASSES]
    track_handles.append(Line2D([0], [0], color=WEAK, lw=1.2, ls=(0, (2, 2)), label="Weaker than a cyclone"))
    fig.legend(handles=track_handles, title="Track: strength along the path (IMD)", loc="lower left",
               bbox_to_anchor=(0.36, 0.04), frameon=False, fontsize=8.5, title_fontsize=9, alignment="left")
    foot = ("Data: IBTrACS v04r01, India Meteorological Department wind estimates (3-minute), interpolated within each "
            f"storm. India Resilience Tool, Cyclone Risk design mockup, built {payload.get('meta', {}).get('built', '')}. "
            "Provisional.")
    fig.text(0.04, 0.026, textwrap.fill(foot, 150), fontsize=7, color=INK3, va="top", linespacing=1.4)
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, format="pdf")
    if preview is not None:
        fig.savefig(preview, format="png", dpi=110)
    plt.close(fig)


def main(argv: list[str] | None = None) -> int:
    cfg = get_paths_config()
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--payload", type=Path, default=cfg.data_dir / "cyclone" / "derived" / "cyclone_mockup_payload.json")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"output PDF (default: {DEFAULT_OUT})")
    ap.add_argument("--preview", type=Path, default=None, help="also write a PNG preview here (optional)")
    ap.add_argument("--dry-run", action="store_true", help="print inputs and output, write nothing")
    a = ap.parse_args(argv)
    inputs = [a.payload, cfg.data_dir / "districts_4326.geojson", cfg.data_dir / "states_4326.geojson"]
    print("inputs:", *[f"  {'OK ' if p.is_file() else 'MISSING'} {p}" for p in inputs], f"output:\n  {a.out}", sep="\n")
    if any(not p.is_file() for p in inputs):
        print("error: missing inputs listed above", file=sys.stderr)
        return 2
    if a.dry_run:
        return 0
    payload = json.loads(a.payload.read_text(encoding="utf-8"))
    if "tracks" not in payload:
        print("error: payload has no tracks; run `python -m tools.cyclone.build_mockup --refresh-observed`", file=sys.stderr)
        return 2
    draw(payload, gpd.read_file(inputs[1]), gpd.read_file(inputs[2]), a.out, a.preview)
    print(f"wrote {a.out} ({a.out.stat().st_size / 1e3:.0f} KB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
