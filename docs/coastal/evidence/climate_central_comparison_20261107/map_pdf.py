"""PDF atlas of our coastal flood maps styled for visual comparison with Climate Central — CHG-0813d.

One map per page, at the extents of the user's Climate Central screenshots (10 Nov 2026)
and of the five region links. Part A: our run at Climate Central's settings (100-year
flood + AR6 median sea-level rise, COAST-RP, connected areas, NO inland drop). Part B:
the same pages with our method (lower estimate, 0.2 m/km inland drop).

Each ~coarse cell is classed by the majority of its 30 m cells: flooded land (depth
>= 0.1 m), dry land, or water. Base map: Natural Earth countries, lakes and populated
places (public domain) plus IRT state boundaries.

Usage (repo root, irt env):
    python docs/coastal/evidence/climate_central_comparison_20261107/map_pdf.py \
        scratch/coastal/national_india_20261108_v3 scratch/coastal/basemap_naturalearth \
        [--ssp ssp585] [--out <pdf>]
"""

from __future__ import annotations

import argparse
from pathlib import Path

import geopandas as gpd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import rasterio  # noqa: E402
from matplotlib.backends.backend_pdf import PdfPages  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402

SEA = np.array([0.49, 0.83, 0.92])
LAND = np.array([0.91, 0.94, 0.89])
FLOOD = np.array([0.95, 0.43, 0.43])
OTHER_LAND = np.array([0.93, 0.93, 0.91])

# name: (west, south, east, north, label size threshold: max NE SCALERANK shown)
PAGES = {
    "East coast: Odisha, West Bengal (screenshot extent)": (78.0, 15.5, 93.5, 25.8, 4),
    "West coast: Gujarat to Mumbai (screenshot extent)": (61.5, 17.5, 83.0, 28.5, 4),
    "South: Kerala, Tamil Nadu (screenshot extent)": (70.0, 5.5, 83.5, 17.5, 5),
    "Odisha (link extent)": (84.8, 19.2, 88.2, 21.9, 8),
    "Sundarbans / Kolkata (link extent)": (87.6, 21.4, 89.2, 22.9, 9),
    "Mumbai (link extent)": (72.6, 18.8, 73.2, 19.5, 10),
    "Kochi / Alappuzha (link extent)": (76.1, 9.2, 76.6, 10.2, 10),
    "Kutch (link extent)": (68.2, 22.2, 71.0, 24.0, 8),
}
EXTRA_PLACES = {"Paradip": (86.61, 20.26), "Digha": (87.51, 21.63), "Haldia": (88.06, 22.03),
                "Kandla": (70.22, 23.03), "Alappuzha": (76.34, 9.50), "Vedaranyam": (79.85, 10.37),
                "Balasore": (86.93, 21.49), "Bhavnagar": (72.15, 21.76)}


def classes(run_dir: Path, window, target_px: int = 2200):
    """Majority class per coarse cell: 0 none, 1 water, 2 dry land, 3 flooded land."""
    w, s, e, n = window
    native = 1 / 3600
    factor = max(1, int(round((e - w) / native / target_px)))
    res = native * factor
    shape = (int(np.ceil((n - s) / res)), int(np.ceil((e - w) / res)))
    out = np.zeros(shape, dtype=np.uint8)
    for f in sorted(run_dir.glob("*.tif")):
        lat, lon = int(f.stem[1:3]), int(f.stem[4:7])
        if lon + 1 <= w or lon >= e or lat + 1 <= s or lat >= n:
            continue
        with rasterio.open(f) as r:
            win = rasterio.windows.from_bounds(max(w, lon), max(s, lat), min(e, lon + 1), min(n, lat + 1),
                                               r.transform).round_offsets().round_lengths()
            d = r.read(1, window=win, masked=True).astype(float).filled(np.nan)
            t = r.window_transform(win)
        h, wd = -(-d.shape[0] // factor) * factor, -(-d.shape[1] // factor) * factor
        pad = np.full((h, wd), np.nan)
        pad[: d.shape[0], : d.shape[1]] = d
        blk = pad.reshape(h // factor, factor, wd // factor, factor)
        wet = (np.nan_to_num(blk) >= 0.1).sum(axis=(1, 3))
        dry = (np.isfinite(blk) & (np.nan_to_num(blk) < 0.1)).sum(axis=(1, 3))
        water = np.isnan(blk).sum(axis=(1, 3))
        water[d.shape[0] // factor + (d.shape[0] % factor > 0):, :] = 0  # padding is not water
        cls = np.select([wet >= np.maximum(dry, water), dry >= water], [3, 2], 1).astype(np.uint8)
        r0, c0 = int(round((n - t.f) / res)), int(round((t.c - w) / res))
        rs0, cs0 = max(r0, 0), max(c0, 0)
        rs1, cs1 = min(r0 + cls.shape[0], shape[0]), min(c0 + cls.shape[1], shape[1])
        if rs1 > rs0 and cs1 > cs0:
            out[rs0:rs1, cs0:cs1] = np.maximum(out[rs0:rs1, cs0:cs1], cls[rs0 - r0: rs1 - r0, cs0 - c0: cs1 - c0])
    return out, res


def scalebar(ax, w, s, e, n):
    """Simple scale bar in km at the lower left."""
    km_per_deg = 111.32 * np.cos(np.radians((s + n) / 2))
    target = (e - w) * km_per_deg / 5
    nice = min([1, 2, 5, 10, 20, 50, 100, 200, 500], key=lambda v: abs(v - target))
    x0, y0 = w + 0.04 * (e - w), s + 0.04 * (n - s)
    ax.plot([x0, x0 + nice / km_per_deg], [y0, y0], color="k", lw=2.5, zorder=6)
    ax.text(x0 + nice / km_per_deg / 2, y0 + 0.012 * (n - s), f"{nice} km", ha="center", fontsize=8, zorder=6)


def draw(gdf, ax, boundary: bool = False, **kw) -> None:
    """Plot a layer if it has features; never let geopandas change the axis aspect."""
    if len(gdf):
        (gdf.boundary if boundary else gdf).plot(ax=ax, aspect=None, **kw)


def page(pdf, title, subtitle, window, max_rank, run_dir, base, legend_label, png: Path | None = None):
    w, s, e, n, = window
    fig, ax = plt.subplots(figsize=(11.69, 8.27))
    ax.set_facecolor(SEA)
    draw(base["countries"].cx[w:e, s:n], ax, color=OTHER_LAND, edgecolor="#8a8a8a", linewidth=0.6, zorder=1)
    draw(base["states"].cx[w:e, s:n], ax, color=LAND, edgecolor="none", zorder=1.5)
    cls, res = classes(run_dir, window)
    rgba = np.zeros(cls.shape + (4,))
    for k, col in ((1, SEA), (2, LAND), (3, FLOOD)):
        rgba[cls == k, :3] = col
        rgba[cls == k, 3] = 1.0
    ax.imshow(rgba, extent=[w, w + cls.shape[1] * res, n - cls.shape[0] * res, n], interpolation="nearest", zorder=2)
    draw(base["lakes"].cx[w:e, s:n], ax, color=SEA, edgecolor="none", zorder=2.5)
    draw(base["states"].cx[w:e, s:n], ax, boundary=True, color="#9a9a9a", linewidth=0.4, zorder=3)
    draw(base["countries"].cx[w:e, s:n], ax, boundary=True, color="#555555", linewidth=0.8, zorder=3)
    places = base["places"].cx[w:e, s:n]
    places = places[places.scalerank <= max_rank]
    labelled = set()
    for _, p in places.iterrows():
        ax.plot(p.geometry.x, p.geometry.y, "o", ms=2.5, color="#333333", zorder=4)
        ax.text(p.geometry.x + 0.006 * (e - w), p.geometry.y + 0.004 * (n - s), p["name"], fontsize=7, zorder=4,
                color="#222222")
        labelled.add(p["name"])
    for name, (x, y) in EXTRA_PLACES.items():
        if w < x < e and s < y < n and name not in labelled:
            ax.plot(x, y, "o", ms=2.5, color="#333333", zorder=4)
            ax.text(x + 0.006 * (e - w), y + 0.004 * (n - s), name, fontsize=7, zorder=4, color="#222222")
    ax.set_xlim(w, e)
    ax.set_ylim(s, n)
    ax.set_aspect(1 / np.cos(np.radians((s + n) / 2)))
    ax.tick_params(labelsize=7)
    scalebar(ax, w, s, e, n)
    ax.legend(handles=[Patch(color=FLOOD, label=legend_label)], loc="lower right", fontsize=9, framealpha=0.95)
    ax.set_title(f"{title}\n{subtitle}", fontsize=10)
    fig.text(0.01, 0.01, "DeltaDTM terrain; COAST-RP 100-year level + IPCC AR6 median sea-level rise (SSP5-8.5, 2050); "
             "no flood defences. Screening estimate, not checked against observed floods. Cells ~"
             f"{res * 111:.2f} km, coloured by majority. Base map: Natural Earth.", fontsize=6.5, color="#444444")
    fig.tight_layout(rect=[0, 0.02, 1, 1])
    pdf.savefig(fig, dpi=150)
    if png is not None:
        fig.savefig(png, dpi=60)
    plt.close(fig)


def main() -> None:
    """Write the atlas."""
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("work_dir", type=Path)
    ap.add_argument("basemap_dir", type=Path)
    ap.add_argument("--ssp", default="ssp585", choices=["ssp245", "ssp585"])
    ap.add_argument("--out", type=Path)
    ap.add_argument("--png-dir", type=Path, help="Also save small PNG previews of each page here")
    args = ap.parse_args()
    nb = args.basemap_dir
    base = {
        "countries": gpd.read_file(nb / "ne_50m_admin_0_countries" / "ne_50m_admin_0_countries.shp"),
        "lakes": gpd.read_file(nb / "ne_10m_lakes" / "ne_10m_lakes.shp"),
        "places": gpd.read_file(nb / "ne_10m_populated_places_simple" / "ne_10m_populated_places_simple.shp"),
        "states": gpd.read_file(Path("../irt_data/states_4326.geojson")),
    }
    out = args.out or args.work_dir / "maps" / f"coastal_flood_atlas_{args.ssp}_2050.pdf"
    out.parent.mkdir(parents=True, exist_ok=True)
    parts = [
        ("A", f"rp100_nodrop_{args.ssp}_2050__comparison",
         "Part A: ours at Climate Central's settings (100-year flood, connected areas, no inland drop)",
         "Below 100-year flood level"),
        ("B", f"{args.ssp}_2050__lower",
         "Part B: ours, our method (lower estimate: same water level, 0.2 m/km inland drop)",
         "Flooded at the 100-year level (with inland drop)"),
    ]
    with PdfPages(out) as pdf:
        if args.png_dir:
            args.png_dir.mkdir(parents=True, exist_ok=True)
        for part, run, subtitle, legend in parts:
            for i, (title, (w, s, e, n, rank)) in enumerate(PAGES.items(), start=1):
                png = args.png_dir / f"{part}{i}.png" if args.png_dir else None
                page(pdf, title, subtitle, (w, s, e, n), rank, args.work_dir / "depth" / run, base, legend, png)
                print(subtitle[:6], title, flush=True)
        meta = pdf.infodict()
        meta["Title"] = f"IRT coastal flood screening maps vs Climate Central settings ({args.ssp}, 2050)"
    print(out)


if __name__ == "__main__":
    main()
