"""Render the national district maps for the IRT launch deck.

Reads the published district masters (ensemble ``__mean``, all models, as the web
tool shows them) and ``districts_4326.geojson``; writes PNGs to ``assets/maps/``.

* ``txx45_base.png`` / ``txx45_ssp585_mid.png``: districts whose hottest day of the
  year (TXx) is >= 45 degC, 1990-2010 vs 2040-2060 SSP5-8.5 (slides 1 and 6).
* ``txx45l_*.png``: the same maps on the light background (slide 6).
* ``wbgt_cities_circles.png``: the two circle panels cropped from the approved
  World Cities Day figure (``docs/figures/wbgt_city_tiers/``), values unchanged.
* ``*_thumb_*.svg``: vector thumbnails for slide 6 (simplified outlines, no district
  hairlines, State borders only), sharp at any size.
* ``wbgt_cities_dots.svg``: one dot per city (965 with data in both periods), red
  where outdoor WBGT >= 32 degC on 150+ days a year, from the World Cities Day audit
  table ``docs/figures/wbgt_city_tiers/city_comparison.csv`` (same values and layout
  as the approved figure; cities without data in grey).
* ``tn25_base.png`` / ``tn25_ssp585_mid.png``: districts with >= 120 nights/yr above
  25 degC, same periods (slide 6).

Districts with no value are drawn in the neutral fill (never treated as zero).

Run (Windows irt env, from the repo root)::

    python docs/presentations/irt_launch/make_maps.py --data-dir D:/projects/irt_data
"""
from __future__ import annotations

import argparse
import glob
import os

import geopandas as gpd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "assets", "maps")

THEMES = {
    "dark": {"bg": "#14283A", "base": "#2B4256", "edge": "#14283A", "state": "#5F7689"},
    "light": {"bg": "#F5F2EA", "base": "#DCD6C8", "edge": "#F5F2EA", "state": "#9C9585"},
}


def masters(data_dir: str, metric: str) -> pd.DataFrame:
    """Concatenate the per-State district masters for one metric."""
    files = glob.glob(os.path.join(data_dir, "processed_optimised", "metrics", metric, "masters", "admin", "district", "*.parquet"))
    if not files:
        raise FileNotFoundError(f"no district masters for {metric}")
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def render(gdf: gpd.GeoDataFrame, states: gpd.GeoDataFrame, flag: pd.Series, colour: str, theme: str, path: str) -> int:
    """Draw districts, highlighting those where ``flag`` is True; return the count."""
    t = THEMES[theme]
    fig, ax = plt.subplots(figsize=(8, 9), dpi=200)
    fig.patch.set_facecolor(t["bg"])
    ax.set_facecolor(t["bg"])
    gdf.plot(ax=ax, color=t["base"], edgecolor=t["edge"], linewidth=0.15)
    hit = gdf[flag.fillna(False).to_numpy()]
    if len(hit):
        hit.plot(ax=ax, color=colour, edgecolor=t["edge"], linewidth=0.15)
    states.boundary.plot(ax=ax, color=t["state"], linewidth=0.35)
    ax.set_axis_off()
    ax.set_xlim(67.5, 98.0)
    ax.set_ylim(6.0, 37.5)
    fig.savefig(path, facecolor=t["bg"], bbox_inches="tight", pad_inches=0.05)
    plt.close(fig)
    return int(len(hit))


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--data-dir", required=True)
    a = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)
    gdf = gpd.read_file(os.path.join(a.data_dir, "districts_4326.geojson"))
    states = gpd.read_file(os.path.join(a.data_dir, "states_4326.geojson"))
    jobs = [
        ("txx_annual_max", "txx_annual_max_C", 45.0, "txx45", "#E4572E", "dark"),
        ("txx_annual_max", "txx_annual_max_C", 45.0, "txx45l", "#E4572E", "light"),
        ("tasmin_tropical_nights_gt25", "tropical_nights_gt_25C", 120.0, "tn25", "#7B5EA7", "light"),
    ]
    for metric, prefix, thr, key, colour, theme in jobs:
        m = masters(a.data_dir, metric)
        j = gdf.merge(m, left_on=["state_name", "district_name"], right_on=["state", "district"], how="left")
        if len(j) != len(gdf):
            raise ValueError(f"{metric}: join changed row count {len(gdf)} -> {len(j)}")
        missing = int(j[f"{prefix}__historical__1990-2010__mean"].isna().sum())
        for lab, col in (("base", f"{prefix}__historical__1990-2010__mean"),
                         ("ssp585_mid", f"{prefix}__ssp585__2040-2060__mean")):
            n = render(j, states, j[col] >= thr, colour, theme, os.path.join(OUT, f"{key}_{lab}.png"))
            print(f"{key}_{lab}: {n} districts >= {thr} (unmatched/no value: {missing})")
        if key in ("txx45l", "tn25"):
            tkey = "txx45" if key == "txx45l" else "tn25"
            for lab, col in (("base", f"{prefix}__historical__1990-2010__mean"),
                             ("ssp585_mid", f"{prefix}__ssp585__2040-2060__mean")):
                render_thumb(j, states, j[col] >= thr, colour, os.path.join(OUT, f"{tkey}_thumb_{lab}.svg"))
    repo = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
    crop_wbgt(repo)
    wbgt_dots(repo)


def render_thumb(gdf: gpd.GeoDataFrame, states: gpd.GeoDataFrame, flag: pd.Series, colour: str, path: str) -> int:
    """Vector thumbnail: simplified districts, no district edges, State borders only."""
    fig, ax = plt.subplots(figsize=(4, 4.5))
    fig.patch.set_alpha(0)
    ax.set_facecolor("none")
    # Dissolve before drawing: one outline for India, one shape for the highlighted
    # districts. Fewer paths (smaller SVG) and no anti-aliasing seams between districts.
    st = states.copy()
    st["geometry"] = st.geometry.simplify(0.02, preserve_topology=True)
    gpd.GeoSeries([st.union_all()], crs=st.crs).plot(ax=ax, color="#DCD6C8", linewidth=0)
    hit = gdf[flag.fillna(False).to_numpy()]
    if len(hit):
        u = gpd.GeoSeries([hit.union_all()], crs=gdf.crs).simplify(0.02, preserve_topology=True)
        u.plot(ax=ax, color=colour, linewidth=0)
    st.boundary.plot(ax=ax, color="#FFFFFF", linewidth=0.7)
    ax.set_axis_off()
    ax.set_xlim(67.5, 98.0)
    ax.set_ylim(6.0, 37.5)
    fig.savefig(path, transparent=True, bbox_inches="tight", pad_inches=0.02)
    plt.close(fig)
    return int(len(hit))


def wbgt_dots(repo: str) -> None:
    """Two-panel dot graphic: cities with >= 150 days of outdoor WBGT >= 32 degC."""
    df = pd.read_csv(os.path.join(repo, "docs", "figures", "wbgt_city_tiers", "city_comparison.csv"))
    h = "wbgt_outdoor_route_b_days_ge_32_days__historical__1990-2010__mean"
    f = "wbgt_outdoor_route_b_days_ge_32_days__ssp585__2060-2080__mean"
    both = df[h].notna() & df[f].notna()
    fig, axes = plt.subplots(1, 2, figsize=(8, 4))
    fig.patch.set_alpha(0)
    for ax, col in zip(axes, (h, f)):
        c = ["#C9C3B6" if not ok else ("#B00026" if v >= 150 else "#E9B98F") for v, ok in zip(df[col], both)]
        ax.scatter(df.plot_x, df.plot_y, s=26, c=c, linewidths=0)
        ax.set_aspect("equal")
        ax.set_axis_off()
    fig.subplots_adjust(wspace=0.08, left=0, right=1, top=1, bottom=0)
    fig.savefig(os.path.join(OUT, "wbgt_cities_dots.svg"), transparent=True, bbox_inches="tight", pad_inches=0.02)
    plt.close(fig)
    print(f"wbgt dots: paired cities {int(both.sum())}; >=150 days {int((df.loc[both, h] >= 150).sum())} -> {int((df.loc[both, f] >= 150).sum())}")


def crop_wbgt(repo: str) -> None:
    """Crop the historical/future circle panels from the approved WBGT figure."""
    from PIL import Image

    src = os.path.join(repo, "docs", "figures", "wbgt_city_tiers", "wbgt_historical_future.png")
    im = Image.open(src)
    w, h = im.size
    im.crop((0, int(h * 0.16), w, int(h * 0.875))).save(os.path.join(OUT, "wbgt_cities_circles.png"))


if __name__ == "__main__":
    main()
