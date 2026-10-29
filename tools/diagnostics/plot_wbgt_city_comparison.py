"""Compare historical/future outdoor WBGT using fixed city positions and colours."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.axes import Axes
from matplotlib.font_manager import FontProperties
from matplotlib.offsetbox import AnchoredOffsetbox, HPacker, TextArea
from matplotlib.patches import Arc, Circle, FancyArrowPatch, PathPatch, Rectangle
from matplotlib.textpath import TextPath, TextToPath
from matplotlib.transforms import Affine2D
import numpy as np
import pandas as pd

from india_resilience_tool.utils.naming import normalize_name
from india_resilience_tool.viz.colors import apply_fillcolor_binned, get_binned_cmap_hex_list


SLUG = "wbgt_outdoor_route_b_days_ge_32"
LABELS = ["Very low", "Low", "Moderate", "High", "Very high"]


def location_keys(frame: pd.DataFrame, columns: list[str]) -> pd.Series:
    """Normalize all three admin names; never match on a city name alone."""
    normalized = frame[columns].fillna("").map(normalize_name)
    return normalized.apply("|".join, axis=1)


def labelled_perimeter(ax: Axes, radius: float, label: str) -> None:
    """Draw a circle interrupted by an upright, curved label on its bottom arc."""
    font = FontProperties(family="DejaVu Sans", weight="semibold", size=1)
    text_metrics = TextToPath()
    # Convert typographic points to equal-aspect axis data units.
    data_per_point = (ax.get_xlim()[1] - ax.get_xlim()[0]) / (ax.get_window_extent().width / ax.figure.dpi * 72)
    font_size = 12 * data_per_point
    advances = np.array([text_metrics.get_text_width_height_descent(char, font, False)[0]
                         for char in label]) * font_size
    width = advances.sum()
    gap = np.degrees((width + 0.045) / radius)
    ax.add_patch(Arc((0, 0), 2 * radius, 2 * radius, theta1=270 + gap / 2,
                     theta2=630 - gap / 2, linewidth=0.75, color="#a1a9b0", zorder=3))
    cursor = -width / 2
    for char, advance in zip(label, advances):
        angle = -np.pi / 2 + (cursor + advance / 2) / radius
        if char != " ":
            path = TextPath((0, 0), char, size=font_size, prop=font)
            transform = (Affine2D().translate(-advance / 2, -font_size * 0.36)
                         .rotate(angle + np.pi / 2)
                         .translate(radius * np.cos(angle), radius * np.sin(angle)))
            ax.add_patch(PathPatch(path, transform=transform + ax.transData,
                                   facecolor="#303941", linewidth=0, zorder=4))
        cursor += advance


def build_comparison(bundle: Path, city_values: Path, output: Path) -> None:
    """Export paired panels with an unchanged city-to-position mapping.

    Both panels use the future figure's intervals rounded to the nearest ten. Historical
    values are recoloured in place, never independently sorted or rescaled.
    Counts at >=150 days/year are descriptive frequency counts, not health classes.
    Missing values retain the existing grey rather than becoming zero.
    """
    cities = pd.read_csv(city_values)
    if cities.empty or cities[["tier", "source_row"]].duplicated().any():
        raise ValueError("City audit must contain a non-empty, unique tier/row roster")
    if not np.isfinite(cities[["plot_x", "plot_y"]].to_numpy()).all():
        raise ValueError("Every city must have finite fixed plot coordinates")
    original_scale = city_values.with_name("provenance.json")
    scale = json.loads(original_scale.read_text(encoding="utf-8"))
    source_edges = np.asarray(scale["class_edges"], dtype=float)
    if len(source_edges) != 6 or not np.isfinite(source_edges).all() or not (np.diff(source_edges) > 0).all():
        raise ValueError("Expected six increasing finite shared colour edges")
    edges = np.round(source_edges / 10) * 10
    widths = np.diff(edges)
    if not (widths > 0).all() or not np.allclose(widths, widths[0]):
        raise ValueError("Rounded colour edges must retain five equal, non-empty intervals")
    masters = sorted((bundle / "metrics" / SLUG / "masters" / "admin" / "block").glob("*.parquet"))
    if not masters:
        raise FileNotFoundError("No published outdoor WBGT block masters found")
    blocks = pd.concat([pd.read_parquet(path) for path in masters], ignore_index=True)
    blocks["join_key"] = location_keys(blocks, ["state", "district", "block"])
    periods = [("historical", "1990-2010", "Historical"), ("ssp585", "2060-2080", "Future")]
    columns = [f"{SLUG}_days__{scenario}__{period}__mean" for scenario, period, _ in periods]
    cities = cities.merge(blocks[["join_key", *columns]], on="join_key", how="left", validate="many_to_one", indicator=True)
    if not cities._merge.eq("both").all():
        raise ValueError("Some city blocks no longer match the published masters")
    for column in columns:
        cities[column] = pd.to_numeric(cities[column], errors="coerce").replace([np.inf, -np.inf], np.nan)
        finite = cities[column].dropna()
        if finite.empty or not finite.between(0, 366).all():
            raise ValueError(f"No usable annual-day values or values outside 0–366: {column}")
    if not np.allclose(cities.days_per_year, cities[columns[1]], equal_nan=True, rtol=0, atol=1e-5):
        raise ValueError("Future source values differ from the grouped audit; refresh that figure first")
    paired = cities[columns].notna().all(axis=1)
    high_counts = [int(cities.loc[paired, col].ge(150).sum()) for col in columns]
    fig = plt.figure(figsize=(15, 10), facecolor="white")
    headline = HPacker(children=[
        TextArea("From ", textprops={"fontsize": 40, "color": "#303941"}),
        TextArea(f"{high_counts[0]:,}", textprops={"fontsize": 54, "weight": "bold", "color": "#626c76"}),
        TextArea(" cities to ", textprops={"fontsize": 40, "color": "#303941"}),
        TextArea(f"{high_counts[1]:,}.", textprops={"fontsize": 54, "weight": "bold", "color": "#b4002b"}),
    ], align="baseline", pad=0, sep=0)
    fig.add_artist(AnchoredOffsetbox(loc="center", child=headline, pad=0, frameon=False,
                                    bbox_to_anchor=(0.5, 0.948), bbox_transform=fig.transFigure))
    fig.text(0.5, 0.883, "Facing 150+ days of extreme humid heat per year", ha="center",
             fontsize=20, color="#303941")
    fig.text(0.5, 0.850, f"Outdoor WBGT ≥32°C  ·  {len(cities):,} cities shown  ·  one dot = one city",
             ha="center", fontsize=11, color="#53616d")
    summary = []
    for panel, ((scenario, period, title), column) in enumerate(zip(periods, columns)):
        center = 0.25 + panel * 0.5
        fig.text(center, 0.805, title, fontsize=21, weight="bold", ha="center", color="#20262c")
        label = period.replace("-", "–") + (" · Pessimistic (SSP5-8.5)" if panel else "")
        fig.text(center, 0.778, label, fontsize=11, ha="center", color="#53616d")
        ax = fig.add_axes([0.005 + panel * 0.5, 0.12, 0.49, 0.645])
        ax.set_aspect("equal")
        ax.set_xlim(-1.055, 1.055)
        ax.set_ylim(-1.055, 1.055)
        ax.axis("off")
        ax.apply_aspect()
        for tier, radius in enumerate([0.22, 0.44, 1.0], 1):
            labelled_perimeter(ax, radius, f"Tier {tier}")
        colored = apply_fillcolor_binned(cities[[column]].copy(), column, edges[0], edges[-1], cmap_name="YlOrRd", nlevels=5)
        class_ids = np.clip(np.searchsorted(edges, cities[column], side="right") - 1, 0, 4)
        cities[f"{scenario}_class"] = [LABELS[i] if pd.notna(value) else "No data" for i, value in zip(class_ids, cities[column])]
        cities[f"{scenario}_color"] = colored.fillColor.to_numpy()
        for x, y, color in zip(cities.plot_x, cities.plot_y, colored.fillColor):
            ax.add_patch(Circle((x, y), 0.0145, facecolor=color, edgecolor="#8a8475", linewidth=0.16))
        missing = int(cities[column].isna().sum())
        summary.append({"scenario": scenario, "period": period, "threshold_days_per_year": 150,
                        "cities_ge_150_on_paired_support": high_counts[panel], "no_data": missing,
                        "median_days_on_paired_support": float(cities.loc[paired, column].median())})
    fig.add_artist(FancyArrowPatch((0.477, 0.4425), (0.523, 0.4425), transform=fig.transFigure,
                                  arrowstyle="->", mutation_scale=19, linewidth=1.3, color="#a1a9b0"))
    legend = fig.add_axes([0.20, 0.035, 0.60, 0.080])
    legend.axis("off")
    legend.text(0.5, 0.94, "Days per year, $d$, with outdoor WBGT ≥32°C",
                ha="center", fontsize=11, color="#53616d")
    for i, color in enumerate(get_binned_cmap_hex_list("YlOrRd", nlevels=5)):
        legend.add_patch(Rectangle((i / 5, 0.45), 0.2, 0.22, facecolor=color, edgecolor="white", linewidth=1))
        bounds = (rf"$d < {edges[1]:.0f}$" if i == 0 else rf"$d \geq {edges[4]:.0f}$" if i == 4
                  else rf"${edges[i]:.0f} \leq d < {edges[i+1]:.0f}$")
        legend.text((i + 0.5) / 5, 0.22, bounds, ha="center", fontsize=15,
                    math_fontfamily="cm", color="#53616d")
    fig.text(0.5, 0.014, "City values represent administrative-block averages.",
             ha="center", fontsize=9.5, color="#53616d")
    output.mkdir(parents=True, exist_ok=True)
    for extension in ("png", "svg", "pdf"):
        path = output / f"wbgt_historical_future.{extension}"
        fig.savefig(path, dpi=250, facecolor="white")
        if extension == "svg":
            path.write_text("\n".join(line.rstrip() for line in path.read_text(encoding="utf-8").splitlines()) + "\n", encoding="utf-8")
    plt.close(fig)
    cities.drop(columns=["_merge"]).to_csv(output / "city_comparison.csv", index=False)
    pd.DataFrame(summary).to_csv(output / "summary.csv", index=False)
    provenance = {"metric": SLUG, "shared_class_edges": edges.tolist(),
                  "unrounded_source_edges": source_edges.tolist(),
                  "class_rule": "Source edges rounded to nearest ten; shared actual colour bins in both panels; end classes include extremes",
                  "scale_source": str(original_scale), "position_source": str(city_values),
                  "position_rule": "Same city at exactly the same coordinates in both panels; fixed future ordering",
                  "paired_cities": int(paired.sum()), "summary": summary,
                  "inputs_sha256": {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in [city_values, original_scale, *masters]}}
    (output / "provenance.json").write_text(json.dumps(provenance, indent=2), encoding="utf-8")
    print(json.dumps({"paired_cities": int(paired.sum()), "summary": summary}, indent=2))


def main() -> None:
    """Parse local inputs and the comparison export directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--city-values", type=Path, default=Path("docs/figures/wbgt_city_tiers/inputs/city_values.csv"))
    parser.add_argument("--output", type=Path, default=Path("docs/figures/wbgt_city_tiers"))
    args = parser.parse_args()
    build_comparison(args.bundle, args.city_values, args.output)


if __name__ == "__main__":
    main()
