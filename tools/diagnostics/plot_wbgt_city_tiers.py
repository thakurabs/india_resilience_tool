"""Render city-tier concentric dots from published block outdoor WBGT masters."""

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
from matplotlib.patches import Arc, Circle, PathPatch, Rectangle
from matplotlib.textpath import TextPath, TextToPath
from matplotlib.transforms import Affine2D
import numpy as np
import pandas as pd

from india_resilience_tool.app.color_range_controls import compute_color_range_defaults
from india_resilience_tool.utils.naming import normalize_name
from india_resilience_tool.viz.colors import apply_fillcolor_binned, get_binned_cmap_hex_list


SLUG = "wbgt_outdoor_route_b_days_ge_32"
LABELS = ["Very low", "Low", "Moderate", "High", "Very high"]


def location_keys(frame: pd.DataFrame, columns: list[str]) -> pd.Series:
    """Normalize all three admin names; never match on a city name alone."""
    normalized = frame[columns].fillna("").map(normalize_name)
    return normalized.apply("|".join, axis=1)


def dot_positions(count: int, inner: float, outer: float) -> np.ndarray:
    """Space equal dots along circular tracks, leaving clear perimeter labels."""
    if count < 0 or inner < 0 or outer <= inner:
        raise ValueError("Count and ring bounds must be non-negative and ordered")
    if count == 0:
        return np.empty((0, 2))
    if inner == 0 and count == 1:
        return np.array([[0.0, 0.0]])
    low, high = inner + 0.04, outer - 0.04
    if high <= low:
        raise ValueError("Ring is too narrow for dots and perimeter clearance")
    if inner == 0 and count <= 12:
        tracks = np.array([outer * 0.52])
    else:
        area = np.pi * (high**2 - low**2)
        spacing = np.sqrt(area / count * 2 / np.sqrt(3))
        track_count = max(1, round((high - low) / spacing) + 1)
        tracks = np.linspace(low, high, track_count) if track_count > 1 else np.array([(low + high) / 2])
    allocations = count * tracks / tracks.sum()
    counts = np.floor(allocations).astype(int)
    remainder = count - counts.sum()
    counts[np.argsort(-(allocations - counts))[:remainder]] += 1
    positions = []
    for index, (radius, n) in enumerate(zip(tracks, counts)):
        if n == 0:
            continue
        phase = np.pi / 2 + (index % 2) * np.pi / n
        angles = phase + np.arange(n) * 2 * np.pi / n
        positions.extend(zip(radius * np.cos(angles), radius * np.sin(angles)))
    points = np.asarray(positions)
    distances = np.linalg.norm(points[:, None] - points[None, :], axis=-1)
    np.fill_diagonal(distances, np.inf)
    if np.min(distances) < 0.032:
        raise ValueError(f"Cannot pack {count} cities in the requested ring")
    return points


def labelled_perimeter(ax: Axes, radius: float, label: str) -> None:
    """Draw a circle interrupted by a centred, curved label on its upper arc."""
    font = FontProperties(family="DejaVu Sans", weight="semibold", size=1)
    text_metrics = TextToPath()
    # Convert typographic points to equal-aspect axis data units.
    data_per_point = (ax.get_xlim()[1] - ax.get_xlim()[0]) / (ax.get_window_extent().width / ax.figure.dpi * 72)
    font_size = 14 * data_per_point
    advances = np.array([text_metrics.get_text_width_height_descent(char, font, False)[0]
                         for char in label]) * font_size
    width = advances.sum()
    gap = np.degrees((width + 0.045) / radius)
    ax.add_patch(Arc((0, 0), 2 * radius, 2 * radius, theta1=90 + gap / 2,
                     theta2=450 - gap / 2, linewidth=1.1, color="#626b73", zorder=3))
    cursor = -width / 2
    for char, advance in zip(label, advances):
        angle = np.pi / 2 - (cursor + advance / 2) / radius
        if char != " ":
            path = TextPath((0, 0), char, size=font_size, prop=font)
            transform = (Affine2D().translate(-advance / 2, -font_size * 0.36)
                         .rotate(angle - np.pi / 2)
                         .translate(radius * np.cos(angle), radius * np.sin(angle)))
            ax.add_patch(PathPatch(path, transform=transform + ax.transData,
                                   facecolor="#303941", linewidth=0, zorder=4))
        cursor += advance


def order_positions_clockwise(positions: np.ndarray) -> np.ndarray:
    """Order existing positions clockwise from noon, breaking angle ties by radius."""
    if len(positions) == 0:
        return positions.copy()
    angles = np.mod(np.pi / 2 - np.arctan2(positions[:, 1], positions[:, 0]), 2 * np.pi)
    angles[np.isclose(angles, 2 * np.pi, rtol=0, atol=1e-12)] = 0
    radii = np.linalg.norm(positions, axis=1)
    return positions[np.lexsort((radii, np.round(angles, 12)))]


def build_figure(bundle: Path, city_dir: Path, output: Path, scenario: str, period: str) -> None:
    """Join city blocks, preserve missing data, and export figure plus audit data.

    Values are published ensemble means of annual area-weighted exceedance days.
    Classes use nationwide block p2–p98 equal intervals, clipped at both ends;
    these are relative display classes, not health-impact thresholds.
    """
    column = f"{SLUG}_days__{scenario}__{period}__mean"
    model_column = f"{SLUG}_days__{scenario}__{period}__n_models"
    masters = sorted((bundle / "metrics" / SLUG / "masters" / "admin" / "block").glob("*.parquet"))
    if not masters:
        raise FileNotFoundError("No published block WBGT masters found")
    tables = [pd.read_parquet(path) for path in masters]
    blocks = pd.concat(tables, ignore_index=True)
    blocks["join_key"] = location_keys(blocks, ["state", "district", "block"])
    if blocks.join_key.duplicated().any():
        raise ValueError("Ambiguous duplicate block keys in published masters")
    blocks["days_per_year"] = pd.to_numeric(blocks[column], errors="coerce").replace([np.inf, -np.inf], np.nan)
    finite = blocks.days_per_year.dropna()
    if finite.empty:
        raise ValueError("Selected scenario/period has no finite block values")
    if not finite.between(0, 366).all():
        raise ValueError("Annual exceedance values outside 0–366 days")
    _, _, lower, upper = compute_color_range_defaults(finite)
    edges = np.linspace(lower, upper, 6)
    city_paths = [city_dir / f"India_Tier{tier}_Cities_pp.csv" for tier in (1, 2, 3)]
    city_tables = []
    for tier, path in enumerate(city_paths, 1):
        table = pd.read_csv(path, encoding="utf-8-sig")
        table["tier"] = tier
        table["source_row"] = np.arange(1, len(table) + 1)
        table["join_key"] = location_keys(table, ["state_name", "district_name", "block_name"])
        city_tables.append(table)
    cities = pd.concat(city_tables, ignore_index=True)
    if cities.empty:
        raise ValueError("The supplied city lists are empty")
    cities = cities.merge(blocks[["join_key", "days_per_year", model_column, "exclusion_reason"]],
                          on="join_key", how="left", validate="many_to_one", indicator=True)
    cities["match_status"] = np.where(cities._merge.eq("left_only"), "unmatched block",
                                    np.where(cities.days_per_year.isna(), "missing WBGT", "matched"))
    cities = apply_fillcolor_binned(cities, "days_per_year", lower, upper, cmap_name="YlOrRd", nlevels=5)
    indices = np.clip(np.searchsorted(edges, cities.days_per_year, side="right") - 1, 0, 4)
    cities["hazard_class"] = [LABELS[i] if pd.notna(v) else "No data" for i, v in zip(indices, cities.days_per_year)]
    class_order = LABELS + ["No data"]
    cities["_class_order"] = cities.hazard_class.map({label: i for i, label in enumerate(class_order)})
    counts = pd.crosstab(cities.tier, cities.hazard_class).reindex(index=[1, 2, 3], columns=class_order, fill_value=0)
    fig = plt.figure(figsize=(11, 13.5), facecolor="white")
    # Retain the previous figure's physical circle dimensions; add space below.
    ax = fig.add_axes([0.06, 0.32, 0.88, 7.8 / 13.5])
    ax.set_aspect("equal")
    ax.set_xlim(-1.055, 1.055)
    ax.set_ylim(-1.055, 1.055)
    ax.axis("off")
    radii = [0, 0.22, 0.44, 1.0]
    # Resolve the square plotting box before sizing the perimeter lettering.
    ax.apply_aspect()
    for tier, radius in enumerate(radii[1:], 1):
        labelled_perimeter(ax, radius, f"Tier {tier}")
    for tier in (1, 2, 3):
        ordered = cities.loc[cities.tier.eq(tier)].sort_values(["_class_order", "source_row"])
        positions = order_positions_clockwise(dot_positions(len(ordered), radii[tier - 1], radii[tier]))
        cities.loc[ordered.index, "plot_x"] = positions[:, 0]
        cities.loc[ordered.index, "plot_y"] = positions[:, 1]
        for (x, y), color in zip(positions, ordered.fillColor):
            ax.add_patch(Circle((x, y), 0.013, facecolor=color, edgecolor="#77715e", linewidth=0.28))
    fig.text(0.5, 0.970, "Extreme humid heat by city tier", fontsize=23, weight="bold", color="#20262c", ha="center")
    scenario_label = {"ssp585": "SSP5-8.5", "ssp245": "SSP2-4.5"}[scenario]
    fig.text(0.5, 0.943, f"Outdoor WBGT ≥32°C  ·  {scenario_label}  ·  {period.replace('-', '–')}", fontsize=12, color="#53616d", ha="center")
    counts_text = "   ·   ".join(f"Tier {tier}: {int(cities.tier.eq(tier).sum()):,}" for tier in (1, 2, 3))
    fig.text(0.5, 0.921, f"One dot = one city    |    {counts_text}", fontsize=10, color="#53616d", ha="center")
    fig.text(0.5, 0.901, "Classes run clockwise from the top within each tier", fontsize=9, color="#53616d", ha="center")
    legend = fig.add_axes([0.12, 0.206, 0.76, 0.10])
    legend.axis("off")
    legend.text(0.5, 0.95, "Hazard class · mean days per year", ha="center", fontsize=10, color="#53616d")
    palette = get_binned_cmap_hex_list("YlOrRd", nlevels=5)
    for i, (label, color) in enumerate(zip(LABELS, palette)):
        x = i / 5
        legend.add_patch(Rectangle((x, 0.57), 0.2, 0.18, facecolor=color, edgecolor="white", linewidth=1.2))
        bounds = (f"< {edges[1]:.1f}" if i == 0 else f"≥ {edges[4]:.1f}" if i == 4
                  else f"{edges[i]:.1f}–< {edges[i+1]:.1f}")
        legend.text(x + 0.1, 0.42, label, ha="center", fontsize=10, weight="medium", color="#303941")
        legend.text(x + 0.1, 0.24, bounds, ha="center", fontsize=9, color="#53616d")
    fig.text(0.5, 0.199, "Number of cities in each hazard class", fontsize=10, color="#53616d", ha="center")
    table_ax = fig.add_axes([0.105, 0.085, 0.79, 0.10])
    table_ax.axis("off")
    cell_text = [[f"Tier {tier}", *[str(int(value)) for value in counts.loc[tier]]] for tier in (1, 2, 3)]
    table = table_ax.table(cellText=cell_text, colLabels=["Tier", *class_order],
                           cellLoc="center", colLoc="center", bbox=[0, 0, 1, 1])
    table.auto_set_font_size(False)
    table.set_fontsize(10)
    header_colors = ["#f0f2f4", *palette, "#E8E8E8"]
    for (row, col), cell in table.get_celld().items():
        cell.set_edgecolor("white" if row == 0 else "#dfe3e7")
        cell.set_linewidth(0.7)
        if row == 0:
            cell.set_facecolor(header_colors[col])
            cell.set_text_props(weight="semibold", color="white" if col in (4, 5) else "#303941")
        else:
            cell.set_facecolor("#f6f7f8" if row % 2 else "white")
            cell.set_text_props(weight="semibold" if col == 0 else "normal", color="#303941")
    fig.text(0.5, 0.05, "Published ensemble means for each city's listed administrative block; positions are schematic.", fontsize=9, color="#53616d", ha="center")
    fig.text(0.5, 0.032, "Relative classes use national block p2–p98 intervals, with extremes in the end classes.", fontsize=9, color="#53616d", ha="center")
    output.mkdir(parents=True, exist_ok=True)
    stem = output / f"wbgt_city_tiers_{scenario}_{period}"
    for extension in ("png", "svg", "pdf"):
        fig.savefig(stem.with_suffix(f".{extension}"), dpi=300, facecolor="white")
    plt.close(fig)
    cities.sort_values(["tier", "source_row"]).drop(columns=["_merge", "_metric_val", "_class_order"]).to_csv(output / "city_values.csv", index=False)
    cities.groupby(["tier", "hazard_class"]).size().rename("cities").to_csv(output / "class_counts.csv")
    metadata = {"metric": SLUG, "scenario": scenario, "period": period, "statistic": "mean",
                "units": "days/year", "spatial_proxy": "CSV-listed block; no district fallback",
                "class_method": "National block p2–p98, five equal intervals, clipped end classes",
                "class_edges": edges.tolist(), "cities": len(cities),
                "match_counts": cities.match_status.value_counts().to_dict(),
                "inputs_sha256": {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in city_paths + masters}}
    (output / "provenance.json").write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    print(json.dumps({k: metadata[k] for k in ("cities", "match_counts", "class_edges")}, indent=2))
    print(f"Figure and city-level match diagnostics written to {output}")


def main() -> None:
    """Parse figure input and output locations."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--city-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("docs/figures/wbgt_city_tiers/grouped"))
    parser.add_argument("--scenario", choices=["ssp585", "ssp245"], default="ssp585")
    parser.add_argument("--period", default="2060-2080")
    args = parser.parse_args()
    build_figure(args.bundle, args.city_dir, args.output, args.scenario, args.period)


if __name__ == "__main__":
    main()
