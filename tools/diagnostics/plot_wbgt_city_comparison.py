"""Compare historical/future outdoor WBGT using fixed city positions and colours."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Circle, Rectangle
import numpy as np
import pandas as pd

from tools.diagnostics.plot_wbgt_city_tiers import LABELS, SLUG, labelled_perimeter, location_keys
from india_resilience_tool.viz.colors import apply_fillcolor_binned, get_binned_cmap_hex_list


def build_comparison(bundle: Path, city_values: Path, output: Path) -> None:
    """Export paired panels with an unchanged city-to-position mapping.

    Both panels use the original future figure's five colour intervals. Historical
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
    edges = np.asarray(scale["class_edges"], dtype=float)
    if len(edges) != 6 or not np.isfinite(edges).all() or not (np.diff(edges) > 0).all():
        raise ValueError("Expected six increasing finite shared colour edges")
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
    fig = plt.figure(figsize=(15, 10.5), facecolor="white")
    fig.text(0.5, 0.955, "Same cities. More days of extreme humid heat.", ha="center",
             fontsize=27, weight="bold", color="#20262c")
    fig.text(0.5, 0.911, f"{high_counts[0]:,} → {high_counts[1]:,} cities with at least 150 days a year",
             ha="center", fontsize=20, weight="semibold", color="#b4002b")
    fig.text(0.5, 0.879, f"Outdoor WBGT ≥32°C  ·  {len(cities):,} cities shown  ·  one dot = one city",
             ha="center", fontsize=11, color="#53616d")
    summary = []
    for panel, ((scenario, period, title), column) in enumerate(zip(periods, columns)):
        center = 0.25 + panel * 0.5
        fig.text(center, 0.825, title, fontsize=23, weight="bold", ha="center", color="#20262c")
        label = period.replace("-", "–") + (" · SSP5-8.5 (pessimistic)" if panel else "")
        fig.text(center, 0.798, label, fontsize=11, ha="center", color="#53616d")
        ax = fig.add_axes([0.025 + panel * 0.5, 0.205, 0.45, 0.565])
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
            ax.add_patch(Circle((x, y), 0.013, facecolor=color, edgecolor="#77715e", linewidth=0.23))
        missing = int(cities[column].isna().sum())
        fig.text(center, 0.185, f"{high_counts[panel]:,} cities with 150+ days/year", fontsize=16,
                 weight="semibold", ha="center", color="#303941")
        summary.append({"scenario": scenario, "period": period, "threshold_days_per_year": 150,
                        "cities_ge_150_on_paired_support": high_counts[panel], "no_data": missing,
                        "median_days_on_paired_support": float(cities.loc[paired, column].median())})
    legend = fig.add_axes([0.22, 0.071, 0.56, 0.083])
    legend.axis("off")
    legend.text(0.5, 0.94, "Days per year with outdoor WBGT ≥32°C · same scale in both panels",
                ha="center", fontsize=11, color="#53616d")
    for i, color in enumerate(get_binned_cmap_hex_list("YlOrRd", nlevels=5)):
        legend.add_patch(Rectangle((i / 5, 0.45), 0.2, 0.22, facecolor=color, edgecolor="white", linewidth=1))
        bounds = (f"< {edges[1]:.1f}" if i == 0 else f"≥ {edges[4]:.1f}" if i == 4
                  else f"{edges[i]:.1f}–< {edges[i+1]:.1f}")
        legend.text((i + 0.5) / 5, 0.22, bounds, ha="center", fontsize=10, color="#53616d")
    fig.text(0.5, 0.036, "City positions are fixed and ordered by future frequency. Values are ensemble means for each city's listed block.",
             ha="center", fontsize=9, color="#53616d")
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
    parser.add_argument("--city-values", type=Path, default=Path("docs/figures/wbgt_city_tiers/grouped/city_values.csv"))
    parser.add_argument("--output", type=Path, default=Path("docs/figures/wbgt_city_tiers/comparison"))
    args = parser.parse_args()
    build_comparison(args.bundle, args.city_values, args.output)


if __name__ == "__main__":
    main()
