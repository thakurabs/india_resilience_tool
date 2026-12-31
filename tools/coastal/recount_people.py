"""Recount people on flooded land from a finished national coastal run's saved depths (CHG-1253).

No flooding is re-run. For every tile and run the saved depth raster is read, people are
placed on land cells with the current :func:`national_run.people_grid`, and the people
columns of ``blocks.csv`` / ``districts.csv`` are replaced. All other columns are copied
unchanged. The source run is never modified: tables go to a new ``--out`` folder.

The flooded area is recounted as well and must match the source tables, which proves that
the depth rasters, blocks and masks are the ones the run used.

Usage (repo root, Windows irt env):
    python -m tools.coastal.recount_people --spec examples/coastal/national_india.yml \\
        --out scratch/coastal/national_india_20261123_v6_people --workers 8
"""

from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
import time

import numpy as np
import pandas as pd

from tools.coastal import national_run, pipeline

AREA_TOLERANCE = 1e-3  # relative; saved depths are float32, so a few cells sit on the threshold


def run_keys(spec: dict) -> list[tuple[str, str]]:
    """Every (scenario, bound) of a national run, in the run's own order."""
    keys = [national_run.REFERENCE]
    keys += [(sc["name"], b) for sc in national_run.scenarios(spec) for b in national_run.BOUNDS]
    return keys + [(cr["name"], national_run.COMPARISON) for cr in spec.get("comparison_runs", [])]


def load_blocks(spec: dict):
    """Blocks in the run's region, in the run's own order."""
    import geopandas as gpd

    blocks = gpd.read_file(spec["admin_dir"] / "blocks_4326.geojson")
    r = national_run.region_bounds(spec)
    return blocks.cx[r[0]:r[2], r[1]:r[3]].reset_index(drop=True)


def count_tiles(spec_path: Path, tiles: list[str]) -> list[tuple[str, np.ndarray, dict]]:
    """Per-tile block sums for every run: ``(tile, block ids, {run: tally})``."""
    import rasterio

    spec = national_run.read_spec(spec_path)
    blocks = load_blocks(spec)
    seps = list(spec.get("separate_areas", {}))
    out = []
    for tile in tiles:
        t0 = time.monotonic()
        m = national_run.load_mosaic(spec, tile)
        idx, area = national_run.admin_raster(spec, m, blocks)
        static = dict(idx=idx, area=area, inb=idx >= 0, pop=national_run.people_grid(spec, m, area),
                      sep=national_run.separate_mask(spec, m) if seps else np.zeros(idx.shape, dtype=np.uint8))
        static["ids"] = np.unique(idx[static["inb"]])
        sums = {}
        for name, bound in run_keys(spec):
            with rasterio.open(spec["work_dir"] / "depth" / f"{name}__{bound}" / f"{tile}.tif") as src:
                depth = src.read(1, masked=True).astype(float).filled(np.nan)
            sums[(name, bound)] = national_run.tally(static, depth, spec["depth_threshold_m"], seps)
        out.append((tile, static["ids"], sums))
        print(f"{tile} {time.monotonic() - t0:.0f}s", flush=True)
    return out


def replace_people(blocks_csv: pd.DataFrame, districts_csv: pd.DataFrame,
                   people: dict[str, np.ndarray]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Swap the people columns in both tables; ``people`` holds one value per ``blocks_csv`` row."""
    known = [c for c in blocks_csv.columns if "flooded_people__" in c]
    if set(known) != set(people):
        raise ValueError(f"People columns differ from the run's: {sorted(set(known) ^ set(people))}")
    b, d = blocks_csv.copy(), districts_csv.copy()
    for col in known:
        b[col] = people[col]
    keys = ["state_name", "district_name", "dist_lgd_code"]
    sums = b.groupby(keys, as_index=False)[known].sum()
    if not sums[keys].equals(d[keys]):
        raise ValueError("Districts do not line up with the run's districts.csv")
    d[known] = sums[known]
    return b, d


def recount(spec_path: Path, out: Path, workers: int = 4) -> pd.DataFrame:
    """Recount people for a finished run and write new tables to ``out``."""
    spec = national_run.read_spec(spec_path)
    if not spec.get("population"):
        raise ValueError("The spec has no population raster")
    if out.resolve() == Path(spec["work_dir"]).resolve():
        raise ValueError("--out must not be the run's own folder")
    out.mkdir(parents=True, exist_ok=False)
    source = {n: spec["work_dir"] / n for n in ("blocks.csv", "districts.csv")}
    old_b, old_d = (pd.read_csv(p) for p in source.values())
    blocks = load_blocks(spec)
    keep = blocks.state_name.isin(spec["states"]).to_numpy()
    if blocks.block_key[keep].astype(str).tolist() != old_b.block_key.astype(str).tolist():
        raise ValueError("Blocks do not line up with the run's blocks.csv")
    tiles, keys, seps = list(spec["tiles"]), run_keys(spec), list(spec.get("separate_areas", {}))
    parts = [tiles[i::workers] for i in range(workers) if tiles[i::workers]]
    with ProcessPoolExecutor(len(parts)) as pool:
        done = [r for part in pool.map(count_tiles, [spec_path] * len(parts), parts) for r in part]
    done.sort(key=lambda r: tiles.index(r[0]))  # fixed summation order

    def total(key: tuple[str, str], name: str) -> np.ndarray:
        s = np.zeros(len(blocks))
        for _, ids, sums in done:
            s[ids] += sums[key][name]
        return s[keep]

    people, rows = {}, []
    for key in keys:
        run = f"{key[0]}__{key[1]}"
        people[f"flooded_people__{run}"] = total(key, "people")
        for sep in seps:
            people[f"separate_flooded_people__{national_run.slugify(sep)}__{run}"] = total(key, f"sep_people::{sep}")
        area_old, area_new = old_b[f"flooded_km2__{run}"].sum(), total(key, "flooded").sum() / 1e6
        if abs(area_new - area_old) > AREA_TOLERANCE * max(area_old, 1.0):
            raise ValueError(f"{run}: recounted area {area_new:.1f} km2 does not match the run's {area_old:.1f}")
        rows.append(dict(run=run, area_km2_run=area_old, area_km2_recount=area_new,
                         people_run=old_b[f"flooded_people__{run}"].sum(),
                         people_recount=people[f"flooded_people__{run}"].sum()))
    b, d = replace_people(old_b, old_d, people)
    b.to_csv(out / "blocks.csv", index=False)
    d.to_csv(out / "districts.csv", index=False)
    summary = pd.DataFrame(rows)
    summary.to_csv(out / "summary.csv", index=False)
    pipeline.save_json(out / "recount.json", {
        "change_id": "CHG-1253", "spec": str(spec_path), "source_run": str(spec["work_dir"]),
        "method": "people placed on land cells within each source population cell",
        "inputs": {n: pipeline.digest(p) for n, p in source.items()},
        "outputs": {n: pipeline.digest(out / n) for n in ("blocks.csv", "districts.csv", "summary.csv")}})
    return summary


def main() -> None:
    """Command line entry point."""
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--spec", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True, help="new folder for the recounted tables")
    ap.add_argument("--workers", type=int, default=4)
    a = ap.parse_args()
    print(recount(a.spec, a.out, max(1, a.workers)).round(1).to_string(index=False))


if __name__ == "__main__":
    main()
