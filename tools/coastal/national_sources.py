"""Acquire bounded inputs for the national static coastal run (CHG-0812).

Per 1-degree DeltaDTM tile:

* DeltaDTM v1.1 terrain + Copernicus water mask, via bounded ZIP ranges
  (``tools.coastal.deltadtm``).
* The GEDTM30 water mask for the tile plus a halo, via strict range reads
  (``tools.coastal.domain_sources.crop_raster``). Open water is the union of the
  two masks (CHG-0811: DeltaDTM's own mask misses creeks).

Per region (one window covering all requested tiles):

* EGM2008 geoid heights (PROJ CDN COG) and the DTU21 mean sea surface (HDF5,
  read by HTTP range through fsspec/h5py, no netCDF4 needed). Mean sea level
  above the geoid at each COAST-RP point is DTU21 minus EGM2008.

Everything is written under ``--sources-dir``; existing per-tile results are
reused, never overwritten. No vertical transformation is applied to terrain.

Usage:
    python -m tools.coastal.national_sources --spec examples/coastal/national_odisha.yml [--dry-run]
"""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

import numpy as np

from tools.coastal import deltadtm, domain_sources, pipeline

DTU_URL = domain_sources.DTU
# Region windows for the geoid and mean sea surface. All coastal India plus the
# halo and point margin is about 28 x 20 degrees (CHG-0813); at DTU21's 1-minute
# grid that is about 2 million cells (~9 MB), and 2.5-minute EGM2008 far less.
MAX_WINDOW_DEG = 32.0


def window_check(max_deg: float):
    """Bounds validator for national crops: finite, ordered, inside India's seas, bounded size."""

    def check(bounds: list[float]) -> None:
        if len(bounds) != 4 or not np.isfinite(bounds).all():
            raise ValueError("Four finite WGS84 bounds required")
        west, south, east, north = bounds
        if not (60 <= west < east <= 100 and 0 <= south < north <= 30):
            raise ValueError(f"Bounds {bounds} fall outside the Indian coastal region")
        if east - west > max_deg or north - south > max_deg:
            raise ValueError(f"Bounds {bounds} exceed the {max_deg} degree window limit")

    return check


def tile_bounds(tile: str, halo: float = 0.0) -> list[float]:
    """WGS84 bounds of a DeltaDTM tile ID such as N20E086, optionally padded."""
    lat = int(tile[1:3]) * (1 if tile[0] == "N" else -1)
    lon = int(tile[4:7]) * (1 if tile[3] == "E" else -1)
    return [lon - halo, lat - halo, lon + 1 + halo, lat + 1 + halo]


def fetch_tile(sources: Path, tile: str, reuse: dict[str, str]) -> Path:
    """DeltaDTM terrain/mask for one tile; copy an already-verified local tile if listed."""
    target = sources / "deltadtm" / tile
    if (target / "retrieval.json").is_file():
        return target
    if tile in reuse:
        src = Path(reuse[tile])
        receipt = json.loads((src / "retrieval.json").read_text())
        target.mkdir(parents=True, exist_ok=False)
        for key in ("terrain", "mask"):
            name = f"{key}_{tile}.tif"
            shutil.copy2(src / name, target / name)
            if pipeline.digest(target / name) != receipt["records"][key]["sha256"]:
                raise ValueError(f"Reused {name} does not match its retrieval receipt")
        shutil.copy2(src / "retrieval.json", target / "retrieval.json")
        return target
    # A folder without retrieval.json is an incomplete download made by this
    # function (deltadtm.fetch writes the receipt last); clear it and retry.
    # The 4TU server returns intermittent 502s (seen 2026-11-06).
    import time
    import zipfile

    for attempt in range(1, 4):
        if target.exists():
            shutil.rmtree(target)
        try:
            return deltadtm.fetch(target, tile)
        except (OSError, ValueError, zipfile.BadZipFile) as error:
            if attempt == 3:
                raise
            print(f"  {tile}: attempt {attempt} failed ({error}); retrying in {60 * attempt}s", flush=True)
            time.sleep(60 * attempt)
    raise AssertionError("unreachable")


def fetch_gedtm_mask(sources: Path, tile: str, halo: float) -> Path:
    """GEDTM30 provider water mask for the tile plus halo."""
    target = sources / "gedtm_mask" / f"{tile}.tif"
    receipt = target.with_suffix(".json")
    if receipt.is_file():
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    record = domain_sources.crop_raster(
        domain_sources.RASTERS["terrain_mask"], tile_bounds(tile, halo), target,
        validator=window_check(1 + 2 * halo + 0.01),
    )
    pipeline.save_json(receipt, {"change_id": "CHG-0812", "classes": "2 = water", **record})
    return target


def fetch_geoid(ref_dir: Path, bounds: list[float]) -> Path:
    """EGM2008 2.5-minute geoid heights for the region, into ``ref_dir``."""
    target = ref_dir / "egm2008_geoid.tif"
    if target.with_suffix(".json").is_file():
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    record = domain_sources.crop_raster(domain_sources.RASTERS["geoid"], bounds, target,
                                        validator=window_check(MAX_WINDOW_DEG))
    pipeline.save_json(target.with_suffix(".json"), {"change_id": "CHG-0812", **record})
    return target


def fetch_dtu21(ref_dir: Path, bounds: list[float]) -> Path:
    """DTU21 mean sea surface (m above the ellipsoid) for the region, as compressed npz in ``ref_dir``."""
    import fsspec
    import h5py

    target = ref_dir / "dtu21_mss.npz"
    if target.with_suffix(".json").is_file():
        return target
    window_check(MAX_WINDOW_DEG)(bounds)
    target.parent.mkdir(parents=True, exist_ok=True)
    west, south, east, north = bounds
    with fsspec.open(DTU_URL, block_size=2**20, cache_type="readahead").open() as f:
        size = f.size
        with h5py.File(f, "r") as h:
            lat = h["lat"][:]
            lon = h["lon"][:]
            rows = np.flatnonzero((lat >= south - 0.05) & (lat <= north + 0.05))
            cols = np.flatnonzero((lon >= west - 0.05) & (lon <= east + 0.05))
            var = h["mean_sea_surf_sol2"]
            raw = var[rows[0]: rows[-1] + 1, cols[0]: cols[-1] + 1]
            attrs = {k: (v.decode() if isinstance(v, bytes) else v) for k, v in var.attrs.items()
                     if k in ("units", "long_name", "scale_factor", "add_offset", "_FillValue")}
    fill = attrs.get("_FillValue")
    values = raw.astype(float)
    if fill is not None:
        values[raw == fill] = np.nan
    values = values * float(np.ravel(attrs.get("scale_factor", 1.0))[0]) + float(np.ravel(attrs.get("add_offset", 0.0))[0])
    if not np.isfinite(values).all():
        raise ValueError("DTU21 window contains missing values")
    np.savez_compressed(target, lat=lat[rows[0]: rows[-1] + 1], lon=lon[cols[0]: cols[-1] + 1], mss=values)
    pipeline.save_json(target.with_suffix(".json"), {
        "change_id": "CHG-0812", "source_url": DTU_URL, "source_bytes": size,
        "variable": "mean_sea_surf_sol2", "attributes": {k: str(v) for k, v in attrs.items()},
        "bounds_requested": bounds, "shape": list(values.shape),
        "path": str(target.resolve()), "sha256": pipeline.digest(target),
        "vertical_transformation_applied": False,
    })
    return target


def main() -> None:
    """CLI entry point."""
    from tools.coastal import national_run

    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--spec", type=Path, required=True)
    parser.add_argument("--dry-run", action="store_true", help="List what would be fetched; download nothing")
    args = parser.parse_args()
    spec = national_run.read_spec(args.spec)
    sources, halo = spec["sources_dir"], spec["halo_deg"]
    region = national_run.region_bounds(spec)
    todo = [t for t in spec["tiles"] if not (sources / "deltadtm" / t / "retrieval.json").is_file()]
    print(f"{len(spec['tiles'])} tiles ({len(todo)} to fetch), region {region} -> {sources}")
    if args.dry_run:
        return
    for tile in spec["tiles"]:
        print("tile", tile, fetch_tile(sources, tile, spec.get("reuse_tiles", {})), flush=True)
        print("  gedtm mask", fetch_gedtm_mask(sources, tile, halo), flush=True)
    ref_dir = national_run.reference_dir(spec)
    print("geoid", fetch_geoid(ref_dir, region), flush=True)
    print("dtu21", fetch_dtu21(ref_dir, region), flush=True)


if __name__ == "__main__":
    main()
