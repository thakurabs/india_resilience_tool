"""Stage real Paradip source assets and audit readiness for an extent comparison.

This does not equate EGM2008, local mean sea level and MHHW. The downloaded
surface model is retained as a source asset, not passed off as model-ready
terrain/bathymetry. An unresolved pilot never launches SFINCS.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import geopandas as gpd
import numpy as np
from pyproj import Transformer
import rasterio
from rasterio.warp import transform_bounds
from rasterio.windows import Window, from_bounds
from shapely.geometry import box
import yaml

from tools.coastal.pipeline import (
    _check_raster_units,
    digest,
    load_config,
    save_json,
    validate,
)

CENTRE = (86.65, 20.27)
CRS = "EPSG:32645"
TERRAIN_URL = (
    "https://copernicus-dem-30m.s3.amazonaws.com/"
    "Copernicus_DSM_COG_10_N20_00_E086_00_DEM/"
    "Copernicus_DSM_COG_10_N20_00_E086_00_DEM.tif"
)
TERRAIN_DOCUMENTATION = "https://dataspace.copernicus.eu/explore-data/data-collections/copernicus-contributing-missions/collections-description/COP-DEM"
TERRAIN_SHA256 = "0c4b6911c594af84a822f8f525197dfcc3f3f868212bce31ec06aaf32aefa765"
CC_DOCUMENTATION = "https://docs.google.com/document/d/1lD0PFsw4b7uLKrPoH6W3SYdeEdr6tmnx5xqibypfpbY/edit"


def reference_url() -> str:
    """Return the previously browser-verified public Paradip map settings."""
    return "https://coastal.climatecentral.org/coastal-risk-finder?" + urlencode(
        {
            "contiguous": "true",
            "elevation_model": "best_available",
            "forecast_year": 2050,
            "mapType": "crf_year",
            "pathway": "ssp5rcp85",
            "percentile": "p50",
            "return_level": "return_level_100",
            "rl_model": "coast_rp",
            "slr_model": "ipcc_2021_med",
            "theme": "sea_level_rise",
            "x": CENTRE[0],
            "y": CENTRE[1],
            "z": 12,
        }
    )


def study_geometry() -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Create a 15 km reporting square and a provisional 25 km model envelope."""
    x, y = Transformer.from_crs(4326, CRS, always_xy=True).transform(*CENTRE)

    def frame(half_width: float, purpose: str) -> gpd.GeoDataFrame:
        return gpd.GeoDataFrame(
            {"purpose": [purpose]},
            geometry=[
                box(x - half_width, y - half_width, x + half_width, y + half_width)
            ],
            crs=CRS,
        )

    return (
        frame(7500, "reporting_only"),
        frame(12500, "provisional_envelope_requires_physical_boundary_review"),
    )


def _admins(data_dir: Path, reporting: gpd.GeoDataFrame) -> dict[str, gpd.GeoDataFrame]:
    bbox = tuple(reporting.to_crs(4326).total_bounds)
    result = {}
    for name, filename, fields in (
        (
            "districts",
            "districts_4326.geojson",
            ["state_name", "district_name", "district_lgd_code"],
        ),
        (
            "blocks",
            "blocks_4326.geojson",
            [
                "state_name",
                "district_name",
                "block_name",
                "block_lgd_code",
                "dist_lgd_code",
            ],
        ),
    ):
        g = gpd.read_file(data_dir / filename, bbox=bbox, columns=fields)
        if g.empty or g.crs is None or not set(fields).issubset(g.columns):
            raise ValueError(
                f"{name}: missing georeferenced administrative records/fields"
            )
        g = g.to_crs(reporting.crs)
        g = g[g.geometry.intersection(reporting.geometry.iloc[0]).area > 0].copy()
        if g.empty or g[fields].isna().any().any() or not g.is_valid.all():
            raise ValueError(
                f"{name}: invalid or missing reporting-area boundaries/IDs"
            )
        key = "block_lgd_code" if name == "blocks" else "district_lgd_code"
        g["admin_id"] = g[key].astype(str)
        if g.admin_id.duplicated().any():
            raise ValueError(f"{name}: duplicate IDs")
        if name == "blocks":
            g["district_id"] = g.dist_lgd_code.astype(str)
        result[name] = g.to_crs(4326)
    if not set(result["blocks"].district_id).issubset(
        set(result["districts"].admin_id)
    ):
        raise ValueError("Selected block has no selected parent district")
    return result


def initialize(directory: Path, terrain: Path, data_dir: Path, template: Path) -> Path:
    """Crop a real source DSM, subset full admin polygons and preserve a gated config."""
    directory, terrain, data_dir = (
        directory.resolve(),
        terrain.resolve(),
        data_dir.resolve(),
    )
    if directory.exists():
        raise FileExistsError(f"Choose a new study directory: {directory}")
    if digest(terrain) != TERRAIN_SHA256:
        raise ValueError(
            "Source DSM SHA-256 differs from the pinned Copernicus N20 E086 tile"
        )
    reporting, envelope = study_geometry()
    admins = _admins(data_dir, reporting)
    c = yaml.safe_load(template.read_text(encoding="utf-8"))
    if c.get("synthetic") is not False or c.get("scenario") != {
        "ssp": "ssp585",
        "year": 2050,
        "return_period_years": 100,
        "slr_quantile": 0.5,
    }:
        raise ValueError(
            "Study template must match the real-data SSP5-8.5/2050/median/RP100 comparator"
        )
    # Validate source before creating an output directory. No filling or datum conversion.
    with rasterio.open(terrain) as src:
        if src.crs is None or src.count != 1:
            raise ValueError("Source DSM must be georeferenced and single-band")
        _check_raster_units(src, "source DSM", "m")
        bounds = transform_bounds(
            envelope.crs, src.crs, *envelope.total_bounds, densify_pts=21
        )
        if (
            bounds[0] < src.bounds.left
            or bounds[1] < src.bounds.bottom
            or bounds[2] > src.bounds.right
            or bounds[3] > src.bounds.top
        ):
            raise ValueError("Source DSM does not fully cover the provisional envelope")
        window = from_bounds(*bounds, transform=src.transform)
        left, top = int(np.floor(window.col_off)), int(np.floor(window.row_off))
        window = Window(
            left,
            top,
            int(np.ceil(window.col_off + window.width)) - left,
            int(np.ceil(window.row_off + window.height)) - top,
        )
        values = src.read(1, window=window, masked=True).astype("float32")
        area_or_point = src.tags().get("AREA_OR_POINT", "Area")
        if values.count() == 0 or not np.isfinite(values.compressed()).all():
            raise ValueError(
                "Source DSM crop has no valid data or contains non-finite values"
            )
        profile = {
            "driver": "GTiff",
            "width": values.shape[1],
            "height": values.shape[0],
            "count": 1,
            "dtype": "float32",
            "crs": src.crs,
            "transform": src.window_transform(window),
            "nodata": -9999,
            "compress": "deflate",
            "tiled": True,
        }
    directory.mkdir(parents=True)
    inputs = directory / "inputs"
    inputs.mkdir()
    crop = inputs / "copdem_source_dsm_egm2008_m.tif"
    with rasterio.open(crop, "w", **profile) as dst:
        dst.write(values.filled(-9999), 1)
        dst.set_band_unit(1, "m")
        dst.update_tags(AREA_OR_POINT=area_or_point)
        dst.update_tags(
            vertical_datum="EGM2008",
            data_role="SOURCE_DSM_NOT_MODEL_READY",
            origin=TERRAIN_URL,
            bathymetry_included="false",
        )
    reporting.to_crs(4326).to_file(inputs / "reporting_roi.geojson", driver="GeoJSON")
    envelope.to_crs(4326).to_file(
        inputs / "candidate_envelope.geojson", driver="GeoJSON"
    )
    for name, g in admins.items():
        g.to_file(inputs / f"{name}.geojson", driver="GeoJSON")
    # Keep incomplete physical inputs and datum assertions unresolved.
    for name, item in c["inputs"].items():
        extension = (
            ".tif"
            if name in ("terrain", "roughness", "marine")
            else ".csv"
            if name in ("hydrograph", "slr")
            else ".geojson"
        )
        item["path"] = f"inputs/{name}{extension}"
    c["inputs"]["terrain"]["source"] = (
        "PENDING reviewed bare-earth terrain plus bathymetry; source DSM crop is a separate asset"
    )
    for name in ("blocks", "districts"):
        c["inputs"][name]["source"] = (
            f"IRT canonical {name}_4326.geojson; full polygons intersecting the reporting ROI; LGD identifiers preserved"
        )
    c["work_dir"] = "run"
    c["connectivity_rationale"] = (
        "PENDING: review coast/estuary connectivity and offshore limits within or beyond candidate_envelope.geojson; reporting_roi.geojson is not a model boundary"
    )
    save_json(directory / "config.json", c)
    manifest = {
        "change_id": "CHG-0792",
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "status": "INPUT_PREPARATION_ONLY",
        "real_simulation_run": False,
        "centre_lonlat": list(CENTRE),
        "projected_crs": CRS,
        "reporting_area_m2": float(reporting.geometry.area.iloc[0]),
        "candidate_envelope_area_m2": float(envelope.geometry.area.iloc[0]),
        "candidate_cell_size_m": 100,
        "candidate_grid_shape": [250, 250],
        "physical_domain_reviewed": False,
        "reference": {
            "map_url": reference_url(),
            "documentation_url": CC_DOCUMENTATION,
            "scenario": "ssp585",
            "representative_year": 2050,
            "quantile": 0.5,
            "return_period_years": 100,
            "water_reference": "local MHHW",
            "terrain": "CoastalDEM v3.0 per current documentation",
            "comparison_kind": "qualitative_extent_only; no public numeric Indian risk cards",
            "capture_metadata": "reference/capture.json",
        },
        "source_dsm": {
            "path": str(terrain),
            "sha256": digest(terrain),
            "url": TERRAIN_URL,
            "documentation_url": TERRAIN_DOCUMENTATION,
            "units": "m",
            "vertical_datum": "EGM2008",
            "crop": "inputs/" + crop.name,
            "crop_sha256": digest(crop),
            "quality_flags": [
                "DSM_INCLUDES_BUILDINGS_AND_VEGETATION",
                "NO_BATHYMETRY",
                "OCEAN_ZERO_IS_NOT_GROUND_OR_BATHYMETRY",
                "NOT_CLIMATE_CENTRAL_COASTALDEM",
            ],
        },
        "administrative_sources": {
            name: {
                "path": str(data_dir / f"{name}_4326.geojson"),
                "sha256": digest(data_dir / f"{name}_4326.geojson"),
            }
            for name in ("blocks", "districts")
        },
        "selected_admins": {
            name: g.drop(columns="geometry").to_dict(orient="records")
            for name, g in admins.items()
        },
        "source_assets": {
            str(p.relative_to(directory)): digest(p)
            for p in inputs.iterdir()
            if p.is_file()
        },
        "remaining_scientific_inputs": [
            "Reviewed bare-earth topography merged with nearshore/estuary bathymetry",
            "Documented terrain/local-MSL/MHHW transformations and temporal-reference audit",
            "RP100 coastal return level plus a full sourced event hydrograph",
            "Exact regional AR6 target and event-baseline projections",
            "Reviewed marine mask, Manning roughness and physical/open-ocean boundaries",
        ],
    }
    save_json(directory / "study.json", manifest)
    preflight(directory)
    return directory


def preflight(directory: Path) -> dict[str, Any]:
    """Write an auditable readiness result; missing science inputs block execution."""
    directory = directory.resolve()
    study = json.loads((directory / "study.json").read_text())
    problems = []
    for relative, expected in study["source_assets"].items():
        p = directory / relative
        if not p.is_file() or digest(p) != expected:
            problems.append(f"Changed/missing staged source asset: {relative}")
    c = load_config(directory / "config.json")
    ref = study["reference"]
    expected_scenario = {
        "ssp": ref["scenario"],
        "year": ref["representative_year"],
        "slr_quantile": ref["quantile"],
        "return_period_years": ref["return_period_years"],
    }
    if c.get("scenario") != expected_scenario:
        problems.append(
            "Model scenario differs from the frozen Climate Central reference"
        )
    for name, item in c["inputs"].items():
        if not Path(item["path"]).is_file():
            problems.append(f"Missing model input: {name}")
    try:
        validate(c)
    except (ValueError, KeyError, OSError, TypeError) as exc:
        problems.append(f"Core input validation: {exc}")
    # A source DSM and a candidate envelope do not resolve any of these audit steps.
    audit_path = directory / "scientific-audit.json"
    if not audit_path.is_file():
        problems.append(
            "Missing scientific-audit.json: physical boundaries, bathymetry, vertical/temporal references, forcing and terrain differences need review"
        )
    else:
        audit = json.loads(audit_path.read_text())
        if not isinstance(audit, dict):
            problems.append("Scientific audit must be a mapping")
            audit = {}
        for key in (
            "physical_domain",
            "terrain_bathymetry",
            "vertical_temporal_references",
            "hydrograph",
            "reference_comparability",
        ):
            item = audit.get(key, {})
            if (
                not isinstance(item, dict)
                or item.get("resolved") is not True
                or not isinstance(item.get("evidence"), str)
                or not item["evidence"].strip()
            ):
                problems.append(f"Unresolved scientific audit: {key}")
    capture = directory / study["reference"]["capture_metadata"]
    comparison_ready = False
    if capture.is_file():
        ref = json.loads(capture.read_text())
        image_path = directory / "reference/climate_central.png"
        comparison_ready = (
            ref.get("scenario_verified") is True
            and ref.get("map_render_verified") is True
            and isinstance(ref.get("loaded_map_images"), int)
            and ref["loaded_map_images"] > 0
            and image_path.is_file()
            and ref.get("image_sha256") == digest(image_path)
            and ref.get("reference_url") == study["reference"]["map_url"]
        )
    result = {
        "checked_utc": datetime.now(timezone.utc).isoformat(),
        "simulation_ready": not problems,
        "reference_image_ready": comparison_ready,
        "numeric_reference_raster_available": False,
        "status": "BLOCKED_INPUTS" if problems else "INPUTS_READY_FOR_CORE_PIPELINE",
        "blockers": problems,
        "real_simulation_run": (directory / "run/executed.json").exists(),
    }
    save_json(directory / "preflight.json", result)
    return result


def main() -> None:
    """Initialize a real-data study or audit its current readiness without simulation."""
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage", choices=["init", "preflight"])
    p.add_argument("--directory", required=True, type=Path)
    p.add_argument(
        "--terrain", type=Path, help="Downloaded native Copernicus N20 E086 source tile"
    )
    p.add_argument("--data-dir", type=Path, default=os.getenv("IRT_DATA_DIR"))
    p.add_argument(
        "--template",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "examples/coastal/paradip.yml",
    )
    args = p.parse_args()
    if args.stage == "init":
        if args.terrain is None or args.data_dir is None:
            p.error("init requires --terrain and --data-dir (or IRT_DATA_DIR)")
        print(initialize(args.directory, args.terrain, args.data_dir, args.template))
    else:
        result = preflight(args.directory)
        print(json.dumps(result, indent=2))
        raise SystemExit(0 if result["simulation_ready"] else 2)


if __name__ == "__main__":
    main()
