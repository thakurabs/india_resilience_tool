"""Compare nested coastal domains while freezing the original inner inputs.

Only genuine expanded native data populate the new outer region. Prescribed
water levels are copied exactly and moved to the new supported ocean perimeter.
Area/depth comparisons retain one common reporting square and separate support.
"""

from __future__ import annotations

import argparse
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from shapely.geometry import Point, box
import yaml

from tools.coastal import pipeline, real_pilot, reference_cases, controlled_cases
from tools.coastal.grid_diagnostics import _verified_case


def aligned_window(inner: dict, outer: dict) -> tuple[slice, slice]:
    """Locate an identical-resolution inner lattice; reject resampling or shifts."""
    it, ot = inner["transform"], outer["transform"]
    if ot.a <= 0 or ot.e >= 0:
        raise ValueError("Domains require a nonzero north-up aligned lattice")
    col, row = (it.c - ot.c) / ot.a, (it.f - ot.f) / ot.e
    if (
        inner["crs"] != outer["crs"]
        or it.b
        or it.d
        or ot.b
        or ot.d
        or it.a <= 0
        or it.e >= 0
        or it.a != ot.a
        or it.e != ot.e
        or not np.allclose([col, row], np.rint([col, row]), rtol=0, atol=1e-7)
        or min(col, row) < 0
        or col + inner["width"] > outer["width"]
        or row + inner["height"] > outer["height"]
    ):
        raise ValueError(
            "Domains must share a north-up aligned lattice with the inner grid contained"
        )
    r, c = int(round(row)), int(round(col))
    return slice(r, r + inner["height"]), slice(c, c + inner["width"])


def freeze_core(
    outer: np.ndarray, core: np.ndarray, core_profile: dict, outer_profile: dict
) -> np.ndarray:
    """Embed original values including NaNs without changing any outer cell."""
    if outer.shape != (
        outer_profile["height"],
        outer_profile["width"],
    ) or core.shape != (core_profile["height"], core_profile["width"]):
        raise ValueError("Raster shape differs from domain profile")
    result = outer.copy()
    result[aligned_window(core_profile, outer_profile)] = core
    return result


def compare_domains(
    before: np.ndarray,
    after: np.ndarray,
    weights: np.ndarray,
    threshold: float,
    area_limit_pct: float,
    depth_limit_m: float,
) -> dict:
    """Assess common valid-land area and weighted wet-union pixel-depth changes."""
    if (
        not np.isfinite([area_limit_pct, depth_limit_m]).all()
        or min(area_limit_pct, depth_limit_m) <= 0
    ):
        raise ValueError("Positive finite numerical screen limits required")
    result = reference_cases.compare_depths(before, after, weights, threshold)
    denominator = result["common_before_wet_m2"]
    change = result["common_after_wet_m2"] - denominator
    result["common_wet_area_change_pct"] = (
        100 * change / denominator if denominator else None
    )
    wet = (
        np.isfinite(before)
        & np.isfinite(after)
        & (weights > 0)
        & ((before >= threshold) | (after >= threshold))
    )
    if wet.any():
        error = np.abs(after[wet] - before[wet])
        order = np.argsort(error)
        cumulative = np.cumsum(weights[wet][order]) / weights[wet].sum()
        index = min(np.searchsorted(cumulative, 0.9), len(order) - 1)
        result["wet_union_p90_absolute_depth_change_m"] = float(error[order[index]])
    else:
        result["wet_union_p90_absolute_depth_change_m"] = None
    pct, depth = (
        result["common_wet_area_change_pct"],
        result["wet_union_p90_absolute_depth_change_m"],
    )
    result["numerical_screen_met"] = (
        pct is not None
        and depth is not None
        and abs(pct) <= area_limit_pct
        and depth <= depth_limit_m
    )
    return result


def read_spec(path: Path) -> dict:
    """Read fixed 24/32/40 km domain tests and explicit completed source cases."""
    path = path.resolve()
    spec = yaml.safe_load(path.read_text())
    for key in ("parent_spec", "native_sources", "terrain_spec", "work_dir"):
        spec[key] = str((path.parent / spec[key]).resolve())
    for item in spec["conditions"].values():
        item["config"] = str((path.parent / item["config"]).resolve())
    if spec["widths_m"] != [32000, 40000] or set(spec["conditions"]) != {
        "high_level",
        "delta_rp100",
    }:
        raise ValueError(
            "This bounded diagnostic requires 32/40 km high-level and DeltaDTM conditions"
        )
    for key in ("area_limit_pct", "depth_limit_m"):
        if not np.isfinite(spec[key]) or spec[key] <= 0:
            raise ValueError("Positive finite domain screens required")
    spec["_spec_path"] = str(path)
    spec["parent"] = real_pilot.read_spec(Path(spec["parent_spec"]))
    return spec


def _native_spec(spec: dict) -> tuple[dict, dict]:
    native = json.loads(Path(spec["native_sources"]).read_text())
    parent = deepcopy(spec["parent"])
    real_pilot.check_sources(parent)
    for key, item in native["records"].items():
        if pipeline.digest(Path(item["path"])) != item["sha256"]:
            raise ValueError("Expanded native source hash changed")
        parent["sources"][key] = {"path": item["path"], "sha256": item["sha256"]}
    parent["domain_width_m"] = max(spec["widths_m"])
    terrain = controlled_cases.read_spec(Path(spec["terrain_spec"]))["cases"][0][
        "sources"
    ]
    for item in terrain.values():
        if pipeline.digest(Path(item["path"])) != item["sha256"]:
            raise ValueError("DeltaDTM native source hash changed")
    return parent, terrain


def build(spec: dict) -> Path:
    """Prepare nested spatial extensions with exact core/hydrograph controls."""
    root = Path(spec["work_dir"])
    if root.exists():
        raise FileExistsError(root)
    native, delta = _native_spec(spec)
    full_profile, grids, _ = real_pilot.spatial_inputs(native, 200)
    parent_cases = {
        name: _verified_case(Path(item["config"]))
        for name, item in spec["conditions"].items()
    }
    for c, v in parent_cases.values():
        if (
            c.get("sea_level_mode") != "no_added_slr"
            or v["profile"]["width"] != 120
            or v["profile"]["height"] != 120
            or v["transform"].a != 200
        ):
            raise ValueError("Require completed 24 km / 200 m no-added-SLR parents")
    reference_profile = next(iter(parent_cases.values()))[1]["profile"]
    for _, v in parent_cases.values():
        aligned_window(reference_profile, v["profile"])
    bed = np.where(
        grids["marine"],
        np.where(grids["support"], grids["gebco"], -native["channel_depth_m"])
        + grids["nominal_msl"],
        grids["land_terrain"],
    )
    bed[grids["disconnected"]] = np.nan
    marine = np.where(grids["disconnected"], np.nan, grids["marine"].astype(float))
    delta_bed, delta_details = controlled_cases.terrain_surface(
        delta, full_profile, bed, np.isfinite(bed) & (marine == 0)
    )
    root.mkdir(parents=True)
    configs, checks, details, identities = [], {}, {}, {}
    for condition, (parent_config, values) in parent_cases.items():
        original = values["profile"]
        surfaces = {
            "terrain": freeze_core(
                delta_bed if condition == "delta_rp100" else bed,
                values["arrays"]["terrain"],
                original,
                full_profile,
            ),
            "roughness": freeze_core(
                grids["roughness"],
                values["arrays"]["roughness"],
                original,
                full_profile,
            ),
            "marine": freeze_core(
                marine, values["arrays"]["marine"], original, full_profile
            ),
        }
        raw = pd.read_csv(parent_config["inputs"]["hydrograph"]["path"])
        signal = raw.drop(columns="time").to_numpy(float)
        if not np.isfinite(signal).all() or not np.array_equal(
            signal, np.tile(signal[:, :1], (1, signal.shape[1]))
        ):
            raise ValueError("Expanded domain needs a uniform complete parent waveform")
        for width in spec["widths_m"]:
            n = width // 200
            pad = (200 - n) // 2
            window = (slice(pad, pad + n), slice(pad, pad + n))
            profile = {
                "width": n,
                "height": n,
                "crs": full_profile["crs"],
                "transform": full_profile["transform"]
                * rasterio.Affine.translation(pad, pad),
            }
            directory = root / f"{condition}_{width // 1000}km"
            inputs = directory / "inputs"
            inputs.mkdir(parents=True)
            config = deepcopy(parent_config)
            for key in ("_config_path", "_config_sha256"):
                config.pop(key, None)
            config["work_dir"] = "run"
            config["quality_flags"] = sorted(
                set(
                    [
                        f
                        for f in config.get("quality_flags", [])
                        if f != "CONTROLLED_SINGLE_INGREDIENT_EXPERIMENT"
                    ]
                    + ["DOMAIN_EXPANSION_SENSITIVITY", "FROZEN_INNER_24KM_INPUTS"]
                )
            )
            for key, unit in (
                ("terrain", "m"),
                ("roughness", "s m-1/3"),
                ("marine", "1"),
            ):
                target = inputs / f"{key}.tif"
                real_pilot._raster(target, surfaces[key][window], profile, unit)
                config["inputs"][key]["path"] = str(target)
                config["inputs"][key]["source"] += (
                    "; CHG-0807: original inner 24 km frozen exactly; genuine outer native source coverage added."
                )
            bounds = rasterio.transform.array_bounds(n, n, profile["transform"])
            domain = inputs / "domain.geojson"
            gpd.GeoDataFrame(
                {"purpose": ["expanded physical envelope"]},
                geometry=[box(*bounds)],
                crs=profile["crs"],
            ).to_file(domain, driver="GeoJSON")
            config["inputs"]["domain"]["path"] = str(domain)
            config["inputs"]["domain"]["source"] = (
                "CHG-0807 nested physical envelope; common original reporting square retained."
            )
            edge = np.zeros((n, n), bool)
            edge[[0, -1], :] = True
            edge[:, [0, -1]] = True
            seeds = edge & (surfaces["marine"][window] == 1) & grids["support"][window]
            rows, cols = np.where(seeds)
            ids = [f"ocean_{i:04d}" for i in range(len(rows))]
            if not ids:
                raise ValueError("No supported ocean boundary cells")
            boundary = inputs / "boundary.geojson"
            gpd.GeoDataFrame(
                {"boundary_id": ids},
                geometry=[
                    Point(*(profile["transform"] * (col + 0.5, row + 0.5)))
                    for row, col in zip(rows, cols)
                ],
                crs=profile["crs"],
            ).to_file(boundary, driver="GeoJSON")
            config["inputs"]["boundary"]["path"] = str(boundary)
            config["inputs"]["boundary"]["source"] = (
                "Supported marine cells on expanded perimeter; same uniform prescribed waveform."
            )
            hydro = pd.DataFrame(np.tile(signal[:, :1], (1, len(ids))), columns=ids)
            hydro.insert(0, "time", raw.time)
            target = inputs / "hydrograph.csv"
            hydro.to_csv(target, index=False, float_format="%.17g")
            config["inputs"]["hydrograph"]["path"] = str(target)
            config["connectivity_rationale"] = (
                f"CHG-0807: {width} m envelope at original 200 m spacing. Inner inputs frozen; outer ocean boundary relocated; land edges remain closed, no invented river inflow/outflow."
            )
            path = directory / "config.json"
            pipeline.save_json(path, config)
            c = pipeline.load_config(path)
            actual = pipeline.validate(c)
            scope = aligned_window(original, actual["profile"])
            name = directory.name
            for key in ("terrain", "roughness", "marine"):
                checks[name + "_core_" + key + "_unchanged"] = np.array_equal(
                    actual["arrays"][key][scope], values["arrays"][key], equal_nan=True
                )
            checks[name + "_effective_waveform_unchanged"] = bool(
                np.allclose(
                    actual["hydrograph"].to_numpy(),
                    np.tile(values["hydrograph"].to_numpy()[:, :1], (1, len(ids))),
                    rtol=0,
                    atol=1e-12,
                )
            )
            checks[name + "_slr_unchanged_zero"] = (
                actual["slr_increment_m"] == values["slr_increment_m"] == 0
            )
            checks[name + "_admin_selection_unchanged"] = all(
                pipeline.digest(Path(c["inputs"][key]["path"]))
                == pipeline.digest(Path(parent_config["inputs"][key]["path"]))
                for key in ("blocks", "districts")
            )
            checks[name + "_boundary_only_on_expanded_perimeter"] = bool(
                (actual["seeds"] & ~edge).sum() == 0
            )
            details[name] = {
                "condition": condition,
                "width_m": width,
                "core_active_cells_before": int(values["active"].sum()),
                "core_active_cells_after": int(actual["active"][scope].sum()),
                "core_initial_water_levels_changed_cells": int(
                    np.count_nonzero(
                        ~np.isclose(
                            pipeline.coast_connected_initial_level(
                                actual["arrays"]["terrain"],
                                actual["active"],
                                actual["seeds"],
                                c["initial_water_level_m"],
                            )[scope],
                            pipeline.coast_connected_initial_level(
                                values["arrays"]["terrain"],
                                values["active"],
                                values["seeds"],
                                parent_config["initial_water_level_m"],
                            ),
                            rtol=0,
                            atol=1e-9,
                        )
                    )
                ),
                "boundary_cells": int(seeds.sum()),
                "full_active_cells": int(actual["active"].sum()),
            }
            identities[str(path)] = pipeline._identity(c)
            configs.append(str(path))
    if not all(checks.values()):
        raise ValueError(f"Expanded domain invariants failed: {checks}")
    pipeline.save_json(
        root / "experiment.json",
        {
            "change_id": "CHG-0807",
            "specification": spec,
            "spec_sha256": pipeline.digest(Path(spec["_spec_path"])),
            "native_manifest_sha256": pipeline.digest(Path(spec["native_sources"])),
            "configs": configs,
            "source_identities": {
                name: pipeline._identity(c) for name, (c, _) in parent_cases.items()
            },
            "case_identities": identities,
            "control_checks": checks,
            "details": details,
            "outer_delta_terrain": delta_details,
            "scientifically_validated": False,
        },
    )
    return root


def _manifest(spec: dict) -> dict:
    manifest = json.loads((Path(spec["work_dir"]) / "experiment.json").read_text())
    if manifest["specification"] != json.loads(json.dumps(spec)) or manifest[
        "spec_sha256"
    ] != pipeline.digest(Path(spec["_spec_path"])):
        raise ValueError("Domain specification changed")
    if manifest["native_manifest_sha256"] != pipeline.digest(
        Path(spec["native_sources"])
    ):
        raise ValueError("Native source manifest changed")
    _native_spec(spec)
    for name, item in spec["conditions"].items():
        c, _ = _verified_case(Path(item["config"]))
        if pipeline._identity(c) != manifest["source_identities"][name]:
            raise ValueError("Domain parent changed")
    for path, expected in manifest["case_identities"].items():
        if pipeline._identity(pipeline.load_config(Path(path))) != expected:
            raise ValueError("Expanded model inputs changed")
    if not all(manifest["control_checks"].values()):
        raise ValueError("Domain control checks failed")
    return manifest


def raw_depth_diagnostic(config: dict) -> dict:
    """Describe rejected native depths without clipping or exporting them."""
    import xarray as xr

    v = pipeline.validate(config)
    with xr.open_dataset(
        Path(config["work_dir"]) / "model/sfincs_map.nc", mask_and_scale=False
    ) as d:
        h = np.flip(d.h.transpose("time", "n", "m").values, axis=1)
        land = v["active"] & (v["arrays"]["marine"] == 0)
        values = h[:, land]
        finite = np.isfinite(values)
        return {
            "finite_samples": int(finite.sum()),
            "nonfinite_samples": int((~finite).sum()),
            "minimum_depth_m": float(values[finite].min()) if finite.any() else None,
            "samples_below_minus_1mm": int((values < -0.001).sum()),
            "land_cells_below_minus_1mm": int((values < -0.001).any(axis=0).sum()),
            "negative_depth_tolerance_m": config.get("solver_depth_tolerance_m", 0),
            "native_output_modified": False,
        }


def execute(spec: dict) -> None:
    """Complete independent cases, preserving rejected outputs and their diagnostics."""
    manifest = _manifest(spec)
    solver = Path(spec["parent"]["solver_root"])
    os.environ.update(
        IRT_SFINCS_LOADER=str(solver / "usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2"),
        IRT_SFINCS_LIBRARY_PATH=f"{solver}/usr/lib/x86_64-linux-gnu:{solver}/usr/local/lib",
    )
    statuses = {}
    for path in manifest["configs"]:
        name = Path(path).parent.name
        config = pipeline.load_config(Path(path))
        work = Path(config["work_dir"])
        print(f"Processing {name}", flush=True)
        try:
            if not (work / "prepared.json").exists():
                pipeline.prepare(config)
            else:
                pipeline._prepared(config)
            if not (work / "executed.json").exists():
                pipeline.run(config, solver / "usr/local/bin/sfincs")
            if not (work / "outputs").exists():
                pipeline.postprocess(config)
            _verified_case(Path(path))
            statuses[name] = {"status": "OUTPUTS_VERIFIED", "solver_completed": True}
            print(f"Verified {name}", flush=True)
        except (ValueError, RuntimeError, OSError) as error:
            record = {
                "status": "OUTPUTS_REJECTED",
                "error_type": type(error).__name__,
                "error": str(error),
                "solver_completed": (work / "executed.json").is_file(),
            }
            if record["solver_completed"]:
                execution = json.loads((work / "executed.json").read_text())
                pipeline._verify_artifacts(work / "model", execution["outputs"])
                record["raw_output_hashes"] = execution["outputs"]
                record["depth_diagnostic"] = raw_depth_diagnostic(config)
            statuses[name] = record
            print(f"Rejected {name}: {error}", flush=True)
        pipeline.save_json(
            Path(spec["work_dir"]) / "run_status.json",
            {
                "experiment_sha256": pipeline.digest(
                    Path(spec["work_dir"]) / "experiment.json"
                ),
                "cases": statuses,
                "all_planned_outputs_accepted": len(statuses)
                == len(manifest["configs"])
                and all(
                    item["status"] == "OUTPUTS_VERIFIED" for item in statuses.values()
                ),
            },
        )
    if any(item["status"] == "OUTPUTS_REJECTED" for item in statuses.values()):
        raise RuntimeError(
            "One or more domain cases rejected; see run_status.json. Native output/tolerances were not changed."
        )


def report(spec: dict) -> Path:
    """Verify outputs and compare all domains on the original reporting support."""
    manifest = _manifest(spec)
    status_path = Path(spec["work_dir"]) / "run_status.json"
    status = (
        json.loads(status_path.read_text()) if status_path.exists() else {"cases": {}}
    )
    if status_path.exists() and status["experiment_sha256"] != pipeline.digest(
        Path(spec["work_dir"]) / "experiment.json"
    ):
        raise ValueError("Run status belongs to a different domain experiment")
    failures = {
        name: item
        for name, item in status["cases"].items()
        if item["status"] == "OUTPUTS_REJECTED"
    }
    paths = {
        f"{name}_24km": item["config"] for name, item in spec["conditions"].items()
    }
    paths.update({Path(path).parent.name: path for path in manifest["configs"]})
    depths, summaries, checks, hashes = {}, [], {}, {}
    originals = {
        name: _verified_case(Path(item["config"]))[1]["profile"]
        for name, item in spec["conditions"].items()
    }
    for profile in originals.values():
        aligned_window(next(iter(originals.values())), profile)
    weights = None
    threshold = None
    for name, path in paths.items():
        condition = "delta_rp100" if name.startswith("delta_rp100") else "high_level"
        if name in failures:
            config = pipeline.load_config(Path(path))
            work, _ = pipeline._prepared(config)
            if failures[name]["solver_completed"]:
                pipeline._verify_artifacts(
                    work / "model", failures[name]["raw_output_hashes"]
                )
            summaries.append(
                {
                    "case": name,
                    "condition": condition,
                    "domain_width_m": int(name.split("_")[-1].removesuffix("km"))
                    * 1000,
                    "output_status": "REJECTED",
                    "roi_valid_land_m2": None,
                    "roi_inundated_m2": None,
                    "wet_land_domain_edge_cells": None,
                }
            )
            continue
        c, v = _verified_case(Path(path))
        if threshold is None:
            threshold = c["depth_threshold_m"]
            weights = real_pilot.roi_weights(
                originals[condition],
                spec["parent"]["centre_lonlat"],
                spec["parent"]["reporting_width_m"],
            )
        if c["depth_threshold_m"] != threshold:
            raise ValueError("Domain comparisons require one threshold")
        output = Path(c["work_dir"]) / "outputs"
        with rasterio.open(output / "max_depth_m.tif") as d:
            a = d.read(1, masked=True).filled(np.nan)
            scope = aligned_window(originals[condition], d.profile)
            checks[name + "_metre_cog"] = (
                d.units == ("m",)
                and d.tags(ns="IMAGE_STRUCTURE").get("LAYOUT") == "COG"
            )
            checks[name + "_uncertainty_flags"] = (
                "UNRESOLVED_VERTICAL_REFERENCE" in d.tags()["quality_flags"]
                and "GRID_NOT_CONVERGED" in d.tags()["quality_flags"]
            )
        checks[name + "_land_depth_and_marine_exclusion"] = bool(
            (a[np.isfinite(a)] >= 0).all()
            and (~np.isfinite(a[v["arrays"]["marine"] == 1])).all()
        )
        with rasterio.open(output / "inundation_extent.tif") as d:
            extent = d.read(1)
            checks[name + "_extent_matches_depth"] = bool(
                (extent[~np.isfinite(a)] == 255).all()
                and np.array_equal(
                    extent[np.isfinite(a)],
                    (a[np.isfinite(a)] >= threshold).astype("uint8"),
                )
            )
        with rasterio.open(output / "depth_validity.tif") as d:
            validity = d.read(1)
            checks[name + "_valid_support"] = np.array_equal(
                np.isfinite(a),
                v["active"] & (v["arrays"]["marine"] == 0) & (validity != 2),
            )
        for key, level in (("blocks", "block"), ("districts", "district")):
            table = pd.read_csv(
                output / f"{key}.csv", dtype={"admin_id": str}
            ).set_index("admin_id")
            expected = pipeline.administrative_statistics(
                a, v["arrays"]["marine"], v["transform"], v["admins"][key], c, level
            ).set_index("admin_id")
            columns = [
                "valid_land_area_m2",
                "inundated_area_m2",
                "inundated_land_pct",
                "mean_depth_m",
                "p90_depth_m",
            ]
            checks[name + "_" + key + "_direct_statistics"] = bool(
                table.index.equals(expected.index)
                and np.allclose(
                    table[columns],
                    expected[columns],
                    equal_nan=True,
                    rtol=1e-8,
                    atol=1e-5,
                )
            )
        core = a[scope]
        depths[name] = core
        edge = np.zeros(a.shape, bool)
        edge[[0, -1], :] = True
        edge[:, [0, -1]] = True
        summaries.append(
            {
                "case": name,
                "output_status": "VERIFIED",
                "condition": condition,
                "domain_width_m": v["profile"]["width"] * 200,
                "effective_peak_m": float(v["hydrograph"].to_numpy().max()),
                "roi_valid_land_m2": float(weights[np.isfinite(core)].sum()),
                "roi_inundated_m2": float(weights[core >= threshold].sum()),
                "wet_land_domain_edge_cells": int(
                    (edge & np.isfinite(a) & (a >= threshold)).sum()
                ),
            }
        )
        hashes[name] = pipeline._artifacts(
            output,
            [
                "max_depth_m.tif",
                "inundation_extent.tif",
                "depth_validity.tif",
                "blocks.csv",
                "districts.csv",
                "provenance.json",
            ],
        )
    pairs = {}
    for condition in spec["conditions"]:
        for before, after in ((24, 32), (32, 40), (24, 40)):
            key = f"{condition}_{before}_to_{after}km"
            if (
                f"{condition}_{before}km" not in depths
                or f"{condition}_{after}km" not in depths
            ):
                pairs[key] = {
                    "status": "NOT_ASSESSED_REJECTED_OUTPUTS",
                    "numerical_screen_met": None,
                }
                continue
            pairs[key] = compare_domains(
                depths[f"{condition}_{before}km"],
                depths[f"{condition}_{after}km"],
                weights,
                threshold,
                spec["area_limit_pct"],
                spec["depth_limit_m"],
            )
    if not all(checks.values()):
        raise ValueError(f"Domain output checks failed: {checks}")
    out = Path(spec["work_dir"]) / "assessment"
    out.mkdir(exist_ok=True)
    pd.DataFrame(summaries).to_csv(out / "area_summary.csv", index=False)
    _plot(summaries, out / "domain_sensitivity.png")
    pipeline.save_json(
        out / "domain_comparison.json",
        {
            "change_id": "CHG-0807",
            "control_checks": manifest["control_checks"],
            "output_checks": checks,
            "cases": summaries,
            "comparisons": pairs,
            "output_hashes": hashes,
            "rejected_cases": failures,
            "all_planned_outputs_accepted": not failures and len(depths) == len(paths),
            "area_limit_pct": spec["area_limit_pct"],
            "depth_limit_m": spec["depth_limit_m"],
            "scientifically_validated": False,
            "qualification": "Domain sensitivity only; closed land edges and prescribed uniform ocean boundaries, no new river fluxes. Numerical screens do not resolve physical boundary adequacy or original scientific gates.",
        },
    )
    return out


def _plot(summaries: list[dict], path: Path) -> None:
    """Write domain-sensitivity curves with a separate axis for each condition."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(10, 4), constrained_layout=True)
    for ax, condition, title in zip(
        axes,
        ("high_level", "delta_rp100"),
        ("GEDTM30, numerical 4.0 m level", "DeltaDTM, existing RP100 level"),
    ):
        rows = sorted(
            (row for row in summaries if row["condition"] == condition),
            key=lambda r: r["domain_width_m"],
        )
        verified = [row for row in rows if row.get("output_status") != "REJECTED"]
        ax.plot(
            [r["domain_width_m"] / 1000 for r in verified],
            [r["roi_inundated_m2"] / 1e6 for r in verified],
            "o-" if len(verified) == len(rows) else "o",
        )
        if len(verified) != len(rows):
            ax.text(
                0.45,
                0.92,
                "Rejected outputs omitted;\nsee failure diagnostics",
                transform=ax.transAxes,
                fontsize=9,
                color="#a33",
            )
        ax.set_title(title, fontsize=10)
        ax.set_xlabel("Physical domain width (km)")
        ax.set_ylabel("ROI inundated land >=0.10 m (km²)")
        ax.set_xticks([24, 32, 40])
        ax.set_ylim(bottom=0)
        ax.grid(alpha=0.2)
    fig.suptitle(
        "Fixed 15 × 15 km reporting square; no added SLR\nConditional numerical sensitivity, not scientific validation",
        fontsize=11,
    )
    fig.savefig(path, dpi=180)
    plt.close(fig)


def main() -> None:
    """Expose independent domain check/build/run/report/retention stages."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=["check", "build", "run", "report", "retain"])
    parser.add_argument("--spec", required=True, type=Path)
    parser.add_argument("--destination", type=Path)
    args = parser.parse_args()
    spec = read_spec(args.spec)
    if args.stage == "check":
        _native_spec(spec)
        for item in spec["conditions"].values():
            _verified_case(Path(item["config"]))
        print("Expanded native sources and completed parents verified")
    elif args.stage == "build":
        print(build(spec))
    elif args.stage == "run":
        execute(spec)
    elif args.stage == "report":
        print(report(spec))
    else:
        if args.destination is None:
            parser.error("retain requires --destination (new directory)")
        out = report(spec)
        if args.destination.exists():
            raise FileExistsError(args.destination)
        shutil.copytree(out, args.destination)
        shutil.copy2(
            Path(spec["work_dir"]) / "experiment.json",
            args.destination / "experiment.json",
        )
        statuses = json.loads((Path(spec["work_dir"]) / "run_status.json").read_text())
        shutil.copy2(
            Path(spec["work_dir"]) / "run_status.json",
            args.destination / "run_status.json",
        )
        for path in _manifest(spec)["configs"]:
            source = Path(path).parent
            target = args.destination / source.name
            target.mkdir()
            shutil.copy2(source / "config.json", target / "config.json")
            for filename in ("prepared.json", "executed.json", "solver.log"):
                shutil.copy2(source / "run" / filename, target / filename)
            if statuses["cases"][source.name]["status"] == "OUTPUTS_VERIFIED":
                shutil.copytree(source / "run/outputs", target / "outputs")


if __name__ == "__main__":
    main()
