"""Separate coastal input representation effects from solver grid refinement.

The frozen-input control repeats each coarse pixel on a nested finer grid.
It preserves bed levels, roughness, land/water classification and the uniform
boundary waveform. It is an attribution experiment, not improved terrain or
proof of asymptotic convergence.
"""

from __future__ import annotations

import argparse
from copy import deepcopy
import json
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from shapely.geometry import Point
import yaml

from tools.coastal import pipeline, real_pilot


def repeat_cells(array: np.ndarray, factor: int) -> np.ndarray:
    """Subdivide a nonempty 2D pixel array without interpolating values or gaps."""
    if isinstance(factor, bool) or not isinstance(factor, int) or factor < 2:
        raise ValueError("Refinement factor must be an integer >= 2")
    if array.ndim != 2 or not array.size:
        raise ValueError("Expected a nonempty two-dimensional grid")
    return np.repeat(np.repeat(array, factor, axis=0), factor, axis=1)


def nested_factor(coarse: dict, fine: dict) -> int:
    """Require matching CRS, bounds and an integer subdivision with no rotation."""
    ct, ft = coarse["transform"], fine["transform"]
    ratio = ct.a / ft.a
    factor = int(round(ratio))
    if (
        coarse["crs"] != fine["crs"]
        or ct.b != 0
        or ct.d != 0
        or ft.b != 0
        or ft.d != 0
        or ct.a <= 0
        or ct.e >= 0
        or ft.a <= 0
        or ft.e >= 0
        or factor < 2
        or not np.isclose(ratio, factor)
        or not np.isclose(ct.e / ft.e, factor)
        or not np.allclose([ct.c, ct.f], [ft.c, ft.f], rtol=0, atol=1e-6)
        or fine["height"] != factor * coarse["height"]
        or fine["width"] != factor * coarse["width"]
    ):
        raise ValueError(
            "Grids must have identical bounds/CRS and nested integer cells"
        )
    return factor


def land_change_accounting(
    before: np.ndarray, after: np.ndarray, weights: np.ndarray, threshold: float
) -> dict:
    """Partition wet-area change by shared, lost and gained valid land support.

    Masks are finite depth support; a censored wet maximum is not dry land.
    Positive losses are reported separately, with the signed identity checked.
    """
    if before.shape != after.shape or before.shape != weights.shape or not before.size:
        raise ValueError("Depth grids and pixel area weights must have matching shapes")
    if (
        not np.isfinite(threshold)
        or threshold <= 0
        or not np.isfinite(weights).all()
        or (weights < 0).any()
        or np.isinf(before).any()
        or np.isinf(after).any()
        or (before[np.isfinite(before)] < 0).any()
        or (after[np.isfinite(after)] < 0).any()
    ):
        raise ValueError(
            "Expected positive threshold, nonnegative areas/depths and NaN gaps"
        )
    bv, av = np.isfinite(before), np.isfinite(after)
    common = bv & av
    bw, aw = bv & (before >= threshold), av & (after >= threshold)
    result = {
        "before_valid_land_m2": float(weights[bv].sum()),
        "after_valid_land_m2": float(weights[av].sum()),
        "common_valid_land_m2": float(weights[common].sum()),
        "before_wet_m2": float(weights[bw].sum()),
        "after_wet_m2": float(weights[aw].sum()),
        "common_before_wet_m2": float(weights[common & bw].sum()),
        "common_after_wet_m2": float(weights[common & aw].sum()),
        "lost_support_before_wet_m2": float(weights[bw & ~av].sum()),
        "gained_support_after_wet_m2": float(weights[aw & ~bv].sum()),
        "common_became_wet_m2": float(weights[common & ~bw & aw].sum()),
        "common_became_dry_m2": float(weights[common & bw & ~aw].sum()),
    }
    delta = result["after_wet_m2"] - result["before_wet_m2"]
    accounted = (
        result["common_became_wet_m2"]
        - result["common_became_dry_m2"]
        + result["gained_support_after_wet_m2"]
        - result["lost_support_before_wet_m2"]
    )
    result["wet_area_change_m2"] = delta
    result["accounting_residual_m2"] = delta - accounted
    if not np.isclose(delta, accounted, atol=1e-6, rtol=1e-12):
        raise ValueError("Wet area partition failed conservation")
    return result


def read_spec(path: Path) -> dict:
    """Read a bounded diagnostic specification and its source experiment."""
    path = path.resolve()
    spec = yaml.safe_load(path.read_text())
    for key in ("parent_spec", "work_dir"):
        spec[key] = str((path.parent / spec[key]).resolve())
    for key in ("coarse_case", "fine_case"):
        if Path(spec[key]).name != spec[key] or spec[key] in (".", ".."):
            raise ValueError("Case names must be single path components")
    limit = spec["assessment_limit_pct"]
    if isinstance(limit, bool) or not np.isfinite(limit) or not 0 < limit < 100:
        raise ValueError("Assessment limit must be finite and between zero and 100")
    spec["_spec_path"] = str(path)
    spec["parent"] = real_pilot.read_spec(Path(spec["parent_spec"]))
    return spec


def _verified_case(path: Path) -> tuple[dict, dict]:
    c = pipeline.load_config(path)
    work, prepared = pipeline._prepared(c)
    executed = json.loads((work / "executed.json").read_text())
    if executed["prepared_sha256"] != pipeline.digest(work / "prepared.json"):
        raise ValueError("Source execution differs from preparation")
    pipeline._verify_artifacts(work / "model", executed["outputs"])
    output = work / "outputs"
    prov = json.loads((output / "provenance.json").read_text())
    if prov["identity"] != pipeline._identity(c):
        raise ValueError("Source outputs differ from current inputs")
    pipeline._verify_artifacts(output, prov["outputs"])
    return c, pipeline.validate(c)


def build(spec: dict) -> Path:
    """Create one immutable nested-grid control from verified coarse inputs."""
    parent = spec["parent"]
    real_pilot.check_sources(parent)
    root = Path(spec["work_dir"])
    if root.exists():
        raise FileExistsError(f"Choose a new diagnostic work_dir: {root}")
    source_root = Path(parent["work_dir"])
    coarse_path = source_root / spec["coarse_case"] / "config.json"
    fine_path = source_root / spec["fine_case"] / "config.json"
    c, v = _verified_case(coarse_path)
    fine_c, _ = _verified_case(fine_path)
    with rasterio.open(c["inputs"]["terrain"]["path"]) as d:
        cp = d.profile
    with rasterio.open(fine_c["inputs"]["terrain"]["path"]) as d:
        fp = d.profile
    factor = nested_factor(cp, fp)
    hydro = pd.read_csv(c["inputs"]["hydrograph"]["path"])
    signal = hydro.drop(columns="time").to_numpy()
    if not np.isfinite(signal).all() or not np.array_equal(
        signal, np.tile(signal[:, :1], (1, signal.shape[1]))
    ):
        raise ValueError(
            "Frozen control currently requires one spatially uniform waveform"
        )
    root.mkdir(parents=True)
    case = root / f"frozen_coarse_{fp['transform'].a:g}m"
    case.mkdir()
    inputs = case / "inputs"
    inputs.mkdir()
    config = deepcopy(c)
    config.pop("_config_path", None)
    config.pop("_config_sha256", None)
    config["work_dir"] = "run"
    config["quality_flags"] = sorted(
        set(
            config.get("quality_flags", [])
            + ["FROZEN_COARSE_INPUT_REFINEMENT", "GRID_NOT_CONVERGED"]
        )
    )
    profile = {k: fp[k] for k in ("width", "height", "transform", "crs")}
    checks = {}
    for key in ("terrain", "roughness", "marine"):
        values = repeat_cells(v["arrays"][key], factor)
        target = inputs / f"{key}.tif"
        real_pilot._raster(
            target,
            values,
            profile,
            "s m-1/3" if key == "roughness" else "1" if key == "marine" else "m",
        )
        config["inputs"][key]["path"] = str(target)
        config["inputs"][key]["source"] += (
            "; CHG-0800 frozen coarse pixels, exact subdivision with no new terrain/water information."
        )
        with rasterio.open(target) as d:
            actual = d.read(1, masked=True).filled(np.nan)
        checks[key + "_exact_coarse_repetition"] = bool(
            np.array_equal(values, actual, equal_nan=True)
        )
    edge = np.zeros((fp["height"], fp["width"]), bool)
    edge[[0, -1], :] = True
    edge[:, [0, -1]] = True
    boundary = repeat_cells(v["seeds"], factor) & edge
    rows, cols = np.where(boundary)
    ids = [f"ocean_{i:04d}" for i in range(len(rows))]
    gpd.GeoDataFrame(
        {"boundary_id": ids},
        geometry=[
            Point(*(fp["transform"] * (col + 0.5, row + 0.5)))
            for row, col in zip(rows, cols)
        ],
        crs=fp["crs"],
    ).to_file(inputs / "boundary.geojson", driver="GeoJSON")
    new_hydro = pd.DataFrame(np.tile(signal[:, :1], (1, len(ids))), columns=ids)
    new_hydro.insert(0, "time", hydro["time"])
    new_hydro.to_csv(inputs / "hydrograph.csv", index=False, float_format="%.17g")
    config["inputs"]["boundary"]["path"] = str(inputs / "boundary.geojson")
    config["inputs"]["boundary"]["source"] += (
        "; Only outer-edge child cells inherit the coarse ocean boundary."
    )
    config["inputs"]["hydrograph"]["path"] = str(inputs / "hydrograph.csv")
    target = case / "config.json"
    pipeline.save_json(target, config)
    vc = pipeline.validate(pipeline.load_config(target))
    checks["active_support_exact_repetition"] = bool(
        np.array_equal(vc["active"], repeat_cells(v["active"], factor))
    )
    checks["slr_unchanged"] = vc["slr_increment_m"] == v["slr_increment_m"]
    checks["effective_forcing_unchanged"] = bool(
        np.allclose(
            vc["hydrograph"].to_numpy(),
            np.tile(v["hydrograph"].to_numpy()[:, :1], (1, len(ids))),
            rtol=0,
            atol=1e-14,
        )
    )
    checks["identical_outer_bounds"] = rasterio.transform.array_bounds(
        cp["height"], cp["width"], cp["transform"]
    ) == rasterio.transform.array_bounds(fp["height"], fp["width"], fp["transform"])
    if not all(checks.values()):
        raise ValueError(f"Control invariants failed: {checks}")
    pipeline.save_json(
        root / "experiment.json",
        {
            "change_id": "CHG-0800",
            "specification": spec,
            "configs": [str(target)],
            "control_identity": pipeline._identity(pipeline.load_config(target)),
            "refinement_factor": factor,
            "control_checks": checks,
            "source_configs": {"coarse": str(coarse_path), "fine": str(fine_path)},
            "source_config_hashes": {
                str(p): pipeline.digest(p) for p in (coarse_path, fine_path)
            },
            "diagnostic_spec_sha256": pipeline.digest(Path(spec["_spec_path"])),
            "scientifically_validated": False,
        },
    )
    return root


def _manifest(spec: dict) -> dict:
    manifest = json.loads((Path(spec["work_dir"]) / "experiment.json").read_text())
    if manifest["specification"] != json.loads(json.dumps(spec)) or manifest[
        "diagnostic_spec_sha256"
    ] != pipeline.digest(Path(spec["_spec_path"])):
        raise ValueError("Diagnostic specification changed since build")
    for name, sha in manifest["source_config_hashes"].items():
        if pipeline.digest(Path(name)) != sha:
            raise ValueError("Source case changed since control build")
    if manifest["control_identity"] != pipeline._identity(
        pipeline.load_config(Path(manifest["configs"][0]))
    ):
        raise ValueError("Frozen control inputs changed since build")
    return manifest


def execute(spec: dict) -> None:
    """Prepare, execute the pinned solver and export the frozen-input control."""
    _manifest(spec)
    real_pilot.execute({**spec["parent"], "work_dir": spec["work_dir"]})


def report(spec: dict) -> Path:
    """Account for shared-land changes and compare the controlled refinement."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    manifest = _manifest(spec)
    paths = {**manifest["source_configs"], "frozen": manifest["configs"][0]}
    configs, values, depths, checks = {}, {}, {}, {}
    resolutions = {}
    profile = None
    for key, filename in paths.items():
        configs[key], values[key] = _verified_case(Path(filename))
        with rasterio.open(
            Path(configs[key]["work_dir"]) / "outputs/max_depth_m.tif"
        ) as d:
            depths[key] = d.read(1, masked=True).filled(np.nan)
            resolutions[key] = d.transform.a
            checks[key + "_metre_georeferenced_cog"] = (
                d.units == ("m",)
                and d.crs.to_string() == spec["parent"]["crs"]
                and d.tags(ns="IMAGE_STRUCTURE").get("LAYOUT") == "COG"
            )
            if key == "fine":
                profile = d.profile
        a = depths[key]
        checks[key + "_nonnegative_valid_depths"] = bool((a[np.isfinite(a)] >= 0).all())
        checks[key + "_marine_excluded"] = bool(
            (~np.isfinite(a[values[key]["arrays"]["marine"] == 1])).all()
        )
        with rasterio.open(
            Path(configs[key]["work_dir"]) / "outputs/inundation_extent.tif"
        ) as d:
            extent = d.read(1)
        checks[key + "_extent_threshold_and_nodata"] = bool(
            (extent[~np.isfinite(a)] == 255).all()
            and np.array_equal(
                extent[np.isfinite(a)],
                (a[np.isfinite(a)] >= configs[key]["depth_threshold_m"]).astype(
                    "uint8"
                ),
            )
        )
    factor = manifest["refinement_factor"]
    depths["coarse"] = repeat_cells(depths["coarse"], factor)
    weights = real_pilot.roi_weights(
        profile, spec["parent"]["centre_lonlat"], spec["parent"]["reporting_width_m"]
    )
    threshold = configs["coarse"]["depth_threshold_m"]
    if any(c["depth_threshold_m"] != threshold for c in configs.values()):
        raise ValueError("Comparison requires the same inundation threshold")
    pairs = {}
    for before, after in (("coarse", "fine"), ("coarse", "frozen"), ("frozen", "fine")):
        pair = land_change_accounting(depths[before], depths[after], weights, threshold)
        pair["wet_area_change_pct"] = (
            100 * pair["wet_area_change_m2"] / pair["before_wet_m2"]
            if pair["before_wet_m2"]
            else None
        )
        pairs[before + "_to_" + after] = pair
        checks[before + "_to_" + after + "_area_partition_identity"] = (
            abs(pair["accounting_residual_m2"]) < 1e-6
        )
    data = {}
    for key, v in values.items():
        data[key] = {
            name: repeat_cells(v["arrays"][name], factor)
            if key == "coarse"
            else v["arrays"][name]
            for name in ("terrain", "marine", "roughness")
        }
    cm, fm = data["coarse"]["marine"], data["fine"]["marine"]
    land = (
        (cm == 0)
        & (fm == 0)
        & np.isfinite(data["coarse"]["terrain"])
        & np.isfinite(data["fine"]["terrain"])
    )
    delta = data["fine"]["terrain"] - data["coarse"]["terrain"]
    selected = land & (weights > 0)
    total_land_weight = weights[selected].sum()
    representation = {
        "coarse_marine_to_fine_land_m2": float(weights[(cm == 1) & (fm == 0)].sum()),
        "coarse_land_to_fine_marine_m2": float(weights[(cm == 0) & (fm == 1)].sum()),
        "shared_source_land_m2": float(total_land_weight),
        "shared_land_mean_absolute_bed_change_m": float(
            np.sum(weights[selected] * np.abs(delta[selected])) / total_land_weight
        )
        if total_land_weight
        else None,
        "shared_land_bed_change_p05_m_unweighted": float(
            np.percentile(delta[selected], 5)
        )
        if selected.any()
        else None,
        "shared_land_bed_change_p95_m_unweighted": float(
            np.percentile(delta[selected], 95)
        )
        if selected.any()
        else None,
        "shared_land_roughness_changed_m2": float(
            weights[
                land & (data["coarse"]["roughness"] != data["fine"]["roughness"])
            ].sum()
        ),
        "coarse_to_native_fine_effective_peak_change_m": float(
            values["fine"]["hydrograph"].to_numpy().max()
            - values["coarse"]["hydrograph"].to_numpy().max()
        ),
    }
    control_pct = pairs["coarse_to_frozen"]["wet_area_change_pct"]
    control_met = (
        control_pct is not None and abs(control_pct) <= spec["assessment_limit_pct"]
    )
    out = Path(spec["work_dir"]) / "assessment"
    out.mkdir(exist_ok=True)
    rows = []
    for name, a in depths.items():
        wet = np.isfinite(a) & (a >= threshold)
        rows.append(
            {
                "case": name,
                "roi_valid_land_m2": float(weights[np.isfinite(a)].sum()),
                "roi_inundated_m2": float(weights[wet].sum()),
            }
        )
    pd.DataFrame(rows).to_csv(out / "area_summary.csv", index=False)
    result = {
        "change_id": "CHG-0800",
        "control_checks": manifest["control_checks"],
        "output_checks": checks,
        "output_checks_passed": sum(bool(x) for x in checks.values()),
        "output_checks_total": len(checks),
        "reporting_area_m2": float(weights.sum()),
        "depth_threshold_m": threshold,
        "comparisons": pairs,
        "input_representation": representation,
        "controlled_refinement_limit_pct": spec["assessment_limit_pct"],
        "controlled_refinement_limit_met": bool(control_met),
        "original_native_grid_convergence_established": False,
        "scientifically_validated": False,
        "inference": "Preserving coarse surfaces substantially reduces the area change; input representation is implicated, but this single control does not prove asymptotic convergence or uniquely attribute channels."
        if control_met
        else "The fixed-input control remains resolution-sensitive; both solver-grid effects and input representation require investigation.",
        "limitations": [
            "Coarse input repetition preserves existing channel/blockage errors; it is not better terrain.",
            "Boundary-cell centres and their widths change with numerical subdivision; outer domain bounds and prescribed levels are preserved.",
            "The frozen-to-native pair changes terrain, water, roughness, active support and a small native mean-surface sampling offset together; it is not a channel-only attribution.",
            "Shared valid support excludes censored shallow maxima and unmodelled land; support transitions are accounted separately.",
            "No new reference reconciliation, observational validation or georeferenced Climate Central comparison.",
        ],
        "provenance": {
            "code_sha256": pipeline.digest(Path(__file__)),
            "source_manifest_sha256": pipeline.digest(
                Path(spec["work_dir"]) / "experiment.json"
            ),
        },
    }
    pipeline.save_json(out / "grid_attribution.json", result)
    if not all(checks.values()):
        raise ValueError(
            "Diagnostic output checks failed; inspect grid_attribution.json"
        )
    fig, axes = plt.subplots(1, 3, figsize=(14, 5), layout="constrained")
    colors = plt.get_cmap("viridis").copy()
    colors.set_bad("#eeeeee")
    for ax, key, title in zip(
        axes,
        ("coarse", "frozen", "fine"),
        (
            f"{resolutions['coarse']:g} m native inputs",
            f"{resolutions['frozen']:g} m frozen {resolutions['coarse']:g} m inputs",
            f"{resolutions['fine']:g} m native inputs",
        ),
    ):
        a = np.where(weights > 0, depths[key], np.nan)
        ax.imshow(
            np.where(np.isfinite(a), (a >= threshold).astype(float), np.nan),
            cmap=colors,
            vmin=0,
            vmax=1,
        )
        ax.set_title(title)
        ax.set_axis_off()
    fig.suptitle(
        f"Paradip controlled refinement — yellow: ≥{threshold:g} m; purple: dry/shallow; grey: outside valid land/ROI\nAssumed references and channel beds; exploratory attribution only",
        fontsize=10,
    )
    fig.savefig(out / "controlled_refinement.png", dpi=140)
    plt.close(fig)
    return out


def main() -> None:
    """Run independently reproducible bounded diagnostic stages."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("build", "run", "report"))
    parser.add_argument("--spec", type=Path, required=True)
    args = parser.parse_args()
    spec = read_spec(args.spec)
    action = {"build": build, "run": execute, "report": report}[args.stage]
    result = action(spec)
    if result is not None:
        print(result)


if __name__ == "__main__":
    main()
