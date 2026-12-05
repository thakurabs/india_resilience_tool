"""Meaningful numerical contracts for real-source coastal experiments."""
# ruff: noqa: E402 -- optional dependency guards precede imports.

from __future__ import annotations

from pathlib import Path

import pytest

np = pytest.importorskip("numpy")
pytest.importorskip("hydromt_sfincs")
from tools.coastal.real_pilot import (
    cosine_design,
    roi_weights,
    normalize_author_return_levels,
    _AuthorDataReader,
    export_candidate,
)
from tools.coastal.pipeline import (
    coast_connected_initial_level,
    check_solver_depths,
    classify_solver_maxima,
    load_config,
    quality_flags,
    validate,
)
from tools.coastal.synthetic import create_case
from rasterio.transform import from_origin


def test_complete_design_peak_and_zero_surge_tails():
    t = np.arange(721) * 600
    tide = np.sin(2 * np.pi * t / (12.4 * 3600))
    result, metadata = cosine_design(tide, 600, 1.534, 18)
    assert result.max() == pytest.approx(1.534)
    np.testing.assert_array_equal(result[:30], tide[:30])
    np.testing.assert_array_equal(result[-30:], tide[-30:])
    assert np.all(result >= tide - 1e-12)
    assert metadata["surge_full_support_hours"] == 36
    shifted, _ = cosine_design(tide, 600, 1.534, 18, 6)
    assert shifted.max() == pytest.approx(1.534)
    assert not np.allclose(result, shifted)


@pytest.mark.parametrize(
    "values,step,level,width,phase",
    [
        ([], 600, 1, 2, 0),
        ([np.nan] * 10, 600, 1, 2, 0),
        ([0], 600, 1, 2, 0),
        ([0] * 10, 0, 1, 2, 0),
        ([0] * 10, 600, 1, -1, 0),
        ([0] * 10, 600, -1, 1, 0),
        ([0] * 10, 600, 1, 1, 100),
    ],
)
def test_invalid_and_incomplete_designs_fail(values, step, level, width, phase):
    with pytest.raises(ValueError):
        cosine_design(np.asarray(values), step, level, width, phase)


def test_initial_condition_does_not_flood_a_basin_behind_a_barrier():
    bed = np.array([[-3, -1, 2, -1, -1]] * 3, dtype=float)
    active = np.ones(bed.shape, bool)
    seeds = np.zeros(bed.shape, bool)
    seeds[1, 0] = True
    initial = coast_connected_initial_level(bed, active, seeds, 0)
    assert (initial[:, :2] == 0).all()
    assert (initial[:, 3:] == -1).all()  # dry bed, not a fictitious sea surface
    raised = coast_connected_initial_level(bed, active, seeds, 3)
    assert (raised == 3).all()
    active[0, 0] = False
    assert coast_connected_initial_level(bed, active, seeds, 0)[0, 0] == -9999
    with pytest.raises(ValueError, match="finite"):
        coast_connected_initial_level(bed, active, seeds, np.nan)


def test_reference_uncertainty_requires_explicit_experiment(tmp_path: Path):
    c = load_config(create_case(tmp_path / "source", "0" * 64))
    c["references"].update(
        status="unresolved_sensitivity", unresolved_transformations=["tide convention"]
    )
    with pytest.raises(ValueError, match="reference_sensitivity"):
        validate(c)
    c["experiment_purpose"] = "reference_sensitivity"
    c["references"].update(
        sensitivity_offset_m=0,
        sensitivity_rationale="Explicit experiment, not a confidence bound",
    )
    validate(c)
    assert "UNRESOLVED_VERTICAL_REFERENCE_SENSITIVITY_ONLY" in quality_flags(c)
    c["references"]["status"] = "declared_resolved"
    with pytest.raises(ValueError, match="cannot be declared resolved"):
        validate(c)


def test_exact_reporting_weights_include_fractional_pixels():
    from pyproj import Transformer

    x, y = Transformer.from_crs(4326, 32645, always_xy=True).transform(86.65, 20.27)
    p = dict(
        width=4,
        height=4,
        crs="EPSG:32645",
        transform=from_origin(x - 200, y + 200, 100, 100),
    )
    weights = roi_weights(p, [86.65, 20.27], 150)
    assert weights.sum() == pytest.approx(150**2)
    assert np.count_nonzero(weights) == 4
    assert (weights[weights > 0] == 75**2).all()


def test_solver_roundoff_is_bounded_and_reported_without_changing_raw_data():
    raw = np.array([0, -0.0000292, 0.5])
    with pytest.raises(ValueError, match="Invalid"):
        check_solver_depths(raw)
    result = check_solver_depths(raw, 0.001)
    assert result["negative_samples"] == 1
    assert result["minimum_raw_depth_m"] == raw[1] < 0
    for bad in [
        np.array([]),
        np.array([np.nan]),
        np.array([-0.0011]),
        np.array([-100]),
    ]:
        with pytest.raises(ValueError):
            check_solver_depths(bad, 0.001)
    with pytest.raises(ValueError, match="cannot exceed"):
        check_solver_depths(raw, 0.1)


def test_author_source_guard_precedes_deserialization(tmp_path: Path):
    import io

    bad = tmp_path / "bad.pkl"
    bad.write_bytes(b"not a pickle")
    with pytest.raises(ValueError, match="pinned author"):
        normalize_author_return_levels(bad, bad, tmp_path / "out.csv")
    with pytest.raises(ValueError, match="Unapproved"):
        _AuthorDataReader(io.BytesIO()).find_class("os", "system")


def test_wet_duration_separates_true_dry_from_unrecorded_shallow_maxima():
    fill = -99999.0
    z = np.array([[[fill, fill, 0.4]]])
    h = np.array([[[0.0, 0.005, 0.3]]])
    duration = np.array([[[0.0, 30.0, 60.0]]])
    land = np.ones((1, 3), bool)
    dry, censored = classify_solver_maxima(
        z, z, h, duration, land, fill, fill, 0.01, 0.001
    )
    assert dry.tolist() == [[True, False, False]]
    assert censored.tolist() == [[False, True, False]]
    h[0, 0, 1] = 0  # Hourly zeros cannot prove dryness between output times.
    _, censored = classify_solver_maxima(
        z, z, h, duration, land, fill, fill, 0.01, 0.001
    )
    assert censored[0, 1]
    h[0, 0, 1] = 0.02
    with pytest.raises(ValueError, match="exceed"):
        classify_solver_maxima(z, z, h, duration, land, fill, fill, 0.01, 0.001)


def test_candidate_keeps_data_and_propagates_failed_grid_assessment(tmp_path: Path):
    import json
    import pandas as pd
    import rasterio
    from tools.coastal.pipeline import write_cog, digest

    source = tmp_path / "case" / "run" / "outputs"
    source.mkdir(parents=True)
    profile = dict(
        width=2,
        height=1,
        crs="EPSG:32645",
        transform=from_origin(430000, 2250000, 100, 100),
    )
    values = np.array([[0.0, -9999]], dtype="float32")
    write_cog(source / "max_depth_m.tif", values, profile, -9999, "m")
    for name in ["inundation_extent.tif", "depth_validity.tif"]:
        write_cog(source / name, np.array([[1, 255]], dtype="uint8"), profile, 255, "1")
    for name in ["blocks.csv", "districts.csv"]:
        pd.DataFrame(
            {
                "admin_id": ["001"],
                "district_id": ["01"],
                "valid_land_area_m2": [10000.0],
                "quality_flags": ["PILOT_NOT_OBSERVATIONALLY_VALIDATED"],
            }
        ).to_csv(source / name, index=False)
    names = [p.name for p in source.iterdir()]
    original = {
        "quality_flags": ["PILOT_NOT_OBSERVATIONALLY_VALIDATED"],
        "outputs": {n: digest(source / n) for n in names},
    }
    (source / "provenance.json").write_text(json.dumps(original))
    target = tmp_path / "candidate"
    export_candidate(source, target, ["GRID_NOT_CONVERGED"], {})
    with rasterio.open(target / "max_depth_m.tif") as d:
        np.testing.assert_array_equal(d.read(1), values)
        assert "GRID_NOT_CONVERGED" in d.tags()["quality_flags"]
    table = pd.read_csv(target / "blocks.csv", dtype={"admin_id": str})
    assert table.admin_id.iloc[0] == "001" and table.valid_land_area_m2.iloc[0] == 10000
    assert "GRID_NOT_CONVERGED" in table.quality_flags.iloc[0]
    assert json.loads((source / "provenance.json").read_text()) == original
    export_candidate(
        source, target, ["GRID_NOT_CONVERGED"], {}
    )  # verified, identical resume
