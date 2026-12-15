"""Controlled grid attribution must preserve geometry and account for support."""
# ruff: noqa: E402 -- optional geospatial dependency guards precede imports.

from pathlib import Path
import json

import pytest

np = pytest.importorskip("numpy")
pytest.importorskip("hydromt_sfincs")
from rasterio.transform import from_origin
from tools.coastal import grid_diagnostics as diagnostic
from tools.coastal import pipeline


def test_subdivision_preserves_land_bed_and_nan_without_interpolation():
    source = np.array([[2.0, np.nan], [-5.0, 0.0]])
    fine = diagnostic.repeat_cells(source, 2)
    assert fine.shape == (4, 4)
    np.testing.assert_array_equal(fine[:2, :2], np.full((2, 2), 2.0))
    assert np.isnan(fine[:2, 2:]).all()
    assert (fine[2:, :2] == -5).all()
    assert (fine[2:, 2:] == 0).all()
    assert np.isnan(diagnostic.repeat_cells(np.full((1, 1), np.nan), 2)).all()


@pytest.mark.parametrize("factor", [0, 1, -2, 2.5, True, np.nan])
def test_invalid_subdivision_is_rejected(factor):
    with pytest.raises(ValueError, match="integer"):
        diagnostic.repeat_cells(np.ones((2, 2)), factor)


@pytest.mark.parametrize("source", [np.array([]), np.array([1]), np.ones((0, 3))])
def test_missing_or_non_grid_subdivision_is_rejected(source):
    with pytest.raises(ValueError, match="two-dimensional"):
        diagnostic.repeat_cells(source, 2)


def _profiles():
    coarse = dict(
        crs="EPSG:32645",
        transform=from_origin(400000, 2300000, 200, 200),
        width=4,
        height=3,
    )
    fine = dict(
        crs="EPSG:32645",
        transform=from_origin(400000, 2300000, 100, 100),
        width=8,
        height=6,
    )
    return coarse, fine


def test_integer_refinement_requires_same_bounds_crs_and_origin():
    coarse, fine = _profiles()
    assert diagnostic.nested_factor(coarse, fine) == 2
    for change in (
        {"crs": "EPSG:4326"},
        {"width": 9},
        {"height": 5},
        {"transform": from_origin(400050, 2300000, 100, 100)},
        {"transform": from_origin(400000, 2300000, 90, 100)},
        {"transform": from_origin(400000, 2300000, 100, 90)},
    ):
        with pytest.raises(ValueError, match="nested"):
            diagnostic.nested_factor(coarse, {**fine, **change})


def test_wet_area_partition_separates_support_loss_from_flood_changes():
    before = np.array([[0.2, 0.0, 0.3, np.nan, 0.1]])
    after = np.array([[0.0, 0.2, np.nan, 0.4, 0.1]])
    weights = np.array([[10.0, 20.0, 30.0, 40.0, 5.0]])
    result = diagnostic.land_change_accounting(before, after, weights, 0.1)
    assert result["before_wet_m2"] == 45
    assert result["after_wet_m2"] == 65
    assert result["lost_support_before_wet_m2"] == 30
    assert result["gained_support_after_wet_m2"] == 40
    assert result["common_became_wet_m2"] == 20
    assert result["common_became_dry_m2"] == 10
    assert result["common_valid_land_m2"] == 35
    assert result["accounting_residual_m2"] == 0
    # Exact threshold depths are included, including fractional boundary pixels.
    assert result["common_before_wet_m2"] == 15


def test_all_nan_zero_area_and_single_pixel_do_not_invent_valid_land():
    empty = np.full((1, 1), np.nan)
    result = diagnostic.land_change_accounting(empty, empty, np.array([[0.5]]), 0.1)
    assert all(value == 0 for value in result.values())
    result = diagnostic.land_change_accounting(
        np.array([[0.0]]), np.array([[1e6]]), np.array([[0.25]]), 0.1
    )
    assert result["wet_area_change_m2"] == 0.25
    result = diagnostic.land_change_accounting(
        np.array([[0.0]]), np.array([[1e6]]), np.array([[0.0]]), 0.1
    )
    assert result["wet_area_change_m2"] == 0


@pytest.mark.parametrize(
    "before,after,weights,threshold",
    [
        ([[0.0]], [[0.0, 0.1]], [[1]], 0.1),
        ([[]], [[]], [[]], 0.1),
        ([[0.0]], [[-0.1]], [[1]], 0.1),
        ([[0.0]], [[np.inf]], [[1]], 0.1),
        ([[0.0]], [[0.0]], [[-1]], 0.1),
        ([[0.0]], [[0.0]], [[np.nan]], 0.1),
        ([[0.0]], [[0.0]], [[1]], 0),
        ([[0.0]], [[0.0]], [[1]], np.nan),
    ],
)
def test_invalid_support_and_depth_values_are_rejected(
    before, after, weights, threshold
):
    with pytest.raises(ValueError):
        diagnostic.land_change_accounting(
            np.array(before), np.array(after), np.array(weights), threshold
        )


def test_resume_normalizes_json_mapping_keys_and_rejects_changed_sources(
    tmp_path: Path, monkeypatch
):
    spec_path = tmp_path / "spec.yml"
    spec_path.write_text("key: value\n")
    source = tmp_path / "source.json"
    source.write_text("{}")
    control = tmp_path / "control.json"
    control.write_text("{}")
    spec = {
        "work_dir": str(tmp_path),
        "_spec_path": str(spec_path),
        "mapping": {10: 0.12},
    }
    identity = {"config_sha256": "test", "sources": {}}
    monkeypatch.setattr(pipeline, "load_config", lambda path: {})
    monkeypatch.setattr(pipeline, "_identity", lambda c: identity)
    manifest = {
        "specification": spec,
        "diagnostic_spec_sha256": pipeline.digest(spec_path),
        "source_config_hashes": {str(source): pipeline.digest(source)},
        "configs": [str(control)],
        "control_identity": identity,
    }
    (tmp_path / "experiment.json").write_text(json.dumps(manifest))
    assert diagnostic._manifest(spec)["specification"]["mapping"] == {"10": 0.12}
    # An unchanged config is insufficient if any frozen control source changed.
    monkeypatch.setattr(pipeline, "_identity", lambda c: {"changed": True})
    with pytest.raises(ValueError, match="control inputs changed"):
        diagnostic._manifest(spec)
    monkeypatch.setattr(pipeline, "_identity", lambda c: identity)
    source.write_text('{"changed":true}')
    with pytest.raises(ValueError, match="Source case changed"):
        diagnostic._manifest(spec)
    source.unlink()
    with pytest.raises(FileNotFoundError):
        diagnostic._manifest(spec)
