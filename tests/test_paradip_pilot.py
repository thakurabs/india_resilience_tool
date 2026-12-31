"""Offline contracts for staging real Paradip inputs without bypassing run gates."""

# ruff: noqa: E402 -- optional coastal environment guards.
from __future__ import annotations

import json
from pathlib import Path

import pytest

gpd = pytest.importorskip("geopandas")
np = pytest.importorskip("numpy")
rasterio = pytest.importorskip("rasterio")
pytest.importorskip("hydromt_sfincs")
from rasterio.transform import from_origin
from shapely.geometry import box

from tools.coastal import paradip_pilot as pilot
from tools.coastal.pipeline import digest, load_config, prepare, save_json


@pytest.fixture
def source_case(tmp_path, monkeypatch):
    source = tmp_path / "source.tif"
    with rasterio.open(
        source,
        "w",
        driver="GTiff",
        width=100,
        height=100,
        count=1,
        dtype="float32",
        crs=4326,
        transform=from_origin(86, 21, 0.01, 0.01),
    ) as dst:
        dst.write(np.full((100, 100), 3, "float32"), 1)
        dst.set_band_unit(1, "m")
        dst.update_tags(AREA_OR_POINT="Point")
    data = tmp_path / "admin"
    data.mkdir()
    geom = box(86.3, 20, 86.9, 20.7)
    gpd.GeoDataFrame(
        {
            "state_name": ["Odisha"],
            "district_name": ["Example"],
            "district_lgd_code": [355],
        },
        geometry=[geom],
        crs=4326,
    ).to_file(data / "districts_4326.geojson", driver="GeoJSON")
    gpd.GeoDataFrame(
        {
            "state_name": ["Odisha"],
            "district_name": ["Example"],
            "block_name": ["Example block"],
            "block_lgd_code": [3390],
            "dist_lgd_code": [355],
        },
        geometry=[geom],
        crs=4326,
    ).to_file(data / "blocks_4326.geojson", driver="GeoJSON")
    monkeypatch.setattr(pilot, "TERRAIN_SHA256", digest(source))
    template = Path(__file__).resolve().parents[1] / "examples/coastal/paradip.yml"
    return source, data, template


def test_initialization_preserves_gates_and_full_admins(tmp_path, source_case):
    source, data, template = source_case
    source_hash = digest(source)
    study = pilot.initialize(tmp_path / "study", source, data, template)
    manifest = json.loads((study / "study.json").read_text())
    result = pilot.preflight(study)
    assert manifest["reporting_area_m2"] == pytest.approx(225_000_000)
    assert manifest["candidate_envelope_area_m2"] == pytest.approx(625_000_000)
    assert manifest["candidate_grid_shape"] == [250, 250]
    assert not manifest["physical_domain_reviewed"]
    assert not manifest["real_simulation_run"]
    assert result["status"] == "BLOCKED_INPUTS" and not result["simulation_ready"]
    assert not result["reference_image_ready"]
    c = load_config(study / "config.json")
    assert c["references"]["model_datum"] == "unresolved"
    assert c["event"]["return_level_m"] is None
    assert not Path(c["inputs"]["terrain"]["path"]).exists()
    assert (study / "inputs/copdem_source_dsm_egm2008_m.tif").exists()
    with rasterio.open(study / "inputs/copdem_source_dsm_egm2008_m.tif") as crop:
        assert crop.tags()["AREA_OR_POINT"] == "Point"
    assert not (study / "inputs/domain.geojson").exists()
    assert not (study / "run").exists()
    with pytest.raises(FileNotFoundError):
        prepare(c)
    blocks = gpd.read_file(study / "inputs/blocks.geojson")
    assert blocks.admin_id.tolist() == ["3390"]
    # Preserve whole administrative denominators; do not silently clip to the ROI.
    assert blocks.geometry.iloc[0].area > 0.3
    assert digest(source) == source_hash
    with pytest.raises(FileExistsError):
        pilot.initialize(study, source, data, template)


def test_unpinned_or_nonfinite_source_is_rejected(tmp_path, source_case, monkeypatch):
    source, data, template = source_case
    monkeypatch.setattr(pilot, "TERRAIN_SHA256", "0" * 64)
    with pytest.raises(ValueError, match="SHA-256"):
        pilot.initialize(tmp_path / "study", source, data, template)
    assert not (tmp_path / "study").exists()
    with rasterio.open(source, "r+") as dst:
        dst.write(np.full((100, 100), np.nan, "float32"), 1)
    monkeypatch.setattr(pilot, "TERRAIN_SHA256", digest(source))
    with pytest.raises(ValueError, match="non-finite"):
        pilot.initialize(tmp_path / "study", source, data, template)
    assert not (tmp_path / "study").exists()


def test_source_tampering_is_reported(tmp_path, source_case):
    source, data, template = source_case
    study = pilot.initialize(tmp_path / "study", source, data, template)
    with rasterio.open(study / "inputs/copdem_source_dsm_egm2008_m.tif", "r+") as dst:
        values = dst.read(1)
        values[0, 0] = 100
        dst.write(values, 1)
    result = pilot.preflight(study)
    assert any(
        "Changed/missing staged source asset" in item for item in result["blockers"]
    )
    assert not result["simulation_ready"]


def test_reference_capture_cannot_clear_scientific_blockers(tmp_path, source_case):
    source, data, template = source_case
    study = pilot.initialize(tmp_path / "study", source, data, template)
    ref = study / "reference"
    ref.mkdir()
    screenshot = ref / "climate_central.png"
    screenshot.write_bytes(b"test fixture; not a real image")
    save_json(
        ref / "capture.json",
        {
            "scenario_verified": True,
            "reference_url": pilot.reference_url(),
            "image_sha256": digest(screenshot),
        },
    )
    result = pilot.preflight(study)
    assert not result["reference_image_ready"]  # A correct label alone is insufficient.
    capture = json.loads((ref / "capture.json").read_text())
    capture.update(map_render_verified=True, loaded_map_images=10)
    save_json(ref / "capture.json", capture)
    result = pilot.preflight(study)
    assert result["reference_image_ready"]
    assert not result["simulation_ready"]
    assert not result["numeric_reference_raster_available"]
    assert any("scientific-audit" in item for item in result["blockers"])


@pytest.mark.parametrize(
    "audit",
    [
        None,
        [],
        {"vertical_temporal_references": None},
        {"vertical_temporal_references": {"resolved": True, "evidence": None}},
    ],
)
def test_incomplete_scientific_audit_remains_blocked(tmp_path, source_case, audit):
    source, data, template = source_case
    study = pilot.initialize(tmp_path / "study", source, data, template)
    save_json(study / "scientific-audit.json", audit)
    result = pilot.preflight(study)
    assert any(
        "Unresolved scientific audit: vertical_temporal_references" in p
        for p in result["blockers"]
    )
    assert not result["simulation_ready"]


def test_scenario_change_cannot_reuse_the_reference(tmp_path, source_case):
    source, data, template = source_case
    study = pilot.initialize(tmp_path / "study", source, data, template)
    c = json.loads((study / "config.json").read_text())
    c["scenario"]["ssp"] = "ssp245"
    save_json(study / "config.json", c)
    result = pilot.preflight(study)
    assert (
        "Model scenario differs from the frozen Climate Central reference"
        in result["blockers"]
    )
    assert not result["simulation_ready"]


def test_reference_scenario_matches_study():
    from urllib.parse import parse_qs, urlparse

    params = parse_qs(urlparse(pilot.reference_url()).query)
    assert params["pathway"] == ["ssp5rcp85"]
    assert params["forecast_year"] == ["2050"]
    assert params["percentile"] == ["p50"]
    assert params["return_level"] == ["return_level_100"]
    assert params["contiguous"] == ["true"]
