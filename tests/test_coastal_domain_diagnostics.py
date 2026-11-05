"""Domain comparisons must preserve core geometry and distinguish missing support."""
# ruff: noqa: E402 -- optional dependency guards precede imports.

import io
import re
import json

import pytest

np = pytest.importorskip("numpy")
rasterio = pytest.importorskip("rasterio")
netCDF4 = pytest.importorskip("netCDF4")
pytest.importorskip("hydromt_sfincs")
from rasterio.transform import from_origin
from tools.coastal import domain_diagnostics as domain, domain_sources as acquisition


def profiles():
    return (
        dict(
            width=2,
            height=2,
            crs="EPSG:32645",
            transform=from_origin(400200, 2299800, 200, 200),
        ),
        dict(
            width=4,
            height=4,
            crs="EPSG:32645",
            transform=from_origin(400000, 2300000, 200, 200),
        ),
    )


def test_exact_core_embedding_including_nan_and_unchanged_outer_cells():
    inner, outer = profiles()
    core = np.array([[1.0, np.nan], [-2.0, 0.0]])
    surface = np.full((4, 4), 7.0)
    result = domain.freeze_core(surface, core, inner, outer)
    np.testing.assert_array_equal(result[1:3, 1:3], core)
    assert (result[0] == 7).all() and (result[-1] == 7).all()
    assert (surface == 7).all()


@pytest.mark.parametrize(
    "change",
    [
        {"crs": "EPSG:3857"},
        {"width": 5},
        {"height": 5},
        {"transform": from_origin(400201, 2299800, 200, 200)},
        {"transform": from_origin(400200, 2299800, 100, 100)},
        {"transform": from_origin(399800, 2299800, 200, 200)},
    ],
)
def test_shifted_or_incompatible_domains_rejected(change):
    inner, outer = profiles()
    with pytest.raises(ValueError, match="aligned lattice"):
        domain.aligned_window({**inner, **change}, outer)


def test_missing_support_cannot_be_counted_as_domain_flood_change():
    before = np.array([[0.2, np.nan, 0.0]])
    after = np.array([[0.2, 1.0, 0.0]])
    result = domain.compare_domains(before, after, np.ones((1, 3)), 0.1, 5, 0.15)
    assert result["wet_area_change_m2"] == 1
    assert result["gained_support_after_wet_m2"] == 1
    assert result["common_wet_area_change_pct"] == 0
    assert result["wet_union_p90_absolute_depth_change_m"] == 0
    assert result["numerical_screen_met"]


def test_area_and_weighted_depth_screens_are_independent():
    a = np.array([[0.2, 0.0]])
    b = np.array([[0.2, 0.1]])
    result = domain.compare_domains(a, b, np.array([[1.0, 2.0]]), 0.1, 5, 0.15)
    assert result["common_wet_area_change_pct"] == 200
    assert result["wet_union_p90_absolute_depth_change_m"] == pytest.approx(0.1)
    assert not result["numerical_screen_met"]
    result = domain.compare_domains(
        np.array([[1.0, 1.0]]),
        np.array([[1.1, 2.0]]),
        np.array([[100.0, 1.0]]),
        0.1,
        5,
        0.15,
    )
    assert result[
        "numerical_screen_met"
    ]  # weighted p90 is 0.1, not the unweighted large error


def test_nan_empty_single_extreme_and_invalid_comparisons():
    a = np.array([[np.nan]])
    result = domain.compare_domains(a, a, np.ones((1, 1)), 0.1, 5, 0.15)
    assert result["common_wet_area_change_pct"] is None
    assert not result["numerical_screen_met"]
    result = domain.compare_domains(
        np.array([[0.0]]), np.array([[1e6]]), np.ones((1, 1)), 0.1, 5, 0.15
    )
    assert not result["numerical_screen_met"]
    for before, after, weight in (
        (np.array([[]]), np.array([[]]), np.array([[]])),
        (np.array([[0.0]]), np.array([[np.inf]]), np.ones((1, 1))),
    ):
        with pytest.raises(ValueError):
            domain.compare_domains(before, after, weight, 0.1, 5, 0.15)


@pytest.mark.parametrize(
    "bounds",
    [
        [0, 0, 180, 90],
        [86.1, 20.1, 86.9, 20.9],
        [86.5, 20.5, 86.4, 20.6],
        [86.4, np.nan, 86.8, 20.8],
        [],
    ],
)
def test_global_invalid_acquisition_bounds_are_rejected(bounds):
    with pytest.raises(ValueError):
        acquisition.validate_bounds(bounds)


def test_page_cache_reuses_ranges_across_handles_without_inflating_budget():
    class Source(io.BytesIO):
        def __init__(self):
            super().__init__(b"abcdefgh" * 20000)
            self.size, self.budget, self.transferred = 160000, 65536, 0

        def read(self, size=-1):
            if size > self.budget - self.transferred:
                raise ValueError("budget exceeded")
            data = super().read(size)
            self.transferred += len(data)
            return data

    source, cache = Source(), {}
    a = acquisition.CachedRasterReader(source, cache)
    assert a.read(8) == b"abcdefgh"
    assert source.transferred == 65536
    b = acquisition.CachedRasterReader(source, cache)
    b.seek(8)
    assert b.read(8) == b"abcdefgh"
    assert source.transferred == 65536
    b.seek(65536)
    with pytest.raises(ValueError, match="budget"):
        b.read(1)


def test_native_netcdf_subset_decodes_packing_once(tmp_path):
    source, target = tmp_path / "source.nc", tmp_path / "subset.nc"
    with netCDF4.Dataset(source, "w") as d:
        d.createDimension("lat", 5)
        d.createDimension("lon", 5)
        d.createVariable("lat", "f8", ("lat",))[:] = np.linspace(20.1, 20.5, 5)
        d.createVariable("lon", "f8", ("lon",))[:] = np.linspace(86.1, 86.5, 5)
        v = d.createVariable("height", "i2", ("lon", "lat"))
        v.scale_factor, v.add_offset, v.units = 0.001, 1.0, "m"
        v[:] = np.full((5, 5), 2.5)
    with netCDF4.Dataset(source) as d:
        receipt = acquisition.subset_netcdf(
            d, "height", [86.15, 20.15, 86.45, 20.45], target
        )
    assert receipt["shape"] == [3, 3]
    with netCDF4.Dataset(target) as d:
        np.testing.assert_allclose(d["height"][:], 2.5)
        assert "scale_factor" not in d["height"].ncattrs()


@pytest.mark.parametrize("value", [np.nan, np.inf])
def test_native_nonfinite_values_rejected_before_writing(tmp_path, value):
    source, target = tmp_path / "source.nc", tmp_path / "bad.nc"
    with netCDF4.Dataset(source, "w") as d:
        for key, data in (("lat", [20.2, 20.3]), ("lon", [86.2, 86.3])):
            d.createDimension(key, 2)
            d.createVariable(key, "f8", (key,))[:] = data
        d.createVariable("height", "f8", ("lat", "lon"))[:] = value
    with netCDF4.Dataset(source) as d:
        with pytest.raises(ValueError, match="nonfinite"):
            acquisition.subset_netcdf(d, "height", [86.1, 20.1, 86.4, 20.4], target)
    assert not target.exists()


def test_resume_normalizes_mapping_keys_and_rejects_changed_parents_and_cases(
    tmp_path, monkeypatch
):
    from tools.coastal import pipeline

    spec_path, native_path = tmp_path / "spec.yml", tmp_path / "native.json"
    parent_path, case_path = tmp_path / "parent.json", tmp_path / "case.json"
    for p in (spec_path, native_path, parent_path, case_path):
        p.write_text("{}")
    spec = {
        "work_dir": str(tmp_path),
        "_spec_path": str(spec_path),
        "native_sources": str(native_path),
        "mapping": {10: 0.12},
        "conditions": {"source": {"config": str(parent_path)}},
    }

    def identity(c):
        return {"sha": pipeline.digest(c["path"])}

    monkeypatch.setattr(domain, "_native_spec", lambda s: ({}, {}))
    monkeypatch.setattr(domain, "_verified_case", lambda p: ({"path": p}, {}))
    monkeypatch.setattr(pipeline, "load_config", lambda p: {"path": p})
    monkeypatch.setattr(pipeline, "_identity", identity)
    manifest = {
        "specification": spec,
        "spec_sha256": pipeline.digest(spec_path),
        "native_manifest_sha256": pipeline.digest(native_path),
        "source_identities": {"source": identity({"path": parent_path})},
        "case_identities": {str(case_path): identity({"path": case_path})},
        "control_checks": {"core": True},
    }
    (tmp_path / "experiment.json").write_text(json.dumps(manifest))
    assert domain._manifest(spec)["specification"]["mapping"] == {"10": 0.12}
    case_path.write_text('{"changed":true}')
    with pytest.raises(ValueError, match="Expanded model inputs changed"):
        domain._manifest(spec)
    case_path.write_text("{}")
    parent_path.write_text('{"changed":true}')
    with pytest.raises(ValueError, match="Domain parent changed"):
        domain._manifest(spec)
    parent_path.write_text("{}")
    native_path.write_text('{"changed":true}')
    with pytest.raises(ValueError, match="Native source manifest changed"):
        domain._manifest(spec)


def test_rejected_output_does_not_prevent_independent_remaining_case(
    tmp_path, monkeypatch
):
    from tools.coastal import pipeline

    configs = {}
    for name in ("invalid", "valid"):
        directory = tmp_path / name
        work = directory / "run"
        work.mkdir(parents=True)
        (work / "prepared.json").write_text("{}")
        (work / "executed.json").write_text('{"outputs":{}}')
        path = directory / "config.json"
        path.write_text("{}")
        configs[str(path)] = {"work_dir": str(work)}
    (tmp_path / "experiment.json").write_text("{}")
    monkeypatch.setattr(domain, "_manifest", lambda spec: {"configs": list(configs)})
    monkeypatch.setattr(pipeline, "load_config", lambda path: configs[str(path)])
    monkeypatch.setattr(pipeline, "_prepared", lambda c: (c["work_dir"], {}))
    monkeypatch.setattr(pipeline, "_verify_artifacts", lambda root, items: None)
    monkeypatch.setattr(domain, "_verified_case", lambda p: ({}, {}))
    monkeypatch.setattr(
        domain, "raw_depth_diagnostic", lambda c: {"minimum_depth_m": -0.197}
    )
    calls = []

    def postprocess(c):
        calls.append(c["work_dir"])
        if "invalid" in c["work_dir"]:
            raise ValueError("Invalid time-series depths on active land")

    monkeypatch.setattr(pipeline, "postprocess", postprocess)
    with pytest.raises(RuntimeError, match="One or more domain cases rejected"):
        domain.execute(
            {"work_dir": str(tmp_path), "parent": {"solver_root": str(tmp_path)}}
        )
    assert len(calls) == 2
    status = json.loads((tmp_path / "run_status.json").read_text())
    assert not status["all_planned_outputs_accepted"]
    assert status["cases"]["invalid"]["status"] == "OUTPUTS_REJECTED"
    assert status["cases"]["valid"]["status"] == "OUTPUTS_VERIFIED"
    assert status["cases"]["invalid"]["depth_diagnostic"]["minimum_depth_m"] == -0.197


def test_native_raster_crop_uses_bounded_ranges_and_preserves_coordinates(
    tmp_path, monkeypatch
):
    from tools.coastal import deltadtm

    source = tmp_path / "source.tif"
    with rasterio.open(
        source,
        "w",
        driver="GTiff",
        width=10,
        height=10,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(86, 21, 0.1, 0.1),
        nodata=-9999,
    ) as d:
        d.write(np.arange(100, dtype="float32").reshape(10, 10), 1)
    payload = source.read_bytes()

    class Response(io.BytesIO):
        def __init__(self, start, stop):
            super().__init__(payload[start : stop + 1])
            self.status = 206
            self.headers = {
                "Content-Range": f"bytes {start}-{stop}/{len(payload)}",
                "ETag": "fixed",
            }

    def open_url(request, timeout):
        start, stop = map(
            int, re.fullmatch(r"bytes=(\d+)-(\d+)", request.headers["Range"]).groups()
        )
        return Response(start, stop)

    monkeypatch.setattr(deltadtm.urllib.request, "urlopen", open_url)
    target = tmp_path / "crop.tif"
    receipt = acquisition.crop_raster(
        "https://source.test/native.tif", [86.3, 20.3, 86.7, 20.7], target
    )
    assert receipt["range_bytes_received"] > 0
    with rasterio.open(target) as d:
        assert d.bounds.left <= 86.3 and d.bounds.right >= 86.7
        assert d.bounds.bottom <= 20.3 and d.bounds.top >= 20.7
        assert d.crs.to_epsg() == 4326
    with pytest.raises(FileExistsError):
        acquisition.crop_raster(
            "https://source.test/native.tif", [86.3, 20.3, 86.7, 20.7], target
        )
