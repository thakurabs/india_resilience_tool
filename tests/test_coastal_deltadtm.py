"""Bounded remote ZIP acquisition must never download whole continental archives."""
# ruff: noqa: E402 -- optional dependency guards precede imports.

import io
import re
import zipfile

import pytest

pytest.importorskip("hydromt_sfincs")
from tools.coastal import deltadtm


class Response(io.BytesIO):
    """Small fake HTTP response; no live network in tests."""

    def __init__(self, data, start, stop, total, status=206, etag="fixed"):
        super().__init__(data)
        self.status = status
        self.headers = {"Content-Range": f"bytes {start}-{stop}/{total}", "ETag": etag}


def server(monkeypatch, payload, status=206):
    def open_url(request, timeout):
        start, stop = map(
            int, re.fullmatch(r"bytes=(\d+)-(\d+)", request.headers["Range"]).groups()
        )
        return Response(payload[start : stop + 1], start, stop, len(payload), status)

    monkeypatch.setattr(deltadtm.urllib.request, "urlopen", open_url)


def test_extract_only_requested_member_crc_and_byte_budget(tmp_path, monkeypatch):
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("Asia/DeltaDTM_v1_1_N20E086.tif", b"terrain")
        z.writestr("Asia/DeltaDTM_v1_1_N21E086.tif", b"other")
    payload = stream.getvalue()
    server(monkeypatch, payload)
    reader = deltadtm.RangeReader("https://source.test/a.zip", len(payload))
    output = tmp_path / "native.tif"
    receipt = deltadtm.extract_tile(reader, "N20E086", output)
    assert output.read_bytes() == b"terrain"
    assert receipt["member"] == "Asia/DeltaDTM_v1_1_N20E086.tif"
    assert receipt["etag"] == "fixed"
    assert receipt["bytes_transferred"] < 1000
    with pytest.raises(FileExistsError):
        deltadtm.extract_tile(reader, "N20E086", output)
    with pytest.raises(ValueError, match="found"):
        deltadtm.extract_tile(reader, "N00E000", tmp_path / "absent.tif")


def test_ignored_ranges_rejected_before_body_read(monkeypatch):
    class NoRead(Response):
        def read(self, size=-1):
            raise AssertionError("Must not read a full-archive response")

    monkeypatch.setattr(
        deltadtm.urllib.request,
        "urlopen",
        lambda req, timeout: NoRead(b"", 0, 0, 17_000_000_000, 200),
    )
    with pytest.raises(ValueError, match="exact ZIP byte range"):
        deltadtm.RangeReader("https://source.test/a.zip", 17_000_000_000).read(22)


def test_truncation_archive_mutation_and_oversized_request_rejected(monkeypatch):
    reader = deltadtm.RangeReader("https://source.test/a.zip", 100, budget=22)
    with pytest.raises(ValueError, match="budget"):
        reader.read(23)
    monkeypatch.setattr(
        deltadtm.urllib.request,
        "urlopen",
        lambda req, timeout: Response(b"x", 0, 21, 100),
    )
    with pytest.raises(ValueError, match="Truncated"):
        reader.read(22)
    reader.etag = "original"
    monkeypatch.setattr(
        deltadtm.urllib.request,
        "urlopen",
        lambda req, timeout: Response(b"x" * 22, 0, 21, 100, etag="changed"),
    )
    with pytest.raises(ValueError, match="archive changed"):
        reader.read(22)
    with pytest.raises(ValueError):
        reader.seek(-101, 2)


def test_invalid_tile_and_empty_archive(tmp_path):
    reader = deltadtm.RangeReader("https://source.test/a.zip", 22)
    with pytest.raises(ValueError, match="tile ID"):
        deltadtm.extract_tile(reader, "../escape", tmp_path / "bad.tif")
    reader.seek(22)
    assert reader.read() == b""


def test_provider_reference_is_explicit_and_unrelated_geographic_rasters_rejected(
    tmp_path,
):
    import rasterio
    import numpy as np
    from rasterio.transform import from_origin

    path = tmp_path / "native.tif"
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=1,
        height=1,
        count=1,
        dtype="float32",
        crs="EPSG:4326",
        transform=from_origin(86, 21, 0.001, 0.001),
    ) as d:
        d.write(np.ones((1, 1), dtype="float32"), 1)
    with rasterio.open(path) as d:
        with pytest.raises(ValueError, match="official DeltaDTM identity"):
            deltadtm.vertical_reference(d)
    with rasterio.open(path, "r+") as d:
        d.update_tags(TIFFTAG_DOCUMENTNAME="DeltaDTM v1.1.1. doi 10.4121/21997565")
    with rasterio.open(path) as d:
        metadata = deltadtm.vertical_reference(d)
        assert "only EPSG:4326" in metadata["reference_evidence"]
        assert metadata["vertical_reference"] == "EGM2008"
