"""Contracts for readable presentations of unchanged historical validation plots."""

from __future__ import annotations

import base64
import hashlib
import json
from xml.etree import ElementTree as ET

import pytest

from tools.docs import build_validation_presentations as presentations

NS = {"svg": "http://www.w3.org/2000/svg"}


def test_presentations_preserve_source_image_bytes_and_identity() -> None:
    """Presentation changes must not replace or fabricate the plotted results."""
    outputs = presentations.build_presentations()
    assert len(outputs) == 4
    for filename, svg in outputs.items():
        root = ET.fromstring(svg)
        metadata = json.loads(root.find("svg:metadata", NS).text)
        image = root.find("svg:defs/svg:image", NS)
        embedded = base64.b64decode(image.attrib["href"].split(",", 1)[1])
        original = (presentations.SOURCE_DIR / metadata["source"]).read_bytes()
        assert embedded == original
        assert hashlib.sha256(embedded).hexdigest() == metadata["source_sha256"]
        assert metadata["plotted_values"] == "unchanged"
        assert (presentations.OUTPUT_DIR / filename).read_text(encoding="utf-8") == svg


def test_taylor_viewports_stay_inside_original_image() -> None:
    for filename, svg in presentations.build_presentations().items():
        if "rx1day" in filename:
            continue
        root = ET.fromstring(svg)
        viewport = root.find("svg:svg", NS)
        x, y, width, height = map(float, viewport.attrib["viewBox"].split())
        assert 0 <= x < x + width <= 2580
        assert 0 <= y < y + height <= 1037
        assert "Model key (23 plotted)" in svg
        assert len(presentations.MODEL_KEY) == 23
        assert "KACE-1-0-G" not in dict(presentations.MODEL_KEY)


def test_source_change_requires_review(tmp_path, monkeypatch) -> None:
    source = presentations.SOURCE_DIR / presentations.TAYLOR_SOURCE
    (tmp_path / source.name).write_bytes(source.read_bytes() + b"changed")
    monkeypatch.setattr(presentations, "SOURCE_DIR", tmp_path)
    with pytest.raises(ValueError, match="source changed"):
        presentations.build_presentations()
