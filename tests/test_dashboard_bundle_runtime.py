"""
Tests for dashboard bundle visibility in app.dashboard_bundle_runtime.

CHG-0755: a Thematic/Sector-wise domain is listed when any of its member
metrics has admin masters; its composite master is no longer consulted.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from india_resilience_tool.app.dashboard_bundle_runtime import dashboard_bundle_is_valid_for_level
from india_resilience_tool.config.metrics_registry import get_metrics_for_domain


def _write_master(data_dir: Path, slug: str, *, level: str, state: str = "Kerala") -> None:
    path = data_dir / "processed_optimised" / "metrics" / slug / "masters" / "admin" / level / f"state={state}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"")


@pytest.fixture(autouse=True)
def _isolate_roots(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("IRT_PROCESSED_OPTIMISED_ROOT", raising=False)
    monkeypatch.delenv("IRT_PROCESSED_ROOT", raising=False)
    dashboard_bundle_is_valid_for_level.clear()


def test_bundle_is_valid_from_member_metric_without_composite(tmp_path: Path) -> None:
    member = next(
        slug
        for slug in get_metrics_for_domain("Heat Risk", spatial_family="admin", level="district")
        if not slug.startswith("composite_")
    )
    _write_master(tmp_path, member, level="district")

    assert dashboard_bundle_is_valid_for_level("Heat Risk", level="district", data_dir=tmp_path)
    assert not (tmp_path / "processed_optimised" / "metrics" / "composite_heat_risk").exists()


def test_bundle_is_invalid_when_only_its_composite_exists(tmp_path: Path) -> None:
    _write_master(tmp_path, "composite_heat_risk", level="district")

    assert not dashboard_bundle_is_valid_for_level("Heat Risk", level="district", data_dir=tmp_path)


def test_bundle_validity_is_level_specific(tmp_path: Path) -> None:
    member = next(
        slug
        for slug in get_metrics_for_domain("Heat Risk", spatial_family="admin", level="district")
        if not slug.startswith("composite_")
    )
    _write_master(tmp_path, member, level="district")

    assert not dashboard_bundle_is_valid_for_level("Heat Risk", level="block", data_dir=tmp_path)
