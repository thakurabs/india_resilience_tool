"""Guards for CHG-1046: Ask IRT reads data only through ``assistant/sources.py``."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pandas as pd
import pytest

from india_resilience_tool.assistant.data import BundleReader
from india_resilience_tool.assistant.sources import resolve_sources

SLUG = "txge35_extreme_heat_days"
ASSISTANT = Path(__file__).resolve().parents[1] / "india_resilience_tool" / "assistant"


def _bundle(root: Path, states: list[str], geometry: list[str] | None) -> Path:
    folder = root / "metrics" / SLUG / "masters" / "admin" / "district"
    folder.mkdir(parents=True)
    for state in states:
        pd.DataFrame({"district_key": [f"{state.lower()}|a"]}).to_parquet(folder / f"state={state}.parquet")
    if geometry is not None:
        geo = root / "geometry" / "admin" / "district"
        geo.mkdir(parents=True)
        for state in geometry:
            (geo / f"state={state}.geojson").write_text("{}")
    return root


def test_a_state_file_outside_the_published_geometry_is_ignored_and_reported(tmp_path: Path) -> None:
    sources = resolve_sources(_bundle(tmp_path, ["Alpha", "Old Name"], geometry=["Alpha"]), tmp_path / "none")
    assert BundleReader(sources).states(SLUG) == ["Alpha"]
    assert sources.describe()["ignored_files"] == [f"{SLUG}/masters/district/state=Old Name.parquet"]
    assert "Ignored files" in sources.report(1)


def test_without_geometry_the_metric_files_define_the_states_and_the_report_says_so(tmp_path: Path) -> None:
    sources = resolve_sources(_bundle(tmp_path, ["Alpha", "Beta"], geometry=None), tmp_path / "none")
    assert sources.states(SLUG) == ["Alpha", "Beta"]
    assert sources.describe()["state_list"] == "metric files (no geometry found)"


def test_the_report_says_when_daily_series_are_not_installed(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("IRT_ASSISTANT_DAILY_DIR", raising=False)
    sources = resolve_sources(_bundle(tmp_path, ["Alpha"], geometry=None))
    assert not sources.daily_installed
    assert "daily series: not installed" in sources.report(1) and "IRT_ASSISTANT_DAILY_DIR" in sources.report(1)


def test_a_missing_bundle_fails_loudly(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="No published bundle"):
        resolve_sources(tmp_path / "missing")


def test_a_district_without_an_area_stops_a_state_average(tmp_path: Path) -> None:
    # CHG-1328: a whole state is weighted by district areas; a district without one would be left out of it unseen.
    sources = resolve_sources(_bundle(tmp_path, ["Alpha"], geometry=["Alpha"]), tmp_path / "none")
    path = tmp_path / "geometry" / "admin" / "district" / "state=Alpha.geojson"
    path.write_text(json.dumps({"features": [{"properties": {"district_key": "alpha|a", "area_m2": 2.5e9}}]}))
    assert sources.district_areas("Alpha") == {"alpha|a": 2.5e9}
    for area in (None, 0, float("nan")):
        path.write_text(json.dumps({"features": [{"properties": {"district_key": "alpha|a", "area_m2": area}}]}))
        with pytest.raises(ValueError, match="area_m2"):
            sources.district_areas("Alpha")


def test_no_assistant_module_builds_data_paths_outside_sources() -> None:
    # Directory listings, bundle-root resolution and metric path layout live only in sources.py.
    forbidden = re.compile(r"\.glob\(|resolve_optimized_bundle_root|IRT_ASSISTANT_DAILY_DIR|IRT_PROCESSED_OPTIMISED_ROOT"
                           r"|[\"']metrics[\"']\s*/|/\s*[\"']metrics[\"']|[\"']admin[\"']\s*/")
    offenders = [f"{path.name}:{number}" for path in sorted(ASSISTANT.glob("*.py")) if path.name != "sources.py"
                 for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
                 if forbidden.search(line) and not line.lstrip().startswith("#")]
    assert offenders == []
