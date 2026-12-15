"""Current rainfall headlines must describe the exact period plotted."""
import json

import pandas as pd
import pytest

from early_warning import build_page
from early_warning.sites import Site


NOW = pd.Timestamp("2026-11-11T09:00:00Z")
SITE = Site("GUM", "Gummidipoondi", "Tamil Nadu", 13.417504, 80.109967)


def _snapshot(points: list, rain_key: str) -> dict:
    site = {"site_id": "GUM", "site_name": "Gummidipoondi", "state_name": "Tamil Nadu",
            "peak_mm_24h": 999.0, "peak_window_end": (NOW + pd.Timedelta(days=8)).isoformat(),
            rain_key: points}
    result = {"generated_at": NOW.isoformat(), "sites": [site]}
    if rain_key == "ifs":
        result.update(latest_run_available=NOW.isoformat(), latest_ensemble_run=None, threshold_mm_24h=65.0)
        site.update(status="No heavy rain flagged", event=None, ens_median=points, ens_p90=points,
                    ens_members_reaching_any=51)
    else:
        result["run_time"] = NOW.normalize().isoformat()
        site.update(wind=[], gust=[])
    return result


def _load(monkeypatch, tmp_path, snapshot: dict, rain_key: str) -> dict:
    if rain_key == "ifs":
        directory, loader = tmp_path / "live", build_page.build_live
        monkeypatch.setattr(build_page, "LIVE_DIR", directory)
        monkeypatch.setattr(build_page, "load_sites", lambda: [SITE])
    else:
        directory, loader = tmp_path / "gfs", build_page.build_gfs
    directory.mkdir(exist_ok=True)
    path = directory / "status.json"
    path.write_text(json.dumps(snapshot))
    before = path.read_bytes()
    monkeypatch.setattr(build_page, "DATA_DIR", tmp_path)
    result = loader()
    assert path.read_bytes() == before
    return result


@pytest.mark.parametrize("rain_key", ["ifs", "rain"])
def test_saved_headline_excludes_day_eight_and_uses_the_plotted_window(monkeypatch, tmp_path, rain_key):
    points = [[NOW.isoformat(), 500.0],
              [(NOW + pd.Timedelta(days=1)).isoformat(), 2.8],
              [(NOW + pd.Timedelta(days=7)).isoformat(), 1.0],
              [(NOW + pd.Timedelta(days=7, seconds=1)).isoformat(), 999.0]]
    result = _load(monkeypatch, tmp_path, _snapshot(points, rain_key), rain_key)
    site = result["sites"][0]
    assert site["peak_mm_24h"] == 2.8
    assert site["peak_window_end_ms"] == int((NOW + pd.Timedelta(days=1)).timestamp() * 1000)
    assert site["peak_window_start"] == NOW.isoformat()
    assert len(site[rain_key]) == 2
    assert site[rain_key][-1][0] == result["period_end_ms"]
    if rain_key == "ifs":
        assert len(site["ens_median"]) == len(site["ens_p90"]) == 2
        assert site["ens_members_reaching_any"] is None
        assert site["status"] == "No heavy rain flagged"


@pytest.mark.parametrize("rain_key", ["ifs", "rain"])
@pytest.mark.parametrize("values", [[], [None], [float("nan")], [float("inf")], [1000.0]])
def test_empty_missing_and_single_extreme_rainfall_are_not_invented(monkeypatch, tmp_path, rain_key, values):
    points = [[(NOW + pd.Timedelta(days=1)).isoformat(), value] for value in values]
    result = _load(monkeypatch, tmp_path, _snapshot(points, rain_key), rain_key)
    site = result["sites"][0]
    assert site["peak_mm_24h"] == (1000.0 if values == [1000.0] else None)
    if site["peak_mm_24h"] is None:
        assert site["peak_window_end_ms"] is None
        assert site["peak_window_start"] is None
        assert all(value is None for _, value in site[rain_key])


def test_ensemble_exceedances_are_recounted_from_members_in_displayed_period(monkeypatch, tmp_path):
    run = NOW.normalize()
    rows = []
    for member in range(3):
        for step in range(12, 193, 12):
            value = (1000.0 if step >= 180 else 0.0) if member == 0 else (70.0 if step >= 48 else 0.0)
            rows.append({"site_id": "GUM", "model": "ifs_ens", "run_time": run,
                         "member": member, "step_h": step,
                         "tp_mm_since_run_start": float("nan") if member == 2 else value})
    directory = tmp_path / "forecast" / "model=ifs_ens"
    directory.mkdir(parents=True)
    pd.DataFrame(rows).to_parquet(directory / f"run={run:%Y%m%d%H}.parquet", index=False)
    points = [[(NOW + pd.Timedelta(days=1)).isoformat(), 2.8]]
    snapshot = _snapshot(points, "ifs")
    snapshot["latest_ensemble_run"] = run.isoformat()
    result = _load(monkeypatch, tmp_path, snapshot, "ifs")
    site = result["sites"][0]
    assert site["ens_members_assessed"] == 2
    assert site["ens_members_reaching_any"] == 1
    assert site["status"] == "No heavy rain flagged"


def test_missing_raw_ensemble_does_not_reuse_a_count_from_a_longer_horizon(monkeypatch, tmp_path):
    snapshot = _snapshot([[(NOW + pd.Timedelta(days=1)).isoformat(), 2.8]], "ifs")
    snapshot["latest_ensemble_run"] = NOW.normalize().isoformat()
    result = _load(monkeypatch, tmp_path, snapshot, "ifs")
    assert result["sites"][0]["ens_members_reaching_any"] is None
    assert result["sites"][0]["ens_members_assessed"] is None


def test_naive_snapshot_time_is_rejected(monkeypatch, tmp_path):
    snapshot = _snapshot([], "ifs")
    snapshot["generated_at"] = "2026-11-11T09:00:00"
    with pytest.raises(ValueError, match="timezone-aware"):
        _load(monkeypatch, tmp_path, snapshot, "ifs")
