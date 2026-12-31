"""Guard against interpreting newly registered sites as dry or fully archived."""
import json

import pandas as pd
import pytest

from early_warning import build_page, fetch_forecasts, live
from early_warning.sites import Site


T0 = pd.Timestamp("2024-11-01", tz="UTC")


@pytest.mark.parametrize("rain", [65.0, float("nan"), 1000.0])
def test_releases_keep_missing_site_values_null(monkeypatch, rain):
    windows = pd.DataFrame({"run_time": [T0], "site_id": ["A"],
                            "window_end": [T0 + pd.Timedelta(hours=24)], "rain_mm_24h": [rain]})
    runs = pd.DataFrame({"run_time": [T0], "available_time": [T0 + pd.Timedelta(hours=8)]})
    monkeypatch.setattr(build_page, "_read", lambda name: windows.copy() if name == "forecast_windows" else runs.copy())
    releases, steps, _ = build_page.build_releases(["A", "B"])
    assert steps == [24]
    assert releases[0]["curves"]["B"] == [None]
    assert releases[0]["curves"]["A"] == [None if pd.isna(rain) else rain]


def test_observed_source_missing_site_has_no_invented_location(monkeypatch):
    windows = pd.DataFrame({"site_id": ["A"], "window_end": [T0], "rain_mm_24h": [70.0]})
    intervals = pd.DataFrame({"site_id": ["A"], "grid_dist_km": [4.5], "station_name": ["Test station"]})
    monkeypatch.setattr(build_page, "_read", lambda name: windows if "windows" in name else intervals)
    observed, metadata = build_page.build_observed(["gsod"], ["A", "B"], {})
    assert observed["gsod"]["B"] == []
    assert metadata[0]["where"]["B"] == {"place": "Data not yet loaded", "km": None, "available": False}
    assert metadata[0]["where"]["A"]["available"] is True


def test_releases_with_no_forecast_rows_do_not_invent_rain(monkeypatch):
    windows = pd.DataFrame({"run_time": [T0], "site_id": ["A"],
                            "window_end": [T0 + pd.Timedelta(hours=24)], "rain_mm_24h": [70.0]}).iloc[:0]
    runs = pd.DataFrame({"run_time": [T0], "available_time": [T0 + pd.Timedelta(hours=8)]})
    monkeypatch.setattr(build_page, "_read", lambda name: windows.copy() if name == "forecast_windows" else runs.copy())
    releases, steps, _ = build_page.build_releases(["A"])
    assert steps == [] and releases[0]["curves"]["A"] == []


def test_saved_live_snapshot_adds_pending_registered_site_without_mutating_file(monkeypatch, tmp_path):
    snapshot = {"sites": [], "latest_run_available": T0.isoformat(), "generated_at": T0.isoformat()}
    path = tmp_path / "status.json"
    path.write_text(json.dumps(snapshot))
    monkeypatch.setattr(build_page, "LIVE_DIR", tmp_path)
    monkeypatch.setattr(build_page, "load_sites", lambda: [Site("B", "New site", "State", 13.0, 80.0)])
    result = build_page.build_live()
    assert result["sites"][0]["status"] == "Forecast data not yet loaded"
    assert result["sites"][0]["peak_mm_24h"] is None
    assert json.loads(path.read_text()) == snapshot


def test_live_missing_site_does_not_report_zero_rain_or_crash(monkeypatch, tmp_path):
    runs = pd.DataFrame({"run_time": [T0], "available_time": [T0 + pd.Timedelta(hours=8)]})
    windows = pd.DataFrame({"site_id": ["A"], "run_time": [T0],
                            "window_start": [T0 + pd.Timedelta(hours=24)],
                            "window_end": [T0 + pd.Timedelta(hours=48)], "rain_mm_24h": [80.0]})

    def load(model, *_args):
        if model == "ifs_ens":
            raise FileNotFoundError("no ensemble")
        return pd.DataFrame({"run_time": [T0]})

    monkeypatch.setattr(live, "load_forecast", load)
    monkeypatch.setattr(live, "run_availability", lambda _frame: runs)
    monkeypatch.setattr(live, "forecast_rolling_24h", lambda _frame: windows)
    monkeypatch.setattr(live, "replay", lambda *_args, **_kwargs: ([], pd.DataFrame()))
    monkeypatch.setattr(live, "LIVE_DIR", tmp_path)
    monkeypatch.setattr(live, "load_sites", lambda: [Site(s, s, "State", 13.0, 80.0) for s in ["A", "B"]])
    result = live.build_status(T0 + pd.Timedelta(hours=9), 4, 65.0, 10)
    sites = {s["site_id"]: s for s in result["sites"]}
    assert sites["A"]["peak_mm_24h"] == 80.0
    assert sites["B"]["status"] == "Forecast data not yet loaded"
    assert sites["B"]["peak_mm_24h"] is None


def test_existing_run_missing_registered_site_blocks_implicit_download(monkeypatch, tmp_path):
    monkeypatch.setattr(fetch_forecasts, "FORECAST_DIR", tmp_path)
    path = fetch_forecasts.run_path("oper", T0)
    path.parent.mkdir(parents=True)
    pd.DataFrame({"site_id": ["A", "A"]}).to_parquet(path, index=False)
    assert fetch_forecasts.missing_archive_sites(path, {"A", "B"}) == {"B"}
    monkeypatch.setattr(fetch_forecasts, "load_sites", lambda: [Site(s, s, "State", 13.0, 80.0) for s in ["A", "B"]])
    with pytest.raises(SystemExit) as error:
        fetch_forecasts.main(["--stream", "oper", "--start", "2024-11-01", "--end", "2024-11-01", "--hours", "0"])
    assert error.value.code == 2
