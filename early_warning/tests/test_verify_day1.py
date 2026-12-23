"""Private day-1 check (CHG-1036): IMD grid lookup, METAR day summary, rain verdicts, due days. No network."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from early_warning import verify_day1 as v


def test_imd_grid_rejects_unpublished_files_and_reads_the_site_cell(tmp_path):
    assert v.imd_grid(pd.Timestamp("2026-11-27"), tmp_path, fetch=lambda d: b"") is None
    g = np.full(v.IMD_SHAPE, -999.0, dtype="<f4")
    i, j = round((17.6 - 6.5) / 0.25), round((78.4 - 66.5) / 0.25)
    g[i, j] = 3.7
    grid = v.imd_grid(pd.Timestamp("2026-11-27"), tmp_path, fetch=lambda d: g.tobytes())
    assert v.imd_at(grid, 17.6, 78.4) == np.float32(3.7) and np.isnan(v.imd_at(grid, 13.0, 80.0))
    assert (tmp_path / "20261127.bin").exists()   # cached; the next call does not download


def test_rain_verdicts():
    assert v.rain_verdict(0.7, 4.0) == "hit" and v.rain_verdict(0.7, 0.5) == "false alarm"
    assert v.rain_verdict(0.1, 12.0) == "missed rain" and v.rain_verdict(0.1, 0.0) == "correct dry"
    assert v.rain_verdict(0.3, 3.0) == "possible, rained" and v.rain_verdict(0.3, float("nan")) == "no observation"


def test_metar_day_summarises_the_ist_day_and_daytime_sky():
    day = pd.Timestamp("2026-11-26T00:00Z")
    def rec(h, temp, dewp, wspd, cover, gust=None):
        return {"obsTime": int((day + pd.Timedelta(hours=h)).timestamp()), "temp": temp, "dewp": dewp, "wspd": wspd,
                "wgst": gust, "clouds": [{"cover": cover}] if cover else []}
    reports = [rec(-1, 40, 0, 50, "OVC"), rec(1, 20, 15, 5, "SCT"), rec(6, 30, 18, 10, "BKN", gust=20),
               rec(9, 31, 18, 10, "OVC"), rec(22, 22, 16, 0, None), rec(24, 10, 0, 50, "OVC")]
    d = v.metar_day(reports, day)
    assert d["metar_n"] == 4 and d["obs_tmax"] == 31 and d["obs_tmin"] == 20   # outside-the-day reports ignored
    assert d["obs_wind"] == pytest.approx(6.25 * v.KT_TO_KMH) and d["obs_gust"] == pytest.approx(20 * v.KT_TO_KMH)
    assert d["obs_cloud"] == pytest.approx((6 + 8) / 2 / 8 * 100)   # daytime (03-12 UTC) only: BKN and OVC
    assert v.metar_day([], day) == {"metar_n": 0}


def test_issued_run_and_due_days():
    assert v.issued_run(pd.Timestamp("2026-11-29")) == "2026112812"
    due = v.due_days(pd.Timestamp("2026-11-30"), {"2026-11-27"}, back=4)
    assert [f"{d:%Y-%m-%d}" for d in due] == ["2026-11-26", "2026-11-28", "2026-11-29"]


def test_amount_flag_catches_rain_well_beyond_the_forecast():
    """Regression guard: Bargur 27 Nov 2026, forecast 2-5 mm (p90 7.1), IMD 21.8 mm."""
    assert v.amount_flag(21.8, 7.1, 4.8) == "5× more than forecast"
    assert v.amount_flag(9.0, 3.0, 2.0) == ""             # under 10 mm: not flagged
    assert v.amount_flag(12.0, 15.0, 8.0) == ""           # inside the forecast spread
    assert v.amount_flag(float("nan"), 3.0, 2.0) == "" and v.amount_flag(15.0, 0.2, 0.1) == "30× more than forecast"


def test_imd_network_error_is_retried_then_treated_as_not_yet(tmp_path):
    """CHG-1059 regression guard: a DNS failure on 1 Dec 2026 (21:01 IST) stopped the whole check."""
    import requests
    calls, pauses = [], []

    def down(d):
        calls.append(d)
        raise requests.ConnectionError("Failed to resolve 'imdpune.gov.in'")
    assert v.imd_grid(pd.Timestamp("2026-12-01"), tmp_path, fetch=down, sleep=pauses.append) is None
    assert len(calls) == v.IMD_ATTEMPTS and pauses == list(v.IMD_PAUSE_S)[:v.IMD_ATTEMPTS - 1]
    assert not any(tmp_path.iterdir())                      # nothing cached: the day stays due
    good = np.zeros(v.IMD_SHAPE, dtype="<f4").tobytes()
    flaky = iter([requests.Timeout("slow"), good])
    def once(d):
        x = next(flaky)
        if isinstance(x, Exception):
            raise x
        return x
    assert v.imd_grid(pd.Timestamp("2026-12-02"), tmp_path, fetch=once, sleep=lambda s: None) is not None


def test_airport_list_failure_leaves_a_rain_only_check():
    def down():
        raise ValueError("no JSON")
    assert v.airports(get=down) == []
    assert v.airports(get=lambda: None) == []


def test_one_failing_day_does_not_stop_the_others(monkeypatch, tmp_path):
    """CHG-1059: each day is checked and sent on its own; an error leaves only that day due."""
    import types
    days = [pd.Timestamp("2026-11-30"), pd.Timestamp("2026-12-01")]
    monkeypatch.setattr(v, "_state", lambda: (set(), pd.DataFrame()))
    monkeypatch.setattr(v, "due_days", lambda today, checked: days)
    monkeypatch.setattr(v, "issued_run", lambda d: "X")
    monkeypatch.setattr(v, "FORECAST_UNITS_DIR", tmp_path)
    (tmp_path / "model=ifs_oper_sfc").mkdir()
    (tmp_path / "model=ifs_oper_sfc" / "run=X.parquet").write_bytes(b"")
    monkeypatch.setattr(v, "airports", lambda: [])
    import early_warning.sites as sites
    monkeypatch.setattr(sites, "load_units", lambda: [])
    done = []
    def one(d, units, stations, checked, history, args):
        if d == days[0]:
            raise RuntimeError("report failed")
        done.append(d)
        return checked | {f"{d:%Y-%m-%d}"}, history
    monkeypatch.setattr(v, "_check_and_send", one)
    assert v.main(["--apply"]) == 0 and done == [days[1]]


def _report_rows() -> pd.DataFrame:
    base = dict(run="2026121712", day="2026-12-18", fc_win_low=0.0, fc_win_high=0.0, fc_win_possible=0.0,
                fc_win_max=0.0, amount_flag="", airport=np.nan, fc_tmax=30.0, obs_tmax=np.nan, fc_tmin=20.0,
                obs_tmin=np.nan, fc_rh=60.0, obs_rh=np.nan, fc_wind=8.0, obs_wind=np.nan, fc_sky="clear", obs_sky=np.nan)
    return pd.DataFrame([
        {**base, "site": "Alpha", "rain_verdict": "correct dry", "fc_win_chance": 0.0, "obs_rain": 0.0,
         "airport": "Alpha Arpt (VAAA, 10 km)", "obs_tmax": 31.0, "obs_tmin": 20.0, "obs_rh": 58.0, "obs_wind": 9.0,
         "obs_sky": "clear"},
        {**base, "site": "Bravo", "rain_verdict": "missed rain", "fc_win_chance": 0.1, "obs_rain": 24.0,
         "fc_win_high": 2.0, "amount_flag": "12× more than forecast"},
        {**base, "site": "Charlie", "rain_verdict": "correct dry", "fc_win_chance": 0.0, "obs_rain": 0.0,
         "airport": "Charlie Arpt (VCCC, 20 km)", "obs_tmax": 30.0, "obs_tmin": 15.0, "obs_rh": 60.0,
         "obs_wind": 8.0, "obs_sky": "clear"},
        {**base, "site": "Delta", "rain_verdict": "hit", "fc_win_chance": 0.8, "obs_rain": 12.0, "fc_win_high": 15.0},
    ])


def test_report_puts_problems_first_and_lists_the_rest_in_one_line():
    """CHG-1202: only sites with a miss or an error beyond WARN are under 'Needs a look'."""
    res = _report_rows()
    subject, page = v.report_html(pd.Timestamp("2026-12-18"), res, res)
    assert subject == ("Forecast check Fri 18 Dec: 3/4 rain calls right, 2 sites to look at "
                       "(⚠️ 1 much wetter than forecast)")
    look, rest = page.split("Needs a look")[1].split("As forecast (2 sites)")
    assert "Bravo" in look and "Missed rain: forecast dry (10%), 24.0 mm fell." in look
    assert "Much wetter than forecast: forecast 0–2 mm, 24.0 mm fell (12×)." in look
    assert "Charlie" in look and "Low 5° too warm: forecast 20°, airport 15°." in look
    assert "Alpha" not in look and "Delta" not in look           # within limits / rain caught
    assert "Alpha, Delta" in rest and "Rain correctly forecast at: Delta." in rest
    assert "0.5° / 2.5°" in page                                  # average error over the 2 airport sites


def test_report_with_nothing_wrong_and_no_airports_has_no_look_section():
    res = _report_rows()
    res = res[res["site"] == "Delta"]
    subject, page = v.report_html(pd.Timestamp("2026-12-18"), res, res)
    assert subject.endswith("1/1 rain calls right, nothing to look at")
    assert "Needs a look" not in page and "no airport reports for this day" in page
