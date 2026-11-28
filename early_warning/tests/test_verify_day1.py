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
