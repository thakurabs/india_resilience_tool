"""Operator delivery report (CHG-1207): delivered table from sent.json, consolidated IWM forecast. No network."""
from __future__ import annotations

import json

import pandas as pd

from early_warning import delivery_report as dr
from early_warning.sites import Site

UNITS = [Site("IWM_A", "Alpha Ltd", "X", 10.0, 78.0, "Alpha", "IWM"),
         Site("IWM_B", "Bravo Ltd", "X", 11.0, 78.0, "Bravo", "IWM"),
         Site("IWM_C", "Charlie Ltd", "X", 12.0, 78.0, "Charlie", "IWM"),
         Site("BMW_D", "Delta Ltd", "X", 13.0, 78.0, "Delta", "BMW")]
CONTACTS = {"IWM_A": ["a1@x.org", "a2@x.org"], "IWM_B": ["b1@x.org", "b2@x.org"], "BMW_D": ["d@x.org"]}


def _days() -> pd.DataFrame:
    rows = []
    for sid in ("IWM_A", "IWM_B", "IWM_C", "BMW_D"):
        for n in range(1, 15):
            rows.append(dict(site_id=sid, day_no=n, outlook=n > 7,
                             day_start=pd.Timestamp("2026-12-19", tz="UTC") + pd.Timedelta(days=n - 1),
                             day_label=f"{(pd.Timestamp('2026-12-19') + pd.Timedelta(days=n - 1)):%a %d %b}",
                             rain_chance=0.6 if (sid, n) == ("IWM_A", 2) else 0.25 if n == 3 else 0.0,
                             rain_low_mm=0.0, rain_high_mm=0.0, tmax_c=31.2, tmin_c=20.4, wbgt_band="Moderate",
                             wind_kmh=7.0, wind_from="NE", gust_kmh=22.0, heavy_class="Heavy" if (sid, n) == ("IWM_A", 2) else None,
                             heavy_tier="nearby" if (sid, n) == ("IWM_A", 2) else None,
                             week_low_mm=1.0, week_high_mm=4.0, wet_days=1))
    return pd.DataFrame(rows)


def _outbox(tmp_path):
    folder = tmp_path / "2026121812"
    folder.mkdir()
    sent = {"IWM_A|a1@x.org": {"utc": "2026-12-18T21:07:08+00:00"},
            "IWM_A|a2@x.org": {"utc": "2026-12-18T21:08:30+00:00"},
            "IWM_A|old@x.org": {"utc": "2026-12-18T21:07:10+00:00"},   # removed from contacts since: still listed
            "IWM_B|b1@x.org": {"utc": "2026-12-18T21:09:00+00:00"},
            "BMW_D|d@x.org": {"utc": "2026-12-18T21:09:02+00:00"}}
    (folder / "sent.json").write_text(json.dumps(sent))
    return tmp_path


def test_deliveries_list_every_logged_address_and_the_ones_not_sent(tmp_path):
    rows = {r["site_id"]: r for r in dr.deliveries("2026121812", CONTACTS, UNITS, _outbox(tmp_path))}
    assert set(rows) == {"IWM_A", "IWM_B", "IWM_C"}                  # IWM only
    assert [a for a, _ in rows["IWM_A"]["sent"]] == ["a1@x.org", "old@x.org", "a2@x.org"]
    assert f"{rows['IWM_A']['sent'][0][1]:%d-%m-%Y %H:%M}" == "19-12-2026 02:37"  # IST
    assert rows["IWM_A"]["missing"] == [] and rows["IWM_B"]["missing"] == ["b2@x.org"]
    assert rows["IWM_C"] == {"site_id": "IWM_C", "label": "Charlie", "sent": [], "missing": []}


def test_report_subject_and_tables(tmp_path):
    subject, page = dr.report_html("2026121812", _days(), UNITS, CONTACTS, _outbox(tmp_path))
    assert subject == "Forecast delivery 19 Dec 2026: 1/2 IWM sites delivered (4 emails), ⚠️ 1 not sent"
    delivered, forecast = page.split("Forecast, IWM sites")
    assert "02:37–02:38" in delivered and "b2@x.org (not sent)" in delivered and "⚠️ 1 of 2" in delivered
    assert "no contacts" in delivered and "Delta" not in page
    assert "31° / 20°" in forecast and "7 NE, gust 22" in forecast and "1 wet day, 1–4 mm" in forecast
    assert "60⚠" in forecast and forecast.count('title="possible"') == 3 and forecast.count('title="likely"') == 1


def test_notebook_zip_carries_every_module_the_daily_job_imports():
    """Regression guard (CHG-1207): a module left out of ``notebook_deploy.MODULES`` fails only on ArcGIS."""
    import re
    from pathlib import Path

    from early_warning import notebook_deploy

    pkg = Path(dr.__file__).parent
    entry = ["daily_update", "delivery_report", "verify_day1"]   # the notebook's two modes and the report
    needed = set(entry)
    for m in entry:  # direct imports only: arcgis_publish has lazy imports of the retired Today page
        needed |= set(re.findall(r"from \.(\w+) import", (pkg / f"{m}.py").read_text(encoding="utf-8")))
    assert needed <= set(notebook_deploy.MODULES), needed - set(notebook_deploy.MODULES)
