"""Daily update (CHG-0888): run choice, publication wait, lock, table checks, raw clean-up."""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from early_warning import daily_update as du

RUN = datetime(2026, 11, 17, tzinfo=timezone.utc)


def test_default_run_is_todays_00_utc_also_late_in_the_ist_evening():
    assert du.default_run(datetime(2026, 11, 17, 8, 30, tzinfo=timezone.utc)) == RUN
    ist = timezone(timedelta(hours=5, minutes=30))
    assert du.default_run(datetime(2026, 11, 18, 1, 0, tzinfo=ist)) == RUN  # 19:30 UTC on the 17th


def test_wait_returns_when_all_sources_publish_and_gives_up_at_the_deadline():
    t = [datetime(2026, 11, 17, 7, 0, tzinfo=timezone.utc)]
    answers = iter([{"ecmwf_oper": True, "gfs": False}, {"ecmwf_oper": True, "gfs": True}])
    sleep = lambda s: t.__setitem__(0, t[0] + timedelta(seconds=s))  # noqa: E731
    ok = du.wait_for_publication(RUN, t[0] + timedelta(hours=2), 1200, lambda m: None,
                                 check=lambda r: next(answers), clock=lambda: t[0], sleep=sleep)
    assert ok and t[0] == datetime(2026, 11, 17, 7, 20, tzinfo=timezone.utc)
    never = du.wait_for_publication(RUN, t[0] + timedelta(minutes=30), 1200, lambda m: None,
                                    check=lambda r: {"gefs": False}, clock=lambda: t[0], sleep=sleep)
    assert not never


def test_lock_blocks_a_second_update_and_a_stale_lock_is_replaced(tmp_path):
    lock = tmp_path / "update.lock"
    assert du.acquire_lock(lock)
    assert not du.acquire_lock(lock)
    assert du.acquire_lock(lock, now=time.time() + (du.LOCK_STALE_H + 1) * 3600)


def _tables(root, sites, empty_rain=False):
    for m in du.MODELS:
        col = du.RAIN_MODELS.get(m, "value")
        df = pd.DataFrame({"site_id": sites, col: [None if empty_rain and m == "ifs_oper" else 1.0] * len(sites)})
        p = root / f"model={m}" / f"run={du.run_id(RUN)}.parquet"
        p.parent.mkdir(parents=True)
        df.to_parquet(p)


def test_verify_outputs_needs_every_table_every_site_and_some_rain(tmp_path):
    _tables(tmp_path, ["A", "B"])
    assert du.verify_outputs(RUN, {"A", "B"}, tmp_path)["gefs"] == 2
    with pytest.raises(du.UpdateFailed, match="no rows"):
        du.verify_outputs(RUN, {"A", "B", "C"}, tmp_path)
    (tmp_path / "model=gfs" / f"run={du.run_id(RUN)}.parquet").unlink()
    with pytest.raises(du.UpdateFailed, match="missing"):
        du.verify_outputs(RUN, {"A", "B"}, tmp_path)
    other = tmp_path / "other"
    _tables(other, ["A"], empty_rain=True)
    with pytest.raises(du.UpdateFailed, match="empty"):
        du.verify_outputs(RUN, {"A"}, other)


def test_clean_raw_keeps_manifests_and_deletes_grib(tmp_path):
    raw = tmp_path / "raw" / "ecmwf"
    d = raw / f"run={du.run_id(RUN)}" / "oper"
    d.mkdir(parents=True)
    (d / "3h.grib2").write_bytes(b"x" * 1000)
    (d.parent / "manifest_rain.json").write_text(json.dumps({"ok": 1}))
    freed = du.clean_raw(RUN, (raw,), tmp_path / "keep")
    assert freed >= 1000 and not (raw / f"run={du.run_id(RUN)}").exists()
    assert json.loads((tmp_path / "keep" / f"run={du.run_id(RUN)}" / "ecmwf" / "manifest_rain.json").read_text()) == {"ok": 1}
