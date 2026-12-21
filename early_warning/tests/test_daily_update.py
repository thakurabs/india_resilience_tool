"""Daily update (CHG-1019): 12 UTC run choice, publication wait, lock, checks, raw clean-up and the
job's success and failure paths with every side effect replaced (no network, no ArcGIS)."""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import pytest

from early_warning import daily_update as du
from early_warning.sites import Site

RUN = datetime(2026, 11, 25, 12, tzinfo=timezone.utc)
UNITS = [Site("A", "Site A", "Tamil Nadu", 13.0, 80.0), Site("B", "Site B", "Delhi", 28.6, 77.2)]


def test_default_run_is_the_latest_12_utc_run():
    ist = timezone(timedelta(hours=5, minutes=30))
    assert du.default_run(datetime(2026, 11, 26, 1, 45, tzinfo=ist)) == RUN  # the scheduler start, 20:15 UTC
    assert du.default_run(datetime(2026, 11, 26, 6, 0, tzinfo=ist)) == RUN  # 00:30 UTC next day
    assert du.default_run(datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)) == RUN
    assert du.default_run(datetime(2026, 11, 25, 11, 59, tzinfo=timezone.utc)) == RUN - timedelta(days=1)


def test_publication_urls_name_the_360_h_files_of_the_12_utc_run():
    urls = du.publication_urls(RUN)
    assert set(urls) == {"ecmwf_oper", "ecmwf_enfo", "gfs", "gefs"}
    assert urls["gfs"].endswith("gfs.20261125/12/atmos/gfs.t12z.pgrb2.0p25.f360")
    assert urls["gefs"].endswith("gep30.t12z.pgrb2a.0p50.f360")
    assert all("360h" in urls[k] and urls[k].endswith(".index") for k in ("ecmwf_oper", "ecmwf_enfo"))


def test_wait_returns_when_all_sources_publish_and_gives_up_at_the_deadline():
    t = [datetime(2026, 11, 25, 20, 15, tzinfo=timezone.utc)]
    answers = iter([{"ecmwf_oper": True, "gfs": False}, {"ecmwf_oper": True, "gfs": True}])
    sleep = lambda s: t.__setitem__(0, t[0] + timedelta(seconds=s))  # noqa: E731
    ok = du.wait_for_publication(RUN, t[0] + timedelta(hours=2), 1200, lambda m: None,
                                 check=lambda r: next(answers), clock=lambda: t[0], sleep=sleep)
    assert ok and t[0] == datetime(2026, 11, 25, 20, 35, tzinfo=timezone.utc)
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


def _days(sites=("A", "B"), n=14, drop=None):
    rows = [{"site_id": s, "day_no": d, "members": 81} for s in sites for d in range(1, n + 1) if (s, d) != drop]
    return pd.DataFrame(rows)


def test_verify_bulletin_needs_days_1_to_14_for_every_site():
    assert du.verify_bulletin(_days(), {"A", "B"}) == {"sites": 2, "days_per_site": 14, "rows": 28,
                                                       "members_min": 81, "members_max": 81}
    with pytest.raises(du.UpdateFailed, match="no days"):
        du.verify_bulletin(pd.DataFrame(columns=["site_id", "day_no", "members"]), {"A"})
    with pytest.raises(du.UpdateFailed, match=r"no forecast for \['B'\]"):
        du.verify_bulletin(_days(sites=("A",)), {"A", "B"})
    with pytest.raises(du.UpdateFailed, match=r"incomplete for \['B'\]"):
        du.verify_bulletin(_days(drop=("B", 7)), {"A", "B"})
    with pytest.raises(du.UpdateFailed, match="incomplete"):
        du.verify_bulletin(_days(n=13), {"A", "B"})


def test_verify_published_compares_counts_with_rows_sent():
    du.verify_published({"forecast_days": 28, "forecast_sites": 2, "run_status": 1},
                        {"forecast_days": 28, "forecast_sites": 2, "run_status": 1})
    with pytest.raises(du.UpdateFailed, match="expected"):
        du.verify_published({"forecast_days": 14, "forecast_sites": 2, "run_status": 1},
                            {"forecast_days": 28, "forecast_sites": 2, "run_status": 1})


def test_clean_raw_keeps_manifests_and_deletes_grib(tmp_path):
    raw = tmp_path / "raw" / "ecmwf"
    d = raw / f"run={du.run_id(RUN)}" / "oper"
    d.mkdir(parents=True)
    (d / "3h.grib2").write_bytes(b"x" * 1000)
    (d.parent / "manifest_rain.json").write_text(json.dumps({"ok": 1}))
    freed = du.clean_raw(RUN, (raw,), tmp_path / "keep")
    assert freed >= 1000 and not (raw / f"run={du.run_id(RUN)}").exists()
    assert json.loads((tmp_path / "keep" / f"run={du.run_id(RUN)}" / "ecmwf" / "manifest_rain.json").read_text()) == {"ok": 1}


# ---------------------------------------------------------------- the job, side effects replaced
EXPECTED = {"forecast_days": 28, "forecast_sites": 2, "run_status": 1}


class Fake:
    """Records calls; each step can be told to fail."""

    def __init__(self, published=True, fetch_rc=(0,), days=None, counts=None, publish_raises=None,
                 failure_raises=None, send_raises=None, archive_raises=None, report_raises=None):
        self.calls: list[str] = []
        self.report_raises = report_raises
        self.send_raises, self.notice, self.archive_raises = send_raises, None, archive_raises
        self.published, self.fetch_rc = published, list(fetch_rc)
        self.days = _days() if days is None else days
        self.counts = dict(EXPECTED) if counts is None else counts
        self.publish_raises, self.failure_raises = publish_raises, failure_raises
        self.failure_message = None
        self.t = [datetime(2026, 11, 25, 20, 15, tzinfo=timezone.utc)]

    def steps(self) -> du.Steps:
        def rec(name, value=None):
            def f(*a):
                self.calls.append(name)
                return value
            return f

        def fetch(rid):
            self.calls.append("fetch")
            return self.fetch_rc.pop(0) if len(self.fetch_rc) > 1 else self.fetch_rc[0]

        def publish(rid, days, units):
            self.calls.append("publish")
            if self.publish_raises:
                raise self.publish_raises
            return dict(EXPECTED)

        def failure(rid, message):
            self.calls.append("publish_failure")
            self.failure_message = message
            if self.failure_raises:
                raise self.failure_raises
            return "2026112412"

        def sleep(s):
            self.calls.append(f"sleep {s:.0f}")
            self.t[0] += timedelta(seconds=s)

        def send_emails(rid):
            self.calls.append("send_emails")
            if self.send_raises:
                raise self.send_raises
            return {"sent": 2, "already_sent": 0, "no_contacts": 0}

        def report(to, rid, days, units):
            self.calls.append(f"report {to}")
            if self.report_raises:
                raise self.report_raises

        def notify(to, rid, message):
            self.calls.append(f"notify {to}")
            self.notice = message

        def archive(rid, days, units):
            self.calls.append("archive")
            if self.archive_raises:
                raise self.archive_raises
            return {"forecast_archive": 28, "site_archive": 2}

        return du.Steps(check=lambda r: {"ecmwf_oper": self.published, "gfs": True}, fetch=fetch,
                        send_emails=send_emails, send_report=report, notify_operator=notify, archive=archive,
                        build_days=lambda rid, units: self.days, write_outbox=lambda rid, d, u: ["a.eml", "b.eml"],
                        publish=publish, read_back=lambda: self.counts, publish_failure=failure,
                        clean=rec("clean", 5_000_000_000), verify_tables=lambda run, ids: {"gefs": 10},
                        sleep=sleep, clock=lambda: self.t[0])


def _run(tmp_path, fake, **kw):
    deadline = RUN + timedelta(hours=du.DEADLINE_H)
    rc = du.run_update(RUN, deadline, UNITS, lambda m: None, fake.steps(), daily_dir=tmp_path, **kw)
    status = json.loads((tmp_path / "status.json").read_text())
    assert not (tmp_path / "update.lock").exists()
    return rc, status


def test_job_success_publishes_then_cleans_and_records_the_run(tmp_path):
    fake = Fake()
    rc, status = _run(tmp_path, fake)
    assert rc == 0 and fake.calls == ["fetch", "publish", "archive", "clean"]
    assert status["status"] == "ok" and status["last_success_run"] == "2026112512"
    assert status["published"] == EXPECTED and status["outbox"] == 2 and status["raw_freed_mb"] == 5000.0
    assert status["bulletin"]["days_per_site"] == 14


def test_job_not_published_by_the_deadline_keeps_old_data_and_sets_the_banner(tmp_path):
    (tmp_path / "status.json").write_text(json.dumps({"last_success_run": "2026112412"}))
    fake = Fake(published=False)
    rc, status = _run(tmp_path, fake, poll_s=1200)
    assert rc == 1 and "fetch" not in fake.calls and "publish" not in fake.calls and "clean" not in fake.calls
    assert fake.calls[-1] == "publish_failure" and fake.failure_message.startswith("wait: run 2026112512 not published")
    assert status["status"] == "failed" and status["failed_step"] == "wait"
    assert status["failure_banner"] == {"set": True, "shown_run": "2026112412"}
    assert status["last_success_run"] == "2026112412"  # unchanged by a failure


def test_job_fetch_retried_once_then_fails_without_cleaning(tmp_path):
    fake = Fake(fetch_rc=(1, 0))
    rc, _ = _run(tmp_path, fake)
    assert rc == 0 and fake.calls[:3] == ["fetch", f"sleep {du.FETCH_RETRY_S}", "fetch"]
    fake = Fake(fetch_rc=(1,))
    rc, status = _run(tmp_path, fake)
    assert rc == 1 and status["failed_step"] == "fetch" and "fetch failed twice" in status["error"]
    assert "clean" not in fake.calls and "publish" not in fake.calls  # raw kept for a rerun


def test_job_incomplete_bulletin_is_not_published(tmp_path):
    fake = Fake(days=_days(drop=("A", 14)))
    rc, status = _run(tmp_path, fake)
    assert rc == 1 and status["failed_step"] == "bulletin" and "publish" not in fake.calls
    assert fake.calls[-1] == "publish_failure"


def test_job_read_back_mismatch_fails_and_says_tables_may_hold_the_run(tmp_path):
    fake = Fake(counts={"forecast_days": 14, "forecast_sites": 2, "run_status": 1})
    rc, status = _run(tmp_path, fake)
    assert rc == 1 and status["failed_step"] == "read_back" and "clean" not in fake.calls
    assert "may already hold this run" in fake.failure_message
    assert status["last_success_run"] is None


def test_job_survives_a_failing_failure_banner(tmp_path):
    fake = Fake(publish_raises=RuntimeError("ArcGIS down"), failure_raises=RuntimeError("still down"))
    rc, status = _run(tmp_path, fake)
    assert rc == 1 and status["failed_step"] == "publish"
    assert status["failure_banner"]["set"] is False and "still down" in status["failure_banner"]["error"]


def test_job_no_publish_never_touches_arcgis_even_on_failure(tmp_path):
    fake = Fake()
    rc, status = _run(tmp_path, fake, publish=False)
    assert rc == 0 and fake.calls == ["fetch", "clean"] and status["last_success_run"] is None
    fake = Fake(published=False)
    rc, _ = _run(tmp_path, fake, publish=False)
    assert rc == 1 and "publish_failure" not in fake.calls


def test_job_keep_raw_and_lock_held(tmp_path):
    fake = Fake()
    rc, _ = _run(tmp_path, fake, keep_raw=True)
    assert rc == 0 and "clean" not in fake.calls
    (tmp_path / "update.lock").write_text("other")
    rc = du.run_update(RUN, RUN + timedelta(hours=12), UNITS, lambda m: None, Fake().steps(), daily_dir=tmp_path)
    assert rc == 2 and (tmp_path / "update.lock").read_text() == "other"


def test_main_rejects_a_00_utc_run():
    with pytest.raises(SystemExit):
        du.main(["--run", "2026112500"])


def test_job_sends_emails_only_when_asked_after_publishing(tmp_path):
    fake = Fake()
    rc, status = _run(tmp_path, fake, send_email=True)
    assert rc == 0 and fake.calls == ["fetch", "publish", "archive", "send_emails", "clean"]
    assert status["emails"]["sent"] == 2 and status["send_email"] is True
    fake = Fake()
    _run(tmp_path, fake)
    assert "send_emails" not in fake.calls


def test_job_email_failure_keeps_the_published_forecast_and_tells_the_operator(tmp_path):
    fake = Fake(send_raises=RuntimeError("Gmail send failed: HTTP 403"))
    rc, status = _run(tmp_path, fake, send_email=True, operator_email="ops@example.org")
    assert rc == 1 and status["failed_step"] == "send"
    assert "publish_failure" not in fake.calls and "clean" not in fake.calls
    assert status["last_success_run"] == "2026112512"  # the forecast itself was published
    assert fake.calls[-2:] == ["report ops@example.org", "notify ops@example.org"]  # CHG-1207: report still goes
    assert "HTTP 403" in fake.notice and status["operator_notified"] is True and status["delivery_report"] is True


def test_job_failure_notifies_the_operator_only_when_configured(tmp_path):
    fake = Fake(published=False)
    rc, status = _run(tmp_path, fake, operator_email="ops@example.org")
    assert rc == 1 and "notify ops@example.org" in fake.calls and "Step wait failed" in fake.notice
    fake = Fake(published=False)
    _run(tmp_path, fake, operator_email=None)
    assert not any(c.startswith("notify") for c in fake.calls)


def test_job_archive_failure_still_sends_the_emails(tmp_path):
    """Regression guard (2026-12-02 crash audit): an archive failure after publishing used to stop the
    job before the site emails. The forecast is already published, so the emails still go out, the
    operator is told, and the archive can be redone later (`arcgis_forecast --archive`)."""
    fake = Fake(archive_raises=RuntimeError("forecast_archive: 3 of 28 adds failed"))
    rc, status = _run(tmp_path, fake, operator_email="ops@example.org", send_email=True)
    assert rc == 0 and status["status"] == "ok" and "adds failed" in status["archive_error"]
    assert fake.calls.index("archive") < fake.calls.index("send_emails") and "publish_failure" not in fake.calls
    assert "notify ops@example.org" in fake.calls and "adds failed" in fake.notice
    assert status["last_success_run"] == "2026112512"


def test_archive_csv_is_monthly_and_a_rerun_replaces_its_rows(tmp_path):
    import pandas as pd
    rows = lambda run, n: [{"attributes": {"run": run, "site_id": f"S{i}", "day_no": 1}} for i in range(n)]  # noqa: E731
    du.write_archive_csv("2026112612", rows("2026112612", 3), rows("2026112612", 1), tmp_path)
    du.write_archive_csv("2026112712", rows("2026112712", 2), rows("2026112712", 1), tmp_path)
    du.write_archive_csv("2026112612", rows("2026112612", 4), rows("2026112612", 1), tmp_path)  # rerun
    d = pd.read_csv(tmp_path / "forecast_archive_202611.csv", dtype={"run": str})
    assert d.groupby("run").size().to_dict() == {"2026112612": 4, "2026112712": 2}
    assert (tmp_path / "site_archive_202611.csv").exists()


def test_job_sends_the_delivery_report_after_the_site_emails(tmp_path):
    """CHG-1207: one report to the operator after the send; a report failure does not fail the job."""
    fake = Fake()
    rc, status = _run(tmp_path, fake, send_email=True, operator_email="ops@example.org")
    assert rc == 0 and fake.calls == ["fetch", "publish", "archive", "send_emails", "report ops@example.org", "clean"]
    assert status["delivery_report"] is True
    fake = Fake(report_raises=RuntimeError("HTTP 500"))
    rc, status = _run(tmp_path, fake, send_email=True, operator_email="ops@example.org")
    assert rc == 0 and status["status"] == "ok" and "HTTP 500" in status["delivery_report"]
    fake = Fake()
    _run(tmp_path, fake, send_email=False, operator_email="ops@example.org")
    assert not any(c.startswith("report") for c in fake.calls)
