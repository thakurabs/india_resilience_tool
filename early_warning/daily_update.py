"""Daily ReEWS update: the 12 UTC run, site bulletins and the public Dashboard (CHG-1019).

One run a day, the 12 UTC forecast, so the bulletin is ready by about 06:00 IST (user decision,
2026-11-25; replaces the 00 UTC alert update of CHG-0888). The scheduler starts it at about
01:45 IST (20:15 UTC). Steps, in order:

1. take a lock, so two updates never overlap;
2. wait until the run is published: ECMWF main and ensemble (index of the 360 h step) and NOAA GFS
   and GEFS (360 h file), checking every ``--poll-min`` minutes and giving up ``--deadline-h`` hours
   after the run time (default 12 h: 00:00 UTC, 05:30 IST);
3. fetch it (:mod:`early_warning.fetch_current`; a part already on disk is skipped), retrying the
   missing parts once after 10 minutes;
4. verify the six per-site tables: present, every active site, rain values not all empty;
5. build the bulletin (:mod:`early_warning.bulletin`), require days 1-14 for every active site, and
   write one email per site to ``<data>/outbox/<run>/`` (nothing is sent);
6. publish to ArcGIS Online (:mod:`early_warning.arcgis_forecast`): ``forecast_days``, then
   ``forecast_sites``, then ``run_status`` = ok, so the banner changes after the data; CSV copies go
   to ``<data>/arcgis/<run>/``;
7. read the row counts back (sites x 14 days, sites, 1 status row), then append the run to the
   archive tables ``forecast_archive`` and ``site_archive`` (CHG-1033; a rerun replaces its rows) and
   to the monthly CSV files under ``<data>/archive/``;
8. with ``--send-email`` only: email each site's bulletin to the private contact list through the
   Gmail API (:mod:`early_warning.mailer`, CHG-1031; each site once per run, recorded in
   ``outbox/<run>/sent.json``);
9. delete the run's raw GRIB, keeping the manifests under ``<data>/daily/manifests/``. A failed run
   keeps its raw files, so a rerun with ``--run`` skips what is already fetched.

On a failure after the lock, the last good forecast stays on the Dashboard, ``run_status`` is set to
``failed`` (its banner names the run still shown, read from the live status row) and the exit code
is 1. If the failure comes during step 6, ``forecast_days`` or ``forecast_sites`` may already hold
the new run while the banner names the older one; ``status.json`` records the failed step. A
failure while archiving, emailing or cleaning up leaves the published forecast and its banner as they are.
When ``EWS_OPERATOR_EMAIL`` is set, every failure also emails that address (Gmail API).

Paths and sign-in come from the environment (:mod:`early_warning.config`): ``EWS_DATA_DIR``,
``EWS_RAW_DIR`` (raw GRIB; the notebook uses temporary disk), ``EWS_ARCGIS_PROFILE`` ("home" in an
ArcGIS Online notebook, CHG-1030) and ``EWS_SECRETS_DIR`` (Gmail token, contact list).

Every ``--apply`` run writes ``<data>/daily/logs/daily_<run>.log`` and ``<data>/daily/status.json``
(``last_success_run`` = the last run published with status ok). Exit codes: 0 ok, 1 failed, 2
another update holds the lock.

Without ``--apply`` nothing is fetched, written, deleted or published: it reports the run, the
deadline, whether the run is published (HEAD requests only), what is on disk and what each step
would do. ``--apply --no-publish`` runs steps 1-5, 8 and 9 and leaves ArcGIS Online untouched,
including the failure banner (a local test of the job).

Examples:
    python -m early_warning.daily_update                        # dry run for the latest 12 UTC run
    python -m early_warning.daily_update --apply --no-publish   # local test: fetch, bulletins, no ArcGIS
    python -m early_warning.daily_update --apply                # what the scheduler runs
    python -m early_warning.daily_update --run 2026112512 --apply --deadline-h 30
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable

import requests

from .config import DATA_DIR, FORECAST_UNITS_DIR, OPERATOR_EMAIL, RAW_DIR

if TYPE_CHECKING:
    import pandas as pd

    from .sites import Site

DAILY_DIR = DATA_DIR / "daily"
RAW_DIRS = (RAW_DIR / "ecmwf", RAW_DIR / "noaa")  # EWS_RAW_DIR (CHG-1030)
MODELS = ("ifs_oper", "ifs_ens", "ifs_oper_sfc", "ifs_ens_gust", "gfs", "gefs")
RAIN_MODELS = {"ifs_oper": "tp_mm_since_run_start", "ifs_ens": "tp_mm_since_run_start"}
LAST_STEP_H = 360  # CHG-1015: 15 days; GEFS beyond 240 h is in the 0.5 degree files
RUN_HOUR = 12  # CHG-1019: the 12 UTC run only
DEADLINE_H = 12.0  # hours after the run time: 00:00 UTC = 05:30 IST
FETCH_RETRY_S = 600
LOCK_STALE_H = 6
NOMADS_PUB = "https://nomads.ncep.noaa.gov/pub/data/nccf/com"
USER_AGENT = "ews-demo/0.1 (daily update)"


class UpdateFailed(RuntimeError):
    """A step failed; the message says which and why."""


def default_run(now: datetime) -> datetime:
    """The latest 12 UTC run at or before ``now`` (01:45 IST on the 26th -> 12 UTC on the 25th)."""
    now = now.astimezone(timezone.utc)
    run = datetime(now.year, now.month, now.day, RUN_HOUR, tzinfo=timezone.utc)
    return run if now >= run else run - timedelta(days=1)


def run_id(run: datetime) -> str:
    return f"{run:%Y%m%d%H}"


# ---------------------------------------------------------------- lock and log
def acquire_lock(path: Path, now: float | None = None) -> bool:
    """Create the lock file; a lock older than LOCK_STALE_H hours (a crashed run) is replaced."""
    path.parent.mkdir(parents=True, exist_ok=True)
    now = time.time() if now is None else now
    if path.exists() and now - path.stat().st_mtime > LOCK_STALE_H * 3600:
        path.unlink()
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        return False
    with os.fdopen(fd, "w") as fh:
        fh.write(f"{os.getpid()} {datetime.now(timezone.utc).isoformat(timespec='seconds')}\n")
    return True


class Log:
    """Print and append to the run's log file."""

    def __init__(self, path: Path | None):
        self.path = path
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)

    def __call__(self, msg: str) -> None:
        line = f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S}Z {msg}"
        print(line, flush=True)
        if self.path:
            with open(self.path, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")


# ---------------------------------------------------------------- publication
def publication_urls(run: datetime) -> dict[str, str]:
    """One URL per source that exists only once the whole run is out (last lead time)."""
    from .ecmwf_open import step_url
    from .fetch_current import MIRROR

    day, hh = f"{run:%Y%m%d}", f"{run:%H}"
    urls = {f"ecmwf_{s}": step_url(run, s, LAST_STEP_H, mirror=MIRROR[s]) + ".index" for s in ("oper", "enfo")}
    urls["gfs"] = f"{NOMADS_PUB}/gfs/prod/gfs.{day}/{hh}/atmos/gfs.t{hh}z.pgrb2.0p25.f{LAST_STEP_H:03d}"
    urls["gefs"] = f"{NOMADS_PUB}/gens/prod/gefs.{day}/{hh}/atmos/pgrb2ap5/gep30.t{hh}z.pgrb2a.0p50.f{LAST_STEP_H:03d}"
    return urls


def check_published(run: datetime) -> dict[str, bool]:
    out = {}
    for name, url in publication_urls(run).items():
        try:
            out[name] = requests.head(url, timeout=30, allow_redirects=True, headers={"User-Agent": USER_AGENT}).status_code == 200
        except requests.RequestException:
            out[name] = False
    return out


def wait_for_publication(run: datetime, deadline: datetime, poll_s: float, log: Callable[[str], None],
                         check: Callable[[datetime], dict[str, bool]] = check_published,
                         clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
                         sleep: Callable[[float], None] = time.sleep) -> bool:
    """True once every source has the run; False if the deadline passes first."""
    while True:
        status = check(run)
        if all(status.values()):
            log(f"run {run_id(run)} published by all sources")
            return True
        missing = sorted(k for k, ok in status.items() if not ok)
        if clock() + timedelta(seconds=poll_s) > deadline:
            log(f"deadline {deadline:%d %b %H:%M} UTC reached; still missing: {missing}")
            return False
        log(f"waiting for {missing}; next check in {poll_s / 60:.0f} min")
        sleep(poll_s)


# ---------------------------------------------------------------- verification and clean-up
def verify_outputs(run: datetime, site_ids: set[str], units_dir: Path = FORECAST_UNITS_DIR) -> dict[str, int]:
    """Rows per model table; raises UpdateFailed if a table is missing, lacks a site or has no rain values."""
    import pandas as pd

    rows = {}
    for m in MODELS:
        p = units_dir / f"model={m}" / f"run={run_id(run)}.parquet"
        if not p.exists():
            raise UpdateFailed(f"missing {p.name} for {m}")
        df = pd.read_parquet(p)
        lacking = site_ids - set(df["site_id"].unique())
        if lacking:
            raise UpdateFailed(f"{m}: no rows for {sorted(lacking)}")
        col = RAIN_MODELS.get(m, "value")
        if col in df and df[col].notna().sum() == 0:
            raise UpdateFailed(f"{m}: every {col} value is empty")
        rows[m] = len(df)
    return rows


def verify_bulletin(days: "pd.DataFrame", site_ids: set[str], n_days: int | None = None) -> dict[str, int]:
    """Sites and days of the bulletin; raises UpdateFailed unless every site has days 1..n_days."""
    from .bulletin import DAYS

    n_days = DAYS if n_days is None else n_days
    if days.empty:
        raise UpdateFailed("bulletin: no days could be built (ECMWF main run or rain tables missing)")
    lacking = site_ids - set(days["site_id"])
    if lacking:
        raise UpdateFailed(f"bulletin: no forecast for {sorted(lacking)}")
    per_site = days[days["site_id"].isin(site_ids)].groupby("site_id")["day_no"].agg(lambda d: sorted(d) == list(range(1, n_days + 1)))
    short = sorted(per_site.index[~per_site])
    if short:
        raise UpdateFailed(f"bulletin: days 1-{n_days} incomplete for {short}")
    return {"sites": len(site_ids), "days_per_site": n_days, "rows": int(days["site_id"].isin(site_ids).sum()),
            "members_min": int(days["members"].min()), "members_max": int(days["members"].max())}


def verify_published(counts: dict[str, int], expected: dict[str, int]) -> None:
    """Raises UpdateFailed when the counts read back differ from the rows sent."""
    wrong = {k: (counts.get(k), v) for k, v in expected.items() if counts.get(k) != v}
    if wrong:
        raise UpdateFailed(f"service holds {counts}, expected {expected}")


def clean_raw(run: datetime, raw_dirs: tuple[Path, ...] = RAW_DIRS, keep_dir: Path = DAILY_DIR / "manifests") -> int:
    """Move the run's manifests to ``keep_dir`` and delete its raw folders; returns bytes freed."""
    freed = 0
    for root in raw_dirs:
        d = root / f"run={run_id(run)}"
        if not d.exists():
            continue
        dest = keep_dir / f"run={run_id(run)}" / root.name
        dest.mkdir(parents=True, exist_ok=True)
        for m in d.glob("manifest*.json"):
            shutil.copy2(m, dest / m.name)
        freed += sum(f.stat().st_size for f in d.rglob("*") if f.is_file())
        shutil.rmtree(d)
    return freed


# ---------------------------------------------------------------- the real steps (network, files, ArcGIS)
def _fetch(rid: str) -> int:
    from . import fetch_current

    return fetch_current.main(["--run", rid])


def _build_days(rid: str, units: list["Site"]) -> "pd.DataFrame":
    from .bulletin import bulletin_days, load_run

    return bulletin_days(load_run(rid), units)


def _write_outbox(rid: str, days: "pd.DataFrame", units: list["Site"]) -> list[Path]:
    from .bulletin import write_outbox

    return write_outbox(rid, days, units)


def _gis():
    from .arcgis_publish import sign_in

    return sign_in()


def _publish(rid: str, days: "pd.DataFrame", units: list["Site"]) -> dict[str, int]:
    """Publish the run (status ok last); returns the row counts sent."""
    from . import arcgis_forecast as af

    day_rows, status, site_feats = af.build_rows(rid, days, units)
    af.write_local(rid, day_rows, status, site_feats)
    af.publish_rows(_gis(), day_rows, status, site_feats)
    return {"forecast_days": len(day_rows), af.SITES_LAYER[1]: len(site_feats), "run_status": 1}


def _read_back() -> dict[str, int]:
    from .arcgis_forecast import read_counts

    return read_counts(_gis())


def _publish_failure(rid: str, message: str) -> str | None:
    from .arcgis_forecast import publish_failure

    return publish_failure(_gis(), rid, message)


ARCHIVE_DIR = DATA_DIR / "archive"


def write_archive_csv(run: str, days: list[dict], sites: list[dict], folder: Path = ARCHIVE_DIR) -> list[Path]:
    """Keep the archive rows as monthly CSV files too (``forecast_archive_YYYYMM.csv``,
    ``site_archive_YYYYMM.csv``); a rerun of the same run replaces its rows."""
    import pandas as pd

    folder.mkdir(parents=True, exist_ok=True)
    out = []
    for name, rows in (("forecast_archive", days), ("site_archive", sites)):
        path = folder / f"{name}_{run[:6]}.csv"
        new = pd.DataFrame([r["attributes"] for r in rows])
        if path.exists():
            old = pd.read_csv(path, dtype={"run": str})
            new = pd.concat([old[old["run"] != run], new], ignore_index=True)
        tmp = path.with_suffix(".csv.part")
        new.to_csv(tmp, index=False)
        tmp.replace(path)
        out.append(path)
    return out


def _archive(rid: str, days: "pd.DataFrame", units: list["Site"]) -> dict[str, int]:
    """Append the run to the archive tables 13/14 and the monthly CSV files (CHG-1033)."""
    from . import arcgis_forecast as af

    day_rows, _status, site_feats = af.build_rows(rid, days, units)
    a_days, a_sites = af.archive_rows(rid, day_rows, site_feats)
    write_archive_csv(rid, a_days, a_sites)
    try:
        return af.append_archive(_gis(), rid, a_days, a_sites)
    except Exception:  # one retry: the append replaces the run's rows, so repeating it is safe
        time.sleep(60)
        return af.append_archive(_gis(), rid, a_days, a_sites)


def _send_emails(rid: str) -> dict[str, int]:
    """Send the run's bulletins to the private contact list (CHG-1031); each site once."""
    from .config import SECRETS_DIR
    from .mailer import default_sender, load_contacts, send_run

    return send_run(rid, load_contacts(SECRETS_DIR / "contacts.csv"), default_sender())


def _send_report(to: str, rid: str, days: "pd.DataFrame", units: list["Site"]) -> None:
    """The operator's delivery report (CHG-1207): who got each IWM site's bulletin and when, and the IWM forecast."""
    from .config import SECRETS_DIR
    from .delivery_report import send_report
    from .mailer import default_sender, load_contacts

    send_report(to, rid, days, units, load_contacts(SECRETS_DIR / "contacts.csv"), default_sender())


def _notify_operator(to: str, rid: str, message: str) -> None:
    from .mailer import default_sender, operator_notice

    operator_notice(to, f"ReEWS daily update FAILED for run {rid}", message, default_sender())


@dataclass
class Steps:
    """The job's side effects, replaceable in tests."""

    check: Callable[[datetime], dict[str, bool]] = check_published
    fetch: Callable[[str], int] = _fetch
    build_days: Callable[[str, list], Any] = _build_days
    write_outbox: Callable[[str, Any, list], list[Path]] = _write_outbox
    publish: Callable[[str, Any, list], dict[str, int]] = _publish
    read_back: Callable[[], dict[str, int]] = _read_back
    publish_failure: Callable[[str, str], str | None] = _publish_failure
    clean: Callable[[datetime], int] = clean_raw
    archive: Callable[[str, Any, list], dict[str, int]] = _archive
    send_emails: Callable[[str], dict[str, int]] = _send_emails
    send_report: Callable[[str, str, Any, list], None] = _send_report
    notify_operator: Callable[[str, str, str], None] = _notify_operator
    verify_tables: Callable[[datetime, set[str]], dict[str, int]] = verify_outputs
    sleep: Callable[[float], None] = time.sleep
    clock: Callable[[], datetime] = field(default=lambda: datetime.now(timezone.utc))


# ---------------------------------------------------------------- driver
def run_update(run: datetime, deadline: datetime, units: list["Site"], log: Callable[[str], None],
               steps: Steps | None = None, *, poll_s: float = 1200.0, publish: bool = True,
               keep_raw: bool = False, send_email: bool = False, operator_email: str | None = OPERATOR_EMAIL,
               daily_dir: Path = DAILY_DIR) -> int:
    """Steps 1-8 of the module docstring for one run; returns the exit code (0 ok, 1 failed, 2 locked)."""
    steps = steps or Steps()
    rid, site_ids = run_id(run), {u.site_id for u in units}
    status_path, lock = daily_dir / "status.json", daily_dir / "update.lock"
    previous = json.loads(status_path.read_text(encoding="utf-8")) if status_path.exists() else {}
    status: dict[str, Any] = {"run": rid, "started_utc": steps.clock().isoformat(timespec="seconds"),
                              "status": "running", "publish": publish, "send_email": send_email, "steps": {}}
    if not acquire_lock(lock):
        log(f"another update holds {lock}; exiting")
        return 2
    stage = "wait"

    def timed(name: str, t0: float) -> None:
        status["steps"][f"{name}_s"] = round(time.monotonic() - t0)

    try:
        t0 = time.monotonic()
        if not wait_for_publication(run, deadline, poll_s, log, check=steps.check, clock=steps.clock, sleep=steps.sleep):
            raise UpdateFailed(f"run {rid} not published by {deadline:%d %b %H:%M} UTC")
        timed(stage, t0)

        stage, t0 = "fetch", time.monotonic()
        if steps.fetch(rid) != 0:
            log(f"fetch reported errors; retrying the missing parts in {FETCH_RETRY_S // 60} min")
            steps.sleep(FETCH_RETRY_S)
            if steps.fetch(rid) != 0:
                raise UpdateFailed("fetch failed twice")
        timed(stage, t0)

        stage = "verify"
        status["rows"] = steps.verify_tables(run, site_ids)
        log(f"verified tables: {status['rows']}")

        stage, t0 = "bulletin", time.monotonic()
        days = steps.build_days(rid, units)
        status["bulletin"] = verify_bulletin(days, site_ids)
        status["outbox"] = len(steps.write_outbox(rid, days, units))
        log(f"bulletin: {status['bulletin']}; {status['outbox']} emails in the outbox (nothing sent)")
        timed(stage, t0)

        if publish:
            stage, t0 = "publish", time.monotonic()
            expected = steps.publish(rid, days, units)
            stage = "read_back"
            counts = steps.read_back()
            verify_published(counts, expected)
            status["published"] = counts
            log(f"published and read back: {counts}")
            timed("publish", t0)
            stage = "archive"
            try:  # the forecast is already published: an archive failure must not stop the site emails
                status["archived"] = steps.archive(rid, days, units)
                log(f"archived: {status['archived']}")
            except Exception as exc:
                status["archive_error"] = repr(exc)
                log(f"archive failed, continuing to the emails: {exc!r}")
                if operator_email:
                    try:
                        steps.notify_operator(operator_email, rid, f"Archive of run {rid} failed (forecast and emails "
                                              f"unaffected): {exc!r}\n\n{traceback.format_exc()}")
                    except Exception as exc3:
                        log(f"could not email the operator: {exc3!r}")
        else:
            log("--no-publish: ArcGIS Online left untouched")

        if send_email:
            stage = "send"
            try:
                status["emails"] = steps.send_emails(rid)
                log(f"emails: {status['emails']}")
            finally:  # CHG-1207: also after a send that stopped part-way, to show what did not go out
                if operator_email:
                    try:
                        steps.send_report(operator_email, rid, days, units)
                        status["delivery_report"] = True
                    except Exception as exc4:
                        status["delivery_report"] = repr(exc4)
                        log(f"could not send the delivery report: {exc4!r}")

        stage = "clean"
        if keep_raw:
            log("--keep-raw: raw GRIB kept")
        else:
            freed = steps.clean(run)
            status["raw_freed_mb"] = round(freed / 1e6, 1)
            log(f"raw GRIB deleted ({freed / 1e9:.2f} GB); manifests kept")
        status["status"] = "ok"
        log(f"done: run {rid}")
        return 0
    except Exception as exc:  # recorded in status.json and the log; the scheduler sees the exit code
        status.update(status="failed", failed_step=stage, error=repr(exc))
        log(f"FAILED at {stage}: {exc!r}\n{traceback.format_exc()}")
        if publish and stage not in ("archive", "send", "clean"):  # the forecast published fine before these
            message = f"{stage}: {exc}"
            if stage in ("publish", "read_back"):
                message += " (forecast tables may already hold this run)"
            try:
                shown = steps.publish_failure(rid, message)
                status["failure_banner"] = {"set": True, "shown_run": shown}
                log(f"run_status set to failed; the Dashboard keeps run {shown or 'none'}")
            except Exception as exc2:  # e.g. ArcGIS itself is down
                status["failure_banner"] = {"set": False, "error": repr(exc2)}
                log(f"could not set run_status to failed: {exc2!r}")
        if operator_email:
            try:
                steps.notify_operator(operator_email, rid, f"Step {stage} failed: {exc!r}\n\n"
                                      f"Banner set: {status.get('failure_banner')}\n\n{traceback.format_exc()}")
                status["operator_notified"] = True
            except Exception as exc3:
                status["operator_notified"] = repr(exc3)
                log(f"could not email the operator: {exc3!r}")
        return 1
    finally:
        status["finished_utc"] = steps.clock().isoformat(timespec="seconds")
        published_ok = publish and "published" in status  # a later archive/email failure keeps it published
        status["last_success_run"] = rid if published_ok else previous.get("last_success_run")
        status_path.parent.mkdir(parents=True, exist_ok=True)
        status_path.write_text(json.dumps(status, indent=1), encoding="utf-8")
        lock.unlink(missing_ok=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", help="forecast run YYYYMMDD12 (default: the latest 12 UTC run)")
    parser.add_argument("--apply", action="store_true", help="fetch, build, publish and clean (default: dry run)")
    parser.add_argument("--no-publish", action="store_true", help="with --apply: leave ArcGIS Online untouched")
    parser.add_argument("--deadline-h", type=float, default=DEADLINE_H,
                        help="stop waiting for publication this many hours after the run time")
    parser.add_argument("--poll-min", type=float, default=20, help="minutes between publication checks")
    parser.add_argument("--keep-raw", action="store_true", help="keep the raw GRIB files of this run")
    parser.add_argument("--send-email", action="store_true",
                        help="with --apply: email each site's bulletin to the private contact list (CHG-1031)")
    args = parser.parse_args(argv)
    now = datetime.now(timezone.utc)
    run = datetime.strptime(args.run, "%Y%m%d%H").replace(tzinfo=timezone.utc) if args.run else default_run(now)
    if run.hour != RUN_HOUR:
        parser.error(f"only the {RUN_HOUR:02d} UTC run is updated daily")
    deadline = run + timedelta(hours=args.deadline_h)

    from .sites import load_units

    units = load_units()
    rid = run_id(run)
    if not args.apply:
        log = Log(None)
        on_disk = [m for m in MODELS if (FORECAST_UNITS_DIR / f"model={m}" / f"run={rid}.parquet").exists()]
        raw = [str(d / f"run={rid}") for d in RAW_DIRS if (d / f"run={rid}").exists()]
        log(f"run {rid} · {len(units)} active sites · deadline {deadline:%d %b %H:%M} UTC"
            + (" (already passed)" if deadline < now else ""))
        log(f"published: {check_published(run)}")
        log(f"tables already on disk: {on_disk or 'none'}; raw folders present: {raw or 'none'}")
        log("an --apply would: wait for publication, fetch the missing parts, verify the 6 tables, build the "
            f"14-day bulletin and write {len(units)} emails to the outbox (nothing sent), "
            + ("leave ArcGIS untouched, " if args.no_publish else
               "publish forecast_days, forecast_sites and run_status, read the counts back, ")
            + ("email the bulletins to the contact list, " if args.send_email else "")
            + f"{'keep' if args.keep_raw else 'delete'} the raw GRIB (manifests kept)"
            + ("" if args.no_publish else "; on failure set run_status to failed"))
        return 0
    log = Log(DAILY_DIR / "logs" / f"daily_{rid}.log")
    log(f"run {rid}: {len(units)} active sites, deadline {deadline:%d %b %H:%M} UTC"
        + (", no publish" if args.no_publish else ""))
    return run_update(run, deadline, units, log, poll_s=args.poll_min * 60, publish=not args.no_publish,
                      keep_raw=args.keep_raw, send_email=args.send_email)


if __name__ == "__main__":
    sys.exit(main())
