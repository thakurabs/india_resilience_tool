"""Daily forecast update for every active site (CHG-0888).

One run a day, the 00 UTC forecast (user decision, 2026-11-17). Steps, in order:

1. take a lock, so two updates never overlap;
2. wait until the run is published: ECMWF main and ensemble (last step's index) and NOAA GFS and
   GEFS (last lead file), checking every ``--poll-min`` minutes until ``--deadline`` (UTC);
3. fetch it (:mod:`early_warning.fetch_current`; a part already on disk is skipped), retrying
   once after a pause;
4. verify the six per-site tables: present, every active site, rain values not all empty;
5. delete the run's raw GRIB files, keeping their manifests (sizes, SHA-256, timings) under
   ``<data>/daily/manifests/`` (user decision: keep only site extracts). Raw files are deleted
   only after step 4 passes;
6. rebuild the page (:mod:`early_warning.build_page`) and publish ``sites`` and ``daily`` to
   ArcGIS Online (:mod:`early_warning.arcgis_publish`), then read the row counts back.

Every run writes ``<data>/daily/logs/daily_<run>.log`` and ``<data>/daily/status.json``. The exit
code is non-zero on failure. Failure emails are not part of this (deferred by the user); the
Dashboard shows the forecast time and marks it when it is out of date.

Without ``--apply`` nothing is fetched, deleted or published: it reports the run, whether it is
published, what is already on disk and what each step would do.

Example:
    python -m early_warning.daily_update                 # dry run for today's 00 UTC run
    python -m early_warning.daily_update --apply         # what the scheduler runs
    python -m early_warning.daily_update --run 2026111700 --apply --deadline 23:59
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

import requests

from .config import DATA_DIR, FORECAST_UNITS_DIR

DAILY_DIR = DATA_DIR / "daily"
RAW_DIRS = (DATA_DIR / "raw" / "ecmwf", DATA_DIR / "raw" / "noaa")
MODELS = ("ifs_oper", "ifs_ens", "ifs_oper_sfc", "ifs_ens_gust", "gfs", "gefs")
RAIN_MODELS = {"ifs_oper": "tp_mm_since_run_start", "ifs_ens": "tp_mm_since_run_start"}
LAST_STEP_H = 360  # CHG-1015: 15 days; GEFS beyond 240 h is in the 0.5 degree files
LOCK_STALE_H = 6
NOMADS_PUB = "https://nomads.ncep.noaa.gov/pub/data/nccf/com"
USER_AGENT = "ews-demo/0.1 (daily update)"


class UpdateFailed(RuntimeError):
    """A step failed; the message says which and why."""


def default_run(now: datetime) -> datetime:
    """Today's 00 UTC run."""
    now = now.astimezone(timezone.utc)
    return datetime(now.year, now.month, now.day, tzinfo=timezone.utc)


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
            log(f"deadline {deadline:%H:%M} UTC reached; still missing: {missing}")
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


def verify_published(run: datetime, n_sites: int) -> dict[str, int]:
    """Row counts read back from the hosted service; raises UpdateFailed on a mismatch."""
    from arcgis.features import FeatureLayerCollection
    from arcgis.gis import GIS

    from .arcgis_publish import PROFILE, SERVICE_TITLE

    gis = GIS(profile=PROFILE)
    item = next(i for i in gis.content.search(f'title:"{SERVICE_TITLE}"', item_type="Feature Service") if i.title == SERVICE_TITLE)
    flc = FeatureLayerCollection.fromitem(item)
    sites = next(l for l in flc.layers if l.properties.name == "sites")
    daily = next(t for t in flc.tables if t.properties.name == "daily")
    counts = {"sites": sites.query(return_count_only=True), "daily": daily.query(return_count_only=True)}
    if counts["sites"] != n_sites or counts["daily"] != n_sites * 8:
        raise UpdateFailed(f"service holds {counts}, expected {n_sites} sites and {n_sites * 8} daily rows")
    return counts


# ---------------------------------------------------------------- driver
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--run", help="forecast run YYYYMMDD00 (default: today's 00 UTC run)")
    parser.add_argument("--apply", action="store_true", help="fetch, clean, build and publish (default: dry run)")
    parser.add_argument("--deadline", default="12:00", help="stop waiting for publication at this UTC time (HH:MM)")
    parser.add_argument("--poll-min", type=float, default=20, help="minutes between publication checks")
    parser.add_argument("--keep-raw", action="store_true", help="keep the raw GRIB files of this run")
    args = parser.parse_args(argv)
    now = datetime.now(timezone.utc)
    run = datetime.strptime(args.run, "%Y%m%d%H").replace(tzinfo=timezone.utc) if args.run else default_run(now)
    if run.hour != 0:
        parser.error("only the 00 UTC run is updated daily")
    hh, mm = map(int, args.deadline.split(":"))
    deadline = max(now, datetime(now.year, now.month, now.day, hh, mm, tzinfo=timezone.utc))

    from .sites import load_units

    site_ids = {u.site_id for u in load_units()}
    log = Log(DAILY_DIR / "logs" / f"daily_{run_id(run)}.log" if args.apply else None)
    if not args.apply:
        on_disk = [m for m in MODELS if (FORECAST_UNITS_DIR / f"model={m}" / f"run={run_id(run)}.parquet").exists()]
        raw = [str(d / f"run={run_id(run)}") for d in RAW_DIRS if (d / f"run={run_id(run)}").exists()]
        log(f"run {run_id(run)} · {len(site_ids)} active sites · deadline {deadline:%H:%M} UTC")
        log(f"published: {check_published(run)}")
        log(f"tables already on disk: {on_disk or 'none'}; raw folders present: {raw or 'none'}")
        log("an --apply would: wait for publication, fetch the missing parts, verify the 6 tables, "
            f"{'keep' if args.keep_raw else 'delete'} the raw GRIB (manifests kept), rebuild the page, "
            "publish sites and daily, and read the counts back")
        return 0

    status_path = DAILY_DIR / "status.json"
    status = {"run": run_id(run), "started_utc": now.isoformat(timespec="seconds"), "status": "running", "steps": {}}
    lock = DAILY_DIR / "update.lock"
    if not acquire_lock(lock):
        log(f"another update holds {lock}; exiting")
        return 2
    try:
        from . import arcgis_publish, build_page, fetch_current

        t = time.time()
        if not wait_for_publication(run, deadline, args.poll_min * 60, log):
            raise UpdateFailed(f"run {run_id(run)} not published by {deadline:%H:%M} UTC")
        status["steps"]["wait_s"] = round(time.time() - t)

        t = time.time()
        rc = fetch_current.main(["--run", run_id(run)])
        if rc != 0:
            log("fetch reported errors; retrying the missing parts in 10 minutes")
            time.sleep(600)
            rc = fetch_current.main(["--run", run_id(run)])
        if rc != 0:
            raise UpdateFailed("fetch failed twice")
        status["steps"]["fetch_s"] = round(time.time() - t)

        status["rows"] = verify_outputs(run, site_ids)
        log(f"verified tables: {status['rows']}")
        if not args.keep_raw:
            freed = clean_raw(run)
            status["raw_freed_mb"] = round(freed / 1e6, 1)
            log(f"raw GRIB deleted ({freed / 1e9:.2f} GB); manifests kept under {DAILY_DIR / 'manifests'}")

        t = time.time()
        if build_page.main(["--today-run", run_id(run)]) != 0:
            raise UpdateFailed("build_page failed")
        if arcgis_publish.main(["--today-run", run_id(run), "--publish"]) != 0:
            raise UpdateFailed("arcgis_publish failed")
        status["published"] = verify_published(run, len(site_ids))
        status["steps"]["build_publish_s"] = round(time.time() - t)
        status["status"] = "ok"
        log(f"done: service holds {status['published']}")
        return 0
    except Exception as exc:  # recorded in status.json and the log; the scheduler sees the exit code
        status["status"] = "failed"
        status["error"] = f"{exc!r}"
        log(f"FAILED: {exc!r}\n{traceback.format_exc()}")
        return 1
    finally:
        status["finished_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
        if status["status"] == "ok":
            status["last_success_run"] = run_id(run)
        elif status_path.exists():
            status["last_success_run"] = json.loads(status_path.read_text(encoding="utf-8")).get("last_success_run")
        status_path.parent.mkdir(parents=True, exist_ok=True)
        status_path.write_text(json.dumps(status, indent=1), encoding="utf-8")
        lock.unlink(missing_ok=True)


if __name__ == "__main__":
    sys.exit(main())
