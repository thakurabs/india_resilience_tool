"""Build the site forecast archive from as-issued ECMWF open-data runs.

One Parquet file is written per model run under
``<EWS_DATA_DIR>/forecast/model=<model>/run=<YYYYMMDDHH>.parquet``. Existing
runs are skipped, so the command can be re-run to resume. Missing lead steps
are recorded in ``fetch_log.jsonl`` next to the model directory. A run is archived
with gaps only when the missing steps do not exist at the source (HTTP 404).

Examples:
    python -m early_warning.fetch_forecasts --stream oper --start 2024-10-01 --end 2024-12-15 --dry-run
    python -m early_warning.fetch_forecasts --stream enfo --start 2024-11-22 --end 2024-12-01 --hours 0
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from .config import DEFAULT_STEPS, ECMWF_MIRRORS, FORECAST_DIR
from .ecmwf_open import STREAMS, fetch_run, parse_steps
from .sites import load_sites

COLUMNS = ["site_id", "model", "member", "run_time", "step_h", "valid_time", "tp_mm_since_run_start",
           "grid_lat", "grid_lon", "grid_dist_km", "source_last_modified", "source_host", "fetched_at"]


def run_path(stream: str, run: datetime) -> Path:
    """Archive path for one model run."""
    return FORECAST_DIR / f"model={STREAMS[stream][1]}" / f"run={run:%Y%m%d%H}.parquet"


def missing_archive_sites(path: Path, required_sites: set[str]) -> set[str]:
    """Return registry sites absent from an existing run; do not infer coverage from the filename."""
    archived = set(pd.read_parquet(path, columns=["site_id"])["site_id"])
    return required_sites - archived


def list_runs(start: str, end: str, hours: list[int]) -> list[datetime]:
    """All run times between two dates (inclusive) at the given UTC hours."""
    day = datetime.strptime(start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    last = datetime.strptime(end, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    runs = []
    while day <= last:
        runs.extend(day + timedelta(hours=h) for h in hours)
        day += timedelta(days=1)
    return runs


def process_run(stream: str, run: datetime, steps: list[int], mirror: str = "aws") -> dict:
    """Fetch one run, write its Parquet file atomically and return a log record."""
    started = time.time()
    rows, missing = fetch_run(run, stream, steps, load_sites(), mirror=mirror)
    record = {"model": STREAMS[stream][1], "run": f"{run:%Y%m%d%H}", "steps_requested": len(steps),
              "steps_missing": {str(k): v for k, v in missing.items()}, "rows": len(rows),
              "seconds": round(time.time() - started, 1)}
    # A step that failed for a transient reason (not a 404) leaves the run un-archived,
    # so the next invocation retries it instead of keeping a silently short run.
    record["archived"] = bool(rows) and all(v.startswith("404") for v in missing.values())
    if record["archived"]:
        frame = pd.DataFrame(rows)
        frame["fetched_at"] = datetime.now(timezone.utc)
        out = run_path(stream, run)
        out.parent.mkdir(parents=True, exist_ok=True)
        tmp = out.with_suffix(f".tmp{os.getpid()}")
        frame[COLUMNS].sort_values(["site_id", "member", "step_h"]).to_parquet(tmp, index=False)
        tmp.replace(out)
    return record


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stream", choices=sorted(STREAMS), required=True)
    parser.add_argument("--start", required=True, help="first run date, YYYY-MM-DD (UTC)")
    parser.add_argument("--end", required=True, help="last run date, YYYY-MM-DD (UTC)")
    parser.add_argument("--hours", default="0,12", help="run hours UTC, from 0 and 12")
    parser.add_argument("--steps", default=None, help="lead hours, e.g. '3:144:3,150:192:6'")
    parser.add_argument("--workers", type=int, default=6, help="runs processed in parallel")
    parser.add_argument("--mirror", choices=sorted(ECMWF_MIRRORS), default="aws",
                        help="host to download from; use 'google' when AWS throttles")
    parser.add_argument("--dry-run", action="store_true", help="list what would be fetched and exit")
    parser.add_argument("--refresh-sites", action="store_true",
                        help="explicitly re-download existing runs that omit registered sites (may transfer global fields)")
    args = parser.parse_args(argv)

    hours = [int(h) for h in args.hours.split(",")]
    if set(hours) - {0, 12}:
        parser.error("only the 00 and 12 UTC runs are supported")
    steps = parse_steps(args.steps or DEFAULT_STEPS[args.stream])
    runs = list_runs(args.start, args.end, hours)
    required_sites = {s.site_id for s in load_sites()}
    incomplete_sites = {r: missing_archive_sites(run_path(args.stream, r), required_sites)
                        for r in runs if run_path(args.stream, r).exists()}
    incomplete_sites = {r: missing for r, missing in incomplete_sites.items() if missing}
    if incomplete_sites:
        missing = sorted(set().union(*incomplete_sites.values()))
        message = (f"{len(incomplete_sites)} existing runs omit registered sites {', '.join(missing)}. "
                   "Existing files do not establish complete site coverage. "
                   "Use a separate backfill archive, or --refresh-sites to explicitly re-download these runs.")
        print(message)
        if not args.refresh_sites and not args.dry_run:
            parser.error("No downloads started. " + message)
    todo = [r for r in runs if not run_path(args.stream, r).exists() or
            (args.refresh_sites and r in incomplete_sites)]
    print(f"{len(runs)} runs, {len(runs) - len(todo)} already archived, {len(todo)} to fetch; "
          f"{len(steps)} steps each ({steps[0]}..{steps[-1]} h); sites: {[s.site_id for s in load_sites()]}")
    if args.dry_run or not todo:
        return 0

    log_path = FORECAST_DIR / "fetch_log.jsonl"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    incomplete = 0
    with ProcessPoolExecutor(max_workers=args.workers) as pool, open(log_path, "a", encoding="utf-8") as log:
        futures = {pool.submit(process_run, args.stream, r, steps, args.mirror): r for r in todo}
        for n, future in enumerate(as_completed(futures), 1):
            run = futures[future]
            try:
                record = future.result()
            except Exception as exc:  # keep going; the run stays un-archived and is retried next time
                record = {"model": STREAMS[args.stream][1], "run": f"{run:%Y%m%d%H}", "error": repr(exc)}
            log.write(json.dumps(record) + "\n")
            log.flush()
            bad = "error" in record or record["steps_missing"]
            incomplete += bool(bad)
            print(f"[{n}/{len(todo)}] {record['run']} "
                  + (f"INCOMPLETE {record.get('error') or list(record['steps_missing'])}" if bad
                     else f"ok {record['rows']} rows {record['seconds']}s"), flush=True)
    print(f"DONE: {len(todo) - incomplete} complete, {incomplete} incomplete or failed")
    return 1 if incomplete else 0


if __name__ == "__main__":
    sys.exit(main())
