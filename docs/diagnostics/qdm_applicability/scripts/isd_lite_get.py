"""Download NOAA ISD-Lite station files for the wet-bulb station checks (CHG-0714, CHG-0716).

ISD-Lite: hourly (often 3-hourly in India) air temperature and dewpoint, tenths of degC, UTC.
https://www.ncei.noaa.gov/pub/data/noaa/isd-lite/YYYY/USAF-WBAN-YYYY.gz

Never replaces a file: an existing target is skipped; downloads go to a .part file and are renamed
only when complete and gzip-valid. Station-years that NOAA does not hold (HTTP 404) are listed in
missing*.txt. Station ids verified against isd-history.csv (same directory) on 2026-10-18.

Modes:
  (default)  the 8 CHG-0714 stations, 1990-2010.
  --screen   CHG-0716 stage 1: every Indian station in isd-history.csv below 30N whose record spans
             1990-2010, sample years 2000 and 2008 only; writes screen.csv with valid days per year
             (>= 4 observations with T and Td in >= 3 of the 4 six-hour blocks of the IST day) and
             passes = mean valid-day share over the two years >= 0.5.
  --full     CHG-0716 stage 2: 1990-2010 for every station that passed in screen.csv.
At most --threads downloads run at once (default 4).

Usage: python isd_lite_get.py [--screen | --full] [--dest D:/projects/irt_data/isd_lite_india] [--threads 4]
"""
from __future__ import annotations

import argparse
import gzip
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np
import pandas as pd

URL = "https://www.ncei.noaa.gov/pub/data/noaa/isd-lite/{y}/{usaf}-{wban}-{y}.gz"
STATIONS = {
    "jaisalmer": "423280", "barmer": "424350", "bikaner": "421650", "phalodi": "422370",
    "kolkata": "428090", "lucknow": "423690", "bhubaneswar": "429710", "tezpur": "424150",
}
YEARS = range(1990, 2011)
SCREEN_YEARS = (2000, 2008)
PASS_SHARE = 0.5


def fetch(url: str, out: Path) -> str:
    """Download url to out unless out exists. Returns 'skip', 'ok' or 'missing'."""
    if out.exists():
        return "skip"
    part = out.with_suffix(out.suffix + ".part")
    try:
        with urllib.request.urlopen(url, timeout=60) as r:
            part.write_bytes(r.read())
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return "missing"
        raise
    with gzip.open(part) as g:  # raises if truncated
        g.read()
    part.rename(out)
    return "ok"


def candidates(dest: Path) -> pd.DataFrame:
    """Indian stations below 30N whose isd-history record spans 1990-2010."""
    h = pd.read_csv(dest / "isd-history.csv", dtype=str)
    h = h[h.CTRY == "IN"].copy()
    h["LAT"], h["LON"] = h.LAT.astype(float), h.LON.astype(float)
    h["ELEV"] = pd.to_numeric(h["ELEV(M)"], errors="coerce")
    h = h[(h.BEGIN <= "19901231") & (h.END >= "20101231") & h.LAT.between(6, 30) & h.LON.between(68, 98)]
    return h[["USAF", "WBAN", "STATION NAME", "LAT", "LON", "ELEV"]].rename(columns={"STATION NAME": "NAME"})


def valid_days(f: Path) -> int:
    """Days in one ISD-Lite year file with >= 4 T+Td observations in >= 3 IST six-hour blocks."""
    if not f.exists():
        return 0
    with gzip.open(f, "rt") as g:
        a = np.loadtxt(g, usecols=range(6), dtype=float, ndmin=2)
    a = a[(a[:, 4] > -9999) & (a[:, 5] > -9999)]
    if len(a) == 0:
        return 0
    t = pd.to_datetime(dict(year=a[:, 0], month=a[:, 1], day=a[:, 2], hour=a[:, 3])) + pd.Timedelta(hours=5, minutes=30)
    d = pd.DataFrame({"day": t.dt.floor("D"), "blk": t.dt.hour // 6})
    g = d.groupby("day").agg(n=("blk", "size"), b=("blk", "nunique"))
    return int(((g.n >= 4) & (g.b >= 3)).sum())


def run(jobs: list[tuple[str, str, int]], dest: Path, threads: int, log: str) -> None:
    """Fetch (usaf, wban, year) jobs; list 404s in dest/log (never overwritten)."""
    def one(j):
        u, w, y = j
        return j, fetch(URL.format(y=y, usaf=u, wban=w), dest / f"{u}-{w}-{y}.gz")
    got, missing = {"ok": 0, "skip": 0, "missing": 0}, []
    with ThreadPoolExecutor(threads) as ex:
        for i, (j, r) in enumerate(ex.map(one, jobs), 1):
            got[r] += 1
            if r == "missing":
                missing.append(" ".join(map(str, j)))
            if i % 200 == 0:
                print(f"  {i}/{len(jobs)} {got}", flush=True)
    print(f"files: new {got['ok']}  existing {got['skip']}  not held {got['missing']}", flush=True)
    m = dest / log
    if missing and not m.exists():
        m.write_text("\n".join(missing) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dest", default="D:/projects/irt_data/isd_lite_india")
    ap.add_argument("--threads", type=int, default=4)
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--screen", action="store_true")
    mode.add_argument("--full", action="store_true")
    a = ap.parse_args()
    dest = Path(a.dest)
    dest.mkdir(parents=True, exist_ok=True)

    if a.screen:
        c = candidates(dest)
        print(f"candidates: {len(c)}", flush=True)
        run([(u, w, y) for u, w in zip(c.USAF, c.WBAN) for y in SCREEN_YEARS], dest, a.threads, "missing_screen.txt")
        for y in SCREEN_YEARS:
            c[f"valid_{y}"] = [valid_days(dest / f"{u}-{w}-{y}.gz") for u, w in zip(c.USAF, c.WBAN)]
        c["share"] = c[[f"valid_{y}" for y in SCREEN_YEARS]].sum(axis=1) / 731
        c["passes"] = c.share >= PASS_SHARE
        out = dest / "screen.csv"
        if out.exists():
            raise SystemExit(f"{out} exists; not replacing it")
        c.to_csv(out, index=False)
        print(f"passed: {int(c.passes.sum())} of {len(c)} -> {out}", flush=True)
        return

    if a.full:
        c = pd.read_csv(dest / "screen.csv", dtype={"USAF": str, "WBAN": str})
        c = c[c.passes]
        print(f"stations: {len(c)}", flush=True)
        run([(u, w, y) for u, w in zip(c.USAF, c.WBAN) for y in YEARS], dest, a.threads, "missing_full.txt")
        return

    run([(u, "99999", y) for u in STATIONS.values() for y in YEARS], dest, a.threads, "missing.txt")


if __name__ == "__main__":
    main()
