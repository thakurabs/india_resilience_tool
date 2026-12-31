"""Download the current Global DC Wiki public dataset and keep the India rows.

Downloads one file (about 1 MB) from the export the register offers for download
under the Open Database License; it does not scrape the website. Writes a dated CSV
and a small provenance file to ``source/``. Standard library only.

Usage: python case_study/data_centres/fetch_global_dc_wiki.py
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
import json
import urllib.request
from pathlib import Path

URL = "https://www.globaldcwiki.com/api/export.csv"
OUT = Path(__file__).resolve().parent / "source"
NEEDED = {"id", "site_name", "operator", "market", "state", "city", "position", "latitude", "longitude", "stage",
          "operational_mw", "building_mw", "contracted_mw", "announced_mw", "land_held_ha", "source"}
CREDIT = ("Global DC Wiki, globaldcwiki.com, Open Database License (ODbL) 1.0. "
          "Contains data from OpenStreetMap, ODbL, (c) OpenStreetMap contributors, and Wikidata, CC0.")


def main() -> None:
    """Fetch, check and save today's India rows."""
    request = urllib.request.Request(URL, headers={"User-Agent": "Mozilla/5.0 (dataset download)"})
    with urllib.request.urlopen(request, timeout=60) as response:
        raw = response.read()
        modified = response.headers.get("Last-Modified")
    lines = raw.decode("utf-8-sig").splitlines(keepends=True)
    notes = [line.strip() for line in lines if line.startswith("#")]
    rows = list(csv.DictReader(io.StringIO("".join(line for line in lines if not line.startswith("#")))))
    if not rows or not NEEDED <= set(rows[0]):
        raise SystemExit(f"Unexpected columns: {list(rows[0]) if rows else 'no rows'}")
    india = sorted((r for r in rows if r["market"] == "India"), key=lambda r: r["id"])
    if len(india) < 100:
        raise SystemExit(f"Only {len(india)} India rows; not saving a partial file")
    today = dt.date.today().isoformat()
    OUT.mkdir(exist_ok=True)
    with (OUT / f"global_dc_wiki_india_{today}.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(india)
    info = {"url": URL, "downloaded": today, "last_modified_header": modified, "file_notes": notes, "rows_all": len(rows),
            "rows_india": len(india), "sha256_of_download": hashlib.sha256(raw).hexdigest(), "credit": CREDIT}
    (OUT / f"global_dc_wiki_india_{today}.json").write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(info, indent=2))


if __name__ == "__main__":
    main()
