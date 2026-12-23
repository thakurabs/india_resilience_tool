"""Site registry loader."""
from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

from .config import SITES_CSV, UNITS_CSV


@dataclass(frozen=True)
class Site:
    """One monitored site. Coordinates are WGS84 decimal degrees."""

    site_id: str
    site_name: str
    state: str
    latitude: float
    longitude: float
    short_name: str = ""
    unit_type: str = ""

    @property
    def label(self) -> str:
        """Short display name, falling back to the full name."""
        return self.short_name or self.site_name


def load_sites(path: Path = SITES_CSV, active_only: bool = True) -> list[Site]:
    """Read the site registry CSV and return the (active) sites.

    Raises:
        ValueError: on duplicate ids or coordinates outside the valid range.
    """
    sites: list[Site] = []
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            if active_only and row["active"].strip().lower() != "true":
                continue
            lat, lon = float(row["latitude"]), float(row["longitude"])
            if not (-90 <= lat <= 90 and -180 <= lon <= 360):
                raise ValueError(f"Site {row['site_id']}: invalid coordinates {lat}, {lon}")
            sites.append(Site(row["site_id"].strip(), row["site_name"].strip(), row["state"].strip(), lat, lon,
                              (row.get("short_name") or "").strip(), (row.get("unit_type") or "").strip()))
    ids = [s.site_id for s in sites]
    if len(ids) != len(set(ids)):
        raise ValueError(f"Duplicate site_id in {path}")
    if not sites:
        raise ValueError(f"No sites found in {path}")
    return sites


def load_units(path: Path = UNITS_CSV, active_only: bool = True) -> list[Site]:
    """Read the full unit list used by the current-forecast page (same CSV format as the site registry)."""
    return load_sites(path, active_only=active_only)
