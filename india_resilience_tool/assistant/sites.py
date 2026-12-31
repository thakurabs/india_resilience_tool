"""C-07 site input: place a named site given by latitude and longitude in its published block (wave 3).

Design ``assistant/design_wave3.md`` §1 and ``docs/product_direction.md`` §4.5: values are reported for the
block containing each site, and every answer says so; sites in one block share values. A point outside every
published block (at sea, outside India, or with latitude and longitude swapped) is refused honestly and never
moved to the nearest block. The model reads the sites from the user's words; code checks that each number is
written in the message (``numbers_in_words``) and does the placement.
"""

from __future__ import annotations

import json
import re
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

from india_resilience_tool.assistant.data import Place

_NUMBER = re.compile(r"[−-]?\d+(?:\.\d+)?")


@dataclass(frozen=True)
class Site:
    """A site as the user named it: a label and a point in decimal degrees."""

    name: str
    lat: float
    lon: float


@dataclass(frozen=True)
class Placement:
    """Where a site falls: its published block, or the reason it could not be placed."""

    site: Site
    place: Optional[Place]
    reason: Optional[str] = None

    def sentence(self) -> str:
        """One plain line for the answer."""
        if self.place is None:
            return f"{self.site.name} ({self.site.lat:g}, {self.site.lon:g}): {self.reason}"
        return (f"{self.site.name} ({self.site.lat:g}, {self.site.lon:g}) is in {self.place.block} block, "
                f"{self.place.district} district, {self.place.state}")


OUTSIDE = ("this point is not inside any published Indian block (it may be at sea or outside India, or the "
           "latitude and longitude may be the wrong way round), so IRT has no values for it")
BAD_POINT = "these are not valid coordinates (latitude must be between -90 and 90, longitude between -180 and 180)"
SWAPPED = ("these numbers look like longitude and latitude the wrong way round (swapped, they would fall inside "
           "India); please give latitude first, so IRT does not guess the site")
SAME_BLOCK = ("{names} are in the same block, so IRT shows the same values for them: it cannot tell places apart "
              "inside one block.")
BLOCK_NOTE = "Values are for the whole block that contains each site, not for the site itself."


def numbers_in_words(site: Site, words: str) -> bool:
    """True when both coordinates are written in the user's words (a check of stated numbers, like a threshold)."""
    written = [float(n.replace("−", "-")) for n in _NUMBER.findall(words)]
    return all(any(abs(value - w) < 1e-9 or abs(abs(value) - abs(w)) < 1e-9 for w in written)
               for value in (site.lat, site.lon))


def same_block_notes(placements: list[Placement]) -> list[str]:
    """One note per block that holds two or more of the sites."""
    groups: dict[str, list[str]] = {}
    for placement in placements:
        if placement.place is not None:
            groups.setdefault(placement.place.key, []).append(placement.site.name)
    return [SAME_BLOCK.format(names=" and ".join(names)) for names in groups.values() if len(names) > 1]


class SiteLocator:
    """Point-in-polygon placement on the published block geometry, built on first use."""

    def __init__(self, geometry_files: list[Path], blocks: list[Place]) -> None:
        self.files = [Path(path) for path in geometry_files]
        self._by_key = {place.key: place for place in blocks}
        self._tree: Any = None
        self._shapes: list[Any] = []
        self._keys: list[str] = []
        self._lock = threading.Lock()

    def _build(self) -> None:
        from shapely import STRtree
        from shapely.geometry import shape
        for path in self.files:
            for feature in json.loads(path.read_text(encoding="utf-8")).get("features") or []:
                key = (feature.get("properties") or {}).get("block_key")
                if key in self._by_key and feature.get("geometry"):
                    self._shapes.append(shape(feature["geometry"]))
                    self._keys.append(key)
        self._tree = STRtree(self._shapes)

    def locate(self, sites: list[Site]) -> list[Placement]:
        """Each site's block; a point outside every block, or an invalid point, gets a reason instead."""
        from shapely.geometry import Point
        with self._lock:
            if self._tree is None:
                self._build()
        out: list[Placement] = []
        for site in sites:
            if not (-90 <= site.lat <= 90 and -180 <= site.lon <= 180):
                out.append(Placement(site, None, BAD_POINT))
                continue
            point = Point(site.lon, site.lat)
            hits = [i for i in self._tree.query(point) if self._shapes[i].covers(point)]
            if hits:
                out.append(Placement(site, self._by_key[self._keys[min(hits)]]))
                continue
            swapped = Point(site.lat, site.lon)
            if any(self._shapes[i].covers(swapped) for i in self._tree.query(swapped)):
                out.append(Placement(site, None, SWAPPED))  # reported, never placed on a guess
            else:
                out.append(Placement(site, None, OUTSIDE))
        return out


def site_record(placement: Placement) -> dict[str, Any]:
    """The structured site for ``Answer.sites``: label, point, published place and status.

    Status is 'placed', 'invalid_coordinates' or 'outside_coverage' (a point at sea and a point on land abroad are
    not told apart: the bundle has no land mask).
    """
    place = placement.place
    status = "placed" if place is not None else ("invalid_coordinates" if placement.reason in (BAD_POINT, SWAPPED)
                                                 else "outside_coverage")
    return {"label": placement.site.name, "lat": placement.site.lat, "lon": placement.site.lon,
            "state": place.state if place else None, "district": place.district if place else None,
            "block": place.block if place else None, "status": status}


def same_block_groups(placements: list[Placement]) -> list[list[str]]:
    """Site labels grouped by shared block (groups of two or more)."""
    groups: dict[str, list[str]] = {}
    for placement in placements:
        if placement.place is not None:
            groups.setdefault(placement.place.key, []).append(placement.site.name)
    return [names for names in groups.values() if len(names) > 1]
