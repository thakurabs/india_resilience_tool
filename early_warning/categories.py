"""Plain-language classes used in the bulletin and Dashboard (CHG-1062, user decisions 2026-12-02).

Heavy rain, two tiers (IMD 24 h rainfall classes)
    * "warning": the upper end of the likely rain at the site (75th percentile of the forecasts,
      ``rain_high_mm``) reaches IMD heavy rain, 64.5 mm. Class from that amount.
    * "nearby": no warning, but the "possible" amount (wettest 1 in 10 ECMWF forecasts within 25 km,
      ``rain_possible_mm``) reaches 64.5 mm. Class from that amount.
    IMD classes: heavy 64.5-115.5 mm, very heavy 115.6-204.4 mm, extremely heavy 204.5 mm or more.
    Day-1 check against IMD gridded rainfall at the 36 sites, Feb 2024-Nov 2026 (ECMWF 51 members;
    the bulletin pools 81): the site trigger fired 1.7 times per site per year and heavy rain followed
    43 % of the time (24 % of heavy days caught); the 25 km trigger fired 6.3 times, 22 % followed
    (47 % caught). Later days are less reliable.

Wind (Beaufort scale)
    Force 0-12 from the mean wind speed (WMO practice: 10-minute mean at 10 m; here the bulletin's
    daily mean 10 m wind), with the standard knot bands (US NWS / UK Met Office tables). Gusts are
    not classified.
"""
from __future__ import annotations

import numpy as np

HEAVY_MM = 64.5
#: (lower bound mm, IMD class) for 24 h rainfall at a place.
IMD_RAIN_CLASSES = [(64.5, "Heavy"), (115.6, "Very heavy"), (204.5, "Extremely heavy")]
#: (lower bound in knots, force, name), standard Beaufort bands.
BEAUFORT = [(0, 0, "Calm"), (1, 1, "Light air"), (4, 2, "Light breeze"), (7, 3, "Gentle breeze"),
            (11, 4, "Moderate breeze"), (17, 5, "Fresh breeze"), (22, 6, "Strong breeze"), (28, 7, "Near gale"),
            (34, 8, "Gale"), (41, 9, "Strong gale"), (48, 10, "Storm"), (56, 11, "Violent storm"),
            (64, 12, "Hurricane force")]
KMH_PER_KNOT = 1.852


def _finite(v) -> bool:
    try:
        return v is not None and bool(np.isfinite(float(v)))
    except (TypeError, ValueError):
        return False


def imd_rain_class(mm) -> str | None:
    """IMD class of a 24 h amount ("Heavy", "Very heavy", "Extremely heavy"), None below 64.5 mm."""
    if not _finite(mm):
        return None
    name = None
    for low, label in IMD_RAIN_CLASSES:
        if float(mm) >= low:
            name = label
    return name


def heavy_rain_tier(rain_high_mm, rain_possible_mm) -> tuple[str | None, str | None, float | None]:
    """(tier, IMD class, amount): ("warning", class, likely upper end), ("nearby", class, possible
    amount) or (None, None, None)."""
    if _finite(rain_high_mm) and float(rain_high_mm) >= HEAVY_MM:
        return "warning", imd_rain_class(rain_high_mm), float(rain_high_mm)
    if _finite(rain_possible_mm) and float(rain_possible_mm) >= HEAVY_MM:
        return "nearby", imd_rain_class(rain_possible_mm), float(rain_possible_mm)
    return None, None, None


def beaufort(kmh) -> tuple[int | None, str | None]:
    """(force, name) for a mean wind speed in km/h, by whole knots; (None, None) when missing."""
    if not _finite(kmh) or float(kmh) < 0:
        return None, None
    kt = int(round(float(kmh) / KMH_PER_KNOT))
    force, name = 0, "Calm"
    for low, f, label in BEAUFORT:
        if kt >= low:
            force, name = f, label
    return force, name
