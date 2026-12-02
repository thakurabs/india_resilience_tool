"""Tests for early_warning.categories (CHG-1062): IMD rain classes, heavy-rain tiers, Beaufort."""
from __future__ import annotations

import pandas as pd
import pytest

from early_warning import categories as c


def test_imd_rain_class_edges():
    assert c.imd_rain_class(64.4) is None and c.imd_rain_class(64.5) == "Heavy"
    assert c.imd_rain_class(115.5) == "Heavy" and c.imd_rain_class(115.6) == "Very heavy"
    assert c.imd_rain_class(204.4) == "Very heavy" and c.imd_rain_class(204.5) == "Extremely heavy"
    assert c.imd_rain_class(float("nan")) is None and c.imd_rain_class(None) is None


def test_heavy_rain_tiers():
    assert c.heavy_rain_tier(70.0, 150.0) == ("warning", "Heavy", 70.0)       # site amount decides the class
    assert c.heavy_rain_tier(30.0, 130.0) == ("nearby", "Very heavy", 130.0)
    assert c.heavy_rain_tier(30.0, 64.4) == (None, None, None)
    assert c.heavy_rain_tier(float("nan"), float("nan")) == (None, None, None)
    assert c.heavy_rain_tier(None, 70.0)[0] == "nearby"


@pytest.mark.parametrize("kmh,force,name", [(0.0, 0, "Calm"), (0.8, 0, "Calm"), (1.0, 1, "Light air"),
                                            (7.4, 2, "Light breeze"), (13.0, 3, "Gentle breeze"),
                                            (20.4, 4, "Moderate breeze"), (40.0, 6, "Strong breeze"),
                                            (63.0, 8, "Gale"), (118.6, 12, "Hurricane force")])
def test_beaufort_bands_by_whole_knots(kmh, force, name):
    assert c.beaufort(kmh) == (force, name)


def test_beaufort_missing_and_negative():
    assert c.beaufort(float("nan")) == (None, None) and c.beaufort(None) == (None, None) and c.beaufort(-1) == (None, None)
