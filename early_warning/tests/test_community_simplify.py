"""Regression guard for CHG-0855: closed rings (ponds, tanks) must keep their shape when simplified."""
from __future__ import annotations

import math

from early_warning.community import _simplify


def _square_pond(side_deg: float = 0.002, per_side: int = 10) -> list[tuple[float, float]]:
    x0, y0 = 80.0, 13.0
    pts = []
    for i in range(per_side):
        pts.append((x0 + side_deg * i / per_side, y0))
    for i in range(per_side):
        pts.append((x0 + side_deg, y0 + side_deg * i / per_side))
    for i in range(per_side):
        pts.append((x0 + side_deg * (1 - i / per_side), y0 + side_deg))
    for i in range(per_side):
        pts.append((x0, y0 + side_deg * (1 - i / per_side)))
    return pts + [pts[0]]


def test_closed_ring_keeps_corners_and_stays_closed():
    out = _simplify(_square_pond())
    assert out[0] == out[-1]
    assert len({tuple(p) for p in out}) == 4  # the four corners survive; collinear points go


def test_closed_ring_keeps_its_area():
    ring = _square_pond()
    out = _simplify(ring)
    area = lambda r: abs(sum(x1 * y2 - x2 * y1 for (x1, y1), (x2, y2) in zip(r, r[1:]))) / 2  # noqa: E731
    assert math.isclose(area(out), area(ring), rel_tol=0.02)


def test_open_line_unchanged_behaviour():
    line = [(80.0, 13.0), (80.001, 13.00001), (80.002, 13.0)]
    assert _simplify(line) == [[80.0, 13.0], [80.002, 13.0]]


def test_small_pond_below_tolerance_is_kept_not_erased():
    pond = _square_pond(side_deg=0.0003, per_side=3)  # about 33 m across, under the ~40 m tolerance
    out = _simplify(pond)
    assert out[0] == out[-1] and len({tuple(p) for p in out}) >= 3
