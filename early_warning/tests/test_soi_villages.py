"""Survey of India village selection (CHG-0885): state matching and the 5 km circle test."""
from __future__ import annotations

from early_warning import soi_villages as sv

LAT0, LON0 = 13.0, 80.0
KM_LON = 1 / (111.32 * 0.9743700647852352)  # degrees of longitude per km at 13 N
KM_LAT = 1 / 110.57


def _square(cx_km: float, cy_km: float, half_km: float) -> list[tuple[float, float]]:
    pts = [(cx_km - half_km, cy_km - half_km), (cx_km - half_km, cy_km + half_km), (cx_km + half_km, cy_km + half_km),
           (cx_km + half_km, cy_km - half_km)]
    ring = [(LON0 + x * KM_LON, LAT0 + y * KM_LAT) for x, y in pts]
    return ring + ring[:1]


def test_state_names_match_the_download_page_labels():
    page = ('<tr><td>21.</td><td>Tamilnadu</td><td><a href="/documents/TAMILNADU.zip">Download</a></td></tr>'
            '<tr><td>1.</td><td>Andaman &amp; Nicobar Island</td>'
            '<td><a href="/documents/ANDAMAN_&amp;_NICOBAR_ISLANDS.zip">Download</a></td></tr>')
    links = sv.parse_state_links(page)
    assert links[sv.state_key("Tamil Nadu")].endswith("/documents/TAMILNADU.zip")
    assert links[sv.state_key("Andaman & Nicobar Islands")].endswith("/documents/ANDAMAN_%26_NICOBAR_ISLANDS.zip")
    assert sv.state_key("Assam") not in links


def test_circle_touch_cases():
    r = 5.0
    assert sv.touches_circle([_square(0, 0, 1)], LON0, LAT0, r)          # village around the site
    assert sv.touches_circle([_square(5.5, 0, 1)], LON0, LAT0, r)        # edge crosses the circle
    assert not sv.touches_circle([_square(8, 0, 1)], LON0, LAT0, r)      # wholly outside
    assert sv.touches_circle([_square(0, 0, 20)], LON0, LAT0, r)         # circle wholly inside one village
    # a village with a hole that contains the whole circle does not touch it
    assert not sv.touches_circle([_square(0, 0, 20), _square(0, 0, 10)[::-1]], LON0, LAT0, r)
