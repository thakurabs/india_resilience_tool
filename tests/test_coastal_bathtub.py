"""Attenuated connected bathtub (CHG-0811): connectivity, attenuation and level contracts."""

import numpy as np
import pytest

from tools.coastal import bathtub


def strip(ground_row, conduit_cols=()):
    """One-row domain with the ocean seed in column 0."""
    ground = np.array([ground_row], dtype=float)
    conduit = np.zeros_like(ground, dtype=bool)
    conduit[0, 0] = True
    for c in conduit_cols:
        conduit[0, c] = True
    ground[conduit] = np.nan
    return ground, conduit


def seed(shape, level, cells=((0, 0),)):
    s = np.full(shape, np.nan)
    for rc in cells:
        s[rc] = level
    return s


def test_linear_attenuation_gives_exact_depths_on_flat_land():
    ground, conduit = strip([0, 0, 0, 0, 0, 0])
    surface = bathtub.attenuated_flood(ground, seed(ground.shape, 0.3), conduit, 1000.0, 1000.0, 0.1)
    depth = bathtub.land_depth(surface, ground, conduit)
    # 1 km per step at 0.1 m/km: 0.2, 0.1, then the surface reaches the ground and stops.
    np.testing.assert_allclose(depth[0, 1:], [0.2, 0.1, 0.0, 0.0, 0.0], atol=1e-12)
    assert np.isnan(depth[0, 0])  # open water is not land


def test_zero_rate_is_plain_connected_bathtub():
    ground, conduit = strip([0, 0.5, 0.9, 0.2])
    surface = bathtub.attenuated_flood(ground, seed(ground.shape, 1.0), conduit, 30.0, 30.0, 0.0)
    depth = bathtub.land_depth(surface, ground, conduit)
    np.testing.assert_allclose(depth[0, 1:], [0.5, 0.1, 0.8])


def test_depression_behind_a_ridge_stays_dry():
    ground, conduit = strip([0, 2.0, -1.0, -1.0])
    surface = bathtub.attenuated_flood(ground, seed(ground.shape, 1.0), conduit, 30.0, 30.0, 0.0)
    depth = bathtub.land_depth(surface, ground, conduit)
    np.testing.assert_array_equal(depth[0, 1:], [0.0, 0.0, 0.0])


def test_river_conduit_carries_water_through_a_ridge():
    ground, conduit = strip([0, 5.0, 0.0], conduit_cols=(1,))
    surface = bathtub.attenuated_flood(ground, seed(ground.shape, 1.0), conduit, 30.0, 30.0, 0.0)
    assert bathtub.land_depth(surface, ground, conduit)[0, 2] == pytest.approx(1.0)


def test_unknown_ground_blocks_flow():
    ground, conduit = strip([0, np.nan, 0.0])
    surface = bathtub.attenuated_flood(ground, seed(ground.shape, 1.0), conduit, 30.0, 30.0, 0.0)
    depth = bathtub.land_depth(surface, ground, conduit)
    assert np.isnan(depth[0, 1]) and depth[0, 2] == 0.0


def test_diagonal_contact_does_not_leak():
    ground = np.array([[np.nan, 9.0], [9.0, 0.0]])
    conduit = np.array([[True, False], [False, False]])
    surface = bathtub.attenuated_flood(ground, seed(ground.shape, 1.0), conduit, 30.0, 30.0, 0.0)
    assert bathtub.land_depth(surface, ground, conduit)[1, 1] == 0.0


def test_highest_of_competing_seed_paths_wins():
    ground, conduit = strip([0, 0, 0, 0], conduit_cols=(3,))
    s = seed(ground.shape, 0.5)
    s[0, 3] = 1.0
    surface = bathtub.attenuated_flood(ground, s, conduit, 1000.0, 1000.0, 0.1)
    np.testing.assert_allclose(surface[0, 1:3], [0.8, 0.9])


def test_per_row_cell_width_controls_east_west_drop():
    ground = np.zeros((2, 2))
    ground[:, 0] = np.nan
    conduit = np.zeros((2, 2), dtype=bool)
    conduit[:, 0] = True
    s = np.where(conduit, 1.0, np.nan)
    surface = bathtub.attenuated_flood(ground, s, conduit, np.array([1000.0, 2000.0]), 1e9, 0.1)
    np.testing.assert_allclose(surface[:, 1], [0.9, 0.8])


@pytest.mark.parametrize("rate", [-0.1, np.nan])
def test_invalid_rate_raises(rate):
    ground, conduit = strip([0, 0])
    with pytest.raises(ValueError):
        bathtub.attenuated_flood(ground, seed(ground.shape, 1.0), conduit, 30.0, 30.0, rate)


def test_misaligned_inputs_raise():
    with pytest.raises(ValueError):
        bathtub.attenuated_flood(np.zeros((2, 2)), np.zeros((2, 3)), np.zeros((2, 2), bool), 1.0, 1.0, 0.0)


def test_no_seeds_floods_nothing():
    ground, conduit = strip([0, 0])
    surface = bathtub.attenuated_flood(ground, np.full(ground.shape, np.nan), conduit, 30.0, 30.0, 0.0)
    assert np.isnan(surface).all()
    np.testing.assert_array_equal(bathtub.land_depth(surface, ground, conduit)[0, 1:], [0.0])


def test_ocean_from_edge_excludes_inland_lake_and_small_edge_water():
    water = np.zeros((6, 6), dtype=bool)
    water[:, 4:] = True        # sea along the east edge
    water[2:4, 1:3] = True     # inland lake
    water[0, 0] = True         # tiny edge pond
    ocean = bathtub.ocean_from_edge(water)
    assert ocean[:, 4:].all() and not ocean[2:4, 1:3].any() and not ocean[0, 0]


GAUGES = {
    "Cochin": {"lat": 10.0, "uplift_m": 1.0},
    "Mangalore": {"lat": 12.9, "uplift_m": 2.0},
    "Mormugao": {"lat": 15.4, "uplift_m": 1.4},
    "Mumbai": {"lat": 18.9, "uplift_m": 1.2},
    "Bhavnagar": {"lat": 21.8, "uplift_m": 2.4},
    "Chennai": {"lat": 13.1, "uplift_m": 0.6},
    "Visakhapatnam": {"lat": 17.7, "uplift_m": 1.0},
    "Paradip": {"lat": 20.3, "uplift_m": 1.0},
    "Diamond Harbour": {"lat": 22.2, "uplift_m": 0.7},
    "Port Blair": {"lat": 11.6, "uplift_m": 0.8},
    "Minicoy": {"lat": 8.3, "uplift_m": 1.5},
}


def test_uplift_interpolates_within_coast_and_holds_beyond_end_gauges():
    points = [
        {"state": "Karnataka", "lat": 11.45},     # midway Cochin-Mangalore
        {"state": "Kerala", "lat": 8.5},          # south of Cochin: held
        {"state": "Tamil Nadu", "lat": 8.5},      # east coast, south of Chennai: held
        {"state": "Odisha", "lat": 21.25},        # midway Paradip-Diamond Harbour
        {"state": "Lakshadweep", "lat": 10.5},
        {"state": "Andaman & Nicobar Islands", "lat": 13.0},
    ]
    np.testing.assert_allclose(bathtub.upper_uplift(points, GAUGES), [1.5, 1.0, 0.6, 0.85, 1.5, 0.8])


def test_uplift_rejects_state_off_any_coast():
    with pytest.raises(ValueError, match="coastal segment"):
        bathtub.upper_uplift([{"state": "Bihar", "lat": 25.0}], GAUGES)


def test_shipped_incois_anchors_are_internally_consistent():
    """Guard the upper-estimate table: uplift excludes the 2020 MSL term (no SLR double count)."""
    from pathlib import Path

    import yaml

    path = Path(__file__).resolve().parents[1] / "examples/coastal/incois_esl100_baseline_2025.yml"
    gauges = yaml.safe_load(path.read_text())["gauges"]
    assert set(gauges) == set(bathtub.WEST_GAUGES + bathtub.EAST_GAUGES + tuple(bathtub.ISLAND_GAUGE.values()))
    for name, g in gauges.items():
        assert g["uplift_m"] == pytest.approx(g["esl"] - g["msl"] - g["coast_rp_rp100"], abs=1e-6), name
        # Published ESL is a refitted GEV median, not an exact sum (Bhavnagar differs by 0.02 m);
        # the tolerance catches transcription slips, not that construction detail.
        assert g["esl"] == pytest.approx(g["msl"] + g["tide"] + g["ce"], abs=0.03), name
        assert isinstance(g["coast_rp_index"], int), name


def test_union_water_adds_creeks_mapped_only_by_the_other_product():
    """Regression guard (CHG-0811): DeltaDTM's own mask missed creeks and cut inland flooding ~90%."""
    pytest.importorskip("rasterio")
    from rasterio.crs import CRS
    from rasterio.transform import from_origin

    from tools.coastal import bathtub_calibration as bc

    # PROJ-string CRS avoids an EPSG database lookup (the irt env proj.db layout issue).
    transform = from_origin(86.0, 20.1, 0.001, 0.001)
    crs = CRS.from_string("+proj=longlat +datum=WGS84 +no_defs")
    ground = np.zeros((3, 4))
    ocean = np.zeros((3, 4), dtype=bool)
    ocean[:, 0] = True
    primary = dict(ground=np.where(ocean, np.nan, ground), conduit=ocean.copy(), ocean=ocean.copy(), transform=transform, crs=crs)
    creek = ocean.copy()
    creek[1, 1:3] = True
    other = dict(ground=np.where(creek, np.nan, ground), conduit=creek, ocean=ocean.copy(), transform=transform, crs=crs)
    merged = bc.union_water(primary, other)
    assert merged["conduit"][1, 1:3].all() and np.isnan(merged["ground"][1, 1:3]).all()
    assert not merged["conduit"][0, 1:].any()


def test_seed_levels_are_fixed_and_interior_sea_is_not_needed():
    """Neighbouring seeds keep their own level; land takes the best frontier path."""
    ground = np.full((1, 4), np.nan)
    ground[0, 3] = 0.0
    conduit = np.array([[True, True, True, False]])
    s = np.array([[2.0, 1.0, 0.5, np.nan]])
    surface = bathtub.attenuated_flood(ground, s, conduit, 1000.0, 1000.0, 0.1)
    np.testing.assert_allclose(surface[0, :3], [2.0, 1.0, 0.5])
    assert surface[0, 3] == pytest.approx(0.4)


# --- CHG-0813d: cross-tile exchange reproduces a single global run ------------------

@pytest.mark.parametrize("rate", [0.0, 0.2])
def test_tiled_exchange_matches_global_flood(rate):
    """Regression guard: tiles exchanging edge water must reproduce one global run.

    Three tiles in a row, each seeing only its core plus a small halo; the sea is
    only in the left tile. Mirrors ``national_run``: every re-run seeds ALL shared
    cells where the neighbour has water, at max(neighbour, own previous), and is
    triggered only by a real improvement. (Seeding only the newly improved cells
    dropped earlier water and made tiles flip-flop forever: found 2026-11-09.)
    """
    from tools.coastal import bathtub

    rng = np.random.default_rng(3)
    rows, cols, core, halo = 40, 180, 60, 5
    ground = 0.3 + 0.5 * rng.random((rows, cols))
    ground[:, :4] = np.nan
    ground[:, -4:] = np.nan                                  # a second, lower sea on the right
    ground[15:25, 70:75] = 5.0                               # hills inside other tiles
    ground[5:35, 125:128] = 5.0
    conduit = np.zeros((rows, cols), dtype=bool)
    conduit[:, :4] = True
    conduit[:, -4:] = True
    conduit[30, 4:170] = True                                # a long river crossing every tile edge
    ground[30, 4:170] = np.nan
    seed = np.full((rows, cols), np.nan)
    seed[:, :4] = 1.5
    seed[:, -4:] = 1.0                                       # the middle tile is fed from both sides
    kw = dict(dx_m=30.0, dy_m=30.0, rate_m_per_km=rate)
    truth = bathtub.attenuated_flood(ground, seed, conduit, **kw)

    names = ["A", "B", "C"]
    cores = {n: (i * core, (i + 1) * core) for i, n in enumerate(names)}
    spans = {n: (max(a - halo, 0), min(b + halo, cols)) for n, (a, b) in cores.items()}
    surf = {n: bathtub.attenuated_flood(ground[:, a:b], seed[:, a:b], conduit[:, a:b], **kw)
            for n, (a, b) in spans.items()}
    for _ in range(20):
        changed = False
        for t in names:
            a, b = spans[t]
            rr_all, cc_all, vv_all, improved = [], [], [], False
            for other in names:
                if other == t:
                    continue
                oa, _ = spans[other]
                ca, cb = cores[other]
                lo, hi = max(a, ca), min(b, cb)
                if hi <= lo:
                    continue
                # as stored by national_run: floored to whole centimetres, 1 cm tolerance
                theirs = np.floor(surf[other][:, lo - oa:hi - oa] * 100.0) / 100.0
                mine = np.floor(surf[t][:, lo - a:hi - a] * 100.0) / 100.0
                ok = np.isfinite(theirs)
                improved |= bool((ok & (~np.isfinite(mine) | (theirs > mine + 0.01 + 1e-9))).any())
                rr, cc = np.nonzero(ok)
                vv = np.where(np.isfinite(mine[rr, cc]), np.maximum(theirs[rr, cc], mine[rr, cc]), theirs[rr, cc])
                rr_all.append(rr); cc_all.append(cc + (lo - a)); vv_all.append(vv)
            if not improved:
                continue
            s = bathtub.with_boundary_seeds(seed[:, a:b], np.concatenate(rr_all), np.concatenate(cc_all),
                                            np.concatenate(vv_all))
            surf[t] = bathtub.attenuated_flood(ground[:, a:b], s, conduit[:, a:b], **kw)
            changed = True
        if not changed:
            break
    else:
        pytest.fail("tiled exchange did not converge")
    tiled = np.concatenate([surf["A"][:, :core], surf["B"][:, halo:halo + core], surf["C"][:, halo:]], axis=1)
    assert not (np.isfinite(tiled) & ~np.isfinite(truth)).any()      # never floods a cell truth keeps dry
    missed = np.isfinite(truth) & ~np.isfinite(tiled)                # only cells truth clears by < 2 cm
    floor = np.where(conduit, -np.inf, ground)
    assert np.all(truth[missed] - floor[missed] < 0.02 + 1e-9)
    assert missed.sum() <= 0.001 * truth.size
    both = np.isfinite(truth) & np.isfinite(tiled)
    assert np.all(tiled[both] <= truth[both] + 1e-9)          # never overstates water
    assert np.all(tiled[both] >= truth[both] - 0.02 - 1e-9)   # within the 1 cm storage + 1 cm tolerance
    if rate == 0.0:  # the case that failed before CHG-0813d: water must reach the far tile
        assert np.isfinite(truth[:, 2 * core + 10:]).any()


def test_with_boundary_seeds_keeps_the_higher_level():
    from tools.coastal import bathtub

    seed = np.array([[np.nan, 1.0, np.nan]])
    out = bathtub.with_boundary_seeds(seed, np.array([0, 0]), np.array([1, 2]), np.array([0.5, 0.8]))
    np.testing.assert_allclose(out, [[np.nan, 1.0, 0.8]], equal_nan=True)
    assert np.isnan(seed[0, 2])                               # input not modified


# --- CHG-0956: each cell judged against its own local level (Climate Central) -------

def _two_coasts(land_ground=2.5):
    """One row: high-level sea on the left (3.0), low-level sea on the right (2.0).

    Columns 0 and 9 are sea; land 1..8; columns 1..4 belong to the left coast's
    level, 5..8 to the right coast's.
    """
    ground = np.full((1, 10), land_ground)
    conduit = np.zeros_like(ground, dtype=bool)
    conduit[0, [0, 9]] = True
    ground[conduit] = np.nan
    local = np.array([[3.0] * 5 + [2.0] * 5])
    seed_level = np.full_like(ground, np.nan)
    seed_level[0, 0], seed_level[0, 9] = 3.0, 2.0
    return ground, conduit, local, seed_level


def test_local_level_does_not_spread_higher_level_onto_lower_coast():
    """Regression guard for the v4 defect: head-of-Bay water flooding lower-level deltas."""
    ground, conduit, local, seed_level = _two_coasts()
    surface = bathtub.local_level_flood(ground, local, conduit, seed_level)
    depth = bathtub.land_depth(surface, ground, conduit)
    np.testing.assert_allclose(depth[0, 1:5], 0.5)
    np.testing.assert_allclose(depth[0, 5:9], 0.0)
    # the max-surface flood (v4 behaviour) spreads the 3.0 m level across all land
    old = bathtub.land_depth(bathtub.attenuated_flood(ground, seed_level, conduit, 30.0, 30.0, 0.0),
                             ground, conduit)
    np.testing.assert_allclose(old[0, 5:9], 0.5)


def test_local_level_depth_uses_own_level_not_seed_level():
    ground, conduit, local, seed_level = _two_coasts(land_ground=1.5)
    surface = bathtub.local_level_flood(ground, local, conduit, seed_level)
    np.testing.assert_allclose(surface[0, 1:5], 3.0)
    np.testing.assert_allclose(surface[0, 5:9], 2.0)
    np.testing.assert_allclose(surface[0, [0, 9]], [3.0, 2.0])  # seeds keep their own level


def test_local_level_isolated_depression_stays_dry():
    ground, conduit = strip([0.0, 0.5, 5.0, 0.2, 0.2])  # column 0 is the sea
    local = np.full_like(ground, 1.0)
    surface = bathtub.local_level_flood(ground, local, conduit, seed(ground.shape, 1.0))
    assert np.isfinite(surface[0, 1]) and not np.isfinite(surface[0, 2:]).any()


def test_local_level_reaches_higher_level_land_through_connected_corridor():
    """Each cell only has to be below ITS OWN level (Kulp & Strauss connected components)."""
    ground, conduit = strip([0.0, 1.5, 1.5, 2.5, 2.5])  # column 0 is the sea
    local = np.array([[2.0, 2.0, 2.0, 3.0, 3.0]])
    surface = bathtub.local_level_flood(ground, local, conduit, seed(ground.shape, 2.0))
    depth = bathtub.land_depth(surface, ground, conduit)
    np.testing.assert_allclose(depth[0, 1:3], 0.5)     # corridor below its 2.0 m level
    np.testing.assert_allclose(depth[0, 3:], 0.5)      # judged against its own 3.0 m
    ground2, conduit2 = strip([0.0, 1.5, 2.2, 2.5, 2.5])    # a corridor cell above its level blocks
    s2 = bathtub.local_level_flood(ground2, local, conduit2, seed(ground2.shape, 2.0))
    assert not np.isfinite(s2[0, 2:]).any()


def test_local_level_conduit_and_unknown_ground():
    ground, conduit = strip([0.0, 9.0, 0.1], conduit_cols=(1,))  # river cell, then low land
    local = np.full_like(ground, 1.0)
    s = bathtub.local_level_flood(ground, local, conduit, seed(ground.shape, 1.0))
    assert np.isfinite(s[0, 2])
    ground3, conduit3 = strip([0.0, 0.1, 0.1])
    ground3[0, 1] = np.nan                                       # unknown, not open water
    s3 = bathtub.local_level_flood(ground3, np.full_like(ground3, 1.0), conduit3, seed(ground3.shape, 1.0))
    assert not np.isfinite(s3[0, 1:]).any()


def test_local_level_tiled_exchange_matches_global_flood():
    """Tiles passing edge water (as national_run does) reproduce one global local-level run."""
    rng = np.random.default_rng(5)
    rows, cols, core, halo = 30, 150, 50, 4
    ground = 0.5 + 2.0 * rng.random((rows, cols))
    conduit = np.zeros((rows, cols), dtype=bool)
    conduit[:, :3] = True
    conduit[:, -3:] = True
    conduit[20, 3:140] = True                                  # river crossing tile edges
    ground[conduit] = np.nan
    ground[5:15, 60:63] = 9.0
    local = np.where(np.arange(cols) < cols // 2, 2.2, 1.4)[None, :].repeat(rows, 0)
    seed_level = np.full((rows, cols), np.nan)
    seed_level[:, :3], seed_level[:, -3:] = 2.2, 1.4
    truth = bathtub.local_level_flood(ground, local, conduit, seed_level)

    names = ["A", "B", "C"]
    cores = {n: (i * core, (i + 1) * core) for i, n in enumerate(names)}
    spans = {n: (max(a - halo, 0), min(b + halo, cols)) for n, (a, b) in cores.items()}
    run = lambda a, b, s: bathtub.local_level_flood(ground[:, a:b], local[:, a:b], conduit[:, a:b], s)
    surf = {n: run(a, b, seed_level[:, a:b]) for n, (a, b) in spans.items()}
    for _ in range(20):
        changed = False
        for t in names:
            a, b = spans[t]
            rr_all, cc_all, vv_all, improved = [], [], [], False
            for other in names:
                if other == t:
                    continue
                oa, _ = spans[other]
                lo, hi = max(a, cores[other][0]), min(b, cores[other][1])
                if hi <= lo:
                    continue
                theirs = surf[other][:, lo - oa:hi - oa]
                mine = surf[t][:, lo - a:hi - a]
                ok = np.isfinite(theirs)
                improved |= bool((ok & ~np.isfinite(mine)).any())
                rr, cc = np.nonzero(ok)
                rr_all.append(rr); cc_all.append(cc + (lo - a)); vv_all.append(theirs[rr, cc])
            if not improved:
                continue
            s = bathtub.with_boundary_seeds(seed_level[:, a:b], np.concatenate(rr_all),
                                            np.concatenate(cc_all), np.concatenate(vv_all))
            surf[t] = run(a, b, s)
            changed = True
        if not changed:
            break
    else:
        pytest.fail("tiled exchange did not converge")
    tiled = np.concatenate([surf["A"][:, :core], surf["B"][:, halo:halo + core], surf["C"][:, halo:]], axis=1)
    np.testing.assert_array_equal(np.isfinite(tiled), np.isfinite(truth))
    np.testing.assert_allclose(tiled[np.isfinite(truth)], truth[np.isfinite(truth)])
