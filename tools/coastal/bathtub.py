"""Connected, attenuated static coastal inundation ("bathtub with attenuation").

CHG-0811. Screening-level method for national coastal flood exposure:

* Water enters only from ocean seed cells, and moves only through four-neighbour
  connected cells that are already wet (land whose ground lies below the local
  water surface, or open water such as rivers and lagoons).
* The water surface drops linearly with travelled distance at a fixed rate
  (metres per kilometre). This stands in for the finite volume and duration of a
  storm tide, which a plain bathtub ignores and therefore overstates.
* Depth is water surface minus ground on land. Dry land is 0, open water and
  unknown cells are NaN.
* CHG-0956: ``local_level_flood`` is Climate Central's variant: each cell is judged
  against its own local level (no drop, no spreading of higher levels from
  elsewhere), with connectivity by connected-components labelling.

All heights must share one vertical reference (the caller converts levels quoted
above mean sea level into the terrain's geoid reference). Distances are metres.

The design levels follow the ruled two-bounding-estimate approach: the lower
estimate is COAST-RP RP100 (tide + surge, no waves); the upper estimate adds the
gap to the INCOIS 2025 100-year extreme sea level at the nearest gauges on the
same coast, which includes a wave set-up term and a conservative tide + surge sum.
"""

from __future__ import annotations

import heapq
from collections.abc import Mapping, Sequence

import numpy as np

# Coastal segments used to interpolate the INCOIS-minus-COAST-RP uplift.
# Mainland coasts are interpolated in latitude between gauges on the same coast;
# beyond the end gauges the nearest gauge value is held constant.
WEST_COAST = (
    "Gujarat",
    "Dadra, Nagar Haveli, Daman & Diu",
    "Maharashtra",
    "Goa",
    "Karnataka",
    "Kerala",
)
EAST_COAST = ("Tamil Nadu", "Puducherry", "Andhra Pradesh", "Odisha", "West Bengal")
ISLAND_GAUGE = {"Andaman & Nicobar Islands": "Port Blair", "Lakshadweep": "Minicoy"}
WEST_GAUGES = ("Cochin", "Mangalore", "Mormugao", "Mumbai", "Bhavnagar")
EAST_GAUGES = ("Chennai", "Visakhapatnam", "Paradip", "Diamond Harbour")


def attenuated_flood(
    ground: np.ndarray,
    seed_level: np.ndarray,
    conduit: np.ndarray,
    dx_m: float | np.ndarray,
    dy_m: float,
    rate_m_per_km: float,
) -> np.ndarray:
    """Return the maximum water surface reachable from ocean seeds.

    Args:
        ground: 2-D ground elevation. NaN marks unknown cells, which block flow
            unless they are conduits.
        seed_level: 2-D water level at ocean seed cells; NaN elsewhere. Seed
            levels are fixed boundary values and are never raised.
        conduit: 2-D bool, open water (rivers, lakes, lagoons, sea) that is
            always wet once reached, whatever its ground value.
        dx_m: east-west cell size in metres, scalar or one value per row
            (geographic grids shrink with latitude).
        dy_m: north-south cell size in metres.
        rate_m_per_km: non-negative drop in water surface per km travelled.

    Returns:
        2-D float array of water surface; NaN where water never arrives.
    """
    ground = np.asarray(ground, dtype=float)
    seed_level = np.asarray(seed_level, dtype=float)
    conduit = np.asarray(conduit, dtype=bool)
    if ground.ndim != 2 or seed_level.shape != ground.shape or conduit.shape != ground.shape:
        raise ValueError("ground, seed_level and conduit must be aligned 2-D arrays")
    if not np.isfinite(rate_m_per_km) or rate_m_per_km < 0:
        raise ValueError("rate_m_per_km must be finite and non-negative")
    rows, cols = ground.shape
    dx = np.broadcast_to(np.asarray(dx_m, dtype=float), (rows,)) if np.ndim(dx_m) else np.full(rows, float(dx_m))
    if dx.shape != (rows,) or not (np.isfinite(dx).all() and (dx > 0).all()) or not dy_m > 0:
        raise ValueError("Cell sizes must be positive and finite; dx needs one value per row")

    surface = np.full(ground.shape, -np.inf)
    seeds = np.isfinite(seed_level)
    surface[seeds] = seed_level[seeds]
    passable = conduit | np.isfinite(ground)
    floor = np.where(conduit, -np.inf, np.where(np.isfinite(ground), ground, np.inf))
    drop_x = dx * rate_m_per_km / 1000.0
    drop_y = dy_m * rate_m_per_km / 1000.0
    flat_surface = surface.ravel()
    flat_floor = floor.ravel()
    flat_pass = passable.ravel()

    # Seeds are fixed boundary levels: they are never raised by a neighbouring
    # seed, so only seeds touching a non-seed cell need to enter the queue.
    # (Interior open sea can hold millions of cells per DeltaDTM tile.)
    frontier = np.zeros_like(seeds)
    frontier[1:, :] |= seeds[1:, :] & ~seeds[:-1, :]
    frontier[:-1, :] |= seeds[:-1, :] & ~seeds[1:, :]
    frontier[:, 1:] |= seeds[:, 1:] & ~seeds[:, :-1]
    frontier[:, :-1] |= seeds[:, :-1] & ~seeds[:, 1:]
    flat_seed = seeds.ravel()
    heap = [(-flat_surface[i], int(i)) for i in np.flatnonzero(frontier.ravel())]
    heapq.heapify(heap)
    while heap:
        negative, index = heapq.heappop(heap)
        level = -negative
        if level < flat_surface[index]:
            continue  # stale entry
        r, c = divmod(index, cols)
        for nr, nc, drop in (
            (r - 1, c, drop_y),
            (r + 1, c, drop_y),
            (r, c - 1, drop_x[r]),
            (r, c + 1, drop_x[r]),
        ):
            if nr < 0 or nr >= rows or nc < 0 or nc >= cols:
                continue
            n = nr * cols + nc
            candidate = level - drop
            if (
                not flat_seed[n]
                and flat_pass[n]
                and candidate > flat_floor[n]
                and candidate > flat_surface[n]
            ):
                flat_surface[n] = candidate
                heapq.heappush(heap, (-candidate, n))
    surface[~np.isfinite(surface)] = np.nan
    return surface


def local_level_flood(
    ground: np.ndarray,
    local_level: np.ndarray,
    conduit: np.ndarray,
    seed_level: np.ndarray,
) -> np.ndarray:
    """Connected bathtub against each cell's OWN water level (CHG-0956, option A).

    Climate Central's method (Kulp & Strauss 2019, Methods, "Exposure analysis"):
    every cell is compared with its local water height, and sub-threshold areas not
    connected to the ocean are removed by connected-components analysis. A cell is
    wet when it is a seed, or open water (conduit), or land with
    ``ground < local_level``, AND it is four-connected through such cells to a seed.
    Unlike :func:`attenuated_flood` at rate 0, a higher level from another stretch
    of coast never spreads onto land whose own level is lower.

    Args:
        ground: 2-D ground elevation; NaN marks unknown cells (block flow unless
            conduits).
        local_level: 2-D water level each cell is judged against (e.g. its nearest
            coastal point's level), same vertical reference as ``ground``.
        conduit: 2-D bool open water, wet whenever connected, whatever its level.
        seed_level: 2-D level at seed cells (ocean, plus boundary water from
            neighbouring tiles); NaN elsewhere.

    Returns:
        2-D water surface: the seed level at seeds, ``local_level`` on other
        connected wet cells, NaN where water never arrives.
    """
    from scipy import ndimage

    ground = np.asarray(ground, dtype=float)
    local_level = np.asarray(local_level, dtype=float)
    conduit = np.asarray(conduit, dtype=bool)
    seed_level = np.asarray(seed_level, dtype=float)
    shapes = {ground.shape, local_level.shape, conduit.shape, seed_level.shape}
    if ground.ndim != 2 or len(shapes) != 1:
        raise ValueError("ground, local_level, conduit and seed_level must be aligned 2-D arrays")
    seeds = np.isfinite(seed_level)
    with np.errstate(invalid="ignore"):
        below = np.isfinite(ground) & np.isfinite(local_level) & (ground < local_level)
    wettable = seeds | conduit | below
    labels, _ = ndimage.label(wettable)  # default structure = four-connectivity
    keep = np.unique(labels[seeds])
    keep = keep[keep > 0]
    wet = np.isin(labels, keep)
    surface = np.where(wet, local_level, np.nan)
    surface[seeds] = seed_level[seeds]
    return surface


def with_boundary_seeds(seed_level: np.ndarray, rows: np.ndarray, cols: np.ndarray,
                        levels: np.ndarray) -> np.ndarray:
    """Add fixed boundary water (from neighbouring tiles) to the ocean seeds (CHG-0813d).

    A tile run only sees the sea inside its own mosaic. Water that reached a
    neighbouring tile's core from further away enters as fixed seed levels on the
    shared cells. Where a cell is already an ocean seed, the higher level wins.

    Returns:
        A copy of ``seed_level`` with the boundary levels merged in.
    """
    out = np.array(seed_level, dtype=float, copy=True)
    if len(rows):
        cur = out[rows, cols]
        out[rows, cols] = np.where(np.isfinite(cur), np.maximum(cur, levels), levels)
    return out


def land_depth(surface: np.ndarray, ground: np.ndarray, conduit: np.ndarray) -> np.ndarray:
    """Above-ground depth on land: positive where flooded, 0 dry, NaN water/unknown."""
    ground = np.asarray(ground, dtype=float)
    land = np.isfinite(ground) & ~np.asarray(conduit, dtype=bool)
    depth = np.where(land, 0.0, np.nan)
    wet = land & np.isfinite(surface)
    depth[wet] = np.maximum(surface[wet] - ground[wet], 0.0)
    return depth


def ocean_from_edge(water: np.ndarray) -> np.ndarray:
    """Water cells four-connected to the array edge, keeping the largest such body.

    Used only where a terrain product has a single water class (for example
    GEDTM30). DeltaDTM carries an explicit Copernicus ocean class and does not
    need this.
    """
    from scipy import ndimage

    water = np.asarray(water, dtype=bool)
    labels, count = ndimage.label(water)
    if not count:
        return np.zeros_like(water)
    edge = np.unique(
        np.concatenate([labels[0], labels[-1], labels[:, 0], labels[:, -1]])
    )
    edge = edge[edge > 0]
    if not edge.size:
        return np.zeros_like(water)
    sizes = np.bincount(labels.ravel())
    return labels == edge[np.argmax(sizes[edge])]


def upper_uplift(
    points: Sequence[Mapping],
    gauges: Mapping[str, Mapping],
) -> np.ndarray:
    """Interpolate the INCOIS-minus-COAST-RP gap onto COAST-RP points.

    Args:
        points: rows with ``state`` and ``lat``.
        gauges: per gauge name, ``lat`` and ``uplift_m`` where uplift is INCOIS
            ESL minus its 2020 MSL term minus the nearest COAST-RP RP100.

    Returns:
        Uplift in metres for each point. Raises for a state on no known coast,
        so new coastal units cannot silently receive zero.
    """
    def along(names: Sequence[str], lat: float) -> float:
        lats = np.array([gauges[n]["lat"] for n in names], dtype=float)
        vals = np.array([gauges[n]["uplift_m"] for n in names], dtype=float)
        order = np.argsort(lats)
        return float(np.interp(lat, lats[order], vals[order]))

    out = []
    for p in points:
        state = p["state"]
        if state in ISLAND_GAUGE:
            out.append(float(gauges[ISLAND_GAUGE[state]]["uplift_m"]))
        elif state in WEST_COAST:
            out.append(along(WEST_GAUGES, float(p["lat"])))
        elif state in EAST_COAST:
            out.append(along(EAST_GAUGES, float(p["lat"])))
        else:
            raise ValueError(f"State {state!r} is not assigned to a coastal segment")
    return np.asarray(out)


def _in_box(lon: np.ndarray, lat: np.ndarray, box: Sequence[float]) -> np.ndarray:
    """True where a point lies in ``[west, south, east, north]`` (west/south inclusive)."""
    west, south, east, north = (float(v) for v in box)
    return (lon >= west) & (lon < east) & (lat >= south) & (lat < north)


def _interpolate(at: np.ndarray, anchors: Mapping[float, float]) -> np.ndarray:
    """Interpolate ``{position: value}`` anchors; constant beyond the first and last."""
    where = np.array(sorted(float(k) for k in anchors))
    values = {float(k): float(v) for k, v in anchors.items()}
    return np.interp(at, where, [values[k] for k in where])


def tide_correction(lon, lat, yearly_level, blocks: Sequence[Mapping]) -> np.ndarray:
    """Metres to add to COAST-RP levels where its tide model misses a gulf's amplification (CHG-1254).

    Each block has a ``box`` and one or more ``shores``, each with its own ``lon`` range
    (and optional ``lat`` range) and ``levels`` = ``{position: highest tide above mean sea
    level, m}`` from gauges. Positions are latitudes, or longitudes with ``axis: lon``
    (CHG-1256). The target yearly level is interpolated along the shore and held constant
    beyond the end anchors. The correction is ``max(target - yearly_level, 0)``: levels already at or above
    the gauges are left alone, and points outside every shore get 0.
    """
    lon, lat = np.asarray(lon, float), np.asarray(lat, float)
    yearly = np.asarray(yearly_level, float)
    out = np.zeros(len(lon))
    for block in blocks:
        inside = _in_box(lon, lat, block["box"])
        for shore in block["shores"]:
            west, east = (float(v) for v in shore["lon"])
            south, north = (float(v) for v in shore.get("lat", (-90.0, 90.0)))
            sel = inside & (lon >= west) & (lon < east) & (lat >= south) & (lat < north)
            axis = shore.get("axis", "lat")
            if axis not in ("lat", "lon"):
                raise ValueError(f"shore axis must be lat or lon, got {axis!r}")
            at = lon if axis == "lon" else lat
            out[sel] = np.maximum(_interpolate(at[sel], shore["levels"]) - yearly[sel], 0.0)
    return out


def override_uplift(lon, lat, uplift, blocks: Sequence[Mapping],
                    gauges: Mapping[str, Mapping]) -> np.ndarray:
    """Replace the latitude-interpolated INCOIS gap inside named boxes (CHG-1254).

    Each block has a ``box`` and ``gauge_by_lat`` = ``{latitude: gauge name}``; the named
    gauges' gaps are interpolated by latitude and held constant beyond the end latitudes.
    """
    lon, lat = np.asarray(lon, float), np.asarray(lat, float)
    out = np.array(uplift, dtype=float, copy=True)
    for block in blocks:
        sel = _in_box(lon, lat, block["box"])
        out[sel] = _interpolate(lat[sel], {k: gauges[g]["uplift_m"] for k, g in block["gauge_by_lat"].items()})
    return out


def wet_open_water(labels: np.ndarray, wet: np.ndarray) -> np.ndarray:
    """Open-water cells whose connected water body touches water that is known to be wet (CHG-1254).

    Args:
        labels: four-connected component labels of the open-water mask (0 = not open water).
        wet: bool, cells known wet (ocean, flooded land, stored surface).
    """
    near = wet.copy()
    near[1:] |= wet[:-1]
    near[:-1] |= wet[1:]
    near[:, 1:] |= wet[:, :-1]
    near[:, :-1] |= wet[:, 1:]
    hit = np.zeros(int(labels.max()) + 1, dtype=bool)
    hit[np.unique(labels[near])] = True
    hit[0] = False
    return hit[labels]
