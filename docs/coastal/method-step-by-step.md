# National coastal flood map: the method, step by step — CHG-1035

**Date:** 27 November 2026. **Status:** draft for internal review, before anything is published to
`processed_optimised`. **Describes:** run v8 (`examples/coastal/national_india.yml`, run
`scratch/coastal/national_india_20261225_v8`, CHG-1256). Worked numbers marked v6 are unchanged in v8
unless they are in Gujarat.

This document collects in one place what the national coastal run does, in the order it does it, and
why each choice was made. It is written from the code (`tools/coastal/national_run.py`,
`tools/coastal/bathtub.py`), the run spec and the evidence folders. The results and the comparison with
Climate Central are in [national-run.md](national-run.md). The dated history of each decision is in
[national-bathtub-method.md](national-bathtub-method.md). Where this document and the code disagree,
the code is right and this document needs fixing.

Contents:

1. [What the map shows](#1-what-the-map-shows)
2. [The method in one paragraph](#2-the-method-in-one-paragraph)
3. [Inputs](#3-inputs)
4. [Step by step](#4-step-by-step)
5. [Worked example: Paradip](#5-worked-example-paradip)
6. [Outputs](#6-outputs)
7. [Checks on every run](#7-checks-on-every-run)
8. [How the method got here: v1 to v8](#8-how-the-method-got-here-v1-to-v8)
9. [What has been tested against independent data](#9-what-has-been-tested-against-independent-data)
10. [Known limits](#10-known-limits)
11. [Points for internal review](#11-points-for-internal-review)
12. [Reproduce](#12-reproduce)
13. [Glossary](#13-glossary)

---

## 1. What the map shows

**The map shows land that is below a given coastal water level and that the sea can reach.** For each
30 m cell along India's coast, it answers one question: if the sea stood at this level, would this
cell be under water, and how deep?

It does **not** show:

- **Flood defences.** Embankments, sea walls and polders are not represented (user ruling,
  27 November 2026). Climate Central's global maps make the same choice (Kulp & Strauss 2019:
  "coastal defenses are not considered", for lack of data). Much of the land below yearly high water,
  such as the Sundarbans islands, Kuttanad and other polders, is protected by embankments in reality.
- **How a flood moves over time.** The water level is applied as if it lasted long enough to fill
  every connected low area. A real storm tide lasts hours.
- **Rain or river flooding.** Only the sea is modelled. A separate flag marks blocks that are also
  exposed to river flooding (step 9).
- **Waves running up the beach.** The lower estimate has no waves at all. The upper estimate
  includes a rough wave set-up term only through its INCOIS anchor (step 4).
- **Erosion, subsidence or changes to the coast.** Ground height is fixed at today's terrain.

It is a **screening map**: a national, consistent picture of where coastal flooding is possible, at a
broad level. It is not a local flood forecast and should not be read street by street.

## 2. The method in one paragraph

The method is a **connected bathtub**, as in Climate Central's published method (Kulp & Strauss 2019;
Coastal Risk Screening Tool with "exclude areas isolated by higher land"). Along the coast, 278 points
each have an extreme water level: the 100-year storm tide from COAST-RP, plus IPCC AR6 sea-level rise
for future years. These levels are blended smoothly into a water level for every cell. A cell floods
if two things hold: its ground is below its own water level, and it connects to the sea through
neighbouring cells that are also below their own level, or through open water such as creeks and
rivers. Depth is the water level minus the ground height. There are two estimates: the **lower** uses
COAST-RP alone; the **upper** adds the gap between COAST-RP and the higher INCOIS extreme sea levels
measured at tide gauges.

## 3. Inputs

| Input | What it gives | Source and version | Resolution | Height reference | Where it is used |
|---|---|---|---|---|---|
| **DeltaDTM** | Ground height, with trees and buildings removed; a water mask | Pronk et al. 2024, v1.1 (Copernicus GLO-30 corrected with ICESat-2 and GEDI) | 1 arc-second (~30 m) | EGM2008 geoid | Steps 1, 6 |
| **GEDTM30 water mask** | Extra open water: tidal creeks missed by DeltaDTM's mask | GEDTM30 v1.2 mask, class 2 | ~30 m | — | Step 1 |
| **COAST-RP** | Storm-tide water levels (tide + storm surge, no waves) for return periods of 1 to 1,000 years | Dullaart et al. 2021 | Points ~22 km apart; 270 within 15 km of the Indian coast | Above mean sea level | Step 2 |
| **INCOIS extreme sea levels** | 100-year extreme sea level at 11 tide gauges, including highest tide, surge and a wave set-up term | ESSO-INCOIS-OMDA-TR-04(2025), Table 1 (`examples/coastal/incois_esl100_baseline_2025.yml`) | 11 gauges | Above mean sea level, 1995–2014 | Step 4 (upper estimate) |
| **DTU21 mean sea surface** | Height of mean sea level | DTU21 MSS (Technical University of Denmark) | 1 arc-minute | Ellipsoid | Step 3 |
| **EGM2008 geoid** | Height of the geoid, DeltaDTM's zero | EGM2008 via the PROJ data CDN | 2.5 arc-minute | Ellipsoid | Step 3 |
| **AR6 sea-level rise** | Relative sea-level change by scenario, for 2030, 2050 and 2070 | IPCC AR6, via IRT's published Sea Level Rise layer (`relative_sea_level_change_mm`, district medians in `processed_optimised`) | District | Relative to 1995–2014 | Step 4 |
| **WorldPop 2025** | People per cell | WorldPop 2025, constrained, 1 km (`ind_pop_2025_CN_1km_R2025A_UA_v1.tif`) | ~1 km | — | Step 9 |
| **Block and district boundaries** | Reporting units | IRT admin layers (`blocks_4326.geojson`, `districts_4326.geojson`) | Polygons | — | Step 9 |
| **Rann of Kutch polygons** | Salt flats reported separately | OpenStreetMap (ODbL), `examples/coastal/rann_of_kutch_osm.geojson` | Polygons | — | Step 9 |
| **JRC riverine flood extent** | 100-year river flood share per block | IRT layer `jrc_flood_extent_rp100` | Block | — | Step 9 (co-exposure flag) |

Units: heights and depths in metres; sea-level rise is stored in millimetres and converted to metres;
areas in km².

Inputs are downloaded once by `tools.coastal.national_sources` (1.0 GB, about 67 minutes) into
`scratch/coastal/national_sources/`. Existing files are reused, never overwritten.

## 4. Step by step

### Step 1. Build the ground and the open water for each tile

The coast is covered by **96 one-degree DeltaDTM tiles**, from the Rann of Kutch to the Andaman and
Nicobar Islands and Lakshadweep. Another 19 tiles that touch India lie far inland (the North-East,
Bihar and Jharkhand, Rajasthan) and are left out because the sea cannot reach them.

For each tile, the run builds a **mosaic**: the tile plus a 0.15° border (the **halo**) taken from its
neighbours, at DeltaDTM's native ~30 m grid. A mosaic is 4,680 × 4,680 cells.

Each cell is one of three kinds:

- **Ocean:** DeltaDTM mask class 1. The sea starts here.
- **Open water (conduit):** any DeltaDTM water class (1–3), **or** water in the GEDTM30 mask. Rivers,
  creeks, lagoons and lakes carry water inland once the sea reaches them, whatever their bed height.
  Their ground height is set to empty, because a bed height under water is not reliable.
- **Land:** everything else with a DeltaDTM height.

**Why both water masks?** At Paradip, DeltaDTM's own mask missed about 30,000 creek cells (about 2%
of the area) that GEDTM30 maps. Without them, the sea could not reach the low land behind the
shoreline, and DeltaDTM flooded about 90% less than the SFINCS benchmark (CHG-0811). A creek in
either mask now counts. A test guards this.

**Why DeltaDTM?** It is the most accurate open terrain model we tested against ICESat-2 lidar
(section 9): 52% of lowland cells within 0.5 m, against 38% for Climate Central's CoastalDEM. It is
already referenced to the EGM2008 geoid, and no vertical transformation is applied to it.

### Step 2. Choose the water-level points

- **270 COAST-RP points** lie within 15 km of the Indian coast, typically 22 km apart
  (`evidence/national_phase0_20261106/coast_rp_india.csv`). Each point has storm-tide levels above
  mean sea level for return periods from 1 to 1,000 years.
- **Lakshadweep has no COAST-RP point.** Each of its 10 main islands gets a flagged copy of point 9804,
  which is in the Maldives, 147 km from Minicoy. That is the same point the Minicoy INCOIS gap was
  computed against. Placing the copies on the islands means the sea-level offset and sea-level rise
  are taken at the islands (user ruling, 7 November 2026). The northern islands are up to 524 km from
  point 9804, and this must be stated wherever Lakshadweep results are shown.
- **Two Hooghly-estuary points (18310, 18312) are excluded** (CHG-0959). Their yearly level (1.42 m)
  is 1.15 m below the highest tide INCOIS gives at Diamond Harbour (2.57 m): the global tide model
  behind COAST-RP doesn't resolve the funnel-shaped estuary, where the tide grows as it moves
  upstream. Their mean-sea-level offsets (0.43 and 0.65 m) are also well below the open coast's
  (about 0.9 m). They stay listed in `levels.csv`, flagged `excluded`, but set no water level.

That gives **280 points listed and 278 setting levels.**

### Step 3. Put the sea and the land on the same height reference

DeltaDTM heights are measured from the **EGM2008 geoid**. COAST-RP and INCOIS levels are measured
from **mean sea level**. Along India's coast, mean sea level sits 0.15–1.15 m above the geoid
(v6 points, after outlier replacement). Ignoring
this would lower every water level by around half a metre.

For each point:

```
offset = median( DTU21 mean sea surface − EGM2008 geoid )  over sea cells 10–30 km from the point
       + 0.0039 m  (epoch term)
```

- **Why 10–30 km offshore, not at the shore?** Satellite altimetry is contaminated by land close to
  the coast. At one Ganjam point, the shoreline value was 0.47 m against 0.91 m just 7 km offshore.
  Sea cells are taken from the GEDTM30 water mask. At least 20 cells are needed; a point with fewer
  takes the value of the nearest point that has enough.
- **The epoch term (0.0039 m)** shifts DTU21's mean sea level (1993–2012) to AR6's baseline
  (1995–2014). It is the difference between the two periods' mean sea levels in the Paradip GTSM
  annual means (CHG-0799), applied to every point.
- **Outlier replacement** (user ruling, 7 November 2026). Mean sea level above the geoid changes
  slowly along a coast: the median difference between points within 60 km is 0.027 m. A point more
  than 0.25 m from the median of its neighbours within 60 km (needing at least 3) is treated as a
  geoid or sea-surface error and given that median. The check repeats, with flagged points left out
  of their neighbours' medians, so that a cluster of bad points can't hide itself. Three points were
  replaced: 17028 and 17029 in Palk Bay, and 18308 at Kori Creek. **This test can't find an error
  shared by a whole stretch of coast.**

The offset was later checked against ICESat-2 lidar and two other mean-sea-level products and left
unchanged (section 9; CHG-0962 rejected).

### Step 4. Compute the water levels at each point

For each point, scenario and estimate, the code computes:

```
lower estimate   = COAST-RP 100-year + tide correction + AR6 sea-level rise
upper estimate   = COAST-RP 100-year + INCOIS gap     + AR6 sea-level rise   (+ tide correction, Gulf of Kutch only)
yearly high water = COAST-RP 1-year + tide correction  (no added rise; a reference only)

level in the terrain's reference (EGM2008) = level above mean sea level + offset (step 3)
```

**Scenarios.** "Today" (no added rise) and SSP2-4.5 and SSP5-8.5 for the single years 2030, 2050 and
2070. The IRT layer files these under the period labels 2020–2040, 2040–2060 and 2060–2080, but the
values are AR6's for the middle year, not 20-year means. With two estimates each, that makes 14 runs.
Add yearly high water and the three comparison runs below, and each tile is flooded 18 times.

**Sea-level rise.** Each point takes the AR6 **median** relative sea-level change from IRT's published
Sea Level Rise layer, for its nearest coastal district (measured in the Indian projected system,
EPSG:7755). Two medians are involved: the value is AR6's 50th-percentile projection (medium
confidence, total relative change), and the district figure is the median of that projection over
samples about every 5 km along the district's coastline. AR6 rise is relative to 1995–2014, the same baseline that the epoch term moves mean sea
level to.

**The INCOIS gap (upper estimate only).** At each of the 11 INCOIS gauges:

```
gap = INCOIS 100-year level − INCOIS 2020 mean-sea-level term − nearest COAST-RP 100-year level
```

The 2020 mean-sea-level term is removed so that sea-level rise isn't counted twice: AR6 adds it
separately. Between gauges, the gap is interpolated by latitude along the same coast (west mainland:
Cochin, Mangalore, Mormugao, Mumbai, Bhavnagar; east mainland: Chennai, Visakhapatnam, Paradip,
Diamond Harbour). Beyond the last gauge on a coast, the gap is held constant. Andaman & Nicobar use
Port Blair; Lakshadweep uses Minicoy. Gaps range from 0.66 m (Chennai) to 2.38 m (Bhavnagar).

**The tide correction: Gulf of Kutch (CHG-1256).** Here COAST-RP is 0.3–0.6 m low. The highest tide is the sum of
the four main constituents (M2, S2, K1, O1) read from Shetye (1999, Fig. 2a) along each shore: from 1.70 m at the mouth
to 3.50 m (north shore) and 3.30 m (south shore) at the head. The upper estimate gets the same correction, because
Mumbai's gap doesn't contain this tide.

**The tide correction: Gulf of Khambhat (CHG-1254).** COAST-RP's tide model doesn't resolve how the
tide grows inside this funnel-shaped gulf. Each point's yearly level is raised to the highest tide above mean
sea level measured along its shore, interpolated by latitude: Pipavav 2.38 m to Bhavnagar 5.22 m on the west;
Daman 3.44 m, Hazira 4.23 m and Bhavnagar's value on the east; constant further north, where nothing
measured was found. A level already high enough isn't lowered. The 100-year lower level rises by the same
amount. The upper estimate doesn't change, because the INCOIS gap already contains the missing tide. Pipavav,
Daman and Hazira are the highest minus the mean level measured in 2014 (Mitra et al. 2020); Bhavnagar is
INCOIS's highest tide, not the 2014 maximum of 5.84 m, which includes weather.

**Why two estimates and not one?** The two sources measure different things, and neither is clearly
right:

- **COAST-RP** is tide plus storm surge, including synthetic cyclones, with **no waves**. On the west
  coast its 100-year level is barely above its 1-year level, because monsoon waves, which drive the
  extremes there, are missing. Measured sea levels at Visakhapatnam and Kochi have already exceeded
  its "100-year" level within about a decade (CHG-0816). **It must be described as a model minimum
  without waves, not as a likely outcome.**
- **INCOIS** adds the highest tide to a 100-year surge and a rough wave term (0.2 × wave height).
  Assuming the worst surge always arrives at the highest tide makes it deliberately cautious. It has
  only 11 gauges.
- The lower estimate is exactly Climate Central's "sea level rise + 100-year flood" setting. The
  upper estimate is closer to measured extremes.

**Known caveats on the levels:**

- **Gujarat (settings changed in v7, CHG-1254):** Saurashtra and Kutch now take Mumbai's gap (1.15 m), and the
  west shore of the Gulf of Khambhat goes from Mumbai's gap at Pipavav to Bhavnagar's at Bhavnagar. Mumbai's is
  a stand-in: INCOIS has no gauge on that coast. Until v6, latitude interpolation gave Bhavnagar's gap (2.38 m, from the funnel-amplified tide
  of the Gulf of Khambhat) to the Saurashtra open coast and the Gulf of Kutch as well. The upper
  estimate there was inflated (ruling of 7 November 2026 to leave it, replaced on 24 December 2026).
- **Odisha, West Bengal and north Andhra Pradesh:** even the upper estimate may understate a severe
  cyclone. INCOIS itself notes that its Paradip value is lower than a regional cyclone storm-surge
  study (Sindhu et al. 2011).

**Comparison runs** (for Climate Central's published statistic): COAST-RP 1-year level plus AR6
median rise for today and for 2050 under SSP2-4.5 and SSP5-8.5.

### Step 5. Give every cell its own water level

Each land and open-water cell needs a water level to be judged against. It is a **smooth blend of the
nearby points' levels** (CHG-0957), using modified Shepard weights:

```
weight of a point at distance d = ((1° − d) / (1° · d))²  +  0.01 · ((2° − d) / (2° · d))²
                                   (zero beyond 1°)            (zero beyond 2°)

cell level = Σ weight × point level / Σ weight
```

- Distances are in degrees, with longitude scaled by the cosine of the mean point latitude. At most
  the 48 nearest points are considered.
- Each weight falls smoothly to zero at its radius, so the blended level has no jumps anywhere a
  point lies within 2°. The weak 2° term keeps inland cells far from any point, such as the Rann,
  smooth too. Beyond 2°, a cell takes its nearest point's level.
- To save time, weights are computed on a coarse grid every 10 cells (~300 m) and filled in
  bilinearly. The weights depend only on location, so they are computed once per tile and reused for
  all 18 runs.

**Ocean cells** take the level of their single nearest point. Ocean cells are always wet, and depth
is only reported on land, so this affects nothing except where the water starts.

**Level regions (CHG-1256).** Distance alone can pick points across a peninsula, on a coast the water doesn't come
from. Two regions therefore blend only the points on their own side: Banni and the western Great Rann (Kori Creek), and
the Little Rann with the eastern Great Rann (Gulf of Kutch). A check that follows the water's route to every flooded
part of India found no other place that needs one.

**Why blend?** v5 gave each cell its nearest point's level, which drew straight lines across the
maps: the level jumped by up to 1.8 m at the border between two points' areas. After blending, the
largest step between neighbouring cells is 3 mm on all 96 tiles. Kulp & Strauss (2019) also
interpolate between nearby points. The choice of blending method moves people at the annual level by
under 2 M and regional areas by under 2% (`evidence/checks_20261122/`).

### Step 6. Flood: below its own level and connected to the sea

This is the core rule (`bathtub.local_level_flood`, CHG-0956):

1. A cell can be wet if it is an ocean cell, an open-water cell, or **land whose ground is below its
   own water level** (from step 5).
2. Cells that can be wet are grouped into connected patches. Cells connect only through their four
   side neighbours, never diagonally, so water can't leak through the corner of an embankment line.
3. **Only patches that contain an ocean cell flood.** Low land behind higher ground stays dry unless a
   creek, river or lower land joins it to the sea.
4. **Depth = the cell's own water level − its ground height**, on land cells only. Dry land is 0.
   Open water and cells without terrain are left empty (NoData).

**Why "its own level"?** v4 gave each cell the highest water level that could reach it. With no
inland drop, the 3.2–3.3 m level at the head of the Bay of Bengal then spread through connected low
land onto deltas whose own coast is at 2.1–2.3 m. Nationally, 21.5% of the yearly-high-water extent
and 10.6% of the lower estimate flooded only because of that spreading. Climate Central's method
judges each place against its own level: elevations are taken above the local high-tide line, and
isolated areas are removed by connected-components analysis (Kulp & Strauss 2019, Methods, checked
against the paper).

**Why no inland drop?** An earlier version lowered the water surface by 0.2 m per km travelled inland,
fitted to SFINCS at Paradip. It was retired on 10 November 2026 (CHG-0819, user ruling): it rested on
one site and one model with no observations, and it is hard to defend for sea-level rise and frequent
floods. Climate Central's method has no drop.

### Step 7. Let water cross tile edges

With no inland drop, water can travel further than a tile's 0.15° halo, for example up a long creek.
So the run passes water between tiles until nothing changes (CHG-0813d):

1. **Pass 1:** every tile is flooded from its own sea, within its mosaic. Only the tile itself (the
   **core**) is written and counted; the halo is just there so that most water crosses edges in the
   first pass.
2. The water surface near each tile's edges is stored in whole centimetres, rounded down so that a
   stored value never overstates the water.
3. **Later passes:** if a neighbour has water on a shared cell where this tile has none, or higher
   water, the tile is flooded again with that water added as extra starting points. Water levels only
   ever rise, so the passes settle.
4. The run stops when no tile changes. v6 took 4 passes: 96, 84, 10, then 0 tiles changing. There is
   a safety limit of 30 passes, after which the run fails.

A test shows the tiled result equals one run over the whole area. A floor (water below −5 m is not
passed on) was needed for the retired drop. With no drop, water never falls below sea level, so the
floor has no effect.

### Step 8. Repeat for every run

Steps 5–7 run for all 18 runs per tile: 14 scenario runs, yearly high water and 3 comparison runs.
Each run's depths are written as one GeoTIFF per tile (step 9 outputs).

### Step 9. Count area and people per block and district

- **A cell counts as flooded at depth ≥ 0.10 m.**
- **Cell area** comes from the geographic grid: width = cell size × 111,320 m × cos(latitude), height
  = cell size × 110,574 m.
- **Blocks** are burned onto each tile's grid. Flooded area, area-weighted mean depth and people are
  summed per block, then per district.
- **People:** WorldPop's 1 km counts are spread evenly over the **land** cells (everything that is not
  open water) inside each 1 km cell, as Kulp & Strauss (2019) do (CHG-1253). A 1 km cell with no land
  keeps its people on water, where they are never counted (about 10,000 people nationally). People on
  flooded cells are summed. Because people are spread evenly over the land in each 1 km cell, a flooded edge of a town gets a share of the town's people.
- **Flooded land left out of the main figures** has columns of its own (CHG-1254): land outside every block
  (`outside_blocks_*`, credited to the nearest block within 20 km unless another country is nearer) and land below
  the water level that only the GEDTM30 mask calls water (`mask_water_below_level_*`).
- **Block areas** use an equal-area projection (EPSG:6933; EPSG:7755 until v6).
- **Rann of Kutch:** flooding inside the OpenStreetMap Great and Little Rann polygons goes into
  separate columns and is left out of every main figure. It is a seasonally flooded salt flat that
  would otherwise dominate Gujarat. The Little Rann polygon (1,339 km²) is smaller than the commonly
  quoted area, so the separate figure is a minimum.
- **Area beyond yearly high water:** for every scenario, the flooded area minus the area already wet
  at yearly high water. This separates land a 100-year flood would add from land below an ordinary
  high tide.
- **Co-exposure flag (blocks):** a block is flagged when at least 1% of its area floods from the
  coast **and** at least 1% from rivers (JRC 100-year river flood extent). It is a flag, not a
  combined depth (user ruling, 6 November 2026).

## 5. Worked example: Paradip

COAST-RP point 18320 (20.288°N, 86.704°E), Odisha, from `evidence/national_india_20261123_v6/levels.csv`:

| Quantity | Value |
|---|---:|
| COAST-RP 1-year level (above mean sea level) | 1.271 m |
| COAST-RP 100-year level | 1.534 m |
| INCOIS gap (Paradip gauge, interpolated) | 1.056 m |
| Mean sea level above the geoid (DTU21 − EGM2008, 492 sea cells, not replaced) | 0.802 m (incl. the 0.0039 m epoch term) |
| AR6 median rise, SSP5-8.5, 2040–2060 (Jagatsinghapur district) | 0.204 m |

Levels in DeltaDTM's reference (EGM2008):

| Run | Above mean sea level | + offset = EGM2008 level |
|---|---:|---:|
| Yearly high water | 1.271 | **2.07 m** |
| Lower, today | 1.534 | **2.34 m** |
| Upper, today | 1.534 + 1.056 = 2.590 | **3.39 m** |
| Lower, 2050 SSP5-8.5 | 1.534 + 0.204 = 1.738 | **2.54 m** |
| Upper, 2050 SSP5-8.5 | 2.590 + 0.204 = 2.794 | **3.60 m** |

So a land cell next to this point, with DeltaDTM ground at 2.0 m, connected to the sea through lower
land, is 0.07 m deep at yearly high water (below the 0.10 m threshold, so not counted), 0.34 m deep in
the lower estimate today, and 1.39 m deep in the upper estimate today. Cells further along the coast
get a blend of this point's level and its neighbours' (step 5).

## 6. Outputs

In the run folder (`scratch/`, git-ignored):

| File | Contents |
|---|---|
| `levels.csv` | Every point: source levels, INCOIS gap, offset (raw and after replacement), sea-level rise, levels for every run, exclusion and Lakshadweep proxy flags |
| `depth/{scenario}__{estimate}/{tile}.tif` | Maximum depth on land, metres, float32; 0 = dry, NoData = open water or no terrain. Tagged with the method, reference and quality note |
| `blocks.csv`, `districts.csv` | Per unit and run: flooded km², share of area, mean depth, people, Rann columns, area beyond yearly high water, co-exposure flag (blocks) |
| `surface/…` | Edge water surfaces used between tiles (step 7) |
| `run.json` | Settings, input hashes, per-tile timings, exchange passes, output hashes |

Compact copies kept in git: `docs/coastal/evidence/national_india_20261123_v6/` (district table, point
levels, run summary, log, one review map per state, Climate Central comparison). Review maps and the
interactive web map are built separately (`tools.coastal.review_maps`, `tools.coastal.webmap`) and
stay in `scratch/`.

**Nothing is in `processed_optimised` yet.**

## 7. Checks on every run

| Check | What it guards against | v6 result |
|---|---|---|
| Ordering: yearly high water ≤ lower ≤ upper; today ≤ 2030 ≤ 2050 ≤ 2070, per district | Wrong level arithmetic or scenario mix-up | 0 violations |
| Tile edges: share of deep-wet cells (> 0.5 m) next to a dry cell, across tile edges vs across the middle of tiles | Water cut off at tile edges | 1.77–1.78% at edges vs 2.14–2.53% in the middle: no cut-off |
| Largest level step between neighbouring cells | Straight-line artefacts from the level field | 3 mm (v5: 1.8 m) |
| Every island tile has open sea | Islands with no starting water | Passes |
| Exchange settles | Water passed between tiles forever | 4 passes |

Unit tests: `tests/test_coastal_bathtub.py` and `tests/test_coastal_national_run.py` (59 tests). They
cover the flood rules, connectivity, the level blend, offset outliers, point exclusion, the INCOIS gap
arithmetic, the water-mask union and the tile exchange.

## 8. How the method got here: v1 to v8

| Version | Date | What changed | Why |
|---|---|---|---|
| SFINCS pilot | Oct–Nov 2026 | Hydrodynamic model at Paradip, 26 runs (CHG-0799–0807) | Showed that inputs (water level ~6×, terrain ~5×, channel depth ~3×) matter far more than the flood model (~3%). SFINCS doesn't scale to 7,500 km of coast. Ruled: static national method, SFINCS as benchmark only (6 November) |
| Bathtub + drop | 6 Nov | Connected bathtub with a 0.2 m/km inland drop fitted to SFINCS; both water masks (CHG-0811) | Matched SFINCS within −20% to +24% at Paradip |
| v2 | 7 Nov | First all-India run (CHG-0813); Lakshadweep proxies, offset outliers, Rann separate | User rulings, 7 November |
| v3 | 9 Nov | Water passed between tiles (CHG-0813d) | Flooding was cut off at tile edges |
| v4 | 10 Nov | **No inland drop** (CHG-0819) | Use Climate Central's published method; the drop rested on one site with no observations |
| v5 | 22 Nov | **Each cell against its own level** (CHG-0956) | v4 spread the head-of-Bay level onto lower-level deltas |
| v6 | 23–24 Nov | **Smooth levels** (CHG-0957); **Hooghly points excluded** (CHG-0959) | v5 drew straight steps; the estuary points' tide was 1.15 m too low |
| v7 | 24 Dec | **Gulf of Khambhat tide correction; Mumbai's gap for Saurashtra and Kutch** (CHG-1254) | COAST-RP's 100-year level at Bhavnagar was below the highest tide, and Bhavnagar's gap was spread along the open coast |
| v8 | 25 Dec | **Gulf of Kutch tide correction; level regions for Banni and the Little Rann** (CHG-1256) | COAST-RP 0.3–0.6 m low in the Gulf of Kutch; the blend took levels across the Kutch hills and the Saurashtra neck |

India, Rann excluded:

| | v4 | v5 | v6 | v7 | v8 |
|---|---:|---:|---:|---:|---:|
| Yearly high water, km² | 24,469 | 16,686 | 21,042 | 21,486 | 21,631 |
| Lower today, km² | 33,762 | 28,608 | 28,669 | 30,139 | 30,425 |
| Upper today, km² | 48,995 | 44,047 | 44,221 | 41,776 | 41,698 |
| People at the annual level, M (before CHG-1253) | 22.2 | 10.4 | 20.1 | – | – |
| Same, people placed on land cells (CHG-1253) | – | – | 21.4 | 21.5 | 21.5 |

v8 results by state and scenario: [national-run.md](national-run.md#results-v8-chg-1256).

## 9. What has been tested against independent data

| Test | Evidence | Finding | Decision |
|---|---|---|---|
| Lower estimate vs a second model (GTSM-ERA5) and tide gauges (CHG-0816) | `evidence/lower_estimate_check_20261106/` | GTSM-ERA5 agrees with COAST-RP; gauges at Visakhapatnam and Kochi have already exceeded COAST-RP's 100-year level | Keep both estimates; describe the lower one as a model minimum |
| Terrain models vs ICESat-2 lidar (GLL_DTM v2, ~1 km) (CHG-0958) | `evidence/dem_test_20261124/` | DeltaDTM + our offsets best: 52% within 0.5 m, mean absolute error 0.75 m (CoastalDEM 38%, 1.01 m). Too high in Cauvery (+1.18 m), Kerala (+0.65 m), Kutch salt flats (+0.5 m); slightly low in Odisha (−0.27 m) | Keep DeltaDTM |
| Sea-level offsets vs DTU22, DTU-UH22 and lidar-implied offsets (CHG-0960) | same | Ours closer to the lidar on 6 of 7 coast segments; the Kutch residual is radar terrain over salt flats, not sea level | No change (CHG-0962 rejected) |
| Terrain sensitivity: DeltaDTM corrected by a smooth lidar field (CHG-0961; on v8 settings, CHG-1259) | `evidence/national_india_20261225_v8_terrain/` | Totals +2% to +6%; states −45% to +146%; agrees less well with satellite water observations in eight of ten regions, about equally in two | Report as a range only |
| Flooded extent vs land seen wet by Landsat (JRC Global Surface Water) | `evidence/dem_test_20261124/gsw_test*.csv` | Critical success index 0.02–0.51 by region (v8). In West Bengal, Odisha and Mumbai, 70–90% of the land flooded at yearly high water has never been seen wet: embankments and polders | Expected for a map without defences |
| Elevation cross-check, Odisha and Kolkata | `evidence/checks_20261122/` | Odisha: three terrain models agree. Kolkata: DeltaDTM is the lowest model, so it doesn't keep building height | No change |
| Comparison with Climate Central | [national-run.md](national-run.md#how-do-we-compare-with-climate-central) | Same places flood. People at the annual level 21.5 M (1.48%) vs their 31 M (2.6%). The remaining gap is mainly terrain: CoastalDEM sits 0.35–0.9 m below DeltaDTM and below the lidar | Comparison only |

**Not yet tested:** an observed flood extent (e.g. a satellite-mapped cyclone surge), FathomDEM,
ICESat-2 tracks at 30 m, LandScan population. All deferred.

## 10. Known limits

1. **No defences** (section 1).
2. **Terrain error is the largest uncertainty.** A 0.5 m error in ground height moves the flood edge
   more than any sea-level choice. Regional biases are listed in section 9. The states most sensitive
   to them: Tamil Nadu, Kerala, Goa, Karnataka and Puducherry (possibly understated), and Andhra
   Pradesh and Odisha (possibly overstated).
3. **Water levels:** the lower estimate has no waves and is already exceeded at two gauges. The upper
   estimate rests on 11 gauges and uses Mumbai's as a stand-in for Saurashtra and Kutch. The Gulf of Khambhat
   correction rests on four stations, none north of Bhavnagar; the Gulf of Kutch's is read from a
   published figure; Kori Creek's tide hasn't been checked. Both may be low on the north Bay of Bengal
   cyclone coast.
4. **Lakshadweep** uses one distant point copied onto each island.
5. **Unverified offsets** at Karwar and Point Calimere (no bare ground nearby to test).
6. **Static water:** a level is applied as if it lasted indefinitely. That suits sea-level rise and
   high tides better than a short storm peak, where it overstates how far water spreads.
7. **Population** is WorldPop 2025, spread evenly over the land in each 1 km cell. Climate Central used LandScan
   2010, so people figures are not like-for-like.
8. **Sea-level rise is the central projection only.** For SSP5-8.5 in 2050, the AR6 17th–83rd
   percentile range is about 75–361 mm around a median of 212 mm (medians over the water-level
   points). The lower and upper estimates do not include this range.
9. **Local land movement:** the rise comes from AR6's 1° grid. AR6's own values at tide gauges can
   differ, probably because of local land movement. For SSP5-8.5 in 2050: Gulf of Khambhat (near
   72.6°E, 21.8°N) 326 mm against the 186 mm used; Hooghly/Sundarbans 268 mm
   at two gauges against 197 mm. Future rise may be understated there by 7–14 cm. Gauges also
   disagree with each other (another near the Hooghly gives 8 mm), so they are not used.
10. **Resolution:** 30 m terrain at a ~1 km checking scale. Embankments narrower than a cell may be
   missed or caught only partly by the terrain.

## 11. Points for internal review

These are questions noticed while writing this document. All seven were checked on 24 December 2026
(CHG-1250, CHG-1251); none changed the v6 settings, and one source for point 5 is still to be confirmed.
Effects are on flooded area today, measured tile by tile without passing water between tiles
(`evidence/review_points_20261224/`).

1. **Sea-level rise per point: checked, no change.** The values come from IRT's district layer, not
   from the AR6 grid at the point. "Median" is the AR6 50th percentile (step 4). Against the raw AR6
   SSP5-8.5 file interpolated at all 280 points, the values used differ by −0.2 mm at the median and at
   most 5 mm (2030), 12 mm (2050) and 21 mm (2070). The raw SSP2-4.5 file was not available; for that
   scenario we rely on the layer supplier's own recalculation, which found no mismatches.
2. **"2050" is the single AR6 year 2050: settled.** It is not a 2040–2060 mean. The wording in step 4
   is corrected; no numbers change.
3. **The epoch term** (0.0039 m): **checked, no change.** It was measured at Paradip and applied
   everywhere. It covers a two-year shift, so at a typical 3–4 mm of rise a year it could be about 5 mm
   off elsewhere, or about 0.2% of flooded area (10 mm adds 0.4%).
4. **The Diamond Harbour INCOIS gap** (0.73 m): **checked, kept.** It is computed against excluded point
   18312's 100-year level (3.00 m), but compares both sources at the same place. With the nearest
   open-coast point instead (0.49 m) or Paradip's gap (1.06 m), the upper estimate in the 10 Odisha and
   West Bengal tiles changes by −1.2% or +1.5%, about 0.5% nationally.
5. **COAST-RP's mean-sea-level reference period: small effect, source to be confirmed.** The dataset's
   README gives none. The paper on the tide model behind it (Muis et al. 2020) uses mean sea level over
   1986–2005; applying that to COAST-RP is our inference, because the COAST-RP paper could not be opened
   on the day. At Paradip that period is 14 mm below 1995–2014: at most about 0.6% of flooded area.
6. **The 0.10 m depth threshold: checked, no change.** It follows the SFINCS reporting convention. Kulp &
   Strauss mention no minimum depth. Dropping ours would add 3.1% (lower) or 1.6% (upper).
7. **DeltaDTM's water classes: settled.** They are the original Copernicus DEM mask: 0 no water, 1 ocean,
   2 lake, 3 river, plus 255 where DeltaDTM is clipped at 30 m. Seawater can pass through any connected
   lake whatever its height, so a raised reservoir could in principle carry flooding inland. In practice
   it does not: blocking raised lakes removes 0.2% of the area (loose test), and a stricter test at most
   about 2 km² in any of the 11 tiles where it mattered most. Blocking all lakes would remove 3.8%, mostly at Chilika,
   Pulicat and the Kutch flats; the first two are lagoons open to the sea and should stay connected.

## 12. Reproduce

Run from the repository root in the Windows `irt` environment (see `docs/coastal/national-run.md`).

```bash
# 1. Download inputs (once; 1.0 GB, ~67 min; reuses existing files)
python -m tools.coastal.national_sources --spec examples/coastal/national_india.yml
# 2. Print point levels only, no flooding (quick check of steps 2-4)
python -m tools.coastal.national_run --spec examples/coastal/national_india.yml --dry-run
# 3. Run (add --workers 10; the spec's reuse_run floods only the tiles changed since v6, remove it for a full run)
python -m tools.coastal.national_run --spec examples/coastal/national_india.yml
# 4. Review maps and web map (~20 min each)
python -m tools.coastal.review_maps --spec examples/coastal/national_india.yml
python -m tools.coastal.webmap --spec examples/coastal/national_india.yml
# Tests
python -m pytest -q tests/test_coastal_bathtub.py tests/test_coastal_national_run.py
```

All outputs go to `scratch/`; nothing is written to `processed_optimised`.

## 13. Glossary

- **Bathtub method:** floods every cell below a water level. **Connected** means it also has to be
  joined to the sea.
- **COAST-RP:** a global dataset of storm-tide return levels at coastal points (Dullaart et al. 2021).
- **Conduit / open water:** rivers, creeks, lagoons and sea, which pass water once reached.
- **DeltaDTM:** a global 30 m coastal terrain model with vegetation and buildings removed
  (Pronk et al. 2024).
- **EGM2008 geoid:** the reference surface DeltaDTM heights are measured from; roughly where the sea
  would sit with no tides, currents or winds.
- **Halo:** the border taken from neighbouring tiles around each tile.
- **INCOIS:** Indian National Centre for Ocean Information Services; its 2025 report gives extreme sea
  levels at 11 Indian tide gauges.
- **Mean sea level offset:** the height of mean sea level above the geoid at a place.
- **Return period (100-year level):** a level with a 1% chance of being reached in any year.
- **SSP2-4.5 / SSP5-8.5:** IPCC emission pathways: middle of the road and very high emissions.
- **Yearly high water:** COAST-RP's 1-year level, about the highest water reached in a typical year.

## Sources

- Kulp, S. A. & Strauss, B. H. (2019). New elevation data triple estimates of global vulnerability to
  sea-level rise and coastal flooding. *Nature Communications* 10:4844.
- Dullaart, J. C. M. et al. (2021). COAST-RP: a global coastal dataset of storm tide return periods.
  *Scientific Data*.
- Pronk, M. et al. (2024). DeltaDTM: a global coastal digital terrain model. *Scientific Data*.
- INCOIS (2025). ESSO-INCOIS-OMDA-TR-04(2025), Table 1.
- IPCC AR6 sea-level projections (Fox-Kemper et al. 2021; Garner et al. 2021).
- Vernimmen, R. et al. (2020), *Remote Sensing* 12:2827; Vernimmen & Hooijer (2023), GLL_DTM v2,
  Zenodo 7228643.
- Andersen, O. et al., DTU21 mean sea surface; DTU22 and DTU-UH22 mean dynamic topography.
- Pekel, J.-F. et al. (2016), JRC Global Surface Water.
- Shetye, S. R. (1999). Tides in the Gulf of Kutch, India. Continental Shelf Research 19:1771–1782.
- Mitra, A., Sanil Kumar, V. & Jena, B. K. (2020). Tidal characteristics in the Gulf of Khambhat, northern Arabian
  Sea. Oceanologia 62:443–459.
- WorldPop (2025), constrained population, India.
- Muis, S. et al. (2020). A high-resolution global dataset of extreme sea levels, tides, and storm surges,
  including future projections. Frontiers in Marine Science 7:263.
