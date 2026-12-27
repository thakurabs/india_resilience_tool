# National coastal flood map: all-India run and Climate Central comparison — CHG-0813

**Date:** 7 November 2026; results updated 25 December 2026 (CHG-1256, run v8).
**Method:** [method-step-by-step.md](method-step-by-step.md) (consolidated, step by step); dated decisions in [national-bathtub-method.md](national-bathtub-method.md).
**Pilots:** [Odisha](national-odisha-pilot.md), [Kerala](national-kerala-test.md).
**Spec:** `examples/coastal/national_india.yml`. **Evidence (current, v8):**
`evidence/national_india_20261225_v8/` (district table, point levels, run summary, run log,
one review map per state, Climate Central people comparison). Checks: `evidence/checks_20261122/`
(elevation, level-spreading, smoothing, Climate Central method comparisons) and
`evidence/dem_test_20261124/` (terrain models and sea-level offsets against ICESat-2, terrain
sensitivity run). Earlier runs: `evidence/national_india_20261110/` (v4),
`evidence/national_india_20261107/` and `evidence/climate_central_comparison_20261107/` (with the
retired inland drop).

> **Method (current, v8; v7 and v8 changed only water levels around Gujarat and the accounting):** Climate Central's published method (Kulp & Strauss 2019): a connected
> bathtub with **no inland drop** (CHG-0819). Every land cell is judged against **its own local
> water level** and floods only if it is below that level and connected to the sea through cells
> that are each below their own level, or through open water (CHG-0956). Each cell's level is a
> **smooth blend** of the COAST-RP points within 1° (CHG-0957). Two Hooghly-estuary points whose
> yearly level the global tide model gets badly wrong set no level (CHG-0959). Two water levels:
> lower = COAST-RP 100-year + AR6 median sea-level rise (Climate Central's "sea level rise + 100-year
> flood" setting), upper = lower + the INCOIS gap. Terrain: DeltaDTM, checked against ICESat-2 lidar
> and kept (CHG-0958). Details and the reasons for each change: the method document.

Status: **screening results for review. Not published.** The final map will show the lower estimate only (user decision,
26 December 2026; see Open items). Publication remains deferred (user decision, 6 November 2026).

## What was run

- **Coverage:** all 13 coastal states and union territories, 96 DeltaDTM tiles (the
  19 far-inland tiles in the North-East, Bihar/Jharkhand and Rajasthan left out).
- **Water levels:** 280 points: 270 COAST-RP points plus 10 Lakshadweep island proxies (below).
- **Scenarios:** today and SSP2-4.5 / SSP5-8.5 in 2030, 2050 and 2070, each with the
  lower and upper estimate; the yearly-high-water reference; and three comparison
  runs at the annual flood level (below). 18 floods per tile.
- **Inputs:** downloaded once: 1.0 GB in 67 minutes, no retries.
- **Runtime (v8, 25 December 2026):** 23 tiles flooded again, the rest copied from v7.
- **Runtime (v7, 24 December 2026):** 29 of 96 tiles were flooded again, 10 at a time, in about 18 minutes; the
  other 67, whose water levels did not change, were copied from v6.
- **Runtime (v6, 24 November 2026, one tile at a time):** **5 h 32 min** (05:43–11:16 UTC). Tiles pass water to
  each other until nothing changes: 96 → 84 → 10 → 0 tiles still changing (4 passes).
- **Checks (v6):**
  - Ordering holds in every district and scenario: yearly high water ≤ lower ≤ upper,
    and today ≤ 2030 ≤ 2050 ≤ 2070 for both pathways and both estimates.
  - Flooding is not cut off at tile edges: cells deeper than 0.5 m next to a dry cell make up
    1.77–1.78% of wet cells across tile edges, against 2.14–2.53% across a line through the
    middle of the same tiles.
  - No straight-line steps from the water-level field: largest jump between neighbouring cells
    3 mm on all 96 tiles (v5, with nearest-point levels: up to 1.8 m, about 7,000 visible step
    cells); confirmed on the review maps of West Bengal and Odisha.
  - Every island tile has open sea to start the water from.

## Changes made for the national run (user rulings, 7 November 2026)

1. **Lakshadweep has no COAST-RP point.** Each main island gets a flagged copy of
   point 9804 (in the Maldives, 147 km from Minicoy), the point the Minicoy INCOIS gap
   was computed against. **The northern islands are up to 524 km from that point.** This
   must be stated wherever Lakshadweep results are shown.
2. **Bad sea-level offsets are replaced by the median of neighbouring points.** Mean sea
   level above the geoid normally varies by a few centimetres between neighbouring
   points (median 0.027 m within 60 km). Points more than 0.25 m from their neighbours'
   median are treated as geoid or sea-surface errors. The check repeats, so a cluster of
   bad points cannot hide itself. Three points were replaced:

   | Point | Place | Offset before, m | After, m |
   |---|---|---:|---:|
   | 17028 | Palk Bay (Point Calimere) | −0.03 | 0.55 |
   | 17029 | Palk Bay | 0.10 | 0.46 |
   | 18308 | Kori Creek (Kutch) | 0.63 | 0.25 |

   Tamil Nadu gains about 26 km². The Kori Creek replacement removes about 190 km² of
   yearly-high-water land in the Kutch creeks. Its neighbours are the uniformly low
   Kutch and Khambhat points, which may themselves be biased. **The neighbour test cannot
   find an error shared by a whole stretch of coast**; the Gulf of Khambhat and Kutch
   offsets (0.15–0.21 m, against 0.5–1.0 m elsewhere) remain unverified.
3. **The Rann of Kutch is reported separately.** It is a seasonally flooded salt flat
   and would otherwise dominate Gujarat. Flooding inside the OpenStreetMap Great and
   Little Rann polygons goes to separate columns and is left out of all main figures.
   The Little Rann polygon (1,339 km²) is smaller than the commonly quoted area, so the
   separate figure is a minimum.
4. **Gujarat upper estimate: left as published** (superseded on 24 December 2026, CHG-1254: see "What changed since v4"). Bhavnagar's gap (2.38 m) also reaches
   the Saurashtra open coast and the Gulf of Kutch through latitude interpolation, so the
   upper estimate there is likely inflated (see the method document).
5. **Review notes:**
   - The straight dry line near Digha (West Bengal, 21.67°N) is a real raised road or
     embankment in the terrain, not an error.
   - The review-map zooms now shrink for atolls.

## Results (v8, CHG-1256)

Flooded land, km² (depth ≥ 0.10 m), Rann of Kutch excluded. Run `national_india_20261225_v8`,
25 December 2026. Last column: the terrain sensitivity run (below), lower estimate today.

| State / UT | Yearly high water | Lower, today | Upper, today | Lower, 2050 SSP5-8.5 | Upper, 2050 SSP5-8.5 | Sensitivity: lower, today |
|---|---:|---:|---:|---:|---:|---:|
| West Bengal | 10,849 | 12,734 | 13,717 | 13,015 | 13,929 | 12,947 |
| Gujarat | 2,443 | 6,902 | 10,365 | 7,547 | 11,055 | 7,367 |
| Odisha | 3,364 | 4,387 | 6,006 | 4,793 | 6,266 | 3,449 |
| Andhra Pradesh | 1,702 | 2,559 | 4,902 | 3,142 | 5,437 | 1,398 |
| Kerala | 1,094 | 1,204 | 2,252 | 1,493 | 2,439 | 1,926 |
| Maharashtra | 945 | 1,035 | 1,417 | 1,102 | 1,476 | 1,131 |
| Tamil Nadu | 568 | 847 | 1,546 | 1,063 | 1,783 | 1,615 |
| Andaman & Nicobar | 466 | 509 | 785 | 604 | 852 | 971 |
| Goa | 98 | 114 | 206 | 128 | 222 | 219 |
| Karnataka | 71 | 91 | 395 | 135 | 427 | 209 |
| Puducherry | 17 | 28 | 74 | 41 | 88 | 68 |
| Dadra, Nagar Haveli, Daman & Diu | 14 | 16 | 23 | 17 | 25 | 15 |
| Lakshadweep | 1 | 1 | 8 | 2 | 11 | 1 |
| **India** | **21,631** | **30,425** | **41,698** | **33,082** | **44,010** | **31,315** |

India, all scenarios (km², Rann excluded; people in millions, WorldPop 2025, placed on land cells, CHG-1253):

| Scenario | Lower | Upper | People, lower | People, upper |
|---|---:|---:|---:|---:|
| Today | 30,425 | 41,698 | 30.2 | 43.3 |
| 2030 SSP2-4.5 / SSP5-8.5 | 31,470 / 31,535 | 42,585 / 42,634 | 31.3 / 31.4 | 44.3 / 44.4 |
| 2050 SSP2-4.5 / SSP5-8.5 | 32,724 / 33,082 | 43,668 / 44,010 | 32.7 / 33.1 | 45.7 / 46.1 |
| 2070 SSP2-4.5 / SSP5-8.5 | 34,066 / 34,970 | 44,930 / 45,778 | 34.3 / 35.4 | 47.2 / 48.2 |

Yearly high water: 21,631 km², 21.5 M people. West Bengal carries most people (22.3 M in the lower
estimate today, 25.9 M in the upper), followed by Odisha, Maharashtra and Kerala (1.7–2.0 M in the
lower estimate; Kerala 4.6 M in the upper).

Rann of Kutch, reported separately (km²): yearly high water 370; today lower 739 / upper 815;
2050 SSP5-8.5 lower 760 / upper 823.

**Flooded land that is not in any figure above** (CHG-1254; separate columns in the tables):

| km² | Yearly high water | Lower, today | Upper, today |
|---|---:|---:|---:|
| Outside every block boundary (mostly tidal flats; 1,741 km² of the lower figure in Gujarat) | 1,832 | 2,106 | 2,237 |
| Below the water level, but called water by the GEDTM30 mask only (1,457 km² in Gujarat) | 2,270 | 2,686 | 2,929 |

The first is credited to the nearest block, and left out where another country's land is nearer. The
second is mostly real water for part of the time: tidal flats in Kachchh, salt pans, lagoon edges and fish ponds (CHG-1258,
`evidence/mask_water_20261225/`). About 374 km² of it (14%) looks like land, mostly farmland; counting that would add 1.2% to the
India lower estimate. Kerala is the exception: rice fields in Kuttanad are left out, so its lower estimate may be 5–10% too low.

**How to read these numbers.**

- **Much of the flooded land is already below an ordinary yearly high tide** (21,631 of 30,425 km²
  in the lower estimate). In West Bengal that is almost all of South 24 Parganas and the Sundarbans,
  land that embankments protect in reality; Kuttanad (Kerala) and other polders likewise. The
  method does not represent defences: the figures mean "land below the water level that the sea
  could reach", not "land that floods today". Satellite water records confirm it: in West Bengal,
  Odisha and Mumbai more than 70–90% of the land flooded at yearly high water has never been seen
  wet (`evidence/dem_test_20261124/gsw_test.csv`).
- **The terrain is the largest remaining uncertainty.** Against ICESat-2 lidar heights, our ground
  (DeltaDTM with our sea-level offsets) is close in Sundarbans–Kolkata (+0.07 m) and Mumbai
  (−0.11 m), slightly low in Odisha (−0.27 m), and too high in the Cauvery delta (+1.18 m), on the
  Kerala coast (+0.65 m) and over the Kutch creeks and Great Rann salt flats (+0.5 to +1.0 m). It is
  still the most accurate open terrain model tested (`evidence/dem_test_20261124/README.md`).

### Terrain sensitivity run (CHG-0961; repeated on v8 settings, CHG-1259)

The v8 run with DeltaDTM lowered or raised by a smooth correction fitted to the ICESat-2 lowland heights
(`national_india_20261225_v8_terrain`, `examples/coastal/national_india_terrain_sensitivity.yml`; evidence
`evidence/national_india_20261225_v8_terrain/`). Nationally it changes little: lower estimate today +3% (31,315 km²),
upper +2% (42,519 km²), yearly high water +6% (22,896 km²); people 32.2 M in the lower estimate (v8: 30.2 M) and 24.4 M at
yearly high water (21.5 M). By state it swings widely (lower estimate today): Andhra Pradesh −45%, Odisha −21%;
Puducherry +146%, Karnataka +130%, Goa +92%, Tamil Nadu +91%, Andaman & Nicobar +91%, Kerala +60%, Maharashtra +9%,
Gujarat +7%, West Bengal +2%. Only Gujarat differs from the first sensitivity run (it was +15% against v6). Its small total
hides opposite changes: Kachchh gains 597 km² and Bhavnagar loses 107 km².

**It is not adopted.** Scored against land that Landsat has regularly seen wet (JRC Global Surface
Water, yearly-high-water extent, Rann excluded), it agrees less well than v8 in eight of ten regions and about
equally in the Gulf of Khambhat and West Bengal (critical success index v8 / sensitivity: Kutch 0.51 / 0.46, Kerala 0.30 / 0.21, Cauvery 0.24 / 0.12, Andhra 0.18 / 0.15,
Gulf of Khambhat 0.17 / 0.17, Odisha 0.16 / 0.11, Goa–Karnataka 0.11 / 0.06). The 1 km lidar correction is too coarse for 30 m
flooding: it raises tidal flats together with higher farmland (Odisha, Andhra) and lowers whole
plantation landscapes (Cauvery, Kerala). It is reported as a range: **the states whose results
depend most on terrain error are Tamil Nadu, Kerala, Goa, Karnataka, Puducherry and Andaman & Nicobar (possibly
understated) and Andhra Pradesh and Odisha (possibly overstated).**

### What changed since v4 (method corrections)

| India, Rann excluded | v4 (10 Nov) | v5 (22 Nov) | v6 (24 Nov) | v7 (24 Dec) | v8 (25 Dec) |
|---|---:|---:|---:|---:|---:|
| Yearly high water, km² | 24,469 | 16,686 | 21,042 | 21,486 | 21,631 |
| Lower today, km² | 33,762 | 28,608 | 28,669 | 30,139 | 30,425 |
| Upper today, km² | 48,995 | 44,047 | 44,221 | 41,776 | 41,698 |
| People at the annual level, M (counted the same way, before CHG-1253) | 22.2 | 10.4 | 20.1 | – | – |
| Same, people placed on land cells (CHG-1253) | – | – | 21.4 | 21.5 | 21.5 |

- **v4 → v5 (CHG-0956):** v4 gave each cell the *highest* water level that could reach it, so the
  3.2–3.3 m level at the head of the Bay of Bengal spread onto deltas whose own coast is at
  2.1–2.3 m. Climate Central's method judges each place against its own level (verified in the
  Methods of Kulp & Strauss 2019). Largest falls: Puducherry, Tamil Nadu, Odisha, Gujarat.
- **v5 → v6 (CHG-0957, CHG-0959):** v5's nearest-point levels drew straight steps across the maps;
  levels are now blended smoothly. And two COAST-RP points inside the Hooghly estuary, whose yearly
  level (1.42 m) is 1.15 m below the highest tide INCOIS gives at Diamond Harbour (2.57 m), no
  longer set the level around Kolkata; West Bengal's yearly-high-water extent rises 67%.
- **v6 → v7 (CHG-1254), Gujarat only:**
  - *Gulf of Khambhat tide.* COAST-RP's tide model misses the amplification inside the Gulf. In 2014 the
    highest level was 5.84 m above mean sea level at Bhavnagar and 4.23 m at Hazira (Mitra et al. 2020);
    COAST-RP's yearly level is 2.9–3.3 m and 3.8 m there. INCOIS gives a highest tide of 5.22 m at
    Bhavnagar, above COAST-RP's 100-year level (4.42 m). The 6 November Kerala test had noted the gap and
    asked for a review. The yearly level is now raised to the gauges along each shore, and the lower
    100-year level by the same amount.
  - *Upper estimate.* 2.31 m of Bhavnagar's 2.38 m gap is that tide error, which the open coast does not
    have (Pipavav's measured tide agrees with COAST-RP). Saurashtra and Kutch now take Mumbai's gap
    (1.15 m), a stand-in because INCOIS has no gauge there.
  - Gujarat: lower 5,146 → 6,615 km², upper 12,887 → 10,443 km². Every state outside Gujarat, Maharashtra and
    Daman & Diu is identical to v6 (`evidence/national_india_20261224_v7/checks.txt`).
  - *Block areas* now use an equal-area projection (EPSG:6933). EPSG:7755 made them 4% too small to 5%
    too large, and 24 blocks had flooded shares above 100%.
- **v7 → v8 (CHG-1256), Kutch only:**
  - *Gulf of Kutch tide.* COAST-RP is 0.3–0.6 m low there. The highest tide is taken as the sum of the four main
    constituents mapped by Shetye (1999, Fig. 2a), along each shore. It gives 3.05 m at Mundra (port: 3.0 m), and its
    M2 + S2 is within 0.05 m of port figures at Okha, Sikka, Mundra and Kandla (0.2 m low at Navlakhi, 0.3 m high
    at Rozi). At four of the five stations of Mitra et al. (2020) the year's highest level was 9–23% above the same sum.
    The upper estimate rises too, because Mumbai's gap does not hold this tide.
  - *Levels taken from the wrong side of a peninsula.* The blend uses every point within 1–2°, even across land.
    Banni took levels from the Gulf of Kutch over the hills (up to about 1.2 m too high; its water comes from Kori
    Creek), and the head of the Little Rann took them from the Gulf of Khambhat (about 1.1 m too high). Two level
    regions now use only the points on the side the water comes from. Following the water's route to every flooded
    part of India found no other place (`leak_check.txt`). With the regions, the error at the head of the Little Rann
    and in eastern Banni is gone. The level in the rest of Banni and the northern Great Rann stays uncertain by about 0.3–0.5 m: the
    nearest usable points are 100 km or more away, and water can reach the northern Rann from both sides. Where the regions meet on the open Rann (70.38°E), about 2 km
    of flooded edge has a step in level.
  - Gujarat: lower 6,615 → 6,902 km², upper 10,443 → 10,365 km². Every other state is identical to v7
    (`checks.txt`).
- **Checked and not changed:** switching the sea-level offset source to DTU-UH22 (CHG-0962; the lidar
  favours our offsets on six of seven coast segments) and the terrain correction above (CHG-0961).

## How do we compare with Climate Central?

### Update, v8 (25 December 2026)

- **People below the annual flood level:** ours 21.5 M (1.48% of the population; 2050: 24.6 M /
  25.0 M), Climate Central (CoastalDEM) 31 M (2.6%; 2050: 36 M). That is **57% of their share**. It was
  27% in v5 and 53% in the first v6 count. The first rise is the Hooghly correction (CHG-0959), which
  lifts yearly levels around Kolkata; the second comes from moving people off open water onto land
  within each 1 km cell, as Kulp & Strauss do (CHG-1253). The terrain sensitivity run gives 24.4 M
  (1.68%). (`evidence/national_india_20261225_v8/climate_central_comparison.csv`)
- **Map regions** at Climate Central's map setting (100-year + AR6 median, SSP5-8.5, 2050), flooded
  km², v4 / v5 / v6: Kolkata and upper Hooghly (Climate Central shows more) 548 / 369 / **503**;
  Cauvery delta (ours more) 929 / 498 / 505; Puri–Chilika (ours more) 1,244 / 670 / 667; Kerala
  coast (ours more) 1,328 / 1,234 / 1,238; Little Rann (ours more) 551 / 552 / 538; Mahanadi
  (both) 4,342 / 3,506 / 3,511; Sundarbans (both) 5,714 / 5,627 / 5,649. The method corrections
  moved us towards Climate Central's map in every region where the screenshots differed except the
  Little Rann.
- **Why we still flood less:** with the same method, the remaining gap is terrain. Climate
  Central's CoastalDEM sits 0.35–0.9 m below our ground in Odisha, Kutch, Mumbai and the Cauvery
  delta, and against ICESat-2 it is too low in Odisha (−0.61 m), Kutch (−0.40 m) and Mumbai
  (−0.73 m) (`evidence/dem_test_20261124/`). Population data (LandScan 2010 against WorldPop 2025)
  may add to the people gap; not yet tested.
- **Kolkata (correction):** the earlier guess that DeltaDTM keeps building height in the city core
  is wrong. In the core DeltaDTM is the *lowest* of three terrain models (median 4.1 m against
  GEDTM30 7.2 m and the Copernicus surface model 7.6 m), and v6 floods about half of the core in the
  lower estimate (`evidence/checks_20261122/elev_check.csv`).

The sections below are the earlier comparison (v3/v4), kept for the record.

### What can be compared

Climate Central's flood maps and elevation model (CoastalDEM) are licensed, and its
screening tool serves map images only. Its published national numbers are in Kulp &
Strauss (2019), *New elevation data triple estimates of global vulnerability to
sea-level rise and coastal flooding*, Nature Communications 10:4844, Supplementary
Data 1. They are **people** (not area), living on land below the **annual** flood level
(not the 100-year level). The method is a connected "bathtub" with **no inland drop**,
no defences and 2010 population.

So no like-for-like 100-year area comparison is possible. Instead we re-ran our
model at **their statistic**, the annual flood level, two ways:

- **Their method:** a connected bathtub with no inland drop.
- **Our method:** the 0.2 m/km drop.

People are counted with WorldPop 2025. Because India's population differs between the
two datasets (1.2 bn in 2010 against 1.457 bn in 2025), the **share of national
population** is the fairer measure. The Rann is included here, because Climate Central
does not separate it.

### Result

People on land below the annual flood level, India:

| | Today | 2050, SSP2-4.5 / RCP4.5 | 2050, SSP5-8.5 / RCP8.5 |
|---|---:|---:|---:|
| **Ours, their method (no drop), DeltaDTM** | 22.2 M (1.5%) | 24.9 M (1.7%) | 25.3 M (1.7%) |
| **Ours, our method (0.2 m/km drop)** | 0.85 M (0.06%) | 1.3 M (0.09%) | 1.35 M (0.09%) |
| Climate Central, CoastalDEM v1 | 31 M (2.6%) | 36 M (3.0%) | 36 M (3.1%) |
| Same study, SRTM terrain | 4.0 M | 5.1 M | 5.2 M |
| Same study, MERIT-DEM terrain | 4.1 M | 8.1 M | 8.3 M |

Rerun on the v4 results (22 November 2026, CHG-0954): the no-drop row is unchanged
(22.2 / 24.9 / 25.3 M; 24,909 / 27,146 / 27,517 km² with the Rann), because v4 uses
exactly the settings of these comparison runs. The no-drop row **is now our method**;
the with-drop row is the retired method, kept for the record. v4 output:
`evidence/national_india_20261110/climate_central_comparison.csv`.

Ranges on the Climate Central 2050 figures (5th–95th percentile of sea-level rise)
are in `evidence/climate_central_comparison_20261107/comparison.csv`. Flooded area at
the annual level, ours: 24,909 km² without the drop and 2,572 km² with it, today.
Figures updated 10 November 2026 after the cross-tile fix (CHG-0813d, below); before
it the no-drop rows were 16.4 / 19.1 / 19.6 M (20,966 km²), cut off at tile edges.

### What this tells us

1. **With the same method, we find about 60% of Climate Central's exposure.** That's
   1.5% of the population against 2.6% today, and 1.7% against 3.1% in 2050. It is
   about five times what the same study finds with SRTM or MERIT-DEM terrain. Terrain
   alone changes the answer eightfold within Climate Central's own study, so this sits
   well inside the spread between elevation models. Population data also differ:
   WorldPop places people only on mapped settlements, LandScan spreads them more
   widely. The difference is therefore plausible, but it does not show which one is
   right.
2. **The rise to 2050 is similar.** Ours rises 12–14% from today to 2050, Climate
   Central's 16–19%. The sea-level-rise component behaves similarly.
3. *(Historical: this point led to the CHG-0819 ruling; the drop is now retired.)*
   **The inland drop is the biggest single choice in our method.** At the annual level
   it cuts flooded area about tenfold and people about 25-fold. Climate Central's numbers
   answer "who lives on land below the water level, if the sea could reach it". Ours
   answer "how far a storm tide lasting a few hours actually spreads". The drop was fitted to SFINCS
   at Paradip (CHG-0811) for 100-year storm tides, not for annual levels. For annual
   levels it may be too strong, because a high tide repeats every 12 hours.
   **Anyone comparing our maps with Climate Central's will see far less flooding on
   ours, mostly for this reason, not because of terrain or water levels.**
4. **What we cannot conclude:** neither source has been checked against observed
   floods in India. This comparison checks our terrain and water levels against a
   published, peer-reviewed screening study. It does not validate the drop rate. The
   first observational check would be a satellite-mapped flood extent, such as
   Cyclone Fani in 2019.

### Map comparison with the Coastal Risk Screening Tool (CHG-0813d, 10 November 2026)

**What changed after the comparison above.**

- *The 2019 paper is not the only source.* Climate Central's current online tool
  (`coastal.climatecentral.org`) offers the 100-year flood, not only the annual flood.
  Outside the US it uses **COAST-RP flood levels** and **IPCC AR6 median sea-level
  rise**, the same inputs as ours. With "sea level rise + 100-year flood", "exclude
  areas isolated by higher land", "medium luck", "Leading Consensus (IPCC 2021)" and
  2050, its map uses the same water levels as **our lower estimate without the inland
  drop**. The only differences left are terrain (their CoastalDEM, our DeltaDTM) and
  our drop.
- *A defect was fixed first.* Without the drop, water travels further than a tile's
  16 km halo. Tiles now pass water to each other until nothing changes. A test shows
  the tiled result equals one global run; the West Bengal cluster settled in 4 passes
  and the national run in 6. Water below −5 m is not passed on: it could only flood
  land lower than that, which in DeltaDTM is mines and pits (Neyveli, −97 m). On the
  cluster this changed 2 cells (0.002 km²) against an exact run.
- *Effect of the fix.* Our 100-year results with the drop did not change (within
  ±0.01%). The no-drop annual-flood runs gained 16–19% in area and 36% in people
  (mostly densely populated Purba Medinipur and the Kolkata fringe); the people table
  above has been updated.

**National areas at Climate Central's settings** (100-year + AR6 median; Rann of Kutch
included, since Climate Central does not separate it):

| | Today | 2050 SSP2-4.5 | 2050 SSP5-8.5 |
|---|---:|---:|---:|
| Ours, no drop | 34,550 km² | 37,314 km² | 37,610 km² |
| Ours, lower estimate with drop | 5,331 km² | 6,236 km² | 6,386 km² |

Without the Rann the no-drop figures are 33,762 / 36,512 / 36,806 km² (corrected
10 November 2026: they were first labelled as including the Rann).

**Visual comparison.** The user took screenshots of the tool at these settings
(SSP5-8.5, 2050) for the east coast, Gujarat–Mumbai and the south. Our maps for the
same extents are in `evidence/climate_central_comparison_20261107/regions/screenshot_extent_*`,
and as a 16-page PDF atlas styled like Climate Central's map (made by `map_pdf.py`;
Part A at their settings, Part B with our inland drop).
Climate Central's images are not stored here (their maps are licensed); the comparison
is visual only, because their data cannot be downloaded freely.

- **The same places flood.** Both maps pick out the Sundarbans and Hooghly, the
  Mahanadi delta from Paradip to Balasore, the western Great Rann and the head of the
  Gulf of Kutch, both shores of the Gulf of Khambhat, the strip from Surat to Mumbai,
  Vembanad/Kuttanad, the Cauvery delta at Vedaranyam and the Pulicat–Nellore coast.
  Saurashtra, Karnataka, Goa and most of the Andhra and Tamil Nadu coast are largely
  dry in both.
- **Where ours shows more:**
  - the Kerala coast north and south of Vembanad (Thrissur to Kollam);
  - the Cauvery delta coast north of Vedaranyam;
  - the Puri–Chilika shore;
  - the Little Rann of Kutch.
- **Where Climate Central shows more:** Kolkata and the Hooghly upstream of it. On
  their map the flooding covers the city and reaches about 23.2°N. Ours floods up to
  the city's southern and eastern edges (Howrah, the eastern fringe) but leaves the
  city core and the Hooghly north of about 22.7°N dry (corrected 10 November 2026
  after the zoomed atlas page; the first reading said ours stopped short of the city). A likely reason (checked 22 November 2026 and found wrong: see the v6 update above): DeltaDTM is built from the
  Copernicus surface model and may keep some building height in dense cities, while
  CoastalDEM was corrected specifically for urban areas. Kolkata's elevation is
  worth checking against an independent source.
- **The drawing method is not the cause.** Our maps were drawn two ways at about 1 km
  per cell: a cell red if any 30 m cell inside is flooded, or only if at least half
  is. The differences above appear both ways.
- **Bottom line.** Our terrain and water levels give a map that agrees with Climate
  Central's on *where* flooding happens, with local differences in *how far* it
  spreads that go both ways. Our own method (with the inland drop) shows far less
  everywhere: about one sixth of the area at the same water level.

## Return periods: 1, 10, 100 and 500 years (CHG-1267)

Lower estimate, run `national_india_20261227_return_periods` (evidence: `evidence/national_india_20261227_return_periods/`). A
100-year level has a 1% chance of being reached in any year. Sea-level rise is added to it, so rare levels become more common. India,
km² (million people), Rann excluded:

| Scenario | 1 year | 10 years | 100 years | 500 years |
|---|---:|---:|---:|---:|
| Today | 21,631 (21.5) | 23,407 (23.8) | 30,425 (30.2) | 40,856 (40.5) |
| 2030 SSP2-4.5 | 22,843 (22.8) | 24,490 (25.0) | 31,470 (31.3) | 41,799 (41.5) |
| 2050 SSP2-4.5 | 24,236 (24.6) | 25,756 (26.6) | 32,724 (32.7) | 42,967 (43.0) |
| 2070 SSP2-4.5 | 25,739 (26.5) | 27,228 (28.7) | 34,066 (34.3) | 44,344 (44.7) |
| 2030 SSP5-8.5 | 22,902 (22.9) | 24,547 (25.1) | 31,535 (31.4) | 41,851 (41.6) |
| 2050 SSP5-8.5 | 24,614 (25.0) | 26,125 (27.0) | 33,082 (33.1) | 43,306 (43.4) |
| 2070 SSP5-8.5 | 26,663 (27.6) | 28,166 (29.8) | 34,970 (35.4) | 45,215 (45.7) |

- **10 years adds little to 1 year.** In most states the levels are within 0.15 m, well inside the terrain error (mean 0.75 m).
- **The large steps are at 100 and 500 years,** mainly in Gujarat, West Bengal, Odisha and Andhra Pradesh. The 500-year levels rest on
  simulated cyclones and are the most uncertain.
- **Kerala barely changes** (1,094 to 1,244 km² today), partly because COAST-RP has no waves.
- **Lower estimate only:** the INCOIS gap is defined at 100 years, so there is no upper estimate at other return periods.
- **Against Climate Central** (same sea-level source; areas read from screenshots, 2050 SSP5-8.5), flooded in both ÷ flooded in either at
  1 / 10 / 100 / 500 years: Mahanadi delta 70 / 77 / 84 / 87%, Kochi–Kuttanad 62 / 63 / 63 / 64%, Krishna–Godavari 52 / 54 / 68 / 81%.
  At 1 and 10 years ours floods more in all three. Their images are licensed and not stored here.

## Check against two cyclones (CHG-1257)

New water seen by satellite after Amphan (2020) and Yaas (2021) in Odisha and West Bengal, within 10 km of the sea
(`evidence/cyclone_checks_20261224/`). The lower estimate holds 90% (Amphan) and 97% (Yaas) of it, **but it also covers
76% and 87% of that land, so the match is only modest support.** Land inside it was newly wet about 3 and 5 times as often
as land outside. The yearly-high-water extent alone holds 85% and 90%, so the storms do not test the 100-year level.
Most misses are in Balasore, on higher ground southwest of the town. In Amphan that ground was equally wet at every
height up to 8 m above the flood level, which points to rain, wet fields or radar error rather than the sea.

## Open items

- **Kori Creek tide** has not been checked against any gauge; it now sets the level in Banni.
- **Observed floods:** checked for two cyclones in Odisha and West Bengal only (above). The 100-year extent itself is still
  untested, and nothing has been checked in Gujarat or the south.
- **North of Bhavnagar** nothing measured was found; the correction is held constant there.
- **Flood defences: decided, not represented** (user ruling, 27 November 2026). The map shows
  land below the water level that the sea can reach, as Climate Central's global maps do
  (Kulp & Strauss 2019 do not consider defences, for lack of data). No defended-area overlay or
  separate count of people behind embankments. Readers should know that much of the land flooded
  at yearly high water (Sundarbans, Kuttanad and other polders) is protected by embankments in
  reality.
- **Terrain:** DeltaDTM is too high in the Cauvery delta, on the Kerala coast and over the Kutch
  salt flats (ICESat-2); the 1 km lidar correction did not improve agreement with observations.
  Next candidates: FathomDEM (Zenodo access request needed) and ICESat-2 tracks at 30 m (NASA
  Earthdata login needed).
- **Population:** test LandScan (Climate Central's source) against WorldPop (registration needed).
- **Unverified sea-level offsets** at Karwar (Karnataka) and Point Calimere (Tamil Nadu): our offset
  dips 0.4–0.5 m below DTU-UH22 there and no bare ground nearby can test it.
- **Final map: the lower estimate only** (user decision, 26 December 2026). It must be labelled as low-end, for example "Low-end
  estimate: waves not included, actual flooding could reach further": gauges at Visakhapatnam and Kochi have already exceeded its
  100-year level. The upper estimate stays in these tables.
- Publication: deferred, a separately approved step.
- ~~Kolkata DeltaDTM urban bias~~ (wrong: DeltaDTM is lowest there); ~~Kutch/Khambhat offsets~~
  (open-shore offsets match ICESat-2; the inland residual is radar terrain over salt flats);
  ~~Odisha yearly-high-water extent~~ (terrain confirmed by three models; much of it was v4's
  spreading of higher levels, removed in v5); ~~inland drop~~ (retired, CHG-0819).

## Reproduce

```bash
python -m tools.coastal.national_sources --spec examples/coastal/national_india.yml   # 1.0 GB, ~67 min
python -m tools.coastal.national_run --spec examples/coastal/national_india.yml       # full run: remove reuse_run from the spec; add --workers 10 (about 3 GB each)
python -m tools.coastal.national_run --spec examples/coastal/national_india_return_periods.yml --workers 20   # 1, 10, 100, 500 years, ~65 min; --resume continues a stopped run after pass 1
python -m tools.coastal.review_maps --spec examples/coastal/national_india.yml        # ~20 min
python -m tools.coastal.webmap --spec examples/coastal/national_india.yml             # ~20 min
python docs/coastal/evidence/climate_central_comparison_20261107/compare.py scratch/coastal/national_india_20261225_v8/districts.csv docs/coastal/evidence/national_india_20261225_v8/climate_central_comparison.csv
# runs made before CHG-1253 need their people recounted first: python -m tools.coastal.recount_people --spec <that run's spec> --out <folder>
# terrain sensitivity (CHG-0961, CHG-1259)
python -m tools.coastal.build_terrain_adjustment --spec examples/coastal/national_india.yml --gll <GLL_DTM_v2_220608.tif> --counts <GLL_DTM_v2_220608_counts.tif> --out scratch/coastal/dem_test/terrain_adjustment_gll_v1.tif
python -m tools.coastal.national_run --spec examples/coastal/national_india_terrain_sensitivity.yml --workers 16   # ~25 min (29 tiles; the rest reused from the v6 sensitivity run)
```

Kulp & Strauss extracts (India and World rows) are from Supplementary Data 1 (people,
millions) and the matching percent-of-population table; full-file sha256
`37a6ab2f…0b81` and `76d1601b…9605`.
