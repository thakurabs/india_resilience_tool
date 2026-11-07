# National coastal flood map: all-India run and Climate Central comparison — CHG-0813

**Date:** 7 November 2026. **Method:** [national-bathtub-method.md](national-bathtub-method.md).
**Pilots:** [Odisha](national-odisha-pilot.md), [Kerala](national-kerala-test.md).
**Spec:** `examples/coastal/national_india.yml`. **Evidence:** `evidence/national_india_20261107/`
(district table, point levels, run summary, one review map per state) and
`evidence/climate_central_comparison_20261107/`.

Status: **screening results for review. Not published, not presented.** Presentation
and publication remain deferred (user decision, 6 November 2026).

## What was run

- **Coverage:** all 13 coastal states and union territories, 96 DeltaDTM tiles (the
  19 far-inland tiles in the North-East, Bihar/Jharkhand and Rajasthan left out).
- **Water levels:** 280 points: 270 COAST-RP points plus 10 Lakshadweep island proxies (below).
- **Scenarios:** today and SSP2-4.5 / SSP5-8.5 in 2030, 2050 and 2070, each with the
  lower and upper estimate; the yearly-high-water reference; and five comparison
  runs at the annual flood level (below).
- **Inputs:** downloaded once: 1.0 GB in 67 minutes, no retries.
- **Runtime:** the run took **2 h 20 min** (20 floods per tile); the first run, without
  the comparison runs, took 1 h 42 min.
- **Checks:**
  - Odisha and Kerala reproduce their pilot results exactly.
  - Flooding is not cut off at tile edges: deep-water-next-to-dry pairs occur at
    1.03% of wet cells along tile edges, against 0.93% inside tiles.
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
4. **Gujarat upper estimate: left as published.** Bhavnagar's gap (2.38 m) also reaches
   the Saurashtra open coast and the Gulf of Kutch through latitude interpolation, so the
   upper estimate there is likely inflated (see the method document).
5. **Review notes:**
   - The straight dry line near Digha (West Bengal, 21.67°N) is a real raised road or
     embankment in the terrain, not an error.
   - The review-map zooms now shrink for atolls.

## Results

Flooded land, km² (depth ≥ 0.10 m), Rann of Kutch excluded:

| State / UT | Yearly high water | Lower, today | Upper, today | Lower, 2050 SSP5-8.5 | Upper, 2050 SSP5-8.5 |
|---|---:|---:|---:|---:|---:|
| Gujarat | 777 | 1,765 | 3,760 | 1,904 | 3,981 |
| Odisha | 241 | 825 | 1,866 | 1,005 | 2,095 |
| West Bengal | 358 | 858 | 1,594 | 1,064 | 1,742 |
| Andhra Pradesh | 209 | 445 | 1,427 | 637 | 1,675 |
| Maharashtra | 324 | 441 | 896 | 516 | 968 |
| Andaman & Nicobar | 402 | 443 | 715 | 536 | 784 |
| Kerala | 66 | 84 | 593 | 151 | 748 |
| Tamil Nadu | 136 | 245 | 493 | 308 | 611 |
| Karnataka | 10 | 16 | 256 | 30 | 287 |
| Goa | 12 | 15 | 77 | 23 | 88 |
| Puducherry | 3 | 6 | 35 | 13 | 44 |
| Dadra, Nagar Haveli, Daman & Diu | 11 | 14 | 23 | 15 | 24 |
| Lakshadweep | 0 | 1 | 7 | 1 | 10 |
| **India** | **2,550** | **5,159** | **11,742** | **6,201** | **13,057** |

Rann of Kutch, reported separately (km²): yearly high water 23; today lower 172 /
upper 282; 2050 SSP5-8.5 lower 185 / upper 287.

People on flooded land (WorldPop 2025, thousands): today lower 1,930 / upper 6,762;
2050 SSP5-8.5 lower 2,527 / upper 7,997. Maharashtra (Mumbai region), Kerala and
Andhra Pradesh carry the most people in the upper estimate.

## How do we compare with Climate Central?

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
| **Ours, their method (no drop), DeltaDTM** | 16.4 M (1.1%) | 19.1 M (1.3%) | 19.6 M (1.3%) |
| **Ours, our method (0.2 m/km drop)** | 0.85 M (0.06%) | 1.3 M (0.09%) | 1.35 M (0.09%) |
| Climate Central, CoastalDEM v1 | 31 M (2.6%) | 36 M (3.0%) | 36 M (3.1%) |
| Same study, SRTM terrain | 4.0 M | 5.1 M | 5.2 M |
| Same study, MERIT-DEM terrain | 4.1 M | 8.1 M | 8.3 M |

Ranges on the Climate Central 2050 figures (5th–95th percentile of sea-level rise)
are in `evidence/climate_central_comparison_20261107/comparison.csv`. Flooded area at
the annual level, ours: 20,966 km² without the drop and 2,572 km² with it, today.

### What this tells us

1. **With the same method, we find about half of Climate Central's exposure.** That's
   1.1% of the population against 2.6% today, and 1.3% against 3.1% in 2050. It is
   four times more than the same study finds with SRTM or MERIT-DEM terrain. Terrain
   alone changes the answer eightfold within Climate Central's own study, so "half of
   CoastalDEM" sits well inside the spread between elevation models. Population data
   also differ: WorldPop places people only on mapped settlements, LandScan spreads
   them more widely. The difference is therefore plausible, but it does not show
   which one is right.
2. **The rise to 2050 matches.** Ours rises 17–20% from today to 2050, Climate
   Central's 16–19%. The sea-level-rise component behaves the same.
3. **The inland drop is the biggest single choice in our method.** At the annual level
   it cuts flooded area eightfold and people twentyfold. Climate Central's numbers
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

## Open items

- Decide how the inland drop should be described next to Climate Central-style
  numbers, and whether annual-flood maps should use it at all.
- Gulf of Khambhat / Kutch sea-level offsets (0.15–0.21 m): a regional error or a real
  signal? A tide-gauge datum check is needed.
- Kori Creek offset replacement (0.63 → 0.25 m) lowers water in the Kutch creeks; review.
- Flood defences (Sundarbans embankments, Kuttanad polders) are not represented.
- Presentation and publication: deferred.

## Reproduce

```bash
python -m tools.coastal.national_sources --spec examples/coastal/national_india.yml   # 1.0 GB, ~67 min
python -m tools.coastal.national_run --spec examples/coastal/national_india.yml       # ~2 h 20 min
python -m tools.coastal.review_maps --spec examples/coastal/national_india.yml        # ~20 min
python docs/coastal/evidence/climate_central_comparison_20261107/compare.py scratch/coastal/national_india_20261107_v2/districts.csv
```

Kulp & Strauss extracts (India and World rows) are from Supplementary Data 1 (people,
millions) and the matching percent-of-population table; full-file sha256
`37a6ab2f…0b81` and `76d1601b…9605`.
