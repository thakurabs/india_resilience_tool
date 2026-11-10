# National coastal flood map: all-India run and Climate Central comparison — CHG-0813

**Date:** 7 November 2026. **Method:** [national-bathtub-method.md](national-bathtub-method.md).
**Pilots:** [Odisha](national-odisha-pilot.md), [Kerala](national-kerala-test.md).
**Spec:** `examples/coastal/national_india.yml`. **Evidence:** `evidence/national_india_20261107/`
(district table, point levels, run summary, one review map per state) and
`evidence/climate_central_comparison_20261107/`.

> **10 November 2026 (CHG-0819):** after the comparison below, the user ruled that the
> national map uses **Climate Central's published method (no inland drop)**, keeping
> both water levels (lower = Climate Central's 100-year setting, upper = + INCOIS gap).
> The results tables in this document are from the earlier runs with the 0.2 m/km drop
> and will be replaced after the national rerun (`national_india_20261110_v4`, not yet run).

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
| **Ours, their method (no drop), DeltaDTM** | 22.2 M (1.5%) | 24.9 M (1.7%) | 25.3 M (1.7%) |
| **Ours, our method (0.2 m/km drop)** | 0.85 M (0.06%) | 1.3 M (0.09%) | 1.35 M (0.09%) |
| Climate Central, CoastalDEM v1 | 31 M (2.6%) | 36 M (3.0%) | 36 M (3.1%) |
| Same study, SRTM terrain | 4.0 M | 5.1 M | 5.2 M |
| Same study, MERIT-DEM terrain | 4.1 M | 8.1 M | 8.3 M |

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
3. **The inland drop is the biggest single choice in our method.** At the annual level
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
  after the zoomed atlas page; the first reading said ours stopped short of the city). A likely reason (not checked): DeltaDTM is built from the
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

## Open items

- Check Kolkata's DeltaDTM elevation against an independent source (urban bias?).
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
