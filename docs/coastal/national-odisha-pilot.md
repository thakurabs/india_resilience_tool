# Odisha pilot of the national coastal flood map — CHG-0812

**Date:** 6 November 2026. **Method:** [national-bathtub-method.md](national-bathtub-method.md).
**Evidence:** `evidence/national_odisha_20261106/`.

This is a screening estimate of where a 100-year coastal flood could reach,
today and with future sea-level rise. It is not a flood forecast and has not
been checked against observed floods.

## What was run

- **Area:** the whole Odisha coast (19.1–21.6°N), as 8 DeltaDTM tiles with a
  0.15° overlap from neighbouring tiles so water can cross tile edges.
- **Scenarios:** today (no added sea-level rise), and SSP2-4.5 and SSP5-8.5 in
  2030, 2050 and 2070. Each scenario has a **lower** and an **upper** water-level
  estimate.
- **Reference:** land already wet at a typical yearly high water (COAST-RP 1-year level).
- **Drop rate:** 0.2 m per km inland (calibrated at Paradip).
- **Runtime:** 120 flood runs in about 12 minutes in total on this machine.
- **Downloads:** about 120 MB in total (DeltaDTM tiles, GEDTM30 water-mask crops,
  geoid and mean-sea-surface windows). Receipts with hashes are in
  `source_receipts/`.

### Water level at each coastal point

`levels.csv` lists every COAST-RP point used (37, including neighbouring Andhra
Pradesh and West Bengal points that feed the tile overlaps):

| Part | Odisha range | Source |
|---|---|---|
| 100-year storm tide (lower estimate) | 1.3–3.4 m | COAST-RP |
| Extra for the upper estimate | 0.84–1.06 m | INCOIS 2025 gap, interpolated along the coast |
| Mean sea level above the terrain's zero (geoid) | 0.75–1.03 m | DTU21 minus EGM2008, 10–30 km offshore |
| Sea-level rise, SSP5-8.5 2050 | 0.19–0.20 m | IRT Sea Level Rise layer (AR6), nearest coastal district |

**A correction found during the pilot.** At the shoreline itself, the satellite
mean sea surface is contaminated by land. At one Ganjam point it gave 0.47 m,
against 0.91 m just 7 km offshore. Each point therefore uses the median over sea
cells 10–30 km away. At Paradip this gives 0.80 m, compared with 0.66 m in the
SFINCS pilot. The calibrated drop rate is not affected, because SFINCS and the
static method were given the same water level during calibration. Six points at
the edge of the downloaded area had no sea cells in range and took the value of
the nearest point (flagged by `msl_offset_sea_cells` = 0 in `levels.csv`).

## Results

Flooded land, Odisha total, km² (depth ≥ 0.10 m):

| Scenario | Lower, total | Lower, beyond yearly high water | Upper, total | Upper, beyond yearly high water |
|---|---:|---:|---:|---:|
| Today | 825 | 585 | 1,866 | 1,625 |
| SSP2-4.5, 2030 | 891 | 650 | 1,961 | 1,720 |
| SSP2-4.5, 2050 | 979 | 738 | 2,064 | 1,824 |
| SSP2-4.5, 2070 | 1,091 | 850 | 2,187 | 1,946 |
| SSP5-8.5, 2030 | 895 | 654 | 1,965 | 1,724 |
| SSP5-8.5, 2050 | 1,005 | 764 | 2,095 | 1,854 |
| SSP5-8.5, 2070 | 1,158 | 917 | 2,264 | 2,023 |

About **241 km² is already wet at a typical yearly high water**: tidal flats,
marshes and mangroves that the terrain model counts as land, mostly on the
Balasore and Bhadrak coast. The "beyond yearly high water" columns remove it, so
they show the extra area a 100-year flood adds.

By district, area beyond yearly high water, km²:

| District | Today, lower | Today, upper | SSP5-8.5 2050, lower | SSP5-8.5 2050, upper |
|---|---:|---:|---:|---:|
| Baleshwar | 205 | 424 | 245 | 459 |
| Bhadrak | 240 | 414 | 278 | 452 |
| Kendrapara | 98 | 371 | 147 | 420 |
| Jagatsinghapur | 26 | 203 | 53 | 238 |
| Puri | 15 | 175 | 36 | 225 |
| Ganjam | 1 | 38 | 4 | 60 |

![Odisha quick-look](evidence/national_odisha_20261106/quicklook_odisha.png)

Lower and upper estimates on one map. Dark navy is land already wet at a yearly
high water; mid blue floods in the lower estimate; light blue is the extra land
the upper estimate adds. The lower flood always lies inside the upper one.

![Odisha lower vs upper extent](evidence/national_odisha_20261106/extent_lower_upper_odisha.png)

### What the results say

- **The gap between the lower and upper estimates is larger than the effect of
  sea-level rise.** Sea-level rise to 2050 adds about 180 km² (lower) to 230 km²
  (upper). The choice of water-level source changes the answer by about
  1,000 km². This is why both estimates are shown.
- **The flood reaches 2–10 km inland,** widest on the low Balasore and Bhadrak
  coast and the Mahanadi delta, and narrowest on the steeper Puri and Ganjam coast.
- **The block ranking is plausible.** The most-affected blocks are Baliapal,
  Basudevpur, Rajnagar, Astaranga, Erasama and Mahakalapada. Erasama and the
  Rajnagar–Mahakalapada coast were among the worst hit by the 1999 super cyclone.
  This is a qualitative check only.
- **The 1999 super cyclone pushed water further inland** than even the upper
  estimate shows here. That is consistent with the warning that both water-level
  sources are probably low for the most severe cyclones on this coast.

### Riverine co-exposure flag

A block is flagged when at least 1% of its area floods from the coast **and**
at least 1% from rivers (JRC RP100 extent, same total-area basis). In coastal
Odisha the riverine layer floods 70–95% of most delta blocks, so **every
coastally flooded block is also flagged**. That is a true finding for a delta,
not a fault. The flag should separate blocks on steeper coasts. Both shares are
in `blocks.csv`, so users can see the amounts, not just the flag.

## Checked against references — CHG-0815

The upper estimate floods about twice the area of the lower one. This section
checks that against published references. Evidence:
`evidence/national_odisha_20261106/reference_comparison/` (tables, datum
working and a sources list with file hashes).

### Is the gap a calculation error? No

- At every point, upper level = lower level + the INCOIS gap (0.84–1.06 m in
  Odisha), exact to about 1e-15 m.
- Raising the water level in quarter steps from lower to upper grows the flooded
  area smoothly, with no jumps. On the Mahanadi delta tile it goes from 355 to
  905 km²; on the Balasore tile from 230 to 330 km².
- About 1,830 km² of land within 15 km of the sea on the delta tile lies in a
  single one-metre band, roughly 0.7–1.7 m above mean sea level. That is the band
  the two water levels fall in, so an extra metre covers a lot of plain. The
  SFINCS ladder at Paradip showed the same sensitivity, even more strongly:
  1.53 → 2.5 m multiplied the area about 6 times.

### Water level: Paradip 100-year level

| Source | Method | Published | Above mean sea level |
|---|---|---:|---:|
| COAST-RP (our lower estimate) | Global tide + surge model | 1.53 m above MSL | **1.53 m** |
| INCOIS TR-04 2025 (our upper estimate) | Global model components + rough wave term | 2.62 m (2020) | **2.59 m** |
| Unnikrishnan et al. 2004 | Paradip tide gauge 1974–1988 plus historical extremes | 4.88 m above gauge zero | about 3.1 m* |
| Khairnar et al. 2026 (INCOIS, *Scientific Reports*) | Survey of India hourly tide gauge 1966–2021, including the 1999 super cyclone | 5.34 ± 0.27 m | about 3.56 ± 0.27 m* |

\*Converted using mean sea level 1.78 m above chart datum at Paradip, from
PSMSL's documented datum chain (`paradip_datum.md`). This assumes the published
gauge values are relative to chart datum; Khairnar et al. do not state their datum.

- The two sources agree on the tide (yearly high water about 1.2–1.3 m) but not
  on the storm on top of it: 0.27 m (COAST-RP) against 1.37 m (INCOIS, surge
  plus waves).
- **Both tide-gauge estimates are above even our upper estimate,** by roughly
  0.5–1 m. On this cyclone coast the lower estimate is too low, and the upper
  estimate may itself be low at Paradip.
- **Caveat:** gauge records are a few decades long, and one extreme event (the
  1999 super cyclone) pulls their 100-year values up.

### Flooded area: WRI Aqueduct Floods (independent global product)

Aqueduct v2 coastal maps use different water levels and terrain on a 1 km grid.
Odisha, depth ≥ 0.10 m, km² (`aqueduct_district_areas.csv`, produced by
`python -m tools.coastal.reference_check`):

| | Ours, lower | Aqueduct | Ours, upper |
|---|---:|---:|---:|
| Today, 100-year | 825 | **1,316** | 1,866 |
| 2050, high emissions, 100-year | 1,005 | **1,902** | 2,095 |
| Frequent flooding (ours: 1-year, Aqueduct: 1.5-year) | 241 | 137 | — |

| District | Ours today, lower | Aqueduct today | Ours today, upper |
|---|---:|---:|---:|
| Baleshwar | 286 | 140 | 505 |
| Bhadrak | 312 | 401 | 486 |
| Kendrapara | 144 | 626 | 417 |
| Jagatsinghapur | 51 | 144 | 228 |
| Puri | 29 | 2 | 190 |
| Ganjam | 2 | 1 | 39 |

- **Odisha's total from an independent product falls inside our range:** mid-range
  today and close to the upper estimate by 2050.
- **The split by district differs.** Aqueduct floods much more of Kendrapara and
  almost none of Puri or Ganjam. At 1 km resolution it cannot resolve the narrow
  beach-ridge coast of Puri and Ganjam, and it uses different water levels.
  Neither product has been checked against observed flood extents.
- A Cartosat-terrain study of Odisha (Khristodas et al. 2022) reports 993 km² for
  0.5 m and 1,720 km² for 1 m of sea-level rise. It measures a permanent rise
  with no storm, so it is not directly comparable, but it is the same order of
  magnitude. Those figures are as reported in search results; the full text was
  not read.

### What this means

- Our Odisha areas are consistent with an independent product, and the large gap
  between our two estimates reflects a genuine disagreement in published water
  levels, not a calculation error.
- **On this cyclone coast the evidence favours the upper estimate** as the
  realistic planning figure. The lower estimate should be presented as a minimum
  that leaves out waves and is weak on severe cyclones.

### References

- Khairnar G., Mahendra R.S., Mohanty P.C., Joseph S., Nair T.M.B. (2026).
  Assessment of coastal exposure of climate-driven oceanic hazards along the
  East Coast of India using geospatial techniques. *Scientific Reports* 16, 23427.
  [doi:10.1038/s41598-026-52919-4](https://doi.org/10.1038/s41598-026-52919-4)
  (full text via [Europe PMC](https://www.ebi.ac.uk/europepmc/webservices/rest/PMC13408968/fullTextXML)).
- INCOIS (2025). Technical report ESSO-INCOIS-OMDA-TR-04(2025), Table 1 and
  Appendix A. [PDF](https://incois.gov.in/documents/Reports/TechnicalReports/TR_ESSO-INCOIS-OMDA-TR-04%282025%29_20250725114934.pdf)
- Unnikrishnan A.S., Sundar D., Blackman D. (2004). Analysis of extreme sea
  level along the east coast of India. *J. Geophys. Res. Oceans.*
  [doi:10.1029/2003JC002217](https://doi.org/10.1029/2003JC002217)
- Sindhu B., Unnikrishnan A.S. (2012). Return period estimates of extreme sea
  level along the east coast of India from numerical simulations. *Natural
  Hazards* 61, 1007–1028. (Cited by INCOIS 2025 as giving a much higher Paradip
  level than INCOIS; values not retrieved.)
- Dullaart J.C.M. et al. (2021). COAST-RP. [doi:10.1038/s43247-021-00204-9](https://doi.org/10.1038/s43247-021-00204-9)
- PSMSL station 1161, Paradip: [station page](https://psmsl.org/data/obtaining/stations/1161.php),
  [RLR datum diagram](https://psmsl.org/data/obtaining/rlr.diagrams/1161.php).
- WRI Aqueduct Floods Hazard Maps v2: [dataset page](https://datasets.wri.org/datasets/aqueduct-floods-hazard-maps),
  [file index](https://aqueduct.wridata.org/AqueductFloods20/index.html).
- Khristodas et al. (2022). Assessment of climate-induced sea-level rise
  scenarios and its inundation in coastal Odisha, India. *Applied Ecology and
  Environmental Research*. [ResearchGate](https://www.researchgate.net/publication/362325981_ASSESSMENT_OF_CLIMATE-INDUCED_SEA-LEVEL_RISE_SCENARIOS_AND_ITS_INUNDATION_IN_COASTAL_ODISHA_INDIA)

## Outputs

In `scratch/coastal/national_odisha_20261106_v2/` (git-ignored). Compact copies
of the tables are in the evidence folder.

- `depth/{scenario}__{bound}/{tile}.tif`: maximum depth on land in metres. 0 is
  dry land; NoData is open water or unknown. 30 m grid (1 arc-second), EGM2008
  reference, with method and quality tags.
- `blocks.csv`: for every block within the region, filtered to Odisha (260 blocks).
  Columns per scenario and bound: `flooded_km2__`, `flooded_share__` (of total
  block area), `flooded_beyond_yearly_km2__`, `mean_depth_m__` and `coexposed__`,
  plus `riverine_rp100_extent_share` and `modelled_land_km2`.
- `districts.csv`: the same areas summed by district.
- `levels.csv`: every input to the water level at each point.
- `run.json`: settings, per-tile counts, per-run timings and output hashes.

## Limits

- **Single-site calibration** (Paradip), against SFINCS, not observations.
- **Lagoons and long estuaries lose water level with distance** like land does.
  Chilika barely floods its shores. That may be realistic, because its narrow
  mouth damps surges, but it is untested.
- **Waves, rainfall and river flow are not combined** with the coastal level;
  rivers appear only through the co-exposure flag.
- **Tidal flats** are separated by the yearly-high-water reference, not removed
  from the terrain.

## Reproduce

Run from the repository root with the main `irt` environment:

```bash
python -m tools.coastal.national_sources --spec examples/coastal/national_odisha.yml --dry-run
python -m tools.coastal.national_sources --spec examples/coastal/national_odisha.yml
python -m tools.coastal.national_run --spec examples/coastal/national_odisha.yml --dry-run
python -m tools.coastal.national_run --spec examples/coastal/national_odisha.yml
python -m pytest -q tests/test_coastal_bathtub.py tests/test_coastal_national_run.py
```

`national_sources` reuses anything already downloaded and never overwrites it.
`national_run` writes to the spec's `work_dir`.

## Toward a national run

At about 90 seconds per tile, the roughly 90 coastal tiles would take about
2–3 hours and need about 1.2 GB of downloads. Before that run:

1. Add per-state specs, or one national spec, listing the tiles from
   `evidence/national_phase0_20261106/deltadtm_india_tiles.csv`.
2. Lakshadweep has no nearby COAST-RP point; its lower estimate needs the flagged
   fallback described in the method document.
3. Decide how the dashboard presents the two estimates and the yearly-high-water
   reference.
