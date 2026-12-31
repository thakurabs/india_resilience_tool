# What is the land that only the GEDTM30 mask calls water? (CHG-1258)

Check of 25 December 2026 on run v8, lower estimate, today. Nothing in the map was changed.

The run reports 2,686 km2 that lies below the water level and is connected to the sea, but is left out of the flooded-land
figures because the GEDTM30 mask calls it water (DeltaDTM calls it land). **Most of it really is water at least part of the
time: tidal flats, salt pans, lagoon edges and fish ponds. About 374 km2 (14%) looks like land, mostly farmland.**
Counting that as flooded would raise the India figure (30,425 km2) by about 1.2%.

The same cells were selected with the run's own rules (total 2,686.5 km2, as in the run), then crossed with two independent
sources: ESA WorldCover 2021 (land classes) and JRC Global Surface Water (how often Landsat saw water, 1984-2021).

| WorldCover class | km2 | Share |
|---|---:|---:|
| Water | 1,602 | 60% |
| Wetland | 347 | 13% |
| Bare (mudflat, salt flat) | 280 | 10% |
| Mangrove | 83 | 3% |
| Crop | 231 | 9% |
| Trees, shrub, grass, built | 143 | 5% |

| Landsat saw water | km2 | Share |
|---|---:|---:|
| Never | 60 | 2% |
| 1-4% of the time | 24 | 1% |
| 5-24% | 481 | 18% |
| 25-74% | 1,959 | 73% |
| 75% or more | 162 | 6% |

- **It is mostly sometimes-wet ground,** which explains why one source calls it land and the other water.
- **Most of it (2,292 km2, 85%) is already below the yearly high water.**
- **Of the 374 km2 that looks like land, only 33 km2 was seen wet less than 5% of the time.** The rest floods now and then.

## By place (`look.png`, Sentinel-2, dry season and after the monsoon 2021; yellow = these cells)

| Place | What the pictures show |
|---|---|
| Western Kachchh, around Kori Creek (largest: 557 km2 in tile N23E068) | Tidal mudflats cut by creeks |
| Kachchh, north of Banni | Salt pans |
| Porbandar | Shallow lagoon or reservoir |
| Nagapattinam | Vedaranyam swamp and salt pans |
| Puri | Edges of Chilika lagoon and ponds |
| South 24 Parganas | Many small ponds; some riverside patches look like brick kilns |
| Krishna | Fish ponds |
| **Alappuzha (Kuttanad)** | **Rice fields below sea level, flooded for part of the year** |

**Kerala is the exception.** 65 of its 167 km2 is crop or other land, and another 55 km2 is classed as wetland, some of it
probably rice fields too. Kerala's lower estimate (1,204 km2) may be 5-10% too low for this reason.

## Suggestion

Leave the method as it is and keep the separate column. Adding all 2,686 km2 to the flooded land would mostly add tidal flats,
salt pans and ponds. Taking the mask away would also close tidal creeks that DeltaDTM misses. State the Kerala caveat
wherever its figures are shown.

## Limits

- One 10 km view per place, chosen where these cells are densest; the rest was judged from the two datasets.
- WorldCover is one year (2021); a fish pond counts as water even though people work it.
- Lower estimate today only. The upper estimate (2,929 km2) and later years were not broken down.

## Reproduce

From the repository root, Windows `irt` environment: `classify_mask_water.py` (about 10 min, 8 processes; saves each tile's
cells in `scratch/coastal/mask_water_20261225/tiles/`), then `look.py` (15 s, uses those). Both read public data over the internet.
