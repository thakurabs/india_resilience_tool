# Observed flooding in two cyclones against the national coastal map (CHG-1257)

Checks of 24-25 December 2026. Nothing in the map was changed. **Result: the map contains almost all the new water near
the coast, but it covers so much land there that this is only modest support. It is not a validation of the
100-year extent.**

**Observations.** Land dry before the storm and wet after it, on the map's 30 m grid.
- *Amphan (May 2020):* published flood maps, Zenodo record 4390084.
- *Yaas (May 2021):* our own maps from Sentinel-1 radar (VH, same-orbit pairs; wet = below a per-tile threshold and at
  least 3 dB darker than before). The table uses the 29 May image, three days after landfall. The 26 May image shows
  very little new water (about 14 km2 in the scored area).

**Scored against** run v6, land within 10 km of the sea, depth >= 0.10 m. v7 and v8 changed only levels around Gujarat;
on the two Balasore tiles v8 was compared cell by cell and is the same.

## Scores, 0-10 km from the sea (`wet_rates.csv`)

| Storm, estimate | Land covered by the map | New water inside the map | Land newly wet: inside | outside |
|---|---:|---:|---:|---:|
| Amphan, yearly high water | 64% | 85% | 14.2% | 4.4% |
| Amphan, lower | 76% | 90% | 12.7% | 4.5% |
| Amphan, upper | 87% | 94% | 11.6% | 5.1% |
| Yaas, yearly high water | 76% | 90% | 21.3% | 7.4% |
| Yaas, lower | 87% | 97% | 20.0% | 3.8% |
| Yaas, upper | 93% | 99% | 19.0% | 3.5% |

- **Read the last two columns, not the 90% and 97%.** A map covering 87% of the land at random would hold about 87%
  of the new water. Land inside the lower estimate was newly wet about 3 times (Amphan) and 5 times (Yaas) as often
  as land outside it.
- **The storms say little about the 100-year level itself:** the yearly-high-water extent alone holds 85-90%.
- **Most mapped land stayed dry** (about 87% and 80% of the lower estimate). That is expected: neither storm brought a
  100-year level to the whole coast, and embankments are not in the map. It cannot be counted for or against the map.

## Balasore, where most misses are (`balasore_misses.png`, `balasore_summary.csv`, `balasore_height.csv`)

| New water, km2 | Amphan | Yaas |
|---|---:|---:|
| Seen | 129.4 | 94.1 |
| Outside the lower estimate | 28.2 | 15.3 |
| - of which reached by the upper estimate | 6.6 | 6.4 |
| - of which 3 m or more above the lower level | 12.4 | 5.7 |
| - of which below the level but not flooded in the map | 1.0 | 1.7 |

- **Where:** mostly a strip of higher ground southwest of Balasore town (about 21.3-21.5N, 86.75-86.97E), most of it
  more than 5 km from the sea.
- **Amphan:** above the flood level, height makes no difference: 10-13% of the land was newly wet at every height up
  to 8 m above it. Seawater would thin out with height. Rain, wet fields or radar error fit better.
- **Yaas:** the wet share falls from 9% just above the level to 2% at 2-3 m, then rises again to 4-7% at 3-8 m. The first
  part could be seawater or terrain error near the edge; the second cannot be a surge of this size.
- **Blocked paths are not the problem:** only 1-2 km2 lies below the level without being flooded in the map.

The cause of the high-ground water was not checked against rainfall or river records.

## Limits

- Both storms also brought heavy rain, and the images cannot tell seawater from rain or river water.
- Images are taken hours to days after the peak: surge that drained is missed.
- Radar misses water under trees and in towns, and can take smooth wet fields for water.
- Two storms on one stretch of coast (Odisha and West Bengal). Nothing here tests Gujarat or the south.

## Reproduce

From the repository root, in the Windows `irt` environment; inputs in `scratch/coastal/{amphan,yaas}_20261224/`.
`make_observed_flood.py` (event, tile) -> `score_amphan.py` / `score_yaas.py` -> `summarise.py`, `wet_rates.py`;
`balasore_misses.py` (about 90 s) -> `map_balasore.py`. The last two write to `scratch/coastal/cyclone_checks_20261224/`.
