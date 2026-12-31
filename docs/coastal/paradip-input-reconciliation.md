# Paradip input retrieval and reconciliation — CHG-0795

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

Working snapshot: **add_flood_depth@6dc79e5**, 2026-11-03.
The preceding qualification was committed as 6dc79e5 (CHG-0794).
This continuation retrieved a usable terrain alternative and screened channel
support. **Hydrograph retrieval remains externally blocked; reference reconciliation
and numerical channel-bed treatment are not finalized.** No simulation occurred.

**Subsequent assessment:** [CHG-0796](paradip-hydrograph-alternatives.md) tests
alternative providers and clarifies that the incomplete gauge record blocks
unqualified raw-mean corrections, not the pilot as a whole. The 4TU-specific
access failure below is not a universal forcing dependency.

## Retrieved terrain alternative

DeltaDTM is still inaccessible at 4TU. Rather than fit an inferior source to the
existing code, an independently published, openly licensed terrain product was
qualified: **GEDTM30 v1.2**, CC BY 4.0.

- [Provider's current repository](https://codeberg.org/openlandmap/GEDTM30).
- [Versioned dataset and direct COG links](https://zenodo.org/records/18887460).
- [Peer-reviewed methods](https://peerj.com/articles/19673/).

Only the Paradip windows were read from the provider's global COGs:

| Property | Terrain | Provider source mask |
|---|---|---|
| Shape | 817 × 865 | 817 × 865, same grid |
| Horizontal reference | EPSG:4326 | EPSG:4326 |
| Vertical declaration | EGM2008 / EPSG:3855 tag | Not an elevation layer |
| Served datatype | Float32 | Categorical |
| Source scale/offset | 1 / 0 | No height conversion |
| Valid terrain range | −2 to 27.8 | Classes 0, 1, 2 |
| Range bytes received | 3,534,452 | 175,148 |

The served COG differs from the integer/scaling representation in older tables.
No additional division by 10 was applied. Band units are untagged; the explicit
height interpretation comes from the provider's EGM2008 terrain declaration and
dataset documentation, not a guessed conversion. Source metadata/hashes remain
in the evidence. Prediction accuracy at Paradip has not been established.

All **347,589 provider-classified land pixels** have finite terrain. All 243,257
missing terrain pixels occur inside its open-water mask. Another **115,859
open-water pixels have finite heights**: those must not automatically be treated
as underwater bed elevations. Most land pixels use the provider's global model,
rather than its global-to-local variant (mask counts: 0 = 8,928; 1 = 338,661;
2/open water = 359,116).

This is an explicit alternative source choice, not a claim of identical accuracy
or methodology to DeltaDTM. Native raw data and receipts remain in
`scratch/coastal/paradip_sources_20261103/`. The old study inputs/configuration
and frozen CHG-0794 evidence were not overwritten.

## Hydrograph access: exact files identified, contents still unavailable

A web-indexed official version-2 landing page exposed the actual file manifest.
Its metadata snapshot is not a successful live download. The registered DOI is
[10.4121/21270948.v2](https://doi.org/10.4121/21270948.v2), CC BY 4.0.

| File | Published bytes | Published MD5 |
|---|---:|---|
| README.txt | 2,932 | 112cf5616e32d59f44ce0e022bcf61a4 |
| COAST-HG_RP100.nc | 167,999,932 | 2211769af292636300b8393c25809bed |

- [NetCDF download](https://data.4tu.nl/file/738a74dd-9856-4f21-b02a-14ecbdb26198/29ed8d48-ae66-4976-be55-12b97c9fb4da).
- [README download](https://data.4tu.nl/file/738a74dd-9856-4f21-b02a-14ecbdb26198/d3d043a1-e7d0-47cd-b944-e0e29b428631).
- [Official version-2 landing page](https://data.4tu.nl/datasets/738a74dd-9856-4f21-b02a-14ecbdb26198/2).

Direct Linux HTTP/HTTPS, documented APIs, the alternative official host and
Windows-host Invoke-WebRequest all timed out. Public DNS agrees with local
resolution. The user independently confirmed a browser timeout. A journal-linked
Figshare distribution returned 403 in a normal browser; exact public-catalogue
searches found no downloadable match. A public-archive lookup for the exact file
returned no captures. No login, access-control bypass, author contact or fabricated
substitute hydrograph was used.

The [download manifest](evidence/input_reconciliation_20261103/hydrograph_download_manifest.json)
allows a future copy to be checked against published byte counts and MD5 before
NetCDF inspection. No actual Paradip station, shape, duration, peak or reference
has been accepted. Once access returns, retain the original file and verify both
size and digest; then inspect its regional coordinates, units, time axis, tide
variants, reference baseline and missing data. A matching filename alone is
insufficient.

## Reference reconciliation

**Adopted design direction:** the model should use an explicitly documented
EGM2008 reference matching available terrain. Transform relative coastal levels
through a geoid/mean-surface bridge; do not hard-code a zero MSL offset or a 2020
event baseline. MHHW is needed for interpreting the Climate Central comparison,
not as an additional height to add to an already total storm-tide hydrograph.

The earlier DTU21-minus-EGM2008 diagnostic remains approximately **+0.6782 m**
at the study centre. It is not yet an adopted forcing correction. DTU21's mean
period is 1993–2012; AR6's is 1995–2014. Published CoDEC documentation discusses
1986–2005, but that does not replace inspecting the actual COAST-HG files.
[CoDEC methods](https://www.frontiersin.org/journals/marine-science/articles/10.3389/fmars.2020.00263/full)

The intended relationship is:

`H_model(t,y) = eta_event(t relative to B) + H_MSL(B above EGM2008) + delta_RSL(y relative to B)`

Every term must use its documented baseline. Tide, datum and SLR contributions
must be applied once. The matching-label validator cannot establish this equation.

### An attempted observed baseline bridge was not accepted

The public [Paradip PSMSL monthly RLR record](https://psmsl.org/data/obtaining/rlr.monthly.data/1161.rlrdata)
was downloaded and parsed using [PSMSL's format documentation](https://psmsl.org/data/obtaining/psmsl.hel).
Missing −99999 values and nonzero flags were excluded; missing-day code 99 means
unknown, not 99 missing days.

| Period | Valid months / expected | Coverage |
|---|---:|---:|
| 1986–2005 | 168 / 240 | 70.0% |
| 1993–2012 | 170 / 240 | 70.8% |
| 1995–2014 | 168 / 240 | 70.0% |

Each period has entire missing years: 1997, 2000, 2001 and 2004. Available-month
means are not full-period means; they were not used as corrections. RLR values
also are not geoid heights.

A second route was identified: NOAA AOML's anonymous public mirror of the DUACS
historical gridded SLA datasets. Its catalogue/metadata were retrieved, but the
first single-point annual query timed out; no epoch correction was inferred.
That route can be pursued with smaller queries or another legitimate distribution.
[NOAA mirror](https://erddap.aoml.noaa.gov/hdb/erddap/griddap/SEA_SURFACE_HEIGHT_2020_v3.html)

This leaves an explicit reference gap, not an invented adjustment. Neither local
surveys nor proprietary terrain have been made universal prerequisites.

## Channel treatment: source support screened, depths not invented

A four-neighbour diagnostic water union was constructed from GEDTM mask 2 and
WorldCover permanent-water fraction >0.5 at the native terrain grid. Ocean-side
seeds are perimeter water cells with nominal negative GEBCO elevation and nonland
TID. This is source screening, **not an approved marine/reporting mask or model
boundary**, and does not establish tidal reach.

| Diagnostic class | Native pixels |
|---|---:|
| Land terrain support | 335,900 |
| Coast-connected water with nominal negative GEBCO support | 298,938 |
| Coast-connected water without supported bed depth | **47,826** |
| Disconnected water needing a separate policy | 24,041 |
| Unexplained missing land terrain | **0** |

The source masks have different definitions, so the diagnostic land count differs
from the provider-only count. These geographic-grid pixel counts are not area or
inundation statistics.

![Terrain and channel source support](evidence/input_reconciliation_20261103/terrain-channel-review.png)

The supported processing rules are now concrete:

1. Keep negative land terrain where valid; do not classify marine water by height.
2. Keep source water heights distinct from bed levels, including finite values.
3. Use supported offshore bathymetry with a documented reference transformation;
   do not interpolate land-coded GEBCO across channel gaps as if it were measured bed.
4. Retain an explicit unsupported-channel class until an attributable bed source
   or a documented estimation method with sensitivity tests supplies it.
5. Separate disconnected inland water from existing marine water in reporting.

**No numeric default channel depth was adopted.** The missing bed information
requires its own source or tested approximation; obtaining the hydrograph alone
will not resolve it. A 2 m/5 m/10 m guess cannot be called observed or calibrated
bathymetry. Choosing an estimation method and testing depth sensitivity remains
part of the pilot work.

## Validation and state

**15 new artifact checks passed**, covering grid alignment, datatype/scale,
declared datum, mask classes, land coverage, connectivity, explicit missing-bed
classification, complete pixel partition, gauge month indices/uniqueness and
non-adoption of incomplete period means. Results and source hashes are in
[the evidence directory](evidence/input_reconciliation_20261103/).

No model code, dependencies, solver run, administrative flood statistics, published
outputs, HANDOFF or BACKLOG changed. Working scripts/raw data remain in scratch.
The report/evidence were committed as `579b694` following commit `6dc79e5`.

At this assessment's close, the preferred retrieval was the COAST-HG NetCDF and README;
that preference is superseded by the alternative routes tested in CHG-0796.
Reference adoption and channel-bed parameterization remain scientifically
unfinished. These states are machine-readable in
[status.json](evidence/input_reconciliation_20261103/status.json).

