# Paradip bounded source qualification — CHG-0794

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

Executed **2026-11-03**, following the data-led assessment CHG-0793.
**Partially qualified:** real regional source files and adapter compatibility were
checked. No model preparation, simulation or scientific validation occurred.
The existing study configuration and unresolved scientific audit were not changed.

## Scope and evidence

Rectangle: **86.5299–86.7699 E, 20.1567–20.3832 N**, enclosing the provisional
25 km envelope. This is not an approved physical model boundary. Data remain on
native grids; no terrain merge, Manning raster or marine mask was created.

Raw responses, extracts, receipts and ten acquisition/inspection scripts remain in
`scratch/coastal/source_qualification_20261103/`. Compact version-controlled
findings are in [the evidence directory](evidence/source_qualification_20261103/).
Computed SHA-256 hashes identify the fetched artifacts; they are not independent
provider checksum attestations. ZIP extraction also verified the member CRC.

![Source comparison; not a flood map](evidence/source_qualification_20261103/source-review.png)

## Results

| Source | Actual qualification | Remaining work |
|---|---|---|
| DeltaDTM | Registered concept DOI resolves to repository **version 4**, CC BY 4.0. The 4TU file API timed out. No version-4 tile metadata or terrain pixels inspected. | Restore access or qualify an attributable distribution. Check this release's coverage, masks and reference; do not assume version-1 characteristics apply. |
| COAST-HG | Registered **v2** confirms NetCDF, CC BY 4.0, RP100 and average-/spring-tide variants. 4TU file API timed out. No Paradip hydrograph inspected. | Obtain actual station coordinates, peak, duration, sampling, variables, datum and baseline. |
| WorldCover | **2021 v200**, N18E084, EPSG:4326, nominal 10 m. **2719 × 2881**, 7,833,439 valid pixels, no NoData; nine declared classes including water, built-up, crops and mangroves. | Versioned class-to-Manning mapping, water-body policy and structure/date review. |
| GEBCO | Official catalogue now identifies **2026**, rather than previously discussed 2025. Paired **58 × 62** elevation/TID windows, 15 arc-seconds. Elevation **−31 to +10 m**, no missing pixels, metre heights above MSL; global vertical-bounds metadata EPSG:5831. | Reference reconciliation, shoreline/channel treatment. Source types do not establish local depth accuracy. |
| DTU21 | Repository **v2**, CC BY 4.0. WGS84 ellipsoid NetCDF inspected. **20 × 21** window, **−62.8247 to −62.1437 m**, no missing values. Source scale factor 0.0001 decoded once to floating-point metres. | Reconcile permanent-tide conventions and 1993–2012 mean period with forcing. |
| EGM2008 | Public-domain PROJ/NGA 2.5 arc-minute grid. Native **8 × 8** crop with interpolation margin, metre units, all finite. | Reference reconciliation. This grid is not local MSL or MHHW. |
| AR6 RSL | Exact medium-confidence SSP585 total-values file inspected. Paradip **1161**, 20.27000046 N / 86.69999695 E, ~5.2 km from centre. Existing adapter extracted **107 quantiles × 14 years**. | Establish the event baseline before applying an increment. SSP245/other confidence products not retrieved. |

4TU's public landing page and documented file API timed out in this environment;
registered metadata remained accessible. This is an access result, not proof of
missing coverage or scientific unsuitability. Legacy Figshare numeric-ID routes
returned 404. NASA's tool HTML route also returned 404 to direct requests here;
its official Zenodo archive/location catalogue worked and were used.

## Bounded retrieval

WorldCover and EGM2008 used strict HTTP 206 ranges, capped at **32 MiB per
source**. Final extraction receipts: **491,851** and **295,364 bytes**. Windows
were rounded outward; the geoid includes an interpolation margin. Neither full
source raster was downloaded.

DTU21's WGS84 NetCDF is 295,009,330 bytes. A capped local range relay and NetCDF-C
byte-range reader obtained the window with **4,772,316 bytes**. GEBCO used
server-side OPeNDAP slices; coordinate vectors, not global elevation/TID arrays,
were read. OPeNDAP wire bytes were not metered.

The AR6 regional ZIP is **9,243,771,601 bytes**; its remote directory required
about 41 kB. Only the following member was extracted:

`ar6-regional-confidence/regional/confidence_output_files/medium_confidence/ssp585/total_ssp585_medium_confidence_values.nc`

This is **73,773,939 compressed / 74,968,632 uncompressed bytes**, including all
regional locations for that scenario/product. It is retained as a reusable
reference. Extraction used **73,815,023 range bytes**, capped at 80 MiB. The
complete ZIP was not downloaded. Receipts describe individual operations, not
session-wide traffic including retries and metadata.

## Scientific findings

### Water geometry requires explicit channel treatment

Averaging WorldCover class-80 water fractions onto native GEBCO cells gives
**1,577 cells with >50% permanent water; 214 have GEBCO TID 0 (land)**.
This is a cross-product diagnostic, not a truth score, marine mask, area statistic
or tidal-reach classification. It includes inland water and different dates and
definitions. The source plot shows channels absent from the coarse bathymetry.

Across all 3,596 cells, TID counts are land 2,068; ENC soundings 5; optical 1,283;
predicted altimetry 229; mixed bathymetric soundings/gravity 11. No single-beam or
multibeam TID codes occur. Optical classification alone does not establish accuracy.

The pipeline needs a mask-aware mosaic and explicit channel treatment with
provenance. In unsurveyed channels, test a documented depth-estimation method and
sensitivities. Do not assign zero elevations or interpolate through water without
recording/testing the method.

### A numerical datum route exists; model references remain unresolved

At **86.65 E / 20.27 N**, native-grid bilinear interpolation gives:

- DTU21 MSS above WGS84 ellipsoid: **−62.35655 m**.
- EGM2008 grid value: **−63.03475656 m**.
- Candidate MSS above EGM2008: **+0.67820656 m**.

An explicit inverse PROJ grid shift agrees with the subtraction within 1e-8 m.
This checks implementation/sign consistency, not independent geophysical accuracy.
**Do not add 0.678 m to forcing yet:** baseline, permanent-tide conventions and
spatial applicability remain unresolved. This is not an MHHW offset. No terrain,
bathymetry or forcing was transformed.

### Real regional SLR matches the adapter contract

`sea_level_change` has dimensions `quantiles, years, locations`, units mm and
shape **107 × 14 × 66,190**. Exact Paradip q50 values are:

| Year | Total RSL change, mm above AR6 1995–2014 baseline |
|---|---:|
| 2020 | 33 |
| 2030 | 74 |
| 2050 | 189 |
| 2070 | 340 |

The [median table](evidence/source_qualification_20261103/paradip_ar6_ssp585_q50.csv)
contains all 14 years. These are projection quantiles, not district spatial means.
**189 mm is not automatically the design-event increment.** If genuinely referenced
to 2020, the increment would be 156 mm; that event reference is not established.
The staged configuration's provisional 2020 must not decide the methodology.

## Checks and reproducibility

**26 artifact checks passed:** hashes; georeferencing/envelope coverage; native
alignment; finite/masked data; class validity; units; PROJ sign consistency; exact
AR6 regional ID/representative years; adapter agreement with an independent median
selection; and retention of unresolved scientific-datum status.

The existing adapter was executed on the real NetCDF with location 1161, SSP585
and declared AR6 baseline. Its provenance sidecar remains in scratch. Targeted
regression:

```bash
/tmp/irt-coastal-env/bin/python -m pytest -q tests/test_coastal_pipeline.py -k ar6 -o cache_dir=/tmp/irt-coastal-qualification-pytest
```

**2 passed, 106 deselected**, 14 warnings including existing affine deprecations
and a NumPy binary-size warning. Actual extraction, adapter and artifact checks
succeeded. No packages changed; no solver/full pipeline run occurred.

Repository-index refresh was attempted with `graphify update .` and then
`graphify update . --no-cluster`; both were interrupted after unusually slow
filesystem path resolution. No completed graph refresh is claimed. Source
qualification results, input checks and model configuration are unaffected.

Scratch scripts are experiment records, not production acquisition adapters.
Their absolute workspace paths and source pins are intentional. Review them
before network replay; use the separate pinned environment in [README.md](README.md).
To recheck local artifacts:

```bash
test -f scratch/coastal/source_qualification_20261103/ar6_paradip_inspection.json
/tmp/irt-coastal-env/bin/python scratch/coastal/source_qualification_20261103/paradip_checks.py
```

## Next steps

1. Retrieve COAST-HG/DeltaDTM manifests and samples through a functioning provider
   route or verified attributable mirror; check actual versions/references.
2. Reconcile forcing baseline/conventions against the retrieved reference surfaces
   and calculate spatial offsets.
3. Define/test channel treatment, roughness mapping, initialization and grid
   representation using these data.
4. Revise the pipeline under CHG-0793, then prepare a model and run sensitivities.
   Existing Paradip preflight remains blocked.

Local surveys are optional improvements/checks, not universal prerequisites.
HANDOFF/BACKLOG, model configuration and dashboard were untouched. No national
job, publication or commit was performed.

## Primary sources

- [COAST-HG v2 metadata](https://api.datacite.org/dois/10.4121/21270948.v2),
  [methods](https://nhess.copernicus.org/articles/23/1847/2023/).
- [DeltaDTM metadata](https://api.datacite.org/dois/10.4121/21997565).
- [GEBCO catalogue](https://www.gebco.net/data-products/gridded-bathymetry-data),
  [elevation directory](https://data.ceda.ac.uk/bodc/gebco/global/gebco_2026/ice_surface_elevation/netcdf),
  [TID directory](https://data.ceda.ac.uk/bodc/gebco/global/gebco_2026/type_identifier_grid/netcdf).
- [WorldCover data/terms](https://esa-worldcover.org/en/data-access).
- [DTU21 metadata/files](https://api.figshare.com/v2/articles/19383221),
  [methods/epoch](https://essd.copernicus.org/articles/15/4065/2023/).
- [PROJ/NGA grid documentation](https://cdn.proj.org/us_nga_README.txt).
- [AR6 official archive](https://zenodo.org/records/6382554).

