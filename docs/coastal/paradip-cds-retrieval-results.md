# Paradip real hydrograph retrieval — CHG-0798

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

Completed source retrieval on 2026-11-03 after commit `a5e4ba0` (CHG-0797).
The user configured WSL CDS access and accepted the dataset licence. API
authentication and accepted CC-BY terms were independently verified without
printing credentials. **Actual regional time series are now available without
4TU.** No real Paradip SFINCS simulation or flood map was produced.

**Subsequent execution:** [CHG-0799](paradip-experiment.md) uses these sources
with an independently retrieved author COAST-RP table to construct and run ten
explicitly qualified sensitivity cases. This retrieval report records the earlier
acquisition stage; it does not describe the latest execution state.

## Retrieved and verified inputs

| Archive | Content | Downloaded bytes | Integrity verification |
|---|---|---:|---|
| Hourly total water level | October 1999, ERA5 reanalysis v3 | 39,994,268 | Published MD5 and local SHA256 |
| Ten-minute total water level | October 1999, ERA5 reanalysis v3 | 228,780,685 | Provider multipart ETag, ZIP CRC and local SHA256 |
| Annual mean sea level | 1986–2014 inclusive, historical v1 | 9,343,097 | Published MD5 and local SHA256 |

All three stayed within their per-asset caps: 256 MiB for each event archive,
64 MiB for the annual fields. Combined archive transfer was 278,118,050 bytes.
The downloads were source files, not screenshots, catalogue placeholders or
synthetic substitutes. The [CDS dataset](https://cds.climate.copernicus.eu/datasets/sis-water-level-change-timeseries-cmip6)
and [product guide](https://confluence.ecmwf.int/x/LiI7E) define their content.

Native archives/NetCDFs and private job records remain in ignored
`scratch/coastal/cds_retrieval_20261103/`. Compact public metadata, hashes,
regional CSV samples, diagnostic figure and checks are in
[the evidence directory](evidence/cds_retrieval_20261103/). No token, signed URL
or private job identifier was copied into versioned evidence.

### Checksum handling: resolved, not bypassed

The ten-minute archive initially failed a whole-file MD5 comparison despite
matching its advertised byte count. It was quarantined pending investigation.
The provider's HTTP ETag was `de2f85086f1df5fd59f19bcfa34756b6-5`;
the CDS checksum field omitted its `-5` suffix. Computing MD5 over the five
binary part digests, using 50 MiB parts and the final partial part, reproduced
that exact ETag. The archive also passed its ZIP CRC checks. This established
the checksum convention; a wrong whole-file MD5 was not accepted as a match.
Both whole-file SHA256 and the verified multipart recipe are retained.

## Regional time-series checks

The native files have 43,119 stations. Eight nearby coordinates were inspected;
station identities and coordinates were checked independently of array indices.
For example, station **18320** is array index **18318** in these time-series
files but index **18118** in the previously downloaded statistics file. Index
reuse would silently select the wrong location.

The nearest point is 86.704°E, 20.288°N, approximately 5.98 km from the study
centre. It is a candidate for boundary review, not an approved offshore boundary.

- Hourly series: 744 timestamps, one-hour spacing, 743 finite values.
- Ten-minute series: 4,464 timestamps, 600-second spacing, 4,463 finite values.
- One source value is masked at 26 October 09:00 UTC. It remains missing in
  the full-month CSV; no interpolation or dry-zero replacement was performed.
- The **27–31 October** candidate window contains **720/720 valid ten-minute
  samples** at this point. This avoids the missing value, but the window's
  adequacy for model spin-up and drainage still needs hydraulic testing.
- Its ten-minute peak is **1.220 m above source MSL**, at
  **1999-10-28 17:20 UTC**. The hourly-mean peak is 1.209 m. Hourly means
  therefore reduce the peak by 11 mm at this point.

NetCDF automatic unpacking applied the declared 0.001 scale once. Negative
water levels are valid relative heights; they are not negative inundation depths.
Source units are metres and coordinate declarations are EPSG:4326. UTC and
reference interpretation use the native time axis and provider documentation.

![Retrieved regional source hydrographs](evidence/cds_retrieval_20261103/paradip-source-hydrographs.png)

Nearby station 16970 has a complete full month; station 16969 has one missing
sample inside the candidate window. These differences are retained rather than
filled implicitly. The three window CSVs are diagnostic **source-MSL water
levels**, not terrain-referenced or RP100 model-ready boundary files.

## Reference-period progress

All 29 annual fields were read at the same eight coordinates. Units, years,
station identities and coordinates align with the event file. The source
describes the Le Bars 2018 sea-level model, observation-constrained for this
historical period, referenced to 1986–2005. These are model fields, not local
gauge observations. The separate v1/v3 selection is preserved in provenance.

At station 18320, equal-weight averages of the annual fields give:

| Quantity | Metres relative to source reference |
|---|---:|
| Mean 1986–2005 | approximately 0 |
| Mean 1993–2012 | +0.0104 |
| Mean 1995–2014 | +0.0143 |
| Annual 1999 value | +0.0020 |
| 1995–2014 minus 1993–2012 | **+0.0039** |

This supplies a complete **model-based candidate epoch bridge** without using
the incomplete PSMSL period means. Removing the 1999 annual term before adding
a reconciled future mean would remove an existing contribution rather than
double-count it. It does not establish an EGM2008 height by itself.

The same candidate difference is 3.9 mm at seven inspected points and 4.4 mm
at station 16972. Its 1986–2005 source mean is −0.1 mm rather than exactly zero;
that residual was recorded and not forced away. An initial exact-zero check
exposed it; the final checks verify reproduction of native means rather than
requiring a mathematical property the rounded source does not satisfy.

The earlier DTU21-minus-EGM2008 centre diagnostic remains +0.6782 m. **It is
still not an adopted water-level correction.** The inspected DTU21 subset does
not declare a permanent-tide convention; the [DTU21 methods paper](https://essd.copernicus.org/articles/15/4065/2023/)
describes tide corrections and the averaging period but does not, in the
inspected passages, resolve that specific convention. Aligning the mean surface,
geoid, model sea level and relative/geocentric/land-motion treatment remains
necessary before adopting an absolute boundary height. No unresolved offset
was silently set to zero.

## What this qualifies, and what remains

**Qualified:** actual publicly reusable time-resolved source retrieval,
regional extraction, complete nearest-point candidate event window, source
integrity, units, coordinate/time handling and complete model annual fields
for investigating baseline reconciliation.

**Not established:** that this hindcast reproduces the 1999 cyclone, that its
event is RP100, that the 1.220 m level is a validated cyclone design level, or
that it is equivalent to Climate Central's COAST-RP forcing. The retrieved
peak preceding the documented 29 October landfall is an additional reason to
review event fidelity rather than infer it from the month label. The
[GTSM usage notes](https://essd.copernicus.org/articles/18/5759/2026/) caution
about rare-cyclone sampling, underestimated ERA5 storm intensity and local
coastal limitations. No arbitrary scaling to reproduce a historical surge
report was applied.

The remaining tasks are explicit: resolve the final vertical-reference
conventions; qualify an RP100 peak and tide/surge shape, phase and duration;
review coastal connectivity and channel-bed sensitivity; then construct the
labelled model inputs and execute the real pilot. Existing marine water must
remain separate from land inundation. The current pipeline configuration and
its scientific audit were not marked ready by this source retrieval.

**32 source artifact checks passed.** Their results are retained in
[artifact_checks.json](evidence/cds_retrieval_20261103/artifact_checks.json).
They test downloaded data and processing consistency; they are not a solver
test or observational validation. No application code, dependencies in the
geospatial environment, production outputs, HANDOFF or BACKLOG changed.
