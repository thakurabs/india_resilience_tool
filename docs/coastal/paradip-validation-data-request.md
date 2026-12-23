# Paradip validation observation request — draft, not sent (CHG-0801)

> **Status (6 November 2026, CHG-0814): still relevant.** Independent observations would also let the national static method in [national-bathtub-method.md](national-bathtub-method.md) be scored. The draft remains unsent.

## INCOIS: historical gauge observations and benchmark metadata

Use the current official [Data Requests Enquiry contact](https://incois.gov.in/site/contactus.jsp)
to confirm the submission route. The older `drform.jsp` and `dicontact.jsp`
links currently return a missing-page message despite HTTP 200.
The contact page identifies the Ocean Data Management data-request contact;
verify the current details there before sending. No email or form has been sent.

**Subject:** Request for open-access Paradip observations and datum metadata for IRT coastal inundation validation

We are developing an India Resilience Tool coastal inundation pilot around
Paradip, Odisha, using HydroMT-SFINCS and SFINCS. We seek independent historical
observations to validate water levels and inundation. Our present runs are
explicitly exploratory; no scientific validation or publication readiness is claimed.

Please advise whether the following existing records can be supplied without
charge and with terms permitting use in a publicly accessible resilience tool,
publication of derived validation results, and reproducible research:

1. Observed total water level at Paradip/Paradeep for **1 September–20 October
   2013**, covering baseline tides and Cyclone Phailin. Please supply native
   one-minute or ten-minute observations if available, or hourly values otherwise,
   in CSV/NetCDF with UTC times, units, QC flags, missing-value codes, sensor IDs,
   sampling/averaging definitions and documented gaps. Please identify whether
   archived values are raw, QC-adjusted, predicted tide, or residual components.
2. If that event record is unavailable or unsuitable, availability information
   for **1 April–10 May 2019** around Fani, or another coastal event with reliable
   Paradip observations. We will select the event only after checking coverage
   and independent flood evidence. A statement of unavailability is useful.
3. Gauge-zero and benchmark histories: datum name, establishment/realization
   epoch, benchmark IDs, gauge zero relative to benchmark/chart datum/local MSL,
   sensor-zero changes, relocations and levelling uncertainty. If available,
   include GNSS ellipsoidal benchmark heights, reference frame/epoch and ties to
   the geoid/vertical datum. A local benchmark height alone does not necessarily
   supply an EGM2008 transformation.
4. Station identity history: current INCOIS `para` is listed at 20.2667°N,
   86.7°E; a published Phailin validation describes a gauge at 20.24°N, 86.64°E.
   Please establish whether these refer to the same installation, rounded
   coordinates, distinct sensors or a relocated station, and provide any tie.
5. Existing additional gauges inside the nearby estuary/channel network that
   could provide an independent validation location. A record imposed as the
   local model boundary will not also be scored as independent model validation.
6. Data licence, redistribution/derived-product conditions, attribution and any
   free-access or fee-waiver route. If charges apply, please provide the policy
   and a quotation first; this enquiry does not authorize expenditure.

The physical model envelope is a 24 km square in EPSG:32645, approximately
86.535–86.765°E and 20.161–20.379°N. Administrative boundaries do not define its
flow domain. The larger source/validation context may extend beyond that envelope.
We prefer existing freely reusable data and a repeatable acquisition process
that can later support other Indian coastal pilots.

## Survey of India / Paradip Port / observation custodians

Request existing benchmark/gauge ties, dated bathymetric cross-sections and
channel widths, embankment/barrier crest elevations and survey uncertainty in
the model envelope. Specify horizontal CRS, vertical datum, units, reference
epoch and licensing. A navigation chart's nominal depth is not automatically
an observed bed elevation throughout the estuary.

For the eventually selected historical event, request surveyed high-water or
maximum-depth marks with unique IDs, coordinates, event date, reference datum,
surveyed ground elevation, uncertainty, evidence type and wave/runup notes.
The current protocol requires at least 20 independent suitable observations
spread across wetland, settlement and floodplain settings. Do not commission a
new survey, accept fees or replace missing data with invented marks.

## Mean-surface / geoid providers: exact reference conventions

Ask the DTU21/ESA mean-surface and geoid custodians to confirm the permanent-
tide convention (mean/zero/tide-free), ellipsoid/frame and realization epoch of
the exact acquired grids, and any conversion already applied by their
distribution product. Supply the native source IDs and hashes from
`examples/coastal/paradip_experiment.yml`; identify the sampled DTU21 variable
as `mean_sea_surf_sol2` and its 1993–2012 averaging period. Request the applicable
documented transformation and uncertainty. Do not infer a global DTU21
convention from a different regional/legacy product or fit the missing datum
offset to Climate Central/observed flooding. This clarification request has
not been sent.

## NRSC / independent inundation-map custodians

Request georeferenced event flood extent, observation times in UTC, image IDs,
resolution/CRS, pre-existing-water mask and cloud/vegetation/uncertainty masks
covering the Paradip envelope. Request coastal/river/rainfall attribution where
known and confirm reuse terms. A map in Puri or Balasore does not establish
coverage at Paradip. Delayed or cumulative flood maps must not be compared to
an arbitrary instantaneous model map or assumed to show storm surge alone.

The existing coastal-only scope remains in force. Compound-flood implementation
would require a separate scope decision; observations dominated by omitted
processes cannot be made suitable by tuning coastal roughness or channel depth.
