# Real coastal pilot validation procedure

> **Status (6 November 2026, CHG-0814): historical record.** The national coastal map now uses the static method in [national-bathtub-method.md](national-bathtub-method.md). This SFINCS-pilot document is kept for provenance; its open next steps are closed.

Functional tests do not establish physical skill. Complete the following before
interpreting a Paradip design-event map as an IRT risk product. Freeze the event
selection, holdout data, metrics, thresholds and masks before inspecting skill.
These are project acceptance gates, not claimed published universal standards.

1. **Audit inputs.** Obtain surveyed terrain/checkpoints and nearshore/estuary
   bathymetry; coastal barriers/channel elevations; roughness/land-cover evidence;
   marine classification; authoritative administrative IDs; and the full provenance
   of the RP100 total water-level estimate. Resolve DEM geoid, local MSL, chart
   datum and gauge benchmark transformations with uncertainty. Confirm event and
   AR6 reference epochs. No unresolved transformations are acceptable.
2. **Select historical hindcasts.** Use at least one documented Odisha storm with
   observations of sufficient timing, datum and spatial quality (candidate events
   include the 1999 Odisha cyclone, Phailin or Fani; local Paradip observations
   must determine suitability). At least one event or independent spatial dataset
   must remain held out from roughness/DEM adjustment. RP100 is a synthetic design
   forcing, not a historical validation event. Hindcasts use historical forcing
   and SLR appropriate to their date, not SSP5-8.5 2050 increments.
3. **Acquire independent observations.** Seek datum-tied Paradip/nearby tide-gauge
   and port water levels from INCOIS/Survey of India/port operators, verified
   storm high-water marks with surveyed ground elevation, and timestamped SAR
   (e.g. Sentinel-1 when available) or optical inundation maps. Record observation
   uncertainty, tide phase, missing samples, wet/dry classification limitations,
   vegetation/cloud masks and any wave-runup contamination. Event-maximum depth
   must be compared with maximum-depth observations; instantaneous satellite
   extent requires corresponding time-slice solver maps, not event maxima.
4. **Check numerical and spatial adequacy.** Review every model edge and connected
   estuary, artifacts caused by source gaps, open-boundary placement, and artificial
   reflections. Repeat at half grid spacing and with a wider domain (changing one
   at a time), and perturb datum/DEM bias and roughness within measured uncertainty.
   Require successful complete solver runs, finite non-negative land depths,
   >=95% valid-land coverage for every admin unit reported as fully assessed,
   and exact raster/table area reconciliation within 1e-6 relative tolerance.
   Require numerical water-volume residual <=1% of event inflow where the model's
   volume diagnostics permit a complete budget. Otherwise explicitly flag and
   investigate the missing diagnostic. Refinement/domain expansion should change
   total inundated land area <10% and wet-land p90 depth <0.15 m; a larger change
   requires redesign/resolution improvement before acceptance.
5. **Apply observational gates on held-out data.** At each gauge with >=90% valid
   observations over the event, require level RMSE <=0.30 m, absolute bias <=0.15 m,
   absolute peak error <=0.30 m and absolute peak-timing error <=1 hour. For >=20
   independent datum-tied high-water/depth observations distributed across wetland,
   settlement and floodplain, require depth RMSE <=0.50 m and absolute bias <=0.25 m;
   report MAE and p90 absolute error too. Over reliable paired land observation
   masks, require extent CSI >=0.60, probability of detection >=0.70 and false-alarm
   ratio <=0.30. Report hits/misses/false positives, sample sizes and observation
   uncertainty, separately for each event and geographic subregion. Insufficient
   observations mean **validation incomplete**, not a pass.
6. **Document outcomes.** Separate calibration and holdout results, preserve plots,
   gauge series, maps, comparison masks, bias/RMSE/MAE, CSI/POD/FAR, sensitivity
   results and all hashes. Record failures and corrective actions. Do not tune
   thresholds retrospectively. If local observation uncertainty prevents these
   gates being meaningful, agree and freeze a revised protocol before scoring.
7. **Review future assumptions.** Have a coastal specialist approve the event
   return-level inference, full hydrograph/tide phase, offshore placement, AR6
   regional point and baseline subtraction, datum uncertainty, domain/ceiling,
   roughness, omitted waves/river/rainfall, coastal morphology stability and
   stationary-storm assumption. A successful historical validation does not
   validate the future storm-frequency assumption or establish a future RP100.

Require a written scientific signoff before publication, with coverage and
uncertainty visible in the product. The current pilot pipeline deliberately
marks **all** outputs as not observationally validated; no automatic promotion
to a validated product is implemented.
