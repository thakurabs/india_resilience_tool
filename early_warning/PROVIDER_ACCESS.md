# Rainfall and wind provider access review and demo direction

Base research checked 11 November 2026 (CHG-0832); IMD access rechecked
12 November 2026. The IMD findings, current-state review and demo discussion were
recorded under CHG-0837. No account was created, agreement accepted or provider
contacted. Provider findings establish access options, not forecast skill.

Implementation follow-up: [qualification results](QUALIFICATION_RESULTS.md)
record the NCAR parity gate and its default point transport, the prepared TIGGE
sample request/validator, and the separately integrated six-site GFS guidance.
Actual TIGGE retrieval remains pending ECDS setup (CHG-0833–0835).

## What we have so far — 12 November 2026

The registry contains all six IWM workbook sites. Historical IFS and observation
archives cover the original three sites; a separate saved GFS snapshot covers
all six. These are saved artifacts, not an automatically refreshing service.

| Product / route | Subset before transfer | Current project status |
| --- | --- | --- |
| ECMWF public IFS | Whole parameter/member GRIB messages; no point/area extraction | Rainfall replay, ensemble screening and a current snapshot are integrated. IFS wind/gust is not integrated; three sites need historical backfill. |
| ECMWF tailored delivery / archive | MARS area, grid, member and lead selection | Service agreement, price or waiver and delivery terms need arranging. No service ordered. |
| TIGGE through ECDS | Sub-region and forecast selections | Request pack and validator prepared. ECDS account setup, licence acceptance and real sample qualification remain pending; access is delayed 48 hours. |
| NOAA GFS through NOMADS | Regional, variable and level selection | Six-site rainfall, wind and gust snapshot integrated: 16 leads through +192 h, 258,518 response-body bytes. Historical GFS is not scored. |
| Historical GFS through NCAR GDEX | Advertised spatial, temporal and parameter subsets | Login-based route identified; historical extraction not qualified. |
| IMD Mausamgram / managed APIs | Public location selection exists; approved automated point contract not established | Forecasts and official warnings are not integrated. Pricing and permission for this facility use require confirmation; public point tests failed on 12 November. |
| CMORPH through NCAR | Individual hourly grid-cell requests | 30/30 parity checks passed, 5,203 response-body bytes. Default downloader route implemented; full six-site backfill not run. |
| IMERG / IMD daily rain / GSOD | IMERG supports point slices; GSOD supports station selection; IMD annual observation file already cached | Observational verification is integrated for the original sites. Additional-site coverage and GSOD mappings remain incomplete. These are observations, not forecast substitutes. |

The current page still has separate IFS and GFS results. Wind/gust warning rules,
scheduled refresh and email sending are not implemented. The consolidated
experience below remains a design proposal.

The subsequent discussion narrowed the immediate demo to the original three
sites and retained the existing visual theme. Current Forecast is intended to
be a coordinator dashboard with automatically updated site/hazard priorities.
The system must resolve forecast evidence into consumable outlook/preparation
alerts; asking industrial users to review competing model forecasts is not an
acceptable final workflow. The [combined-alert method review](ALERT_METHOD_REVIEW.md)
records the checked 2024 IFS/GFS/GEFS archive availability, actual member counts
and candidate statistical methods (CHG-0839). No combined alert rule or automatic
refresh service has been adopted. The separately approved rainfall display-period
correction is implemented in the page builder (CHG-0838).

## ECMWF: public files, archive retrieval and tailored delivery

The public open-data GRIB archive is a static-file service. Byte ranges select
whole parameter/member messages, not individual grid cells. ECMWF distinguishes
this from separately arranged extraction/delivery services:
[maintainer explanation](https://github.com/ecmwf/ecmwf-opendata/issues/3) and
[2025 support clarification](https://forum.ecmwf.int/t/ecmwf-api-with-specifying-area-params-n-w-s-e-for-instance-bhutan/13953).

For historical operational forecasts, the published commercial Web API archive
service charge is **EUR 3,000/year**. ECMWF may waive charges for research or
societal-benefit organisations at its discretion. Real-time tailored delivery
has a different price: a volume band based on daily **uncompressed** data volume
plus a service package. Gold includes archive access; package costs and the
appropriate small-area service require a quote. These are access/distribution
charges, rather than a per-gridpoint price for the open data itself.
[Current tariff](https://www.ecmwf.int/en/forecasts/accessing-forecasts/payment-rules-and-options/tariffs),
[service agreements](https://www.ecmwf.int/en/forecasts/accessing-forecasts/service-agreements).

The documented order process is to verify the archive product, review fees and
eligibility, then use the Products Requirements Catalogue or contact ECMWF Data
Support. Non-member-state users generally need a Service Agreement for this
archive route. A quote should specify original operational runs, dates, cycles,
forecast steps, all required members, output grid, three/six small areas, format,
availability-time provenance and service limits.
[Archive ordering instructions](https://www.ecmwf.int/en/forecasts/accessing-forecasts/order-historical-datasets).

MARS supports server-side `area=north/west/south/east`, output `grid`, and
`date`, `time`, `step` and ensemble `number` selection. GRIB is supported.
Extraction from native model fields onto a requested grid still needs numerical
comparison with our published 0.25-degree extracts before replacing them.
[Official MARS training reference](https://events.ecmwf.int/event/544/contributions/6791/attachments/3945/6754/Introduction_to_MARS_archive_and_data_organisation.pdf).

A fee waiver is not automatic permission for an ongoing commercial warning
service. The February 2026 agreement restricts waived use, requires approval and
an agreement, limits research terms to the project and up to three years
(renewable), requires open research results and acknowledgement, and restricts
commercial activity. Ongoing services/dissemination require appropriate written
consent. Private-facility use must be described when checking eligibility.
[Fee-waiver agreement](https://www.ecmwf.int/sites/default/files/2026-02/ecmwf-service-agreement-fee-waiver.pdf).

ECMWF's ECPDS infrastructure supports several push/pull protocols, including
HTTPS, SFTP and S3. This is a platform capability, not a service-level guarantee
for any specific agreement. Delivery protocol, latency, support and availability
must be confirmed in the quote.
[ECPDS documentation](https://ecmwf.github.io/open-ecpds/).

## ECMWF alternative: TIGGE through ECDS

TIGGE is a free historical ensemble archive, now accessed through the ECMWF Data
Store; the old portal records migration on **27 May 2026**. Its public request
form was inspected: it offers origin, 2024 dates, initialisation time, total
precipitation, 10 m wind components, control/perturbed forecasts, lead steps and
**sub-region extraction**. The form says all available perturbed members are
retrieved by default and allows batch selection with `number`.
[Current dataset](https://ecds.ecmwf.int/datasets/tigge-forecasts),
[official access documentation](https://confluence.ecmwf.int/plugins/viewsource/viewpagesrc.action?pageId=15467557).

Registration and acceptance of the TIGGE licence are required. The current
licence gives ECMWF contributions CC BY 4.0 terms, including commercial reuse
with attribution; some other centres have non-commercial terms. Access is
delayed **48 hours after forecast initialisation**. This is a promising hindcast
route, not a timely live-warning feed.
[TIGGE licence, revision 2](https://cds.climate.copernicus.eu/licences/tigge-licence).

The request form offers six-hourly lead steps, so it cannot reproduce our
three-hourly deterministic schedule unchanged. Grid, actual 2024 member
availability, accumulated-rainfall semantics and values must be qualified with
a small authenticated extraction. No authenticated TIGGE retrieval was run.
The current API form is discoverable through
`https://ecds.ecmwf.int/api/catalogue/v1/collections/tigge-forecasts`.

## NOAA GFS forecasts: subsetting confirmed

NOMADS GRIB Filter selects forecast file, variables, levels and a geographic
rectangle **before transfer**. Scripts must wait ten seconds between looped
requests under the published guidance. This is the documented replacement for
the old OPeNDAP route; a forecast lead file must be chosen explicitly because
the default can be an analysis.
[GRIB Filter help](https://nomads.ncep.noaa.gov/info.php?page=gribfilter),
[migration guide](https://nomads.ncep.noaa.gov/info.php?page=opendap_grib_migration).

A live test of the **11 November 2026 00 UTC, +24 h** forecast requested a
0.5-degree box around Gummidipoondi, selecting APCP, UGRD, VGRD and GUST at
surface/10 m levels. The response was **975 bytes**, containing five GRIB
messages, each with a **3 x 3** grid: wind gust, 10 m u/v wind, and two rainfall
accumulations. ecCodes confirmed forecast reference time and lead metadata.
Rainfall included both **18–24 h** and **0–24 h** accumulations. The implemented
adapter selects run-start accumulation by interval metadata and ignores shorter
intervals; see the [six-site qualification](QUALIFICATION_RESULTS.md).

This confirms recent GFS forecast subsetting, not the 2024 archive. For the
historical demo, NCAR GDEX **d084001** holds GFS operational forecast runs and
advertises temporal, spatial and parameter subsetting; its subset interface
requires login. Its GFS model is a new forecast source and is not the same model
as IMD's GFS or ECMWF IFS.
[GFS archive](https://gdex.ucar.edu/datasets/d084001/),
[archive subset access](https://gdex.ucar.edu/datasets/d084001/dataaccess/).

## IMD forecasts: location selection, access, pricing and permission

### Location selection and downloads

Mausamgram accepts coordinates or map selections and displays numerical rainfall
and wind forecasts for a **12 x 12 km** area: hourly to 36 h, three-hourly to five
days, and six-hourly to ten days. Its official description explicitly offers
downloadable forecast values as well as chart images. This provides a location
delivery option that can avoid transferring whole grids. The public website
was accessible without login; this does not establish the terms or price for
automated organisational use. Access to October–December 2024 runs and numerical
gust forecasts has not been established.
[Portal](https://mausamgram.imd.gov.in/),
[official description](https://mausamgram.imd.gov.in/AboutMausamgram.pdf),
[user manual](https://mausamgram.imd.gov.in/MausamGram_User_Manual_Final.pdf).

The IMD API catalogue offers city/station and district-scoped forecast/warning
responses. The city endpoint is selected by station ID; returning latitude and
longitude does not make it an arbitrary-coordinate forecast API. Its documented
past-24-hour rainfall is observed; forecast weather descriptions cannot be
treated as numerical rolling-24-hour totals. The catalogue also lists Mausamgram
under `#api-27`, but the inspected reference did not contain that section or a
complete coordinate request/response specification.
[IMD API reference](https://api.imd.gov.in/public/api_reference.html).

### Managed API authentication

The portal guide requires a registered account, an `X-API-KEY` bound to a static
public IP, and a JWT Bearer token from the same account. A public test of the
documented city forecast endpoint returned **401: API key missing**. The guide
describes development/production keys and token expiry, but does not specify a
commercial tariff or numerical site-forecast archive SLA. A stable public server
IP matters for the intended automated deployment. No credentials were requested
or created.
[Official API portal guide](https://api.imd.gov.in/public/IMD_API_Portal_User_Guide.pdf).

### Fees and permission for the six-site EWS

An official IMD RTI reply dated **11 September 2025**, registration
`IMETD/R/E/25/00381`, states that its APIs were supplied without charges for
**non-commercial use only**. This is a dated statement about APIs; it is not a
published commercial location-service tariff or confirmation that our use is
eligible for free access.
[Official reply](https://internal.imd.gov.in/section/rti/rticases/20260112_rti_211.pdf).

The user suspects that location-service access is paid. Record its project status
as **permission and pricing to confirm**, allowing for a paid arrangement. No
commercial price, subscription requirement or permission for our application
has been verified from the material retrieved. Public website access and a demo
that charges its audience nothing do not establish free organisational reuse.

Our proposed use serves six private waste-management/industrial facilities,
with forecast comparison, possible client demonstrations, retained forecast runs
and eventual derived site alerts. IMD should explicitly classify that use and
confirm the applicable terms. Its organisational API guidance lists the nodal
contact **Dr. Sankar Nath, sankar.nath@imd.gov.in**; no enquiry has been sent.
[IMD organisational access guidance](https://mausam.imd.gov.in/Forecast/marquee_data/API_doc.pdf).

Questions for that enquiry:

1. Is the internal proof of concept, client demonstration and eventual facility
   warning service permitted, and is each use commercial under IMD's terms?
2. Is there a subscription, licence fee, agreement or other approval? Request
   the price and conditions for the stated six-site use, including attribution.
3. Which approved coordinate endpoint supplies numerical rainfall and wind,
   and are gusts available? Confirm intervals, units, run/issue times, spatial
   support, quotas, refresh frequency and service expectations.
4. May we cache and retain runs, display forecasts alongside IFS/GFS, and email
   derived alerts? Distinguish internal users, client access and public display.
5. Can original 2024 forecasts be supplied as small subsets for the hindcast,
   with issue-time provenance and the required cycles/leads?

### Bounded public point tests — 12 November 2026

The website's normal request selects a coordinate and an advertised run/interval
through `test4_mme.php`, using `lat_gfs`, `lon_gfs` and `date` parameters. This is
an observed website mechanism, not a documented reusable API contract. Tests
used Gummidipoondi coordinates, with the website's grid alignment for the hourly
and six-hourly requests; they did not scan an archive or request full fields.

| Interval | Advertised initialisation (UTC) | Response |
| --- | --- | --- |
| Three-hourly | 11 November 2026 00 UTC | HTTP 200 with a missing forecast-table error |
| Hourly | 11 November 2026 00 UTC | HTTP 200 with a database-connection error |
| Six-hourly | 9 November 2026 00 UTC | HTTP 200 with a database-connection error |

No usable numerical forecast was retrieved. The failures show why HTTP success
alone is insufficient; source availability, rainfall interval semantics, missing
values and actual site coverage need qualification before integration. The tests
do not establish a paid-access restriction or bypass any login requirement.

## Alternate access to rainfall verification products

**CMORPH:** NCAR GDEX **d502002** mirrors the same bias-corrected, reprocessed
CMORPH V1.0 CDR, including hourly 0.25-degree files covering 2024. Its data-access
page advertises a login-based subset builder and THREDDS/OPeNDAP/NetCDF Subset
services. Public catalogue and OPeNDAP tests worked without login. A single
Gummidipoondi cell for 30 November 2024 04 UTC returned **529 bytes**: packed
value 1857 with scale factor 0.01, agreeing with our **18.57 mm/hour** archive
value at **13.375 N, 80.125 E**. Follow-up qualification passed all 30 checks across
six sites and five hours; NCAR point transport is now the downloader default.
This bounded transport check does not establish full-period coverage or an
operational service guarantee; the full six-site backfill remains pending.
[Qualification evidence](QUALIFICATION_RESULTS.md).
[Dataset](https://gdex.ucar.edu/datasets/d502002/),
[subset routes](https://gdex.ucar.edu/datasets/d502002/dataaccess/),
[hourly catalogue](https://tds.gdex.ucar.edu/thredds/catalog/files/d502002/cmorph_v1.0/hourly/0.25deg/catalog.html).

**IMERG:** the current NASA OPeNDAP endpoint already supports single-cell slices.
Our current rectangle spans all sites and can be narrowed without changing the
product. **GSOD:** NOAA's station/date/variable API was tested successfully.
**IMD daily gridded observations:** no qualified equivalent public subset mirror
was found; the cached 2024 annual NetCDF is only 25.5 MB and can be sampled for
the additional sites without downloading it again.

**Other ECMWF mirrors:** NCAR **d113001** advertises operational surface forecast
files and THREDDS access. Its catalogue includes October 2024 precipitation,
but full seven-day lead coverage and the 51-member ensemble were not established;
a small metadata request timed out. Open-Meteo point requests were small and
worked, but historical run provenance, grid equivalence and 2024 ensemble access
remain unqualified. Neither is currently a drop-in replacement for the IFS replay.

## Demo direction discussed — proposal, not implemented (CHG-0836)

The user identified two priorities: incorporate IMD forecasts, and present IFS
and GFS coherently rather than as separate sets of results. The direction is to
organise the experience around **site, hazard and forecast period**, with each
provider contributing identifiable evidence. The discussion below was captured
at the user's request under CHG-0837; it does not approve page implementation,
new warning methodology, provider agreements or additional downloads.

### Keep three linked views

| View | Purpose and proposed experience |
| --- | --- |
| Forecast | Show what needs attention, where and when. One overview of all six sites, leading to a selected site's rainfall and wind/gust detail. Proposed default landing tab. |
| Hindcast Replay | Reuse the site/hazard layout with the replay clock and reveal-outcome interaction. Show forecasts and warnings only when they were available at that historical time. |
| Performance | Explain timely notices, late notices, misses and false alarms, with links to their replay cases. Distinguish warning-system performance from numerical forecast accuracy. |

The current tab names are Hindcast Replay, Performance and Current Forecast.
The page is a saved snapshot and does not yet refresh automatically; avoid
implying a continuously live service.

### One site assessment with shared forecast evidence

- List each site once, with its hazards, period of concern, action status and
  data freshness/coverage. Sites needing attention should be easy to find.
- Use a common rainfall chart for IFS and GFS, adding IMD numerical forecasts
  after access and interval semantics are qualified. IFS ensemble uncertainty
  can be shown as supporting evidence with clear labels.
- Provide a corresponding wind/gust view. GFS currently supplies that guidance;
  IFS wind/gust extraction and numerical IMD wind/gust coverage remain work to do.
- Show official IMD warnings/advisories with their issuing time, valid period
  and applicable district/area. Keep their categorical meaning; do not turn a
  district warning into an invented point rainfall amount.
- Put the EWS action and its explanation in one place. Preserve visibility of
  source disagreement, including a GFS exceedance or IMD warning when the
  existing IFS rule produces no notice.

### Choices that still need agreement or qualification

Consolidated presentation does not itself define forecast blending. Match valid
times, 24-hour rainfall windows, units and horizons before comparing values;
disclose different temporal sampling and gaps. Do not introduce an unvalidated
average or treat agreement between IFS and GFS as an ensemble probability. The
51 IFS members remain one model's ensemble.

Retain a clearly identified basis for the current IFS-derived action until a
multi-source decision rule is agreed and tested. Current rainfall thresholds,
ensemble screening and event/notice rules are unchanged. Wind/gust thresholds
and warning actions have not been defined. Official IMD warnings should be
distinguishable from EWS-generated guidance.

Performance comparisons must state evaluated sites, dates and observation
sources. IMD observed rainfall is already used for verification; IMD forecasts
and official warnings are separate missing inputs. GFS and IMD forecast
scorecards require qualified historical runs, and wind verification needs
appropriate observations. Newly registered sites with incomplete forecasts stay
unassessed. Neither six-site registration nor one saved forecast demonstrates
historical six-site skill.

Proposed sequence for later implementation: settle the IMD access/use terms and
qualify its numerical feed; align source timing and accumulation semantics;
extend IFS wind/gust coverage; build the consolidated site view and shared
interactions; then extend historical coverage and comparative evaluation.
The display work and available-source comparison can be designed while IMD
access is pending, with unavailable inputs explicitly represented.

### Executed daily comparison follow-up (12 November 2026, CHG-0841)

The user selected a smaller daily pilot using the coarser GEFS route, with its
limits explicit. Historical GFS now has 76 daily 00 UTC runs for the original
three sites, 1 October–15 December 2024. The provider-published one-degree daily
IRI/CPC GEFS feed supplies 31 members but has nine missing run dates, leaving
67 common runs and 1,407 site/run/window targets across all four products.
Those nine cycles were excluded from every benchmark; all assessed daily
target ends still have coverage from other forecasts. Native-grid GEFS
equivalence and original subset publication times are unqualified. A sampled
coarse-vs-native comparison differs, so the coarse feed is explicitly a
distinct product. The fitted logistic combination did not improve on raw
ensemble fractions in this small retrospective sample. See
[execution results, provenance and warning tradeoffs](COMBINED_REPLAY_RESULTS.md).
No combined operational rule or dashboard redesign has been adopted.
