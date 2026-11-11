# Rainfall and wind provider access review

Checked 11 November 2026; research accompanying CHG-0832. No account was created,
agreement accepted or provider contacted. These findings qualify access routes;
they do not add new models to the warning engine or validate forecast skill.

Implementation follow-up: [qualification results](QUALIFICATION_RESULTS.md)
record the NCAR parity gate and its default point transport, the prepared TIGGE
sample request/validator, and the separately integrated six-site GFS guidance.
Actual TIGGE retrieval remains pending ECDS setup (CHG-0833–0835).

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
Rainfall included both **18–24 h** and **0–24 h** accumulations. A future adapter
must select by interval metadata, not simply by the precipitation variable name.

This confirms recent GFS forecast subsetting, not the 2024 archive. For the
historical demo, NCAR GDEX **d084001** holds GFS operational forecast runs and
advertises temporal, spatial and parameter subsetting; its subset interface
requires login. Its GFS model is a new forecast source and is not the same model
as IMD's GFS or ECMWF IFS.
[GFS archive](https://gdex.ucar.edu/datasets/d084001/),
[archive subset access](https://gdex.ucar.edu/datasets/d084001/dataaccess/).

## IMD forecasts: location services exist; automated access needs qualification

Mausamgram accepts coordinates or map selections and displays numerical rainfall
and wind forecasts for a **12 x 12 km** area: hourly to 36 h, three-hourly to five
days, and six-hourly to ten days. The page offers recent initialisation choices;
it does not establish access to October–December 2024 runs or document an
unrestricted raw-model geographic subset endpoint.
[Official Mausamgram portal](https://mausamgram.imd.gov.in/).

The IMD API catalogue offers city/station and district-scoped forecast/warning
responses. The city endpoint is selected by station ID; returning latitude and
longitude does not make it an arbitrary-coordinate forecast API. Its documented
past-24-hour rainfall is observed; forecast weather descriptions cannot be
treated as numerical rolling-24-hour totals.
[IMD API reference](https://api.imd.gov.in/public/api_reference.html).

The portal guide requires a registered account, an `X-API-KEY` bound to a static
public IP, and a JWT Bearer token from the same account. A public test of the
documented city forecast endpoint returned **401: API key missing**. The guide
does not specify a tariff or a numerical site-forecast archive SLA. Automated
Mausamgram/API access and exact numerical forecast fields remain to be agreed
or verified; no credentials were requested or created.
[Official API portal guide](https://api.imd.gov.in/public/IMD_API_Portal_User_Guide.pdf).

## Alternate access to rainfall verification products

**CMORPH:** NCAR GDEX **d502002** mirrors the same bias-corrected, reprocessed
CMORPH V1.0 CDR, including hourly 0.25-degree files covering 2024. Its data-access
page advertises a login-based subset builder and THREDDS/OPeNDAP/NetCDF Subset
services. Public catalogue and OPeNDAP tests worked without login. A single
Gummidipoondi cell for 30 November 2024 04 UTC returned **529 bytes**: packed
value 1857 with scale factor 0.01, agreeing with our **18.57 mm/hour** archive
value at **13.375 N, 80.125 E**. Full-period parity and service limits still need
checking before adopting it as the downloader.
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
