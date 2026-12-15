"""Paths and provisional settings for the early warning pilot."""
from __future__ import annotations

import os
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parent
SITES_CSV = PACKAGE_DIR / "sites.csv"
#: All Re Sustainability units shown on the current-forecast page (from Unit_1.xlsx, 12 Nov 2026).
#: The hindcast replay keeps using SITES_CSV.
UNITS_CSV = PACKAGE_DIR / "units.csv"

#: Downloaded extracts and the forecast archive live outside git.
DATA_DIR = Path(os.environ.get("EWS_DATA_DIR", "/mnt/d/projects/emergency_warning_system/data"))
FORECAST_DIR = DATA_DIR / "forecast"
#: Current forecasts for the full unit list (rain, wind and gust from IFS, GFS and GEFS).
FORECAST_UNITS_DIR = DATA_DIR / "forecast_units"
#: Raw GRIB of current runs (about 5 GB a run, deleted after each daily run). The ArcGIS Online
#: notebook puts it on the container's temporary disk (CHG-1030).
RAW_DIR = Path(os.environ.get("EWS_RAW_DIR", DATA_DIR / "raw"))

#: ArcGIS Online sign-in: a stored profile name (workstation), or "home" inside an ArcGIS Online
#: notebook, which signs in as the notebook's owner (CHG-1030).
ARCGIS_PROFILE = os.environ.get("EWS_ARCGIS_PROFILE", "ews")

#: Private files: the Gmail API token and the site contact list. Never in the repo or the public
#: service (CHG-1031). In the notebook: /arcgis/home/.reews (the owner's private workspace).
SECRETS_DIR = Path(os.environ.get("EWS_SECRETS_DIR", Path.home() / ".reews"))
#: Bulletin sender (Google Workspace account, Gmail API, scope gmail.send only).
MAIL_FROM = "IRT Forecasts <noreply@resilience.org.in>"
#: Where replies to the bulletin go (a mailbox someone reads).
MAIL_REPLY_TO = os.environ.get("EWS_MAIL_REPLY_TO") or "info@resilience.org.in"  # user decision 2026-11-27
#: Who gets the failure notice of the daily job; unset = no notice.
OPERATOR_EMAIL = os.environ.get("EWS_OPERATOR_EMAIL") or None

#: Provisional shared trigger: mm of rain in a rolling 24-hour window.
THRESHOLD_MM_24H = 65.0

#: Public archive of ECMWF open data (as-issued runs, with per-message index files).
ECMWF_BUCKET_URL = "https://ecmwf-forecasts.s3.eu-central-1.amazonaws.com"

#: Hosts carrying the same archive under the same paths. "aws" is the reference:
#: its file timestamps are ECMWF's publication times. "google" is a mirror for
#: when AWS throttles; its timestamps are mirror copy times and are not recorded.
ECMWF_MIRRORS = {"aws": ECMWF_BUCKET_URL, "google": "https://storage.googleapis.com/ecmwf-open-data"}

#: Lead steps (hours) to fetch, as "start:stop:stride" groups.
#: Deterministic: 3-hourly to 144 h, then 6-hourly to 192 h (7-day window start + 24 h).
DEFAULT_STEPS = {"oper": "3:144:3,150:192:6", "enfo": "12:192:12"}

#: Hindcast demonstration period (run dates, UTC).
HINDCAST_START, HINDCAST_END = "2024-10-01", "2024-12-15"

#: Ensemble screen: a notice needs at least this many of the 51 members to agree.
#: Provisional; chosen from the screening comparison in the hindcast.
OPERATING_MIN_MEMBERS = 10

#: Current-forecast page only: a site is shown as "Watch" (display only, no email) when at
#: least this fraction of ensemble members reach the trigger within seven days.
#: Provisional (CHG-0846); 5 of 50 members.
WATCH_MIN_FRACTION = 0.10

#: Names for replay cases whose dates overlap these ranges (UTC dates), in the
#: order they are listed on the page. Other cases are labelled by their dates.
CASE_NAMES = [("Cyclone Fengal", "2024-11-25", "2024-12-02"), ("Cyclone Dana", "2024-10-22", "2024-10-27")]

#: Links carried in every email.
OFFICIAL_LINKS = {"IMD": "https://mausam.imd.gov.in", "SACHET": "https://sachet.ndma.gov.in"}

#: Nearest official weather station with public daily rainfall for each site, as
#: redistributed in NOAA's Global Summary of the Day: (station id, name).
#: Chosen by distance among stations that reported in late 2024.
GSOD_STATIONS = {"GUM": ("43278099999", "Nungambakkam (Chennai)"), "HAL": ("42811099999", "Diamond Harbour"),
                 "JAJ": ("42973099999", "Chandbali")}

#: Private ArcGIS Online community dashboard built by the Visualize Rivers project (needs sign-in),
#: and the sites it covers.
ARCGIS_COMMUNITY_APP = "https://experience.arcgis.com/experience/ca717d17b13948629f5fba8b81754204"
ARCGIS_COMMUNITY_SITES = ("GUM", "BLR", "MUM")

#: ArcGIS Online items of the ReEWS Dashboard (org resilienceaction.maps.arcgis.com). Code finds
#: them by id, not title, so renaming an item does not break the publish steps (CHG-1018c).
ARCGIS_ITEMS = {"source": "b551a3b97117427cb8c4ea688b8c7444", "view": "fee34c74080f42eb9764fdf0700cff6a",
                "webmap": "5e8163d91ef34f0dac57d04994487095", "dashboard": "eb8a4137b763492a92dfb15b9dda17e7",
                # CHG-1030: the daily job as an ArcGIS Online notebook (both private)
                "notebook_code": "66f645a4b4e94225bb344190d7be0ba3", "notebook": "deb3f51a1ac747cba4d07a76ae7f9741",
                # CHG-1033: forecast archive web map and Dashboard (created private for review)
                "archive_webmap": "aec22dbd51ba438b8fdc7e90fd22aa41", "archive_dashboard": "5a6d655c9fb44a45bda03b86d98b4c0c",
                # post-processing study: separate private notebook for training-data downloads (never scheduled)
                "training_notebook": "8bccfb806be547539cbae19fb7ee7a37",
                # IRT NWFS Dashboard header logo: public image item, [Resilience Actions | IRT] lockup
                "dashboard_logo": "94596380c76b4412ad31c2fdb21a6bc5"}
