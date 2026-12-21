"""Run the ReEWS daily job in an ArcGIS Online notebook: build, upload, run (CHG-1030).

ArcGIS Online runs the job as a scheduled notebook task (Standard runtime, 1.5 credits an hour,
about 0.75-1 credit a run). The repo stays the source of truth: the notebook downloads a zip of
the job's modules from a private item at the start of every run, so a deploy is "rebuild the zip
and replace the item's file". The notebook itself only installs eccodes, unpacks the code, sets
the paths and calls :func:`early_warning.daily_update.main` in the same Python process (so
``GIS("home")`` signs in as the notebook's owner).

Layout inside the notebook:

* ``/arcgis/home/reews_data``    persistent: forecast tables, outbox, logs, ``daily/status.json``
  (``EWS_DATA_DIR``; files in ``/arcgis/home`` survive between runs, checked 2026-11-26);
* ``/tmp/reews_raw``             temporary: raw GRIB, about 5 GB, deleted by the job (``EWS_RAW_DIR``);
* ``/arcgis/home/reews_private`` private: ``gmail_token.json``, ``contacts.csv`` and
  ``settings.json`` (``reply_to``, ``operator_email``, ``daily_args``) (``EWS_SECRETS_DIR``).
  Uploaded from ``~/.reews`` with ``--upload-secrets``; never in an item or the repo.

Steps (nothing is written to ArcGIS Online without a flag):

    python -m early_warning.notebook_deploy                    # build zip + notebook locally, list writes
    python -m early_warning.notebook_deploy --upload-code      # create/update the 2 private items
    python -m early_warning.notebook_deploy --upload-secrets   # copy ~/.reews files to the workspace
    python -m early_warning.notebook_deploy --execute -- --no-publish   # run the notebook once now

``--execute`` passes everything after ``--`` to ``daily_update`` (``--apply`` is always added).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import zipfile
from pathlib import Path

from .config import ARCGIS_ITEMS, DATA_DIR, PACKAGE_DIR, SECRETS_DIR
from .bulletin_html import IMAGES as _EMAIL_IMAGES

#: The modules the daily job imports (daily_update and everything it loads), plus the site lists.
MODULES = ["__init__", "config", "sites", "ecmwf_open", "fetch_current", "rainfall", "met_daily", "bulletin_html", "bulletin",
           "arcgis_publish", "arcgis_forecast", "mailer", "daily_update", "verify_day1", "training_data",
           "categories", "wbgt", "delivery_report"]
#: Site lists plus every image the email uses, taken from ``bulletin_html.IMAGES`` so a new image can
#: never be left out of the package (a missing file would fail the nightly job; CHG-1057).
DATA_FILES = ["units.csv", "sites.csv"] + [f"assets/{name}" for name in _EMAIL_IMAGES.values()]
BUILD_DIR = DATA_DIR / "notebook"
CODE_TITLE = "ReEWS daily job code (private)"
NOTEBOOK_TITLE = "ReEWS daily job (private)"
RUNTIME = {"notebookRuntimeName": "ArcGIS Notebook Python 3 Standard", "notebookRuntimeVersion": "15.0"}
PRIVATE_FOLDER = "reews_private"
SECRET_FILES = ["gmail_token.json", "contacts.csv", "settings.json"]
#: Minutes before ArcGIS stops a run: covers a 1-2 h wait for publication plus a 30-40 min fetch.
TIMEOUT_MIN = 180
#: Nightly start, UTC cron (minute hour day month weekday): 20:15 UTC = 01:45 IST. The 12 UTC run's
#: last source (ECMWF ensemble, 360 h) was complete at 19:47 UTC on 25 and 26 Nov 2026 (GFS 17:04,
#: GEFS 18:18, ECMWF main 19:34), so a normal night starts fetching at once and ends about 02:15 IST.
SCHEDULE_CRON = "15 20 ? * 1,2,3,4,5,6,7"  # Quartz style: "?" day of month, every weekday
TASK_TITLE = "ReEWS daily update"
TASK_MAX_RUNS = 1000
#: CHG-1036: the private day-1 check, 21:00 IST, after IMD's real-time rainfall is usually published.
VERIFY_CRON = "30 15 ? * 1,2,3,4,5,6,7"
VERIFY_TITLE = "ReEWS day-1 check"

PARAMS_CELL = '''# parameters (a run can override these: RUN = "2026112612", EXTRA_ARGS = ["--no-publish"],
# MODE = "verify" for the private day-1 check, CHG-1036)
MODE = "daily"
RUN = None
EXTRA_ARGS = []'''

SETUP_CELL = '''import json, os, subprocess, sys, time, zipfile
from arcgis.gis import GIS
t0 = time.time()
r = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "eccodes"], capture_output=True, text=True)
if r.returncode:
    raise RuntimeError("pip install eccodes failed: " + r.stderr[-500:])
# thermofeel (outdoor WBGT, CHG-1062) is optional: if it fails to install, the bulletin goes out without WBGT
r = subprocess.run([sys.executable, "-m", "pip", "install", "-q", "thermofeel==2.3.0"], capture_output=True, text=True)
if r.returncode:
    print("thermofeel not installed; outdoor WBGT left out tonight: " + r.stderr[-300:])
gis = GIS("home")
code = "/tmp/reews_code"
os.makedirs(code, exist_ok=True)
z = gis.content.get("%CODE_ITEM%").download(save_path="/tmp", file_name="reews_code.zip")
zipfile.ZipFile(z).extractall(code)
private = "/arcgis/home/%PRIVATE%"
settings = json.load(open(f"{private}/settings.json")) if os.path.exists(f"{private}/settings.json") else {}
os.environ.update(EWS_DATA_DIR="/arcgis/home/reews_data", EWS_RAW_DIR="/tmp/reews_raw",
                  EWS_ARCGIS_PROFILE="home", EWS_SECRETS_DIR=private)
for key, env in (("reply_to", "EWS_MAIL_REPLY_TO"), ("operator_email", "EWS_OPERATOR_EMAIL")):
    if settings.get(key):
        os.environ[env] = settings[key]
sys.path.insert(0, code)
print(f"setup {time.time() - t0:.0f} s as {gis.users.me.username}; settings: {sorted(settings)}")'''

RUN_CELL = '''if MODE == "verify":
    from early_warning import verify_day1 as job
    args = ["--apply"] + list(EXTRA_ARGS)
else:
    from early_warning import daily_update as job
    args = ["--apply"] + (["--run", RUN] if RUN else []) + list(settings.get("daily_args", [])) + list(EXTRA_ARGS)
print(MODE, " ".join(args))
rc = job.main(args)
print(f"exit {rc} after {(time.time() - t0) / 60:.1f} min")
if rc != 0:
    raise SystemExit(f"daily_update failed with exit code {rc}; see /arcgis/home/reews_data/daily/")'''


#: A separate, private, unscheduled notebook for one-off training-data downloads (post-processing study,
#: 2026-11-29). It shares the code zip but never touches the daily notebook or its tasks.
TRAINING_TITLE = "ReEWS training data download (private)"
TRAINING_OUT = "/arcgis/home/reews_training/ecmwf_day1"
TRAINING_CELL = '''# parameters
START, END = "2024-02-02", "2026-11-28"'''
TRAINING_RUN = '''import os, subprocess, sys, zipfile
from arcgis.gis import GIS
subprocess.run([sys.executable, "-m", "pip", "install", "-q", "eccodes"], check=True)
gis = GIS("home"); code = "/tmp/reews_code"; os.makedirs(code, exist_ok=True)
zipfile.ZipFile(gis.content.get("%CODE_ITEM%").download(save_path="/tmp", file_name="reews_code.zip")).extractall(code)
sys.path.insert(0, code)
from early_warning import training_data
rc = training_data.main(["--start", START, "--end", END, "--out", "%OUT%"])
print("exit", rc)'''


def training_notebook_json(code_item: str) -> dict:
    cells = [(TRAINING_CELL, ["parameters"]), (TRAINING_RUN.replace("%CODE_ITEM%", code_item).replace("%OUT%", TRAINING_OUT), [])]
    return {"nbformat": 4, "nbformat_minor": 5,
            "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                         "esriNotebookRuntime": RUNTIME},
            "cells": [{"cell_type": "code", "metadata": {"tags": t}, "execution_count": None, "outputs": [], "source": c}
                      for c, t in cells]}


def upload_training(gis) -> str:
    """Create or update the private training notebook; returns its id."""
    from arcgis.gis import ItemProperties, ItemTypeEnum

    path = BUILD_DIR / "reews_training_data.ipynb"
    path.write_text(json.dumps(training_notebook_json(ARCGIS_ITEMS["notebook_code"]), indent=1), encoding="utf-8")
    item = gis.content.get(ARCGIS_ITEMS["training_notebook"]) if ARCGIS_ITEMS.get("training_notebook") else None
    if item is None:
        item = gis.content.folders.get().add(ItemProperties(title=TRAINING_TITLE, item_type=ItemTypeEnum.NOTEBOOK,
                                                            tags=["ReEWS", "training"], type_keywords=["Notebook", "Python"]),
                                             file=str(path)).result()
        print(f"created training notebook {item.id} ({item.access}); add it to config.ARCGIS_ITEMS['training_notebook']")
    elif not item.update(data=str(path)):
        raise RuntimeError("could not update the training notebook")
    if item.access != "private":
        raise RuntimeError(f"training notebook {item.id} is shared ({item.access}); it must stay private")
    return item.id


def build_zip(out: Path) -> Path:
    """Zip the job's modules and site lists as ``early_warning/...``."""
    out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for m in MODULES:
            z.write(PACKAGE_DIR / f"{m}.py", f"early_warning/{m}.py")
        for f in DATA_FILES:
            z.write(PACKAGE_DIR / f, f"early_warning/{f}")
    return out


def notebook_json(code_item: str) -> dict:
    """The production notebook: parameters, setup, run."""
    cells = [(PARAMS_CELL, ["parameters"]),
             (SETUP_CELL.replace("%CODE_ITEM%", code_item).replace("%PRIVATE%", PRIVATE_FOLDER), []),
             (RUN_CELL, [])]
    return {"nbformat": 4, "nbformat_minor": 5,
            "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                         "esriNotebookRuntime": RUNTIME},
            "cells": [{"cell_type": "code", "metadata": {"tags": tags}, "execution_count": None, "outputs": [],
                       "source": src} for src, tags in cells]}


def _gis():
    from .arcgis_publish import sign_in

    return sign_in()


def upload_code(gis, zip_path: Path, nb_path: Path) -> dict[str, str]:
    """Create (first time) or update the private code and notebook items; returns their ids."""
    from arcgis.gis import ItemProperties, ItemTypeEnum

    ids = {}
    folder = gis.content.folders.get()
    for key, title, kind, path in (("notebook_code", CODE_TITLE, ItemTypeEnum.CODE_SAMPLE, zip_path),
                                   ("notebook", NOTEBOOK_TITLE, ItemTypeEnum.NOTEBOOK, nb_path)):
        item = gis.content.get(ARCGIS_ITEMS[key]) if ARCGIS_ITEMS.get(key) else None
        if key == "notebook":  # the notebook names the code item
            nb_path.write_text(json.dumps(notebook_json(ids["notebook_code"]), indent=1), encoding="utf-8")
        if item is None:
            props = ItemProperties(title=title, item_type=kind, tags=["ReEWS"],
                                   type_keywords=["Notebook", "Python"] if key == "notebook" else [])
            item = folder.add(props, file=str(path)).result()
            print(f"created {key}: {item.id} ({item.access}); add it to config.ARCGIS_ITEMS['{key}']")
        else:
            if not item.update(data=str(path)):
                raise RuntimeError(f"could not update {key} {item.id}")
            print(f"updated {key}: {item.id} ({item.access})")
        if item.access != "private":
            raise RuntimeError(f"{key} {item.id} is shared ({item.access}); it must stay private")
        ids[key] = item.id
    return ids


def upload_secrets(gis, src: Path = SECRETS_DIR) -> list[str]:
    """Copy the private files that exist in ``src`` to ``/arcgis/home/reews_private``."""
    files = [src / f for f in SECRET_FILES if (src / f).exists()]
    if not files:
        raise RuntimeError(f"none of {SECRET_FILES} in {src}")
    home = gis.notebook_server[0].data_access.folders[0]
    folder = next((f for f in home.folders if f.name == PRIVATE_FOLDER), None) or home.create_folder(PRIVATE_FOLDER)
    names = {f.name for f in files}
    for old in folder.files:  # the workspace upload does not overwrite: remove the old copy first
        if old.name in names and not old.delete():
            raise RuntimeError(f"could not replace {old.name} in /arcgis/home/{PRIVATE_FOLDER}")
    results = folder.upload([str(f) for f in files])
    if not all(r is True for r in results):
        raise RuntimeError(f"upload results {results}")
    return [f.name for f in files]


def execute(gis, extra: list[str], run: str | None, timeout: int = TIMEOUT_MIN, mode: str = "daily") -> dict:
    """Run the notebook once now (headless) with the given arguments; returns the job record."""
    item = gis.content.get(ARCGIS_ITEMS["notebook"])
    params = json.dumps({"MODE": mode, "EXTRA_ARGS": extra, **({"RUN": run} if run else {})})  # one JSON object
    nbm = gis.notebook_server[0].notebooksmanager
    # only a daily run writes its output back to the item; a check run leaves the item untouched
    return nbm.execute_notebook(item, update_portal_item=(mode == "daily"), parameters=params, timeout=timeout,
                                save_parameters=False, future=True).result()


def notebook_tasks(gis) -> list:
    """The owner's scheduled tasks on the job notebook (matched by item id)."""
    out = []
    for t in gis.users.me.tasks.all:
        if t.properties.get("itemId") == ARCGIS_ITEMS["notebook"]:
            out.append(t)
    return out


def schedule(gis, cron: str = SCHEDULE_CRON, title: str = TASK_TITLE, parameters: dict | None = None) -> dict:
    """Create a scheduled task on the notebook (matched by title), or update it; returns its properties.

    Each task injects its own ``MODE`` and never saves it into the notebook
    (``saveInjectedParameters: False``): the API's create() defaults to saving, which would let the
    day-1 check's ``MODE = "verify"`` stick and turn the nightly bulletin run into a check.
    """
    parameters = parameters or {"MODE": "daily"}
    tasks = [t for t in notebook_tasks(gis) if t.properties.get("title") == title]
    if len(tasks) > 1:
        raise RuntimeError(f"{len(tasks)} tasks titled {title!r}; expected at most one")
    if tasks:
        task = tasks[0]
    else:
        item = gis.content.get(ARCGIS_ITEMS["notebook"])
        task = gis.users.me.tasks.create(item=item, cron=cron, task_type="ExecuteNotebook", occurences=TASK_MAX_RUNS,
                                         title=title, parameters=parameters)
        if isinstance(task, dict):
            raise RuntimeError(f"task not created: {task}")
    fixed = {"notebookParameters": parameters, "saveInjectedParameters": False}
    if not task.update(cron=cron, task_type="ExecuteNotebook", occurences=TASK_MAX_RUNS, parameters=fixed):
        raise RuntimeError("could not set the task's parameters")
    props = task.properties
    saved = (props.get("parameters") or {}).get("saveInjectedParameters")
    if saved is not False:
        raise RuntimeError(f"task {title!r} would save injected parameters ({props.get('parameters')})")
    return props


def notebook_output(gis) -> str:
    """The text printed by the notebook's last run."""
    item = gis.content.get(ARCGIS_ITEMS["notebook"])
    path = item.download(save_path=str(BUILD_DIR), file_name="last_run.ipynb")
    out = []
    for c in json.loads(Path(path).read_text(encoding="utf-8"))["cells"]:
        for o in c.get("outputs", []):
            out.append("".join(o.get("text", "")) or f"{o.get('ename', '')}: {o.get('evalue', '')}")
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    extra = argv[argv.index("--") + 1:] if "--" in argv else []
    argv = argv[:argv.index("--")] if "--" in argv else argv
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--upload-code", action="store_true", help="WRITE: create/update the private code and notebook items")
    parser.add_argument("--upload-secrets", action="store_true", help=f"WRITE: copy {SECRET_FILES} from {SECRETS_DIR}")
    parser.add_argument("--execute", action="store_true", help="run the notebook once now (headless)")
    parser.add_argument("--run", help="forecast run for --execute (default: the job's latest 12 UTC run)")
    parser.add_argument("--mode", default="daily", choices=["daily", "verify"], help="notebook mode for --execute")
    parser.add_argument("--training-upload", action="store_true", help="WRITE: create/update the private training notebook")
    parser.add_argument("--training-execute", nargs=2, metavar=("START", "END"),
                        help="run the training notebook once for forecast days START..END (YYYY-MM-DD)")
    parser.add_argument("--schedule", action="store_true", help=f"WRITE: nightly task at cron '{SCHEDULE_CRON}' (UTC)")
    parser.add_argument("--schedule-verify", action="store_true",
                        help=f"WRITE: private day-1 check task at cron '{VERIFY_CRON}' (UTC, CHG-1036)")
    args = parser.parse_args(argv)
    zip_path = build_zip(BUILD_DIR / "reews_daily_job_code.zip")
    nb_path = BUILD_DIR / "reews_daily_job.ipynb"
    nb_path.write_text(json.dumps(notebook_json(ARCGIS_ITEMS.get("notebook_code") or "<code item id>"), indent=1), encoding="utf-8")
    print(f"built {zip_path} ({zip_path.stat().st_size / 1e3:.0f} kB, {len(MODULES)} modules) and {nb_path}")
    secrets = [f for f in SECRET_FILES if (SECRETS_DIR / f).exists()]
    print(f"items: code {ARCGIS_ITEMS.get('notebook_code') or 'not created'}, notebook {ARCGIS_ITEMS.get('notebook') or 'not created'}; "
          f"private files ready in {SECRETS_DIR}: {secrets or 'none'}")
    if not (args.upload_code or args.upload_secrets or args.execute or args.schedule or args.schedule_verify
            or args.training_upload or args.training_execute):
        print("nothing sent: --upload-code, --upload-secrets and --execute write to or run on ArcGIS Online")
        return 0
    gis = _gis()
    if args.upload_code:
        print(upload_code(gis, zip_path, nb_path))
    if args.upload_secrets:
        print(f"uploaded to /arcgis/home/{PRIVATE_FOLDER}: {upload_secrets(gis)}")
    if args.training_upload:
        print("training notebook:", upload_training(gis))
    if args.training_execute:
        item = gis.content.get(ARCGIS_ITEMS["training_notebook"])
        t = time.time()
        res = gis.notebook_server[0].notebooksmanager.execute_notebook(
            item, update_portal_item=True, save_parameters=False, timeout=TIMEOUT_MIN,
            parameters=json.dumps({"START": args.training_execute[0], "END": args.training_execute[1]}), future=True).result()
        print(f"training run {res.get('status')} after {(time.time() - t) / 60:.1f} min")
        for m in res.get("messages", []):
            if m.get("level") == "ERROR":
                print("  ERROR", m.get("message", "")[:1500])
    if args.schedule_verify:
        props = schedule(gis, VERIFY_CRON, VERIFY_TITLE, {"MODE": "verify"})
        print("verify task:", {k: props.get(k) for k in ("id", "title", "cronSchedule", "nextStart", "parameters")})
    if args.schedule:
        props = schedule(gis)
        print("task:", {k: props.get(k) for k in ("id", "title", "status", "cronSchedule", "nextStart",
                                                    "maxOccurrences", "parameters")})
    if args.execute:
        t = time.time()
        res = execute(gis, extra, args.run, mode=args.mode)
        print(f"notebook run {res.get('status')} after {(time.time() - t) / 60:.1f} min")
        for m in res.get("messages", []):
            if m.get("level") == "ERROR":
                print("  ERROR", m.get("message", "")[:1000])
        if args.mode == "daily":
            print(notebook_output(gis)[-4000:])
        return 0 if str(res.get("status", "")).upper() == "COMPLETED" else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
