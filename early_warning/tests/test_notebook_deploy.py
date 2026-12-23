"""ArcGIS Online notebook deploy (CHG-1030): the code zip runs on its own; the notebook has no secrets."""
from __future__ import annotations

import json
import subprocess
import sys
import zipfile

from early_warning import notebook_deploy as nd


def test_code_zip_is_self_contained_and_holds_no_private_files(tmp_path):
    z = nd.build_zip(tmp_path / "code.zip")
    names = zipfile.ZipFile(z).namelist()
    assert "early_warning/daily_update.py" in names and "early_warning/units.csv" in names
    assert not any(n.endswith((".json", ".eml")) or "token" in n or "contacts" in n for n in names)
    zipfile.ZipFile(z).extractall(tmp_path / "code")
    # import the job from the zip alone, as the notebook does (isolated from the repo)
    code = ("import early_warning.daily_update, early_warning.mailer, early_warning.arcgis_forecast, "
            "early_warning.fetch_current; print(early_warning.daily_update.__file__)")
    r = subprocess.run([sys.executable, "-I", "-c", f"import sys; sys.path.insert(0, {str(tmp_path / 'code')!r}); {code}"],
                       capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 0, r.stderr
    assert str(tmp_path / "code") in r.stdout


def test_notebook_names_the_code_item_sets_paths_and_has_a_parameters_cell():
    nb = nd.notebook_json("abc123")
    assert nb["metadata"]["esriNotebookRuntime"]["notebookRuntimeName"].endswith("Standard")
    params, setup, run = nb["cells"]
    assert params["metadata"]["tags"] == ["parameters"] and "EXTRA_ARGS = []" in params["source"]
    assert 'gis.content.get("abc123")' in setup["source"] and 'EWS_ARCGIS_PROFILE="home"' in setup["source"]
    assert 'EWS_RAW_DIR="/tmp/reews_raw"' in setup["source"] and f"/arcgis/home/{nd.PRIVATE_FOLDER}" in setup["source"]
    assert '"--apply"' in run["source"] and "raise SystemExit" in run["source"]
    text = json.dumps(nb)
    assert "refresh_token" not in text and "@" not in text.replace("@example", "")


def test_thermofeel_install_failure_is_not_fatal():
    """Crash audit 2026-12-02: a failed optional install must not stop the nightly job."""
    cell = nd.SETUP_CELL
    eccodes_fails = cell.index('raise RuntimeError("pip install eccodes failed')
    thermo = cell.index('"thermofeel==2.3.0"')
    assert eccodes_fails < thermo and "raise" not in cell[thermo:cell.index("gis = GIS")]
