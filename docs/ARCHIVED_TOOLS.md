# Archived tools

The external ZIP archives below preserve original files, their SHA-256 checksums,
and pre-change test baselines. They contain code, tests, and documentation.

Both archives were made from `GIT:add_flood_depth@4afc4a7` on 15 November 2026.
Archives are local restoration artifacts, not files distributed with this repo.

| Change | Archive under `D:/projects/irt_cleanup_archive/` | Original files | Archive SHA-256 |
|---|---|---|---|
| CHG-0228 | `CHG-0228_4afc4a7_20261115.zip` | Seven Aqueduct water-risk producers, four dedicated tests, and two Aqueduct water-risk documents | `fc1f440a751ec358922d1a622192df7c0ea985e318818689ae900e1e6e9f080d` |
| CHG-0231, remaining scope | `CHG-0231_4afc4a7_20261115.zip` | Two standalone profilers and the older single-process compute CLI | `7470b5edbafe8bf541c0e35a156bfab1b6f41614f8b73bf39a41971be897b463` |

The CHG-0228 archive records the earlier wholesale Atlas retirement scope.
CHG-0881 replaces that scope with dashboard integration cleanup. The Atlas
sources, tests, and methodology are present in the checkout and support the
[offline workflow](aqueduct_onboarding_methodology.md#command-reference).

CHG-0231's remaining scope consists only of
`tools/diagnostics/profile_compute_realdata.py`,
`tools/diagnostics/profile_drought_spi.py`, and
`tools/pipeline/compute_indices.py`. Other diagnostics, including boundary-roster
audits and the real-data/full-pass drought profiler pair, remain in place. The
supported climate compute entrypoint is
`python -m tools.pipeline.compute_indices_multiprocess`; its bootstrap also stays.

## Verify and restore originals

Run the following in Python, choosing either archive's name and expected hash
from the table. It verifies every archived original and extracts into a new
directory alongside the ZIP, leaving the checkout untouched.

```python
import hashlib
import json
from pathlib import Path
import zipfile

archive_root = (
    Path("/mnt/d/projects/irt_cleanup_archive")
    if Path("/mnt/d/projects").is_dir()
    else Path("D:/projects/irt_cleanup_archive")
)
archive = archive_root / "CHG-0228_4afc4a7_20261115.zip"
expected = "fc1f440a751ec358922d1a622192df7c0ea985e318818689ae900e1e6e9f080d"
if hashlib.sha256(archive.read_bytes()).hexdigest() != expected:
    raise ValueError("Archive SHA-256 mismatch")
with zipfile.ZipFile(archive) as bundle:
    manifest = json.loads(bundle.read("manifest.json"))
    for entry in manifest["files"]:
        data = bundle.read(entry["path"])
        if len(data) != entry["bytes"] or hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ValueError(f"Archived file mismatch: {entry['path']}")
    destination = archive.with_suffix("")
    destination.mkdir(exist_ok=False)
    bundle.extractall(destination)
print(f"Verified originals restored to {destination}")
```

Review extracted files before copying any back. Each ZIP includes `manifest.json`,
`RESTORE.txt`, and `pytest_baseline_4afc4a7.txt`. See `4afc4a7` for the original
runner wiring and documentation when reviewing historical behavior.
