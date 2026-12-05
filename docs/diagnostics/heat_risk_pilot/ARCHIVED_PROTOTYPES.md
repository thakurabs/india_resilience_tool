# Archived composite prototypes — CHG-0876

Five standalone HTML experiments and their obsolete Overview browser smoke script
were archived on 15 November 2026 from `GIT:add_flood_depth@44b8689`. Their
composite-score generators were retired earlier (CHG-0775/0779/0780). The archive
preserves the original files; rebuilding them from the current code is unsupported.

The five HTML files total 8,864,191 bytes (8.45 MiB). The smoke script adds 9,624
bytes. It exercises the old Overview table and inline Detailed Analysis stub;
the retained target prototype uses different elements. No pytest tests consume
these five HTML files, and the script has no callers elsewhere in the repository.

The target prototype, pilot evidence, and banding work were later archived under
[CHG-0882](#rrci-and-frozen-cdf-ruler-archive-chg-0882).

## Archive and provenance

External archive:

- Windows: `D:/projects/irt_cleanup_archive/CHG-0876_44b8689_20261115.zip`
- WSL: `/mnt/d/projects/irt_cleanup_archive/CHG-0876_44b8689_20261115.zip`
- Archive SHA-256: `db210cc607fbcefc8a1b714c9784da7c6cd4faabcbc3b1016f16d60c5572cbb9`

The ZIP contains the six files at their original repository-relative paths and
`CHG-0876_manifest.json`, which records their sizes and SHA-256 checksums.
A matching `.zip.sha256` file is stored beside the ZIP. The archive is external
to Git; the originals also remain in Git history at `44b8689`.

The HTML files below originally lived in `docs/diagnostics/heat_risk_pilot/`.

| File | Bytes | SHA-256 |
|---|---:|---|
| `overview_flow_prototype.html` | 4,299,702 | `1d1b65130c7d56c831e381c61b3d9f22a8974d5cb597826d79795450f1c065a6` |
| `heat_risk_frozen_map.html` | 1,660,806 | `0a400ac19b032fa609898e30f64b34e250537aaa5f44ce7cf6d440656728e09c` |
| `weight_sensitivity_poc.html` | 1,369,540 | `59a7ff95144da9cb7289a0ec7b85458f630d300ead830056d68bdd4230a11519` |
| `resolution_comparison.html` | 1,364,836 | `0cc34647b321cbe08b66c07cbabf0877ad05b8106591bfadc567f6f66b73c88f` |
| `state_weighting.html` | 169,307 | `c702facdc27ce640d2bfd09fccea7bbb19a419f08ee50cb9b51ba60d83fbb3e7` |
| `qa/harness/overview-flow-prototype-smoke.mjs` | 9,624 | `10f350180331d406a26064320937176cbdc3423cdf469c2181cdd79e14e67609` |

## Verify and restore for historical review

Run the following Python code in the existing `irt` environment. It verifies the
archive and every original file, then extracts them into a new directory beside
the ZIP. It refuses an existing destination and leaves the checkout untouched.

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
archive = archive_root / "CHG-0876_44b8689_20261115.zip"
expected = "db210cc607fbcefc8a1b714c9784da7c6cd4faabcbc3b1016f16d60c5572cbb9"
if hashlib.sha256(archive.read_bytes()).hexdigest() != expected:
    raise ValueError("Archive SHA-256 mismatch")
with zipfile.ZipFile(archive) as bundle:
    manifest = json.loads(bundle.read("CHG-0876_manifest.json"))
    for entry in manifest["files"]:
        data = bundle.read(entry["path"])
        if len(data) != entry["bytes"] or hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise ValueError(f"Archived file mismatch: {entry['path']}")
    destination = archive.with_suffix("")
    destination.mkdir(exist_ok=False)
    bundle.extractall(destination)
print(f"Verified originals restored to {destination}")
```

Open the restored HTML files directly for historical review. The restored browser
script requires Playwright and accepts the restored Overview HTML path and an
output directory as its two arguments. Its selectors describe the archived
Overview, rather than the retained target prototype or the current dashboard.

## RRCI and frozen CDF ruler archive (CHG-0882)

`D:/projects/irt_cleanup_archive/CHG-0882_5c1cfb1_20261121.zip` contains 43
files at their original checkout-relative paths. The ZIP includes the local
RRCI study, Heat Risk pilot tables and maps, the target prototype, and the
banding and weight-sensitivity assets.

SHA-256 `f36143473351968fb54948c52d7e1c8a3aba5b99f71379a9155571309ac89604`

To recover the files, verify the ZIP hash and the per-file sizes and SHA-256
checksums in `CHG-0882_manifest.json`. Extract to a new review directory.
The original RRCI map was an external input to the study's map builder.
Historical Glance and ruler code remain in Git at `fc4f1e1^` and `b3165ca^`,
respectively.
