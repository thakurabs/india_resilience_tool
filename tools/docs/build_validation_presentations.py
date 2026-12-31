"""Present committed historical validation plots with readable panels and annotations.

The original PNGs remain unchanged. SVG viewports enlarge their plotted content;
no climate inputs are read and no numerical results are recomputed.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import struct
from pathlib import Path
from xml.sax.saxutils import escape

REPO_ROOT = Path(__file__).resolve().parents[2]
SOURCE_DIR = REPO_ROOT / "docs/figures/technical_note"
OUTPUT_DIR = REPO_ROOT / "docs/figures/technical_guidance_note"
TAYLOR_SOURCE = "FIG-V1V2V3_taylor.png"
RAIN_SOURCE = "FIG-V5_rx1day_adilabad.png"
SOURCE_HASHES = {
    TAYLOR_SOURCE: "3c81b719adbc11484d23727b5d16778b3f7fbf364baa5a30e2a04f3ec1f8e9ac",
    RAIN_SOURCE: "d9ec8917d3f7db2730b4ba31efeabb8df74e7e7071a5ebd4490396ada0ccd120",
}

# Exact model key from the committed plot and its notebook's sorted model list.
# KACE-1-0-G was absent from this historical run (360-day date slicing failed).
MODEL_KEY = (
    ("ACCESS-CM2", "#1f77b4"), ("ACCESS-ESM1-5", "#aec7e8"),
    ("BCC-CSM2-MR", "#ff7f0e"), ("CMCC-CM2-SR5", "#ffbb78"),
    ("CMCC-ESM2", "#2ca02c"), ("CanESM5", "#98df8a"),
    ("EC-Earth3", "#d62728"), ("EC-Earth3-Veg-LR", "#ff9896"),
    ("GFDL-CM4", "#9467bd"), ("GFDL-ESM4", "#c5b0d5"),
    ("IITM-ESM", "#8c564b"), ("INM-CM4-8", "#c49c94"),
    ("INM-CM5-0", "#e377c2"), ("IPSL-CM6A-LR", "#f7b6d2"),
    ("KIOST-ESM", "#7f7f7f"), ("MIROC6", "#c7c7c7"),
    ("MPI-ESM1-2-HR", "#bcbd22"), ("MPI-ESM1-2-LR", "#dbdb8d"),
    ("MRI-ESM2-0", "#17becf"), ("NESM3", "#9edae5"),
    ("NorESM2-LM", "#393b79"), ("NorESM2-MM", "#5254a3"),
    ("TaiESM1", "#6b6ecf"),
)


def _text(x: float, y: float, value: str, *, size: int = 20) -> str:
    return f'<text x="{x}" y="{y}" font-size="{size}">{escape(value)}</text>'


def _source_image(filename: str, expected_size: tuple[int, int]) -> tuple[str, str]:
    payload = (SOURCE_DIR / filename).read_bytes()
    if hashlib.sha256(payload).hexdigest() != SOURCE_HASHES[filename]:
        raise ValueError(f"{filename}: source changed; review the model key and annotations before rebuilding")
    if payload[:8] != b"\x89PNG\r\n\x1a\n" or struct.unpack(">II", payload[16:24]) != expected_size:
        raise ValueError(f"{filename}: source dimensions changed; review viewport boundaries before rebuilding")
    encoded = base64.b64encode(payload).decode("ascii")
    width, height = expected_size
    image = f'<image id="historical-source" width="{width}" height="{height}" href="data:image/png;base64,{encoded}"/>'
    metadata = escape(json.dumps({"source": filename, "source_sha256": hashlib.sha256(payload).hexdigest(), "plotted_values": "unchanged"}, sort_keys=True))
    return image, metadata


def _wrap(body: str, image: str, metadata: str, title: str, height: int) -> str:
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="1200" height="{height}" viewBox="0 0 1200 {height}" '
        'role="img" aria-labelledby="title desc" data-validation-presentation="historical">'
        f'<title id="title">{escape(title)}</title><desc id="desc">Historical diagnostic; original plotted data preserved.</desc>'
        f'<metadata>{metadata}</metadata><style>text{{font-family:Arial,Helvetica,sans-serif;fill:#1f2933}}</style>'
        f'<defs>{image}</defs><rect width="1200" height="{height}" fill="white"/>{body}</svg>\n'
    )


def build_presentations() -> dict[str, str]:
    """Return three enlarged Taylor panels and one annotated rainfall presentation."""
    image, metadata = _source_image(TAYLOR_SOURCE, (2580, 1037))
    outputs: dict[str, str] = {}
    panels = (
        ("fig_validation_tas_era5.svg", 0, 760, "Temperature versus ERA5"),
        ("fig_validation_pr_era5.svg", 925, 760, "Precipitation versus ERA5"),
        ("fig_validation_pr_imd.svg", 1850, 730, "Precipitation versus IMD"),
    )
    for filename, crop_x, crop_width, title in panels:
        body = f'<svg x="20" y="20" width="850" height="956" viewBox="{crop_x} 0 {crop_width} 855" data-plot-viewport="{crop_x},0,{crop_width},855"><use href="#historical-source"/></svg>'
        body += _text(900, 70, "Model key (23 plotted)", size=22)
        for i, (model, color) in enumerate(MODEL_KEY):
            y = 108 + i * 30
            body += f'<circle cx="910" cy="{y - 6}" r="6" fill="{color}" stroke="#333"/>'
            body += _text(930, y, model, size=18)
        for i, line in enumerate(("Star: reference series", "Dashed arcs: centred", "RMS difference", "KACE-1-0-G not plotted")):
            body += _text(900, 835 + i * 27, line, size=18)
        body += _text(35, 1020, "Radius: standard deviation in physical units. Angle: date-paired correlation.")
        body += _text(35, 1060, "1980–1985 daily area-mean series; shared seasonality is not weather-prediction skill.")
        outputs[filename] = _wrap(body, image, metadata, title, 1100)

    image, metadata = _source_image(RAIN_SOURCE, (1667, 707))
    body = _text(35, 35, "Mean annual maximum of district-mean daily rainfall", size=28)
    body += _text(35, 72, "Adilabad, 1980–1985 • historical diagnostic", size=23)
    # Crop only the old title. Mask and replace the two incorrect 24-model labels.
    body += '<svg x="0" y="100" width="1200" height="477" viewBox="0 45 1667 662"><use href="#historical-source"/>'
    body += '<rect x="1467" y="100" width="176" height="27" fill="white"/>'
    body += _text(1476, 120, "Plotted-model mean", size=17)
    body += '<rect x="905" y="235" width="410" height="32" fill="white"/>'
    body += _text(912, 260, "Plotted-model mean ≈46 mm/day", size=20)
    body += '</svg>'
    body += _text(35, 612, "Order: spatial mean of daily rainfall → annual maximum → mean across six years.")
    body += _text(35, 646, "23 models plotted. This historical calculation differs from current grid-first Rx1day.")
    outputs["fig_validation_rx1day_adilabad.svg"] = _wrap(body, image, metadata, "Historical Adilabad rainfall diagnostic", 680)
    return outputs


def main() -> None:
    """Write deterministic SVG presentations, or validate them without writing."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Validate sources and report outputs without writing.")
    args = parser.parse_args()
    for filename, svg in build_presentations().items():
        if not args.dry_run:
            (OUTPUT_DIR / filename).write_text(svg, encoding="utf-8", newline="\n")
        print(f"{filename}: {len(svg.encode('utf-8')):,} bytes")


if __name__ == "__main__":
    main()
