"""Retrieve selected official DeltaDTM v1.1 ZIP members using bounded HTTP ranges.

No Earth Engine account or continental download is required. A server ignoring
Range requests is rejected before reading its response body. Native source
tiles remain in the explicitly selected directory with a provenance receipt.
"""

from __future__ import annotations

import argparse
import io
from pathlib import Path
import re
import urllib.request
import zipfile
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from rasterio.io import DatasetReader

from tools.coastal import pipeline

BASE = "https://data.4tu.nl/file/1da2e70f-6c4d-4b03-86bd-b53e789cc629/"
ARCHIVES = {
    "terrain": (BASE + "672eba4c-1334-44c6-8119-8879ded25912", 17279481550),
    "mask": (BASE + "bfe0fbc1-fdf3-40d0-a62c-adc58bfd9478", 428178062),
}


def vertical_reference(dataset: DatasetReader) -> dict:
    """Require the official product identity; distinguish embedded from documented datum."""
    from pyproj import CRS

    code = CRS(dataset.crs).to_epsg()
    tags = dataset.tags()
    if code == 9518:
        return {
            "vertical_reference": "EGM2008",
            "reference_evidence": "embedded EPSG:9518",
        }
    if (
        code == 4326
        and tags.get("TIFFTAG_DOCUMENTNAME", "").startswith("DeltaDTM v1.1")
        and "10.4121/21997565" in tags["TIFFTAG_DOCUMENTNAME"]
    ):
        return {
            "vertical_reference": "EGM2008",
            "reference_evidence": "provider README declares EGM2008; native tile embeds only EPSG:4326",
            "reference_url": BASE + "71c77b5f-b340-4fdb-a1b1-1d255b8ddb0f",
            "qualification": "Provider-declared vertical reference is not a locally measured datum tie.",
        }
    raise ValueError(
        "Expected official DeltaDTM identity and embedded or provider-documented EGM2008 reference"
    )


class RangeReader(io.RawIOBase):
    """Read a remote immutable ZIP with strict range validation and a byte budget."""

    def __init__(self, url: str, size: int, budget: int = 64 * 1024**2):
        super().__init__()
        if not url.startswith("https://") or size <= 0 or budget <= 0:
            raise ValueError("HTTPS URL and positive size/budget required")
        self.url, self.size, self.budget = url, size, budget
        self.position, self.transferred = 0, 0
        self.etag: str | None = None

    def seekable(self) -> bool:
        return True

    def readable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.position

    def seek(self, offset: int, whence: int = 0) -> int:
        bases = {0: 0, 1: self.position, 2: self.size}
        if whence not in bases or bases[whence] + offset < 0:
            raise ValueError("Invalid seek")
        self.position = bases[whence] + offset
        return self.position

    def read(self, size: int = -1) -> bytes:
        length = max(0, self.size - self.position)
        if size >= 0:
            length = min(length, size)
        if not length:
            return b""
        if length > self.budget - self.transferred:
            raise ValueError("Remote ZIP byte budget exceeded")
        start, stop = self.position, self.position + length - 1
        headers = {"Range": f"bytes={start}-{stop}", "Accept-Encoding": "identity"}
        if self.etag:
            headers["If-Match"] = self.etag
        request = urllib.request.Request(self.url, headers=headers)
        with urllib.request.urlopen(request, timeout=30) as response:
            expected = f"bytes {start}-{stop}/{self.size}"
            if (
                response.status != 206
                or response.headers.get("Content-Range") != expected
            ):
                raise ValueError("Server did not honor the exact ZIP byte range")
            etag = response.headers.get("ETag")
            if self.etag and etag != self.etag:
                raise ValueError("Remote archive changed during retrieval")
            self.etag = etag
            data = response.read(length + 1)
        if len(data) != length:
            raise ValueError("Truncated or oversized ZIP range response")
        self.position += length
        self.transferred += length
        return data


def extract_tile(reader: RangeReader, tile: str, output: Path) -> dict:
    """Extract one unambiguous matching tile, validating ZIP CRC and size bounds."""
    if not re.fullmatch(r"[NS]\d{2}[EW]\d{3}", tile):
        raise ValueError("Expected a tile ID such as N20E086")
    if output.exists():
        raise FileExistsError(output)
    with zipfile.ZipFile(reader) as archive:
        matches = [
            i
            for i in archive.infolist()
            if re.search(rf"_{tile}(?:_[A-Za-z]+)?\.tif$", i.filename, re.I)
        ]
        if len(matches) != 1:
            raise ValueError(
                f"Expected one {tile} member, found {[i.filename for i in matches]}"
            )
        member = matches[0]
        if member.file_size > 128 * 1024**2 or member.compress_size > reader.budget:
            raise ValueError(
                f"Tile exceeds extraction budget: {member.filename}, uncompressed={member.file_size}, compressed={member.compress_size}"
            )
        data = archive.read(
            member
        )  # zipfile checks CRC; no archive paths are extracted.
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("xb") as stream:
        stream.write(data)
    return {
        "archive_url": reader.url,
        "archive_bytes": reader.size,
        "etag": reader.etag,
        "bytes_transferred": reader.transferred,
        "member": member.filename,
        "member_crc32": f"{member.CRC:08x}",
        "path": str(output.resolve()),
        "sha256": pipeline.digest(output),
    }


def fetch(directory: Path, tile: str) -> Path:
    """Download the official terrain/mask pair and record inspected native metadata."""
    import rasterio

    if directory.exists():
        raise FileExistsError(directory)
    directory.mkdir(parents=True)
    records = {}
    for key, (url, size) in ARCHIVES.items():
        target = directory / f"{key}_{tile}.tif"
        record = extract_tile(RangeReader(url, size), tile, target)
        with rasterio.open(target) as d:
            record.update(
                crs=d.crs.to_string(),
                shape=[d.height, d.width],
                bounds=list(d.bounds),
                nodata=d.nodata,
                tags=d.tags(),
            )
            if key == "terrain":
                record.update(vertical_reference(d))
        records[key] = record
    pipeline.save_json(
        directory / "retrieval.json",
        {
            "change_id": "CHG-0805",
            "doi": "10.4121/21997565.v4",
            "product_version": "1.1",
            "license": "CC BY 4.0",
            "tile": tile,
            "reference": "EGM2008, mask 255 is clipped at 30 m; water classes excluded",
            "records": records,
            "scientifically_validated": False,
        },
    )
    return directory


def main() -> None:
    """Download only the named terrain/mask tile into a new directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--tile", default="N20E086")
    args = parser.parse_args()
    print(fetch(args.directory.resolve(), args.tile))


if __name__ == "__main__":
    main()
