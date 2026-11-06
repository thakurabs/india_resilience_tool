"""Acquire bounded native inputs for the Paradip domain-expansion diagnostic.

Raster reads use strict budgeted HTTP ranges. GEBCO uses coordinate-constrained
DAP reads. DTU21 uses a loopback byte-range relay to enforce the same transfer
budget for netCDF-C. No global dataset is downloaded or vertically transformed.
"""

from __future__ import annotations

import argparse
import io
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import re
import threading
import urllib.request
from typing import TYPE_CHECKING

import numpy as np
import rasterio
from rasterio.windows import from_bounds, Window

from tools.coastal import pipeline
from tools.coastal.deltadtm import RangeReader

if TYPE_CHECKING:  # netCDF4 is imported lazily; the irt env has no netCDF4 (CHG-0812)
    import netCDF4

RASTERS = {
    "terrain": "https://s3.opengeohub.org/global/dtm/v1.2/gedtm_rf_m_30m_s_20060101_20151231_go_epsg.4326.3855_v1.2.tif",
    "terrain_mask": "https://s3.opengeohub.org/global/dtm/v1.2/gedtm_mask_c_30m_s_20060101_20151231_go_epsg.4326.3855_v1.2.tif",
    "worldcover": "https://esa-worldcover.s3.eu-central-1.amazonaws.com/v200/2021/map/ESA_WorldCover_10m_2021_v200_N18E084_Map.tif",
    "geoid": "https://cdn.proj.org/us_nga_egm08_25.tif",
}
DTU = "https://ndownloader.figshare.com/files/53106539"
GEBCO = "https://dap.ceda.ac.uk/thredds/dodsC/bodc/gebco/global/gebco_2026/"


def validate_bounds(bounds: list[float]) -> None:
    """Require a finite bounded window near Paradip; reject global acquisition."""
    if len(bounds) != 4 or not np.isfinite(bounds).all():
        raise ValueError("Four finite WGS84 bounds required")
    west, south, east, north = bounds
    if not (
        86 < west < east < 87
        and 20 < south < north < 21
        and east - west <= 0.6
        and north - south <= 0.6
    ):
        raise ValueError(
            "Acquisition must be a <=0.6 degree window inside the Paradip tile"
        )


def remote_reader(url: str) -> RangeReader:
    """Discover size with a one-byte range; reject non-range servers immediately."""
    request = urllib.request.Request(
        url, headers={"Range": "bytes=0-0", "Accept-Encoding": "identity"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        match = re.fullmatch(
            r"bytes 0-0/(\d+)", response.headers.get("Content-Range", "")
        )
        if response.status != 206 or match is None:
            raise ValueError("Source does not support strict bounded ranges")
        if len(response.read(2)) != 1:
            raise ValueError("Invalid one-byte source response")
        reader = RangeReader(url, int(match[1]))
        reader.etag = response.headers.get("ETag")
    return reader


class CachedRasterReader(io.RawIOBase):
    """Share aligned 64 KiB pages across GDAL seeks without repeating HTTP reads."""

    def __init__(self, source: RangeReader, cache: dict[int, bytes]):
        super().__init__()
        self.source, self.cache, self.position = source, cache, 0
        self.size = source.size

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self.position

    def seek(self, offset: int, whence: int = 0) -> int:
        bases = {0: 0, 1: self.position, 2: self.size}
        if whence not in bases or bases[whence] + offset < 0:
            raise ValueError("Invalid cached raster seek")
        self.position = bases[whence] + offset
        return self.position

    def read(self, size: int = -1) -> bytes:
        length = max(0, self.size - self.position)
        if size >= 0:
            length = min(length, size)
        if length > self.source.budget:
            raise ValueError("Raster read exceeds transfer budget")
        pieces = []
        while length:
            page = self.position // 65536 * 65536
            if page not in self.cache:
                self.source.seek(page)
                self.cache[page] = self.source.read(min(65536, self.size - page))
            data = self.cache[page]
            offset = self.position - page
            count = min(length, len(data) - offset)
            pieces.append(data[offset : offset + count])
            self.position += count
            length -= count
        return b"".join(pieces)


def crop_raster(
    url: str, bounds: list[float], target: Path, validator=validate_bounds
) -> dict:
    """Read a native window and interpolation halo, preserving masks/metadata.

    ``validator`` checks the requested bounds; the default restricts reads to the
    Paradip tile. The national run (CHG-0812) passes its own coastal-window check.
    """
    validator(bounds)
    reader = remote_reader(url)
    cache = {}

    def opener(path: str, mode: str = "rb") -> CachedRasterReader:
        if path != url:
            raise FileNotFoundError(path)
        if mode not in ("r", "rb"):
            raise ValueError("Read-only raster opener required")
        return CachedRasterReader(reader, cache)

    if target.exists():
        raise FileExistsError(target)
    with rasterio.Env(
        GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR",
        GDAL_PAM_ENABLED="NO",
        GDAL_TIFF_INTERNAL_MASK=True,
    ):
        with rasterio.open(url, opener=opener) as src:
            raw = from_bounds(*bounds, src.transform)
            left, top = int(np.floor(raw.col_off)) - 1, int(np.floor(raw.row_off)) - 1
            right = int(np.ceil(raw.col_off + raw.width)) + 1
            bottom = int(np.ceil(raw.row_off + raw.height)) + 1
            if left < 0 or top < 0 or right > src.width or bottom > src.height:
                raise ValueError("Source does not cover acquisition window and halo")
            win = Window(left, top, right - left, bottom - top)
            values = src.read(1, window=win, masked=True)
            profile = {
                **src.profile,
                "height": values.shape[0],
                "width": values.shape[1],
                "transform": src.window_transform(win),
                "driver": "GTiff",
                "compress": "deflate",
            }
            with rasterio.open(target, "w", **profile) as dst:
                dst.write(values.filled(src.nodata if src.nodata is not None else 0), 1)
                dst.write_mask((~np.ma.getmaskarray(values)).astype("uint8") * 255)
                dst.update_tags(**src.tags())
                dst.update_tags(1, **src.tags(1))
                if src.units[0]:
                    dst.set_band_unit(1, src.units[0])
            record = {
                "source_url": url,
                "source_bytes": reader.size,
                "etag": reader.etag,
                "source_crs": str(src.crs),
                "source_shape": list(src.shape),
                "crop_bounds": list(rasterio.windows.bounds(win, src.transform)),
                "shape": list(values.shape),
                "range_bytes_received": reader.transferred,
                "vertical_transformation_applied": False,
            }
    return {**record, "path": str(target.resolve()), "sha256": pipeline.digest(target)}


def subset_netcdf(
    ds: netCDF4.Dataset, key: str, bounds: list[float], target: Path
) -> dict:
    """Copy only the requested coordinate window; decode packing exactly once."""
    import netCDF4  # noqa: F811 -- runtime import for writing the subset

    validate_bounds(bounds)
    lat, lon = np.asarray(ds["lat"][:]), np.asarray(ds["lon"][:])
    west, south, east, north = bounds
    rows = np.flatnonzero((lat >= south) & (lat <= north))
    cols = np.flatnonzero((lon >= west) & (lon <= east))
    if not len(rows) or not len(cols):
        raise ValueError("No native coordinate coverage")
    var = ds[key]
    slices = {"lat": slice(rows[0], rows[-1] + 1), "lon": slice(cols[0], cols[-1] + 1)}
    values = var[tuple(slices[d] for d in var.dimensions)]
    if np.ma.getmaskarray(values).any() or not np.isfinite(values).all():
        raise ValueError(
            "Missing/nonfinite native NetCDF values in domain source window"
        )
    if target.exists():
        raise FileExistsError(target)
    with netCDF4.Dataset(target, "w") as out:
        for dim in var.dimensions:
            data = ds[dim][slices[dim]]
            out.createDimension(dim, len(data))
            out.createVariable(dim, "f8", (dim,))[:] = data
        dest = out.createVariable(key, "f8", var.dimensions)
        dest[:] = values
        dest.setncatts(
            {
                k: var.getncattr(k)
                for k in var.ncattrs()
                if k not in ("_FillValue", "scale_factor", "add_offset")
            }
        )
        out.setncatts(
            {k: ds.getncattr(k) for k in ds.ncattrs() if k != "_NCProperties"}
        )
        out.domain_processing = "Native coordinate subset; source packing decoded once; no vertical transformation"
    return {
        "path": str(target.resolve()),
        "sha256": pipeline.digest(target),
        "variable": key,
        "shape": list(values.shape),
        "dimensions": list(var.dimensions),
        "vertical_transformation_applied": False,
    }


def dtu_window(bounds: list[float], target: Path) -> dict:
    """Enforce a transfer ceiling through a local range relay for the source NetCDF."""
    import netCDF4

    reader = remote_reader(DTU)
    lock = threading.Lock()
    errors = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args) -> None:
            pass

        def do_HEAD(self) -> None:
            self.send_response(200)
            self.send_header("Content-Length", str(reader.size))
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self) -> None:
            match = re.fullmatch(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
            if match is None:
                self.send_error(400, "Range required")
                return
            start, end = int(match[1]), int(match[2]) if match[2] else reader.size - 1
            try:
                with lock:
                    reader.seek(start)
                    data = reader.read(end - start + 1)
                self.send_response(206)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Content-Range", f"bytes {start}-{end}/{reader.size}")
                self.end_headers()
                self.wfile.write(data)
            except Exception as error:
                errors.append(str(error))
                self.send_error(502, "Bounded source read failed")

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with netCDF4.Dataset(
            f"http://127.0.0.1:{server.server_port}/dtu.nc#mode=bytes"
        ) as ds:
            result = subset_netcdf(ds, "mean_sea_surf_sol2", bounds, target)
        if errors:
            raise ValueError(f"DTU source relay errors: {errors}")
        return {
            **result,
            "source_url": DTU,
            "source_bytes": reader.size,
            "etag": reader.etag,
            "range_bytes_received": reader.transferred,
        }
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def acquire(directory: Path, bounds: list[float]) -> Path:
    """Acquire each source sequentially, recording progress for a new directory."""
    import netCDF4  # noqa: F811

    validate_bounds(bounds)
    if directory.exists():
        raise FileExistsError(directory)
    directory.mkdir(parents=True)
    records = {}
    for name, url in RASTERS.items():
        print(f"Retrieving {name}", flush=True)
        records[name] = crop_raster(url, bounds, directory / f"{name}.tif")
        pipeline.save_json(directory / "progress.json", records)
    for name, relative, key in (
        ("bathymetry", "ice_surface_elevation/netcdf/GEBCO_2026.nc", "elevation"),
        ("bathymetry_tid", "type_identifier_grid/netcdf/gebco_2026_tid.nc", "tid"),
    ):
        print(f"Retrieving {name}", flush=True)
        url = GEBCO + relative
        with netCDF4.Dataset(url) as ds:
            records[name] = {
                **subset_netcdf(ds, key, bounds, directory / f"{name}.nc"),
                "source_url": url,
            }
        pipeline.save_json(directory / "progress.json", records)
    print("Retrieving mean sea surface", flush=True)
    records["mss"] = dtu_window(bounds, directory / "mss.nc")
    pipeline.save_json(
        directory / "native_sources.json",
        {
            "change_id": "CHG-0807",
            "bounds_wgs84": bounds,
            "records": records,
            "scientifically_validated": False,
            "qualification": "Same native products as parent, expanded coverage only; inherited datum/bathymetry/terrain uncertainty unchanged.",
        },
    )
    return directory


def main() -> None:
    """Download only a bounded native window into a new directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument(
        "--bounds", type=float, nargs=4, default=[86.43, 20.06, 86.87, 20.48]
    )
    args = parser.parse_args()
    print(acquire(args.directory.resolve(), args.bounds))


if __name__ == "__main__":
    main()
