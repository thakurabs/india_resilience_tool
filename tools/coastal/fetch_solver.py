"""Fetch the pinned official Linux AMD64 SFINCS CPU image without Docker.

Downloads ~212 MB into a NEW local directory; extracts application and shared
library files only, without root privileges. All OCI layers and the executable
are SHA-256 checked. Requires Python >=3.11.8 (tarfile data filter).
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import platform
import tarfile
import urllib.request

REPOSITORY = "deltares/sfincs-cpu"
TAG = "sfincs-v2.3.0-mt-Faber-Release"
CONFIG_DIGEST = (
    "sha256:ca0f84f140ba3dee26d0d83f52823ff544212f214f84996ab6218da629e1202c"
)
LAYERS = [
    "sha256:7e49dc6156b0b532730614d83a65ae5e7ce61e966b0498703d333b4d03505e4f",
    "sha256:52477c9daaa599507ca0f6ddd4a9e0d49a26567658deac08ab163f80a97dbafa",
    "sha256:73f8d9ae5ef4433d472de4cc4c15752a36f3e41a56aabb9a9594d0a19506bc90",
    "sha256:0177d6993a6e8c8bcd5e67d8c3127402903e6f12924bed455503e84e5478b999",
]
EXECUTABLE_SHA256 = "7919d50399900fba8358cdf52f3ddd163309eb796953beb72437ae125a5ef850"


def fetch(directory: Path) -> Path:
    """Download verified layers and return a locally runnable official executable."""
    if platform.system() != "Linux" or platform.machine() not in ("x86_64", "AMD64"):
        raise ValueError(
            "This pinned bootstrap supports Linux AMD64 only; use WSL2 on Windows"
        )
    directory = directory.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    url = f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{REPOSITORY}:pull"
    with urllib.request.urlopen(url, timeout=120) as response:
        token = json.load(response)["token"]

    def request(path: str):
        return urllib.request.urlopen(
            urllib.request.Request(
                f"https://registry-1.docker.io/v2/{REPOSITORY}/{path}",
                headers={
                    "Authorization": "Bearer " + token,
                    "Accept": "application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.v2+json",
                },
            ),
            timeout=120,
        )

    with request("manifests/" + TAG) as response:
        manifest = json.load(response)
    if "manifests" in manifest:
        target = next(
            m["digest"]
            for m in manifest["manifests"]
            if m["platform"]["architecture"] == "amd64"
            and m["platform"]["os"] == "linux"
        )
        with request("manifests/" + target) as response:
            manifest = json.load(response)
    if (
        manifest["config"]["digest"] != CONFIG_DIGEST
        or [layer["digest"] for layer in manifest["layers"]] != LAYERS
    ):
        raise ValueError("Official image tag changed: refusing unpinned contents")
    for index, expected in enumerate(LAYERS):
        archive = directory / f"layer-{index}.tar.gz"
        h = hashlib.sha256()
        print(
            f"Downloading verified solver layer {index + 1}/{len(LAYERS)}", flush=True
        )
        with request("blobs/" + expected) as response, archive.open("wb") as stream:
            while chunk := response.read(1024 * 1024):
                h.update(chunk)
                stream.write(chunk)
        if "sha256:" + h.hexdigest() != expected:
            raise ValueError(f"OCI layer checksum failed: {archive}")
        with tarfile.open(archive) as tar:
            for member in tar:
                selected = member.name.startswith(
                    ("usr/local/", "usr/lib/x86_64-linux-gnu/", "lib/x86_64-linux-gnu/")
                )
                safe_link = (
                    member.issym() and Path(member.linkname).name == member.linkname
                )
                if selected and (member.isfile() or member.isdir() or safe_link):
                    tar.extract(member, directory, filter="data")
        archive.unlink()
    executable = directory / "usr/local/bin/sfincs"
    if hashlib.sha256(executable.read_bytes()).hexdigest() != EXECUTABLE_SHA256:
        raise ValueError("Extracted executable checksum failed")
    (directory / "image-provenance.json").write_text(
        json.dumps(
            {
                "repository": REPOSITORY,
                "tag": TAG,
                "image_config": CONFIG_DIGEST,
                "layers": LAYERS,
                "executable_sha256": EXECUTABLE_SHA256,
            },
            indent=2,
        )
        + "\n"
    )
    print(f"export IRT_SFINCS_EXECUTABLE={executable}")
    print(
        f"export IRT_SFINCS_LOADER={directory}/usr/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2"
    )
    print(
        f"export IRT_SFINCS_LIBRARY_PATH={directory}/usr/lib/x86_64-linux-gnu:{directory}/usr/local/lib:{directory}/lib/x86_64-linux-gnu"
    )
    return executable


def main() -> None:
    """Download the official solver into an explicitly supplied new directory."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    fetch(parser.parse_args().directory)


if __name__ == "__main__":
    main()
