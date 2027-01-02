"""
Compute module for the India Resilience Tool (IRT).

This module provides adapters and utilities for computing climate indices,
including integration with external packages like `climate-indices`.

Author: Abu Bakar Siddiqui Thakur
Email: absthakur@resilience.org.in
"""

from __future__ import annotations

from importlib import import_module
from typing import Any

__all__ = [
    "compute_spi_climate_indices",
    "compute_spi_for_unit",
    "SPIResult",
    "Distribution",
]


def __getattr__(name: str) -> Any:
    """Load the SPI adapter only when one of its names is used (CHG-1355, review S6).

    It pulls in SciPy statistics and xarray (2.1 s); importing a submodule such as ``compute.daily_climate``, which the
    assistant does, no longer loads them.
    """
    if name in __all__:
        return getattr(import_module(".spi_adapter", __name__), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")