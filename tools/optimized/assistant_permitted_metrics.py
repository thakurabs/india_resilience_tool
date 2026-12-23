"""Check Ask IRT's permitted-metric list against a published-tool data delivery (CHG-1013).

Read-only: lists the metric folders in a delivery's ``processed_optimised/metrics`` and
compares them with ``india_resilience_tool.assistant.permitted_metrics.PERMITTED_METRICS``.
Nothing is written. To update the list, edit that module by hand; ``--print`` emits the
delivery's slugs in the module's format.

Usage:
    python -m tools.optimized.assistant_permitted_metrics
    python -m tools.optimized.assistant_permitted_metrics --delivery-root D:/irt_data/shared_data_20261029/processed_optimised
    python -m tools.optimized.assistant_permitted_metrics --print

Exit status 0 when the lists match, 1 when they differ, 2 when the delivery cannot be read.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from india_resilience_tool.assistant.permitted_metrics import PERMITTED_METRICS, SOURCE_DELIVERY


def delivery_metrics(delivery_root: Path) -> set[str]:
    """Metric slugs published in a delivery (one folder per metric).

    Raises:
        FileNotFoundError: if ``<delivery_root>/metrics`` does not exist.
    """
    metrics = Path(delivery_root) / "metrics"
    if not metrics.is_dir():
        raise FileNotFoundError(f"No metrics folder at {metrics}")
    return {path.name for path in metrics.iterdir() if path.is_dir()}


def compare(delivered: set[str], permitted: frozenset[str] = PERMITTED_METRICS) -> tuple[list[str], list[str]]:
    """Return (in the delivery but not permitted, permitted but not in the delivery)."""
    return sorted(delivered - permitted), sorted(permitted - delivered)


def _default_root() -> Path | None:
    data_dir = os.getenv("IRT_DATA_DIR")
    return Path(data_dir) / SOURCE_DELIVERY / "processed_optimised" if data_dir else None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--delivery-root", type=Path, default=_default_root(),
                        help=f"Delivery processed_optimised folder (default: $IRT_DATA_DIR/{SOURCE_DELIVERY}/"
                             "processed_optimised)")
    parser.add_argument("--print", action="store_true", help="Print the delivery's slugs in the module's format")
    args = parser.parse_args(argv)
    if args.delivery_root is None:
        print("Set IRT_DATA_DIR or pass --delivery-root.", file=sys.stderr)
        return 2
    try:
        delivered = delivery_metrics(args.delivery_root)
    except OSError as exc:
        print(f"Cannot read the delivery: {exc}", file=sys.stderr)
        return 2
    if args.print:
        print("\n".join(f'    "{slug}",' for slug in sorted(delivered)))
    extra, missing = compare(delivered)
    print(f"{len(delivered)} metrics in {args.delivery_root}; {len(PERMITTED_METRICS)} permitted.")
    for label, slugs in (("In the delivery, not permitted", extra), ("Permitted, not in the delivery", missing)):
        if slugs:
            print(f"{label}: {', '.join(slugs)}")
    return 0 if not extra and not missing else 1


if __name__ == "__main__":
    sys.exit(main())
