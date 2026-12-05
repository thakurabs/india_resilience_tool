"""Tests for the generated Technical Guidance Note SVG figures."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType
from xml.etree import ElementTree as ET

import pytest


GENERATOR_PATH = Path("docs/figures/technical_guidance_note/generate_essential_figures.py")
BANNED_VISIBLE_CHROME = (
    "FIG-",
    "Source:",
    "Scope caveat",
    "Important limitation",
    "Figure note",
    "Method note",
    "District B callout",
)


def _load_generator() -> ModuleType:
    spec = importlib.util.spec_from_file_location("technical_guidance_figure_generator", GENERATOR_PATH)
    if spec is None or spec.loader is None:
        raise AssertionError(f"Could not load {GENERATOR_PATH}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _visible_text_nodes(root: ET.Element) -> list[ET.Element]:
    return [node for node in root.iter() if _local_name(node.tag) == "text"]


def _math_label_groups(root: ET.Element) -> list[ET.Element]:
    return [
        node
        for node in root.iter()
        if _local_name(node.tag) == "g"
        and "math-label" in node.attrib.get("class", "").split()
        and node.attrib.get("data-math-tex")
    ]


def _view_box(root: ET.Element) -> tuple[float, float, float, float]:
    return tuple(float(part) for part in root.attrib["viewBox"].split())  # type: ignore[return-value]


def _background_rect(root: ET.Element) -> ET.Element:
    backgrounds = [
        node
        for node in root.iter()
        if _local_name(node.tag) == "rect" and node.attrib.get("data-bg") == "canvas"
    ]
    assert len(backgrounds) == 1
    return backgrounds[0]


def test_grid_first_series_legends_do_not_overlap() -> None:
    """Chart legends and tile-row labels remain separate and readable."""
    generator = _load_generator()
    root = ET.fromstring(generator.figure_09())
    labels = [node for node in _visible_text_nodes(root) if "".join(node.itertext()) in {"City cell", "Valley cell"}]
    assert {"".join(node.itertext()) for node in labels} == {"City cell", "Valley cell"}
    for index, node in enumerate(labels):
        bounds = generator._text_bounds(node)
        for other in labels[index + 1:]:
            other_bounds = generator._text_bounds(other)
            assert (bounds.right <= other_bounds.left or other_bounds.right <= bounds.left
                    or bounds.bottom <= other_bounds.top or other_bounds.bottom <= bounds.top)


def test_overlap_table_matches_geometry_and_displayed_arithmetic() -> None:
    """Displayed areas, products and totals reproduce the polygon calculation."""
    generator = _load_generator()
    root = ET.fromstring(generator.figure_10())
    outline = next(node for node in root.iter() if node.attrib.get("data-boundary") == "block")
    polygon = generator._parse_points(outline.attrib["points"])
    cells = {node.attrib["data-cell"]: node for node in root.iter() if "data-area-km2" in node.attrib}
    rows = [node for node in root.iter() if "data-row" in node.attrib]
    assert set(cells) == {node.attrib["data-row"] for node in rows} == {"A", "B", "C", "D"}
    total_area = total_contribution = 0.0
    for row in rows:
        cell = cells[row.attrib["data-row"]]
        x, y, width, height = (float(cell.attrib[key]) for key in ("x", "y", "width", "height"))
        overlap = generator._clip_poly_to_rect(polygon, x, y, x + width, y + height)
        area = generator._shoelace_area(overlap) / (width * height) * float(cell.attrib["data-area-km2"])
        assert area == pytest.approx(float(row.attrib["data-overlap-km2"]))
        entries = ["".join(node.itertext()) for node in _visible_text_nodes(row)]
        displayed_value, displayed_area, displayed_product = (float(value.replace(",", "")) for value in entries[1:])
        assert displayed_area == pytest.approx(area)
        assert displayed_value * displayed_area == pytest.approx(displayed_product)
        total_area += displayed_area
        total_contribution += displayed_product
    assert total_area == 1350
    assert total_contribution == 67500
    assert total_contribution / total_area == 50
    all_text = {"".join(node.itertext()) for node in _visible_text_nodes(root)}
    assert {"1,350", "67,500", "Block average: 50 days/year"} <= all_text


def test_generated_svgs_keep_accessible_metadata_without_visible_chrome() -> None:
    generator = _load_generator()

    for filename, builder in generator.FIGURES.items():
        svg = builder()
        generator.validate(svg, filename)
        root = ET.fromstring(svg)

        assert root.attrib["aria-labelledby"] == "title desc"
        titles = [node for node in root if _local_name(node.tag) == "title"]
        descs = [node for node in root if _local_name(node.tag) == "desc"]
        assert len(titles) == 1
        assert len(descs) == 1
        assert titles[0].attrib.get("id") == "title"
        assert descs[0].attrib.get("id") == "desc"
        assert "".join(titles[0].itertext()).strip()
        assert "".join(descs[0].itertext()).strip()

        visible_text = _visible_text_nodes(root)
        assert not any(node.attrib.get("class") in {"title", "subtitle", "note"} for node in visible_text)
        text_content = "\n".join("".join(node.itertext()) for node in visible_text)
        for banned in BANNED_VISIBLE_CHROME:
            assert banned not in text_content


def test_generated_svgs_are_vertically_cropped_to_visible_content() -> None:
    generator = _load_generator()
    formerly_whitespace_heavy = {
        "fig_02_hazard_exposure_vulnerability_scope.svg",
        "fig_06_bcsd_schematic.svg",
        "fig_18_three_lens_blended_rule.svg",
        "fig_20_district_a_b_lens_example.svg",
    }

    assert len(generator.FIGURES) == 14
    for filename, builder in generator.FIGURES.items():
        root = ET.fromstring(builder())
        _min_x, min_y, _width, height = _view_box(root)
        content_bounds = generator._visible_bounds(root)
        assert content_bounds is not None
        assert float(root.attrib["height"]) == height
        assert height < 760
        if filename in formerly_whitespace_heavy:
            assert min_y > 0

        background = _background_rect(root)
        assert float(background.attrib["y"]) == min_y
        assert float(background.attrib["height"]) == height

        if min_y > 0:
            assert abs(content_bounds.top - min_y - generator.CROP_PADDING_PX) <= 1.0
        bottom_padding = min_y + height - content_bounds.bottom
        assert 0.0 <= bottom_padding <= generator.CROP_PADDING_PX + 1.0


def test_visible_bounds_ignore_generator_background_and_reject_unknown_paths() -> None:
    generator = _load_generator()
    svg = generator.Svg(width=160, height=120).wrap(
        [
            '<rect x="0" y="0" width="160" height="120" fill="white" data-bg="canvas"/>',
            '<rect x="20" y="45" width="50" height="20" fill="white" stroke="#52606d"/>',
        ],
        "Bounds test",
        "Background exclusion test.",
    )
    root = ET.fromstring(svg)
    bounds = generator._visible_bounds(root)

    assert bounds is not None
    assert 40 <= bounds.top <= 45
    assert bounds.bottom <= 70

    with pytest.raises(ValueError, match="Unsupported SVG path command"):
        generator.Svg(width=160, height=120).wrap(
            ['<path d="M 10 10 C 20 20 30 20 40 10" stroke="#52606d" fill="none"/>'],
            "Bad path",
            "Unsupported path test.",
        )


def test_math_labels_emit_svg_metadata_and_visible_fallbacks() -> None:
    generator = _load_generator()
    expected_tex = {
        r"x' = F_{\mathrm{obs}}^{-1}(F_{\mathrm{mod}}(x))",
        r"\bar{v}_i = \frac{\sum_j a_{ij}v_j}{\sum_j a_{ij}}",
        r"\mathrm{SPI} = \Phi^{-1}(H(x))",
        r"S_{\mathrm{abs}}",
        r"S_{\mathrm{chg}}",
        r"S_{\mathrm{imp}}",
        r"\mathrm{Blended}=0.40S_{\mathrm{abs}}+0.25S_{\mathrm{chg}}+0.35S_{\mathrm{imp}}",
        r"\mathrm{Impact\ band:}\ \mathrm{TXx}\ 40{-}45^\circ\mathrm{C};\ \mathrm{cohort}\ q_{10}/q_{90}:41{-}46^\circ\mathrm{C}\ \mathrm{and}\ +1.0/+3.5^\circ\mathrm{C}",
    }
    found_tex: set[str] = set()

    for filename, builder in generator.FIGURES.items():
        root = ET.fromstring(builder())
        for group in _math_label_groups(root):
            tex = group.attrib["data-math-tex"]
            found_tex.add(tex)
            assert tex.strip()
            assert group.attrib["data-math-anchor"] in {"start", "middle", "end"}
            assert group.attrib["data-math-display"] in {"0", "1"}
            assert float(group.attrib["data-math-x"]) >= 0
            assert float(group.attrib["data-math-size"]) > 0
            assert "display:none" not in group.attrib.get("style", "")
            assert group.attrib.get("aria-hidden") is None
            fallback = "".join(group.itertext()).strip()
            assert fallback, filename

    assert expected_tex <= found_tex


def test_generator_cli_exports_png_only_when_requested(monkeypatch, tmp_path: Path) -> None:
    generator = _load_generator()
    exports: list[Path] = []

    def tiny_svg() -> str:
        return generator.Svg(width=120, height=100).wrap(
            [generator.text(10, 50, "core label", "small")],
            "Tiny figure",
            "Tiny test figure.",
        )

    monkeypatch.setattr(generator, "FIGURES", {"tiny.svg": tiny_svg})
    monkeypatch.setattr(generator, "OUT_DIR", tmp_path)
    monkeypatch.setattr(generator, "export_png", lambda path: exports.append(path))

    generator.main([])

    assert (tmp_path / "tiny.svg").exists()
    assert exports == []

    generator.main(["--png"])

    assert exports == [tmp_path / "tiny.svg"]


def test_temporal_coverage_uses_complete_years_and_shared_endpoint_cells() -> None:
    """Reporting bars span 21 years and share exactly one year with neighbours."""
    root = ET.fromstring(_load_generator().figure_05())
    bars = [node for node in root.iter() if "data-start-year" in node.attrib]
    reporting = [node for node in bars if int(node.attrib["data-end-year"]) - int(node.attrib["data-start-year"]) == 20]
    assert len(reporting) == 4
    year_width = float(reporting[0].attrib["width"]) / 21
    for node in bars:
        start = int(node.attrib["data-start-year"])
        end = int(node.attrib["data-end-year"])
        assert float(node.attrib["width"]) == pytest.approx((end - start + 1) * year_width)
    historical = next(node for node in bars if node.attrib["data-start-year"] == "1950")
    scenarios = [node for node in bars if node.attrib["data-start-year"] == "2015"]
    assert len(scenarios) == 2
    for node in scenarios:
        assert float(node.attrib["x"]) == pytest.approx(float(historical.attrib["x"]) + float(historical.attrib["width"]))
    future = sorted((node for node in reporting if node.attrib["data-start-year"] != "1990"), key=lambda node: int(node.attrib["data-start-year"]))
    for earlier, later in zip(future, future[1:]):
        overlap = float(earlier.attrib["x"]) + float(earlier.attrib["width"]) - float(later.attrib["x"])
        assert overlap == pytest.approx(year_width)


def test_resolution_blocks_tile_district_and_preserve_zoom_geometry() -> None:
    """Administrative blocks leave no gaps and keep their proportions in the zoom."""
    root = ET.fromstring(_load_generator().figure_08())
    district = [node for node in root.iter() if node.attrib.get("data-map") == "district"]
    zoom = {node.attrib["data-block"]: node for node in root.iter() if node.attrib.get("data-map") == "zoom"}
    areas = []
    for index, node in enumerate(district):
        x, y, width, height = (float(node.attrib[key]) for key in ("x", "y", "width", "height"))
        assert 100 <= x < x + width <= 460
        assert 250 <= y < y + height <= 490
        areas.append(width * height)
        for other in district[index + 1:]:
            ox, oy, ow, oh = (float(other.attrib[key]) for key in ("x", "y", "width", "height"))
            assert min(x + width, ox + ow) <= max(x, ox) or min(y + height, oy + oh) <= max(y, oy)
        if node.attrib["data-block"] in zoom:
            enlarged = zoom[node.attrib["data-block"]]
            expected = (650 + (x - 100) * 2, 250 + (y - 250) * 2, width * 2, height * 2)
            actual = tuple(float(enlarged.attrib[key]) for key in ("x", "y", "width", "height"))
            assert actual == pytest.approx(expected)
    assert sum(areas) == pytest.approx(360 * 240)
    assert set(zoom) == {"A1", "A2", "B", "C"}
    block_b = next(node for node in district if node.attrib["data-block"] == "B")
    left_share = (220 - float(block_b.attrib["x"])) / float(block_b.attrib["width"])
    assert left_share * 62 + (1 - left_share) * 48 == pytest.approx(56.4)


def test_grid_first_markers_and_counts_match_five_day_example() -> None:
    """Filled markers encode qualifying days; both reduction orders stay distinct."""
    root = ET.fromstring(_load_generator().figure_09())
    series: dict[str, list[float]] = {}
    for node in root.iter():
        if "data-temperature" not in node.attrib:
            continue
        value = float(node.attrib["data-temperature"])
        series.setdefault(node.attrib["data-series"], []).append(value)
        assert (node.attrib["fill"] != "white") == (value >= 35)
    assert set(series) == {"City cell", "Valley cell", "District average"}
    assert all(len(values) == 5 for values in series.values())
    assert series["District average"] == pytest.approx([(a + b) / 2 for a, b in zip(series["City cell"], series["Valley cell"])])
    counts = {name: sum(value >= 35 for value in values) for name, values in series.items()}
    assert counts == {"City cell": 5, "Valley cell": 0, "District average": 0}
    assert (counts["City cell"] + counts["Valley cell"]) / 2 == 2.5


def test_period_reduction_paths_preserve_metric_specific_order() -> None:
    """Means and SPI maxima retain their documented spatial/temporal order."""
    root = ET.fromstring(_load_generator().figure_11())
    expected = {
        "heat-cold-rain": [("area-mean", "admin"), ("period-mean", "admin")],
        "drought-aridity": [("period-mean", "cell"), ("area-mean", "admin")],
        "spi-max": [("period-maximum", "cell"), ("area-mean", "admin")],
    }
    nodes = [node for node in root.iter() if "data-lane" in node.attrib]
    assert len(nodes) == 6
    for lane, operations in expected.items():
        steps = sorted((node for node in nodes if node.attrib["data-lane"] == lane), key=lambda node: int(node.attrib["data-step"]))
        assert [(node.attrib["data-operation"], node.attrib["data-space"]) for node in steps] == operations


def test_ensemble_statistics_match_illustrative_values_and_plot_positions() -> None:
    """Only published summaries are plotted, at positions matching the model dots."""
    from statistics import mean, median

    root = ET.fromstring(_load_generator().figure_11())
    points = {float(node.attrib["data-model-value"]): float(node.attrib["cx"]) for node in root.iter() if "data-model-value" in node.attrib}
    values = sorted(points)
    ensemble = next(node for node in root.iter() if "data-ensemble" in node.attrib)
    assert int(ensemble.attrib["data-n"]) == len(values) == 8
    stats = {node.attrib["data-stat"]: node for node in root.iter() if "data-stat" in node.attrib}
    assert set(stats) == {"mean", "median"}
    assert float(stats["mean"].attrib["data-value"]) == pytest.approx(mean(values))
    assert float(stats["median"].attrib["data-value"]) == pytest.approx(median(values))
    assert float(stats["mean"].attrib["x1"]) == points[45]
    assert float(stats["median"].attrib["x1"]) == pytest.approx((points[40] + points[45]) / 2)


def test_percentile_figure_matches_frozen_samples_and_full_year() -> None:
    """The threshold and TX90p reproduce from all displayed source values."""
    import hashlib
    import json
    from collections import Counter
    from statistics import quantiles

    generator = _load_generator()
    data = json.loads(GENERATOR_PATH.with_name("fig_12_example_data.json").read_text(encoding="utf-8"))
    root = ET.fromstring(generator.figure_12())
    samples = [node for node in root.iter() if "data-baseline-date" in node.attrib]
    assert len(samples) == 105
    assert Counter(node.attrib["data-baseline-date"] for node in samples) == {sample["date"]: 21 for sample in data["baseline_samples"]}
    expected_samples = {(sample["date"], str(1990 + index)): value for sample in data["baseline_samples"] for index, value in enumerate(sample["values_c"])}
    for node in samples:
        assert float(node.attrib["data-temperature"]) == expected_samples[(node.attrib["data-baseline-date"], node.attrib["data-year"])]
    pooled = [float(node.attrib["data-temperature"]) for node in samples]
    expected_p90 = quantiles(pooled, n=100, method="inclusive")[89]
    percentile = next(node for node in root.iter() if node.attrib.get("data-stat") == "baseline-p90")
    assert float(percentile.attrib["data-value"]) == pytest.approx(expected_p90)
    assert expected_p90 == pytest.approx(data["threshold_c"][120], abs=0.0001)
    assert sum(value > expected_p90 for value in pooled) == 11
    series = {node.attrib["data-series"]: node for node in root.iter() if "data-series" in node.attrib}
    for group in series.values():
        trace = next(node for node in group if _local_name(node.tag) == "polyline")
        assert len(generator._parse_points(trace.attrib["points"])) == 365
    expected_days = [day for day, (value, threshold) in enumerate(zip(data["evaluation_c"], data["threshold_c"]), start=1) if value > threshold]
    actual_days = [int(node.attrib["data-exceedance-day"]) for node in root.iter() if "data-exceedance-day" in node.attrib]
    assert actual_days == expected_days
    assert len(actual_days) == 93
    visible = {"".join(node.itertext()) for node in _visible_text_nodes(root)}
    assert f"TX90p = {len(actual_days)} ÷ 365 × 100 = {len(actual_days) / 365 * 100:.1f}%" in visible
    payload = {key: data[key] for key in ["baseline_samples", "threshold_c", "evaluation_c"]}
    digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert digest == data["source"]["series_sha256"]


def test_spi_figure_preserves_accumulation_and_equal_probability_mapping() -> None:
    """Rolling rainfall, Gamma probability and the normal quantile agree."""
    import math
    from statistics import NormalDist

    root = ET.fromstring(_load_generator().figure_14())
    rainfall = {node.attrib["data-month"]: float(node.attrib["data-rainfall-mm"]) for node in root.iter() if "data-month" in node.attrib}
    assert len(rainfall) == 12
    accumulation = sum(rainfall[month] for month in ["May", "Jun", "Jul"])
    assert accumulation == 240
    selected = {node.attrib["data-selected"]: node for node in root.iter() if "data-selected" in node.attrib}
    assert set(selected) == {"rainfall", "spi"}
    assert float(selected["rainfall"].attrib["data-value"]) == accumulation
    # Independent midpoint integration of the Gamma density (shape 6, scale 80).
    steps = 4000
    dx = accumulation / steps
    integrated_probability = sum(((index + 0.5) * dx)**5 * math.exp(-((index + 0.5) * dx) / 80) / (math.gamma(6) * 80**6) for index in range(steps)) * dx
    probability = float(selected["rainfall"].attrib["data-probability"])
    assert probability == pytest.approx(integrated_probability, abs=1e-8)
    assert probability == pytest.approx(0.083917942, abs=1e-9)
    spi = float(selected["spi"].attrib["data-value"])
    assert NormalDist().cdf(spi) == pytest.approx(probability)
    assert round(spi, 2) == -1.38
    assert selected["rainfall"].attrib["cy"] == selected["spi"].attrib["cy"]
    assert float(selected["spi"].attrib["data-probability"]) == probability
    visible = {"".join(node.itertext()) for node in _visible_text_nodes(root)}
    assert {"SPI < −1", "Next window: June–August"} <= visible


def test_flood_matrix_matches_production_rules_with_ordered_accessible_colours() -> None:
    """Figure edits preserve production classes and provide readable ordered fills."""
    import ast

    source = ast.parse(Path("tools/geodata/build_jrc_flood_depth_admin_masters.py").read_text(encoding="utf-8"))
    matrix_assignment = next(node for node in source.body if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == "DERIVED_INDEX_MATRIX")
    expected = ast.literal_eval(matrix_assignment.value)
    root = ET.fromstring(_load_generator().figure_15())
    cells = [node for node in root.iter() if "data-severity" in node.attrib]
    assert len(cells) == 25

    def luminance(color: str) -> float:
        rgb = [int(color[index:index + 2], 16) / 255 for index in (1, 3, 5)]
        linear = [value / 12.92 if value <= 0.04045 else ((value + 0.055) / 1.055)**2.4 for value in rgb]
        return sum(value * weight for value, weight in zip(linear, [0.2126, 0.7152, 0.0722]))

    fills = {}
    observed = {}
    for cell in cells:
        row, col, severity = (int(cell.attrib[key]) for key in ["data-extent-class", "data-depth-class", "data-severity"])
        assert severity == expected[row - 1][col - 1]
        observed[row, col] = severity
        background = next(node for node in cell if _local_name(node.tag) == "rect").attrib["fill"]
        fills[severity] = background
        for text_node in _visible_text_nodes(cell):
            color = text_node.attrib["style"].split("fill:")[1].split(";")[0]
            levels = sorted([luminance(background), luminance(color)])
            assert (levels[1] + 0.05) / (levels[0] + 0.05) >= 4.5
    ordered_luminance = [luminance(fills[severity]) for severity in range(1, 6)]
    assert all(first > second for first, second in zip(ordered_luminance, ordered_luminance[1:]))
    assert observed[3, 3] == 4
    assert observed[2, 5] == 4 and observed[5, 2] == 5
    district = next(node for node in root.iter() if "data-district-example" in node.attrib)
    classes = [int(value) for value in district.attrib["data-classes"].split(",")]
    areas = [float(value) for value in district.attrib["data-areas"].split(",")]
    assert sum(value * area for value, area in zip(classes, areas)) / sum(areas) == float(district.attrib["data-result"]) == 3.5
    visible = {"".join(node.itertext()) for node in _visible_text_nodes(root)}
    assert {"Covered, dry → class 1", "No source coverage → no data"} <= visible
