"""Offline scene contracts, layout QA, and native-conversion invariants."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

BUILD = Path(__file__).parents[2] / "docs" / "diagrams" / "build.py"
spec = importlib.util.spec_from_file_location("diagrams_build", BUILD)
build = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = build
spec.loader.exec_module(build)

DIAGRAM = build.Diagram(
    name="fixture",
    nodes=(
        build.Node(id="a", label="Source box", col=0, row=0),
        build.Node(id="b", label="Target box", col=1, row=0),
    ),
    edges=(build.Edge(source="a", target="b"),),
)


def _scene():
    # Simulate the canvas round-trip: the server materializes arrow points
    # before GET /api/elements returns the scene the converter consumes.
    elements = build._elements(DIAGRAM)
    for element in elements:
        if element.get("type") == "arrow":
            element.setdefault("x", 0)
            element.setdefault("y", 0)
            element.setdefault("points", [[0, 0], [120, 0]])
    return elements


def test_qa_grid_accepts_the_generated_scene():
    build._qa_grid(DIAGRAM, _scene())


def test_qa_grid_rejects_overlapping_boxes():
    elements = _scene()
    boxes = [e for e in elements if e["type"] == "rectangle"]
    boxes[1]["x"] = boxes[0]["x"]
    boxes[1]["y"] = boxes[0]["y"]
    with pytest.raises(build.CanvasError, match="overlap"):
        build._qa_grid(DIAGRAM, elements)


def test_qa_grid_rejects_clipped_labels():
    elements = _scene()
    box = next(e for e in elements if e["type"] == "rectangle")
    box["width"] = 1
    with pytest.raises(build.CanvasError, match="clipped or missing label"):
        build._qa_grid(DIAGRAM, elements)


def test_qa_grid_rejects_edges_to_unknown_nodes():
    diagram = build.Diagram(
        name="fixture",
        nodes=DIAGRAM.nodes,
        edges=(build.Edge(source="a", target="ghost"),),
    )
    with pytest.raises(build.CanvasError, match="unknown node"):
        build._qa_grid(diagram, build._elements(diagram))


def test_rectangles_overlap_respects_the_gap():
    left = {"x": 0, "y": 0, "width": 100, "height": 50}
    beyond_gap = {"x": 100 + build.BOX_GAP, "y": 0, "width": 100, "height": 50}
    inside_gap = {"x": 120, "y": 0, "width": 100, "height": 50}
    assert not build._rectangles_overlap(left, beyond_gap)
    assert build._rectangles_overlap(left, inside_gap)


def _native():
    return build._native_scene_elements(_scene())


def test_native_scene_conversion_passes_its_own_assertions():
    build._assert_native_scene(_native())


def test_native_scene_rejects_missing_text_binding():
    native = _native()
    rect = next(e for e in native if e["type"] == "rectangle")
    rect["boundElements"] = [
        b for b in rect["boundElements"] if b.get("type") != "text"
    ]
    with pytest.raises(build.CanvasError):
        build._assert_native_scene(native)


def test_native_scene_rejects_wrong_container_id():
    native = _native()
    text = next(e for e in native if e["type"] == "text")
    text["containerId"] = "someone-else"
    with pytest.raises(build.CanvasError):
        build._assert_native_scene(native)


def test_native_scene_rejects_retained_skeleton_keys():
    native = _native()
    rect = next(e for e in native if e["type"] == "rectangle")
    rect["label"] = {"text": "skeleton leftovers"}
    with pytest.raises(build.CanvasError):
        build._assert_native_scene(native)


def test_native_scene_rejects_unbound_arrows():
    native = _native()
    arrow = next(e for e in native if e["type"] == "arrow")
    arrow["startBinding"] = None
    with pytest.raises(build.CanvasError):
        build._assert_native_scene(native)


# These paths are the documentation's data-access and control-flow contracts.
# In particular, Looker can only read reporting, and validation precedes publish.
REQUIRED_CONNECTIONS = {
    "architecture": {
        ("scheduler", "cloud-run", False),
        ("ads-api", "cloud-run", False),
        ("secret", "cloud-run", True),
        ("cloud-run", "raw", False),
        ("cloud-run", "report", False),
        ("raw", "marts", False),
        ("marts", "reporting", False),
        ("reporting", "looker", False),
    },
    "data-model": {
        ("api", "raw", False),
        # v2.2.0 has no staging layer: intermediates read raw directly.
        ("raw", "intermediate", False),
        ("intermediate", "marts", False),
        ("marts", "reporting", False),
        ("reporting", "looker", False),
        ("reference", "rules", True),
        ("rules", "marts", True),
    },
    "cohort-mechanism": {
        ("lag", "prefix", False),
        ("prefix", "bucket-cells", False),
        ("observations", "snapshot", False),
        ("snapshot", "asset-cells", False),
        ("bucket-cells", "contract", False),
        ("asset-cells", "contract", False),
        ("contract", "cohort-marts", False),
        ("cohort-marts", "reporting", False),
        ("reporting", "ratios", False),
    },
    "daily-run": {
        ("scheduler", "extract", False),
        ("extract", "observe", False),
        ("observe", "backfill", False),
        ("backfill", "transform", False),
        ("transform", "validate", False),
        ("validate", "publish", False),
        ("publish", "report", False),
        ("validate", "report", True),
        ("report", "previous", True),
    },
    "storage-tiers": {
        ("window", "working", False),
        ("incremental", "working", False),
        ("incremental", "history", False),
        ("diary", "working", False),
        ("working", "reporting", False),
        ("reporting", "looker", False),
        ("diary", "warning", True),
    },
    "upgrade-sequence": {
        ("prepare", "pass1", False),
        ("pass1", "review", False),
        ("review", "pass2", False),
        ("pass2", "retention", False),
        ("retention", "resume", False),
        ("retention", "rollback", True),
        ("rollback", "frozen", True),
    },
    # The three credential pieces meet in one file, which the ladder stores
    # as a pinned secret version that the job reads.
    "credential-pieces": {
        ("project", "consent", False),
        ("mcc", "yaml", False),
        ("project", "yaml", False),
        ("consent", "yaml", False),
        ("yaml", "secret", False),
        ("secret", "job", False),
    },
    # Each worked case leads to exactly one access level.
    "access-levels": {
        ("start", "own", False),
        ("start", "volume", False),
        ("start", "product", False),
        ("own", "explorer", False),
        ("volume", "basic", False),
        ("product", "standard", False),
    },
}


def test_real_scene_catalog_matches_the_documented_diagrams():
    assert {diagram.name for diagram in build.DIAGRAMS} == set(REQUIRED_CONNECTIONS)
    assert len(build.DIAGRAMS) == len(REQUIRED_CONNECTIONS)


@pytest.mark.parametrize("diagram", build.DIAGRAMS, ids=lambda diagram: diagram.name)
def test_real_scene_contract_layout_and_native_conversion(diagram):
    expected = REQUIRED_CONNECTIONS[diagram.name]
    node_ids = {node.id for node in diagram.nodes}
    assert node_ids == {
        node for source, target, _ in expected for node in (source, target)
    }
    assert len(node_ids) == len(diagram.nodes)
    connections = {(edge.source, edge.target, edge.dashed) for edge in diagram.edges}
    assert connections == expected
    assert len(connections) == len(diagram.edges)

    elements = build._elements(diagram)
    build._qa_grid(diagram, elements)
    # Supply only the arrow geometry normally materialized by the canvas.
    # The bindings, labels, nodes, and edges all come from the real scene.
    for element in elements:
        if element["type"] == "arrow":
            element.setdefault("x", 0)
            element.setdefault("y", 0)
            element.setdefault("points", [[0, 0], [120, 0]])
    native = build._native_scene_elements(elements)
    build._assert_native_scene(native)
    assert sum(element["type"] == "rectangle" for element in native) == len(node_ids)
    assert sum(element["type"] == "text" for element in native) == len(node_ids)
    assert sum(element["type"] == "arrow" for element in native) == len(connections)


def _flatten(value, path=""):
    if isinstance(value, dict):
        for key, item in value.items():
            yield from _flatten(item, f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from _flatten(item, f"{path}[{index}]")
    else:
        yield path, value


@pytest.mark.parametrize("diagram", build.DIAGRAMS, ids=lambda diagram: diagram.name)
def test_committed_scene_matches_build_py(diagram):
    """Each committed .excalidraw holds build.py's boxes, labels and arrows,
    and equals the offline scene to within float rounding."""
    import json

    committed = json.loads((BUILD.parent / f"{diagram.name}.excalidraw").read_text(encoding="utf-8"))
    texts = {e["containerId"]: e["text"] for e in committed["elements"] if e["type"] == "text"}
    assert texts == {node.id: node.label for node in diagram.nodes}
    arrows = {(e["startBinding"]["elementId"], e["endBinding"]["elementId"], e["strokeStyle"] == "dashed")
              for e in committed["elements"] if e["type"] == "arrow"}
    assert arrows == {(edge.source, edge.target, edge.dashed) for edge in diagram.edges}
    offline = build.offline_scene(diagram)
    assert [e["id"] for e in offline] == [e["id"] for e in committed["elements"]]
    for built, saved in zip(offline, committed["elements"]):
        built_items, saved_items = dict(_flatten(built)), dict(_flatten(saved))
        assert built_items.keys() == saved_items.keys(), built["id"]
        for key, value in built_items.items():
            if isinstance(value, float) or isinstance(saved_items[key], float):
                assert value == pytest.approx(saved_items[key], abs=1e-6), (built["id"], key)
            else:
                assert value == saved_items[key], (built["id"], key)


def test_offline_router_matches_the_canvas_on_a_diagonal():
    # Canvas output recorded for the committed data-model scene, which the
    # offline router must reproduce: api (70, 70, 252x88) to raw (410, 70,
    # 276x116).
    boxes = [{"id": "api", "type": "rectangle", "x": 70, "y": 70, "width": 252, "height": 88},
             {"id": "raw", "type": "rectangle", "x": 410, "y": 70, "width": 276, "height": 116},
             {"id": "e", "type": "arrow", "start": {"id": "api"}, "end": {"id": "raw"}}]
    arrow = build._route_arrows(boxes)[-1]
    assert arrow["x"] == pytest.approx(329.9936800177155)
    assert arrow["y"] == pytest.approx(119.32929409161369)
    assert arrow["points"][1] == pytest.approx([72.01263996456896, 2.8641390894999006])


@pytest.mark.parametrize("diagram", build.DIAGRAMS, ids=lambda diagram: diagram.name)
def test_committed_images_carry_build_py_labels(diagram):
    """Each committed SVG shows exactly build.py's label lines, and its PNG has
    the SVG's size: a picture left stale after a diagram
    change fails the gates instead of reaching the public export."""
    import struct
    import xml.etree.ElementTree as ET

    root = ET.fromstring((BUILD.parent / f"{diagram.name}.svg").read_text(encoding="utf-8"))
    shown = sorted("".join(element.itertext()) for element in root.iter()
                   if element.tag.rsplit("}", 1)[-1] == "text")
    assert shown == sorted(line for node in diagram.nodes for line in node.label.split("\n"))
    png = (BUILD.parent / f"{diagram.name}.png").read_bytes()
    assert png[:8] == b"\x89PNG\r\n\x1a\n" and png[12:16] == b"IHDR"
    width, height = struct.unpack(">II", png[16:24])
    assert (width, height) == (int(float(root.get("width"))), int(float(root.get("height"))))
