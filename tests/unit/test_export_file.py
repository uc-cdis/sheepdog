import hashlib
from types import SimpleNamespace

from sheepdog.utils.transforms import graph_to_doc
from sheepdog.utils.transforms.graph_to_doc import ExportFile


def test_get_sha(monkeypatch):
    """_get_sha must hash the time and node ids as utf-8 encoded bytes."""
    monkeypatch.setattr(graph_to_doc.time, "time", lambda: 1700000000.5)
    export = ExportFile.__new__(ExportFile)
    export.nodes = [
        SimpleNamespace(node_id="0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"),
        SimpleNamespace(node_id="a1b2c3d4-0000-4000-8000-000000000001"),
    ]

    expected = hashlib.sha512(
        b"1700000000.5"
        b"0f1e2d3c-4b5a-6978-8796-a5b4c3d2e1f0"
        b"a1b2c3d4-0000-4000-8000-000000000001"
    ).hexdigest()
    assert export._get_sha() == expected
