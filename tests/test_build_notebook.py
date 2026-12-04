"""Verify the deployment artifact contains executable cells and lakehouse metadata."""

import base64
import json
from pathlib import Path

import nbformat

from build_notebook import build


def test_given_modules_when_built_then_notebook_has_parameters_and_execution(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[1]
    for name in ("maine_fire", "fabric_runtime"):
        (tmp_path / f"{name}.py").write_bytes((root / f"{name}.py").read_bytes())
    monkeypatch.chdir(tmp_path)

    build("workspace", "lakehouse")

    definition = json.loads((tmp_path / "build" / "definition.json").read_text())
    notebook = nbformat.reads(base64.b64decode(definition["parts"][0]["payload"]).decode(), as_version=4)
    nbformat.validate(notebook)
    assert definition["format"] == "ipynb"
    assert len(notebook.cells) == 3
    assert notebook.cells[0].metadata.tags == ["parameters"]
    assert 'mode = "incremental"' in notebook.cells[0].source
    assert "run(spark" in notebook.cells[-1].source
    assert notebook.metadata.dependencies.lakehouse.default_lakehouse == "lakehouse"
    for cell in notebook.cells:
        compile(cell.source, "<notebook>", "exec")
