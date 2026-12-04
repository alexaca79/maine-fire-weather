"""Build a self-contained native Fabric notebook definition from tested modules."""

from __future__ import annotations

import argparse
import base64
import json
from pathlib import Path

import nbformat


def build(workspace_id: str, lakehouse_id: str) -> Path:
    metadata = {
        "kernel_info": {"name": "synapse_pyspark"},
        "dependencies": {"lakehouse": {
            "default_lakehouse": lakehouse_id,
            "default_lakehouse_name": "maine_fire_weather",
            "default_lakehouse_workspace_id": workspace_id,
            "known_lakehouses": [{"id": lakehouse_id}],
        }},
    }
    cell_metadata = '\n# METADATA ********************\n# META {"language":"python","language_group":"synapse_pyspark"}\n'
    source = "# Fabric notebook source\n# METADATA ********************\n"
    source += "\n".join("# META " + line for line in json.dumps(metadata, indent=2).splitlines()) + "\n"
    source += '\n# PARAMETERS CELL ********************\nmode = "incremental"\nstart_date = "2026-11-01"\nfail_station = ""\n' + cell_metadata
    source += "\n# CELL ********************\nimport base64\nimport sys\nimport types\n"
    for name in ("maine_fire", "fabric_runtime"):
        encoded = base64.b64encode(Path(f"{name}.py").read_bytes()).decode()
        source += f'\nmodule = types.ModuleType("{name}")\nsys.modules["{name}"] = module\n'
        source += f'exec(compile(base64.b64decode("{encoded}"), "{name}.py", "exec"), module.__dict__)\n'
    source += cell_metadata
    source += '\n# CELL ********************\nfrom fabric_runtime import run\nresult = run(spark, mode=mode, start_date=start_date, fail_station=fail_station)\nprint(result)\n' + cell_metadata
    output = Path("build")
    output.mkdir(exist_ok=True)
    path = output / "notebook-content.py"
    path.write_text(source, encoding="utf-8", newline="\n")
    cells = []
    for chunk in source.split("# CELL ********************"):
        if "# PARAMETERS CELL ********************" in chunk:
            parameters = chunk.split("# PARAMETERS CELL ********************", 1)[1].split("# METADATA", 1)[0].strip()
            cells.append(nbformat.v4.new_code_cell(parameters, metadata={"tags": ["parameters"]}))
        elif chunk.strip() and not chunk.startswith("# Fabric notebook source"):
            cells.append(nbformat.v4.new_code_cell(chunk.split("# METADATA", 1)[0].strip()))
    notebook = nbformat.v4.new_notebook(cells=cells, metadata={
        **metadata,
        "kernelspec": {"display_name": "Synapse PySpark", "language": "python", "name": "synapse_pyspark"},
        "language_info": {"name": "python"},
    })
    nbformat.validate(notebook)
    notebook_path = output / "notebook-content.ipynb"
    nbformat.write(notebook, notebook_path)
    definition = {"format": "ipynb", "parts": [{
        "path": "notebook-content.ipynb",
        "payload": base64.b64encode(notebook_path.read_bytes()).decode(),
        "payloadType": "InlineBase64",
    }]}
    (output / "definition.json").write_text(json.dumps(definition), encoding="utf-8")
    return path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-id", required=True)
    parser.add_argument("--lakehouse-id", required=True)
    args = parser.parse_args()
    print(build(args.workspace_id, args.lakehouse_id))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
