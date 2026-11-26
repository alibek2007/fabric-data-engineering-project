"""Convert the notebook sources (fabric/notebooks/src/*.py, "percent" format) into .ipynb files
that can be imported into Microsoft Fabric (Workspace → Import → Notebook → From this computer).

Cell markers:
    # %%                 code cell
    # %% [markdown]      markdown cell (lines prefixed with "# ")
    # %% [parameters]    code cell tagged "parameters" (Fabric: "Toggle parameter cell"),
                         values can be overridden by the pipeline Notebook activity

    python tools/build_notebooks.py          # → fabric/notebooks/*.ipynb
"""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "fabric" / "notebooks" / "src"
OUT = ROOT / "fabric" / "notebooks"
MARKER = re.compile(r"^# %%(?:\s*\[(?P<kind>\w+)\])?\s*$")


def parse(text: str) -> list[dict]:
    cells, kind, buf = [], None, []

    def flush():
        lines = buf[:]
        while lines and not lines[-1].strip():
            lines.pop()
        while lines and not lines[0].strip():
            lines.pop(0)
        if kind is None or not lines:
            return
        if kind == "markdown":
            src = [re.sub(r"^# ?", "", ln) for ln in lines]
            cells.append({"cell_type": "markdown", "metadata": {}, "source": _join(src)})
        else:
            meta = {"tags": ["parameters"]} if kind == "parameters" else {}
            cells.append({"cell_type": "code", "metadata": meta, "source": _join(lines),
                          "outputs": [], "execution_count": None})

    for line in text.splitlines():
        m = MARKER.match(line)
        if m:
            flush()
            kind, buf = (m.group("kind") or "code"), []
        else:
            buf.append(line)
    flush()
    return cells


def _join(lines: list[str]) -> list[str]:
    return [ln + "\n" for ln in lines[:-1]] + [lines[-1]]


def to_notebook(cells: list[dict]) -> dict:
    return {
        "nbformat": 4, "nbformat_minor": 5,
        "metadata": {
            "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark", "language": "Python"},
            "language_info": {"name": "python"},
            "microsoft": {"language": "python", "language_group": "synapse_pyspark"},
            "kernel_info": {"name": "synapse_pyspark"},
        },
        "cells": cells,
    }


def main() -> None:
    for src in sorted(SRC.glob("nb_*.py")):
        nb = to_notebook(parse(src.read_text(encoding="utf-8")))
        target = OUT / f"{src.stem}.ipynb"
        target.write_text(json.dumps(nb, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"{src.name:32} -> {target.name} ({len(nb['cells'])} cells)")


if __name__ == "__main__":
    main()
