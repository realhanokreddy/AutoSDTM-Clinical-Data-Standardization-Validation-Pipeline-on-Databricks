"""
convert_to_ipynb.py
Converts Databricks-style .py notebooks to standard Jupyter .ipynb files.
Run once from the project root.
"""

import json
import os
import re
import uuid

NOTEBOOKS_DIR = os.path.join(os.path.dirname(__file__), "notebooks")

PY_FILES = [
    "01_ingestion.py",
    "02_bronze_to_silver.py",
    "03_silver_to_gold_sdtm.py",
    "04_quality_checks.py",
    "05_analysis_summary.py",
]

NOTEBOOK_TEMPLATE = {
    "metadata": {
        "kernelspec": {
            "display_name": "Python 3",
            "language": "python",
            "name": "python3"
        },
        "language_info": {
            "name": "python",
            "version": "3.11.0"
        }
    },
    "nbformat": 4,
    "nbformat_minor": 5
}


def make_cell(cell_type, source_lines):
    """Build a Jupyter cell dict."""
    # Ensure each line except the last ends with \n
    source = []
    for i, line in enumerate(source_lines):
        if i < len(source_lines) - 1:
            source.append(line + "\n")
        else:
            source.append(line)

    cell = {
        "cell_type": cell_type,
        "id": uuid.uuid4().hex[:8],
        "metadata": {},
        "source": source,
    }
    if cell_type == "code":
        cell["execution_count"] = None
        cell["outputs"] = []
    return cell


def parse_py_to_cells(py_text):
    """
    Split Databricks .py format into Jupyter cells.
    Sections are separated by '# COMMAND ----------'.
    Sections starting with '# MAGIC %md' become markdown cells;
    everything else becomes code cells.
    """
    # Remove the first line if it's the Databricks header
    py_text = re.sub(r"^# Databricks notebook source\s*\n", "", py_text)

    sections = re.split(r"\n# COMMAND ----------\n", py_text)
    cells = []

    for section in sections:
        section = section.strip()
        if not section:
            continue

        lines = section.splitlines()

        # Check if it's a markdown section
        if lines and lines[0].startswith("# MAGIC %md"):
            md_lines = []
            for line in lines:
                if line.startswith("# MAGIC %md"):
                    # First line — strip the magic prefix
                    rest = line[len("# MAGIC %md"):].strip()
                    if rest:
                        md_lines.append(rest)
                elif line.startswith("# MAGIC "):
                    md_lines.append(line[len("# MAGIC "):])
                elif line == "# MAGIC":
                    md_lines.append("")
                else:
                    md_lines.append(line)
            cells.append(make_cell("markdown", md_lines))
        else:
            # Code cell — keep as-is
            cells.append(make_cell("code", lines))

    return cells


def convert(py_filename):
    py_path   = os.path.join(NOTEBOOKS_DIR, py_filename)
    ipynb_path = os.path.join(NOTEBOOKS_DIR, py_filename.replace(".py", ".ipynb"))

    with open(py_path, "r", encoding="utf-8") as f:
        py_text = f.read()

    cells = parse_py_to_cells(py_text)

    nb = dict(NOTEBOOK_TEMPLATE)
    nb["cells"] = cells

    with open(ipynb_path, "w", encoding="utf-8") as f:
        json.dump(nb, f, indent=1, ensure_ascii=False)

    print(f"  {py_filename}  →  {os.path.basename(ipynb_path)}  ({len(cells)} cells)")


if __name__ == "__main__":
    print("Converting notebooks...")
    for fname in PY_FILES:
        convert(fname)
    print("Done.")
