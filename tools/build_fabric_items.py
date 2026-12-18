#!/usr/bin/env python3
"""Generate the Fabric Git-integration items (fabric/) and plain .ipynb fallbacks (notebooks_ipynb/) from notebooks_src/*.py.

Source format (notebooks_src): cells separated by lines  `# %% [markdown]` | `# %% [parameters]` | `# %%`.
The line `@@PRELUDE@@` is replaced by notebooks_src/_prelude.py. Output is deterministic (uuid5 logical IDs) so CI can diff it.
Run:  python tools/build_fabric_items.py [--check]
"""
import json, re, sys, uuid, shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC, OUT, IPYNB = ROOT / "notebooks_src", ROOT / "fabric", ROOT / "notebooks_ipynb"
NS = uuid.UUID("6f1c0d3e-4a52-4c7e-9d1e-5a7b2c9f0a11")
PLATFORM_SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json"
LAKEHOUSE = "lh_waam"

def logical_id(name): return str(uuid.uuid5(NS, name))

def parse(path):
    cells, kind, buf = [], None, []
    def flush():
        if kind is not None:
            cells.append((kind, "\n".join(buf).strip("\n")))
    for line in path.read_text(encoding="utf-8").splitlines():
        m = re.match(r"# %%(?: \[(markdown|parameters)\])?\s*$", line)
        if m:
            flush(); kind, buf = (m.group(1) or "code"), []
        else:
            buf.append(line)
    flush()
    return cells

def expand(cells, prelude):
    out = []
    for kind, text in cells:
        if kind == "code" and text.strip() == "@@PRELUDE@@":
            text = prelude
        out.append((kind, text))
    return out

def md_text(text):  # '# foo' -> 'foo'
    return "\n".join(l[2:] if l.startswith("# ") else l.lstrip("#") for l in text.splitlines())

def fabric_py(cells):
    meta_nb = ('# METADATA ********************\n\n# META {\n# META   "kernel_info": {\n# META     "name": "jupyter",\n'
               '# META     "jupyter_kernel_name": "python3.11"\n# META   },\n# META   "dependencies": {}\n# META }\n')
    cell_meta = ('# METADATA ********************\n\n# META {\n# META   "language": "python",\n# META   "language_group": "jupyter_python"\n# META }\n')
    parts = ["# Fabric notebook source\n", meta_nb]
    for kind, text in cells:
        if kind == "markdown":
            parts.append("# MARKDOWN ********************\n\n" + "\n".join(("# " + l) if l else "#" for l in md_text(text).splitlines()) + "\n")
            continue
        body = "\n".join(("# MAGIC " + l) if l.startswith("%") else l for l in text.splitlines())
        head = "# PARAMETERS CELL ********************" if kind == "parameters" else "# CELL ********************"
        parts.append(f"{head}\n\n{body}\n\n{cell_meta}")
    return "\n".join(parts)

def ipynb(cells):
    nb_cells = []
    for kind, text in cells:
        src = (md_text(text) if kind == "markdown" else text).splitlines(keepends=True)
        c = {"cell_type": "markdown" if kind == "markdown" else "code", "metadata": {}, "source": src}
        if kind == "parameters": c["metadata"] = {"tags": ["parameters"]}
        if c["cell_type"] == "code": c.update(execution_count=None, outputs=[])
        nb_cells.append(c)
    return {"cells": nb_cells, "metadata": {"kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
            "language_info": {"name": "python"}}, "nbformat": 4, "nbformat_minor": 5}

def platform(kind, name, extra=None):
    return json.dumps({"$schema": PLATFORM_SCHEMA, "metadata": {"type": kind, "displayName": name, **(extra or {})},
                       "config": {"version": "2.0", "logicalId": logical_id(f"{kind}:{name}")}}, indent=2) + "\n"

def build():
    prelude = (SRC / "_prelude.py").read_text(encoding="utf-8").strip("\n")
    files = {}
    for p in sorted(SRC.glob("nb_*.py")):
        name, cells = p.stem, expand(parse(p), prelude)
        d = f"fabric/{name}.Notebook"
        files[f"{d}/.platform"] = platform("Notebook", name, {"description": cells[0][1].splitlines()[0].lstrip("# ").strip()})
        files[f"{d}/notebook-content.py"] = fabric_py(cells)
        files[f"notebooks_ipynb/{name}.ipynb"] = json.dumps(ipynb(cells), indent=1) + "\n"
    d = f"fabric/{LAKEHOUSE}.Lakehouse"
    files[f"{d}/.platform"] = platform("Lakehouse", LAKEHOUSE, {"description": "WAAM medallion Lakehouse (Bronze/Silver/Gold Delta tables)"})
    files[f"{d}/lakehouse.metadata.json"] = "{}\n"
    return files

if __name__ == "__main__":
    files = build()
    if "--check" in sys.argv:
        bad = [f for f, t in files.items() if not (ROOT / f).exists() or (ROOT / f).read_text(encoding="utf-8") != t]
        if bad: sys.exit("generated files out of date (run python tools/build_fabric_items.py):\n  " + "\n  ".join(bad))
        print("fabric/ and notebooks_ipynb/ are up to date"); sys.exit(0)
    for d in (OUT, IPYNB):
        if d.exists(): shutil.rmtree(d)
    for f, t in files.items():
        p = ROOT / f; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(t, encoding="utf-8")
    print(f"wrote {len(files)} files")
