#!/usr/bin/env python3
"""Turn an `execute_query` result saved as returned into JSON lines, one row
a line. Stdlib only.

  python3 logs_rows.py /tmp/logs/queries.json > /tmp/logs/queries.jsonl

Accepts the result object, its `rows`, or a plain list of row objects, and
the columnar form (`{"columns": [...], "rows": [[...]]}`).
"""
from __future__ import annotations

import json
import pathlib
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__


def rows_of(data):
    if isinstance(data, dict) and "rows" in data and not isinstance(data.get("columns"), list):
        data = data["rows"]
    if isinstance(data, dict) and "result" in data and isinstance(data["result"], str):
        data = json.loads(data["result"])
    if isinstance(data, dict) and isinstance(data.get("columns"), list):
        return [dict(zip(data["columns"], r)) for r in data["rows"]]
    return list(data)


if __name__ == "__main__":
    for row in rows_of(json.loads(pathlib.Path(sys.argv[1]).read_text())):
        print(json.dumps(row))
