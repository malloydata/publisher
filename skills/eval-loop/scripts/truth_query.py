#!/usr/bin/env python3
"""Run one Malloy query on the truth model, over REST. Stdlib only.

  python3 truth_query.py 'run: race_results -> { aggregate: n is count() }'

The golden deriver (`derive_keys.py`) holds this as its only shell command: it
derives each golden on the frozen truth model in the history package (truth/<target>/), never on the package being optimized. Where the query goes comes from the
environment `derive_keys.py` sets: EVAL_TRUTH_URL, EVAL_TRUTH_ENVIRONMENT,
EVAL_TRUTH_PACKAGE and EVAL_TRUTH_MODEL, and EVAL_TRUTH_VERSION when a
published version is pinned. The token, when the server needs one, is
EVAL_PUBLISHER_TOKEN (`publisher_rest.auth_headers`), never printed.

Prints the rows as JSON, at most 200, and says when there were more. A
failed query prints the server's own words and exits 1.
"""
from __future__ import annotations

import json
import os
import pathlib
import sys

sys.dont_write_bytecode = True  # a package draft refuses binary files such as __pycache__
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent.parent / "eval-answer" / "scripts"))

from publisher_rest import try_query  # noqa: E402

MAX_ROWS = 200
ENV = ("EVAL_TRUTH_URL", "EVAL_TRUTH_ENVIRONMENT", "EVAL_TRUTH_PACKAGE", "EVAL_TRUTH_MODEL")


def main(argv: list[str]) -> int:
    if len(argv) != 1 or not argv[0].strip():
        print("Usage: truth_query.py '<one Malloy query>'", file=sys.stderr)
        return 2
    missing = [k for k in ENV if not os.environ.get(k)]
    if missing:
        print(f"Not set: {', '.join(missing)}. Fix: run this through derive_keys.py, which sets them, "
              f"or set them yourself from your host's setup (the repair agent does).",
              file=sys.stderr)
        return 2
    url, env, pkg, model = (os.environ[k] for k in ENV)
    rows, err = try_query(url, env, pkg, model, argv[0],
                          version=os.environ.get("EVAL_TRUTH_VERSION") or None)
    if err:
        print(err)
        return 1
    print(json.dumps(rows[:MAX_ROWS], default=str))
    if len(rows) > MAX_ROWS:
        print(f"({len(rows)} rows; the first {MAX_ROWS} shown)")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
