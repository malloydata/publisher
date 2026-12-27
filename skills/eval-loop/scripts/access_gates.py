"""Access gates and latency: how much of the slow time a source whose gate stops every table holds, and the rule that in
a package with an access gate a person writes every change to the model's code. An agent's latency edit there is
annotations only, none of them about access: whether another source shows each caller the right rows is not read from its
text. An annotation that is no table's (a doc, an index setting) passes too: it changes no rows."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import json
import pathlib
import re
import subprocess
import tempfile
from typing import Any

import config
import rules

SECTION = 'improve-latency.md, "When an access gate blocks the tables"'
# A gate's tag in any brackets, on a line of its own, after code or as a block. Read from the raw text, so one in a
# comment counts too: a package read as gated by mistake costs a person's time, and the other way round costs rows.
GATED = re.compile(r"#+\|?\s*(?:[(\[{<]\s*secure|[(\[{<]?\s*(?:access_filter|authorize))\b", re.I)


def blocked(rows: list[dict[str, Any]], refused: dict[str, dict[str, Any]], forms: list[str],
            slow_ms: float) -> list[dict[str, Any]]:
    """Each source slow queries read that a gate allows no table over, in any of `forms` (simulate.gate_refusals),
    those of the most slow runs first."""
    runs = lambda rs: sum(r.get("count") or 1 for r in rs)  # noqa: E731
    slow = [r for r in rows if rules.kind(r) == rules.LIVE and r["median_ms"] > slow_ms]
    out = []
    for src in sorted({(r.get("shape") or {}).get("sourceName") for r in slow} - {None}):
        if forms and all(src in refused[f] for f in forms):
            mine = [r for r in slow if (r.get("shape") or {}).get("sourceName") == src]
            fields, inherited = refused["gates"][forms[0]][src]
            out.append({"source": src, "why": refused[forms[0]][src], "fields": fields, "inherited": inherited,
                        "slow": [str(r["qid"]) for r in sorted(mine, key=lambda r: -r["median_ms"])],
                        "slow_share": runs(mine) / runs(slow)})
    return sorted(out, key=lambda b: (-b["slow_share"], b["source"]))


def beyond_fastest(found: list[dict[str, Any]], sped_up: float) -> str | None:
    """What to read beside `fastest`, which speeds up the share `sped_up` of the slow runs: the blocked source that
    holds more of them, where a new source could declare the gate itself. None when there is none."""
    b = next((b for b in found if b["inherited"] and b["slow_share"] > sped_up), None)
    return b and (f"fastest speeds up {sped_up:.0%} of the slow runs, and {b['slow_share']:.0%} of them read "
                  f"{b['source']}, where an access gate (it reads {', '.join(b['fields']) or 'no field'}) blocks every "
                  f"table. A new source with the same gate could have one, which a person writes ({SECTION})")


def lines(found: list[dict[str, Any]]) -> list[str]:
    """What the report says of the blocked sources."""
    return ["", f"sources where an access gate blocks every table (evidence, no option: {SECTION}, is what a "
                f"person checks who writes a source that could have one):", *[
        f"  {b['source']}: {len(b['slow'])} slow queries ({', '.join(b['slow'][:6])}), {b['slow_share']:.0%} of the slow "
        f"runs; the gate reads {', '.join(b['fields']) or 'no field'}; {b['why']}"
        + ("" if b["inherited"] else ". The gate is a joined source's: a new source over this table cannot declare it")
        for b in found]] if found else []


def gated(files: dict[str, str]) -> bool:
    """Whether any of these files (model_files) has an access gate."""
    return any(GATED.search(t) for t in files.values())


def model_files(package: pathlib.Path) -> dict[str, str]:
    """A package's files that say who can query what: path -> text. publisher.json is there without its version and
    its materialization settings, which a latency edit may change."""
    out = {f.relative_to(package).as_posix(): f.read_text(errors="surrogateescape")
           for f in [*config.malloy_files(package), *package.glob("publisher.json"), *(
               n for n in sorted(package.rglob("*.malloynb"))
               if config.is_model_file(package, n.relative_to(package).as_posix()))]}
    if "publisher.json" in out:
        try:
            said = json.loads(out["publisher.json"])
            out["publisher.json"] = json.dumps({k: v for k, v in said.items() if k not in ("version", "materialization")})
        except (ValueError, AttributeError):
            pass
    return out


def last_commit(package: pathlib.Path) -> dict[str, str] | None:
    """model_files as the package's last commit has them. None when git has none."""
    git = lambda *w: subprocess.run(["git", "-C", str(package), *w], capture_output=True)  # noqa: E731
    with tempfile.TemporaryDirectory() as d:
        for f in git("ls-tree", "-rz", "--name-only", "HEAD", ".").stdout.decode().split("\0"):
            # The last two are how config.is_model_file knows another package's folder, or an eval set's.
            if f.endswith((".malloy", ".malloynb", "publisher.json", "cases.jsonl")):
                to = pathlib.Path(d) / f
                to.parent.mkdir(parents=True, exist_ok=True)
                to.write_bytes(git("show", f"HEAD:./{f}").stdout)
        return model_files(pathlib.Path(d)) or None


def refusal(before: dict[str, str] | None, after: dict[str, str]) -> str | None:
    """Why a person must write this edit, or None. `before` and `after` are model_files (None: not known). In a package
    where any file has an access gate, every change to the model's code is refused, and so is one to a gate."""
    if not gated(before or {}) and not gated(after):
        return None
    if before is None:
        return ("a person must write this: the package has an access gate, and the model before the edit could not be read, "
                "so what the edit changes is not known. Fix: commit the model before you edit it")
    imports = lambda text: rules.bare_imports(rules.code_words(text))[1]  # noqa: E731
    changed = sorted({*rules.code_changed(before, after),
                      *(f for f, t in after.items() if imports(t) - imports(before.get(f, "")))})
    return changed and (
        f"a person must write this: the package has an access gate, and the edit changes the model's code, or who may read it, in "
        f"{', '.join(changed)}. Nothing here can tell whether each caller would still see only their own rows. Fix: put "
        f"the model back but for #(materialize), #(rollup) and #(extract) on what it already has, and suggest the rest in "
        f"the reply ({SECTION})") or None
