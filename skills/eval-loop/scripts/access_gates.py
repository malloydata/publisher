"""Whether a package says who may read which rows: its access gates, read from its files' text."""
import json
import pathlib
import re

import config

# A gate's tag in any brackets, on a line of its own, after code or as a block. Read from the raw text, so one in a
# comment counts too: a package read as gated by mistake costs a person's time, and the other way round costs rows.
GATED = re.compile(r"#+\|?\s*(?:[(\[{<]\s*secure|[(\[{<]?\s*(?:access_filter|authorize))\b", re.I)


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
