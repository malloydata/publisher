"""A distribution laid out as an installer leaves it, for the tests of the source registry: modules and a `<name>-<version>.dist-info/`."""
from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path

GROUP = "malloy_publisher.dlt_sources"

# A source that sets its own manifest and yields one row, so the child can plan and pull it.
SOURCE = '''
import dlt

MANIFEST = {"settings": {}, "secrets": {}, "streams": [{"name": "items", "mode": "replace", "key": None, "cursor": None}]}


@dlt.source(name="fixture")
def fixture():
    @dlt.resource(name="items", write_disposition="replace")
    def items():
        yield {"id": 1}

    return items
'''


def hash_of(data: bytes) -> str:
    return "sha256=" + base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()


def install(
    root: Path,
    dist: str,
    version: str,
    entries: dict[str, str],
    modules: dict[str, str] | None = None,
    *,
    group: str = GROUP,
    record: bool = True,
    editable: bool = False,
    stamp: str = "",
    unlisted: bool = False,
    empty: bool = False,
    named: bool = True,
    entry_text: str | None = None,
) -> None:
    """Files under `root`: each of `modules` (name to text), and the dist-info with `entries` (source name to `module:function`) in `group`.

    `stamp` goes in the files that differ between installs of one wheel: the dist-info's `WHEEL` and a `../` console script.
    `unlisted` leaves the modules out of `RECORD`, `empty` writes a `RECORD` with no rows, `named` false leaves `Name` out of `METADATA`,
    and `entry_text` is the whole of `entry_points.txt` in place of `entries`."""
    files = {f"{name}.py": text.encode() for name, text in (modules or {}).items()}
    info = f"{dist}-{version}.dist-info"
    meta = {
        f"{info}/METADATA": f"Metadata-Version: 2.1\n{f'Name: {dist}' if named else 'Summary: none'}\nVersion: {version}\n".encode(),
        f"{info}/WHEEL": f"Wheel-Version: 1.0\nGenerator: {stamp}\n".encode(),
        f"{info}/entry_points.txt": (entry_text if entry_text is not None else f"[{group}]\n" + "".join(f"{name} = {value}\n" for name, value in entries.items())).encode(),
    }
    if editable:
        meta[f"{info}/direct_url.json"] = json.dumps({"url": "file:///src", "dir_info": {"editable": True}}).encode()
    for path, data in {**files, **meta}.items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
    if record:
        rows = [(path, hash_of(data)) for path, data in {**({} if unlisted else files), **meta}.items()]
        rows.append((f"../../bin/{dist}", hash_of(stamp.encode())))  # a console script, which holds the venv's path
        rows.append((f"{info}/RECORD", ""))
        (root / info / "RECORD").write_text("" if empty else "".join(f"{path},{digest},\n" for path, digest in rows))
