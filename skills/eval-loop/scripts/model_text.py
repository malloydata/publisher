"""The model's text, kept in the run's folder, so an edit can be undone whatever became of the git history.

R names each state of the model's files by its git tree. git holds that tree only in the repository the files are
in, and a host that commits the draft may also rewrite its history, which removes the commits and the trees. So
each tree R names is kept here as well (`keep`), under `<out>/model_text/`:

  trees/<tree>   the tree's whole listing, as `git ls-tree -r -z` prints it
  files/<blob>   the text of each of the model's files, named by the hash of what it holds

`revive` makes a tree git no longer has again from them, under the same id: a git id is the hash of the content, so
the same id is the same text. A file over MAX_FILE (data, not a model) and one in a held-out folder are listed and
their text is not kept: the callers take those from git, and say so.
"""
from __future__ import annotations

import hashlib
import os
import pathlib
import subprocess
import tempfile

import ledger

DIR = "model_text"
MAX_FILE = 1_000_000


def _git(repo: pathlib.Path, *args: str, stdin: bytes = b"", env: dict | None = None) -> bytes | None:
    try:
        p = subprocess.run(["git", "-C", str(repo), *args], input=stdin, capture_output=True, env=env)
    except OSError:
        return None
    return p.stdout if p.returncode == 0 else None


def _write(f: pathlib.Path, body: bytes) -> None:
    """Whole or not at all: a file cut short by a stop is never read as the text."""
    f.parent.mkdir(parents=True, exist_ok=True)
    part = f.with_name(f"{f.name}.{os.getpid()}.part")
    part.write_bytes(body)
    os.replace(part, f)


def sealed(path: str) -> bool:
    """Whether a path is in a set's sealed folder, this run's set or any other: its text is never kept here."""
    return ledger.SEALED in path.lower().split("/")


def _listed(raw: bytes) -> list[tuple[str, str, str]]:
    """(mode, blob, path) of each file of a listing."""
    rows = [x.split(b"\t", 1) for x in raw.split(b"\0") if x]
    return [(*(os.fsdecode(w) for w in meta.split()[::2]), os.fsdecode(path)) for meta, path in rows]


def keep(out: pathlib.Path, repo: pathlib.Path, tree: str, paths: list[str]) -> None:
    """Keep `tree`, which git has now: its listing, and the text of the model's files (`paths`, git's pathspec
    from `repo`). The listing is written last, so a tree listed here has its text here."""
    listing = out / DIR / "trees" / tree
    if listing.is_file():
        return
    raw = _git(repo, "ls-tree", "-r", "-z", "--full-tree", tree)
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "GIT_INDEX_FILE": str(pathlib.Path(tmp) / "index")}
        mine = _git(repo, "read-tree", tree, env=env) is not None and \
            _git(repo, "ls-files", "-z", "--full-name", "--", *paths, env=env)
    if raw is None or not isinstance(mine, bytes):
        return
    model = {os.fsdecode(p) for p in mine.split(b"\0") if p}
    want = sorted({blob for mode, blob, path in _listed(raw) if path in model and mode != "160000"
                   and not sealed(path) and text(out, blob) is None})
    sizes = (_git(repo, "cat-file", "--batch-check=%(objectname) %(objectsize)", stdin="\n".join(want).encode())
             or b"").decode().split("\n") if want else []
    small = [n for n, size in (x.split() for x in sizes if x) if size.isdigit() and int(size) <= MAX_FILE]
    got = _git(repo, "cat-file", "--batch", stdin="\n".join(small).encode()) if small else b""
    at = 0
    for _ in small:
        end = (got or b"").find(b"\n", at)
        if end < 0:
            return
        blob, _, size = got[at:end].split()
        _write(out / DIR / "files" / blob.decode(), got[end + 1:end + 1 + int(size)])
        at = end + 2 + int(size)
    _write(listing, raw)


def text(out: pathlib.Path, blob: str) -> bytes | None:
    """The text kept under this hash; None when none is, or what is there no longer has that hash (a damaged file)."""
    try:
        body = (out / DIR / "files" / blob).read_bytes()
    except OSError:
        return None
    # git's own hash of a file: 40 characters, or 64 in a repository of the newer kind.
    said = (hashlib.sha256 if len(blob) == 64 else hashlib.sha1)(b"blob %d\0" % len(body) + body).hexdigest()
    return body if said == blob else None


def hold(out: pathlib.Path, repo: pathlib.Path, path: str, blob: str) -> bool:
    """Whether the text of the file at `path` is kept here, kept now from git when it was not. One over MAX_FILE is
    not (its size is asked for before it is read), nor one in a sealed folder."""
    if sealed(path):
        return False
    if text(out, blob) is None:
        size = (_git(repo, "cat-file", "-s", blob) or b"").strip()
        if not size.isdigit() or int(size) > MAX_FILE:
            return False
        body = _git(repo, "cat-file", "blob", blob)
        if body is None:
            return False
        _write(out / DIR / "files" / blob, body)
    return text(out, blob) is not None


def revive(out: pathlib.Path, repo: pathlib.Path, tree: str) -> bool:
    """Whether git has `tree` in `repo`, made again from what is kept here when it no longer did. A text that is not
    kept, or is damaged, is listed by its hash alone, so reading it from git fails."""
    if _git(repo, "cat-file", "-e", f"{tree}^{{tree}}") is not None:
        return True
    try:
        raw = (out / DIR / "trees" / tree).read_bytes()
    except OSError:
        return False
    for blob in {b for _, b, _ in _listed(raw)}:
        body = text(out, blob)
        if body is not None:
            _git(repo, "hash-object", "-w", "--stdin", stdin=body)
    with tempfile.TemporaryDirectory() as tmp:
        env = {**os.environ, "GIT_INDEX_FILE": str(pathlib.Path(tmp) / "index")}
        # --missing-ok: a file whose text is not kept is listed by its hash alone.
        return _git(repo, "update-index", "-z", "--index-info", stdin=raw, env=env) is not None and \
            (_git(repo, "write-tree", "--missing-ok", env=env) or b"").decode().strip() == tree
