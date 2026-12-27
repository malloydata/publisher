"""Pin, for a query set: a Workload from a workload.jsonl, and a Subject. Stdlib only.

The frame's Pin (pin.py) reads a question set; a query set is a different
file, so this adds only what it needs. The items are the query replay's own
reading of the file (`query_replay.workload`: one per query, same query
merged, counts added). The version is the hash the replay already records as
`workloadSha` (`workload_sha`, which query_replay calls). The Subject is the
served package's content hash and the server; a replay does not search, so
its search mode is "" and no search gate is waited on.
"""
from __future__ import annotations

import argparse
import hashlib
import pathlib

from boxes import pin, values

import publisher_rest  # noqa: E402


def workload_sha(path: pathlib.Path) -> str:
    """A query set's version: the sha256 of the file as written."""
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def workload(path: pathlib.Path, default_model: str | None = None, name: str | None = None) -> values.Workload:
    """The queries of a workload file, and its version. Fails closed: no
    file, no queries, or a query with no model path is no pin."""
    import query_replay  # noqa: E402  (imports this module; read here, at call time)
    path = pathlib.Path(path)
    if not path.is_file():
        raise pin.PinRefused(f"{path} does not exist, so there is no query set to pin.",
                             "--queries must name a workload.jsonl.")
    items = query_replay.workload(path, default_model)
    if not items:
        raise pin.PinRefused(f"{path} holds no query.", 'write one JSON object per line: {"query": "run: ..."}.')
    missing = [q["qid"] for q in items if not q.get("modelPath")]
    if missing:
        raise pin.PinRefused(f"no model path for {', '.join(missing[:5])}.",
                             "give each line a modelPath, or pass --model-path <file>.malloy.")
    # A query's key is a base replay's rows, not in the file: no golden_sha.
    shas = pin.shas_of(items, [{}] * len(items))
    items_version, goldens_version = values.versions(shas)
    return values.Workload(set_name=name or path.parent.name or path.stem, version=workload_sha(path),
                           items=items, set_dir=str(path), items_version=items_version,
                           goldens_version=goldens_version, shas=shas)


def workload_of_run(run_dir: pathlib.Path) -> values.Workload:
    """The queries a finished replay ran, as the Workload it measured: one
    per row of its results.jsonl (query_replay.queries_from), at the version
    its run.json pinned (`workloadSha`, the query file's hash; the folder's
    own name when it replayed a run, not a file). Asks no server."""
    import json
    import query_replay  # noqa: E402  (imports this module; read here, at call time)
    run_dir = pathlib.Path(run_dir)
    meta = json.loads((run_dir / "run.json").read_text())
    # A replay that stopped before writing its results ran no query to record.
    items = query_replay.queries_from(run_dir, meta.get("modelPath")) \
        if meta.get("phase") == query_replay.PHASE and (run_dir / "results.jsonl").is_file() else []
    shas = pin.shas_of(items, [{}] * len(items))
    items_version, goldens_version = values.versions(shas)
    return values.Workload(set_name=meta.get("setName") or run_dir.name,
                           version=meta.get("workloadSha") or f"run:{meta.get('fromRun') or run_dir.name}",
                           items=items, set_dir=str(run_dir), items_version=items_version,
                           goldens_version=goldens_version, shas=shas)


def subject_of_run(meta: dict) -> values.Subject:
    """What a finished replay ran against, from the pins in its run.json: the
    served package's hash and the server. A replay does not search. A server
    that did not say what it served (an unversioned package on an older
    Publisher) leaves the hash empty: the replay still happened, and is
    recorded; its Subject says it is not known."""
    pv = meta.get("packageVersion") if isinstance(meta.get("packageVersion"), dict) else {}
    content = meta.get("packageSha") or pv.get("contentHash") or meta.get("modelSha") or ""
    return values.Subject(content_hash=content, environment=meta.get("environment") or "",
                          package=meta.get("package") or "", model_path=meta.get("modelPath") or "",
                          mcp_url="", publisher=meta.get("publisher") or "", search_mode="", gate="",
                          version_id=pv.get("id"))


def rehash(w: values.Workload) -> tuple[bool, str]:
    """(unchanged, the version now) of the file the workload was pinned from.
    A Workload pinned from a finished replay (workload_of_run: its `set_dir`
    is the run's folder) is the queries that replay ran, which cannot move:
    it is unchanged. So a replay R recorded can be scored again from the
    record (box.py score, box.py redo)."""
    where = pathlib.Path(w.set_dir)
    if where.is_dir() or (not where.is_file() and str(w.version).startswith("run:")):
        return True, w.version
    now = workload_sha(where)
    return now == w.version, now


def subject(publisher: str, environment: str, package: str, model_path: str = "") -> values.Subject:
    """What the server serves for the package. Refuses when it does not say."""
    server = argparse.Namespace(publisher=publisher, environment=environment, package=package)
    content = pin.served_hash(server)
    if not content:
        raise pin.PinRefused(f"{publisher} did not say what it serves for {environment}/{package} "
                             f"(no sourceContentSha).",
                             "check the package loaded (GET /api/v0/status, loadErrors), then pin again.")
    version = publisher_rest.package_version(publisher, environment, package).get("id")
    return values.Subject(content_hash=content, environment=environment, package=package, model_path=model_path,
                          mcp_url="", publisher=publisher, search_mode="", gate="", version_id=version)


def workload_now(a: argparse.Namespace, st: object, w: values.Workload) -> tuple[values.Workload, str]:
    """The Workload to score with: `w`, when its query file has not moved since it was pinned."""
    same, now = rehash(w)
    if not same:
        raise SystemExit(f"Refused: {w.set_dir} is at version {now[:12]}, and the workload measured was "
                         f"{w.version[:12]}.\nFix: pin and measure the query set as it is now.")
    return w, ""
