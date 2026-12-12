"""Pin: fix what is measured and what it is measured on. Stdlib only.

In: a set folder and the server its eval.toml names. Out: a Workload (the
items with no key, and the set's version, `ledger.dataset_sha`) and a
Subject (the served package's `sourceContentSha`, the server, and the search
mode the readiness gate finds). Pin writes nothing into the set and changes
nothing on the server. It fails closed: no version or no content hash, no
pin. `rehash` takes the workload's hash again, so a run can say whether the
set moved under it.
"""
from __future__ import annotations

import argparse
import json
import pathlib
from typing import Any

from boxes import pin_rules, values

import check_findable  # noqa: E402
import config  # noqa: E402
import ledger  # noqa: E402
import publisher_rest  # noqa: E402
import run_baseline as rb  # noqa: E402
from import_cases import search_target_findings  # noqa: E402


class PinRefused(SystemExit):
    def __init__(self, why: str, fix: str):
        super().__init__(f"Refused: {why}\nFix: {fix}")


def item_of(case: dict[str, Any]) -> dict[str, Any]:
    """A case with every key field left out: only values.ITEM_FIELDS, each
    search target's values.TARGET_FIELDS, and of its `context` only
    values.CONTEXT_FIELDS."""
    item = {k: case[k] for k in values.ITEM_FIELDS if k in case}
    if "context" in item:
        context = {k: v for k, v in (item["context"] or {}).items() if k in values.CONTEXT_FIELDS}
        if context:
            item["context"] = context
        else:
            del item["context"]
    if isinstance(case.get("searchTargets"), list):
        item["searchTargets"] = [{k: t[k] for k in values.TARGET_FIELDS if k in t}
                                 for t in case["searchTargets"] if isinstance(t, dict)]
    return item


def workload(set_dir: pathlib.Path) -> values.Workload:
    """The set's items and version. Its targets are checked by the one
    validator for `searchTargets` (import_cases.search_target_findings), on
    the items with their keys already left out."""
    path = set_dir / "cases.jsonl"
    if not path.is_file():
        raise PinRefused(f"{path} does not exist, so there is no workload to pin.",
                         "--set must be a set folder holding cases.jsonl.")
    items = [item_of(c) for c in ledger.read_jsonl(path)]
    problems = [p for it in items if it.get("searchTargets")
                for p in search_target_findings(it, "cases.jsonl", it.get("qid") or "<no qid>")]
    if problems:
        raise PinRefused(f"{path}: {len(problems)} problem(s): " + "; ".join(problems[:3]),
                         "correct the cases, then pin again.")
    version = ledger.dataset_sha(set_dir)
    meta = json.loads((set_dir / "set.json").read_text()) if (set_dir / "set.json").is_file() else {}
    return values.Workload(set_name=meta.get("name") or set_dir.name, version=version, items=items,
                           set_dir=str(set_dir))


def rehash(w: values.Workload, set_dir: pathlib.Path) -> tuple[bool, str]:
    """(unchanged, the version now)."""
    now = ledger.dataset_sha(set_dir)
    return now == w.version, now


def server_of(set_dir: pathlib.Path) -> argparse.Namespace:
    """The model server the set's eval.toml names, in the shape the readiness gate reads."""
    cfg = config.load(set_dir)
    meta = cfg.set_meta
    return argparse.Namespace(
        environment=cfg.need(None, "model", "environment", "--environment"),
        package=cfg.need(None, "model", "package", "--package"),
        mcp_url=cfg.model_mcp_url(), publisher=cfg.model_publisher(), mcp_headers={},
        model_path=meta.get("targetModelPath") or "")


def served_hash(server: argparse.Namespace) -> str | None:
    return publisher_rest.package_identity(server.publisher, server.environment,
                                           server.package).get("sourceContentSha")


def fields(server: argparse.Namespace) -> tuple[list[dict[str, Any]] | None, str | None]:
    """The served model's fields (check_findable.field_facts), through the
    stale check every reader of the compiled model goes through
    (check_findable.current_entities), and a warning when they were not read."""
    def read(url: str, env: str, pkg: str) -> list[dict[str, Any]] | None:
        return check_findable.field_facts(url, env, pkg, server.model_path)
    return check_findable.current_entities(server.publisher, server.environment, server.package, read=read)


def subject(server: argparse.Namespace, stall_window: float = pin_rules.STALL_WINDOW_S,
            pause: float = pin_rules.PROBE_PAUSE_S) -> values.Subject:
    """What the server is serving and how it searches. Ready is Pin's one
    check (`pin_rules.ready`): not stale, and search steady. Its mode is the
    one the check read, with a server that has no embedding provider read as
    `lexical`, which is how every call it answers ranks."""
    model = pin_rules.model_state(server.publisher, server.environment, server.package)
    ready, gate, mode = pin_rules.ready(lambda: rb.retrieval_probe(server), model=model,
                                        where=(server.publisher, server.environment, server.package),
                                        stall_window=stall_window, pause=pause)
    if not ready:
        raise PinRefused(f"search is not ready on {server.mcp_url}: {gate}",
                         "wait for the index, or fix what the gate names, then pin again.")
    content = served_hash(server)
    if not content:
        raise PinRefused(f"{server.publisher} did not say what it serves for "
                         f"{server.environment}/{server.package} (no sourceContentSha).",
                         "check the package loaded (GET /api/v0/status, loadErrors), then pin again.")
    version = publisher_rest.package_version(server.publisher, server.environment, server.package).get("id")
    return values.Subject(content_hash=content, environment=server.environment, package=server.package,
                          model_path=server.model_path, mcp_url=ledger.public_url(server.mcp_url) or "",
                          publisher=server.publisher, search_mode=mode or "lexical", gate=gate,
                          version_id=version)
