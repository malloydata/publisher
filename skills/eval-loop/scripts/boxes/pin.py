"""Pin: fix what is measured and what it is measured on. Stdlib only.

In: a set folder and the server its eval.toml names. Out: a Workload (the
items with no golden, and the set's version, `ledger.dataset_sha`) and a
Subject (the served package's `sourceContentSha`, the server, and the search
mode the readiness gate finds). Pin writes nothing into the set and changes
nothing on the server. It fails closed: no version or no content hash, no
pin. `rehash` takes the workload's hash again, so a run can say whether the
set moved under it.
"""
from __future__ import annotations

import argparse
import dataclasses
import json
import pathlib
import subprocess
from typing import Any

from boxes import golden_rules, measure_rules, pin_rules, values

import check_findable  # noqa: E402
import config  # noqa: E402
import golden_rows  # noqa: E402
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


def fixed_part_of(set_dir: pathlib.Path, case: dict[str, Any]) -> dict[str, Any]:
    """What a case's golden_sha covers: its golden's fixed part
    (golden_rules.fixed_part). A held-out golden is sealed in the working
    file; it is read back for the hash alone (ledger.read_cases), which says
    nothing of it. Rows it keeps in a file are part of it, by their hash.
    Raises golden_rows.GoldenRowsError when that file cannot be read."""
    if case.get("keySealed"):
        sealed = ledger.sealed_keys(set_dir)
        case = ledger.unseal(case, sealed)
    part = golden_rules.fixed_part(case)
    rows = golden_rows.rows_sha(case.get("golden"), set_dir, str(case.get("qid"))) if part else None
    return {**part, "rowsSha": rows} if rows else part


def shas_of(items: list[dict[str, Any]], keys: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each item's `item_sha` and `golden_sha` (values.Workload). `keys` are
    the goldens' fixed parts (golden_rules.fixed_part): a new route, new needs
    or a promotion never change a golden_sha."""
    return [{"qid": it.get("qid"), "item_sha": values.sha(it), "golden_sha": values.sha(k) if k else ""}
            for it, k in zip(items, keys)]


# A route as a Routes value keeps it (values.Routes).
ROUTE_KEYS = ("query", "reading", "source", "view", "joins", "fields", "needs", "state", "note")
# Where the route came from (golden_rules.ROUTE_ORIGINS), in a word and in words, and for a copy the file
# its query went to and how the copy is built on its source.
ROUTE_ORIGIN_KEYS = golden_rules.ORIGIN_KEYS


def routes(set_dir: pathlib.Path, w: values.Workload, s: values.Subject) -> values.Routes:
    """The routes and needs Golden keeps for this model version: each
    workload item's line in the set's routes files for the Subject's content
    hash (golden_routes.py). An item with none has no entry; Pin changes
    nothing, so a model version nobody checked has an empty Routes. A line
    that waits for the golden agent to write the routes again
    (golden_rules.AWAITING_REWRITE) is no entry either: until it does, nothing
    says how the question is answered on this version."""
    return values.Routes(workload_id=w.id, subject_id=s.id, content_hash=s.content_hash,
                         items=route_items(set_dir, w, s.content_hash))


def route_items(set_dir: pathlib.Path, w: values.Workload, content_hash: str) -> list[dict[str, Any]]:
    """A Routes value's items: the set's routes lines on one model version, each with its golden's hash."""
    import golden_routes  # noqa: E402
    lines = {q: x for q, x in golden_routes.routes_for(set_dir, content_hash).items()
             if x.get("action") != golden_rules.AWAITING_REWRITE}
    shas = {x["qid"]: x.get("golden_sha") or "" for x in w.shas}
    return [{"qid": q, "golden_sha": shas.get(q, ""), "state": lines[q].get("state") or "",
             "routes": [{**{k: r.get(k) for k in ROUTE_KEYS}, "origin": golden_rules.origin_of(r),
                         **{k: r[k] for k in ROUTE_ORIGIN_KEYS if k != "origin" and r.get(k)}}
                        for r in lines[q].get("routes") or []],
             "missing": lines[q].get("missing") or [],
             **({"checked_at": lines[q]["checkedAt"]} if lines[q].get("checkedAt") else {})}
            for q in sorted(lines) if q in shas]


# The fields of an item that make it another question under the same qid. Its split, its tags, whose searches
# it is measured with and how many tries it takes do not.
ASKED = tuple(k for k in values.ITEM_FIELDS if k not in ("qid", "split", "tags", "searchesFrom", "tries"))


def shared_questions(st: Any, workload_id: str, w: values.Workload) -> set[str]:
    """The questions of `w` another stored Workload asks too, word for word (ASKED). A qid is unique in one set
    only: two sets of one package may both have a `q1`. Empty when the record does not hold that Workload:
    nothing then says what its questions were."""
    if workload_id == w.id:
        return {it["qid"] for it in w.items}
    asked = lambda it: values.sha({k: it[k] for k in ASKED if it.get(k)})  # noqa: E731
    theirs = {r["qid"]: asked(json.loads(r["item_json"])) for r in st.rows("workload_item", workload_id=workload_id)}
    return {it["qid"] for it in w.items if theirs.get(it["qid"]) == asked(it)}


def of_these_questions(st: Any, got: values.Routes | None, w: values.Workload) -> values.Routes | None:
    """`got`, stored for whichever set was measured last, with only the routes of questions `w` asks too."""
    if got is None:
        return None
    mine = shared_questions(st, got.workload_id, w)
    items = [it for it in got.items if it["qid"] in mine]
    return got if len(items) == len(got.items) else dataclasses.replace(got, workload_id=w.id, items=items)


def of_these_goldens(got: values.Routes, set_dir: pathlib.Path | str | None, w: values.Workload,
                     only_held: bool = False) -> values.Routes:
    """`got` with only the routes checked against the goldens of `w`. A Workload keeps its id when a golden is
    repaired, so the newest Routes stored for it may say how the golden before the repair is reached. Such a
    question, and one `got` does not hold, is read from the set's routes files, which hold it once it was
    checked again; with none there it has no route and cannot be judged. `only_held` adds no question `got`
    does not hold: a Scorecard made again reads what it read, not a route written since."""
    shas = {x["qid"]: x.get("golden_sha") or "" for x in w.shas}
    old = {it["qid"] for it in got.items if it["qid"] in shas and (it.get("golden_sha") or "") != shas[it["qid"]]}
    wanted = old if only_held else set(shas) - {it["qid"] for it in got.items} | old
    again = [it for it in route_items(pathlib.Path(set_dir), w, got.content_hash) if it["qid"] in wanted] \
        if set_dir and wanted else []
    if not old and not again:
        return got
    return dataclasses.replace(got, workload_id=w.id, items=sorted(
        [it for it in got.items if it["qid"] not in old] + again, key=lambda it: it["qid"]))


def routes_now(st: Any, set_dir: pathlib.Path | str | None, w: values.Workload, s: values.Subject) -> values.Routes:
    """The Routes of one Subject as Score may read them, storing nothing: the newest stored for it, each of a
    question of this set (of_these_questions) and still of its golden (of_these_goldens), else those of the
    set's routes files (`routes`)."""
    got = (st.routes_of(w.id, s.id) or of_these_questions(st, st.routes_of(None, s.id), w)) \
        if st is not None else None
    return of_these_goldens(got, set_dir, w) if got is not None else routes(pathlib.Path(set_dir), w, s)


def routes_for(st: Any, set_dir: pathlib.Path | str | None, w: values.Workload, subject_id: str,
               named: str | None = None) -> values.Routes | None:
    """The Routes Score reads for a Measurement: those `named`, or routes_now, stored when the record does not
    hold them, so the Scorecard's parent is in the record. None when neither the store nor the set holds a
    route of these goldens for this model version."""
    if st is None:
        return None
    try:
        got = of_these_goldens(st.routes(named), set_dir, w, only_held=True) if named else routes_now(
            st, set_dir, w, st.subject(subject_id))
    except Exception:  # noqa: BLE001 -- a subject not in the store, or no set: no routes, said per item
        if named:
            raise
        return None
    if not got.items:
        return None
    if not st.rows("routes", routes_id=got.id):
        st.write_routes(got)
    return got


def workload(set_dir: pathlib.Path) -> values.Workload:
    """The set's items and version. Its targets are checked by the one
    validator for `searchTargets` (import_cases.search_target_findings), on
    the items with their goldens already left out."""
    path = set_dir / "cases.jsonl"
    if not path.is_file():
        raise PinRefused(f"{path} does not exist, so there is no workload to pin.",
                         "--set must be a set folder holding cases.jsonl.")
    # The rows as written: a held-out golden stays sealed, so its hash is the seal's.
    cases = ledger.read_jsonl(path)
    items = [item_of(c) for c in cases]
    problems = [p for it in items if it.get("searchTargets")
                for p in search_target_findings(it, "cases.jsonl", it.get("qid") or "<no qid>")]
    if problems:
        raise PinRefused(f"{path}: {len(problems)} problem(s): " + "; ".join(problems[:3]),
                         "correct the cases, then pin again.")
    version = ledger.dataset_sha(set_dir)
    meta = json.loads((set_dir / "set.json").read_text()) if (set_dir / "set.json").is_file() else {}
    parts, unread, held = [], [], 0
    for c in cases:
        try:
            parts.append(fixed_part_of(set_dir, c))
        except golden_rows.GoldenRowsError as exc:
            held += ledger.is_held_out(c)
            unread += [] if ledger.is_held_out(c) else [str(exc)]
    if unread or held:
        raise PinRefused("a golden keeps its rows in a file that cannot be read, so nothing can score its question: "
                         + "; ".join([*unread[:3], *([f"{held} held-out question(s)"] if held else [])]),
                         "put the file at the golden's `path` (pull_set.py --base <a folder that has it>), or give "
                         "the golden a `value`.")
    shas = shas_of(items, parts)
    items_version, goldens_version = values.versions(shas)
    return values.Workload(set_name=meta.get("name") or set_dir.name, version=version, items=items,
                           set_dir=str(set_dir), items_version=items_version, goldens_version=goldens_version,
                           shas=shas)


def rehash(w: values.Workload, set_dir: pathlib.Path) -> tuple[bool, str]:
    """(unchanged, the version now)."""
    now = ledger.dataset_sha(set_dir)
    return now == w.version, now


def moved(w: values.Workload, now: values.Workload) -> dict[str, list[str]]:
    """The items and the goldens that changed between a pinned workload and the
    set now: {"items": [qid, ...], "keys": [qid, ...]}, an item added or gone
    counted as an item change. Empty lists when nothing moved, or when the
    pinned workload has no hashes (then only `rehash` can tell)."""
    a = {x["qid"]: x for x in w.shas}
    b = {x["qid"]: x for x in now.shas}
    if not a:
        return {"items": [], "keys": []}
    items = sorted(q for q in set(a) | set(b) if q not in a or q not in b or a[q]["item_sha"] != b[q]["item_sha"])
    keys = sorted(q for q in set(a) & set(b) if q not in items and a[q]["golden_sha"] != b[q]["golden_sha"])
    return {"items": items, "keys": keys}


def server_of(set_dir: pathlib.Path) -> argparse.Namespace:
    """The model server the set's eval.toml names, in the shape the readiness gate reads."""
    cfg = config.load(set_dir)
    meta = cfg.set_meta
    return argparse.Namespace(
        environment=cfg.need(None, "model", "environment", "--environment"),
        package=cfg.need(None, "model", "package", "--package"),
        mcp_url=cfg.model_mcp_url(), publisher=cfg.model_publisher(), mcp_headers={},
        model_path=meta.get("targetModelPath") or "", model_repo=cfg.get("model", "repo") if cfg.path else None)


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
    `lexical`, which is how every call it answers ranks, and with `+model`
    when its answer names a chat model that picks the fields
    (measure_rules.pinned_mode). So a server whose model picks is another
    Subject than the same model served with none, and a run whose server
    changes mode is refused as any other change of the Subject is."""
    model = pin_rules.model_state(server.publisher, server.environment, server.package)
    seen: dict[str, Any] = {}
    ready, gate, mode = pin_rules.ready(lambda: rb.retrieval_probe(server, seen), model=model,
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
                          publisher=server.publisher, search_mode=measure_rules.pinned_mode(mode, seen.get("payload")),
                          gate=gate,
                          version_id=version)


def search_mode(server: argparse.Namespace) -> str | None:
    """How the server searches now, from one cheap probe (measure_rules.pinned_mode): how it ranks, with
    `+model` when its answer names a chat model that picks the fields. None when the probe ranked nothing
    (the index is still building, or the server answered an error): the readiness check says why."""
    seen: dict[str, Any] = {}
    mode, _ = rb.retrieval_probe(server, seen)
    if mode in ("indexing", "error") or not isinstance(seen.get("payload"), dict):
        return None
    return measure_rules.pinned_mode(mode, seen["payload"])


def subject_of_run(run: dict[str, Any]) -> values.Subject:
    """The Subject an answer run measured, from the pins it wrote into its
    run.json (what it served, the server, the search mode its gate read). It
    asks no server: the run is over."""
    pv = run.get("packageVersion") if isinstance(run.get("packageVersion"), dict) else {}
    # The served package's hash when the run read one, else its version's
    # hash of every file, else the hash of the model files it pinned.
    content = run.get("packageSha") or pv.get("contentHash") or run.get("modelSha")
    if not content:
        raise PinRefused("the run's run.json names no packageSha, packageVersion or modelSha, so what it "
                         "measured is not known.", "measure a run that run_baseline.py finished.")
    return values.Subject(content_hash=content, environment=run.get("environment") or "",
                          package=run.get("package") or "", model_path=run.get("modelPath") or "",
                          mcp_url=ledger.public_url(run.get("mcpUrl")) or "", publisher=run.get("publisher") or "",
                          # How its searches were ranked, and whether the server's model picked the fields:
                          # the one model every answer of the run named (run_baseline.models_of_run).
                          # A run some of whose answers named no model ("off": the picking step did not
                          # answer for them) was still measured on a server set to pick: its mode is that,
                          # and Score marks those tries (measure_rules.unpicked).
                          search_mode=(run.get("retrievalMode") or "lexical") + (
                              measure_rules.MODEL_PICKED if any(
                                  x not in ("", "off") for x in (
                                      run["retrievalJudgeModel"] if isinstance(run.get("retrievalJudgeModel"), list)
                                      else [run.get("retrievalJudgeModel") or ""])) else ""),
                          gate=json.dumps(run.get("retrievalGate"), sort_keys=True) if isinstance(
                              run.get("retrievalGate"), (dict, list)) else str(run.get("retrievalGate") or ""),
                          version_id=pv.get("id"), model_repo=run.get("modelRepo") or "",
                          model_commit=run.get("modelGitSha") or "")


def workload_now(a: argparse.Namespace, st: Any, w: values.Workload) -> tuple[values.Workload, str]:
    """The Workload to score a Measurement of `w` with: the set as it is now
    (`a.set`). A Measurement reads the items only, so a golden repair since it was
    measured is scored with the goldens as they are now (that Workload is
    stored, and the note names the goldens). Refuses when an item changed: that
    needs measuring again."""
    if not a.set:
        raise SystemExit("Refused: Score reads the goldens from the set: pass --set.")
    set_dir = pathlib.Path(a.set)
    same, now = rehash(w, set_dir)
    w_now = workload(set_dir)
    mv = moved(w, w_now)
    if mv["items"] or (not same and not w.shas) or (w.shas and w_now.id != w.id):
        raise SystemExit(f"Refused: {set_dir} is at version {now[:12]}, and the workload measured was "
                         f"{w.version[:12]}" + (f"; items changed: {', '.join(mv['items'][:10])}" if mv["items"] else "")
                         + ", so it was not measured on the set as it is now.\n"
                           "Fix: pin and measure the set as it is now.")
    if not mv["keys"]:
        return w, ""
    st.write_workload(w_now)
    return w_now, f"keys changed since it was pinned, scored as they are now: {', '.join(mv['keys'][:10])}"


def git(repo: pathlib.Path, *args: str) -> str | None:
    """A git command's output in `repo`, or None when it fails."""
    r = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=30)
    return r.stdout if r.returncode == 0 else None


def model_state(repo: pathlib.Path | None, leave_out: pathlib.Path | None = None) -> dict[str, Any]:
    """What it takes to serve the model in `repo` again: its commit, and when
    the tree is dirty the uncommitted change to tracked files (`git diff
    HEAD`, binary-safe) and the untracked files, which a diff cannot carry.
    `leave_out` is a folder inside the repo that is not the model (the set:
    its cases and keys). Empty values when `repo` is not a git repository."""
    if repo is None or not pathlib.Path(repo).is_dir():
        return {}
    repo = pathlib.Path(repo).resolve()
    commit = (git(repo, "rev-parse", "HEAD") or "").strip()
    if not commit:
        return {"model_repo": str(repo)}
    spec = ["--", "."]
    if leave_out is not None:
        try:
            spec.append(f":(exclude){pathlib.Path(leave_out).resolve().relative_to(repo)}")
        except ValueError:
            pass
    diff = git(repo, "diff", "--binary", "--no-color", "--no-ext-diff", "HEAD", *spec) or ""
    untracked = sorted(x for x in (git(repo, "ls-files", "--others", "--exclude-standard", *spec) or "").splitlines()
                       if x)
    return {"model_repo": str(repo), "model_commit": commit, "model_diff": diff,
            "model_diff_sha": values.sha(diff) if diff else "", "model_untracked": untracked}


def with_model(s: values.Subject, repo: pathlib.Path | None, leave_out: pathlib.Path | None = None) -> values.Subject:
    """The Subject with what it takes to serve it again (`model_state`). Its id does not change."""
    return dataclasses.replace(s, **model_state(repo, leave_out))


def rebuild_steps(s: values.Subject, candidate: values.Candidate | None = None, diff_file: str = "") -> list[str]:
    """The steps to serve a Subject's model again, or a Candidate applied to
    it: check out the commit, apply the stored uncommitted change, apply the
    Candidate's diff, serve the package, and check the content hash. Says what
    is missing when the record cannot rebuild it."""
    if not s.model_commit:
        return [f"Not rebuildable from the record: subject {s.id} was pinned without a model commit "
                f"(no [model] repo in eval.toml, or not a git repository). Only its content hash "
                f"{s.content_hash[:12]} names the model."]
    out = [f"In a clone of {s.model_repo}: git checkout {s.model_commit}"]
    if s.model_diff:
        out.append(f"Apply the uncommitted change pinned with it (sha {s.model_diff_sha}): git apply "
                   f"{diff_file or '<the diff: box.py subject --diff-out FILE>'}")
    if s.model_untracked:
        out.append(f"Add by hand the files git did not track when it was pinned; the record names them and does not "
                   f"keep them: {', '.join(s.model_untracked[:10])}")
    if candidate is not None and candidate.diff:
        out.append(f"Apply candidate {candidate.id}'s diff: git apply <box.py subject --candidate {candidate.id} "
                   f"--diff-out FILE>")
    if candidate is not None and candidate.tables:
        out.append(f"Add candidate {candidate.id}'s stored tables ({len(candidate.tables)}) as its simulate option "
                   f"describes, and build them")
    out.append(f"Serve {s.environment}/{s.package} from that tree with Publisher")
    if candidate is None:
        out.append(f"Check that GET /api/v0/environments/{s.environment}/packages/{s.package} answers "
                   f"sourceContentSha {s.content_hash}")
    else:
        out.append("Pin it (box.py pin): its content hash is the new Subject's")
    return [f"{n}. {x}" for n, x in enumerate(out, 1)]


# ---------------------------------------------------------------- who signs off, for a script that is not R
def run_signoff(section: Any, out: pathlib.Path | str | None = None) -> tuple[dict[str, str], str | None]:
    """(who signs off now, a note or None), for a script R did not hand the
    answer to: golden_routes.py resolve, and the run.json of an answer run.
    It is eval.toml's [signoff] (`section`, golden_rules.signoff), unless a
    workflow run is open in R's out folder: then it is what that run began
    with (golden_rules.signoff_in_force), so a setting changed during a run
    turns nothing on. The out folder is `out`, else $R_OUT, which R sets for
    everything it starts and the conductor's shell holds. A state there that
    cannot be read is refused (run_state): who signs would be a guess."""
    import os
    import run_state
    now, note = golden_rules.signoff(section)
    where = out or os.environ.get("R_OUT")
    st = run_state.read(where) if where else {}
    if not (st.get("workflow") and st.get("step")):
        return now, note
    pinned = st.get("signoff") if isinstance(st.get("signoff"), dict) else None
    got = golden_rules.signoff_in_force(now, pinned, unknown=bool(st.get("signoff_unknown")))
    if got == now:
        return got, note
    return got, (f"the run that is open began with a person signing (workflow run {st.get('workflow')}): what the "
                 f"set's [signoff] says now takes effect at the next run.")
