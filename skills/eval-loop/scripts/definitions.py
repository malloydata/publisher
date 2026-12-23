"""`R definitions`: propose definitions for the terms of a run nobody has defined, once its last decision
is made. Stdlib only.

An unattended run never decides what a business term means (propose_rules.unattended_define). It leaves the
term, and here, after everything is measured, one agent call reads the model, the package's documents and the
queries people ran, and proposes what each term means and where it says so. A person approves by merging.

Nothing measured can hold a proposal, and nothing the run leaves behind does:

- It runs only with no check or candidate open, and `R candidate` refuses once it ran.
- The repository's HEAD and index are never moved to a proposal. Each one is built as a git tree on a scratch
  index, and committed on a branch of its own (`eval/<run>`): the kept edits first, then one commit a
  definition.
- A proposal is in the model's files while it is served for its checks. R owes the kept model from before
  the first one is written (record.owe_model) until it is served again, so whatever stops this, a kill
  included, the next command puts it back first or refuses (record.pay_owed; R begin too).
- It pushes, opens, merges and publishes nothing. It writes the pull request's text to
  <out>/pull-request.md, and R pr takes the address once somebody opened one.

record.py is passed in as `R`: it is often `__main__`, and importing it here would load it twice.
"""
from __future__ import annotations

import itertools
import json
import os
import pathlib
import subprocess
import sys
import tempfile
from typing import Any

from boxes import propose_rules, score_rules
from boxes.propose_rules import golden_leak

# What the one agent call is expected to cost, held against the run's budget like every other step.
DEFINE_USD = 1.0
# A kept edit, before and after its pull request is recorded.
KEPT = ("kept", "pr_opened")
PR_TEXT = "pull-request.md"
# Who a commit is by when the repository names no one.
IDENTITY = ("-c", "user.name=eval-loop", "-c", "user.email=eval-loop@localhost")
# The files the agent reads: the model, the package's documents and guides.
TEXT_FILES = (".malloy", ".malloynb", ".md", ".txt")
MAX_FILE = 200_000
# How much of the logged workload goes along for one term, most-run queries first.
MAX_QUERIES, MAX_QUERY = 5, 1500


# ---------------------------------------------------------------- what the served model says (tests replace these)

def compile_errors(a) -> list[str] | None:
    """The served package's compile errors; None when the server could not be asked."""
    import edit_checks
    from boxes import pin
    s = pin.server_of(a.set_dir)
    try:
        return edit_checks.package_problems(s.publisher, s.environment, s.package, s.model_path)
    except edit_checks.CannotAsk:
        return None


def model_fields(a) -> list[dict[str, Any]] | None:
    from boxes import pin
    return pin.fields(pin.server_of(a.set_dir))[0]


def search(R, a, st, term: str, kinds: list[str], givens: Any = None) -> tuple[list[str], str | None]:
    """(the entity ids one search for the term's words returns, None), or ([], why it could not run). The
    request and its reading are the search check's own (boxes/measure_search.py); no agent is asked. `givens`
    are those of a question that uses the term."""
    import mcp_payload
    import run_baseline
    from boxes import measure_search, pin
    try:
        R.wait_for_index(a, st)
    except R.Refused as exc:
        return [], str(exc).splitlines()[0]
    s = pin.server_of(a.set_dir)
    args = measure_search.request_for({"searchTargets": [{"target_type": k, "search_text": term} for k in kinds],
                                       **({"givens": givens} if givens else {})},
                                      {"environment": s.environment, "package": s.package})
    payload, error, _ = measure_search.ask(args, lambda x: run_baseline.mcp_call(
        s.mcp_url, "get_context", x, headers=s.mcp_headers))
    return ([], error) if error else (mcp_payload.entity_ids(payload), None)


# ---------------------------------------------------------------- git, never through the repository's own index

class Repo:
    """The model's repository: trees and commits made without moving its files, index or HEAD."""

    def __init__(self, R, a):
        self.R, self.dir = R, R.model_repo(a)
        self.prefix = self.git("rev-parse", "--show-prefix")  # "" at the top, else "models/"
        self.top = pathlib.Path(self.git("rev-parse", "--show-toplevel"))
        try:
            self.set = pathlib.Path(a.set_dir).resolve().relative_to(self.top.resolve()).as_posix() + "/"
        except ValueError:
            self.set = ""

    def git(self, *args: str, env: dict | None = None, text: str | None = None) -> str:
        # Bytes both ways, so a file's line ends and odd characters come back as they were.
        p = subprocess.run(["git", "-C", str(getattr(self, "top", self.dir)), *args], capture_output=True,
                           input=None if text is None else text.encode(errors="surrogateescape"), env=env)
        if p.returncode:
            raise self.R.Refused(f"git {args[0]} failed in the model's repository: "
                                 f"{p.stderr.decode(errors='replace').strip()[:200]}",
                                 "fix what git names, then R definitions again")
        got = p.stdout.decode(errors="surrogateescape")
        return got if args[0] == "show" else got.strip()

    def files(self, tree: str) -> dict[str, str]:
        """The package's text files in `tree`, by their path in the model's folder. The set, and any folder
        that holds cases or eval work, is no part of the package."""
        rows = [x.split("\t", 1) for x in self.git("ls-tree", "-r", "-l", "-z", tree).split("\0") if x]
        cases = {p.rsplit("/", 1)[0] + "/" for _, p in rows if p.endswith("/cases.jsonl")}
        out = {}
        for meta, path in rows:
            mode, _, _, size = meta.split()
            if not path.startswith(self.prefix) or mode == "120000" or int(size) > MAX_FILE \
                    or not (path.endswith(TEXT_FILES) or path.endswith("publisher.json")) \
                    or "evals" in path.split("/")[:-1] or any(path.startswith(d) for d in cases) \
                    or (self.set and path.startswith(self.set)):
                continue
            out[path[len(self.prefix):]] = self.git("show", f"{tree}:{path}")
        return out

    def tree_with(self, tree: str, files: dict[str, str]) -> str:
        with tempfile.TemporaryDirectory() as tmp:
            env = {**os.environ, "GIT_INDEX_FILE": str(pathlib.Path(tmp) / "index")}
            self.git("read-tree", tree, env=env)
            for path, text in files.items():
                mode = self.git("ls-tree", tree, "--", self.prefix + path).split()[0]
                blob = self.git("hash-object", "-w", "--stdin", text=text)
                self.git("update-index", "--cacheinfo", f"{mode},{blob},{self.prefix}{path}", env=env)
            return self.git("write-tree", env=env)

    def commit(self, tree: str, parent: str, message: str) -> str:
        known = self.R.git(self.dir, "config", "user.email")
        return self.git(*(() if known else IDENTITY), "commit-tree", tree, "-p", parent, "-F", "-", text=message)


# ---------------------------------------------------------------- what the agent is asked

def terms_of(R, a, st) -> list[dict[str, Any]]:
    """The run's undefined terms (propose_rules.undefined_terms), each with its working questions. One whose
    own words state an answer is `hidden`: listed without them, and nobody is asked what it means."""
    import ledger
    cases = ledger.read_cases(a.set_dir) if (a.set_dir / "cases.jsonl").is_file() else []
    terms = propose_rules.undefined_terms(cases, R.run_findings(a, st), R.set_conventions(a), R.fixed_by_kept(st),
                                          R.kept_targets(st, "define"))
    known = known_text(R, a) if terms else ""
    return [{"term": "a term whose words state an answer", "qids": t["qids"], "hidden": True}
            if leaked(a, t["term"], known=known) else t for t in terms]


def known_text(R, a) -> str:
    """What a person who reads a definition has already: the package's text, and the working questions."""
    import ledger
    files = Repo(R, a).files(R.snapshot_tree(a)).values() if R.model_repo(a) else ()
    return "\n".join([*files, *(str(c.get("question") or "") for c in ledger.read_cases(a.set_dir)
                                if not ledger.is_held_out(c))])


def leaked(a, *texts: Any, known: str = "") -> bool:
    """Whether any of these texts states an answer of the set (propose_rules.states_answer): a figure or a value
    of any golden, held-out ones included, unless `known` (known_text) holds it as it is written. So "90 days"
    stands where the package or a question says 90, and "847" is an answer where nothing else does."""
    return propose_rules.states_answer(
        [str(s) for t in texts for s in golden_leak._walk_strings(t)], a.set_dir, known)


def logged_queries(a, term: str) -> list[dict[str, Any]]:
    """The queries people ran that use the term's words, most run first. One a held-out question is stored
    under, or that states an answer as an edit's diff would (propose_rules.leaks), is left out. A short figure
    in one is left: what a person typed is evidence, and what the agent makes of it is held to `leaked`."""
    import edit_checks
    import ledger
    import query_replay
    f = edit_checks.workload_file(a.set_dir, None)
    if f is None:
        return []
    try:
        rows = query_replay.workload(f, None)
    except (SystemExit, OSError):
        return []
    held = {c["qid"] for c in ledger.read_cases(a.set_dir) if ledger.is_held_out(c)}
    words = term.casefold().replace("_", " ").split()
    hits = [r for r in rows if r.get("qid") not in held and len(r["query"]) <= MAX_QUERY
            and all(w in r["query"].casefold() for w in words)]
    hits.sort(key=lambda r: -float(r.get("count") or 1))
    shown = itertools.islice((r for r in hits if not propose_rules.leaks(
        "\n".join("+" + x for x in r["query"].splitlines()), a.set_dir)), MAX_QUERIES)
    return [{"id": str(r["qid"]), "ran": r.get("count") or 1, "query": r["query"],
             **({"givens": r["givens"]} if r.get("givens") else {})} for r in shown]


def ask(R, a, st, terms: list[dict[str, Any]], files: dict[str, str]) -> list[dict[str, Any]]:
    """The one agent call: what it said, by term. It reads a copy of the package's files."""
    import ledger
    cases = {c["qid"]: c for c in ledger.read_cases(a.set_dir) if not ledger.is_held_out(c)}
    R.use_default_agent(a)
    with tempfile.TemporaryDirectory() as tmp:
        for path, text in files.items():
            f = pathlib.Path(tmp) / path
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text(text, errors="replace")
        got = R.agent_call(a, st, "conductor", {"task": "define", "files": tmp, "terms": [
            {"term": t["term"], "questions": [
                {"qid": q, "question": cases.get(q, {}).get("question"),
                 **({"givens": cases[q]["givens"]} if cases.get(q, {}).get("givens") else {})} for q in t["qids"]],
             "queries": t["queries"]} for t in terms]}, "definitions", what="definitions") or {}
    return [x for x in got.get("terms") or [] if isinstance(x, dict)]


# ---------------------------------------------------------------- one definition, checked and committed

def _givens(a, p: dict[str, Any]) -> dict[str, Any] | None:
    """The givens of the first question that uses the term and carries any."""
    import ledger
    return next((c["givens"] for c in ledger.read_cases(a.set_dir)
                 if c.get("qid") in p["questions"] and c.get("givens")), None)


def try_definition(R, a, st, repo: Repo, p: dict[str, Any], base: str, before: list[dict[str, Any]] | None, who: str
                   ) -> tuple[str, list[dict[str, Any]] | None, str | None]:
    """(the tree that holds the definition, the served fields with it, None), or ("", None, why it is not
    committed): it only adds a documented field to a model file, the package compiles, and a search for the
    term's words returns the new field."""
    changed, why = propose_rules.definition_edit(p["edit"], repo.files(base))
    if why:
        return "", None, why
    tree = repo.tree_with(base, changed)
    st["owed"]["files"] = tree  # what a kill from here on leaves in the files
    st.save()
    if not R.serve_as(a, st, "candidate", who, tree):
        return "", None, "the model server did not serve it: it does not compile, or the server is down"
    R.loop_made(a, st, f"the definition of {p['term']!r} run {st.wf} proposed")
    errors = compile_errors(a)
    if errors is None:
        return "", None, "the model server could not be asked whether the package compiles"
    if errors:
        return "", None, f"the package does not compile with it: {errors[0][:200]}"
    after = model_fields(a)
    new, why = propose_rules.new_definition_fields(before, after)
    if why:
        return "", None, why
    ids, why = search(R, a, st, p["term"], sorted({f["kind"] for f in new}), _givens(a, p))
    if why:
        return "", None, f"the search for its words could not run: {why}"
    if not {(f["source"], f["name"]) for f in new} & {score_rules.split_id(i)[1:] for i in ids}:
        return "", None, (f"a search for \"{p['term']}\" does not return the field it adds "
                          f"({', '.join(sorted({f['name'] for f in new}))})")
    p["fields"] = sorted({f["name"] for f in new})
    return tree, after, None


def commit_message(p: dict[str, Any]) -> str:
    return "\n".join([f"Define {p['term']}", "", p["rule"], "",
                      "Proposed by an eval run and not approved: merging approves it.", ""])


def propose(R, a, st, terms: list[dict[str, Any]]) -> dict[str, Any]:
    """Ask, check and commit. Returns what st["definitions"] keeps."""
    repo = Repo(R, a)
    kept, head = R.snapshot_tree(a), repo.git("rev-parse", "HEAD")
    side, who = kept_model(R, a, st, repo, kept, head)
    R.budget_refusal(a, st, DEFINE_USD, "proposing definitions for the terms nobody defined")
    if not R.serve_as(a, st, side, who, kept):
        raise R.Refused("the model with the kept edits is not served (the line above says why), so no definition "
                        "can be checked on it.", "fix what the line above names, then R definitions again")
    before, files = model_fields(a), repo.files(kept)
    if before is None:
        raise R.Refused("the model server did not say what fields it serves, so no definition could be checked.",
                        "start or reload it, then R definitions again")
    asked = [t for t in terms if not t.get("hidden")]
    for t in asked:
        t["queries"] = logged_queries(a, t["term"])
    said = {propose_rules.one_line(x.get("term")).casefold(): x
            for x in (ask(R, a, st, asked, files) if asked else [])}
    known = known_text(R, a)
    # The call's cost was added to the state on disk: go on from that one.
    st.reread()
    out: dict[str, Any] = {"proposed": [], "failed": [], "open": [], "branch": None, "kept_commit": None}
    base, parent = kept, head
    R.owe_model(a, st, side, who, kept, "the model with the kept edits, from before a definition was checked",
                ahead=True)
    try:
        out["failed"] += [{"term": t["term"], "questions": t["qids"], "why": "it is not shown, and nobody was asked "
                           "what it means"} for t in terms if t.get("hidden")]
        for n, t in enumerate(asked, 1):
            p = propose_rules.proposal(said.get(t["term"].casefold()) or {}, t, docs={
                k: v for k, v in files.items() if not k.endswith(".malloy")}, queries=[q["id"] for q in t["queries"]],
                fields=[f"{f['source']}.{f['name']}" for f in before or []])
            if leaked(a, *(v for k, v in p.items() if k not in ("term", "questions")), known=known):
                # Never said back, by term only: its text states an answer of the set.
                out["failed"].append({"term": t["term"], "questions": t["qids"],
                                      "why": "its text states an answer of the set, so it is not shown"})
                continue
            if "question" in p:
                out["open"].append(p)
                continue
            tree, after, why = try_definition(R, a, st, repo, p, base, before, f"{st.wf}_d{n}")
            edit = p.pop("edit")
            if why:
                out["failed"].append({**p, "why": why, "edit": edit})
                continue
            if out["kept_commit"] is None:
                same = repo.git("rev-parse", f"{head}^{{tree}}") == kept
                parent = out["kept_commit"] = head if same else repo.commit(
                    kept, head, "The edits an eval run measured and kept: "
                    + ", ".join(c["id"] for _, c in measured(R, st)) + "\n")
            base, before = tree, after
            parent = p["commit"] = repo.commit(tree, parent, commit_message(p))
            out["proposed"].append(p)
        if out["proposed"]:
            out["branch"] = f"eval/{st.wf}"
            repo.git("update-ref", f"refs/heads/{out['branch']}", parent)
    finally:
        # Whatever happened, the model the run leaves is the kept one, in its files and on the server.
        try:
            back = R.serve_as(a, st, side, who, kept)
        except OSError as exc:
            print(f"# {exc}", file=sys.stderr)
            back = False
        if back:
            st.pop("owed", None)
            st.save()
        else:
            R.owe_model(a, st, side, who, kept, "the model with the kept edits, after the definitions were checked")
    return out


def measured(R, st) -> list[tuple[int, dict]]:
    """The kept edits an answer check measured: what the pull request's numbers are about."""
    due = set(R.confirm_due(st))
    return [(n, c) for n, c in sorted((int(k), c) for k, c in st.cands().items())
            if c.get("kind") == "quality" and c.get("last") in KEPT and c["id"] not in due]


def kept_model(R, a, st, repo: Repo, kept: str, head: str) -> tuple[str, str]:
    """How R serves the model the run leaves (record.serve_as's side and candidate), or a refusal when the
    model's files hold anything else: an edit no check confirmed, or a change made before the run."""
    cands, due, good = st.cands(), R.confirm_due(st), measured(R, st)
    if due and kept != next(c for c in cands.values() if c["id"] == due[0]).get("base_tree"):
        raise R.Refused(f"the model's files hold edits no answer check confirmed ({', '.join(due)}).",
                        "run their confirm check, or put the model back to the one before them, then R definitions")
    first = cands[min(cands, key=int)] if cands else None
    if kept != repo.git("rev-parse", f"{head}^{{tree}}"):
        clean = first and good and first.get("base_commit") and first.get("base_tree") == repo.git(
            "rev-parse", f"{first['base_commit']}^{{tree}}")
        if not clean:
            raise R.Refused("the model's files hold a change that is not committed and that no kept edit of this run "
                            "made, so a branch of the kept edits would carry it.", "commit it or put it aside, then "
                                                                                   "R definitions again")
    # The files must hold the newest edit an answer check confirmed and nothing since: the pull request says
    # its numbers are about them. Before the newest unconfirmed edits, they hold that same model (above).
    # The set is left out: it may sit in the model's repository, and it is not the model.
    if good:
        last = good[-1][1]
        # From the model's folder, which model_paths names its paths from: Repo.git runs at the repository's top.
        moved = R.git(repo.dir, "diff-tree", "-r", "-z", "--no-renames", "--name-only", last["cand_tree"], kept,
                      "--", *R.model_paths(a, repo.dir)) if last.get("cand_tree") else None
        if moved is None or moved.strip("\0"):
            names = [x for x in (moved or "").split("\0") if x]
            raise R.Refused("the model's files hold a change made after the newest kept edit, which no answer check "
                            f"confirmed ({R.some_paths(names)})." if names else
                            f"nothing says which files the newest kept edit ({last['id']}) was measured with.",
                            "put those files back to the kept edit (or put the change aside, for a run of its own), "
                            "then R definitions again")
    return ("candidate", good[-1][1]["id"]) if good else ("baseline", (first or {}).get("id") or "")


# ---------------------------------------------------------------- what a person reads

def evidence_lines(p: dict[str, Any]) -> list[str]:
    return [f"  - {propose_rules.EVIDENCE_KINDS[e['kind']]} (`{e['where']}`): {e['says']}" for e in p["evidence"]]


def fixes(R, a, st) -> list[str]:
    """The measured fixes with their numbers: counts and question ids, no answer and no question's text."""
    good = measured(R, st)
    if not good:
        return ["This run kept no fix. The pull request holds only the definitions below."]
    rows = {r.get("candidate_id"): r for r in R.stored_rows(a, "candidate")}
    out, known = [], known_text(R, a)
    for _, c in good:
        r = rows.get(c["id"]) or {}
        if leaked(a, r.get("title") or "", r.get("summary") or "", known=known):
            r = {}
        out.append(f"- **{r.get('title') or c['id']}** ({c.get('edit_kind') or 'edit'}), for "
                   f"{', '.join(c.get('targets') or [])}" + (f". {r['summary']}" if r.get("summary") else ""))
    out += ["", *(f"- {x}" for x in R.headline_lines(R.headline(a, st)))]
    checks, splits = st.get("checks") or {}, R.case_splits(a.set_dir)
    first = min((int(n) for n, ck in checks.items() if ck.get("role") == "baseline" and ck.get("verdict") == "VALID"),
                default=None)
    for n, name in ((first, "Before"), (R.current_check(st)[0], "After")):
        if n is not None and str(n) in checks:
            out += ["", f"{name} (check {n}), each group with its 95% range:", "",
                    *(f"- {x.strip()}" for x in R.check_lines(a, st, str(n), checks[str(n)], splits, False)[0])]
    return out


def pr_text(R, a, st) -> str:
    d = st["definitions"]
    out = ["## Measured fixes", "", *fixes(R, a, st)]
    if d["proposed"]:
        out += ["", "## New definitions to approve", "",
                "The model did not define these terms, and nobody had said what they mean. Each definition below is a "
                "proposal. The numbers above do not include them. **Merging approves them.** Each is its own commit: "
                "drop the commit of one you do not agree with."]
        for p in d["proposed"]:
            out += ["", f"### {p['term']}", "", p["rule"], "",
                    *([f"**{propose_rules.WEAK_WORDS}.**", ""] if p["weak"] else []),
                    f"- Fields: {', '.join(f'`{f}`' for f in p['fields'])}", f"- Commit: {p['commit'][:12]}",
                    f"- Questions it affects: {', '.join(p['questions'])}",
                    "- Other readings: " + ("; ".join(p["readings"]) or "none found"), "- Evidence:",
                    *evidence_lines(p)]
    if d["open"]:
        out += ["", "## Questions for a person", "", "No evidence says what these terms mean, so nothing is proposed.", "",
                *(f"- **{p['term']}** ({', '.join(p['questions'])}): {p['question']}"
                  + (f" It could mean: {'; '.join(p['readings'])}." if p["readings"] else "") for p in d["open"])]
    if d["failed"]:
        out += ["", "## Proposed and left out", "",
                *(f"- **{p['term']}** ({', '.join(p['questions'])}): {p['why']}" for p in d["failed"])]
    return "\n".join(out) + "\n"


def said(st) -> list[str]:
    """What R definitions and R end print, apart from the kept edits."""
    d = st.get("definitions") or {}
    out = [f"new definition to approve, not measured: {p['term']} ({', '.join(p['questions'])}): {p['rule']}"
           + (f" {propose_rules.WEAK_WORDS}." if p["weak"] else "") + f" Commit {p['commit'][:12]}."
           for p in d.get("proposed") or []]
    out += [f"question for a person: {p['term']} ({', '.join(p['questions'])}): {p['question']}"
            for p in d.get("open") or []]
    out += [f"definition left out: {p['term']}: {p['why']}" for p in d.get("failed") or []]
    if d.get("branch"):
        out.append(f"the definitions are on branch {d['branch']} of the model's repository, on top of the kept edits. "
                   f"They are not in the model's files, not served and not published; merging them is a person's to do")
    return out


def command(R, a) -> int:
    st = R.State.load(a.out)
    if st.task() != "improve-quality":
        raise R.Refused("only an improve-quality run proposes definitions.", "R begin --task improve-quality")
    if st.get("pending") or st.open_candidate():
        raise R.Refused("a check or a candidate is still open, and a definition is proposed only after the last "
                        "decision, so that no number includes it.", "finish it (R show says what is next), then R "
                                                                    "definitions")
    R.pay_owed(a, st, "R definitions")
    if not st.get("definitions"):
        terms = terms_of(R, a, st)
        if terms and not R.model_repo(a):
            raise R.Refused(f"these terms have no definition ({', '.join(t['term'] for t in terms)}), and there is no "
                            f"git repository to propose one in.", "name the model's folder as [model] repo in "
                                                                  "eval.toml, inside a git repository; or ask a person "
                                                                  "what they mean")
        # Kept on the run, so a second call lists the same ones and asks nobody again.
        st["definitions"] = propose(R, a, st, terms) if terms else {"proposed": [], "failed": [], "open": []}
        st.save()
        if not terms:
            print("# every term of this run has a definition: nothing to propose, and no agent was asked",
                  file=sys.stderr)
    for line in said(st):
        print(f"# {line}", file=sys.stderr)
    if measured(R, st) or st["definitions"]["proposed"]:
        f = a.out / PR_TEXT
        f.write_text(pr_text(R, a, st))
        print(f"# the pull request's text is in {f}", file=sys.stderr)
    return 0
