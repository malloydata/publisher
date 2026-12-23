"""record.py's state machine and record_schema.SCHEMA, checked on fake run folders.

  cd skills/eval-loop/scripts && python3 -m unittest record_test

No eval, agent or network is run: `record.call` is replaced by a fake that
writes the run folders an eval run, a replay, flip triage or accept would.
"""
import argparse
import contextlib
import copy
import csv
import dataclasses
import datetime
import hashlib
import io
import itertools
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import shlex
import types
import unittest
import urllib.error
import urllib.parse
from unittest import mock

sys.dont_write_bytecode = True
HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import accept as accept_py  # noqa: E402
import history_model  # noqa: E402
import history_server  # noqa: E402
import record  # noqa: E402
import record_schema  # noqa: E402
import refusals  # noqa: E402
import record_io  # noqa: E402
import record_text  # noqa: E402
import golden_routes  # noqa: E402
from boxes import golden_rules  # noqa: E402
import history_model_test  # noqa: E402
from history_model_test import write_answers, write_checks, write_timings  # noqa: E402

# R end and R decide audit this Claude Code session's transcript for reads of
# a golden; a test run inside one must not read the developer's own session.
os.environ.pop("CLAUDE_CODE_SESSION_ID", None)
os.environ.pop("R_TRANSCRIPT", None)


# Every row R writes in these tests names only its table's columns: a misspelt one is refused, not dropped
# (record_io.REFUSE_UNKNOWN_COLUMNS). The switch is on for this file's tests (setUpModule) and for every test
# built on Base, in whatever file loads it (Base.setUp), and is put back after. It was set when this file
# was loaded and stayed on for the whole process, so a test file loaded beside this one had its own rows
# refused (pull_set_test.py failed that way). The settings below it only say where R looks, and stay.
def refuse_unknown_columns():
    """Turn the switch on. Returns what puts it back as it was; calling that twice changes nothing."""
    was = os.environ.get(record_io.REFUSE_UNKNOWN_COLUMNS)
    os.environ[record_io.REFUSE_UNKNOWN_COLUMNS] = "1"
    done: list[bool] = []

    def back() -> None:
        if done:
            return
        done.append(True)
        if was is None:
            os.environ.pop(record_io.REFUSE_UNKNOWN_COLUMNS, None)
        else:
            os.environ[record_io.REFUSE_UNKNOWN_COLUMNS] = was
    return back


_COLUMNS_BACK: list = []


def setUpModule():
    _COLUMNS_BACK.append(refuse_unknown_columns())


def tearDownModule():
    while _COLUMNS_BACK:
        _COLUMNS_BACK.pop()()


# The lock stays in each test's out folder, never in the checkout the tests run from.
os.environ["R_LOCK_PLACES"] = "out"
os.environ.pop("R_HOLDER", None)

PKG = HERE.parent.parent.parent  # the folder that holds skills/
TARGET = "ev-registrations-2026"  # the longest target name in this environment
QIDS = [f"q{i}" for i in range(10)]
# Columns a run's tables never have: a golden, a transcript, a diagnosis or a
# rejection note. The text a run does store is record_text.STORED_TEXT, column by
# column with its length limit. The set's own tables (record_schema.SET_TABLES) hold
# goldens and their queries by design; only <target>-opt's model reads them.
FORBIDDEN = {"submitted", "golden", "answer_key", "diagnosis", "transcript", "what_changed", "fix", "note"}


def fake_comparison(questions: list[dict]) -> dict:
    """The pooled Comparison accept writes into its result, made from the
    tries its `questions` name on each side."""
    import dataclasses
    from boxes import values
    items = [{"qid": q["qid"], "base_status": None, "candidate_status": None, "base_score": None,
              "candidate_score": None, "moved": q.get("moved") or "same", "split": q.get("split"), "tags": [],
              "base_tries": q["baseAttempts"], "base_passes": q["baseAttempts"] - q["baseFailures"],
              "base_measured": 1, "base_doubted": False, "candidate_tries": q["candidateAttempts"],
              "candidate_passes": q["candidateAttempts"] - q["candidateFailures"], "candidate_measured": 1,
              "candidate_doubted": False, "base_fails": q.get("baseFails", q["baseFailures"]),
              "candidate_fails": q.get("candidateFails", q["candidateFailures"])} for q in questions]
    return dataclasses.asdict(values.Comparison(
        instrument="answer", workload_version="", search_mode="", base_scorecard_id="", candidate_scorecard_id="",
        base_subject_id="", candidate_subject_id="", items=items, base_totals={}, candidate_totals={}))


class FakeEval:
    """Stands in for every command record.py runs. `verdicts[label]` says what
    a quality run answers; `accept_rc` what accept exits with."""

    def __init__(self, work: pathlib.Path):
        self.work = work
        self.calls: list[list[str]] = []
        self.verdicts: dict[str, dict[str, str]] = {}
        self.qids = QIDS  # the set's questions: what a run of every question answers
        self.default = {q: "match" for q in QIDS}
        self.accept_rules: dict = {}  # the `rules` accept writes into its result
        self.accept_score: dict | None = None  # its `score`, when not the default below
        self.accept_explain: dict = {}  # the `explain` triggers accept writes into its result
        self.accept_extra: dict = {}  # other fields of its result (heldForRepair, say)
        self.accept_questions: list | None = None  # the `questions` it writes; None: q1 gained, q3 regressed
        # A server set to have its model pick the fields: every answer searched once, and the server's
        # answer names the model. `unpicked[label]` are the questions its picking step did not answer for
        # in that run. None: no answer searched (the default).
        self.picker: str | None = None
        self.unpicked: dict[str, set[str]] = {}
        self.returned: dict | None = None  # what every answer's one search got back, when no picker is set
        self.covered: list[dict] = []  # sample_logs.py's covered.jsonl: groups the set already holds
        self.finding_code = "MISSING"  # the cause diagnose gives q1 and q2
        self.accept_rc = 0
        self.accept_out = ""
        self.real_accept = False  # True: run accept.py itself over the fixture runs
        self.run_meta: dict[str, dict] = {}  # label -> extra run.json fields (the model it served)
        self.accept_rerun = {"baseline": ["q1"], "candidate": ["q1", "q4"]}
        self.rule_version = None  # the keep rule's version accept writes; None: today's
        self.rc_for: dict[str, int] = {}
        self.no_run: set[str] = set()
        self.classes: dict[str, str] = {}
        self.flip_usd: float | None = None  # what each flip's classifier call cost; None: the cost was not kept
        self.doubted: dict[str, list[str]] = {}
        self.attempt: dict = {}  # extra fields of every attempt event
        self.score: dict = {}    # extra fields of every score event
        self.after_run = None    # called after a quality run is written
        self.replay_extra: dict[int, dict] = {}  # extra fields of a replay's row i
        # The same, one entry a replay, taken in order before `replay_extra`: a command that replays twice.
        self.replay_queue: list[dict[int, dict]] = []
        self.replay_meta: dict = {}      # extra fields of a replay's run.json
        self.replay_summary: dict = {}   # a replay's summary.json
        self.judge_got: dict[str, str] = {}  # check_judge.py --only: the verdict per run judged again
        self.reasons: dict[str, dict[str, str]] = {}  # label -> qid -> a score's reason (why no verdict)
        self.recovered: dict[str, list[str]] = {}  # label -> the qids its run answered a second time
        self.searches = lambda q: [{"target_type": "measure", "search_text": f"total {q}"}]  # what a run asks
        self.scopes = None  # the scope a run's answerer sent its searches under; None: the run recorded none
        self.lists = ()  # the questions whose answerer listed source s after its search
        self.answers: dict[str, dict[str, str]] = {}  # label -> qid -> the answer's text, else "It is 7 for <q>."
        # label -> qid -> the rows the judge was shown as the answer's result (its final query, run again).
        self.shown: dict[str, dict[str, list]] = {}

    def __call__(self, words, env_file, capture=False):
        self.calls.append(list(words))
        def flag(f):
            return words[words.index(f) + 1] if f in words else None
        if words[:2] == ["SCRIPT", "check_judge.py"] and flag("--only"):
            pathlib.Path(flag("--out")).write_text(json.dumps({"rows": [
                {"qid": flag("--only"), "got": [self.judge_got.get(pathlib.Path(flag("--from-run")).name,
                                                                    "no_match")]}]}))
            return 0, ""
        if words[:2] == ["EVAL", "run"]:
            label = flag("--label")
            if label in self.no_run:
                return self.rc_for.get(label, 3), ""
            d = pathlib.Path(flag("--out")) if flag("--out") else self.work / "runs" / label
            d.mkdir(parents=True, exist_ok=True)
            vs = self.verdicts.get(label, self.default)
            sl = flag("--slice")
            qids = QIDS[:5] if sl == "half-a" else QIDS[5:] if sl == "half-b" else self.qids
            if flag("--only"):
                qids = flag("--only").split(",")
            import ledger
            (d / "run.json").write_text(json.dumps({"status": "complete", "package": TARGET,
                                                    "packageVersion": {"id": "1.0.0"}, "modelSha": "c0ffee",
                                                    "datasetSha": ledger.dataset_sha(pathlib.Path(flag("--set"))),
                                                    **({"searchIndex": json.loads(pathlib.Path(
                                                        flag("--search-index-file")).read_text())}
                                                       if flag("--search-index-file") else {}),
                                                    **({"retrievalMode": "semantic",
                                                        "retrievalJudgeModel": self.picker} if self.picker else {}),
                                                    "answererModel": "sonnet", "judgeModel": "opus",
                                                    "maxTurns": 30, "answererCostUsd": 1.5,
                                                    "judgeCostUsd": 0.5,
                                                    "doubtedGoldens": [{"qid": q} for q in
                                                                       self.doubted.get(label, [])],
                                                    "recovered": self.recovered.get(label, []),
                                                    **self.run_meta.get(label, {})}))
            for q in self.recovered.get(label, []):
                (d / "voided" / q).mkdir(parents=True, exist_ok=True)
                (d / "voided" / q / "recovered.json").write_text(json.dumps({"reason": "truncated"}))
            from boxes import answer_fixtures
            for q in qids:
                # What the boxes read back: each answer's transcript and the judge's saved reply.
                art = d / "artifacts" / q
                art.mkdir(parents=True, exist_ok=True)
                # An answer given again (--recover) is a new answer, so its Measurement is new too.
                again = " Answered again." if q in self.recovered.get(label, []) else ""
                text = self.answers.get(label, {}).get(q, f"It is 7 for {q}.")
                shown = self.shown.get(label, {}).get(q)
                (art / "answerer.jsonl").write_text(answer_fixtures.transcript(
                    f"{text}{again}", query="run: s -> v" if shown is not None else None,
                    package=TARGET, search=self.returned if not self.picker else {
                        "retrieval": "semantic", "judge_model": self.picker, "sources": [],
                        **(answer_fixtures.PICK_FAILED if q in self.unpicked.get(label, ()) else {})}))
                if shown is not None:
                    (art / "prediction.json").write_text(json.dumps(
                        {"query": "run: s -> v", "givens": None, "rendered": "rows", "rows": shown}))
                if vs.get(q):
                    doubt = "suspect" if q in self.doubted.get(label, []) else None
                    (art / "judge.md").write_text(answer_fixtures.reply(vs[q], doubt))
            with (d / "events.jsonl").open("w") as f:
                for q in qids:
                    f.write(json.dumps({"kind": "attempt", "qid": q, "sample": 0, **self.attempt}) + "\n")
                    f.write(json.dumps({"kind": "tool_call", "qid": q, "sample": 0, "tool": "get_context",
                                        "search_targets": self.searches(q),
                                        **({} if self.scopes is None else {"scopes": self.scopes}),
                                        "rankedSummary": {"entityIds": ["measure:s:total"]}}) + "\n")
                    if q in self.lists:
                        f.write(json.dumps({"kind": "tool_call", "qid": q, "sample": 0, "tool": "get_context",
                                            "search_targets": [], "scopes": [{"package": TARGET, "source": "s"}]}) + "\n")
                    f.write(json.dumps({"kind": "score", "qid": q, "sample": 0, "verdict": vs.get(q),
                                        "reason": self.reasons.get(label, {}).get(q), **self.score}) + "\n")
            if self.after_run:
                self.after_run()
            return 0, ""
        if words[:2] == ["EVAL", "query-replay"]:
            label = flag("--label")
            d = pathlib.Path(flag("--out")) if flag("--out") else self.work / "runs" / label
            d.mkdir(parents=True, exist_ok=True)
            # query_replay's argparse keeps the last --package; no flag is the set's [model] package.
            pkg = [words[i + 1] for i, w in enumerate(words[:-1]) if w == "--package"]
            ver = [words[i + 1] for i, w in enumerate(words[:-1]) if w == "--target-version"]
            (d / "run.json").write_text(json.dumps({"status": "complete", "phase": "query-replay",
                                                    "package": pkg[-1] if pkg else TARGET,
                                                    "publisher": "https://host.example:443", "environment": "stg",
                                                    "packageVersion": {"id": ver[-1] if ver else None,
                                                                       "baseVersion": "0.2.4"}}))
            extra = self.replay_queue.pop(0) if self.replay_queue else self.replay_extra
            (d / "results.jsonl").write_text("".join(json.dumps(
                {"qid": f"w{i}", "source": "s", "median_ms": 100.0 * (i + 1), "max_ms": 120.0,
                 "min_ms": 90.0, "query": "run: s -> v", "count": 4, "rows_sha": f"r{i}", "served_from": ["none"],
                 # the warehouse reports the bytes it read for some rows, and none for others
                 "query_cost_bytes": 5000 * (i + 1) if i < 2 else None,
                 **extra.get(i, {})}) + "\n"
                for i in range(3)))
            if self.replay_meta:
                meta = json.loads((d / "run.json").read_text())
                (d / "run.json").write_text(json.dumps({**meta, **self.replay_meta}))
            if self.replay_summary:
                (d / "summary.json").write_text(json.dumps(self.replay_summary))
            return 0, ""
        if words[:2] == ["SCRIPT", "flip_triage.py"]:
            a, b = pathlib.Path(flag("--a")), pathlib.Path(flag("--b"))
            va = self.verdicts.get(a.name, self.default)
            vb = self.verdicts.get(b.name, self.default)
            asked = 0
            skip = (flag("--skip") or "").split(",") if "--skip" in words else []
            with (b / "flips.jsonl").open("w") as f:
                for q in self.qids:
                    if q in va and va.get(q) != vb.get(q) and q not in skip:
                        asked += 1
                        f.write(json.dumps({"run_a": a.name, "run_b": b.name, "qid": q, "split": "dev",
                                            "verdict_a": va.get(q), "verdict_b": vb.get(q),
                                            "class": self.classes.get(q, "model_ambiguous"),
                                            "dimension": "period"}) + "\n")
            if self.flip_usd is not None:
                # What flip_triage.py keeps of its agent calls (write_cost).
                import flip_triage
                flip_triage.write_cost(b, "opus", [self.flip_usd] * asked)
            return 0, ""
        if words[:2] == ["EVAL", "accept"] and self.real_accept:
            # The real keep rule over the fixture runs this fake wrote.
            import accept
            import config
            out = io.StringIO()
            work = self.work
            with contextlib.redirect_stdout(out), mock.patch.object(config.Config, "workdir", lambda _: work):
                rc = accept.main(words[2:])
            return rc, out.getvalue()
        if words[:2] == ["EVAL", "accept"]:
            if flag("--result"):
                res = pathlib.Path(flag("--result"))
                res.parent.mkdir(parents=True, exist_ok=True)
                questions = self.accept_questions or [
                    {"qid": "q1", "split": "dev", "role": "target", "moved": "gained",
                     "baseFailures": 2, "baseAttempts": 2,
                     "candidateFailures": 0, "candidateAttempts": 2,
                     "baseFails": 2, "candidateFails": 0},
                    {"qid": "q3", "split": "dev", "role": "regression", "moved": "lost",
                     "baseFailures": 0, "baseAttempts": 2,
                     "candidateFailures": 2, "candidateAttempts": 2,
                     # one of the two left for a person: neither
                     "baseFails": 0, "candidateFails": 1}]
                if self.accept_questions is None:
                    # A whole reading, as accept.py writes one: a row for each question it was told the edit
                    # aimed at and each other question the runs answered, with its tries on each side. A
                    # rule that reads what was measured (the confirm check's aims) finds every one here.
                    named = flag("--targets").split(",") if flag("--targets") else []
                    have = {q["qid"] for q in questions}
                    questions = questions + [
                        {"qid": q, "split": "dev", "role": "target" if q in named else "other",
                         "moved": "gained" if q in named else "same", "baseFailures": 2 if q in named else 0,
                         "baseAttempts": 2, "candidateFailures": 0, "candidateAttempts": 2,
                         "baseFails": 2 if q in named else 0, "candidateFails": 0}
                        for q in dict.fromkeys([*named, *self.qids]) if q not in have]
                rules = fake_rules(self.accept_rc, self.accept_rules)
                res.write_text(json.dumps({"rerun": self.accept_rerun if self.accept_rc == 4 else {},
                                           "rerunTries": {"baseline": {}, "candidate": {}},
                                           "doubtedGoldens": [], "heldForRepair": [], "haltWhy": "",
                                           "heldOutBroke": [],
                                           "rules": rules,
                                           **fake_result(rules, "--final" in words, self.accept_extra),
                                           "evidence": {"baselineFailures": 2, "baselineAttempts": 2,
                                                        "candidateFailures": 0, "candidateAttempts": 2,
                                                        "rise": 0.5},
                                           "score": self.accept_score or {"rise": 0.25, "gained": ["q1"],
                                                                          "lost": ["q3"], "net": 0},
                                           "regressions": ["q3 (2 of 2 candidate attempts failed)"],
                                           "explain": self.accept_explain,
                                           "ruleVersion": self.rule_version or accept_py.KEEP_RULE_VERSION,
                                           "questions": questions,
                                           "comparison": fake_comparison(questions), **self.accept_extra}))
            return self.accept_rc, self.accept_out
        if words[:2] == ["SCRIPT", "sample_logs.py"]:
            d = pathlib.Path(flag("--out"))
            (d / "candidates.jsonl").write_text("".join(json.dumps(
                {"question": q, "asks": 5, "users": 2, "first_seen": "2026-11-25", "last_seen": "2026-11-30"}) + "\n"
                for q in ("how many?", "how many in 2030?", "which is best?")))
            if self.covered:
                (d / "covered.jsonl").write_text("".join(json.dumps(g) + "\n" for g in self.covered))
            (d / "summary.json").write_text(json.dumps({"texts_read": 9, "asks": 12, "sampled": 1,
                                                        "by_kind": {"no_text": {"asks": 3}},
                                                        "window_start": flag("--since"),
                                                        "window_end": flag("--until")}))
            return 0, ""
        if words[:2] == ["SCRIPT", "derive_keys.py"]:
            if self.rc_for.get("derive_keys"):
                return self.rc_for["derive_keys"], ""
            import derive_keys
            d = pathlib.Path(flag("--candidates")).parent
            q1, q2, q3 = (derive_keys.question_id(q) for q in ("how many?", "how many in 2030?", "which is best?"))
            (d / "new_cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in (
                {"qid": q1, "question": "how many?", "split": "dev", "state": "selected",
                 "golden": {"kind": "scalar", "value": {"n": 7}, "status": "provisional",
                            "canonicalQuery": "run: t -> { aggregate: n is count() }"}},
                {"qid": q2, "question": "how many in 2030?", "split": "test", "state": "selected",
                 "golden": {"kind": "unanswerable", "status": "provisional", "authority": "data",
                            "rubric": {"notes": "r"}}},
                {"qid": q3, "question": "which is best?", "split": "dev", "state": "selected"},
                {"qid": "q1", "question": "dup"})))
            return 0, ""
        if len(words) > 1 and str(words[1]).endswith("verify_goldens.py"):
            # The promoter: a refusal key has nothing to re-derive and is
            # verified; a golden with a value stays provisional (no truth here).
            # Like the real one, it reads the sealed held-out goldens back in and
            # seals them again after writing.
            import ledger
            set_dir = pathlib.Path(flag("--set"))
            cases = ledger.read_cases(set_dir)
            for c in cases:
                if (c.get("golden") or {}).get("kind") == "unanswerable":
                    c["golden"]["status"] = "verified"
            (set_dir / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
            ledger.seal_set(set_dir)
            return 0, ""
        if words[:2] == ["EVAL", "diagnose"]:
            d = self.work / "runs" / flag("--run")
            with (d / "findings.jsonl").open("a") as f:
                f.write(json.dumps({"kind": "issue", "issue_id": "i1", "qids": ["q1", "q2"],
                                    "primary_code": self.finding_code, "owner": "model", "subject": "orders:season"}) + "\n")
                f.write(json.dumps({"kind": "issue_status", "issue_id": "i1", "status": "open"}) + "\n")
            return 0, ""
        return self.rc_for.get(words[0], 0), ""


# The keep rule's rules, as accept.py names them (keep_answer.RULE_NAMES): a result holds every one.
KEEP_RULES = ("twice", "targets tried", "regressions", "score rises", "no held-out question broke", "both splits",
              "one change")


def fake_rules(rc: int, planted: dict) -> dict:
    """The `rules` of an accept result that exits `rc`, whole and at one with that exit, as the real keep
    rule writes them: every rule holds unless `planted` says otherwise; a dropped one (exit 1) has a rule
    that failed; an undecided one (exit 4 or 5) a rule that could not be read. A test plants the rule it is
    about; the rest are filled in here, so R decides on a result accept.py could have written."""
    rules = {**{k: {"ok": True, "detail": "holds"} for k in KEEP_RULES}, **(planted or {})}
    if rc == 1 and not any(v.get("ok") is False for v in rules.values()):
        rules["score rises"] = {"ok": False, "detail": "net -1"}
    if rc in (4, 5) and not any(v.get("ok") is None for v in rules.values()) \
            and not any(v.get("ok") is False for v in rules.values()):
        rules["targets tried"] = {"ok": None, "detail": "more runs needed" if rc == 4 else "undecided: too few tries"}
    return rules


def fake_result(rules: dict, final: bool, extra: dict | None = None) -> dict:
    """accept.py's result and reason for these rules, by the keep rule's own function (keep_answer.result_of)."""
    from boxes import keep_answer
    result, reason = keep_answer.result_of(rules, bool((extra or {}).get("doubtedGoldens")), final)
    return {"result": result, "reason": reason}


def owe(out, set_dir, st, c: dict, side: str, what: str = "") -> dict:
    """Owe candidate c's `side` (record.model_of) as R does when a serve fails (record.owe_model): in the
    state and as a serve_owed row. Returns the debt."""
    a = argparse.Namespace(out=out, set_dir=set_dir)
    with contextlib.redirect_stderr(io.StringIO()):
        record.owe_model(a, st, *record.model_of(st, c, side),
                         what or f"the model the run goes on from after {c['id']} was decided")
    return st["owed"]


def no_temp_names(text: str) -> str:
    """`text` with each temp folder's random name taken out (`tmpq9an_gwe` becomes `<tmp>`). A test that
    says a short id such as "q9" is nowhere in what a command printed checks this: the output holds the
    temp folder's path, whose random letters held "q9" once, so the plain check failed at random."""
    return re.sub(r"tmp[a-z0-9_]{8}", "<tmp>", text)


class Base(unittest.TestCase):
    def setUp(self):
        # On for this test wherever it runs, and put back by tearDown (and by a cleanup, when setUp fails).
        self._columns_back = refuse_unknown_columns()
        self.addCleanup(self._columns_back)
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.out, self.work, self.set = self.tmp / "opt", self.tmp / "work", self.tmp / "set"
        self.set.mkdir()
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": "dev", "golden": golden}) + "\n"
                                                      for q in QIDS))
        (self.set / "slices.json").write_text(json.dumps({"half-a": {"qids": QIDS[:5]},
                                                          "half-b": {"qids": QIDS[5:]}}))
        (self.set / "workload.jsonl").write_text("{}\n")
        self.fake = FakeEval(self.work)
        self._call, self._utcnow = record.call, record_io.utcnow
        record.call = self.fake
        # The judge check before a candidate has its own test (JudgeCheckTest).
        self._jcr = record.judge_check_refusal
        record.judge_check_refusal = lambda a, st: None
        # The set audit before a quality run has its own test (SetAuditBeginTest).
        self._audit = record.run_set_audit
        record.run_set_audit = lambda a: None

    def tearDown(self):
        record.call, record_io.utcnow = self._call, self._utcnow
        record.judge_check_refusal = self._jcr
        record.run_set_audit = self._audit
        shutil.rmtree(self.tmp, ignore_errors=True)
        self._columns_back()

    def R(self, *argv):
        # Every quality candidate states its kind of edit; a test that is not about the kind opens a describe edit.
        if argv[:1] == ("candidate",) and "--targets" in argv and "--edit-kind" not in argv:
            argv = (*argv, "--edit-kind", "describe")
        out, err = io.StringIO(), io.StringIO()
        try:
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = record.main([*argv[:1], "--out", str(self.out), "--set", str(self.set),
                                  "--workdir", str(self.work), *argv[1:]])
        finally:
            self.err = err.getvalue()
            # The marks R begin printed: R keeps only their digests.
            self.marks = [*getattr(self, "marks", []), *re.findall(r"golden audit mark (ka-[0-9a-f]{12})", self.err)]
        return rc, out.getvalue()

    def refused(self, *argv) -> str:
        with self.assertRaises(SystemExit) as e:
            self.R(*argv)
        self.assertIn("Fix:", str(e.exception))
        return str(e.exception)

    def state(self):
        return json.loads((self.out / "state.json").read_text())

    def resume(self, rows=None) -> dict:
        """Lose the state and rebuild it from the run's rows (R begin --resume): the state before."""
        before = self.state()
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", before["workflow"], "--rows", str(rows or self.out), "--target", TARGET)
        return before

    def questions(self):
        """Each question R decide's stored decisions read (record.decision_questions),
        every value as text, as the CSV rows of the old table read."""
        import argparse
        a = argparse.Namespace(out=self.out, set_dir=self.set, env_file=None)
        return [{k: "" if v is None else str(v) for k, v in q.items()} for q in record.decision_questions(a)]

    # The check tables a test reads: the history model's views over the
    # stored Check and the flip Findings, and the rows of each try stored beside the Check.
    CHECK_VIEWS = {"opt_check__": "check_stored", "opt_flip__": "flip"}
    CHECK_TABLES = {"opt_check_run__": "opt_check_try_run__", "opt_check_split__": "opt_check_try_split__"}

    def rows(self, prefix):
        if prefix in self.CHECK_VIEWS:
            return self.view(self.CHECK_VIEWS[prefix])
        prefix = self.CHECK_TABLES.get(prefix, prefix)
        kind, _, rest = prefix[len(record_schema.PREFIX):].partition("__")
        if kind in record_schema.ROW_KINDS:
            # A kind of a shared table: that table's batches of the kind (record_schema.KIND_CODE), its rows of the kind.
            prefix, want = f"{record_schema.PREFIX}{record_schema.MERGED_INTO[kind]}__{record_schema.KIND_CODE[kind]}_{rest}", kind
        else:
            want = None
        out = []
        for f in sorted(self.out.glob(f"{prefix}*.csv")):
            with f.open() as h:
                out += [record_schema.as_kind(want, r) if want else r for r in csv.DictReader(h)
                        if not want or r.get(record_schema.FROM_TABLE) == want]
        return out

    def view(self, part: str) -> list[dict]:
        """What R stored, in the names the history model gives it: a replay's `timing` and `timing_call` are the
        measurement_item and replay_call rows R stored (boxes/measure_replay.item_summary, call_rows); a check
        (`check_stored`) is the stored Check with its result in R's words (checks.malloy); a flip is the flip
        classifier's Finding with its item (checks.malloy flips). Read as written: these test the writer."""
        if part == "timing_call":
            return [{**r, "query_id": r["qid"]} for r in record_io.read_rows(self.out, "replay_call")]
        if part == "timing":
            named = {m["run_id"]: m for m in record_io.read_rows(self.out, "measurement")
                     if m.get("instrument") == "replay" and (m.get("measurement_id") or "") != m["run_id"]}
            names = {"qid": "query_id", "query_bytes": "bytes", "rows_stable": "stable", "error_line": "error",
                     "ran_on": "engine"}
            return [{**{names.get(k, k): v for k, v in r.items()}, "workflow_run_id": named[r["run_id"]]["workflow_run_id"],
                     "target": named[r["run_id"]]["target"]}
                    for r in record_io.read_rows(self.out, "measurement_item") if r["run_id"] in named]
        if part == "check_stored":
            words = {"valid": "VALID", "invalid": "INVALID"}
            return [{**r, "verdict": words.get(r.get("result"), r.get("result")), "failed_test": r.get("reasons") or ""}
                    for r in record_io.read_rows(self.out, "check")]
        if part == "flip":
            found = {f["finding_id"]: f for f in record_io.read_rows(self.out, "finding") if f.get("code") == "flip"}
            return [{**i, "workflow_run_id": found[i["finding_id"]].get("workflow_run_id"),
                     "target": found[i["finding_id"]].get("target"), "cause": found[i["finding_id"]].get("cause"),
                     "dimension": i.get("dimension") or ""}
                    for i in record_io.read_rows(self.out, "finding_item") if i.get("finding_id") in found]
        raise AssertionError(f"no stored view {part!r}")

    def model(self, query: str) -> list[dict]:
        """`query` through the history model over what R stored, as a real Publisher runs it
        (history_server.model_rows). Skipped when Publisher is not built."""
        return history_server.model_rows(self.out, query)

    def tables(self):
        return sorted(f.stem for f in self.out.glob("opt_*.csv"))

    def tables_named(self, table):
        return [f for f in self.out.glob(f"{record_schema.PREFIX}{table}__*.csv")]

    def options(self, *names, covers=("w0",)):
        """A simulation that scored these options, stored by R options, so a
        latency candidate may name one (R candidate --option)."""
        sim = self.tmp / f"sim-{len(list(self.tmp.glob('sim-*')))}"
        sim.mkdir()
        (sim / "options.csv").write_text("option,kind\n" + "".join(f"{n},materialize\n" for n in names))
        # Each option is forecast to answer w0 from a stored table (`covers`): the query
        # a latency candidate of it is aimed at (propose_rules.latency_aims).
        (sim / "predictions.csv").write_text("option,qid,source,count,covered\n"
                                             + "".join(f"{n},{q},s,4,yes\n" for n in names for q in covers))
        self.R("options", "--simulation", str(sim))

    def baseline(self, task="improve-quality"):
        self.R("begin", "--task", task, "--target", TARGET)
        self.R("measure")
        self.R("measure")
        return self.R("check")

    def judged(self, unstable=0, sampled=10, mixed=()):
        """A judge check of the set version, as R judge-check stores it, so a
        quality candidate may start. `mixed` names the questions its report
        (in the run folder) gave mixed verdicts."""
        n = len(list(self.out.glob('*judge_check*')))
        if mixed:
            (self.work / "runs" / f"jc{n}").mkdir(parents=True, exist_ok=True)
            (self.work / "runs" / f"jc{n}" / "judge_check.json").write_text(json.dumps(
                {"rows": [{"qid": q, "mixed": True} for q in mixed]}))
        record_io.write(self.out, "judge_check", f"jc{n}", [{
            "workflow_run_id": "w", "target": TARGET, "run_id": f"jc{n}", "set_sha": self.set_sha(),
            "judge_version": self.judge_version(),
            "at": record_io.now(), "judge_model": "sonnet", "repeat": 3, "sampled": sampled, "sure": sampled,
            "sure_changed": 0, "changed": unstable, "unstable": unstable}])

    def judge_version(self):
        st = self.state()
        ck = st["checks"][str(st["baseline_check"])]
        return record.judge_version_of(json.loads((self.work / "runs" / ck["a"][0] / "run.json").read_text()))

    def set_sha(self):
        st = self.state()
        ck = st["checks"][str(st["baseline_check"])]
        try:
            return json.loads((self.work / "runs" / ck["a"][0] / "run.json").read_text()).get("datasetSha") or ""
        except (OSError, ValueError):
            return ""


class ImproveQualityTest(Base):
    def test_r_measure_records_the_run_as_a_measurement_and_a_scorecard(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q1": "no_match", "q2": "needs_human"}
        self.R("measure")
        m = self.rows("opt_measurement__")[0]
        self.assertEqual((m["run_id"], m["instrument"], m["role"]), (f"q-{wf}-1a", "answer", "baseline"))
        self.assertTrue(m["measurement_id"].startswith("ms-"))
        items = self.rows("opt_measurement_item__")
        self.assertEqual(sorted(i["qid"] for i in items), sorted(QIDS))
        self.assertEqual(json.loads(items[0]["event_json"])["answer_text"], f"It is 7 for {items[0]['qid']}.")
        sc = self.rows("opt_scorecard__")[0]
        self.assertEqual((sc["measurement_id"], sc["instrument"]), (m["measurement_id"], "answer"))
        said = {v["qid"]: json.loads(v["detail_json"])["outcome"] for v in self.rows("opt_verdict__")}
        self.assertEqual(said, {q: {"q1": "fail", "q2": "unsure"}.get(q, "pass") for q in QIDS})
        self.assertFalse(self.tables_named("answer") or self.tables_named("retrieval_need"))

    def test_dry_walk_kept_then_pr(self):
        self.baseline()
        st = self.state()
        self.assertEqual(st["baseline_check"], 1)
        self.R("candidate", "--targets", "q1,q2", "--title", "Say which year", "--what", "doc line")
        wf = st["workflow"]
        cid = f"{wf}_c1"
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.R("decide")
        accept = next(c for c in self.fake.calls if c[:2] == ["EVAL", "accept"])
        runs = self.work / "runs"
        # Both baseline runs are pooled on one side; nothing is looked up by itself.
        self.assertEqual([accept[i + 1] for i, w in enumerate(accept) if w == "--baseline"],
                         [str(runs / f"q-{wf}-1a"), str(runs / f"q-{wf}-1b")])
        self.assertEqual(accept[accept.index("--aa") + 1], "none")
        self.assertNotIn("--final", accept)
        self.assertEqual([accept[i + 1] for i, w in enumerate(accept) if w == "--run"],
                         [str(runs / f"q-{wf}-2a"), str(runs / f"q-{wf}-2b")])
        self.assertIn("--no-record", accept)
        self.assertEqual(accept[accept.index("--targets") + 1], "q1,q2")
        self.R("pr", "--url", "https://example.com/o/r/pull/7")
        events = {r["event"]: r for r in self.rows("opt_candidate_event__")}
        self.assertEqual(set(events), {"open", "kept", "pr_opened"})
        self.assertEqual(events["pr_opened"]["pr_number"], "7")
        roles = {(r["run_id"], r["role"]) for r in self.rows("opt_candidate_run__")}
        self.assertIn((f"q-{wf}-1a", "baseline"), roles)
        self.assertIn((f"q-{wf}-2b", "candidate"), roles)
        checks = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual((checks["1"]["role"], checks["1"]["verdict"]), ("baseline", "VALID"))
        self.assertEqual((checks["2"]["role"], checks["2"]["candidate_id"]), ("candidate", cid))
        # The title and what changed are stored on the candidate, and only
        # there; the notes file keeps them too.
        self.assertIn("Say which year", (self.out / "notes" / f"{cid}.md").read_text())
        (cand,) = self.rows("opt_candidate__")
        self.assertEqual((cand["title"], cand["summary"]), ("Say which year", "doc line"))
        for f in self.out.glob("opt_*.csv"):
            if not f.name.startswith("opt_candidate__"):
                self.assertNotIn("Say which year", f.read_text())
        self.R("end")
        self.assertIsNone(self.state()["step"])
        # The run's end filled its facts, each on the row that owns it, with the rules that made it.
        read = lambda t, **w: record_io.read_rows(self.out, t, **w)
        m = {r["run_id"]: r for r in read("measurement")}
        self.assertEqual({r["made_by"] for r in m.values()}, {"run"})
        self.assertTrue(all(m[f"q-{wf}-{x}"]["scorecard_id"].startswith("sc-") for x in ("1a", "1b", "2a", "2b")))
        self.assertEqual(m[f"q-{wf}-1a"]["try_key"], f"{wf}|1|a")
        (c,) = read("candidate")
        self.assertEqual((c["status"], c["change_n"], c["effect_kind"]), ("pr_opened", "1", "measured"))
        self.assertIn("decide_rules.kept_changes=1", c["fact_rules"])
        checks = {r["check_n"]: r for r in read("check")}
        items = read("check_item")
        for n in ("1", "2"):
            mine = [i for i in items if i["check_key"] == f"{wf}|{n}"]
            self.assertEqual(sum(1 for i in mine if i["reading"] == "every"), int(checks[n]["right_every"]))
            self.assertEqual(len(mine), int(checks[n]["cases"]))
        (w,) = read("workflow")
        self.assertEqual((w["checks_valid"], w["quality_right_every"], w["workflows_done"]),
                         ("2", checks["1"]["right_every"] if int(checks["1"]["right_every"]) < int(checks["2"]["right_every"])
                          else checks["2"]["right_every"], "1"))
        self.assertEqual({s["reading"] for s in read("step") if s["event"] == "started"}, {"done"})

    def decided_mid_run(self):
        """A run walked to its decision and not ended: what a page reads while it goes."""
        self.baseline()
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q1,q2", "--title", "Say which year", "--what", "doc line")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.R("decide")
        return wf

    def test_a_run_read_mid_way_holds_the_facts_each_owner_decided(self):
        """The coordinator's ruling (2026-12-17): a fact is written when its owner decides it, not only at R end,
        so a page read while the run goes shows it. No `R end` here."""
        wf = self.decided_mid_run()
        self.assertIsNotNone(self.state()["step"])   # the run is still going
        read = lambda t: record_io.read_rows(self.out, t)
        (c,) = read("candidate")
        self.assertEqual((c["status"], c["kept"], c["change_n"], c["last_event"]), ("kept", "true", "1", "kept"))
        self.assertIn("decide_rules.standing=", c["fact_rules"])
        m = {r["run_id"]: r for r in read("measurement")}
        self.assertEqual({r["made_by"] for r in m.values()}, {"run"})
        self.assertTrue(all(m[f"q-{wf}-{x}"]["scorecard_id"].startswith("sc-") for x in ("1a", "1b", "2a", "2b")))
        checks = {r["check_n"]: r for r in read("check")}
        items = read("check_item")
        for n in ("1", "2"):
            mine = [i for i in items if i["check_key"] == f"{wf}|{n}"]
            self.assertEqual(sum(1 for i in mine if i["reading"] == "every"), int(checks[n]["right_every"]))
        # The run has not ended, so it has no end and no step reads as lost.
        (w,) = read("workflow")
        self.assertEqual(w["ended_at"], "")
        self.assertEqual(w["checks_valid"], "2")
        self.assertNotIn("lost", {s["reading"] for s in read("step") if s["event"] == "started"})

    def test_a_run_read_mid_way_through_the_model(self):
        """The same run, mid-way, through the history model a page reads: the facts R's commands wrote as they
        went, not filled again."""
        wf = self.decided_mid_run()
        (row,) = history_server.model_rows(self.out, "run: candidates -> candidate_row", refill=False)
        self.assertEqual((row["candidate_id"], row["status"]), (f"{wf}_c1", "kept"))
        (run,) = history_server.model_rows(self.out, f"run: workflows -> run_row + {{ where: workflow_run_id = '{wf}' }}",
                                           refill=False)
        self.assertEqual(run["checks_valid"], 2)

    def overfit_run(self, kind, sibling_rests=True):
        """A run whose one edit, of `kind`, aims at q1 and is kept. The edit attests the set's convention
        `customer`. q1 rests on it and on another, `season`. q2 shares q1's pattern in another family and,
        with `sibling_rests`, rests on `customer` too. q3 and q4 share the pattern and rest on `season`
        alone, which the edit does not attest: they are no siblings (the FeederWatch run named 82 such)."""
        attested = [{"term": "customer", "source": "attested", "convention": "customer"}]
        season = [{"term": "season", "source": "attested", "convention": "season"}]
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}
        extra = {"q1": {"patterns": ["count"], "family": "count",
                        "golden": {**golden, "definitions": attested + season}},
                 "q2": {"patterns": ["count"], "family": "by-region",
                        "golden": {**golden, "definitions": attested if sibling_rests else []}},
                 "q3": {"patterns": ["count"], "family": "ratio", "golden": {**golden, "definitions": season}},
                 "q4": {"patterns": ["count"], "family": "share", "golden": {**golden, "definitions": season}}}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": "dev", "golden": golden, **extra.get(q, {})}) + "\n" for q in QIDS))
        who = {"by": "the finance lead", "when": "2026-12-01"}
        (self.set / "set.json").write_text(json.dumps({"name": "s", "conventions": [
            {"id": "customer", "term": "customer", "means": "an account that placed an order", "source": who,
             "questions": ["q1"] + (["q2"] if sibling_rests else [])},
            {"id": "season", "term": "season", "means": "November to April", "source": who,
             "questions": ["q1", "q3", "q4"]}]}))
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", kind, "--attested-by", "customer")
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        self.R("end")
        (row,) = self.rows("opt_candidate__")
        return row, self.err

    def test_the_set_audit_reads_the_baseline_of_this_set_s_questions_and_goldens(self):
        """It read the newest baseline of the package. Another set's, with the same question ids, said whether
        this set's held-out questions were harder; so did answers scored before a golden was repaired."""
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}

        def asks(words, repaired=()):
            (self.set / "cases.jsonl").write_text("".join(json.dumps(
                {"qid": q, "split": "dev", "question": f"{words} {q}?",
                 "golden": {**golden, "rubric": "another"} if q in repaired else golden}) + "\n" for q in QIDS))
        read = lambda: record.stored_baseline(self.out, TARGET, self.set)  # noqa: E731
        asks("How many in")
        self.assertIsNone(read())
        self.baseline()
        self.R("end")
        mine = read()
        self.assertEqual([set(run) for run in mine], [set(QIDS)] * 2)
        asks("What share of")
        self.assertIsNone(read())
        self.fake.default = {q: "no_match" for q in QIDS}
        self.baseline()
        self.R("end")
        self.assertEqual({x["passed"] for run in read() for x in run.values()}, {False})
        asks("How many in")
        self.assertEqual(read(), mine)
        asks("How many in", repaired=("q1", "q2"))
        self.assertEqual([set(run) for run in read()], [set(QIDS) - {"q1", "q2"}] * 2)

    def test_r_end_stores_and_says_the_overfit_note_of_each_kept_edit(self):
        """CO3, paid run 6 item 7: a sibling counts only when it rests on what the edit changed."""
        row, said = self.overfit_run("define")
        self.assertEqual((row["overfit"], row["overfit_siblings"]), ("held", "q2"))
        self.assertIn(f"Overfit: {row['candidate_id']} (define edit, kept at an answer check): a sibling question "
                      f"was right at the final check (q2).", said)

    def test_a_define_edit_with_no_sibling_that_rests_on_it_is_not_checked_for_overfit(self):
        # q2 and q3 share the target's pattern and rest on nothing the edit changed.
        row, said = self.overfit_run("define", sibling_rests=False)
        self.assertEqual((row["overfit"], row["overfit_siblings"] or ""), ("not_checked", ""))
        self.assertIn(f"Overfit: {row['candidate_id']} (define edit, kept at an answer check): not checked for "
                      f"overfit: no question asked at the final check rests on what it changed (the definition "
                      f"customer).", said)
        # The reason is kept with the note, so the change's page says more than "not checked".
        self.assertEqual(row["overfit_why"], "no question asked at the final check rests on what it changed (the "
                                             "definition customer)")

    def test_a_describe_edit_kept_at_an_answer_check_is_checked_for_overfit(self):
        """Paid run 7, part 8: c3 was guide text written beside the question it had just failed, the easiest
        edit to overfit, and its note read "no overfit check" because its kind was describe."""
        row, said = self.overfit_run("describe", sibling_rests=False)
        self.assertEqual((row["overfit"], row["overfit_siblings"] or ""), ("not_checked", ""))
        self.assertIn(f"Overfit: {row['candidate_id']} (describe edit, kept at an answer check): not checked for "
                      f"overfit: a describe edit aimed at a question's answer and kept at its answer check, which is "
                      f"the easiest edit to fit to one question; no question asked at the final check rests on what "
                      f"it changed (the definition customer).", said)
        self.assertIn("a describe edit aimed at a question's answer", row["overfit_why"])

    def test_a_describe_edit_with_a_sibling_asked_says_what_the_sibling_did(self):
        row, said = self.overfit_run("describe")
        self.assertEqual((row["overfit"], row["overfit_siblings"], row["overfit_why"] or ""), ("held", "q2", ""))

    def test_r_show_asks_for_the_model_reading_until_an_edit_is_kept_and_never_after(self):
        """DI2, paid run 6 item 8: the model is read once per run, on the model it starts from. After a kept
        edit R show said "not read yet" of the new base and printed the command again."""
        # Paid run 7, item 13: the reading is shown as soon as it is stored, before any check exists.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.assertIn("the model reader, once per run on the model it started from: not read yet", self.R("show")[1])
        (self.out / "model-reader").mkdir(parents=True)
        note = self.out / "model-reader" / "sb-9.json"
        note.write_text(json.dumps({"subject": "sb-9", "workflow": wf, "cost_usd": 0.48}))
        self.assertIn("the model reader, once per run on the model it started from (sb-9): 0 finding(s), $0.48",
                      self.R("show")[1])
        note.unlink()
        self.R("measure"), self.R("measure"), self.R("check")
        shown = self.R("show")[1]
        self.assertIn("the model reader, once per run on the model it started from: not read yet (R exec -- "
                      "SCRIPT read_model.py ask", shown)
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        shown = self.R("show")[1]
        self.assertIn("the model reader, once per run on the model it started from: not read in this run. It is "
                      "not read after a kept edit: the next run reads the kept model as its base", shown)
        self.assertNotIn("read_model.py ask", shown)

    def test_check_prints_the_number_without_repaired_keys(self):
        # q1's key was repaired by an agent and no person has reviewed it.
        golden = {"kind": "rubric", "rubric": "anything"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": "dev", "golden": {**golden, "status": "repaired" if q == "q1" else "verified"}}) + "\n"
            for q in QIDS))
        self.fake.default = {**self.fake.default, "q2": "no_match"}
        self.assertEqual(self.baseline()[0], 0)
        for side in ("a", "b"):
            self.assertIn(f"# run {side} without the 1 golden(s) repaired and not reviewed (q1): passed 8 of 9",
                          self.err)

    def test_check_counts_a_held_out_repaired_golden_and_never_names_it(self):
        golden = {"kind": "rubric", "rubric": "anything"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": "holdout" if q == "q9" else "dev",
             "golden": {**golden, "status": "repaired" if q in ("q1", "q9") else "verified"}}) + "\n" for q in QIDS))
        self.assertEqual(self.baseline()[0], 0)
        self.assertIn("without the 2 golden(s) repaired and not reviewed (q1, 1 held out)", self.err)
        self.assertNotIn("q9", self.err)

    def test_r_show_prints_what_the_run_has_spent_by_step(self):
        """Paid run 7, item 11: no command printed the run's spend, so the conductor kept the tally by hand.
        Diagnose was in no total at all, so the budget did not see it."""
        import ledger
        self.fake.attempt = {"cost_usd": 0.2}
        self.fake.score = {"judge_cost_usd": 0.1}
        self.baseline()
        wf = self.state()["workflow"]
        st = self.state()
        st["extra_usd"] = 0.9  # as R judge-check keeps it
        (self.out / "state.json").write_text(json.dumps(st))
        ledger.append_findings(self.work / "runs" / f"q-{wf}-1a", [ledger.event("diagnoser", model="opus",
                                                                              cost_usd=0.76, at=ledger.now())])
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["spend"], [{"step": "check 1 (the base): answers $4.00, judge $2.00", "usd": 6.0},
                                        {"step": "the judge check", "usd": 0.9},
                                        {"step": "diagnose of check 1's runs", "usd": 0.76}])
        self.assertIn("spent: $7.66 so far, by step, from what the scripts stored: check 1 (the base): answers $4.00, "
                      "judge $2.00 $6.00; the judge check $0.90; diagnose of check 1's runs $0.76", self.R("show")[1])
        # The budget reads the same total: one sum, so the two cannot disagree.
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        self.assertEqual(record.spent_usd(a, record.State.load(self.out)), 7.66)

    def test_the_spend_says_how_much_of_the_answers_and_the_judging_is_an_estimate(self):
        """An answer cut off counted toward the budget at a guessed cost, and nothing said it was a guess."""
        self.fake.attempt = {"cost_usd": 0.2, "cost_estimated_usd": 0.05,
                             "recovered_from": {"cost_usd": 0.1, "cost_estimated_usd": 0.1}}
        self.fake.score = {"judge_cost_usd": 0.1, "judge_cost_estimated_usd": 0.02}
        self.baseline()
        self.assertIn("$3.40 of it is an estimate", self.R("show")[1])   # 20 answers, each judged once
        # A copy of a run paid for nothing again.
        wf = self.state()["workflow"]
        shutil.copytree(self.work / "runs" / f"q-{wf}-1b", self.work / "runs" / f"q-{wf}-1b-cl1")
        self.assertIn("$3.40 of it is an estimate", self.R("show")[1])

    def test_r_check_says_what_the_flip_classifier_cost_and_the_spend_holds_it(self):
        """Paid run 9, item 12: R check printed no cost for the flip classifier, and R show's spend had no
        line for it."""
        self.fake.attempt, self.fake.score, self.fake.flip_usd = {"cost_usd": 0.2}, {"judge_cost_usd": 0.1}, 0.3
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts = {f"q-{wf}-1a": {**self.fake.default, "q1": "no_match", "q2": "no_match"}}
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertIn(f"# q-{wf}-1b: the flip classifier cost $0.60: 2 agent call(s); it is in the run's spend",
                      self.err)
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["spend"], [{"step": "check 1 (the base): answers $4.00, judge $2.00", "usd": 6.0},
                                        {"step": "the flip classifier of check 1", "usd": 0.6}])
        # A copy of run b carries the file and paid nothing more.
        shutil.copytree(self.work / "runs" / f"q-{wf}-1b", self.work / "runs" / f"q-{wf}-1b-cl1")
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        self.assertEqual(record.spent_usd(a, record.State.load(self.out)), 6.6)

    def test_a_check_classified_before_the_cost_was_kept_says_so(self):
        self.baseline()
        self.assertIn("the flip classifier's cost was not kept", self.err)

    def test_a_run_copied_for_free_adds_nothing_to_the_spend(self):
        """Paid run 9, item 5: the run spent $26.72, and after R repair --clear copied run b to -cl1, R show
        printed $39.41: the copy's answers and verdicts, $12.69, counted a second time."""
        self.fake.attempt = {"cost_usd": 0.2}
        self.fake.score = {"judge_cost_usd": 0.1}
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.doubted = {f"q-{wf}-1b": ["q1"]}
        self.R("measure"), self.R("measure"), self.R("check")
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        before = record.spent_usd(a, record.State.load(self.out))
        self.assertEqual(before, 6.0)
        self.R("repair", "--qid", "q1", "--clear", "--reason",
               "The judge doubted the window; the rubric, golden and question are right and agree with the data.")
        self.assertTrue((self.work / "runs" / f"q-{wf}-1b-cl1" / "events.jsonl").is_file())
        self.assertEqual(record.spent_usd(a, record.State.load(self.out)), before)
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["spend"], [{"step": "check 1 (the base): answers $4.00, judge $2.00", "usd": 6.0}])
        self.assertNotIn("other runs of this workflow", self.R("show")[1])

    def test_a_copy_judged_again_adds_only_the_new_judgements(self):
        # A run judged again on one question (R repair's -rp copy): the other verdicts are the same calls.
        self.fake.attempt = {"cost_usd": 0.2}
        self.fake.score = {"judge_cost_usd": 0.1}
        self.baseline()
        wf = self.state()["workflow"]
        src = self.work / "runs" / f"q-{wf}-1a"
        dst = self.work / "runs" / f"q-{wf}-1a-rp1"
        shutil.copytree(src, dst)
        events = [json.loads(x) for x in (dst / "events.jsonl").read_text().splitlines()]
        for e in events:
            if e["kind"] == "score" and e["qid"] == "q1":
                e.update(judge_cost_usd=0.13, reason="judged again under the repaired rubric")
        (dst / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        self.assertEqual(record.spent_usd(a, record.State.load(self.out)), 6.13)
        # An answer paid for in a run of its own (-rq1a) is charged there, not again in the copy that holds it.
        tiny, spliced = self.work / "runs" / f"q-{wf}-1a-rq2a", self.work / "runs" / f"q-{wf}-1a-rq2"
        tiny.mkdir()
        fresh = [{"kind": "attempt", "qid": "q2", "sample": 0, "cost_usd": 0.31},
                 {"kind": "score", "qid": "q2", "sample": 0, "judge_cost_usd": 0.07, "reason": "the reworded one"}]
        (tiny / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in fresh))
        shutil.copytree(src, spliced)
        kept = [e for e in events if e["qid"] != "q2" and not (e["kind"] == "score" and e["qid"] == "q1")]
        (spliced / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in [*kept, *fresh]))
        self.assertEqual(record.spent_usd(a, record.State.load(self.out)), 6.51)

    def test_r_show_lists_an_open_candidates_tries_and_a_dropped_ones_stay_readable(self):
        """Paid run 7, item 3: after a candidate's check, R show still printed only the base's tries, so why a
        target failed could not be read before deciding. It now prints the candidate's own tries, in the
        base's words, as soon as a run of its check exists, and keeps a dropped candidate's."""
        self.baseline()
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q1", "--title", "t")
        head = f"each working question on check 2, with {wf}_c1's edit served (open): its reading, then each try"
        self.assertNotIn(head, self.R("show")[1])
        self.fake.verdicts[f"q-{wf}-2a"] = {**self.fake.default, "q1": "no_match"}
        self.R("measure")
        # After run a alone: the one try it has.
        shown = self.R("show")[1]
        self.assertIn(head, shown)
        self.assertIn("    q1: right on no try. try 1: wrong (route ", shown)
        self.R("measure")
        self.R("check")
        shown = self.R("show")[1]
        self.assertIn("    q1: right on some tries. try 1: wrong (route ", shown)
        self.assertIn("; try 2: right (route ", shown)
        self.assertEqual(json.loads(self.R("show", "--json")[1])["candidates"][0]["tries_check"], 2)
        # The base's own lines are still there, and name the steady questions instead of counting them.
        self.assertIn("each working question on check 1: its reading, then each try", shown)
        self.fake.accept_rc = 1
        self.fake.accept_rules = {"no held-out question broke": {"ok": False, "detail": "q3 in x"}}
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        shown = self.R("show")[1]
        self.assertIn(f"each working question on check 2, with {wf}_c1's edit served (dropped)", shown)
        self.assertIn("    q1: right on some tries. try 1: wrong (route ", shown)

    def test_a_question_the_model_has_no_definition_for_reads_no_route_to_check(self):
        """Paid run 7, item 5: a wrong June to August answer read "route expected" because the routes line held
        a hand-built route beside the missing definition. Such a question has no route: R show names the term."""
        self.assertEqual(record.route_words({"route_check": "no_route",
                                             "route_note": "no route to check: the model lacks summer"}),
                         "no route to check: the model lacks summer")
        self.assertEqual(record.route_words({"route_check": "no_route"}),
                         "no route to check: the model lacks a definition the question rests on")
        self.assertEqual(record.route_words({"route_check": "expected"}), "route expected")
        self.assertEqual(record.route_words({}), "route not checked")
        self.assertEqual(set(record.ROUTE_SHORT), set(record.score_rules.ROUTE_CHECKS))
        # Stored and read back through a run whose routes say the model lacks the term.
        (self.set / "routes.jsonl").write_text("".join(json.dumps(
            {"qid": q, "model": "c0ffee", "goldenSha": sha_of(self.set, q), "state": "nothing_to_find" if q == "q1" else "reproduces",
             "missing": [{"term": "summer", "why": "no season field"}] if q == "q1" else [],
             "routes": [] if q == "q1" else [{"query": "run: x", "reading": 0, "source": "s", "view": "",
                                              "joins": [], "fields": ["total"], "needs": ["measure:s:total"],
                                              "state": "reproduces", "note": ""}]}) + "\n" for q in QIDS))
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        got = {x["qid"]: (x["route_check"], x["route_note"]) for x in record.stored_answers(self.out, f"q-{wf}-1a")}
        self.assertEqual(got["q1"], ("no_route", "no route to check: the model lacks summer"))
        self.assertIn("q1: right on no try. every try (2): wrong (no route to check: the model lacks summer, search: "
                      "no field to search for)", self.R("show")[1])

    def test_rejected_stores_rule_names_only(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.fake.accept_rc = 1
        self.fake.accept_rules = {"twice": {"ok": True, "detail": "2 runs"},
                                  "no held-out question broke": {"ok": False, "detail": "q3 in x"},
                                  "made up": {"ok": False, "detail": "a rule R does not know"}}
        self.R("decide")
        # The event carries the first rule that failed; the decision row lists every one.
        (ev,) = [r for r in self.rows("opt_candidate_event__") if r["event"] == "dropped"]
        self.assertEqual(ev["reason"], "no_held_out_question_broke")
        (d,) = self.rows("opt_decision__")
        self.assertEqual((d["result"], d["reason"], d["failed_rules"]), ("dropped", "no_held_out_question_broke", "no_held_out_question_broke,made_up"))
        self.assertIn("pr", self.refused("pr", "--url", "u"))

    def test_an_aimed_question_that_could_not_be_measured_asks_no_more_runs_and_hands_it_over(self):
        # The owner's ruling Q4: undecided, no reruns, and what an agent needs to repair it.
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.fake.accept_rc = 5
        self.fake.accept_rules = {"targets tried": {"ok": None, "code": "aimed_unmeasured",
                                                    "detail": "an aimed-at question could not be measured: q1"}}
        self.R("decide")
        c = self.state()["candidates"]["1"]
        self.assertEqual((c["last"], c.get("plan")), ("undecided", None))
        self.assertIn("R asks for no more runs. Give an agent the decision", self.err)
        (ev,) = [r for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"]
        self.assertEqual(ev["reason"], "aimed_unmeasured")

    def test_a_batched_candidate_dropped_for_a_lost_question_says_what_it_fixed_and_to_split_it(self):
        self.baseline()
        self.R("candidate", "--targets", "q1,q2,q4", "--title", "fix three questions at once")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 1
        self.fake.accept_rules = {"score rises": {"ok": False, "detail": "net +0"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0, "gained": ["q1"], "lost": ["q3"], "net": 0}
        tries = {"baseFailures": 2, "baseAttempts": 2, "candidateFailures": 2, "candidateAttempts": 2,
                 "baseFails": 2, "candidateFails": 2}
        self.fake.accept_questions = [
            {**tries, "qid": "q1", "split": "dev", "role": "target", "moved": "gained", "candidateFailures": 0,
             "candidateFails": 0},
            {**tries, "qid": "q2", "split": "dev", "role": "target", "moved": "same"},
            {**tries, "qid": "q4", "split": "dev", "role": "target", "moved": "same"},
            {**tries, "qid": "q3", "split": "dev", "role": "regression", "moved": "lost", "baseFailures": 0,
             "baseFails": 0}]
        self.fake.accept_out = "  FAIL score rises       net +0\n"
        self.R("decide")
        # The keep rule's lines are this decision's, so they are printed.
        self.assertIn("FAIL score rises", self.err)
        wf = self.state()["workflow"]
        self.assertIn(f"# {wf}_c1 carried fixes for 3 targets in one edit: it fixed q1; it did not fix q2, q4; it "
                      f"lost q3. Split it", self.err)
        # A candidate of one target is not told to split.
        self.R("candidate", "--targets", "q2", "--title", "one fix")
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        self.assertNotIn("Split it", self.err)

    def test_accept_could_not_check_records_nothing(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 3
        self.refused("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")

    def test_flips_are_reported_with_a_range_never_gated(self):
        # 2 flips of 10 is over the old 10% gate. Flips are often the model's
        # gaps, which is what an improve loop is for: the check stays VALID.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": "no_match", "q2": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["flips"]), ("VALID", "", "2"))
        self.assertIn("# unstable (the two runs disagree): q1, q2", self.err)
        low, high = record.wilson(2, 10)
        self.assertAlmostEqual(float(ck["flip_low"]), low, places=9)
        self.assertAlmostEqual(float(ck["flip_high"]), high, places=9)
        self.assertEqual({r["cause"] for r in self.rows("opt_flip__")}, {"model_ambiguous"})
        self.R("candidate", "--targets", "q1", "--title", "t")  # a VALID baseline

    def test_a_try_served_unpicked_sets_its_question_aside_and_the_rest_of_the_run_is_compared(self):
        # The paid proof run: the server's picking step did not answer for a few tries of a run. The whole
        # run was relabelled, and R check refused the pair after both runs were paid for. Such a try is one
        # try measured another way: its question is set aside, with its own reason, and the rest is compared.
        self.fake.picker = "vertex/a-model"
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.unpicked[f"q-{wf}-1a"] = {"q3"}
        # Its answer was judged wrong, and right in run b: read as it stands, a flip and an unstable question.
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q3": "no_match", "q5": "no_match"}
        self.R("measure")
        self.assertIn(f"q-{wf}-1a: the server's picking step did not answer for 1 of 10 tries, so their fields "
                      f"were served unpicked (q3).", self.err)
        self.assertIn("its question is set aside from every comparison of this run", self.err)
        self.R("measure")
        self.R("check")
        # Both runs are measured under the one mode, the server's.
        self.assertEqual({r["search_mode"] for r in self.rows("opt_scorecard__")}, {"semantic+model"})
        (ck,) = self.rows("opt_check__")
        # q5 is the one flip. q3 is no flip, no unstable question, and no classifier was paid for it.
        self.assertEqual((ck["verdict"], ck["flips"], ck["compared"]), ("VALID", "1", "9"))
        self.assertIn("# unstable (the two runs disagree): q5", self.err)
        self.assertIn("# set aside, not compared and no flip: q3 (a try of it had its fields served unpicked: the "
                      "server's picking step did not answer for it (1 of the base's tries))", self.err)
        triage = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "flip_triage.py"]][-1]
        self.assertEqual(triage[triage.index("--skip") + 1], "q3")
        self.assertEqual({json.loads(r["items_json"])[0]["qid"] for r in self.rows("opt_finding__")
                          if r["code"] == "flip" or r["code"].startswith("UNSTABLE")}, {"q5"})
        # The mark is on the verdict and the count on the Scorecard, and the try's search is not judged.
        totals = [json.loads(r["totals_json"]) for r in self.rows("opt_scorecard__") if r["instrument"] == "answer"]
        self.assertEqual(sorted((t["unpicked_tries"], tuple(t["unpicked"]), t["try_count"]) for t in totals),
                         [(0, (), 10), (1, ("q3",), 10)])
        tries = {(r["run"], r["qid"]): r for r in self.rows("opt_search_try__")}
        self.assertEqual((tries[f"q-{wf}-1a", "q3"]["picked_by"], tries[f"q-{wf}-1a", "q3"]["search_outcome"]),
                         ("degraded", "undecided"))
        self.assertIn("did not answer for this try", tries[f"q-{wf}-1a", "q3"]["why"])

    def test_a_run_with_too_many_tries_served_unpicked_stops_the_next_run_before_it_is_paid_for(self):
        # 3 of 10 tries: no measurement under the run's mode. The paid run found this out at R check, after
        # run b's answers were paid for. R measure refuses run b, with the fix.
        self.fake.picker = "vertex/a-model"
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.unpicked[f"q-{wf}-1a"] = {"q1", "q2", "q3"}
        self.R("measure")
        self.assertIn("It holds too many of them to be compared at all", self.err)
        paid = len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])
        why = self.refused("measure")
        self.assertIn(f"q-{wf}-1a is no measurement under this run's search mode: the server's picking step did "
                      f"not answer for 3 of its 10 tries (more than 5% and more than 2)", why)
        self.assertIn("R check --abandon and measure the check again", why)
        self.assertEqual(len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]), paid)
        # Abandoned, the check is measured again from run a.
        self.fake.unpicked.clear()
        self.R("check", "--abandon")
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertEqual([r["verdict"] for r in self.rows("opt_check__")][-1], "VALID")

    def test_invalid_is_only_the_harness(self):
        # No verdict for 1 of 10 (over 5%): the harness lost a case.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q3": None}
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"]), ("INVALID", "unscored"))
        self.assertIn("VALID baseline", self.refused("candidate", "--targets", "q1", "--title", "t"))
        # The other two harness tests: doubted goldens and a run_failed flip
        # (test_run_failed_flip_makes_the_check_invalid). Flips are not one.
        self.assertEqual(record.MAX_DOUBTED, 2)
        self.assertFalse(hasattr(record, "MAX_FLIP_SHARE"))

    def doubted_check(self, doubts: list[str], matched_in_a: bool) -> dict:
        """A check where run b missed each of `doubts` and doubted its golden;
        run a matched them, or missed them too."""
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        missed = {**self.fake.default, **{q: "no_match" for q in doubts}}
        self.fake.verdicts[f"q-{wf}-1b"] = missed
        if not matched_in_a:
            self.fake.verdicts[f"q-{wf}-1a"] = missed
        self.fake.doubted[f"q-{wf}-1b"] = doubts
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        return ck

    def test_a_doubt_matched_in_the_other_run_does_not_count(self):
        # Three doubts, each matched exactly in run a: the golden was reachable,
        # so each is the flip's (model_ambiguous), not the harness's.
        ck = self.doubted_check(["q1", "q2", "q3"], matched_in_a=True)
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["doubted"], ck["flips"]),
                         ("VALID", "", "0", "3"))
        wf = self.state()["workflow"]
        self.assertIn(f"q1: doubted, but matched in run q-{wf}-1a.", self.err)

    def test_a_doubt_no_run_matched_counts(self):
        ck = self.doubted_check(["q1"], matched_in_a=False)
        self.assertEqual((ck["verdict"], ck["doubted"]), ("VALID", "1"))
        self.assertIn("doubted goldens (counted, limit 2): q1", self.err)

    def test_the_judges_doubt_and_a_checks_numbers_are_read_from_the_stored_verdicts(self):
        self.doubted_check(["q1"], matched_in_a=False)
        wf = self.state()["workflow"]
        labels = [f"q-{wf}-1a", f"q-{wf}-1b"]
        a = argparse.Namespace(out=self.out, set_dir=self.set, env_file=None, workdir=self.work)
        want = record.with_summary(a, {"label": labels[1]})
        # The run folders are gone: the record still holds the doubt and the numbers.
        for lab in labels:
            shutil.rmtree(self.work / "runs" / lab)
        self.assertEqual(record.doubted_in(a, labels), {"q1"})
        self.assertEqual(record.with_summary(a, {"label": labels[1]}), want)
        self.assertEqual(want["doubted"], ["q1"])

    def test_three_counted_doubts_make_the_check_invalid(self):
        ck = self.doubted_check(["q1", "q2", "q3"], matched_in_a=False)
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["doubted"]),
                         ("INVALID", "doubted_goldens", "3"))

    def test_run_failed_flip_makes_the_check_invalid(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": None}
        self.fake.classes["q1"] = "run_failed"
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual(ck["verdict"], "INVALID")
        self.assertIn("run_failed", ck["failed_test"])

    def test_a_step_ends_with_a_code_for_why_it_stopped(self):
        """A run that cannot go on says why in one short code, which is stored
        and which the app shows in words: a step it could not end at all read
        as "lost"."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.R("end", "--status", "stopped", "--reason", "logs_unreadable")
        ended = [r for r in self.rows("opt_step__") if r["event"] == "ended"]
        self.assertEqual((ended[-1]["status"], ended[-1]["reason"]), ("stopped", "logs_unreadable"))
        # A code R does not know is stored too: a run is never unable to end a step.
        self.R("begin", "--task", "measure-quality")
        self.R("end", "--status", "skipped", "--reason", "warehouse_down")
        self.assertEqual([r for r in self.rows("opt_step__") if r["event"] == "ended"][-1]["reason"], "warehouse_down")
        # A run with nothing to do ended normally: stored done, whatever --status says, so no page counts it as a
        # run that stopped early (latency run 1 listed one under "Needs a person").
        self.R("begin", "--task", "measure-latency")
        self.R("end", "--status", "stopped", "--reason", "nothing_to_do")
        self.assertEqual([(r["status"], r["reason"]) for r in self.rows("opt_step__") if r["event"] == "ended"][-1],
                         ("done", "nothing_to_do"))
        # A sentence is still refused, and the refusal names the codes.
        self.R("begin", "--task", "improve-quality")
        msg = self.refused("end", "--status", "stopped", "--reason", "The logs could not be read.")
        self.assertIn("budget_reached", msg)
        self.assertIn("turn_limit", msg)
        for code in ("no_questions", "budget_reached", "turn_limit", "refused", "exit 3"):
            self.assertTrue(record.STEP_REASON.fullmatch(code), code)

    def test_the_app_says_why_a_step_stopped_in_words(self):
        """A step's reason code, a command's exit, and a code R does not know, through the model; the timeline and
        a run's kinds carry the code, and the app says it from rules.json (words.test.mjs; history_model_test.
        WordsInOnePlace holds the list in one place)."""
        wf = "w_reasons"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "step", "reasons", [
                {"workflow_run_id": wf, "target": TARGET, "seq": n, "event": e, "task": "sample-logs",
                 "kind": "report", "command": True, "at": f"2026-12-10T0{n}:00:00+00:00",
                 "status": "stopped" if e == "ended" else "", "reason": reason if e == "ended" else ""}
                for n, reason in enumerate(("logs_unreadable", "exit 2", "warehouse_down", ""), 1)
                for e in ("started", "ended")])
        got = [r["reason"] or None for r in self.model(f"run: steps -> {{ where: workflow_run_id = '{wf}'; "
                                                  "select: seq, reason; order_by: seq }")]
        self.assertEqual(got, ["logs_unreadable", "exit 2", "warehouse_down", None])
        for name, carries in (("runs.malloy", "status, reason_code is reason, void_why"),
                              ("runs.malloy", "kind_status.status, kind_status.reason, kind_status.reason_why")):
            self.assertIn(carries, (history_model.PACKAGE_TEMPLATE / name).read_text())
        self.assertEqual(record_schema.STATUS_LABEL["lost"], "no end recorded")

    def test_refusals(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("run a and run b", self.refused("check"))
        self.assertIn("no open quality candidate", self.refused("decide"))
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("still open", self.refused("candidate", "--targets", "q2", "--title", "t"))
        self.assertIn("not VALID", self.refused("decide"))
        self.assertIn("not a code", self.refused("end", "--reason", "it broke"))
        for _ in range(2):
            self.R("reject", "--reason", "other", "--note", "a private note")
            self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("reject", "--reason", "other")
        self.assertIn("at most 3", self.refused("candidate", "--targets", "q1", "--title", "t"))
        self.assertNotIn("a private note", "".join(f.read_text() for f in self.out.glob("opt_*.csv")))

    def test_a_fourth_candidate_needs_a_reason(self):
        self.baseline()
        for _ in range(3):
            self.R("candidate", "--targets", "q1", "--title", "t")
            self.R("reject", "--reason", "other")
        said = self.refused("candidate", "--targets", "q1", "--title", "t", "--max-tries", "4")
        self.assertIn("usual limit is 3", said)
        self.assertNotIn("4", self.state()["candidates"])
        why = "Candidate 3 fixed half the cluster; one more edit finishes the same default."
        rc, _ = self.R("candidate", "--targets", "q1", "--title", "t", "--max-tries", "4", "--why", why)
        self.assertEqual(rc, 0, self.err)
        self.assertIn("going past a gate", self.err)
        row = next(r for r in self.rows("opt_candidate__") if r["n"] == "4")
        self.assertEqual((row["gates"], row["why"]), ("max_tries", why))
        self.assertEqual({r["gates"] for r in self.rows("opt_candidate__") if r["n"] != "4"}, {""})

    def test_quality_candidate_needs_targets(self):
        self.baseline()
        self.assertIn("names the questions", self.refused("candidate", "--title", "t"))

    def test_quick_is_unverified_and_never_a_baseline(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.R("measure", "--quick")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"]), ("unverified", "quick"))
        self.assertNotIn("baseline_check", self.state())
        # R check after it says what R show says: check 1 is stored unverified, with nothing left to check.
        msg = self.refused("check")
        self.assertIn("check 1 was a quick measurement (one run), so it is already stored as unverified (quick); "
                      "there is no run b to compare it with.", msg)
        self.assertIn("Fix: for a verified check, R measure (without --quick) twice, then R check", msg)

    def test_skip_triage_is_unverified(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure"), self.R("measure"), self.R("check", "--skip-triage")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["role"]), ("unverified", ""))
        self.assertFalse(any(c[:2] == ["SCRIPT", "flip_triage.py"] for c in self.fake.calls))

    def test_slices_fill_one_side_each(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        for s in ("half-a", "half-b", "half-a", "half-b"):
            self.R("measure", "--slice", s)
        self.R("check")
        (ck,) = self.rows("opt_check__")
        runs = sorted((r["side"], int(r["position"]), r["run_id"]) for r in self.rows("opt_check_run__"))
        self.assertEqual([r[2] for r in runs if r[0] == "a"], [f"q-{wf}-1a-half-a", f"q-{wf}-1a-half-b"])
        self.assertEqual(ck["verdict"], "VALID")
        # A side's rate sums its slices.
        total = {r["side"]: r for r in self.rows("opt_check_split__") if r["split"] == "all"}
        self.assertEqual({s: (r["passed"], r["scored"]) for s, r in total.items()},
                         {"a": ("10", "10"), "b": ("10", "10")})

    def test_a_third_measurement_of_a_whole_check_is_refused_and_the_check_still_stands(self):
        """A third R measure before R check put run b in the check twice, and R check then refused the two sides as
        cut into different slices. A check is two runs, so with both measured there is nothing left to measure."""
        for slices in ((None,), ("half-a", "half-b")):
            with self.subTest(slices=slices):
                shutil.rmtree(self.out, ignore_errors=True)
                self.R("begin", "--task", "measure-quality", "--target", TARGET)
                wf = self.state()["workflow"]
                words = [("--slice", s) if s else () for s in slices]
                for w in (*words, *words):
                    self.R("measure", *w)
                before, calls = self.state()["pending"], len(self.fake.calls)
                msg = self.refused("measure", *words[0])
                self.assertIn(f"check 1 has both its runs (q-{wf}-1a", msg)
                self.assertIn("Fix: R check", msg)
                self.assertEqual((self.state()["pending"], len(self.fake.calls)), (before, calls))
                self.assertEqual(self.R("check")[0], 0)
                self.assertEqual([r["verdict"] for r in self.rows("opt_check__")], ["VALID"])

    def test_check_stores_a_range_per_run_and_split(self):
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": "holdout" if q in QIDS[7:] else "dev", "golden": golden}) + "\n" for q in QIDS))
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q8": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        got = {(r["side"], r["split"]): r for r in self.rows("opt_check_split__")}
        self.assertEqual(set(got), {(s, k) for s in "ab" for k in ("all", "dev", "holdout")})
        for (side, split), passed, scored in ((("a", "all"), 10, 10), (("b", "all"), 9, 10),
                                              (("b", "dev"), 7, 7), (("b", "holdout"), 2, 3)):
            r = got[(side, split)]
            self.assertEqual((int(r["passed"]), int(r["scored"])), (passed, scored), (side, split))
            low, high = record.wilson(passed, scored)
            self.assertAlmostEqual(float(r["low"]), low, places=9)
            self.assertAlmostEqual(float(r["high"]), high, places=9)
        self.assertEqual(got[("a", "holdout")]["high"], "1.0")

    def test_check_counts_questions_with_no_usable_key_apart(self):
        # Two goldens are provisional: the runs leave them out (no verdict), and the
        # check counts them with the no-golden ones, not as unscored. 2 of 10 is
        # over the 5% limit, so counting them as unscored would make it INVALID.
        gaps = set(QIDS[-2:])
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "split": "dev", "golden": {"status": "provisional" if q in gaps else "verified"}}) + "\n"
            for q in QIDS))
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        for run in ("1a", "1b"):
            self.fake.verdicts[f"q-{wf}-{run}"] = {**self.fake.default, **{q: None for q in gaps}}
        self.R("measure"), self.R("measure"), self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["unscored"], ck["no_golden"]), ("VALID", "0", "2"))

    def test_turn_limit_exits_3_and_leaves_the_step_open(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.no_run.add(f"q-{wf}-1a")
        rc, _ = self.R("measure")
        self.assertEqual(rc, 3)
        names = self.tables()
        self.assertIn(f"opt_workflow_event__st_{wf}_2_c_mq", names)
        self.assertNotIn(f"opt_workflow_event__st_{wf}_2_e", names)
        self.fake.no_run.clear()
        self.assertEqual(self.R("measure")[0], 0)  # the same command, next turn

    def test_measure_refused_in_sample_logs(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.assertIn("nothing to measure", self.refused("measure"))


class CrashTest(Base):
    """An R command that ends with a Python error leaves the run blocked, with the error, until a later command
    gets past it or R end ends the step."""

    def crash(self, command="predict"):
        def boom(a):
            raise TypeError("extractall() got an unexpected keyword argument 'filter'")
        with mock.patch.dict(record.VERBS, {command: boom}), self.assertRaises(TypeError):
            self.R(command, *(("--metric", "p95_ms", "--before", "2", "--after", "1", "--basis", "predicted")
                              if command == "predict" else ()))

    def steps(self):
        return record_io.read_rows(self.out, "step")

    def reading(self):
        return record.loop_rules.step_readings(self.steps(), "2199-01-01T00:00:00+00:00")

    def setUp(self):
        super().setUp()
        self.R("begin", "--task", "improve-latency", "--target", TARGET)

    def test_it_is_stored_and_the_run_reads_blocked_and_not_lost(self):
        self.crash()
        ended = [r for r in self.steps() if r["reason"] == "crashed"]
        self.assertEqual([(r["label"], r["status"]) for r in ended], [("R predict", "stopped")])
        self.assertRegex(ended[0]["why"], r"^R predict failed: TypeError: extractall\(\) got an unexpected keyword "
                                          r"argument 'filter' \(record_test\.py, line \d+\)$")
        self.assertEqual(self.reading()[1], "blocked")
        self.assertEqual([r["reading"] for r in self.steps() if r["seq"] == "1"], ["blocked"])
        self.assertIn("R end --status stopped --reason blocked", self.err)

    def test_the_same_command_working_later_unblocks_it(self):
        self.crash()
        with mock.patch.dict(record.VERBS, {"predict": lambda a: 0}):
            self.R("predict", "--metric", "p95_ms", "--before", "2", "--after", "1", "--basis", "predicted")
        self.assertEqual(sorted(self.reading().values()), ["done", "lost", "retried"])
        self.assertNotIn("crashed", self.state())

    def test_a_command_run_to_look_into_it_does_not(self):
        self.crash()
        self.R("exec", "--", "true")
        self.assertEqual(self.reading()[1], "blocked")

    def test_a_resumed_run_is_still_blocked(self):
        self.crash()
        self.resume()
        self.assertEqual([c["label"] for c in self.state()["crashed"]], ["R predict"])

    def test_ending_the_run_keeps_the_error_or_what_the_conductor_said(self):
        self.crash()
        self.R("end", "--status", "stopped", "--reason", "blocked")
        self.assertIn("TypeError", [r for r in self.steps() if r["event"] == "ended"][-1]["why"])
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("end", "--status", "stopped", "--reason", "blocked", "--why", "the host is down")
        self.assertIn("the host is down", [r["why"] for r in self.steps()])


class DamagedStateTest(Base):
    """A state.json that is there and cannot be read is refused, never read as no run: a command that took it
    for a new folder would begin a run over the record of answers already paid for."""

    DAMAGE = {"truncated": lambda t: t[:len(t) // 2], "empty": lambda t: "", "a list": lambda t: "[1, 2]"}

    def damage(self, how="truncated") -> str:
        f = self.out / "state.json"
        f.write_text(self.DAMAGE[how](f.read_text()))
        return f.read_text()

    def files(self):
        return {str(f.relative_to(self.tmp)): f.read_bytes() for f in sorted(self.tmp.rglob("*")) if f.is_file()}

    def follow(self, message: str) -> None:
        """Run every command of the Fix line, as it is printed."""
        fix = message.split("Fix: ", 1)[1]
        for line in re.findall(r"^  (.+)$", fix, re.M):
            words = shlex.split(line)
            if words[0] == "R":
                self.assertEqual(self.R(*words[1:])[0], 0, line)
            else:
                subprocess.run(words, check=True)

    def test_a_missing_state_is_a_new_run(self):
        self.assertEqual(record.State.load(self.out), {})
        self.assertIn("no workflow run is open here", self.refused("show"))
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertTrue(self.state()["workflow"])

    def test_every_command_refuses_a_damaged_state_and_changes_and_pays_nothing(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.R("measure")
        whole, wf = (self.out / "state.json").read_text(), self.state()["workflow"]
        why = {"truncated": "is not valid JSON (", "empty": "is empty", "a list": "holds a JSON list, not an object"}
        for how in self.DAMAGE:
            (self.out / "state.json").write_text(whole)
            self.damage(how)
            before, calls = self.files(), len(self.fake.calls)
            for argv in (("measure",), ("show",), ("show", "--json"), ("unlock",), ("push",), ("end",),
                         ("exec", "--", "true"),
                         ("begin", "--task", "improve-quality", "--target", TARGET),
                         ("begin", "--task", "improve-quality", "--target", TARGET, "--new"),
                         ("begin", "--mark"), ("begin", "--resume", wf, "--rows", str(self.out))):
                with self.subTest(how=how, argv=argv):
                    said = self.refused(*argv)
                    self.assertIn(f"Refused: the run's state file {self.out / 'state.json'} {why[how]}", said)
                    self.assertIn(f"R begin --resume {wf} --rows {self.out}", said)
                    self.assertEqual(self.files(), before)
                    self.assertEqual(len(self.fake.calls), calls)

    def test_the_fix_it_prints_brings_the_run_back(self):
        self.baseline()
        before = self.state()
        for how in self.DAMAGE:
            with self.subTest(how=how):
                damaged, calls = self.damage(how), len(self.fake.calls)
                self.follow(self.refused("measure"))
                after = self.state()
                for k in ("workflow", "target", "step", "check_n", "baseline_check"):
                    self.assertEqual(after.get(k), before.get(k), k)
                self.assertEqual(len(self.fake.calls), calls)
                self.assertIn(damaged, [f.read_text() for f in self.out.glob("state.json.damaged*")])
                self.assertIn(before["workflow"], self.R("show")[1])

    def test_a_run_resumed_from_rows_elsewhere_is_not_sent_to_this_folder_alone(self):
        # The out folder holds only what was written since: a resume from it alone would lose the rest.
        self.baseline()
        elsewhere = self.tmp / "rows"
        self.out.rename(elsewhere)
        wf = json.loads((elsewhere / "state.json").read_text())["workflow"]
        self.R("begin", "--resume", wf, "--rows", str(elsewhere), "--target", TARGET)
        for how in self.DAMAGE:
            with self.subTest(how=how):
                whole = (self.out / "state.json").read_text()
                self.damage(how)
                said = self.refused("show")
                self.assertNotIn(f"--rows {self.out}", said)
                self.assertIn("--rows <dir>", said)
                (self.out / "state.json").write_text(whole)

    def test_a_folder_with_no_rows_says_how_to_begin_again(self):
        self.out.mkdir()
        (self.out / "state.json").write_text("")
        said = self.refused("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("When the run stored no rows, begin again once the file is moved", said)
        subprocess.run(shlex.split(re.search(r"^  (mv .+)$", said, re.M).group(1)), check=True)
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET)[0], 0)

    @unittest.skipIf(hasattr(os, "geteuid") and os.geteuid() == 0, "root reads a file with no read permission")
    def test_a_state_with_no_read_permission_is_refused_and_works_once_it_is_readable(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        f = self.out / "state.json"
        f.chmod(0)
        self.addCleanup(lambda: f.exists() and f.chmod(0o600))
        said = self.refused("measure")
        self.assertIn("cannot be read (Permission denied)", said)
        self.assertEqual(self.fake.calls, [])
        self.follow(said)
        self.assertEqual(self.R("measure")[0], 0)

    def test_a_crash_with_a_damaged_state_shows_the_crash_and_leaves_the_file(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)

        def boom(a):
            st = record.State.load(a.out)
            record.write_step(a, st, st.next_seq(), "started", st.task(), command=True, label="x")  # rows to fill
            self.damage()
            raise TypeError("the first error")
        with mock.patch.dict(record.VERBS, {"exec": boom}), self.assertRaisesRegex(TypeError, "the first error"):
            self.R("exec", "--", "true")
        self.assertIn("The error could not be stored", self.err)
        with self.assertRaises(ValueError):
            self.state()

    def test_a_save_that_is_killed_leaves_the_old_state_whole(self):
        self.out.mkdir()
        st = record.State(workflow="w", pad="x" * 9000)
        st.path = self.out / "state.json"
        st.save()

        def halfway(path, text, *args, **kw):
            with path.open("w") as f:
                f.write(text[:4000])
            raise KeyboardInterrupt
        st["pad"] = "y" * 9000
        with mock.patch.object(pathlib.Path, "write_text", halfway), self.assertRaises(KeyboardInterrupt):
            st.save()
        self.assertEqual(self.state()["pad"], "x" * 9000)
        self.assertEqual(sorted(f.name for f in self.out.iterdir()), [".state.lock", "state.json"])


class TwoCommandsAtOnceTest(Base):
    """Two commands of one run, each with the state it read: what each saves is what it changed (State.save)."""

    def two(self, **state):
        self.out.mkdir(exist_ok=True)
        (self.out / "state.json").write_text(json.dumps({"workflow": "w", **state}))
        return record.State.load(self.out), record.State.load(self.out)

    def test_each_keeps_what_the_other_changed(self):
        one, two = self.two(extra_usd=1.0, repairs=[{"qid": "a"}], candidates={"1": {"last": "opened", "x": 1}},
                            owed={"id": "w_c1"})
        cand = one["candidates"]["1"]
        one["extra_usd"], cand["last"] = 1.5, "kept"
        one["repairs"].append({"qid": "b"})
        two["extra_usd"], two["candidates"]["1"]["reruns"] = 1.25, ["r"]
        two["repairs"].append({"qid": "c"})
        del two["owed"]
        two.save(), one.save()
        self.assertEqual(self.state(), {
            "workflow": "w", "extra_usd": 1.75, "repairs": [{"qid": "a"}, {"qid": "c"}, {"qid": "b"}],
            "candidates": {"1": {"last": "kept", "x": 1, "reruns": ["r"]}}})
        self.assertEqual(dict(one), self.state())  # and the command goes on with both
        cand["x"] = 2  # through the part it held before the save
        one.save()
        self.assertEqual(self.state()["candidates"]["1"], {"last": "kept", "x": 2, "reruns": ["r"]})
        two.reread()  # what it takes from the file is not its own change: saved again, the total counts once
        two.save()
        self.assertEqual(self.state()["extra_usd"], 1.75)

    def test_one_thing_both_changed_is_said_and_the_rest_is_kept(self):
        one, two = self.two(base="a", order=["x", "y"], gone={"k": 1})
        one.update(base="b", mine=1, order=["y"], gone={"k": 2})
        two.update(base="c", yours=2, order=["x"])
        del two["gone"]
        two.save()
        with self.assertRaises(record.Refused) as e:
            one.save()
        self.assertIn('base: it is "c" now, and this command had "b"', str(e.exception))
        self.assertIn('gone: it is not set now, and this command had {"k": 2}', str(e.exception))
        self.assertIn("order:", str(e.exception))
        self.assertEqual(self.state(), {"workflow": "w", "base": "c", "yours": 2, "mine": 1, "order": ["x"]})

    def test_numbers_that_name_a_batch_are_never_given_twice(self):
        one, two = self.two(spend_n=4)
        self.assertEqual([one.take("spend_n"), two.take("spend_n"), one.take("spend_n"), two.next_seq(), one.next_seq()],
                         [5, 6, 7, 1, 2])
        one.save(), two.save()
        self.assertEqual(self.state(), {"workflow": "w", "spend_n": 7, "seq": 3})

    def test_the_newest_row_of_the_run_has_what_both_changed(self):
        one, two = self.two(target=TARGET, workflow_row={"workflow_run_id": "w", "target": TARGET, "caveat": None})
        a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set)])
        with contextlib.redirect_stdout(io.StringIO()):
            record.write_workflow_row(a, one, {"caveat": "cut short"})
            record.write_workflow_row(a, two, {"search_mode": "lexical"})
        row = record_io.read_rows(self.out, "workflow", workflow_run_id="w")[-1]
        self.assertEqual((row["caveat"], row["search_mode"]), ("cut short", "lexical"))

    def test_a_run_begun_meanwhile_is_not_written_over(self):
        one, two = self.two(x=1)
        two.update(workflow="w2", x=2)
        two.save()
        one["x"] = 3
        for write in (one.save, one.next_seq):
            with self.assertRaisesRegex(record.Refused, "another command began workflow run w2"):
                write()
        self.assertEqual(self.state(), {"workflow": "w2", "x": 2})


class ModelRepoBase(Base):
    """A model in a git repository, as eval.toml's [model] repo names it."""

    def git(self, *args):
        env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
        return subprocess.run(["git", "-C", str(self.repo), *args], check=True, capture_output=True,
                              text=True, env=env).stdout.strip()

    def setUp(self):
        super().setUp()
        self.repo = self.tmp / "repo"
        (self.repo / "model").mkdir(parents=True)
        self.git("init", "-q", "-b", "main")
        (self.repo / "model" / "m.malloy").write_text("-- a comment\nsource: s is t\n")
        (self.repo / "notes.md").write_text("not the model\n")
        self.git("add", "-A")
        self.git("commit", "-qm", "base")
        self.base = self.git("rev-parse", "HEAD")
        # The set's eval.toml would name it as [model] repo (test_the_repo_is_eval_tomls_model_repo), and
        # a model server these tests reach none of.
        self.where = self.repo / "model"
        guard = mock.patch.object(record, "model_repo", lambda a: self.where)
        guard.start()
        self.addCleanup(guard.stop)


class OptionMatchTest(ModelRepoBase):
    """A latency candidate's edit declares the tables the simulated option it
    names costs (propose_rules.option_mismatch), at R candidate once the edit
    is made, and at its confirm replay on the finished edit."""

    def option(self, kind="materialized", source="s", grain=""):
        sim = self.tmp / "sim"
        sim.mkdir()
        (sim / "options.csv").write_text(f"option,kind,source,grain\no1,{kind},{source},{grain}\n")
        self.R("options", "--simulation", str(sim))

    def edit(self, text):
        (self.repo / "model" / "m.malloy").write_text(text)

    def test_an_edit_that_declares_other_tables_is_refused_with_what_differs(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        self.option()
        self.edit("-- a comment\n#(materialize)\nsource: other is t\nsource: s is t\n")
        msg = self.refused("candidate", "--option", "o1", "--title", "t")
        self.assertIn("the edit's declared tables do not match the option it writes: the edit declares a stored "
                      "copy of other, which the option o1 did not cost", msg)

    def test_the_option_s_own_tables_pass_and_an_unmade_edit_waits_for_its_confirm(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        self.option()
        self.R("candidate", "--option", "o1", "--title", "t", "--targets", "w0")  # nothing edited yet: not checked
        self.edit("-- a comment\n#(materialize)\nsource: other is t\nsource: s is t\n")
        wf = self.state()["workflow"]
        self.assertIn("the edit declares a stored copy of other", self.refused("measure", "--confirm", f"{wf}_c1"))
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        self.assertEqual(record.propose_rules.option_mismatch(
            {"option": "o1", "kind": "materialized", "source": "s", "grain": ""},
            record.declared_at(self.where, self.base), __import__("simulate").declared_tables(self.where)), [])

    def test_the_base_s_tables_are_read_on_a_python_whose_extractall_has_no_filter(self):
        # `filter` came in 3.11.4; on 3.11.2 naming it is a TypeError, which stopped a run at R candidate.
        import tarfile
        self.edit("#(materialize)\nsource: s is t\n")
        (self.repo / "model" / "sub").mkdir()
        (self.repo / "model" / "sub" / "n.malloy").write_text("#(materialize)\nsource: n is t\n")
        (self.repo / "model" / "out.malloy").symlink_to("/etc/hosts")
        self.git("add", "-A")
        self.git("commit", "-qm", "tables")

        def old(self, path=".", members=None, *, numeric_owner=False):
            raise AssertionError("extractall follows the archive's own paths here")
        with mock.patch.object(tarfile.TarFile, "extractall", old):
            got = record.declared_at(self.where, self.git("rev-parse", "HEAD"))
        self.assertEqual(sorted(got["materialized"]), ["n", "s"])
        self.assertIsNone(record.declared_at(self.where, "0" * 40))

    def test_a_path_out_of_the_archive_is_never_written(self):
        import tarfile
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w") as tar:
            for name in ("../up.malloy", "/abs.malloy", "a/../../up2.malloy", "ok.malloy"):
                body = f"#(materialize)\nsource: {re.sub('[^a-z]', '', name)} is t\n".encode()
                m = tarfile.TarInfo(name)
                m.size = len(body)
                tar.addfile(m, io.BytesIO(body))
        done = subprocess.CompletedProcess([], 0, stdout=buf.getvalue())
        with mock.patch.object(record.subprocess, "run", lambda *a, **k: done):
            self.assertEqual(sorted(record.declared_at(self.where, "HEAD")["materialized"]), ["okmalloy"])

    def test_a_kept_latency_edit_committed_after_its_confirm_gets_its_commit(self):
        # Run 2: record_commits read kept quality candidates only, so the kept
        # latency edit's page said "Not committed yet" after it was committed.
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")
        self.option()
        self.R("candidate", "--option", "o1", "--title", "t", "--targets", "w0")
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        wf = self.state()["workflow"]
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"],
                                      "median_ms": 4.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        (row,) = self.rows("opt_model_edit__")
        self.assertEqual((row["commit"], row["files"]), ("", "model/m.malloy"))
        self.git("commit", "-qam", "the kept latency edit")
        head = self.git("rev-parse", "HEAD")
        self.R("end")
        self.assertIn(f"stored its commit {head[:12]}", self.err)
        (row,) = self.rows("opt_model_edit__")
        self.assertEqual(row["commit"], head)


class LatencyRetryTest(ModelRepoBase):
    """After a dropped latency candidate the watched package still holds its
    edit: a base replay would measure it (FeederWatch run 2)."""
    option, edit = OptionMatchTest.option, OptionMatchTest.edit

    def dropped(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")
        self.option()
        self.R("candidate", "--option", "o1", "--title", "t", "--targets", "w0")
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        wf = self.state()["workflow"]
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"]},
                                  1: {"median_ms": 9000.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        self.fake.replay_extra = {}
        return wf

    def test_a_base_replay_of_another_model_than_the_kept_one_is_refused_with_how_to_put_it_back(self):
        self.dropped()
        (self.repo / "model" / "added.malloy").write_text("source: a is t\n")
        msg = self.refused("measure")
        self.assertIn("the model's files are not the model this run keeps", msg)
        tree = self.state()["start_tree"]
        self.assertIn(f"git -C {self.where} restore --source={tree} --staged --worktree -- .", msg)
        self.assertIn("remove added.malloy", msg)
        # With a reason it replays and says so.
        self.assertEqual(self.R("measure", "--why", "measuring the dropped edit's own noise on purpose")[0], 0)
        self.assertIn("going past a gate", self.err)
        # Put back, it replays.
        self.git("restore", f"--source={tree}", "--staged", "--worktree", "--", ".")
        (self.repo / "model" / "added.malloy").unlink()
        self.assertEqual(self.R("measure")[0], 0)

    def test_the_same_option_again_asks_what_is_different(self):
        self.dropped()
        self.git("restore", "--staged", "--worktree", "--", ".")
        self.R("measure")
        msg = self.refused("candidate", "--option", "o1", "--title", "t2", "--targets", "w0")
        self.assertIn("option o1 was tried in this workflow run and dropped", msg)
        self.assertIn('--why "<the reason>"', msg)
        self.assertEqual(self.R("candidate", "--option", "o1", "--title", "t2", "--targets", "w0", "--why",
                                "the base is replayed right beside it this time")[0], 0)
        (row,) = [r for r in self.rows("opt_candidate__") if r["candidate_id"].endswith("_c2")]
        self.assertEqual((row["gates"], row["why"]), ("repeated_edit", "the base is replayed right beside it this time"))



class ResumeKeepsLatencyTest(LatencyRetryTest):
    """P1-4's class, for a latency run: the model the run keeps, the replays of it, and what a candidate
    is compared with are in the record, so a resume keeps them."""

    def kept(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")
        self.option()
        self.R("candidate", "--option", "o1", "--title", "t", "--targets", "w0")
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        wf = self.state()["workflow"]
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        self.fake.replay_extra = {}
        return wf

    def test_the_kept_model_guard_still_speaks_after_a_dropped_candidate(self):
        """The dropped edit is still in the files: a base replay after a resume would measure it as the base."""
        self.dropped()
        before = self.resume()
        st = self.state()
        self.assertEqual(st["start_tree"], before["start_tree"])
        self.assertEqual((st["candidates"]["1"]["option"], st["candidates"]["1"]["base_tree"]),
                         (before["candidates"]["1"]["option"], before["candidates"]["1"]["base_tree"]))
        msg = self.refused("measure")
        self.assertIn("the model's files are not the model this run keeps", msg)
        self.assertIn(f"restore --source={before['start_tree']}", msg)
        # And the same option again is still asked what is different.
        self.git("restore", "--staged", "--worktree", "--", ".")
        self.R("measure")
        self.assertIn("option o1 was tried in this workflow run and dropped",
                      self.refused("candidate", "--option", "o1", "--title", "t2", "--targets", "w0"))

    def test_the_kept_candidates_model_is_still_the_one_the_run_keeps(self):
        wf = self.kept()
        before = self.resume()
        st = self.state()
        for k in ("base_replays", "baseline_replay", "base_n", "confirm_n"):
            self.assertEqual(st.get(k), before.get(k), k)
        c0, c = before["candidates"]["1"], st["candidates"]["1"]
        self.assertTrue(c0["cand_tree"])
        for k in ("cand_tree", "base_tree", "base_commit", "baseline", "noise_runs", "option", "confirm_replay"):
            self.assertEqual(c.get(k), c0.get(k), k)
        self.assertEqual(record.kept_tree(record.State.load(self.out))[0], c0["cand_tree"])
        # Put back to the start, the files are no longer the kept model: a base replay is refused.
        self.git("restore", f"--source={before['start_tree']}", "--staged", "--worktree", "--", ".")
        msg = self.refused("measure")
        self.assertIn(f"the model with {wf}_c1 kept", msg)
        self.assertIn(f"restore --source={c0['cand_tree']}", msg)
        # The kept model again: one more replay beside the confirm, and the next candidate has its base.
        self.git("restore", f"--source={c0['cand_tree']}", "--staged", "--worktree", "--", ".")
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(self.state()["base_replays"], [f"l-{wf}-3", f"l-{wf}-4"])

    def test_an_open_candidate_is_still_confirmed_against_its_base_and_its_noise(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure"), self.R("measure"), self.R("measure")
        self.option()
        self.R("candidate", "--option", "o1", "--title", "t", "--targets", "w0")
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        before = self.resume()
        c0, c = before["candidates"]["1"], self.state()["candidates"]["1"]
        self.assertEqual((c0["baseline"], c0["noise_runs"]), (f"l-{wf}-3", [f"l-{wf}-1", f"l-{wf}-2"]))
        for k in ("baseline", "noise_runs", "option", "simulation", "base_tree", "base_commit", "targets"):
            self.assertEqual(c.get(k), c0.get(k), k)
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}}
        self.assertEqual(self.R("measure", "--confirm", f"{wf}_c1")[0], 0)
        call = [x for x in self.fake.calls if x[:2] == ["EVAL", "query-replay"]][-1]
        self.assertEqual(pathlib.Path(call[call.index("--baseline") + 1]).name, f"l-{wf}-3")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")


    def test_a_candidate_an_earlier_run_opened_is_still_confirmed_against_its_baseline(self):
        """A published candidate is confirmed in a later run, which knew its baseline from the state alone."""
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf1 = self.state()["workflow"]
        self.R("measure"), self.R("measure")
        self.option()
        self.R("candidate", "--option", "o1", "--title", "t", "--targets", "w0")
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        self.R("candidate-status", "--candidate", f"{wf1}_c1", "--published", "--version", "2")
        self.R("end")
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertNotEqual(self.state()["workflow"], wf1)
        self.resume()
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}}
        self.assertEqual(self.R("measure", "--confirm", f"{wf1}_c1")[0], 0)
        call = [x for x in self.fake.calls if x[:2] == ["EVAL", "query-replay"]][-1]
        self.assertEqual(pathlib.Path(call[call.index("--baseline") + 1]).name, f"l-{wf1}-2")


class LatencyNextStepsTest(ModelRepoBase):
    """R show's "next" and each latency command's "Next:" line name the step
    improve-latency.md (and measure-latency.md) takes, at every state from R
    begin to after R end (FeederWatch run 3: R begin, R measure, R candidate
    and R predict printed none, and after a keep simulate --check and R
    options pointed away from step 4)."""
    option, edit = OptionMatchTest.option, OptionMatchTest.edit

    def first_next(self) -> str:
        """R show's first "waiting for" line; what the command before it printed is kept in `said`."""
        self.said = self.err
        return json.loads(self.R("show", "--json")[1])["waiting_for"][0]

    def said_next(self, first: str) -> None:
        """The command run before R show printed the same first step."""
        self.assertIn(f"# Next: {first}", self.said)

    def simulation(self, name: str, fastest_kind: str = "materialized") -> pathlib.Path:
        sim = self.work / "simulations" / name
        sim.mkdir(parents=True)
        (sim / "options.csv").write_text(f"option,kind,source,grain\nfastest,{fastest_kind},s,\nbaseline,none,,\n")
        (sim / "predictions.csv").write_text("option,qid,source,count,covered\nfastest,w0,s,4,yes\n")
        return sim

    def to_options(self) -> tuple[str, pathlib.Path]:
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        nxt = self.first_next()
        self.assertEqual(nxt, "the baseline, two replays of the unchanged model (improve-latency.md, step 1): "
                              "R measure, then R measure again; the second is the base")
        self.said_next(nxt)
        self.R("measure")
        nxt = self.first_next()
        self.assertEqual(nxt, "the second replay of the unchanged model (improve-latency.md, step 1): R measure; "
                              "it is the base")
        self.said_next(nxt)
        self.R("measure")
        base = self.work / "runs" / f"l-{wf}-2"
        nxt = self.first_next()
        self.assertEqual(nxt, f"the options (improve-latency.md, steps 2 and 3.1): the goal and limits in eval.toml "
                              f"[performance], then R exec -- EVAL simulate --set {self.set} --from {base} "
                              f"--count-rows, then R options --simulation {self.work / 'simulations' / f'sim-l-{wf}-2'}")
        self.said_next(nxt)
        return wf, base

    def test_a_kept_run_walks_the_workflow_from_begin_to_after_end(self):
        wf, base = self.to_options()
        sim = self.simulation(f"sim-l-{wf}-2")
        self.R("options", "--simulation", str(sim))
        nxt = self.first_next()
        self.assertEqual(nxt, 'choose fastest (improve-latency.md, step 3.2): R candidate --option fastest --title '
                              '"<what the edit does>" --what "<why this option>"')
        self.said_next(nxt)
        self.R("candidate", "--option", "fastest", "--title", "t", "--targets", "w0")
        cid = f"{wf}_c1"
        nxt = self.first_next()
        self.assertEqual(nxt, f"edit the copy (improve-latency.md, step 3.4), then its dry run (step 3.5): R exec -- "
                              f"EVAL simulate --set {self.set} --from {base} --candidate {self.where} --count-rows; "
                              f"then R predict --metric p95_ms --before <x> --after <y> --basis predicted --dry-run "
                              f"serves (step 3.6), or R reject --reason <why>")
        self.said_next(nxt)
        self.R("predict", "--metric", "p95_ms", "--before", "7250", "--after", "1140", "--basis", "predicted",
               "--dry-run", "serves")
        # R predict says what it stored, then what comes next.
        self.assertIn(f"# {cid} predicted: p95_ms 7250 -> 1140 (predicted; dry run: serves), stored.", self.err)
        build = "malloy-pub" if shutil.which("malloy-pub") else "npx @malloy-publisher/cli@latest"
        nxt = self.first_next()
        self.assertEqual(nxt, f"build and confirm (improve-latency.md, step 3.7): {build} materialize --url "
                              f"<model server> --environment <environment> --package {TARGET} --wait, then R measure "
                              f"--confirm {cid} --workload {self.set / 'workload.jsonl'}")
        self.said_next(nxt)
        # The other way on: a proxy to a host proposes it instead.
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertTrue(waits[1].startswith("on a proxy to a host: propose it instead (improve-latency.md, step 4)"),
                        waits)
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"],
                                      "median_ms": 4.0}}
        self.R("measure", "--confirm", cid)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        nxt = self.first_next()
        self.assertEqual(nxt, f"calibrate (improve-latency.md, step 3.7): R exec -- EVAL simulate --set {self.set} "
                              f"--check sim-l-{wf}-2 --against l-{wf}-3 --option fastest; then propose it (step 4)")
        self.said_next(nxt)
        # A simulation run after the keep, and R options, still lead to step 4, not to another candidate.
        after = self.simulation(f"sim-l-{wf}-3")
        self.R("options", "--simulation", str(after))
        self.assertEqual(self.first_next(), nxt)
        self.said_next(nxt)
        (sim / f"check-l-{wf}-3.json").write_text("{}")
        nxt = self.first_next()
        self.assertEqual(nxt, f"propose it (improve-latency.md, step 4): a pull request of {cid} opened from the copy, "
                              f"then R pr --url <url>; where sending the edit publishes it, put the write-up in the "
                              f"reply and skip R pr. Then R end, with no --reason")
        # A kept latency candidate takes its pull request.
        self.assertEqual(self.R("pr", "--url", "https://x/pull/9")[0], 0)
        nxt = self.first_next()
        self.assertEqual(nxt, "R end, with no --reason (improve-latency.md, step 5)")
        self.said_next(nxt)
        self.R("end")
        self.assertTrue(self.first_next().startswith("the step is ended: R push"))

    def test_fastest_the_model_as_it_is_ends_the_run(self):
        wf, _ = self.to_options()
        self.R("options", "--simulation", str(self.simulation(f"sim-l-{wf}-2", fastest_kind="none")))
        nxt = self.first_next()
        self.assertEqual(nxt, "fastest is the model as it is (improve-latency.md, step 3.2): say why for each table "
                              "(the simulate report does) and what would change it, then R end --reason nothing_to_do")
        self.said_next(nxt)

    def test_a_dropped_candidate_puts_the_model_back_and_replays_the_base_first(self):
        wf, _ = self.to_options()
        self.R("options", "--simulation", str(self.simulation(f"sim-l-{wf}-2")))
        self.R("candidate", "--option", "fastest", "--title", "t", "--targets", "w0")
        self.R("predict", "--metric", "p95_ms", "--before", "7250", "--after", "1140", "--basis", "predicted")
        self.edit("-- a comment\n#(materialize)\nsource: s is t\n")
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"]},
                                  1: {"median_ms": 9000.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        nxt = self.first_next()
        self.assertEqual(nxt, f"put the model back (R measure prints the command while the edit of {wf}_c1 is in the "
                              f"watched package), then R measure: the unchanged model again, so the next candidate's "
                              f"base is beside it (improve-latency.md, steps 3.7 and 3.3)")
        self.fake.replay_extra = {}
        self.git("restore", "--staged", "--worktree", "--", ".")
        self.R("measure")
        self.assertTrue(self.first_next().startswith(f"the options (improve-latency.md, steps 2 and 3.1): the goal and "
                                                     f"limits in eval.toml [performance], then R exec -- EVAL simulate "
                                                     f"--set {self.set} --from {self.work / 'runs' / f'l-{wf}-4'} "))

    def test_measure_latency_names_its_replay_then_r_end(self):
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        nxt = self.first_next()
        self.assertEqual(nxt, "the workload, then its replay (measure-latency.md, steps 2 and 3): R measure "
                              "--workload <file>, or R measure alone for the set's workload.jsonl")
        self.said_next(nxt)
        self.R("measure")
        nxt = self.first_next()
        self.assertEqual(nxt, "R end (measure-latency.md, step 5)")
        self.said_next(nxt)
        self.R("end")
        self.assertTrue(self.first_next().startswith("the step is ended: R push"))


class ModelChangeTest(ModelRepoBase):
    """A candidate's change to the model's files, stored when its run decides it."""

    def test_the_repo_is_eval_tomls_model_repo(self):
        mock.patch.stopall()
        a = mock.Mock(set_dir=self.set)
        self.assertIsNone(record.model_repo(a))
        (self.set / "eval.toml").write_text('[model]\nrepo = "../repo/model"\n')
        self.assertEqual(record.model_repo(a), (self.repo / "model").resolve())
        (self.set / "eval.toml").write_text('[model]\nrepo = "../work"\n')
        self.work.mkdir(exist_ok=True)
        self.assertIsNone(record.model_repo(a))  # a folder, but in no git repository

    def candidate(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertEqual(self.state()["candidates"]["1"]["base_commit"], self.base)

    def decide(self):
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("decide")

    def test_a_change_still_open_when_the_run_ends_is_undecided_with_its_diff_stored_and_its_edit_put_back(self):
        """Paid run 10: c3's check could not be compared, the run ended, and c3 was left "open" with no decision
        row and no diff stored. No change ends a run that way: R end stores its diff, records it undecided for
        the reason that the run ended before it was decided, and puts its edit back."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        before = model.read_text()
        model.write_text("source: s is t\n")
        self.R("measure")   # a half-measured check: it was never compared
        self.R("end", "--status", "stopped", "--reason", "budget")
        wf = self.state()["workflow"]
        c = self.state()["candidates"]["1"]
        self.assertEqual(c["last"], "undecided")
        (ev,) = [e for e in self.rows("opt_candidate_event__") if e["candidate_id"] == f"{wf}_c1" and e["event"] == "undecided"]
        self.assertEqual(ev["reason"], "run_ended")
        (d,) = [r for r in self.rows("opt_decision__") if r["candidate_id"] == f"{wf}_c1"]
        self.assertEqual((d["result"], d["reason"]), ("undecided", "run_ended"))
        (row,) = self.rows("opt_model_edit__")
        self.assertIn("\n--- a comment\n", row["diff"])   # the edit took the comment line out
        self.assertEqual(model.read_text(), before, "its edit is put back")
        self.assertIn(f"{wf}_c1: undecided: the run ended before it was decided", self.err)
        self.assertIn("its edit is put back", self.err)
        # Nothing is left open, and a run with no open change ends as before.
        self.assertIsNone(record.State.load(self.out).open_candidate())

    def test_an_edit_that_could_not_be_put_back_leaves_the_run_open_and_r_end_finishes_it(self):
        """R end recorded the open change undecided, closed the step, and only then put its edit back, so a
        put-back that failed left the edit served under a record that said the run had ended. Now it puts the
        edit back first: when that fails, nothing is recorded and the step stays open, and R end again puts
        it back before it records."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        before = model.read_text()
        model.write_text("source: s is t\n")
        self.R("measure")
        wf = self.state()["workflow"]
        with mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the load "
                                                                    "it had before"):
            msg = self.refused("end", "--status", "stopped", "--reason", "budget")
        self.assertIn(f"{wf}_c1's edit could not be put back (the line above says why), so the run is not ended", msg)
        self.assertIn("not served: the watching server still serves the load it had before", self.err)
        self.assertIsNotNone(self.state().get("step"))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
        self.assertFalse([r for r in self.rows("opt_decision__") if r["candidate_id"] == f"{wf}_c1"])
        # Once the server takes it up, R end puts the edit back (again: the files already hold the base) and
        # records the change.
        seen = []
        with mock.patch.object(record, "reload_target", lambda *a_: seen.append(a_[2]) or None):
            self.assertEqual(self.R("end", "--status", "stopped", "--reason", "budget")[0], 0)
        self.assertTrue(seen, "the put-back is tried again though the files already hold the base")
        self.assertEqual(model.read_text(), before)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "undecided")
        self.assertNotIn("put_back_pending", self.state()["candidates"]["1"])
        self.assertIsNone(self.state().get("step"))

    def test_a_serve_that_wrote_the_files_and_was_not_taken_up_leaves_no_side_said_served(self):
        """R served a change's base, then tried to serve its edit: the files were written, and the server was
        not seen to take them up, so the serve failed. R still held the base as the side served, so R end
        took the edit as put back already: it wrote nothing, said the model before the edit was served, and
        left the edit in the files. A failed serve now leaves no side said served."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        before = model.read_text()
        model.write_text("source: s is t\n")
        self.R("measure")
        a = argparse.Namespace(out=self.out, set_dir=self.set, env_file=None)
        st = record.State.load(self.out)
        c = st.cands()["1"]
        record.record_tree(a, st, c)   # the edit, as R measure served it
        self.assertTrue(record.serve_model(a, st, c, "baseline"))
        self.assertEqual(model.read_text(), before)
        with mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the load "
                                                                    "it had before"):
            self.assertFalse(record.serve_model(a, st, c, "candidate"))
        self.assertEqual(model.read_text(), "source: s is t\n", "the files were written before the check failed")
        self.assertEqual(self.state()["candidates"]["1"]["serving"], "unknown")
        self.R("end", "--status", "stopped", "--reason", "budget")
        self.assertEqual(model.read_text(), before, "R end puts the edit back")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "undecided")

    def test_files_changed_after_the_edit_was_measured_are_left_when_the_run_ends(self):
        """R served the edit it recorded, and somebody changed the model's files after that. The run ends
        with the change still open. R put "its edit" back because it had last served it, and wrote the
        model before the edit over files that no recorded tree and no stored diff holds. It now puts the
        edit back only when the files are a model this run recorded, and says where the others stand."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        model.write_text("source: s is t\n")
        self.R("measure")
        a = argparse.Namespace(out=self.out, set_dir=self.set)
        st = self.state()
        st["candidates"]["1"].update(cand_tree=record.snapshot_tree(a), serving="candidate")
        (self.out / "state.json").write_text(json.dumps(st))
        later = "source: s is t\n-- written after the check\n"
        model.write_text(later)
        self.R("end", "--status", "stopped", "--reason", "budget")
        wf = self.state()["workflow"]
        self.assertEqual(model.read_text(), later, "the files nobody recorded are left as they are")
        self.assertIn(f"{wf}_c1: the model's files hold neither its recorded edit nor a model this run "
                      f"recorded", self.err)
        self.assertIn(f"git tree {record.snapshot_tree(a)[:12]}", self.err)
        self.assertNotIn("its edit is put back", self.err)
        # The change is settled all the same, with the diff of the edit that was measured.
        self.assertEqual(self.state()["candidates"]["1"]["last"], "undecided")
        (row,) = self.rows("opt_model_edit__")
        self.assertIn("\n--- a comment\n", row["diff"])
        self.assertNotIn("written after the check", row["diff"])

    def test_a_put_back_that_stopped_part_way_keeps_the_run_open_until_the_files_are_put_back(self):
        """R end's put-back wrote one file and failed on the next. Run again, the files held neither the edit nor
        the model before it, so R end left them, recorded the change undecided and closed the step while
        nobody had put the edit back. Now it refuses, says how to put the model back, and records nothing."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        before = model.read_text()
        model.write_text("source: s is t\n")
        self.R("measure")
        wf = self.state()["workflow"]

        def half(a, tree):
            model.write_text("half written\n")
            raise OSError("disk full")
        with mock.patch.object(record, "write_tree", half):
            self.refused("end", "--status", "stopped", "--reason", "budget")
        msg = self.refused("end", "--status", "stopped", "--reason", "budget")
        self.assertIn(f"{wf}_c1's edit was being put back, and the model's files now hold neither its edit nor a "
                      f"model this run recorded", msg)
        self.assertIn("restore --source=", msg)
        self.assertEqual(model.read_text(), "half written\n", "R does not write over them")
        self.assertIsNotNone(self.state().get("step"))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
        self.assertFalse([r for r in self.rows("opt_decision__") if r["candidate_id"] == f"{wf}_c1"])
        # Put back by hand: R end serves that model and records the change.
        model.write_text(before)
        self.assertEqual(self.R("end", "--status", "stopped", "--reason", "budget")[0], 0)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "undecided")
        self.assertIsNone(self.state().get("step"))

    def test_a_model_a_decision_owes_is_served_before_the_next_candidate_opens(self):
        """A decision could not serve the model the run goes on from. R candidate opened the next candidate on
        whatever the files held, and the next measurement then wrote that model over the new edit. Now R
        candidate serves it first, and refuses when the files hold an edit made since."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        model.write_text("source: s is t\n")
        self.decide()
        st = record.State.load(self.out)
        record.record_tree(argparse.Namespace(out=self.out, set_dir=self.set), st, st.cands()["1"])
        owe(self.out, self.set, st, st.cands()["1"], "candidate")
        with mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the load "
                                                                    "it had before"):
            msg = self.refused("candidate", "--targets", "q2", "--title", "u")
        self.assertIn("was decided is not served (the line above says why)", msg)
        self.assertEqual(len(self.state()["candidates"]), 1)
        # An edit made before the next candidate opens is not written over.
        model.write_text("source: s is the next edit\n")
        msg = self.refused("candidate", "--targets", "q2", "--title", "u")
        self.assertIn("the model's files have changed since", msg)
        self.assertEqual(model.read_text(), "source: s is the next edit\n")
        self.assertIn("owed", self.state())
        model.write_text("source: s is t\n")
        self.assertEqual(self.R("candidate", "--targets", "q2", "--title", "u")[0], 0)
        self.assertNotIn("owed", self.state())
        self.assertEqual(len(self.state()["candidates"]), 2)

    def test_a_resume_from_rows_owes_what_the_state_owed(self):
        """A decision could not serve the model the run goes on from, and the run was resumed from its rows,
        with no state.json. The debt lived only in the state, so the resume dropped it and the next candidate
        opened on whatever the files held. It is now stored as rows, and a resume owes it again."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        model.write_text("source: s is t\n")
        failing = mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the "
                                                                         "load it had before")
        self.R("measure"), self.R("measure"), self.R("check")
        st = record.State.load(self.out)
        st.cands()["1"]["served_by_r"] = True  # R served its edit, so R serves the model after it
        st.save()
        with failing:
            self.R("decide")
        owed = self.state()["owed"]
        (row,) = [e for e in self.rows("opt_candidate_event__") if e["event"] == "serve_owed"]
        self.assertEqual((row["candidate_id"], row["side"], row["tree"], row["files"], row["reason"]),
                         (owed["id"], owed["side"], owed["tree"], owed["files"], owed["debt"]))
        self.resume()
        self.assertEqual({k: v for k, v in self.state()["owed"].items() if k != "what"},
                         {k: v for k, v in owed.items() if k != "what"})
        with failing:
            msg = self.refused("candidate", "--targets", "q2", "--title", "u")
        self.assertIn("is not served (the line above says why)", msg)
        self.assertEqual(len(self.state()["candidates"]), 1)
        # Served: the debt is paid in the rows too, so a resume after it owes nothing.
        self.assertEqual(self.R("candidate", "--targets", "q2", "--title", "u")[0], 0)
        self.assertNotIn("owed", self.state())
        self.assertTrue([e for e in self.rows("opt_candidate_event__") if e["event"] == "owed_served"])
        self.resume()
        self.assertNotIn("owed", self.state())

    def test_a_reopen_while_a_serve_is_owed_serves_it_first_and_never_over_the_candidates_reruns(self):
        """R dropped c1 and could not serve its base after it, so R owed it. R candidate --reopen c1 did not
        serve it. Its reruns then served c1's edit, and the guard before each measurement paid the debt by
        writing the base over it: the rerun read as the candidate's measured the base. Now the reopen serves
        the owed model first, or refuses, and nothing serves it during the reruns."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        before, edit = model.read_text(), "source: s is t\n"
        model.write_text(edit)
        self.R("measure"), self.R("measure"), self.R("check")
        st = record.State.load(self.out)
        # R served its edit (and recorded it), so R serves the model after it.
        st.cands()["1"]["served_by_r"] = True
        with contextlib.redirect_stdout(io.StringIO()):
            record.record_tree(argparse.Namespace(out=self.out, set_dir=self.set), st, st.cands()["1"])
        failing = mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the "
                                                                         "load it had before")
        self.fake.accept_rc, self.fake.rule_version = 1, 1
        with failing:
            self.R("decide")
        self.fake.rule_version = None
        c1 = self.state()["candidates"]["1"]
        self.assertEqual((c1["last"], self.state()["owed"]["side"]), ("dropped", "baseline"))
        why = "the keep rule changed since it was decided, so decide it again"
        with failing:
            msg = self.refused("candidate", "--reopen", c1["id"], "--why", why)
        self.assertIn("is not served (the line above says why)", msg)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped", "not reopened while the debt stands")
        self.assertEqual(self.R("candidate", "--reopen", c1["id"], "--why", why)[0], 0)
        self.assertNotIn("owed", self.state())
        self.assertEqual(model.read_text(), before, "the owed model, the base, is served")
        # The reruns serve each side; each is measured on the model its role names.
        measured = []
        rerun = record.measure_rerun

        def spy(a, st, extra):
            measured.append((record.next_rerun(st.open_candidate()[1])[0], model.read_text()))
            return rerun(a, st, extra)
        self.fake.accept_rc = 4
        with mock.patch.object(record, "measure_rerun", spy):
            self.R("decide")
        self.assertTrue([m for m in measured if m[0] == "candidate"])
        for side, text in measured:
            self.assertEqual(text, edit if side == "candidate" else before, side)

    def test_a_model_a_decision_owes_is_served_before_the_run_ends(self):
        """A decision could not serve the model the run goes on from, and the next step was R end, not another
        measurement. R end ended the run with the model owed never served: the files or the server could still
        hold the edit the decision undid. Now R end serves it first, and refuses, ending nothing, until it can."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        model.write_text("source: s is t\n")
        self.decide()
        st = record.State.load(self.out)
        record.record_tree(argparse.Namespace(out=self.out, set_dir=self.set), st, st.cands()["1"])
        owe(self.out, self.set, st, st.cands()["1"], "candidate")
        with mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the load "
                                                                    "it had before"):
            msg = self.refused("end", "--status", "done")
        self.assertIn("was decided is not served (the line above says why)", msg)
        self.assertIn("then R end again", msg)
        self.assertIsNotNone(self.state().get("step"))
        self.assertIn("owed", self.state())
        seen = []
        with mock.patch.object(record, "reload_target", lambda *a_: seen.append(a_[2]) or None):
            self.assertEqual(self.R("end", "--status", "done")[0], 0)
        self.assertTrue(seen, "the owed model is served before the run ends")
        self.assertNotIn("owed", self.state())
        self.assertIsNone(self.state().get("step"))

    def test_kept_edits_not_served_again_are_served_before_the_run_ends(self):
        """A reworded question's base answers could not serve the kept edits again, and R end was next. R end
        ended the run on the model before the kept edits. Now it serves them first, or refuses."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        before = model.read_text()
        model.write_text("source: s is t\n")
        self.decide()
        st = record.State.load(self.out)
        c = st.cands()["1"]
        self.assertEqual(c["last"], "kept")
        record.record_tree(argparse.Namespace(out=self.out, set_dir=self.set), st, c)
        # As reanswer_base leaves it: the files hold the model before the kept edits, which R could not serve again.
        model.write_text(before)
        owe(self.out, self.set, st, c, "candidate", f"the model with the kept edits ({c['id']})")
        with mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the load "
                                                                    "it had before"):
            msg = self.refused("end", "--status", "done")
        self.assertIn(f"the model with the kept edits ({c['id']}) is not served (the line above says why), so the "
                      f"run would end on another model", msg)
        self.assertIn("then R end again", msg)
        self.assertIsNotNone(self.state().get("step"))
        self.assertEqual(self.R("end", "--status", "done")[0], 0)
        self.assertEqual(model.read_text(), "source: s is t\n", "the kept edits are served again")
        self.assertNotIn("owed", self.state())
        self.assertIsNone(self.state().get("step"))

    def test_a_reworded_question_is_refused_while_a_candidate_is_open(self):
        """The conductor wrote the open candidate's edit, and R never served it. A reworded question's base
        runs were answered again on that edit and stored as the base's; with a kept edit, R wrote the base
        over the open edit and lost it from the files. Now R repair --question refuses while a candidate is
        open, and answers and writes nothing."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        model.write_text("source: s is the open edit\n")  # the conductor's edit; R never served it
        self.R("measure")
        before = (self.set / "cases.jsonl").read_text()
        runs = len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])
        msg = self.refused("repair", "--qid", "q1", "--question", "How many, reworded clearly?",
                           "--reason", "the wording was ambiguous about which rows count", "--needs-unchanged")
        self.assertIn("is open, and a reworded question is answered again on the base", msg)
        self.assertIn("R decide or R reject it", msg)
        self.assertEqual(len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]), runs, "nothing answered")
        self.assertEqual(model.read_text(), "source: s is the open edit\n")
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)

    def test_a_debt_an_older_loop_kept_is_refused_not_dropped(self):
        """A run in progress across the upgrade could hold a debt under the older loop's keys (kept_unserved, or
        serve_owed in its old shape). This loop does not read them, so the next measurement ran on the model
        before the kept edits. Now every command that serves or measures refuses until it is cleared."""
        self.candidate()
        st = record.State.load(self.out)
        cid = st.cands()["1"]["id"]
        st["kept_unserved"] = cid
        st.save()
        runs = len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])
        msg = self.refused("measure")
        self.assertIn("written by an older loop and owes a serve (kept_unserved", msg)
        self.assertIn(f"serve the kept edits of {cid} by hand and remove the kept_unserved key", msg)
        self.assertIn("written by an older loop", self.refused("end", "--status", "done"))
        self.assertEqual(len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]), runs, "nothing measured")
        st = record.State.load(self.out)
        st.pop("kept_unserved")
        st["serve_owed"] = {"id": cid, "when": "next"}
        st.save()
        self.assertIn("owes a serve (serve_owed", self.refused("measure"))

    def test_a_resume_from_rows_owes_the_kept_edits_the_state_owed(self):
        """R served the model before the kept edits and could not serve them again, so R owed them; then the
        run was resumed from its rows, with no state.json. The debt lived only in the state, so the resume
        dropped it and R end ended the run on the model before the kept edits. It is a row now."""
        self.candidate()
        model = self.repo / "model" / "m.malloy"
        before = model.read_text()
        model.write_text("source: s is t\n")
        self.decide()
        st = record.State.load(self.out)
        c = st.cands()["1"]
        self.assertEqual(c["last"], "kept")
        a = argparse.Namespace(out=self.out, set_dir=self.set, env_file=None)
        failing = mock.patch.object(record, "reload_target", lambda *_: "the watching server still serves the "
                                                                         "load it had before")
        with contextlib.redirect_stdout(io.StringIO()):
            record.record_tree(a, st, c)
        model.write_text(before)  # R served the model before the kept edits (a reworded question's answers)
        with failing, contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            record.put_kept_back(a, st, c)
        self.resume()
        with failing:
            msg = self.refused("end", "--status", "done")
        self.assertIn("is not served (the line above says why), so the run would end on another model", msg)
        self.assertEqual(self.R("end", "--status", "done")[0], 0)
        self.assertEqual(model.read_text(), "source: s is t\n", "the kept edits are served again")
        self.assertNotIn("owed", self.state())

    def test_a_kept_edit_stores_its_diff_commit_branch_and_pull_request(self):
        self.candidate()
        self.git("switch", "-qc", "edit")
        (self.repo / "model" / "m.malloy").write_text("source: s is t\n")
        (self.repo / "notes.md").write_text("changed, but not the model\n")
        self.git("commit", "-qam", "edit")
        head = self.git("rev-parse", "HEAD")
        self.decide()
        (row,) = self.rows("opt_model_edit__")
        wf = self.state()["workflow"]
        self.assertEqual((row["edit_id"], row["candidate_id"], row["kind"]), (f"{wf}_c1", f"{wf}_c1", "candidate"))
        self.assertEqual((row["base_commit"], row["commit"], row["branch"]), (self.base, head, "edit"))
        self.assertEqual((row["files"], row["added"], row["removed"], row["truncated"]),
                         ("model/m.malloy", "0", "1", "false"))
        self.assertIn("\n--- a comment\n", row["diff"])
        self.assertNotIn("notes.md", row["diff"])
        self.assertEqual(row["pr_url"], "")
        self.R("pr", "--url", "https://example.com/o/r/pull/7")
        (row,) = self.rows("opt_model_edit__")
        self.assertEqual((row["pr_url"], row["commit"]), ("https://example.com/o/r/pull/7", head))

    def test_an_uncommitted_edit_is_the_working_tree_with_no_commit_and_the_index_untouched(self):
        self.candidate()
        (self.repo / "model" / "new.malloy").write_text("source: n is t\n")
        self.decide()
        (row,) = self.rows("opt_model_edit__")
        self.assertEqual((row["commit"], row["branch"], row["files"], row["added"]), ("", "main", "model/new.malloy", "1"))
        self.assertEqual(self.git("diff", "--cached", "--name-only"), "")
        self.assertEqual(self.git("status", "--porcelain"), "?? model/new.malloy")

    def test_a_kept_edit_committed_after_it_was_decided_gets_its_commit_when_r_next_runs(self):
        # Paid run 4: each kept edit was committed after R decided it, so its page said "Not committed when it
        # was decided" for good. The workflow says to commit it before the next candidate; R records the commit.
        self.candidate()
        (self.repo / "model" / "m.malloy").write_text("source: s is t\n")
        self.decide()
        (row,) = self.rows("opt_model_edit__")
        self.assertEqual(row["commit"], "")
        self.git("commit", "-qam", "the kept edit")
        head = self.git("rev-parse", "HEAD")
        self.R("candidate", "--targets", "q2", "--title", "u")
        self.assertIn(f"stored its commit {head[:12]}", self.err)
        (row,) = [r for r in self.rows("opt_model_edit__") if r["candidate_id"].endswith("_c1")]
        self.assertEqual(row["commit"], head)

    def test_r_flags_a_kept_edit_left_uncommitted_when_the_next_candidate_opens(self):
        self.candidate()
        (self.repo / "model" / "m.malloy").write_text("source: s is t\n")
        self.decide()
        self.R("candidate", "--targets", "q2", "--title", "u")
        self.assertIn("is not committed", self.err)
        self.assertIn("git commit", self.err)

    def test_a_rejected_edit_is_stored_too_and_no_repo_stores_nothing(self):
        self.candidate()
        (self.repo / "model" / "m.malloy").write_text("source: s is u\n")
        self.R("reject", "--reason", "trade")
        (row,) = self.rows("opt_model_edit__")
        self.assertEqual((row["added"], row["removed"]), ("1", "2"))
        self.where = None
        self.R("candidate", "--targets", "q2", "--title", "u")
        self.R("reject", "--reason", "trade")
        self.assertEqual(len(self.rows("opt_model_edit__")), 1)

    def test_a_long_diff_is_cut_at_a_line_and_counted_whole(self):
        diff = "diff --git a/m b/m\n--- a/m\n+++ b/m\n@@ -1 +1,3000 @@\n" + "".join(f"+line {i}\n" for i in range(3000))
        row = record.change_row(edit_id="c", workflow_run_id="w", target="t", diff=diff)
        self.assertEqual((row["added"], row["diff_bytes"], row["truncated"]), (3000, len(diff), False))
        with mock.patch.object(record, "DIFF_CAP", 1000):
            stored, cut = record.cap_diff(diff, record.DIFF_CAP)
        self.assertTrue(cut)
        self.assertLessEqual(len(stored.encode()), 1000)
        self.assertTrue(stored.endswith("\n"))
        self.assertTrue(diff.startswith(stored))

    def test_a_planted_change_by_hand_carries_the_caveat(self):
        f = self.tmp / "plant.diff"
        f.write_text("diff --git a/model/m.malloy b/model/m.malloy\n@@ -1 +1 @@\n-x\n+y\n")
        why = self.refused("model-edit", "--id", "w1_planted", "--planted", "--workflow", "w1", "--target", TARGET,
                           "--diff", str(f))
        self.assertIn("caveat", why)
        self.R("model-edit", "--id", "w1_planted", "--planted", "--workflow", "w1", "--target", TARGET,
               "--diff", str(f), "--caveat", "Planted for a demo.", "--at", "2026-12-09T12:12:55-07:00")
        self.R("model-edit", "--candidate", "w1_c2", "--target", TARGET, "--base", self.base,
               "--commit", self.base, "--undoes", "w1_planted")
        rows = {r["edit_id"]: r for r in self.rows("opt_model_edit__")}
        self.assertEqual((rows["w1_planted"]["kind"], rows["w1_planted"]["caveat"], rows["w1_planted"]["candidate_id"]),
                         ("planted", "Planted for a demo.", ""))
        self.assertEqual(rows["w1_planted"]["at"], "2026-12-09T19:12:55+00:00")  # stored in UTC
        self.assertEqual((rows["w1_c2"]["workflow_run_id"], rows["w1_c2"]["undoes"], rows["w1_c2"]["diff"]),
                         ("w1", "w1_planted", ""))


class CandidateChecksTest(ModelRepoBase):
    """Propose's checks run on every candidate R opens, on its diff from the
    base (propose_rules.check_candidate): a target owned elsewhere, a golden in
    the edit, an edit already rejected."""

    def keyed(self, **splits):
        cases = [{"qid": q, "split": splits.get(q, "dev"),
                  "golden": {"kind": "value", "value": {"q1": 48213, "q9": 77391}.get(q, 5)}}
                 for q in QIDS]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))

    def edit(self, text):
        (self.repo / "model" / "m.malloy").write_text(f"source: s is t\n// {text}\n")

    def test_a_working_key_in_the_edit_needs_a_reason(self):
        self.keyed()
        self.baseline()
        self.edit("the answer is 48213")
        msg = self.refused("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("the edit states q1's answer", msg)
        self.R("candidate", "--targets", "q1", "--title", "t", "--why", "48213 is a fixed business constant")
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "leaked_golden")

    def test_a_held_out_key_in_the_edit_cannot_be_passed_and_is_not_named(self):
        self.keyed(q9="holdout")
        self.baseline()
        self.edit("the answer is 77391")
        msg = self.refused("candidate", "--targets", "q1", "--title", "t", "--why", "any")
        self.assertIn("an edit states a held-out answer in the line", msg)
        self.assertNotIn("q9", no_temp_names(msg))

    def test_a_target_another_owner_holds_is_left_out(self):
        self.baseline()
        st = self.state()
        run = self.work / "runs" / st["checks"][str(st["baseline_check"])]["a"][0]
        with (run / "findings.jsonl").open("a") as f:
            for e in ({"kind": "issue", "issue_id": "x:skill", "qids": ["q1"], "owner": "agent-skill",
                       "component": "construction", "primary_code": "SYNTAX", "diagnosis": "d"},
                      {"kind": "issue", "issue_id": "x:model", "qids": ["q2"], "owner": "model",
                       "component": "get_context/model", "primary_code": "MISSING", "diagnosis": "d"}):
                f.write(json.dumps(e) + "\n")
                f.write(json.dumps({"kind": "issue_status", "issue_id": e["issue_id"], "status": "open"}) + "\n")
        self.R("candidate", "--targets", "q1,q2", "--title", "t")
        self.assertIn("q1 is left out of the targets: q1 is in no open finding owned by model or "
                      "package-skill", self.err)
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q2"])
        self.assertIn("what a model doc would change for the agent", self.err)
        # Aimed at it anyway with a reason: flagged and stored, never refused.
        self.R("reject", "--reason", "other")
        why = "best is undefined in the model; a doc naming each reading changes what the agent gives"
        self.R("candidate", "--targets", "q1", "--title", "t", "--target-ok", "q1", "--why", why)
        self.assertEqual(self.state()["candidates"]["2"]["targets"], ["q1"])
        row = next(r for r in self.rows("opt_candidate__") if r["n"] == "2")
        self.assertEqual((row["gates"], row["why"]), ("not_actionable", why))

    def test_r_candidate_says_which_rule_kept_each_target(self):
        """Paid run 7, item 6: R candidate opened a candidate on a question whose only cluster was the
        answering skill's, without a word. The rule was that the question was unstable. It now says so, and
        an unstable question whose judge is the flaky half is left out like any other the model does not own."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        # q1: different answers on the two tries (the answer is flaky). q4: the same answer, verdicts differ.
        self.fake.verdicts[f"q-{wf}-1a"] = dict(self.fake.default)
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": "no_match", "q4": "no_match"}
        self.fake.answers[f"q-{wf}-1b"] = {"q1": "It is 12 for q1, counting the delivered ones only."}
        self.fake.classes["q1"] = "answerer_slip"
        self.fake.classes["q4"] = "question_or_rubric"
        self.R("measure"), self.R("measure"), self.R("check")
        run = self.work / "runs" / f"q-{wf}-1a"
        with (run / "findings.jsonl").open("a") as f:
            for e in ({"kind": "issue", "issue_id": "x:skill", "qids": ["q1", "q4"], "owner": "agent-skill",
                       "component": "construction", "primary_code": "NEVER-ASKED", "diagnosis": "d"},
                      {"kind": "issue", "issue_id": "x:model", "qids": ["q2"], "owner": "model",
                       "component": "get_context/model", "primary_code": "MISSING", "diagnosis": "d"}):
                f.write(json.dumps(e) + "\n")
                f.write(json.dumps({"kind": "issue_status", "issue_id": e["issue_id"], "status": "open"}) + "\n")
        halves = {r["qids"]: r["owner"] for r in self.rows("opt_finding__") if r["code"].startswith("UNSTABLE-")}
        self.assertEqual(halves, {"q1": "model", "q4": "dataset"})
        self.R("candidate", "--targets", "q1,q2,q4", "--title", "t")
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q1", "q2"])
        self.assertIn("# targets, and the rule that kept each: q1 (unstable, right on 1 of 2 tries: its own finding fd-",
                      self.err)
        self.assertIn("is the model's, though no diagnose finding of it is); q2 (an open finding the model or a "
                      "package skill owns)", self.err)
        self.assertIn("q4 is left out of the targets: q4 is in no open finding owned by model or package-skill",
                      self.err)
        self.assertIn("It is unstable, and its finding fd-", self.err)
        self.assertIn("is the set's (the judge is flaky", self.err)
        self.R("reject", "--reason", "other")
        self.R("candidate", "--targets", "q4", "--title", "t", "--target-ok", "q4", "--why", "the doc settles it")
        self.assertIn("q4 (in no finding the model or a package skill owns, kept with --target-ok and your reason)",
                      self.err)

    def test_an_edit_already_rejected_needs_a_reason(self):
        import attempts
        self.baseline()
        self.edit("a doc line")
        diff = record.model_diff(mock.Mock(set_dir=self.set), self.where, self.base, None)
        attempts.append(self.set, attempts.row(what="the same doc line", outcome="dropped", baseline="b",
                                               candidates=["c"], targets=["q1"], failed={}, effect={}, diff=diff))
        msg = self.refused("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("the same edit was dropped on", msg)
        self.assertIn("(the same doc line)", msg)


    def test_r_decide_checks_the_edit_again_as_it_was_finished(self):
        # In an agent session the candidate is opened before the edit is done:
        # R candidate saw a clean edit, R decide sees the finished one.
        self.keyed(q9="holdout")
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.edit("the answer is 48213")
        self.R("measure"), self.R("measure"), self.R("check")
        msg = self.refused("decide")
        self.assertIn("At decision time, the edit as it stands: the edit states q1's answer", msg)
        self.assertEqual(self.rows("opt_decision__"), [])
        self.R("decide", "--why", "48213 is a fixed business constant")
        self.assertIn("going past a gate (an edit that states a working question's answer)", self.err)
        self.assertIn("48213 is a fixed business constant",
                      (self.out / "notes" / f"{self.state()['workflow']}_c1.md").read_text())
        # A held-out golden in the finished edit cannot be passed, with or without a reason.
        self.R("candidate", "--targets", "q1", "--title", "t2", "--target-ok", "q1",
               "--why", "48213 is a fixed business constant")
        self.edit("77391")
        self.R("measure"), self.R("measure"), self.R("check")
        msg = self.refused("decide", "--why", "any")
        self.assertIn("an edit states a held-out answer in the line", msg)

    def test_a_gate_passed_at_r_candidate_is_not_asked_again(self):
        self.keyed()
        self.baseline()
        self.edit("the answer is 48213")
        self.R("candidate", "--targets", "q1", "--title", "t", "--why", "48213 is a fixed business constant")
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertEqual(self.R("decide")[0], 0)


class EditKindTest(ModelRepoBase):
    """Every quality candidate states its kind of edit (propose_rules.KINDS_OF_EDIT), kept on its row and
    in the state; a define edit names its attested source; a curate edit is checked on the served model
    once it is made; and no edit goes on once the set's sign-off setting changed during the run."""

    def setUp(self):
        super().setUp()
        import edit_checks
        self.checks = edit_checks
        self.compile_errors, self.query_errors = [], {}
        hooks = (mock.patch.object(edit_checks, "COMPILE_PACKAGE", lambda *a, **k: list(self.compile_errors)),
                 mock.patch.object(edit_checks, "COMPILE", lambda base, env, pkg, model, text, **k: (
                     (None, self.query_errors[text]) if text in self.query_errors else ("select 1", None))))
        # No eval.toml: a set with one would have R ask its model server on the way.
        server = types.SimpleNamespace(publisher="http://model", environment="e", package="p", model_path="m.malloy",
                                       repo=self.repo / "model")
        self.signoff = {"by": "person", "turnedOnBy": ""}
        # The package's reports and the model files it serves, as the server answers: one report with two
        # tiles, and a file per served model. `tile_errors` is why a tile's query fails, by its text.
        self.reports = {"overview.malloy": ["s -> kpis", "s -> by_month"]}
        self.served_models = {"m.malloy": {"sources": [{"name": "s"}]}}
        self.tile_errors: dict[str, str] = {}

        def get(base, path, timeout=30):
            tail = path.split("/packages/p", 1)[1]
            if tail == "/reports":
                return [{"path": r} for r in self.reports]
            if tail.startswith("/reports/"):
                return {"tiles": [{"kind": "query", "query": q} for q in self.reports[tail[len("/reports/"):]]]
                        + [{"kind": "text", "name": "intro"}]}
            if tail[len("/models/"):] in self.served_models:
                return self.served_models[tail[len("/models/"):]]
            raise OSError("HTTP Error 404: Not Found")
        hooks += (mock.patch.object(edit_checks, "SERVER", lambda set_dir, publisher=None: server),
                  mock.patch.object(edit_checks, "GET", get),
                  mock.patch.object(edit_checks, "RUN", lambda base, env, pkg, model, text: (
                      [], self.tile_errors.get(text))),
                  mock.patch.object(record, "signoff_now", lambda a: dict(self.signoff)))
        for h in hooks:
            h.start()
            self.addCleanup(h.stop)
        (self.set / "set.json").write_text(json.dumps({"conventions": [
            {"id": "summer", "term": "summer", "means": "4 June to 12 September",
             "source": {"document": "as-received/questions.md", "when": "2026-09-21"}, "questions": ["q1"]}]}))
        (self.set / "workload.jsonl").write_text(
            json.dumps({"qid": "w1", "query": "run: s -> { select: * }"}) + "\n"
            + json.dumps({"qid": "w2", "query": "run: s -> { group_by: raw_ts }"}) + "\n")

    def edit(self, text="// hidden"):
        (self.repo / "model" / "m.malloy").write_text(f"source: s is t\n{text}\n")

    def test_a_candidate_with_no_kind_is_refused(self):
        self.baseline()
        msg = self.refused("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "")
        self.assertIn("every edit states its kind: describe, structure, define, curate, index", msg)
        self.assertIn("expected one of describe", self.refused("candidate", "--targets", "q1", "--title", "t",
                                                               "--edit-kind", "rename"))
        self.assertEqual(self.rows("opt_candidate__"), [])

    def test_an_unattended_define_edit_rests_on_a_convention_or_is_refused(self):
        """Any eight characters of --attested-by, or a --why, let it through before."""
        self.golden_of("q1", definitions=[{"term": "summer", "source": "attested", "convention": "summer"}])
        self.baseline()
        define = ("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define")
        self.state_set(lambda st: st.update(optimize=True))
        for how in (("--attested-by", "the finance handbook"), ("--attested-by", "summer", "--attested-by", "the owner"),
                    ("--attested-by", "the set's convention summer: me"), ("--why", "the owner said so"), ()):
            msg = self.refused(*define, *how)
            self.assertIn("rests on a convention of the set, named by its id", msg)
            self.assertIn("R definitions", msg)
        self.assertEqual(self.rows("opt_candidate__"), [])
        # One opened with a person there is held before it is measured, once nobody is.
        self.state_set(lambda st: st.update(optimize=False))
        self.R(*define, "--attested-by", "the finance handbook")
        self.edit()
        self.state_set(lambda st: st.update(optimize=True))
        runs = len(self.fake.calls)
        self.assertIn("rests on a convention of the set", self.refused("measure"))
        self.assertEqual(len(self.fake.calls), runs)
        self.R("reject", "--reason", "other")
        self.git("checkout", "-q", "--", ".")
        self.R(*define, "--attested-by", "summer")
        self.assertIn("the set's convention summer", self.rows("opt_candidate__")[-1]["attested_source"])

    def golden_of(self, qid, **more):
        rows = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        for r in rows:
            if r["qid"] == qid:
                r["golden"] = {**r["golden"], **more}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))

    def test_an_unattended_edit_that_defines_a_term_is_held_whatever_it_is_called(self):
        self.golden_of("q1", definitions=[{"term": "best", "source": "nobody"}])
        self.baseline()
        self.state_set(lambda st: st.update(optimize=True))
        for kind, attested, text, held in (("structure", (), "dimension: best is a > 3", True),
                                           ("structure", ("--attested-by", "summer"), "dimension: best is a > 3", True),
                                           ("describe", (), "#(doc) best is one of a", False)):
            self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", kind, *attested)
            self.edit(text)
            runs = len(self.fake.calls)
            if held:
                self.assertIn("so it says what the term means", self.refused("measure"))
                self.assertEqual(len(self.fake.calls), runs)
            else:
                self.assertEqual(self.R("measure")[0], 0)
                self.R("check", "--abandon")
            self.R("reject", "--reason", "other")
            self.git("checkout", "-q", "--", ".")

    def test_an_unattended_edit_that_adds_what_its_diagnosis_calls_undefined_is_held(self):
        self.baseline()
        self.state_set(lambda st: st.update(optimize=True))
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "structure")
        self.edit("dimension: best is a > 3")
        finding = {"kind": "issue", "issue_id": "i1", "primary_code": "MISSING", "subject": "best", "qids": ["q1"]}
        runs = len(self.fake.calls)
        with mock.patch.object(record, "base_findings", lambda a, labels: [finding] if labels else None):
            self.assertIn("by its golden or its diagnosis", self.refused("measure"))
        self.assertEqual(len(self.fake.calls), runs)
        with mock.patch.object(record, "base_findings", lambda a, labels: [{**finding, "qids": ["q2"]}]):
            self.assertEqual(self.R("measure")[0], 0)

    def test_the_kind_is_kept_on_the_row_and_in_the_state(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "structure")
        (row,) = self.rows("opt_candidate__")
        self.assertEqual((row["edit_kind"], row["attested_source"]), ("structure", ""))
        self.assertEqual(self.state()["candidates"]["1"]["edit_kind"], "structure")
        self.assertIn("Kind of edit: structure.", (self.out / "notes" / f"{row['candidate_id']}.md").read_text())

    def test_a_define_edit_with_no_attested_source_asks_for_a_reason_and_is_flagged(self):
        self.baseline()
        msg = self.refused("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define")
        self.assertIn("names no attested source. The loop cannot invent what the business means", msg)
        self.assertIn("With a reason it goes ahead flagged", msg)
        self.assertIn('--why "<the reason>"', msg)
        self.assertEqual(self.rows("opt_candidate__"), [])
        # Something said that names nobody is an invalid value, and no reason passes it.
        msg = self.refused("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define",
                           "--attested-by", "me", "--why", "the owner said so")
        self.assertIn("Invalid --attested-by 'me'", msg)
        self.assertEqual(self.rows("opt_candidate__"), [])
        # With a reason it is stored with no source and the flag, and R show and R end name it.
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define",
               "--why", "the owner said delivered means Complete, in chat")
        (row,) = self.rows("opt_candidate__")
        self.assertEqual((row["edit_kind"], row["attested_source"], row["gates"], row["why"]),
                         ("define", "", "source_missing", "the owner said delivered means Complete, in chat"))
        c = self.state()["candidates"]["1"]
        self.assertEqual((c["attested_source"], c["unattested_why"], c["kind_gates"]),
                         ("", "the owner said delivered means Complete, in chat", ["source_missing"]))
        self.assertIn("No attested source: flagged for a person to confirm",
                      (self.out / "notes" / f"{row['candidate_id']}.md").read_text())
        shown = self.R("show")[1]
        self.assertIn(f"flagged for a person: {row['candidate_id']} (open): a define edit that names no attested "
                      f"source. It went ahead because: the owner said delivered means Complete, in chat.", shown)
        self.assertEqual(len(json.loads(self.R("show", "--json")[1])["flagged"]), 1)
        self.assertIn("Flagged for a person: " + row["candidate_id"],
                      record.end_words(record.State.load(self.out), "improve-quality", "completed", ""))

    def test_a_define_edit_names_its_attested_source(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define", "--attested-by", "summer")
        (row,) = self.rows("opt_candidate__")
        self.assertEqual((row["edit_kind"], row["attested_source"], row["gates"] or ""),
                         ("define", "the set's convention summer: as-received/questions.md, 2026-09-21", ""))
        self.assertEqual(self.state()["candidates"]["1"]["attested_source"], row["attested_source"])
        self.assertNotIn("flagged for a person", self.R("show")[1])

    def test_several_attested_sources_are_each_read_and_said_back(self):
        """Paid run 7, item 8 and part 2: two conventions went in as one string, the script did not say
        whether it matched them, and R show and R end named neither the kind nor the source."""
        conv = json.loads((self.set / "set.json").read_text())
        conv["conventions"].append({"id": "customer", "term": "customer", "means": "someone we delivered to",
                                    "source": {"by": "the business", "when": "2026-09-21"}, "questions": ["q2"]})
        (self.set / "set.json").write_text(json.dumps(conv))
        self.baseline()
        # One flag for each source; a value that is only convention ids, joined by commas, is read as each.
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define",
               "--attested-by", "summer, customer", "--attested-by", "the finance handbook, section 3")
        (row,) = self.rows("opt_candidate__")
        self.assertEqual(row["attested_source"], "the set's convention summer: as-received/questions.md, 2026-09-21; "
                         "the set's convention customer: the business, 2026-09-21; the finance handbook, section 3")
        self.assertIn("matched to the set's conventions: summer, customer; taken as a person or a document, not a "
                      'convention of the set: "the finance handbook, section 3"', self.err)
        cid = row["candidate_id"]
        # R show and R end name the kind and the source, for a person to confirm.
        self.assertIn(f"{cid}: open, a define edit, attested by: the set's convention summer: "
                      f"as-received/questions.md, 2026-09-21; the set's convention customer", self.R("show")[1])
        self.assertIn(f"open 1 ({cid}: a define edit, attested by: the set's convention summer",
                      record.end_words(record.State.load(self.out), "improve-quality", "completed", ""))
        self.R("reject", "--reason", "other")
        # A mistyped id is not silently a convention: it is said back as words.
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define", "--attested-by", "summers, customer")
        self.assertIn('taken as a person or a document, not a convention of the set: "summers, customer"', self.err)
        # A describe edit says its kind too.
        self.R("reject", "--reason", "other")
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertIn(": open, a describe edit, targets q1", self.R("show")[1])

    def test_a_define_edit_only_in_a_guide_asks_for_a_reason(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t", "--edit-kind", "define",
               "--attested-by", "the finance handbook, section 3", "--skip-search", "a guide is not searched")
        (self.repo / "model" / "guide.md").write_text("Sales means net sales.\n")
        msg = self.refused("measure")
        self.assertIn("a define edit that changes no model file (model/guide.md)", msg)
        self.assertIn("belongs in the field's description in the model", msg)
        self.R("measure", "--why", "the rule spans every source, so it belongs in the guide")
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "define_outside_model")
        self.R("measure")  # asked once for the candidate

    def test_a_curate_edit_that_breaks_the_package_is_refused(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "hide raw_ts", "--edit-kind", "curate",
               "--skip-search", "hiding a field is not a search edit")
        self.edit("// raw_ts is private now")
        self.compile_errors = ["report.malloy:4: 'raw_ts' is not defined"]
        msg = self.refused("measure", "--why", "no reason goes past it")
        self.assertIn("the package does not compile with the curate edit: report.malloy:4: 'raw_ts' is not "
                      "defined", msg)
        self.compile_errors = []
        self.R("measure")
        self.assertIn("the package compiles, and all 2 queries of", self.err)
        self.assertEqual(self.state()["candidates"]["1"]["curate_check"]["failed"], 0)

    def test_a_curate_edit_that_breaks_a_query_people_ran_asks_for_a_reason(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "hide raw_ts", "--edit-kind", "curate",
               "--skip-search", "hiding a field is not a search edit")
        self.edit("// raw_ts is private now")
        self.query_errors = {"run: s -> { group_by: raw_ts }": "compile error: 'raw_ts' is not defined"}
        msg = self.refused("measure")
        self.assertIn("1 of 2 queries people ran no longer work on the curate edit (first: w2", msg)
        self.R("measure", "--why", "raw_ts is the unadjusted time, wrong for every report; the owner said so")
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "curate_workload")
        # With no workload to check, that is said and asks for a reason too.
        (self.set / "workload.jsonl").unlink()
        self.state_set(lambda st: st["candidates"]["1"].pop("kind_gates"))
        self.assertIn("was not checked against the queries people ran", self.refused("measure"))

    def test_a_curate_edit_that_stops_a_report_tile_loading_asks_for_a_reason(self):
        """What curation can break that a compile does not show: a tile over a source the edit took off
        the package's published surface answers 404 when it is run."""
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "publish only s", "--edit-kind", "curate",
               "--skip-search", "checked here by hand")
        self.edit("// an index.malloy now publishes only s")
        self.R("measure")
        self.assertIn("(curate): all 2 tiles of the package's 1 report(s) load on the edit", self.err)
        self.assertIn("(curate): the package has no data app under public/", self.err)
        self.assertIn("every report of the package still loads its tiles: pass; every model file a data app under "
                      "public/ queries is still queryable: pass", self.err)
        self.R("check", "--abandon")
        self.tile_errors = {"run: s -> by_month": "HTTP 404: No published source named 'tiles' in index.malloy"}
        msg = self.refused("measure")
        self.assertIn("1 of 2 tiles of the package's reports no longer load on the curate edit (first: "
                      "overview.malloy, s -> by_month: HTTP 404: No published source named 'tiles' in index.malloy)",
                      msg)
        self.assertIn("publish the source that tile reads (export it from index.malloy)", msg)
        self.R("measure", "--why", "the by-month tile is retired with this change; the owner said so")
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "curate_reports")

    def test_a_curate_edit_that_hides_what_a_data_app_queries_asks_for_a_reason(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "publish only s", "--edit-kind", "curate",
               "--skip-search", "checked here by hand")
        self.edit("// an index.malloy now publishes only s")
        app = self.repo / "model" / "public" / "app"
        app.mkdir(parents=True)
        (app / "app.js").write_text('// reads ../../other.malloy too\nconst MODEL = "m.malloy";\n')
        (self.repo / "model" / "public" / "vendor").mkdir()
        (self.repo / "model" / "public" / "vendor" / "lib.js").write_text('x = "vendored.malloy"\n')
        self.R("measure")
        self.assertIn("(curate): every model file the data app queries is still queryable (m.malloy)", self.err)
        self.R("check", "--abandon")
        # The file the app queries is no longer served: on a curated package it answers 404.
        self.served_models = {}
        msg = self.refused("measure")
        self.assertIn("1 of 1 model files a data app under public/ queries are no longer queryable on the curate "
                      "edit (first: m.malloy: the server does not serve it (HTTP Error 404: Not Found))", msg)
        self.assertIn("export what the app queries from index.malloy and point the app at that file", msg)
        # An app that names no model file of the package: the script cannot tell, says so, and asks.
        self.served_models = {"m.malloy": {"sources": [{"name": "s"}]}}
        (app / "app.js").write_text("const MODEL = window.MODEL_PATH;\n")
        msg = self.refused("measure")
        self.assertIn("the curate edit was not checked against the package's data app: the data app under public/ "
                      "(1 file(s)) quotes no model file of the package, so the script cannot tell which model "
                      "files it queries", msg)
        self.R("measure", "--why", "the app reads index.malloy, which the edit adds; I opened the page and it loads")
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "curate_apps")

    def test_an_edit_made_before_the_candidate_opens_is_checked_when_it_opens(self):
        # `eval.py optimize` edits first, then opens the candidate: a failure stops it before any measurement.
        self.baseline()
        self.edit("// raw_ts is private now")
        self.compile_errors = ["report.malloy:4: 'raw_ts' is not defined"]
        argv = ("candidate", "--targets", "q1", "--title", "hide raw_ts", "--edit-kind", "curate",
                "--skip-search", "hiding a field is not a search edit")
        self.assertIn("a curate edit: the package does not compile with the curate edit", self.refused(*argv))
        self.assertEqual(self.rows("opt_candidate__"), [])
        self.compile_errors = []
        self.query_errors = {"run: s -> { group_by: raw_ts }": "compile error: 'raw_ts' is not defined"}
        self.assertIn("1 of 2 queries people ran no longer work", self.refused(*argv))
        self.R(*argv, "--why", "raw_ts is the unadjusted time; the owner says no report should read it")
        (row,) = self.rows("opt_candidate__")
        self.assertIn("curate_workload", row["gates"])
        self.R("measure")  # the reason given when it opened still holds

    def state_set(self, change):
        st = self.state()
        change(st)
        (self.out / "state.json").write_text(json.dumps(st))

    def test_no_edit_goes_on_once_the_signoff_setting_changed(self):
        self.baseline()
        self.assertEqual(self.state()["signoff"], {"by": "person", "turnedOnBy": ""})
        self.signoff = {"by": "review_agent", "turnedOnBy": "the conductor"}
        msg = self.refused("candidate", "--targets", "q1", "--title", "t", "--why", "no reason goes past it")
        self.assertIn("the set's [signoff] setting changed during this run (it was person; it is now "
                      "review_agent, turned on by the conductor)", msg)
        self.assertIn("a person changes it between runs", msg)


class AuditFixtures:
    """Made-up transcripts of a conductor, for the golden audit's tests."""

    def transcript(self, *entries, mark=True):
        """A transcript of the conductor: it ran R begin and got the newest
        mark back, as the audit finds it (golden_audit.conductor_files).
        The set gets one sealed holdout question: a set of working questions
        only has no held-out golden to read (golden_audit.holds_held_out)."""
        f = self.tmp / "session.jsonl"
        sealed = self.set / "held-out" / "cases.jsonl"
        if not sealed.exists():
            sealed.parent.mkdir(parents=True, exist_ok=True)
            sealed.write_text(json.dumps({"qid": "h1", "split": "holdout",
                                          "golden": {"kind": "scalar", "value": {"n": 1}}}) + "\n")
        if mark:
            m = self.marks[-1]
            entries = (
                {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "toolu_b", "name": "Bash",
                                                               "input": {"command": "R begin --task x"}}]}},
                {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "toolu_b",
                                                          "content": f"# golden audit mark {m}: ..."}]}},
                *entries)
        f.write_text("".join(json.dumps(e) + "\n" for e in entries))
        return str(f)

    def read_of(self, path, ts):
        return {"type": "assistant", "timestamp": ts, "message": {"content": [
            {"type": "tool_use", "id": "toolu_9", "name": "Read", "input": {"file_path": path}}]}}

    def hit(self):
        """A transcript of this run's conductor in which a call named the sealed folder, after R begin."""
        later = (record_io.utcnow() + datetime.timedelta(minutes=1)).isoformat()
        return self.transcript(self.read_of(str(self.set / "held-out" / "cases.jsonl"), later))


class RunSetTest(Base):
    """Every verb after R begin reads the set the run began with."""

    def bare(self, *argv):
        """record.main with --out only, and what it read as its set."""
        a = record.parser().parse_args([*argv[:1], "--out", str(self.out), *argv[1:]])
        return record.run_set(a)

    def test_a_verb_without_set_uses_the_run_s_and_another_is_refused(self):
        self.assertEqual(self.bare("show"), record.DEFAULT_SET)
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual(self.bare("measure"), self.set.resolve())
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(record.main(["show", "--out", str(self.out)]) or 0, 0)
        other = self.tmp / "other"
        other.mkdir()
        with self.assertRaises(SystemExit) as e:
            self.bare("measure", "--set", str(other))
        self.assertIn(str(other.resolve()), str(e.exception))
        self.assertIn(str(self.set.resolve()), str(e.exception))
        # The same set by another spelling, and a run of its own on another set, are not refused.
        self.assertTrue(self.bare("measure", "--set", str(self.set / "..") + "/" + self.set.name))
        self.assertEqual(self.bare("begin", "--task", "measure-latency", "--target", "t2", "--new",
                                   "--set", str(other)), other)


class GoldenAuditTest(AuditFixtures, Base):
    """The golden audit in R: it reads the run's transcript for a call that names a place a held-out golden
    is kept, at R begin, before every paid step, at R show, R candidate, R decide and R end."""

    def test_a_read_of_the_set_voids_the_candidates(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        wf = self.state()["workflow"]
        later = (record_io.utcnow() + datetime.timedelta(minutes=1)).isoformat()
        t = self.transcript(self.read_of(str(self.set / "held-out" / "cases.jsonl"), later))
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertIn("read a held-out golden", self.refused("decide", "--transcript", t))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "undecided")
        [ev] = [r for r in self.rows("opt_candidate_event__") if r["reason"] == "golden_read"]
        self.assertEqual((ev["candidate_id"], ev["event"]), (f"{wf}_c1", "undecided"))
        notes = (self.out / "notes" / f"{wf}_c1.md").read_text()
        # What the audit found, as it is: a call that named the place (it cannot tell a read from a mention).
        self.assertIn("a Read call of the conductor named the sealed held-out goldens (held-out/)", notes)
        self.assertIn("toolu_9", notes)
        self.assertTrue((self.out / "audit" / f"{wf}.json").is_file())
        # R end audits again, refuses too, and writes no second event.
        self.refused("end", "--transcript", t)
        self.assertEqual(len([r for r in self.rows("opt_candidate_event__") if r["reason"] == "golden_read"]), 1)

    def test_end_refuses_and_records_a_key_read_with_no_candidate(self):
        # A measure-quality run opens no candidate, so the candidate event
        # cannot carry it: the step does, and R end exits non-zero.
        self.baseline(task="measure-quality")
        wf = self.state()["workflow"]
        later = (record_io.utcnow() + datetime.timedelta(minutes=1)).isoformat()
        t = self.transcript(self.read_of(str(self.set / "held-out" / "cases.jsonl"), later))
        self.assertIn("read a held-out golden", self.refused("end", "--transcript", t))
        [ended] = [r for r in self.rows("opt_step__") if r["event"] == "ended" and r["command"] != "True"
                   and r["seq"] == "1"]
        self.assertEqual((ended["status"], ended["reason"]), ("stopped", "golden_read"))
        self.assertTrue((self.out / "audit" / f"{wf}.json").is_file())
        self.assertIsNone(self.state().get("step"))

    def test_a_read_of_the_dev_working_copy_voids_nothing(self):
        """The conductor may read the dev goldens: the set's working copy."""
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        later = (record_io.utcnow() + datetime.timedelta(minutes=1)).isoformat()
        t = self.transcript(self.read_of(str(self.set / "cases.jsonl"), later),
                            self.read_of(str(self.set / "gold" / "q1.json"), later))
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("decide", "--transcript", t)
        self.assertNotIn("golden_read", [r["reason"] for r in self.rows("opt_candidate_event__")])

    def test_a_read_before_the_run_and_no_transcript_change_nothing(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        t = self.transcript(self.read_of(str(self.set / "held-out" / "cases.jsonl"), "2020-01-01T00:00:00Z"))
        self.R("end", "--transcript", t)
        # The audit changed nothing. The run's end leaves no change open: it is undecided because the run ended.
        self.assertEqual(self.state()["candidates"]["1"]["last"], "undecided")
        self.R("end") if self.state().get("step") else None
        events = [(r["event"], r["reason"]) for r in self.rows("opt_candidate_event__")]
        self.assertNotIn("golden_read", [e for e, _ in events] + [r for _, r in events])
        self.assertIn(("undecided", "run_ended"), events)

    def test_begin_prints_a_mark_and_keeps_its_digest_and_time(self):
        import golden_audit
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        [m] = self.state()["audit_marks"]
        self.assertIn(f"golden audit mark {self.marks[-1]}", self.err.splitlines()[-1])
        # Never the mark itself: an agent that reads the state cannot print it into another transcript.
        self.assertEqual(m["sha256"], golden_audit.mark_digest(self.marks[-1]))
        self.assertNotIn(self.marks[-1], (self.out / "state.json").read_text())
        self.assertTrue(golden_audit.parse_time(m["issued"]))
        self.R("begin", "--mark")
        self.assertEqual(len(self.state()["audit_marks"]), 2)
        self.assertEqual(self.state()["audit_marks"][-1]["sha256"], golden_audit.mark_digest(self.marks[-1]))

    def test_no_transcript_holding_the_mark_decides_nothing(self):
        # A transcript that never got this run's mark is another agent's: the
        # audit says it could not run, rather than audit it.
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        t = self.transcript(mark=False)
        msg = self.refused("decide", "--transcript", t)
        self.assertIn("could not run", msg)
        self.assertIn("R begin --mark", msg)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
        self.assertIn("could not run", self.refused("end", "--transcript", t))
        [ended] = [r for r in self.rows("opt_step__") if r["event"] == "ended" and r["command"] != "True"
                   and r["reason"] == "golden_audit_failed"]
        self.assertEqual(ended["status"], "stopped")
        self.assertNotIn("golden_read", [r["event"] for r in self.rows("opt_candidate_event__")])

    def test_no_transcript_at_all_is_recorded_as_not_audited(self):
        # Another agent CLI or a hosted conductor keeps no transcript here:
        # R end is not refused, and the step and the audit file say the goldens
        # were not audited.
        self.baseline(task="measure-quality")
        wf = self.state()["workflow"]
        rc, _ = self.R("end")
        self.assertEqual(rc, 0)
        self.assertIn("SKIPPED, not audited", self.err)
        [ended] = [r for r in self.rows("opt_step__") if r["event"] == "ended" and r["command"] != "True"
                   and r["seq"] == "1"]
        self.assertEqual((ended["status"], ended["reason"]), ("done", "golden_audit_skipped"))
        self.assertTrue(json.loads((self.out / "audit" / f"{wf}.json").read_text())["skipped"])

    def test_a_set_with_no_cases_has_nothing_to_audit(self):
        # A latency-only set: no cases.jsonl, so no key to read. R end ends
        # the step as asked, not stopped as golden_audit_failed.
        self.baseline(task="measure-quality")
        (self.set / "cases.jsonl").unlink()
        t = self.transcript(mark=False)
        self.R("end", "--transcript", t)
        self.assertIn("nothing to audit", self.err)
        self.assertFalse([r for r in self.rows("opt_step__") if r["reason"] in ("golden_audit_failed", "golden_read")])

    def test_a_latency_run_that_judged_no_answer_has_nothing_to_audit(self):
        # No golden decides a latency run, so a transcript without its mark does not stop R end.
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        t = self.transcript(mark=False)
        self.assertEqual(self.R("end", "--transcript", t)[0], 0)
        self.assertIn("a latency run that judged no answer", self.err)
        [ended] = [r for r in self.rows("opt_step__") if r["event"] == "ended"]
        self.assertEqual(ended["status"], "done")

    def test_a_latency_run_that_holds_a_check_is_still_audited(self):
        st = record.State(last_task="improve-latency", checks={"1": {}}, candidates={})
        self.assertFalse(record.judged_nothing(st))
        self.assertTrue(record.judged_nothing(record.State(last_task="improve-latency", checks={})))
        self.assertFalse(record.judged_nothing(record.State(last_task="measure-quality", checks={})))

    # ---- paid run 9: the audit first ran at R candidate, after $25.47 of base check; and R show went on
    # offering candidate 1 after the refusal.

    def test_the_audit_stops_every_paid_step_before_it_starts(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        t = self.hit()
        self.fake.calls.clear()
        for verb in (("measure",), ("check",), ("judge-check",), ("measure", "--search"),
                     ("exec", "--", "EVAL", "diagnose", "--run", "x"),
                     ("exec", "--", "SCRIPT", "read_model.py", "ask")):
            msg = self.refused(*verb, "--transcript", t)
            self.assertIn("this run is void: a Read call of the conductor named the sealed held-out goldens", msg)
            self.assertIn("counts a tool call that names a place a held-out golden is kept as having read", msg)
            self.assertIn("fresh agent session", msg)
        # Nothing ran: no answer, no judge, no agent.
        self.assertEqual(self.fake.calls, [])
        self.assertEqual(self.state()["void"]["reason"], "golden_read")

    def test_the_audit_runs_and_passes_before_each_paid_step(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        t = self.transcript()
        for verb in (("measure",), ("measure",), ("check",), ("show",)):
            self.R(*verb, "--transcript", t)
            self.assertIn("golden audit: 0 reads of a held-out golden", self.err, verb)
        self.assertNotIn("void", self.state())

    def test_a_hit_found_after_the_base_check_is_said_by_show_with_one_next_step(self):
        self.baseline()
        self.judged()
        rc, before = self.R("show")
        self.assertIn("waiting for:", before)
        rc, out = self.R("show", "--transcript", self.hit())
        [first, last] = [x for x in out.splitlines() if x.startswith("VOID:")]
        self.assertEqual(first, last)
        self.assertEqual(out.splitlines()[-1], last)
        self.assertIn("this run is void, and nothing more of it is measured or decided: a Read call of the "
                      "conductor named the sealed held-out goldens (held-out/)", last)
        self.assertIn("Next, and only this: R end (it refuses, as it should", last)
        # No candidate to try, and nothing else to wait for.
        self.assertNotIn("waiting for:", out)
        self.assertNotIn("next: go on", out)
        self.assertNotIn("try candidate", out)
        # It stays void without the transcript: the state says so, and every paid step is refused.
        self.assertIn("VOID:", self.R("show")[1])
        self.assertIn("this run is void", self.refused("measure", "--search"))
        self.assertIn("this run is void", self.refused("candidate", "--targets", "q1", "--title", "t"))
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["waiting_for"], [rep["void"]["next"]])

    def test_the_end_of_a_void_run_stores_what_the_audit_found(self):
        self.baseline()
        msg = self.refused("end", "--transcript", self.hit())
        self.assertIn("this run is void", msg)
        self.assertIn("The step is ended as stopped, golden_read.", msg)
        [ended] = [r for r in self.rows("opt_step__") if r["event"] == "ended" and r["reason"] == "golden_read"]
        self.assertIn("a Read call of the conductor named the sealed held-out goldens (held-out/)", ended["why"])
        # The step is over, so the one thing left is the fresh session, which may keep the paid check.
        out = self.R("show")[1]
        self.assertIn("Next, and only this: report the call the audit named", out)
        self.assertNotIn("R end (it refuses", out)
        self.assertIn("R begin --take-over", out)

    def test_begin_says_what_the_audit_counts_before_anything_is_paid(self):
        self.transcript(mark=False)
        self.R("begin", "--task", "improve-quality", "--target", TARGET, "--transcript", str(self.tmp / "session.jsonl"))
        self.assertIn("golden audit: on.", self.err)
        self.assertIn("names a place a held-out golden is kept voids the run", self.err)
        self.assertIn("Write notes with a file tool, never with a shell command", self.err)
        # The mark stays the last line: a cut output still shows it.
        self.assertIn("golden audit mark", self.err.splitlines()[-1])

    def test_begin_with_no_transcript_says_the_run_will_not_be_audited(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("there is NO transcript to read", self.err)

    def test_a_later_step_of_a_void_run_does_not_begin(self):
        # A holdout question of the set itself, which R begin seals: begin seals again, from the working copy.
        with (self.set / "cases.jsonl").open("a") as f:
            f.write(json.dumps({"qid": "h1", "split": "holdout", "golden": {"kind": "scalar", "value": {"n": 1}}}) + "\n")
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        t = self.hit()
        self.assertIn("this run is void", self.refused("begin", "--task", "measure-quality", "--transcript", t))

    def test_a_key_read_says_to_start_from_a_fresh_session(self):
        self.baseline(task="measure-quality")
        later = (record_io.utcnow() + datetime.timedelta(minutes=1)).isoformat()
        t = self.transcript(self.read_of(str(self.set / "held-out" / "cases.jsonl"), later))
        self.assertIn("fresh agent session that has never read a held-out golden", self.refused("end", "--transcript", t))


class TakeOverTest(AuditFixtures, Base):
    """R begin --take-over: a fresh session goes on with a run that stopped before its first candidate and
    keeps its paid base check (paid run 9: the check was paid, the session was voided, nothing was kept)."""

    def served(self, content="c0ffee"):
        """The model server serves `content`: FakeEval's runs measured c0ffee."""
        from boxes import pin
        return mock.patch.multiple(pin, served_hash=lambda server: content,
                                   server_of=lambda set_dir: argparse.Namespace())

    def stopped(self):
        """A run whose base check is VALID and whose session was voided before any candidate."""
        with (self.set / "cases.jsonl").open("a") as f:
            f.write(json.dumps({"qid": "h1", "split": "holdout", "golden": {"kind": "scalar", "value": {"n": 1}}}) + "\n")
        self.baseline()
        self.refused("end", "--transcript", self.hit())
        return self.state()["workflow"]

    def fresh(self, *entries):
        """Another session's transcript: it got the newest mark, and made `entries`."""
        f = self.tmp / "fresh.jsonl"
        e = ({"type": "assistant", "message": {"content": [{"type": "tool_use", "id": "toolu_f", "name": "Bash",
                                                            "input": {"command": "R begin --take-over"}}]}},
             {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "toolu_f",
                                                       "content": f"# golden audit mark {self.marks[-1]}: ..."}]}},
             *entries)
        f.write_text("".join(json.dumps(x) + "\n" for x in e))
        return str(f)

    def test_a_fresh_session_keeps_the_paid_base_check_and_pays_for_nothing(self):
        wf = self.stopped()
        self.fake.calls.clear()
        with self.served():
            self.R("begin", "--take-over")
        st = self.state()
        self.assertEqual((st["workflow"], st["step"]["task"], st["baseline_check"]), (wf, "improve-quality", 1))
        self.assertNotIn("void", st)
        self.assertEqual(len(st["audit_marks"]), 1)  # the stopped session's marks are set aside
        self.assertEqual(st["taken_over"][0]["void"]["reason"], "golden_read")
        # What the audit found in the stopped session is kept, beside the file the next audit writes.
        [kept] = (self.out / "audit").glob(f"{wf}.before-step-*.json")
        self.assertEqual(json.loads(kept.read_text())[0]["tool_use_id"], "toolu_9")
        self.assertIn("2 run(s) of its VALID checks stand", self.err)
        self.assertIn("golden audit mark", self.err.splitlines()[-1])
        [row] = [r for r in self.rows("opt_step__") if r["event"] == "started" and "taken over" in r["why"]]
        self.assertEqual(row["task"], "improve-quality")
        # The fresh session's transcript is clean, so the run goes on: the check stands, a candidate opens.
        t = self.fresh()
        msg = self.refused("check", "--transcript", t)
        self.assertIn("no check is open: check 1 is VALID and stands", msg)
        self.assertIn("R measure would start a new check, which is paid", msg)
        out = self.R("show", "--transcript", t)[1]
        self.assertIn("check 1 (baseline, the base): VALID", out)
        self.assertNotIn("VOID", out)
        self.judged()
        self.R("candidate", "--targets", "q1", "--title", "t", "--transcript", t)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
        # No answer, judge or agent ran for any of it.
        self.assertEqual([w[:2] for w in self.fake.calls if w[:2] in (["EVAL", "run"], ["EVAL", "diagnose"])], [])

    def test_a_run_stopped_by_an_older_script_is_read_from_its_rows_and_its_audit_file(self):
        # Paid run 9's own record: its state was written before R kept how a run ended, so what is known of
        # the stop is the step's row (stopped, golden_read) and the audit's file.
        self.stopped()
        st = self.state()
        for key in ("void", "ended"):
            st.pop(key)
        (self.out / "state.json").write_text(json.dumps(st))
        for f in self.out.glob("opt_workflow_event__st_*_e.csv"):   # and its step row held no `why`
            with f.open() as h:
                rows = list(csv.DictReader(h))
            with f.open("w", newline="") as h:
                w = csv.DictWriter(h, fieldnames=list(rows[0]))
                w.writeheader()
                w.writerows({**r, "why": ""} for r in rows)
        out = self.R("show")[1]
        [void] = {x for x in out.splitlines() if x.startswith("VOID:")}
        self.assertIn("a Read call of the conductor named the sealed held-out goldens (held-out/) (session.jsonl "
                      "line 3, call toolu_9)", void)
        self.assertIn("R begin --take-over", void)
        self.assertIn("this run is void", self.refused("begin", "--task", "improve-quality"))
        with self.served():
            self.R("begin", "--take-over")
        self.assertEqual(self.state()["step"]["task"], "improve-quality")
        self.assertNotIn("VOID", self.R("show", "--transcript", self.fresh())[1])

    def test_the_stopped_sessions_hit_is_not_the_fresh_sessions(self):
        self.stopped()
        with self.served():
            self.R("begin", "--take-over")
        # Both transcripts are searched: only the one that got the new mark is the conductor's.
        self.R("show", "--transcript", str(self.tmp / "session.jsonl"), "--transcript", self.fresh())
        self.assertIn("golden audit: 0 reads of a held-out golden", self.err)
        self.assertNotIn("void", self.state())

    def test_a_hit_in_the_fresh_session_voids_the_run_again(self):
        self.stopped()
        with self.served():
            self.R("begin", "--take-over")
        later = (record_io.utcnow() + datetime.timedelta(minutes=1)).isoformat()
        t = self.fresh(self.read_of(str(self.set / "held-out" / "cases.jsonl"), later))
        self.assertIn("this run is void", self.refused("measure", "--search", "--transcript", t))

    def test_a_changed_model_is_refused(self):
        self.stopped()
        with self.served("0ther"):
            msg = self.refused("begin", "--take-over")
        self.assertIn("the model changed since the check ran", msg)
        self.assertIn("serves content 0ther", msg)
        self.assertIn("measured c0ffee", msg)
        self.assertIsNone(self.state().get("step"))
        self.assertEqual(self.state()["void"]["reason"], "golden_read")

    def test_a_changed_golden_is_refused(self):
        self.stopped()
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        cases[0]["golden"]["rubric"] = "something else"
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        with self.served():
            msg = self.refused("begin", "--take-over")
        self.assertIn("the set changed since run", msg)
        self.assertIn("start a new run", msg)

    def test_a_run_from_before_sets_were_hashed_this_way_needs_a_new_run(self):
        # The set is the same: saying it changed sends the person looking for an edit nobody made.
        for f in (self.work / "runs").glob("*/run.json"):
            meta = json.loads(f.read_text())
            f.write_text(json.dumps({**meta, "datasetSha": "0" * 64}))
        self.stopped()
        for f in (self.work / "runs").glob("*/run.json"):
            meta = json.loads(f.read_text())
            f.write_text(json.dumps({**meta, "datasetSha": "0" * 64}))
        with self.served():
            msg = self.refused("begin", "--take-over")
        self.assertIn("before the way sets are hashed changed", msg)
        self.assertNotIn("the set changed", msg)
        self.assertIn("start a new run", msg)

    def test_a_run_that_opened_a_candidate_is_not_taken_over(self):
        self.baseline()
        self.judged()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("end", "--status", "stopped", "--reason", "budget_reached")
        with self.served():
            msg = self.refused("begin", "--take-over")
        self.assertIn("it opened 1 candidate(s), and an edit the stopped session chose is not taken over", msg)

    def test_an_open_run_and_a_run_with_no_valid_check_are_not_taken_over(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        with self.served():
            self.assertIn("is still open, so it did not stop", self.refused("begin", "--take-over"))
            self.R("end", "--status", "stopped", "--reason", "budget_reached")
            self.assertIn("no VALID check of the base model to keep", self.refused("begin", "--take-over"))

    def test_a_run_stopped_for_another_reason_says_a_fresh_session_can_go_on(self):
        self.baseline()
        self.R("end", "--status", "stopped", "--reason", "turn_limit")
        out = self.R("show")[1]
        self.assertIn("A fresh agent session can go on with this run: its check 1 of the base model is paid for", out)
        self.assertIn("R begin --take-over", out)


class RerunTest(Base):
    """More runs needed: R decide asks, R measure --rerun runs them, R sets the roles."""

    def open_candidate(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        return self.state()["workflow"]

    def accepts(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]]

    def test_more_runs_needed_then_reruns_on_both_models(self):
        wf = self.open_candidate()
        self.assertIn("no reruns are asked for", self.refused("measure", "--rerun"))
        self.fake.accept_rc = 4
        self.assertEqual(self.R("decide")[0], 0)
        c = self.state()["candidates"]["1"]
        self.assertEqual((c["last"], c["rounds"], c["plan"]["baseline"], c["plan"]["candidate"]),
                         ("open", 1, ["q1"], ["q1", "q4"]))
        # Nothing is decided yet, so no candidate event but `open`.
        self.assertEqual({r["event"] for r in self.rows("opt_candidate_event__")}, {"open"})
        self.assertIn("not done", self.refused("decide"))
        for _ in range(6):
            self.assertEqual(self.R("measure", "--rerun")[0], 0)
        self.assertIn("round 1 is done", self.refused("measure", "--rerun"))
        runs = [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]][-6:]
        labels = [r[r.index("--label") + 1] for r in runs]
        self.assertEqual(labels, [f"q-{wf}-c1r1c{i}" for i in (1, 2, 3)] + [f"q-{wf}-c1r1b{i}" for i in (1, 2, 3)])
        self.assertEqual({r[r.index("--only") + 1] for r in runs[:3]}, {"q1,q4"})
        self.assertEqual({r[r.index("--only") + 1] for r in runs[3:]}, {"q1"})
        m = {r["run_id"]: r for r in self.rows("opt_measurement__")}
        self.assertEqual((m[f"q-{wf}-c1r1b2"]["role"], m[f"q-{wf}-c1r1b2"]["rerun"],
                          m[f"q-{wf}-c1r1b2"]["candidate_id"]), ("baseline", "1", f"{wf}_c1"))
        self.assertEqual(m[f"q-{wf}-c1r1c1"]["role"], "candidate")
        self.assertEqual(m[f"q-{wf}-1a"]["rerun"], "")
        roles = {(r["run_id"], r["role"]) for r in self.rows("opt_candidate_run__")}
        self.assertIn((f"q-{wf}-c1r1b1", "baseline"), roles)
        self.assertIn((f"q-{wf}-c1r1c3", "candidate"), roles)
        # Round 2: every run on each side is named; still not final.
        self.R("decide")
        last = self.accepts()[-1]
        bases = [last[i + 1] for i, w in enumerate(last) if w == "--baseline"]
        cands = [last[i + 1] for i, w in enumerate(last) if w == "--run"]
        self.assertEqual((len(bases), len(cands)), (5, 5))
        self.assertTrue(bases[-1].endswith(f"q-{wf}-c1r1b3") and cands[-1].endswith(f"q-{wf}-c1r1c3"))
        self.assertNotIn("--final", last)
        for _ in range(6):
            self.R("measure", "--rerun")
        # After two rounds the decision is made on what is there.
        self.fake.accept_rc = 5
        self.R("decide")
        self.assertIn("--final", self.accepts()[-1])
        self.assertEqual(self.state()["candidates"]["1"]["last"], "undecided")
        ev = {r["event"] for r in self.rows("opt_candidate_event__")}
        self.assertEqual(ev, {"open", "undecided"})
        # Undecided is not a drop, and the loop goes on.
        self.R("candidate", "--targets", "q2", "--title", "t2")

    def test_the_diagnose_command_names_a_question_wrong_only_on_a_rerun_of_the_model(self):
        # Paid run 5: after a kept edit, summer was listed "unstable, a failure to fix" (wrong on a rerun of the
        # kept model only), and the one diagnose command's --only named two other questions.
        wf = self.open_candidate()
        self.fake.accept_rc = 4
        self.R("decide")
        self.fake.verdicts[f"q-{wf}-c1r1c2"] = {**self.fake.default, "q4": "no_match"}
        for _ in range(6):
            self.R("measure", "--rerun")
        self.fake.accept_rc = 0
        self.R("decide")
        shown = self.R("show")[1]
        self.assertIn("unstable, a failure to fix: q4: right on 4 of 5 tries", shown)
        runs = self.work / "runs"
        self.assertIn(f"R exec -- EVAL diagnose --set {self.set} --run {runs / f'q-{wf}-2a'} --compare-run "
                      f"{runs / f'q-{wf}-2b'} --compare-run {runs / f'q-{wf}-c1r1c2'} --both-arms --verdicts "
                      f"no_match --only q4", shown)

    def test_kept_edits_stack_and_one_pr_carries_them(self):
        wf = self.open_candidate()
        self.fake.accept_rc = 4
        self.R("decide")
        for _ in range(6):
            self.R("measure", "--rerun")
        self.fake.accept_rc = 0
        self.R("decide")
        st = self.state()
        self.assertEqual((st["baseline_check"], st["base_candidate"]), (2, f"{wf}_c1"))
        self.R("candidate", "--targets", "q2", "--title", "t2")
        cands = {r["candidate_id"]: r for r in self.rows("opt_candidate__")}
        self.assertEqual(cands[f"{wf}_c2"]["base_candidate_id"], f"{wf}_c1")
        self.assertEqual(cands[f"{wf}_c1"]["base_candidate_id"], "")
        # The kept candidate's runs, its reruns on the candidate included, are the new baseline.
        base = {r["run_id"] for r in self.rows("opt_candidate_run__")
                if r["candidate_id"] == f"{wf}_c2" and r["role"] == "baseline"}
        self.assertEqual(base, {f"q-{wf}-2a", f"q-{wf}-2b"} | {f"q-{wf}-c1r1c{i}" for i in (1, 2, 3)})
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("decide")
        last = self.accepts()[-1]
        self.assertEqual(last[last.index("--baseline") + 1], str(self.work / "runs" / f"q-{wf}-2a"))
        self.R("pr", "--url", "https://x/pull/4")
        prs = {r["candidate_id"] for r in self.rows("opt_candidate_event__") if r["event"] == "pr_opened"}
        self.assertEqual(prs, {f"{wf}_c1", f"{wf}_c2"})

    def test_a_doubt_the_repair_agent_clears_counts_the_question_in_targets_and_in_the_keep_rule(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.doubted = {f"q-{wf}-1b": ["q1"]}
        self.R("measure"), self.R("measure"), self.R("check")
        reason = "The judge doubted the window; the rubric, golden and question are right and agree with the data."
        self.assertIn("no doubt to clear", self.refused("repair", "--qid", "q2", "--clear", "--reason", reason))
        self.assertIn("takes no other change", self.refused("repair", "--qid", "q1", "--clear", "--hold",
                                                            "--reason", reason))
        self.R("repair", "--qid", "q1", "--clear", "--reason", reason)
        self.assertIn("q1: the judge's doubt of its golden is cleared (1 base run(s) copied as -cl1)", self.err)
        meta = json.loads((self.work / "runs" / f"q-{wf}-1b-cl1" / "run.json").read_text())
        self.assertEqual((meta["doubtedGoldens"], meta["doubtsCleared"][0]["qid"]), ([], "q1"))
        # R candidate no longer leaves it out, and the keep rule reads the copy.
        self.R("candidate", "--targets", "q1,q2", "--title", "t")
        self.assertNotIn("q1 is left out of the targets", self.err)
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q1", "q2"])
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rules = {"score rises": {"ok": True}}
        self.R("decide")
        self.assertIn(str(self.work / "runs" / f"q-{wf}-1b-cl1"), self.accepts()[-1])

    def test_a_repair_that_runs_during_the_judge_check_is_kept(self):
        # Two processes. Each read the state, worked, and wrote the whole file back: the later one lost the repair.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.doubted = {f"q-{wf}-1a": ["q1"]}
        self.R("measure"), self.R("measure"), self.R("check")
        spent, rows = self.state().get("extra_usd") or 0, len(self.rows("opt_spend__"))
        reason = "The judge doubted the window; the rubric, golden and question are right and agree with the data."

        def judging(words, env_file, capture=False):
            if words[:2] != ["SCRIPT", "check_judge.py"]:
                return self.fake(words, env_file, capture)
            pid = os.fork()
            if pid == 0:
                rc = 1
                try:
                    rc = self.R("repair", "--qid", "q1", "--clear", "--reason", reason)[0]
                finally:
                    os._exit(rc)
            self.assertEqual(os.waitpid(pid, 0)[1], 0)
            pathlib.Path(words[words.index("--out") + 1]).write_text(json.dumps(
                {"costUsd": 0.6, "judgeModel": "sonnet", "repeat": 2, "sampled": 4, "sure": 4, "sureChanged": 0,
                 "changed": 0, "unstable": 0}))
            return 0, ""
        record.call = judging
        self.assertEqual(self.R("judge-check", "--run", f"q-{wf}-1b")[0], 0, self.err)
        st = self.state()
        self.assertEqual(st.get("rejudged"), {f"q-{wf}-1a": f"q-{wf}-1a-cl1"})
        self.assertAlmostEqual(st["extra_usd"], spent + 0.6)
        self.assertEqual(len(self.rows("opt_spend__")), rows + 1)

    def test_a_question_doubted_in_the_baseline_is_no_target(self):
        class Every(dict):
            def get(self, k, d=None):
                return ["q1"]
        self.fake.doubted = Every()
        self.baseline()
        # Left out of the targets with a warning, by default.
        self.assertEqual(self.R("candidate", "--targets", "q1,q2", "--title", "t")[0], 0)
        self.assertIn("q1 is left out of the targets", self.err)
        self.assertIn("holds it for repair", self.err)
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q2"])
        self.R("reject", "--reason", "other")
        self.assertIn("every target was left out", self.refused("candidate", "--targets", "q1", "--title", "t"))
        # Kept as a target only with a reason, which is stored.
        self.assertIn("--why", self.refused("candidate", "--targets", "q1", "--title", "t", "--target-ok", "q1"))
        why = "The judge's doubt is the rubric's wording; the edit fixes the answer either way."
        self.assertEqual(self.R("candidate", "--targets", "q1", "--title", "t", "--target-ok", "q1",
                                "--why", why)[0], 0)
        self.assertEqual(self.state()["candidates"]["2"]["targets"], ["q1"])
        row = next(r for r in self.rows("opt_candidate__") if r["n"] == "2")
        self.assertEqual((row["gates"], row["why"]), ("doubted_target", why))

    def test_a_kept_edits_target_is_aimed_at_again_only_while_it_is_still_wrong(self):
        self.fake.default = {**{q: "match" for q in QIDS}, "q1": "no_match", "q2": "no_match"}
        self.baseline()
        self.R("candidate", "--targets", "q1,q2", "--title", "t")
        self.fake.default = {**{q: "match" for q in QIDS}, "q2": "no_match"}   # the edit fixes q1, not q2
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        wf = self.state()["workflow"]
        # q2 is still wrong: it may be aimed at again, with no reason.
        self.assertEqual(self.R("candidate", "--targets", "q1,q2", "--title", "t2")[0], 0, self.err)
        self.assertEqual(self.state()["candidates"]["2"]["targets"], ["q2"])
        # q1 is now right on every try of the base: left out, unless a reason keeps it.
        self.assertIn(f"q1 is left out of the targets: {wf}_c1 aimed at it and was kept, and the base now gets it "
                      "right on every try", self.err)
        self.R("reject", "--reason", "other")
        self.assertIn("every target was left out", self.refused("candidate", "--targets", "q1", "--title", "t3"))
        why = "q1 passes, but its answer reads the wrong field by luck; this edit names the right one."
        self.assertEqual(self.R("candidate", "--targets", "q1", "--title", "t3", "--target-ok", "q1",
                                "--why", why)[0], 0, self.err)
        row = next(r for r in self.rows("opt_candidate__") if r["n"] == "3")
        self.assertEqual((row["gates"], row["why"]), ("right_target", why))

    def test_r_end_says_what_the_run_ended_with_and_what_comes_next(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("reject", "--reason", "other")
        self.R("end")
        self.assertIn("# improve-quality ended done (no transcript to audit, so nobody checked the held-out "
                      f"goldens). Where the model stands, check 1 (2 tries): 10 of 10 right on every try (10 steady right). "
                      f"Candidates: dropped 1 ({wf}_c1: a describe edit). Next: R push", self.err)
        # No history package holds this set's rows, so the command names the package to build into.
        self.assertIn("R publish-recording --package <an editable copy of the history package>", self.err)

    def test_targets_are_dev_questions(self):
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "split": "holdout" if q == "q9" else "dev"}) + "\n" for q in QIDS))
        self.baseline()
        self.assertIn("dev questions", self.refused("candidate", "--targets", "q1,q9", "--title", "t"))

    def test_a_sliced_check_is_decided_once_its_slices_cover_the_set(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        for s in ("half-a", "half-b", "half-a", "half-b"):
            self.R("measure", "--slice", s)
        self.R("check")
        self.R("candidate", "--targets", "q1", "--title", "t")
        for s in ("half-a", "half-b", "half-a", "half-b"):
            self.R("measure", "--slice", s)
        self.R("check")
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        last = self.accepts()[-1]
        self.assertEqual(len([w for w in last if w == "--baseline"]), 4)
        self.assertIn(str(self.work / "runs" / f"q-{wf}-2b-half-b"), last)

    def test_resume_keeps_the_reruns(self):
        wf = self.open_candidate()
        self.fake.accept_rc = 4
        self.R("decide")
        for _ in range(4):
            self.R("measure", "--rerun")
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        c = self.state()["candidates"]["1"]
        self.assertEqual(c["rounds"], 1)
        self.assertEqual(sorted(c["reruns"]["candidate"]), [f"q-{wf}-c1r1c{i}" for i in (1, 2, 3)])
        self.assertEqual(c["reruns"]["baseline"], [f"q-{wf}-c1r1b1"])


class SelectionBase(Base):
    """A set of 40 questions and a baseline check of every one of them."""

    S = [f"s{i:02d}" for i in range(40)]  # 24 dev, 8 holdout, 8 test
    MISS = {"s00": "no_match", "s01": "no_match", "s02": "no_match"}

    def setUp(self):
        super().setUp()
        split = lambda i: "dev" if i < 24 else "holdout" if i < 32 else "test"  # noqa: E731
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": split(i), "golden": golden})
                                                      + "\n" for i, q in enumerate(self.S)))
        self.fake.qids = self.S
        self.fake.default = {q: "match" for q in self.S}

    def baseline_of_every_question(self, task="improve-quality"):
        """The baseline check: s00-s02 fail both runs, holdout s24 fails run b."""
        self.R("begin", "--task", task, "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, **self.MISS}
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, **self.MISS, "s24": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        return wf

    def expected_focus(self, wf, targets=("s00", "s01", "s02")):
        holdout = [f"s{i}" for i in range(25, 32)]  # s24 passed only one run
        dev = sorted((f"s{i:02d}" for i in range(3, 24)),  # every dev question that passed both runs
                     key=lambda q: hashlib.sha256(f"{wf}|{q}".encode()).hexdigest())[:len(holdout)]
        return sorted({*targets, *holdout, *dev})

    def runs(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]

    @staticmethod
    def only(call):
        return call[call.index("--only") + 1].split(",") if "--only" in call else None

    def kept_on_focus(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus"), self.R("measure"), self.R("check")
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        return wf

    def measurement(self, run_id):
        return next(r for r in self.rows("opt_measurement__") if r["run_id"] == run_id)



def search_response(ids: list[str], args: dict) -> dict:
    """A fake get_context answer returning `ids` (kind:source:name), each matched by the target that names it,
    else by the first target."""
    if not args.get("search_targets"):  # a listing: every field, matched by no target
        return {"retrieval": "lexical", "sources": [{"source_info": {"resource_id": {"source": "s"}},
                                                     "entities": [{"entity_id": e} for e in ids]}]}
    texts = [t["search_text"] for t in args["search_targets"]]
    sources = [{"source_info": {"resource_id": {"source": "s"}}, "entities": [
        {"entity_id": e, "matched_targets": [{"search_text": next((t for t in texts if e.rsplit(":", 1)[1] in t),
                                                                   texts[0])}]}
        for e in ids]}] if ids else []
    return {"retrieval": "lexical", "sources": sources}


def sha_of(set_dir, qid: str) -> str:
    """The golden a routes line written now says it was checked against."""
    return golden_routes.golden_sha(set_dir, golden_routes.cases_by_qid(set_dir).get(qid) or {})


def write_routes(set_dir, needs: dict, models: list) -> None:
    """A routes.jsonl (golden_routes.py) with one route per question, on each model version named."""
    lines = [{"qid": q, "model": m, "goldenSha": sha_of(set_dir, q), "state": "reproduces", "missing": [],
              "routes": [{"query": "run: x", "reading": 0, "source": n[0].split(":")[1], "view": "", "joins": [],
                          "fields": [x.split(":")[2] for x in n], "needs": n, "state": "reproduces", "note": ""}]}
             for m in models for q, n in needs.items()]
    (set_dir / "routes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))


def ledger_sealed() -> str:
    """The sealed folder's name, from its one home (ledger.SEALED)."""
    import ledger
    return ledger.SEALED


def _no_golden_agent(*args, **kwargs):
    raise AssertionError("a test started the golden agent: replace golden_routes.SPAWN with a fake")


# R measure has the golden agent write routes again after an edit that changed the model's fields
# (record.routes_on_edit). No test may start a real one.
golden_routes.SPAWN = _no_golden_agent


class RoutesThatRestOnTheJudges(unittest.TestCase):
    """R show lists the routes taken from a right answer whose value no script could find: scripts flag,
    they do not refuse, and a person can look. A held-out question is counted, never named."""

    def test_r_show_lists_them_and_names_no_held_out_question(self):
        route = lambda src, **kw: {"source": src, "fields": ["n"], "state": "runs", "origin": "answer", **kw}  # noqa: E731
        items = [{"qid": "q0", "routes": [route("s"), route("t", attested_by="judges", **{"from": "q-1a"})]},
                 {"qid": "q1", "routes": [route("s", attested_by="judges")]},
                 {"qid": "q2", "routes": [route("s", state="reproduces")]}]
        store = argparse.Namespace(routes=lambda rid: argparse.Namespace(items=items))
        (line,) = record.attested_route_lines(store, "rt-1", held={"q1"})
        self.assertEqual(line, "2 route(s) taken from a right answer, value not checked by a script (the judges called "
                               "the answer right, and no script could find the golden's value in its query's rows, so "
                               "a person may want to look): q0 (t: n; from q-1a); and 1 held-out question(s)")
        self.assertNotIn("q1", line)
        self.assertEqual(record.attested_route_lines(store, "", set()), [])
        none = argparse.Namespace(routes=lambda rid: argparse.Namespace(items=items[2:]))
        self.assertEqual(record.attested_route_lines(none, "rt-1", set()), [])


class SearchFirstTest(Base):
    """The search check first (R measure --search): the base's searches
    come from its check's runs; an edit dropped by search gets no answer run;
    one kept waits, and the answer check of the kept edits runs once search
    improved by the bar. The run goes in three phases: search edits, one
    answer check of the ones kept, then the edits that need an answer run."""
    TOTAL, REGION, CITY = "measure:s:total", "dimension:s:region", "dimension:s:city"
    MISSING = ("q0", "q1", "q2")  # need the region: the base's search does not return it
    MISSING_CITY = ("q3",)  # needs the city: no model the fake serves returns it

    def setUp(self):
        super().setUp()
        from boxes import pin
        import run_baseline
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps({
            "qid": q, "split": "dev", "golden": golden,
            "expectedEntities": {"required": [self.REGION if q in self.MISSING else self.CITY
                                              if q in self.MISSING_CITY else self.TOTAL]}}) + "\n"
            for q in QIDS))
        # Golden's routes for each model version the fake serves: one route each, reading the field it needs.
        write_routes(self.set, {q: [self.REGION if q in self.MISSING else self.CITY if q in self.MISSING_CITY
                                    else self.TOTAL] for q in QIDS},
                     ["c0ffee", "hash-bad", "hash-good", "hash-best"])
        self.served = "base"
        self.sent = []
        self.saved = [(record, "served_guards", record.served_guards), (record, "wait_for_index", record.wait_for_index),
                      (pin, "server_of", pin.server_of), (pin, "subject", pin.subject), (pin, "fields", pin.fields),
                      (run_baseline, "mcp_call", run_baseline.mcp_call)]
        record.served_guards = lambda a, st, role: None
        record.wait_for_index = lambda a, st: None
        pin.server_of = lambda d: argparse.Namespace(mcp_url="http://m/mcp", publisher="http://p", environment="e",
                                                     package=TARGET, model_path="", model_repo=None)
        pin.subject = lambda server: __import__("boxes.values", fromlist=["x"]).Subject(
            content_hash="c0ffee" if self.served == "base" else f"hash-{self.served}", environment="e",
            package=TARGET, model_path="",
            mcp_url="http://m/mcp", publisher="http://p", search_mode="lexical", gate="")
        pin.fields = lambda server: (None, None)

        # The answerer asked for the region where it was needed, and the base's search does not return it:
        # a finding search can test (not returned).
        self.fake.searches = lambda q: [{"target_type": "measure", "search_text": f"total {q}"}] + (
            [{"target_type": "dimension", "search_text": f"region {q}"}] if q in self.MISSING else
            [{"target_type": "dimension", "search_text": f"city {q}"}] if q in self.MISSING_CITY else [])

        def mcp_call(url, tool, args, timeout=None, headers=None):
            self.sent.append(args)
            return search_response({"base": [self.TOTAL], "bad": [], "good": [self.TOTAL, self.REGION],
                                    "best": [self.TOTAL, self.REGION, self.CITY]}[self.served], args)
        run_baseline.mcp_call = mcp_call

    def tearDown(self):
        for mod, name, fn in self.saved:
            setattr(mod, name, fn)
        super().tearDown()

    def answer_runs(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]

    # ---- paid run 9, item 7: `box.py diagnose`, which R show prints as the way to read a search check's
    # evidence, listed held-out questions with the searches their answerers sent and what came back.

    SEALED = ("q0", "q3")   # q0 needs the region and q3 the city: search misses both

    def sealed_run(self):
        """A run on a set whose q0 and q3 are held out, through every command the workflow has the conductor
        run up to the search phase. Returns {command: everything it printed}."""
        import box
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {**c, "split": "holdout" if c["qid"] in self.SEALED else "dev", "patterns": ["by-region"]}) + "\n"
            for c in cases))
        self.fake.answers = {}
        said = {}

        def run(name, *argv):
            rc, out = self.R(*argv)
            said[name] = out + self.err
        run("R begin", "begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        # A held-out question that fails on every try, and one that flips.
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q3": "no_match"}
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q3": "no_match", "q0": "no_match"}
        run("R measure a", "measure"), run("R measure b", "measure"), run("R check", "check")
        self.judged()
        run("R show after the check", "show")
        run("R measure --search", "measure", "--search")
        run("R show in the search phase", "show")
        run("R show --json", "show", "--json")
        sc = self.state()["search"]["base"]
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            box.main(["diagnose", "--record", str(self.out), "--scorecard", sc])
        said["box.py diagnose"] = out.getvalue()
        run("R candidate", "candidate", "--targets", "q1", "--title", "t")
        run("R show with a candidate", "show")
        run("R reject", "reject", "--reason", "other")
        run("R end", "end")
        return said

    def test_a_search_check_that_writes_a_held_out_question_s_routes_shows_none_of_them_to_git(self):
        """The paid proof run: `R measure --search` on a candidate writes the routes of every question for the
        edit's model version, the held-out ones into the sealed folder's routes file, which is tracked in the
        model's repository. A plain `git diff` there then printed those lines to the conductor: the fields
        and the query of a held-out question's route. The set now tells git not to print the sealed
        folder's text (a `-diff` attribute), so no command that prints a change prints it."""
        import subprocess
        git = lambda *argv: subprocess.run(["git", "-C", str(self.tmp), "-c", "user.name=t", "-c", "user.email=t@t",  # noqa: E731
                                            *argv], capture_output=True, text=True)
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {**c, "split": "holdout" if c["qid"] in self.SEALED else "dev"}) + "\n" for c in cases))
        self.assertEqual(git("init", "-q").returncode, 0)
        self.baseline()
        self.judged()
        self.R("measure", "--search")
        # The held-out questions' routes on the base model are in the sealed file already, and committed.
        by = golden_routes.cases_by_qid(self.set)
        for q in self.SEALED:
            golden_routes.write_line(self.set, by[q], {"qid": q, "model": "c0ffee", "goldenSha": sha_of(self.set, q), "routes": [],
                                                       "state": "reproduces", "missing": []})
        git("add", "set"), git("commit", "-qm", "the set, sealed")
        self.R("candidate", "--targets", "q1,q2", "--title", "find the region")
        self.served = "good"
        SECRET = "held_out_only_field"
        sealed_routes = golden_routes.routes_path(self.set, {"qid": "q0", "split": "holdout"})

        def rerun(set_dir, server, aims=None, changed_by="loop", from_model=None):
            # What golden_routes.rerun does to the files: each question's route carried to the edit's model
            # version, by the script's own writer. A held-out question's line goes to the sealed file.
            by = golden_routes.cases_by_qid(set_dir)
            for q in QIDS:
                golden_routes.write_line(set_dir, by[q], {
                    "qid": q, "model": "hash-good", "goldenSha": sha_of(set_dir, q), "state": "reproduces", "missing": [], "routes": [
                        {"query": f"run: s -> {{ aggregate: {SECRET}_{q} }}", "reading": 0, "source": "s", "view": "",
                         "joins": [], "fields": [f"{SECRET}_{q}"], "needs": [self.TOTAL], "state": "reproduces",
                         "note": ""}]})
            return {"model": "hash-good", "carried": list(QIDS), "settled": [], "ask": [], "actions": {}, "flagged": []}
        with mock.patch.object(golden_routes, "Server", lambda set_dir, publisher=None: object()), \
                mock.patch.object(golden_routes, "rerun", rerun):
            self.R("measure", "--search")
        self.assertEqual(golden_routes.versions(self.set)["hash-good"]["madeBy"], f"{self.state()['workflow']}_c1")
        # The sealed routes file did change in the working tree, and git knows it did.
        rel = sealed_routes.relative_to(self.tmp).as_posix()
        self.assertIn(f" M {rel}", git("status", "--porcelain").stdout)
        self.assertIn(f"{SECRET}_q0", git("diff", "--text").stdout, "the fixture: the file holds the route")
        shown = {"git diff": git("diff").stdout, "git diff HEAD": git("diff", "HEAD").stdout,
                 "git status --porcelain -v -v": git("status", "--porcelain", "-v", "-v").stdout,
                 "git status -v -v": git("status", "-v", "-v").stdout,
                 "git diff --stat -p": git("diff", "--stat", "-p").stdout}
        git("add", "-A", "set")
        shown.update({"git diff --cached": git("diff", "--cached").stdout,
                      "git status -v, staged": git("status", "-v").stdout})
        git("commit", "-qm", "routes, with the edit they were written for")
        shown.update({"git show": git("show").stdout, "git log -p": git("log", "-p", "-2").stdout,
                      "git format-patch": git("format-patch", "-1", "--stdout").stdout})
        for name, text in shown.items():
            for q in self.SEALED:
                self.assertNotIn(f"{SECRET}_{q}", text, f"{name} prints a held-out question's route")
        # The working questions' routes are still shown: the conductor commits and reads those.
        self.assertIn(f"{SECRET}_q1", shown["git diff"])
        self.assertIn(f"Binary files a/{rel} and b/{rel} differ", shown["git diff"])
        # The attribute is the set's own file, so it travels with the set and is in force before it is committed.
        self.assertIn(f"{ledger_sealed()}/** -diff", (self.set / ".gitattributes").read_text())

    def test_the_next_search_step_says_what_was_tried_for_the_same_questions_and_dropped(self):
        # The paid proof run: after a search change was dropped, R show printed the same next line for the same
        # cause and questions, as though nobody had tried it.
        self.baseline()
        self.judged()
        self.R("measure", "--search")
        wf = self.state()["workflow"]
        self.assertNotIn("Already tried", self.R("show")[1])
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "describe the region")
        self.served = "bad"
        self.R("measure", "--search")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        self.served = "base"
        shown = self.R("show")[1]
        self.assertIn(f"Already tried for it and dropped at the search check: {wf}_c1 (a describe edit). Its notes "
                      f"say what it changed: try another way, or end the search phase with --why when none is left",
                      shown)
        rep = json.loads(self.R("show", "--json")[1])
        self.assertIn("Already tried", rep["phase"]["next"])

    def test_a_void_run_in_the_search_phase_offers_no_candidate(self):
        # Paid run 9, item 2: after the refusal R show still printed "next: go on: try candidate 1 of up to 10".
        self.baseline()
        self.judged()
        self.R("measure", "--search")
        self.assertIn("next: go on: try candidate 1", self.R("show")[1])
        st = self.state()
        st["void"] = {"reason": "golden_read", "found": "a Bash call of the conductor named the sealed folder"}
        (self.out / "state.json").write_text(json.dumps(st))
        out = self.R("show")[1]
        self.assertNotIn("try candidate", out)
        self.assertNotIn("waiting for:", out)
        self.assertEqual(out.splitlines()[-1][:5], "VOID:")

    def test_no_command_the_conductor_runs_prints_a_sealed_question_s_searches_or_answer(self):
        said = self.sealed_run()
        for name, text in said.items():
            for q in self.SEALED:
                # What its answerer searched for, in the fixture's words, and what it answered.
                for secret in (f"total {q}", f"region {q}", f"city {q}", f"It is 7 for {q}"):
                    self.assertNotIn(secret, text, f"{name} prints a sealed question's {secret!r}")
        # The working questions' searches are still there to describe a field with.
        self.assertIn("region q1", said["box.py diagnose"])
        self.assertEqual(len(said), 13)   # every command above was read

    def test_the_evidence_command_r_show_prints_names_no_sealed_question(self):
        said = self.sealed_run()
        shown = said["box.py diagnose"]
        self.assertIn("q1 (never returned: no call returned it)", shown)
        for q in self.SEALED:
            self.assertNotIn(q, no_temp_names(shown))
        # Each finding says how many held-out questions it also covers, and no more.
        self.assertIn("and 1 held-out question(s), not shown", shown)
        # R show names the command, and counts the held-out questions on a finding.
        self.assertIn("box.py diagnose --record", said["R show in the search phase"])
        self.assertIn("and 1 held out", said["R show in the search phase"])

    def test_r_check_counts_the_sealed_questions_that_failed_and_shows_no_pattern(self):
        said = self.sealed_run()
        self.assertRegex(said["R check"], r"# \d+ held out failed: counted, never named or diagnosed\.")
        self.assertNotIn("their patterns", said["R check"])

    def test_r_measure_says_what_search_returned_as_the_record_reads_it(self):
        """Paid run 7, item 10: the run printed one search share and the app another, with no word on why. R
        measure now prints the record's, which R show and the app use, and says what the run's own counts."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        # One sentence, in questions (the fake run recorded no response, so none of its ten could be judged).
        self.assertIn(f"# search, as the record reads q-{wf}-1a: The first search put everything a right answer "
                      f"reads on one source for 0 of 0 questions (0 on the first source returned). 0 more needed "
                      f"a second search, 0 a listing, 0 never got it. 0 questions have no field to search for. 10 "
                      f"could not be judged. Searches were ranked by: not recorded. R show and the history app say "
                      f"this sentence; the run's own \"search\" line above counts the needs the set's cases carry, "
                      f"in things, so the two differ.", self.err)
        self.assertNotIn("things the answers to", self.err)
        # The first-call count has a line of its own. These answers made no get_context call, which is a miss.
        self.assertIn(f"# q-{wf}-1a: The first get_context call was a search that put everything a right answer reads "
                      f"on one source for 0 of 10 questions (no call, or a listing made first, is a miss); 0 unknown, 0 not counted",
                      self.err)
        # Paid run 7, bug 3: the Routes value an answer run's Scorecard names is in the record, so the answer
        # page finds the question's route. It was built from the set's files and never stored.
        (card,) = [r for r in self.rows("opt_scorecard__") if r["instrument"] == "answer"]
        self.assertTrue(card["routes_id"])
        self.assertEqual({r["qid"] for r in self.rows("opt_route__") if r["routes_id"] == card["routes_id"]},
                         set(QIDS))

    def test_r_show_lists_a_stale_route_as_a_finding_against_the_set(self):
        """SC3, paid run 6 item 4: stale means a stored route no longer gives the golden's value or no longer
        runs. The finding is stored by the answer run and R show prints it."""
        lines = [json.loads(x) for x in (self.set / "routes.jsonl").read_text().splitlines()]
        for x in lines:
            if x["qid"] == "q5" and x["model"] == "c0ffee":
                x["routes"][0].update(state="fails", note="'total' is not defined")
                x["state"] = "fails"
        (self.set / "routes.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines))
        self.baseline()
        found = [r for r in self.rows("opt_finding__") if r["code"] == "STALE-ROUTES"]
        self.assertEqual({(r["owner"], r["failure_group"], r["qids"]) for r in found}, {("dataset", "X13", "q5")})
        shown = self.R("show")[1]
        self.assertIn("stale routes, a finding against the set (STALE-ROUTES, X13, owner dataset, finding fd-", shown)
        self.assertIn("q5: route 1 (run: x) no longer runs: it names a field the model no longer has ('total' is "
                      "not defined); fix: have the golden agent write the routes again", shown)
        self.assertEqual(len(json.loads(self.R("show", "--json")[1])["stale_routes"]), 1)
        # Paid run 6, item 3: R show printed only the reading over a question's tries. It now prints each
        # try's outcome, its route check and what search did for it; questions that read alike share a line.
        self.assertIn("each working question on check 1: its reading, then each try (outcome and a wrong "
                      "answer's tag, route check, search). A try's search is how that answerer's own calls got it "
                      "the fields of one way to answer: by the first search, a later search, a listing, or never. "
                      "The search check, further down, reads the same thing from those calls sent again:", shown)
        # Questions that read alike share a line: here the fake run recorded no response, so none was judged.
        self.assertTrue(any("q5" in x and ": steady right. every try (2): right (route " in x
                            for x in shown.splitlines()), shown)
        # A question whose routes all still give their value is never listed, whatever route its answers took.
        self.assertNotIn("q4: route", shown)

    def test_an_edits_routes_are_settled_before_its_answer_run_is_paid_for(self):
        """Rule GO7, paid run 6 item 5: the routes of an edit's model version are run, and written again
        where the edit changed the model's fields, before its answers are paid for and scored."""
        from boxes import pin
        self.baseline()
        self.R("measure", "--search")
        wf = self.state()["workflow"]
        self.R("candidate", "--skip-search", "an answer run tests a definition", "--targets", "q3",
               "--title", "define the city", "--edit-kind", "define", "--attested-by", "the finance handbook, s3",
               "--target-ok", "q3", "--why", "the city is asked for and not defined")
        self.served = "new"  # a model version nobody wrote routes for
        seen = []

        def routes(a, st, store, base, content, publisher, fields, cand):
            seen.append((content, cand["id"], cand["targets"], cand["edit_kind"], len(self.answer_runs())))
            cand["routes_checked"] = {"model": content, "changed": False, "why": "a fake", "fields": ""}
            st.save()
        paid = len(self.answer_runs())
        with mock.patch.object(pin, "served_hash", lambda server: "hash-new"), \
                mock.patch.object(record, "routes_on_edit", routes):
            self.R("measure")
        self.assertEqual(len(self.answer_runs()), paid + 1)
        self.assertEqual(seen[0], ("hash-new", f"{wf}_c1", ["q3"], "define", paid))
        # A version whose routes are settled is asked about once: the second answer run asks nothing.
        write_routes(self.set, {q: [self.TOTAL] for q in QIDS}, ["c0ffee", "hash-new"])
        del seen[:]
        with mock.patch.object(pin, "served_hash", lambda server: "hash-new"), \
                mock.patch.object(record, "routes_on_edit", routes):
            self.R("measure")
        self.assertEqual([x for x in seen if x[4] == paid + 1], [])

    def golden_agent_writes(self, routes: dict, calls: list):
        """Stand-ins for golden_routes on a served edit: `rerun` carries every other question's route and
        asks for the aimed ones, and `rewrite` (the golden agent, never started here) writes `routes`
        (qid -> its needs) for the model version now served. Returns the patches."""
        from boxes import pin
        version = lambda: f"hash-{self.served}"  # noqa: E731

        def line(q, needs):
            return {"qid": q, "model": version(), "goldenSha": sha_of(self.set, q), "state": "reproduces", "missing": [], "routes": [
                {"query": "run: x", "reading": 0, "source": needs[0].split(":")[1], "view": "", "joins": [],
                 "fields": [n.split(":")[2] for n in needs], "needs": needs, "state": "reproduces", "note": ""}]}

        def add(lines):
            with (self.set / "routes.jsonl").open("a") as f:
                f.write("".join(json.dumps(x) + "\n" for x in lines))

        def rerun(set_dir, server, aims=None, changed_by="loop", from_model=None):
            calls.append(("rerun", version(), tuple(aims or ()), tuple(from_model or ())))
            if golden_routes.routes_for(set_dir, version()):
                return {"model": version(), "carried": [], "settled": list(QIDS), "ask": [], "actions": {},
                        "flagged": []}
            carried = [q for q in QIDS if q not in (aims or [])]
            add([line(q, [self.REGION if q in self.MISSING else self.CITY if q in self.MISSING_CITY else self.TOTAL])
                 for q in carried])
            return {"model": version(), "carried": carried, "settled": [], "ask": list(aims or []), "actions": {},
                    "flagged": []}

        def rewrite(set_dir, server, qids, work, by=""):
            calls.append(("rewrite", version(), tuple(qids)))
            add([line(q, routes[q]) for q in qids])
            return {"asked": list(qids), "written": {q: "reproduces" for q in qids}, "not_written": [],
                    "flagged": [], "cost_usd": 0.22, "transcript": "", "error": None}
        return (mock.patch.object(pin, "served_hash", lambda server: version()),
                mock.patch.object(golden_routes, "Server", lambda set_dir, publisher=None: object()),
                mock.patch.object(golden_routes, "rerun", rerun), mock.patch.object(golden_routes, "rewrite", rewrite))

    def test_a_define_edit_is_sent_the_searches_already_sent_before_its_answer_run_is_paid_for(self):
        """Paid run 7, item 1, the one that cost a second paid round. A define edit added a field, the
        golden agent wrote a route that reads it, and no search an answerer had sent returned it. Both
        paid tries failed for that. Now R measure sends those searches to the edit first, before any answer is paid for, and stops
        before paying, naming the field, the question and the searches."""
        import run_baseline
        SEASON = "dimension:s:season"
        self.baseline()
        self.R("measure", "--search")
        wf = self.state()["workflow"]
        # No --skip-search: a define edit is an answer candidate by its kind. Opened while search findings are
        # open, it ends the search phase with a reason, as before.
        self.R("candidate", "--targets", "q3", "--title", "define the season", "--edit-kind", "define",
               "--attested-by", "the finance handbook, s3", "--target-ok", "q3",
               "--why", "the season is asked for and not defined")
        self.assertIn("is an answer candidate by its kind (define)", self.err)
        self.assertIn("the searches answerers already sent return every field of a route written for it (before its "
                      "answer run is paid for)", self.err)
        self.assertEqual(self.phase()["phase"], "answer")
        returns = {"new": [self.TOTAL], "fixed": [self.TOTAL, SEASON]}
        self.sent_new = []

        def mcp_call(url, tool, args, timeout=None, headers=None):
            self.sent_new.append(args)
            return search_response(returns[self.served], args)
        run_baseline.mcp_call = mcp_call
        calls = []
        self.served = "new"
        paid = len(self.answer_runs())
        with contextlib.ExitStack() as stack:
            for h in self.golden_agent_writes({"q3": [self.TOTAL, SEASON]}, calls):
                stack.enter_context(h)
            said = self.refused("measure")
            # It names the question, the field that did not come back, the searches, and what fixes it.
            self.assertIn(f"{wf}_c1, before its answer run: the searches answerers already sent do not return a "
                          f"field the edit's new route needs. q3: dimension:s:season did not come back, and no "
                          f'description that came back names it, for the searches "total q3", "city q3" (2 of the '
                          f"2 stored tries)", said)
            self.assertIn("For a field the edit added: add the words to its #(doc)", said)
            self.assertIn("For a field the model already had:", said)
            self.assertIn("No answer run was started and nothing was paid.", said)
            # A script reads this refusal by its reason code (eval.py optimize undoes the edit for free).
            self.assertTrue(said.endswith("Reason code: search_unreached"), said[-80:])
            self.assertIn('--why "<the reason>"', said)
            # Nothing was paid for, and no half-measured check is left behind.
            self.assertEqual(len(self.answer_runs()), paid)
            st = self.state()
            self.assertFalse(st.get("pending"))
            self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "search_first")
            # The check is a search check like any other: its Measurement and Scorecard are stored under the edit.
            reach = st["candidates"]["1"]["reach"]
            self.assertEqual((reach["ran"], reach["run"], [q["status"] for q in reach["questions"]]),
                             (True, f"s-{wf}-c1", ["never"]))
            stored = [r for r in self.rows("opt_measurement__") if r["run_id"] == f"s-{wf}-c1"]
            self.assertEqual([(r["instrument"], r["candidate_id"]) for r in stored], [("search", f"{wf}_c1")])
            # R show says so on the candidate's line, and what waits is still its check.
            shown = self.R("show")[1]
            self.assertIn("search before its answer run: q3: NOT reached on 2 of 2 stored tries: dimension:s:season "
                          'did not come back, and no description that came back names it, for "total q3", "city q3"',
                          shown)
            # Asked again on the same edit, it stops again and measures nothing twice.
            sent = len(self.sent_new)
            self.refused("measure")
            self.assertEqual(len([c for c in calls if c[0] == "rewrite"]), 1)
            self.assertEqual(len([r for r in self.rows("opt_measurement__") if r["instrument"] == "search"]), 2)
            self.assertEqual(len(self.sent_new), sent)

            # The fix: words in the field's description, so the searches people send return it. Free again.
            self.served = "fixed"
            self.assertEqual(self.R("measure")[0], 0)
            self.assertIn("q3: reached on every stored try (2)", self.err)
            self.assertEqual(len(self.answer_runs()), paid + 1)
            self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "search_first")
            # The change's page names the routes written for it: the candidate's row says for which questions.
            self.assertEqual(self.rows("opt_candidate__")[0]["routes_written"], "q3")
            # Run b of the same check asks nothing again.
            n = len(calls)
            self.assertEqual(self.R("measure")[0], 0)
            self.assertEqual([c for c in calls[n:] if c[0] == "rewrite"], [])
            self.assertIn("the searches answerers already sent return every field of a route written for it (before its "
                          "answer run is paid for): pass", self.err)

    def test_a_field_that_came_back_on_a_copy_that_gives_the_value_is_found_there(self):
        """A copy is just another route. A field that came back only on a published source built on the
        route's source, where the route's query gives the golden's value, is found by the first search, on
        that source, and nothing asks for an edit."""
        import run_baseline
        COPY = "dimension:view:region"
        rows = [json.loads(x) for x in (self.set / "routes.jsonl").read_text().splitlines()]
        for r in rows:
            if r["qid"] in self.MISSING:
                # As Golden keeps it: the route's query, run on `view`, gives the golden's value.
                r["routes"].append({**r["routes"][0], "query": "run: view", "source": "view", "needs": [COPY],
                                    "origin": "copy", "from": "s", "model_path": "report.malloy", "built": "extend"})
        (self.set / "routes.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        answer = run_baseline.mcp_call
        # The base returns the region only as the report source's copy of it.
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: (
            search_response([self.TOTAL, COPY], args) if self.served == "base" else answer(url, tool, args, timeout))
        self.baseline()
        self.R("measure", "--search")
        # Nine of ten by the first search: six on the first source returned, three on the copy, the second.
        self.assertIn("for 9 of 10 questions (6 on the first source returned). 0 more needed a second search, 0 a "
                      "listing, 1 never got it.", self.err)
        (card,) = [r for r in self.rows("opt_scorecard__") if r["instrument"] == "search"]
        self.assertEqual((card["first_search"], card["never"], card["ranked_by"]), ("9", "1", "lexical"))
        tries = [r for r in self.rows("opt_search_try__") if r["scorecard_id"] == card["scorecard_id"]
                 and r["qid"] in self.MISSING]
        self.assertEqual({(r["search_outcome"], r["source"], r["source_rank"]) for r in tries}, {("first_search", "view", "2")})
        self.assertEqual(len(tries), 6)   # three questions, two stored tries each
        # The first-call reading is stored on each try and on the verdict, and the check and R show say its count.
        self.assertEqual({r["first_call_complete"] for r in tries}, {"passed"})
        first = {r["qid"]: r["first_call_complete"] for r in self.rows("opt_verdict__")
                 if r["scorecard_id"] == card["scorecard_id"]}
        self.assertEqual(sorted(first.values()), ["failed"] + ["passed"] * 9)
        for said in (self.err, self.R("show")[1]):
            self.assertIn("try 1: The first get_context call was a search that put everything a right answer reads on "
                          "one source for 9 of 10 questions (no call, or a listing made first, is a miss); 0 unknown, 0 not counted",
                          said)
        found = {r["qid"]: r["found"] for r in self.rows("opt_verdict__") if r["scorecard_id"] == card["scorecard_id"]}
        self.assertEqual([found[q] for q in self.MISSING], ["true"] * 3)
        # The only finding is the city, which no source returned.
        self.assertEqual({(r["cause"], r["need"]) for r in self.rows("opt_finding__") if r["instrument"] == "search"},
                         {("no_trace", self.CITY)})

    def test_r_show_says_a_description_can_move_a_finding_only_when_one_can(self):
        """Paid run 8, items 6 and 7. A column the model reads and does not declare has no #(doc) and cannot
        take one: R show said "a description can move it" and kept naming it as next. A first hit that is
        the field the words name was listed as a finding to fix."""
        from boxes import pin
        import run_baseline
        field = lambda name, kind="dimension", described=False: {  # noqa: E731
            "model_path": "", "source": "s", "name": name, "kind": kind, "described": described, "indexed": False}
        pin.fields = lambda server: ([field("region"), field("city"), field("total", "measure", True),
                                      field("totals_per_city", "measure", True)], None)
        repo = self.tmp / "model"
        repo.mkdir()
        # `city` is declared with no #(doc). `region` is a column of the table: only a comment names it.
        (repo / "m.malloy").write_text("source: s is t extend {\n  // region is the sales region\n"
                                       "  dimension: city is lower(town)\n  measure: total is amount.sum()\n}\n")
        guard = mock.patch.object(record, "model_repo", lambda a: repo)
        guard.start()
        self.addCleanup(guard.stop)
        # q4 needs a measure that came back second to the field its search named word for word.
        PER = "measure:s:totals_per_city"
        rows = [json.loads(x) for x in (self.set / "routes.jsonl").read_text().splitlines()]
        for r in rows:
            if r["qid"] == "q4":
                r["routes"][0].update(needs=[PER], fields=["totals_per_city"])
        (self.set / "routes.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        searches = self.fake.searches
        self.fake.searches = lambda q: [{"target_type": "measure", "search_text": "total"}] if q == "q4" \
            else searches(q)
        answer = run_baseline.mcp_call
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: (
            search_response([self.TOTAL, PER], args) if args["search_targets"][0]["search_text"] == "total"
            else answer(url, tool, args, timeout))
        self.baseline()
        self.R("measure", "--search")
        shown = self.R("show")[1]
        (city,) = [x for x in shown.splitlines() if "no_trace: dimension:s:city" in x]
        (region,) = [x for x in shown.splitlines() if "no_trace: dimension:s:region" in x]
        # q4's measure came back second to the field its search named word for word, on the same source: its
        # first search put everything on one source, so it is found and no finding is raised for it.
        self.assertNotIn(PER, "\n".join(x for x in shown.splitlines() if x.startswith("  fd-")))
        # The declared field takes a description, and is the one named as next.
        self.assertIn("the next to aim an edit at: a description can move it: the model declares it with no "
                      "#(doc) of its own yet", city)
        # The column is named as one, with what would move it, and is not the next.
        self.assertIn("still open, 3 questions left: a description does not move it as the model stands: it is a "
                      "column the model reads and does not declare", region)
        self.assertIn("a dimension declared for it", region)
        self.assertNotIn("the next to aim an edit at", region)
        self.assertNotIn("a description can move it", region)
        # What holds the search phase open is the questions: the four the first search did not find.
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["phase"]["open"], ["q0", "q1", "q2", "q3"])
        # The next step aims at the field a description can move, and names that kind of edit.
        self.assertIn("by cause: no_trace (it was searched for and did not come back; the check holds no trace of "
                      "why), 1 question(s): R candidate --targets q3", rep["phase"]["next"])
        # With only the column left, the next step is a structure edit or the end of the phase, said as such.
        (repo / "m.malloy").write_text("source: s is t extend {\n  measure: total is amount.sum()\n}\n")
        shown = self.R("show")[1]
        self.assertNotIn("the next to aim an edit at", shown)
        self.assertIn("no open finding is moved by describing its field: this one first, by a structure edit, or "
                      "end the search phase with --why", shown)
        self.assertIn("next: a search change for the questions the first search did not find, by cause: no_trace",
                      shown)
        self.assertIn("--edit-kind structure (what moves it: a description does not move it as the model stands",
                      shown)

    def test_a_model_versions_fields_are_read_under_whichever_subject_holds_them(self):
        """An answer run's Subject and the search check's pin of the same model are two Subjects, and the
        fields are stored once. An edit that stood directly on the base read no fields for it, so every
        field of the edit counted as one it added, and the overfit note named eight siblings."""
        from boxes import fixtures, store as box_store
        st = box_store.Store(self.out, TARGET)
        run = dataclasses.replace(fixtures.SUBJECT, mcp_url="http://run/mcp")
        self.assertNotEqual(run.id, fixtures.SUBJECT.id)
        st.write_subject(run), st.write_subject(fixtures.SUBJECT)
        st.write_subject_fields(fixtures.SUBJECT.id, [{"model_path": "m.malloy", "source": "s", "name": "total",
                                                       "kind": "measure", "described": True, "indexed": False}])
        self.assertIsNone(st.subject_fields(run.id))
        self.assertEqual([f["name"] for f in record.version_fields(st, run.id)], ["total"])
        self.assertEqual([f["name"] for f in record.version_fields(st, "sb-unknown", fixtures.SUBJECT.content_hash)],
                         ["total"])
        self.assertIsNone(record.version_fields(st, "sb-unknown"))

    def test_a_refusal_that_cuts_its_list_of_findings_says_so(self):
        """Paid run 8, item 12: "7 search finding(s) search can test are open", then five, with no word
        that two were left out."""
        seven = [f"fd-{i}" for i in range(7)]
        self.assertEqual(record.cut_list(seven), "fd-0, fd-1, fd-2, fd-3, fd-4, and 2 more: R show lists every one")
        self.assertEqual(record.cut_list(seven[:5]), "fd-0, fd-1, fd-2, fd-3, fd-4")
        # The gate that refuses an answer candidate while search findings are open uses it.
        self.baseline()
        self.R("measure", "--search")
        with mock.patch.object(record, "LIST_SHOWN", 1), mock.patch.object(record.cut_list, "__defaults__", (1,)):
            said = self.refused("candidate", "--targets", "q4", "--title", "a guide", "--skip-search",
                                "a guide, which search cannot see")
        self.assertIn("4 question(s) the first search did not find are open (q0 (no_trace), and 3 more: R show lists "
                      "every one)", said)

    def test_every_run_r_starts_is_told_it_is_one_step_of_a_workflow(self):
        """Paid run 8, item 15: each R measure ended with commands the workflow says not to run. A run R
        starts carries --conducted, which leaves them out (run_baseline_test)."""
        self.baseline()
        self.assertTrue(self.answer_runs())
        self.assertTrue(all("--conducted" in c for c in self.answer_runs()))

    def test_the_search_check_sends_each_search_under_the_scope_the_answerer_sent(self):
        """Paid run 8, item 5. The answerers searched the whole package. The search check added the set's
        model file to the scope, where the report sources that extend the fact source do not compete, so it
        read a field as returned that no answerer got back at package scope."""
        from boxes import pin
        served = pin.server_of(self.set)
        pin.server_of = lambda d: argparse.Namespace(**{**vars(served), "model_path": "m.malloy"})
        subject = pin.subject
        pin.subject = lambda server: dataclasses.replace(subject(server), model_path="m.malloy")
        package = [{"environment": "e", "package": TARGET}]
        self.fake.scopes = package
        self.baseline()
        self.R("measure", "--search")
        self.assertEqual({json.dumps(x["scopes"]) for x in self.sent}, {json.dumps(package)})
        # The edit's check sends the same searches under the same scope, and so does each stored try.
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")
        self.served = "good"
        del self.sent[:]
        self.R("measure", "--search")
        self.assertEqual({json.dumps(x["scopes"]) for x in self.sent}, {json.dumps(package)})

    def test_a_run_that_recorded_no_scope_is_sent_under_the_sets(self):
        from boxes import pin
        served = pin.server_of(self.set)
        pin.server_of = lambda d: argparse.Namespace(**{**vars(served), "model_path": "m.malloy"})
        subject = pin.subject
        pin.subject = lambda server: dataclasses.replace(subject(server), model_path="m.malloy")
        self.baseline()
        self.R("measure", "--search")
        self.assertEqual(self.sent[0]["scopes"], [{"environment": "e", "package": TARGET, "model_path": "m.malloy"}])

    def test_a_search_check_says_when_no_model_picked_the_fields(self):
        """The answers of the fake server name no model, as a server with no `retrieval.llm` does. The check
        says so in its sentence and in one plain line, and does not refuse."""
        import run_baseline
        self.baseline()
        self.assertEqual(self.R("measure", "--search")[0], 0)
        self.assertIn("Searches were ranked by: lexical, top hits only (no model picked the fields).", self.err)
        self.assertIn("# get_context is serving each target's top 3 measures and top 5 dimensions: no model picks. "
                      "Set PUBLISHER_RETRIEVAL_LLM_PROVIDER, _MODEL and _API_KEY to turn the picker on.", self.err)
        (card,) = [r for r in self.rows("opt_scorecard__") if r["instrument"] == "search"]
        self.assertEqual(card["picked_by"], "none")
        (m,) = [r for r in self.rows("opt_measurement__") if r["instrument"] == "search"]
        self.assertEqual(m["retrieval_mode"], "lexical")
        # The fake server sends no trace, as an older or a hosted one: said once, and nothing fails.
        self.assertEqual(self.err.count("sent no trace of its ranking"), 1)
        self.assertEqual(self.rows("opt_search_candidate__"), [])

    def test_a_search_check_keeps_the_index_it_ran_on_and_refuses_one_that_is_not_whole(self):
        """Paid run 10: a search check ran against whatever index it met, and nothing stored which. The check
        keeps the build's report as the server gave it, and a partial index decides nothing."""
        from boxes import pin_rules, pin_rules_test
        (self.set / "eval.toml").write_text('[model]\npublisher = "http://box"\nenvironment = "e"\npackage = "%s"\n' % TARGET)
        raw = [pin_rules_test.built()]
        with mock.patch.object(record, "wait_for_index", lambda a, st: True), \
                mock.patch.object(record, "search_mode_guard", lambda a, st: None), \
                mock.patch.object(record, "index_state", lambda base, env, target: raw[0]):
            self.baseline()
            self.assertEqual(self.R("measure", "--search")[0], 0)
            (m,) = [r for r in self.rows("opt_measurement__") if r["instrument"] == "search"]
            kept = json.loads(m["settings_json"])["index"]
            self.assertEqual((kept["report"], kept["line"]), (raw[0], pin_rules.index_line(pin_rules.index_counts(raw[0]))))
            # The next check meets an index most of whose questions are missing: refused, nothing stored.
            self.R("candidate", "--targets", "q0", "--title", "t")
            raw[0] = pin_rules_test.built(questions={"written": 9, "reused": 0, "missing": 59})
            why = self.refused("measure", "--search")
            self.assertIn("search index is not whole: 59 of its 68 fields have no question written", why)
            self.assertEqual(len([r for r in self.rows("opt_measurement__") if r["instrument"] == "search"]), 1)

    def test_a_search_check_with_too_many_calls_the_picking_step_did_not_answer_for_is_refused(self):
        """3 of 20 tries served unpicked: the check is no measurement under its mode. It is refused like a
        check with an errored call: not the loop's base, not compared, and it decides nothing. Measured
        again once the step answers, it replaces it."""
        import run_baseline
        from boxes import pin
        subject = pin.subject
        pin.subject = lambda server: __import__("boxes.values", fromlist=["x"]).Subject(**{
            **__import__("dataclasses").asdict(subject(server)), "search_mode": "lexical+model"})
        off = {"left": 3}

        def mcp_call(url, tool, args, timeout=None, headers=None):
            down = off["left"] > 0
            off["left"] -= 1
            return {**search_response([self.TOTAL], args), "judge_model": "vertex/a-model",
                    **(__import__("boxes.answer_fixtures", fromlist=["x"]).PICK_FAILED if down else {})}
        run_baseline.mcp_call = mcp_call
        self.baseline()
        why = self.refused("measure", "--search")
        self.assertIn("is no measurement under lexical+model: the server's picking step did not answer for 3 of "
                      "its 20 tries (more than 5% and more than 2). It is not compared and decides nothing.", why)
        self.assertIn("R measure --search again", why)
        self.assertNotIn("search", self.state())
        self.assertEqual(self.R("measure", "--search")[0], 0)
        self.assertTrue(self.state()["search"]["base"])
        self.assertNotIn("served unpicked", self.err)

    def test_a_search_check_waits_while_the_server_answers_indexing(self):
        """Live: a check sent right after a reload read every call as an error (0 measured, 88 errors). The
        server answers `retrieval: indexing` until its index is built, on a lexical server too, where the
        index status route already reads ready. So the check waits for a ranked answer before it sends."""
        import run_baseline
        from boxes import measure_search
        self.baseline()
        calls = {"n": 0}

        def indexing_twice(url, tool, args, timeout=None, headers=None):
            calls["n"] += 1
            return {"retrieval": "indexing"} if calls["n"] <= 2 else search_response([self.TOTAL], args)
        run_baseline.mcp_call = indexing_twice
        every, wait = measure_search.READY_EVERY_S, measure_search.READY_WAIT_S
        measure_search.READY_EVERY_S = 0
        try:
            self.assertEqual(self.R("measure", "--search")[0], 0)
            self.assertIn("waiting for retrieval on e/" + TARGET + ": the server answers `indexing`", self.err)
            self.assertIn(f"s-{self.state()['workflow']}-base1: 10 measured, 0 skipped (no search targets), 0 errors",
                          self.err)
        finally:
            measure_search.READY_EVERY_S, measure_search.READY_WAIT_S = every, wait

    def test_a_search_check_with_an_errored_call_is_refused_and_decides_nothing(self):
        import run_baseline
        self.baseline()
        n = {"calls": 0}

        def third_errors(url, tool, args, timeout=None, headers=None):
            n["calls"] += 1
            if n["calls"] == 3:
                raise OSError("connection reset")
            return search_response([self.TOTAL], args)
        run_baseline.mcp_call = third_errors
        why = self.refused("measure", "--search")
        self.assertIn("1 question(s) of s-", why)
        self.assertIn("had a call that errored (the first: OSError: connection reset)", why)
        self.assertIn("They are not judged, and a check with an errored call is not compared and decides nothing", why)
        self.assertIn("R measure --search again: no answer run is paid for it, and it replaces this check", why)
        # Nothing took it as the loop's base, so the next check is the base's again.
        self.assertFalse((self.state().get("search") or {}).get("base"))
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: search_response([self.TOTAL], args)
        self.assertEqual(self.R("measure", "--search")[0], 0)
        self.assertTrue(self.state()["search"]["base"])

    def test_a_server_that_never_ranks_a_search_stops_the_check_with_nothing_measured(self):
        import run_baseline
        from boxes import measure_search
        self.baseline()
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: {"retrieval": "indexing"}
        every, wait = measure_search.READY_EVERY_S, measure_search.READY_WAIT_S
        measure_search.READY_EVERY_S = measure_search.READY_WAIT_S = 0
        try:
            why = self.refused("measure", "--search")
        finally:
            measure_search.READY_EVERY_S, measure_search.READY_WAIT_S = every, wait
        self.assertIn("still answered `indexing` after 0 s", why)
        self.assertIn("No search was sent and nothing is recorded as measured", why)
        self.assertIn("then run the check again", why)
        self.assertEqual([r for r in self.rows("opt_measurement__") if r["instrument"] == "search"], [])

    def test_the_line_that_says_the_search_check_ran_is_printed_after_it_from_its_result(self):
        """Paid run 8, item 4. The line that says a kind's checks ran was printed before the search check,
        from the check before it. A failing probe read "pass" two lines above "NOT reached". The paid run
        after the fix read "NOT passed" above "reached on every stored try", and then paid."""
        import run_baseline
        SEASON = "dimension:s:season"
        CHECK = "the searches answerers already sent return every field of a route written for it (before its " \
                "answer run is paid for)"
        self.baseline()
        self.R("measure", "--search")
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q3", "--title", "define the season", "--edit-kind", "define",
               "--attested-by", "the finance handbook, s3", "--target-ok", "q3",
               "--why", "the season is asked for and not defined")
        returns = {"found": [self.TOTAL, SEASON], "unfindable": [self.TOTAL], "restored": [self.TOTAL, SEASON]}
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: search_response(returns[self.served], args)
        paid = len(self.answer_runs())
        after = lambda text, first, then: self.assertLess(text.index(first), text.index(then))  # noqa: E731
        with contextlib.ExitStack() as stack:
            for h in self.golden_agent_writes({"q3": [self.TOTAL, SEASON]}, []):
                stack.enter_context(h)
            # By hand, on an edit the searches reach: it passes, and the line follows the check.
            self.served = "found"
            self.assertEqual(self.R("measure", "--search")[0], 0)
            self.assertIn(f"{CHECK}: runs next, on the edit as it is served now", self.err)
            self.assertIn(f"{wf}_c1 (define edit), the search check of its kind, just run (s-{wf}-c1): {CHECK}: pass",
                          self.err)
            after(self.err, "q3: reached on every stored try (2)", "the search check of its kind, just run")
            # The first case: a wording the searches do not reach, probed by hand. No line says "pass".
            self.served = "unfindable"
            self.assertEqual(self.R("measure", "--search")[0], 0)
            self.assertNotIn(f"{CHECK}: pass", self.err)
            self.assertIn("q3: NOT reached on 2 of 2 stored tries", self.err)
            self.assertIn(f"the search check of its kind, just run (s-{wf}-c1-2): {CHECK}: NOT passed (q3: "
                          f"dimension:s:season)", self.err)
            after(self.err, "NOT reached on 2 of 2 stored tries", "NOT passed (q3: dimension:s:season)")
            self.assertIn("R measure will stop on it", self.err)
            # The second case: the edit restored, then the paid R measure. No line says "NOT passed", the
            # check that just ran says pass, and the run is paid for.
            self.served = "restored"
            self.assertEqual(self.R("measure")[0], 0)
            self.assertNotIn("NOT passed", self.err)
            self.assertIn(f"{CHECK}: runs next, on the edit as it is served now", self.err)
            self.assertIn(f"the search check of its kind, just run (s-{wf}-c1-3): {CHECK}: pass", self.err)
            after(self.err, "q3: reached on every stored try (2)", "the search check of its kind, just run")
            self.assertEqual(len(self.answer_runs()), paid + 1)
            # Run b reads the same check back, and says which.
            self.assertEqual(self.R("measure")[0], 0)
            self.assertIn(f"the search check of its kind, read on this model version already (s-{wf}-c1-3): "
                          f"{CHECK}: pass", self.err)
            # At decision time the line names the check R measure kept.
            self.R("check")
            self.R("decide")
            self.assertIn(f"at decision time, the checks of its kind:", self.err)
            self.assertIn(f"{CHECK}: pass, as R measure read it (s-{wf}-c1-3)", self.err)

    def test_a_reason_takes_an_edit_past_a_route_search_does_not_reach_and_is_stored(self):
        import run_baseline
        self.baseline()
        self.R("measure", "--search")
        wf = self.state()["workflow"]
        # A flag never skips it: the script reads that a structure edit changes the model's fields.
        self.R("candidate", "--targets", "q3", "--title", "build the season", "--edit-kind", "structure",
               "--skip-search", "its test is the answer", "--target-ok", "q3",
               "--why", "the season is asked for and not built")
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: search_response([self.TOTAL], args)
        self.served = "new"
        paid = len(self.answer_runs())
        with contextlib.ExitStack() as stack:
            for h in self.golden_agent_writes({"q3": ["dimension:s:season"]}, []):
                stack.enter_context(h)
            self.refused("measure")
            self.assertEqual(self.R("measure", "--why", "the package's search guide now names the season")[0], 0)
            self.assertIn("going past a gate (an edit whose new route the searches already sent do not reach)",
                          self.err)
            self.assertEqual(len(self.answer_runs()), paid + 1)
            row = self.rows("opt_candidate__")[0]
            self.assertEqual(row["gates"], "search_first,search_unreached")
            self.assertIn("the package's search guide now names the season", row["why"])
            # Run b does not ask again: the reason holds for the candidate, and the line says the check did not pass.
            self.assertEqual(self.R("measure")[0], 0)
            self.assertIn("It went past this with a reason, which still holds", self.err)
            self.assertIn("NOT passed (q3: dimension:s:season), went past with a reason", self.err)
            self.assertIn("(went past with a reason: the package's search guide now names the season)",
                          self.R("show")[1])

    def test_an_edit_is_held_to_the_fields_it_changed_the_reach_of(self):
        """Paid run 8 with the answerers' own scope: the season field came back, and `total_sales` did not,
        as it had not for the same searches on the base. Every paid try was right, because those answerers
        list the source. A field the model already had, out of reach of the same searches before the edit,
        is said and stops nothing. The field the edit added still stops it."""
        from boxes import pin
        import run_baseline
        SEASON = "dimension:s:season"
        field = lambda name, kind="dimension": {"model_path": "", "source": "s", "name": name, "kind": kind,  # noqa: E731
                                                "described": True, "indexed": False}
        old = [field("total", "measure"), field("region"), field("city")]
        pin.fields = lambda server: (old + ([field("season")] if self.served in ("added", "unfindable") else []), None)
        self.baseline()
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "define the season", "--edit-kind", "define",
               "--attested-by", "the finance handbook, s3", "--target-ok", "q3",
               "--why", "the season is asked for and not defined")
        # The route reads the city, which no search of the base returned for q3, and the new season.
        returns = {"added": [self.TOTAL, SEASON], "unfindable": [self.TOTAL]}
        run_baseline.mcp_call = lambda url, tool, args, timeout=None, headers=None: search_response(returns[self.served], args)
        paid = len(self.answer_runs())
        with contextlib.ExitStack() as stack:
            for h in self.golden_agent_writes({"q3": [self.CITY, SEASON]}, []):
                stack.enter_context(h)
            self.served = "unfindable"
            said = self.refused("measure")
            self.assertIn("q3: dimension:s:season did not come back", said)
            self.assertNotIn("dimension:s:city", said)
            self.assertEqual(len(self.answer_runs()), paid)
            self.served = "added"
            self.assertEqual(self.R("measure")[0], 0)
        self.assertIn("q3: reached on every stored try (2): dimension:s:city did not come back, as it did not for "
                      "these searches before the edit, which the edit is not held to", self.err)
        self.assertIn("just run", self.err)
        self.assertIn("(before its answer run is paid for): pass", self.err)
        self.assertEqual(len(self.answer_runs()), paid + 1)

    def test_a_field_a_returned_description_names_is_within_reach(self):
        """Paid run 7's customer count: no stored search returned delivered_customer_count, the description
        of the measure that did come back named it, and every answerer asked for it and was right. A name
        in a description that came back is a lead, so it does not stop the edit."""
        import run_baseline
        self.baseline()
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "define the season", "--edit-kind", "define",
               "--attested-by", "the finance handbook, s3", "--target-ok", "q3",
               "--why", "the season is asked for and not defined")

        def mcp_call(url, tool, args, timeout=None, headers=None):
            got = search_response([self.TOTAL], args)
            for src in got["sources"]:
                src["source_info"]["doc"] = "For a season, filter on sales_season."
            return got
        run_baseline.mcp_call = mcp_call
        self.served = "new"
        paid = len(self.answer_runs())
        with contextlib.ExitStack() as stack:
            for h in self.golden_agent_writes({"q3": [self.TOTAL, "dimension:s:sales_season"]}, []):
                stack.enter_context(h)
            self.assertEqual(self.R("measure")[0], 0)
        self.assertIn("q3: reached on every stored try (2): dimension:s:sales_season did not come back, and a "
                      "description that came back names it", self.err)
        self.assertEqual(len(self.answer_runs()), paid + 1)
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "search_first")

    def test_an_edit_that_changed_no_field_gets_no_search_check_and_the_script_says_why(self):
        """Paid run 7's c3: guide text only. Skipping is the script's decision, from the edit's kind and the
        model's fields; no flag asks for it. The conductor may still ask for the check, which decides nothing."""
        from boxes import pin
        self.baseline()
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q4", "--title", "a guide", "--skip-search", "a guide, which search cannot "
               "see", "--why", "both findings are one wording the docs already hold")
        self.served = "good"
        calls = []
        with contextlib.ExitStack() as stack:
            for h in self.golden_agent_writes({}, calls):
                stack.enter_context(h)
            # Asked for by hand, on an open answer candidate: each aimed question's status, and no decision.
            sent = len(self.sent)
            self.assertEqual(self.R("measure", "--search")[0], 0)
            self.assertGreater(len(self.sent), sent)
            self.assertIn("q4: reached on every stored try (2) (its routes were not written again)", self.err)
            self.assertIn("the search check decides nothing for an answer candidate", self.err)
            self.assertEqual(self.state()["candidates"]["1"]["last"], "open")
            self.assertIn("search before its answer run, asked for by hand, which stops nothing: q4: reached on "
                          "every stored try (2)", self.R("show")[1])
            self.assertEqual([r for r in self.rows("opt_decision__") if r.get("instrument") == "search"], [])
        self.R("reject", "--reason", "other", "--note", "the test goes on with another edit")
        self.R("candidate", "--targets", "q4", "--title", "a guide, again")
        self.served = "best"
        paid = len(self.answer_runs())
        with contextlib.ExitStack() as stack:
            for h in self.golden_agent_writes({}, calls):
                stack.enter_context(h)
            self.assertEqual(self.R("measure")[0], 0)
        self.assertIn("no search check before", self.err)
        self.assertIn("a describe edit that changed none of the model's fields", self.err)
        self.assertEqual([c for c in calls if c[0] == "rewrite"], [])
        self.assertEqual(len(self.answer_runs()), paid + 1)

    def phase(self):
        return json.loads(self.R("show", "--json")[1])["phase"]

    def test_a_search_change_that_helps_questions_it_did_not_aim_at_is_kept_and_says_so(self):
        # The owner's ruling of 2026-12-15, "if it helps, keep it" (search rule version 4). The edit is aimed
        # at q3, which needs the city. It returns the region and not the city: q0, q1 and q2 get better, q3 does
        # not, and nothing gets worse. Version 3 dropped it. A held-out question that moved is counted in the
        # reason R prints and never named.
        self.baseline()
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "helps others")
        self.served = "good"
        splits = record.case_splits(self.set)
        with mock.patch.object(record, "case_splits", lambda d: {**splits, "q1": "holdout"}):
            self.R("measure", "--search")
        c1 = self.state()["candidates"]["1"]
        self.assertEqual((c1["last"], c1["search"]["result"], c1["selection"]), ("kept", "kept", "search"))
        self.assertIn("search outcome got better on questions it did not aim at: q0, q2 and 1 held out; its aimed "
                      "questions stayed the same; no question's search outcome got worse", self.err)
        self.assertNotIn("q1", self.err.split("got better on questions it did not aim at")[1].split("\n")[0])
        d = [r for r in self.rows("opt_decision__") if r["result"] == "kept"]
        self.assertEqual([(r["rule"], r["rule_version"], r["reason"]) for r in d], [("search_check_keep", "4", "search_rule_held")])

    def test_the_run_pins_the_search_mode_when_it_begins_and_refuses_an_answer_run_in_another(self):
        # The owner's case: a run began on a server whose model picks, and the server was started again
        # without the model's settings. An answer run on it would be paid for and then refused at Compare.
        # R refuses it first, with the fix, and starts nothing.
        with mock.patch.object(record, "live_search_mode", lambda a: "semantic+model"):
            self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = self.state()
        self.assertEqual(st["pinned_search_mode"], "semantic+model")
        self.assertIn("search mode pinned: semantic+model (ranked by embeddings, fields picked by the server's model)", self.err)
        self.assertEqual([r["search_mode"] for r in self.rows("opt_workflow__") if r["workflow_run_id"] == st["workflow"]][-1],
                         "semantic+model")
        paid = len(self.answer_runs())
        with mock.patch.object(record, "wait_for_index", lambda a, st: True), \
             mock.patch.object(record, "live_search_mode", lambda a: "semantic"):
            msg = self.refused("measure")
        self.assertIn("the model server now searches as semantic (ranked by embeddings, top hits only), and this run "
                      "pinned semantic+model (ranked by embeddings, fields picked by the server's model) when it began",
                      msg)
        self.assertIn("nothing was started and nothing was paid for", msg)
        self.assertIn("start the model server as the run began", msg)
        self.assertEqual(len(self.answer_runs()), paid)
        # In the run's mode it goes on. A server whose mode cannot be read is not refused: the run's own gate reads it.
        with mock.patch.object(record, "wait_for_index", lambda a, st: True), \
             mock.patch.object(record, "live_search_mode", lambda a: "semantic+model"):
            self.R("measure")
        self.assertEqual(len(self.answer_runs()), paid + 1)

    def test_a_run_whose_server_did_not_answer_at_begin_pins_the_mode_at_its_first_measurement(self):
        with mock.patch.object(record, "live_search_mode", lambda a: None):
            self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIsNone(self.state().get("pinned_search_mode"))
        with mock.patch.object(record, "wait_for_index", lambda a, st: True), \
             mock.patch.object(record, "live_search_mode", lambda a: "lexical"):
            self.R("measure")
        st = self.state()
        self.assertEqual(st["pinned_search_mode"], "lexical")
        self.assertEqual([r["search_mode"] for r in self.rows("opt_workflow__") if r["workflow_run_id"] == st["workflow"]][-1], "lexical")
        # A resume reads the pin back from the record.
        self.R("begin", "--resume", st["workflow"], "--rows", str(self.out), "--target", TARGET)
        self.assertEqual(self.state()["pinned_search_mode"], "lexical")

    def test_a_server_that_changed_search_mode_mid_run_is_refused_before_anything_is_sent(self):
        # The base's search check pinned a server with no model picking. The server was started again with
        # the model's settings, so it picks now. The two checks would not be compared (Compare refuses two
        # search modes), and with a model each call is paid for: R refuses first, and sends nothing.
        from boxes import pin
        self.baseline()
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")
        self.served = "good"
        sent = len(self.sent)
        plain = pin.subject
        with mock.patch.object(pin, "subject", lambda server: dataclasses.replace(plain(server), search_mode="lexical+model")):
            msg = self.refused("measure", "--search")
        self.assertIn("the model server now searches as lexical+model (ranked by keywords, fields picked by the "
                      "server's model), and this run's base search check was pinned as lexical (ranked by keywords, "
                      "top hits only)", msg)
        self.assertIn("start the model server as the run began", msg)
        self.assertEqual(len(self.sent), sent)
        self.assertEqual(self.state()["candidates"]["1"].get("search"), None)
        # Served as the run began, the same check goes through.
        self.R("measure", "--search")
        self.assertEqual(self.state()["candidates"]["1"]["search"]["result"], "kept")

    def test_search_first_drops_for_free_keeps_tries_again_and_asks_for_the_answer_check(self):
        self.baseline()
        wf = self.state()["workflow"]
        # The base's search check is of the model its check measured.
        self.served = "bad"
        self.assertIn("the base check's run", self.refused("measure", "--search"))
        self.served = "base"
        self.R("measure", "--search")
        self.assertIn("10 question(s) from what the answerer sent", self.err)
        self.assertIn("for 6 of 10 questions (6 on the first source returned). 0 more needed a second search, 0 a "
                      "listing, 4 never got it.", self.err)
        sr = self.state()["search"]
        self.assertEqual(set(sr["from"].values()), {"run"})
        self.assertEqual(self.sent[0]["search_targets"], [{"target_type": "measure", "search_text": "total q0"},
                                                          {"target_type": "dimension", "search_text": "region q0"}])
        # The answerer asked for the region and the city, and search did not return them: two findings search can test.
        self.assertEqual({(r["cause"], r["owner"]) for r in self.rows("opt_finding__")}, {("no_trace", "model")})
        self.assertIn("phase: search. Next: a search change for the questions the first search did not find, by "
                      "cause: no_trace", self.err)
        # What the check cost is said with it, and again in R show (below): no answer run, and the model calls
        # the answers reported (this fake server reports none).
        self.assertIn("what it cost: no answer run was paid for this check; its answers did not say how many model "
                      "calls the server made", self.err)
        # The command is whole: the targets are the questions that share the cause and its kind of edit.
        self.assertIn('R candidate --targets q0,q1,q2,q3 --title "<what the edit does>" --edit-kind describe|index',
                      self.err)
        self.assertIn("the base's search check is measured", self.refused("measure", "--search"))
        self.assertIn("  what it cost: no answer run was paid for this check", self.R("show")[1])

        # An edit that loses what search found: dropped with no answer run, no answer run. The search phase needs
        # only the search check's findings, so no paid diagnose is asked for first.
        self.R("candidate", "--targets", "q3", "--title", "bad")
        self.assertNotIn("was not diagnosed", self.err)
        self.served = "bad"
        self.assertIn("has had no search check", self.refused("measure"))
        paid = len(self.answer_runs())
        self.R("measure", "--search")
        c1 = self.state()["candidates"]["1"]
        self.assertEqual((c1["last"], c1["search"]["result"]), ("dropped", "dropped"))
        self.assertIn("No answer run was started for it", self.err)
        self.assertEqual(len(self.answer_runs()), paid)
        self.assertEqual(self.phase()["phase"], "search")

        # An edit that finds the region: kept at search, and the gain reaches the bar.
        self.served = "base"
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")
        self.served = "good"
        stored = []
        with mock.patch.object(record, "record_change", lambda a, st, c: stored.append(c["id"])):
            self.R("measure", "--search")
        st = self.state()
        self.assertEqual((st["candidates"]["2"]["last"], st["candidates"]["2"]["selection"]), ("kept", "search"))
        # Its change is stored when search keeps it, as an answer-phase edit's is when R decide decides it.
        self.assertEqual(stored, [f"{wf}_c2"])
        self.assertIn("found by the first search on every try: 6 of 10 working items that have a route (60.0%) "
                      "before, 9 of 10", self.err)
        self.assertIn("gain reached", self.err)
        # The decision's words and the statuses printed after them agree (paid run 6, item 6): a question
        # gained is one search did not find before and finds now.
        self.assertIn(f"{wf}_c2: kept at the search check (gained 3 (q0, q1, q2), lost 0)", self.err)
        # The line says what gained and lost count.
        self.assertIn("Gained and lost count a question whose search outcome got better or worse. From best to worst: "
                      "the first search, a later search, a listing, never.", self.err)
        self.assertIn("gained 3 (q0, q1, q2), lost 0\n", self.err.split("working items that have a route")[1])
        # Every decision ends with a reason, a kept search edit too.
        kept = [r for r in self.rows("opt_decision__") if r["result"] == "kept"]
        self.assertEqual([(r["rule"], r["reason"]) for r in kept], [("search_check_keep", "search_rule_held")])
        self.assertEqual([r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "kept"],
                         ["search_rule_held"])
        # The bar does not end the search phase: q3 is still not found, and open, as c1, aimed at it, was dropped.
        self.assertIn("phase: search. Next: a search change for the questions the first search did not find, by "
                      "cause: no_trace", self.err)
        self.assertEqual(self.phase()["phase"], "search")
        # The evidence's command is whole: the record is R's out folder, and it runs.
        shown = self.R("show")[1]
        # Paid run 6, items 3 and 18: each working question's search status, and which findings are still
        # open and which is next, not only the first.
        sc = self.state()["candidates"]["2"]["search"]["scorecard"]
        self.assertIn(f"search on {sc}, each stored try's calls sent again as they were:", shown)
        self.assertIn("for 9 of 10 questions (9 on the first source returned). 0 more needed a second search, 0 a "
                      "listing, 1 never got it.", shown)
        self.assertIn('  q3 (every try): no call returned dimension:s:city on s; the search "measure: total q3; '
                      'dimension: city q3" over the package returned measure:s:total', shown)
        # A finding the latest search check still raises is open. c2 made the first search return the region:
        # that finding is closed, and listed with the edit that closed it.
        self.assertIn("(1, 1 still open; ", shown)
        self.assertNotIn("not open: an edit kept at search aimed at it", shown)
        self.assertIn(f"closed by {wf}_c2, kept at search: no_trace: dimension:s:region: q0, q1, q2: the "
                      f"search check with that edit raises it for no question", shown)
        # The next to aim at is one a description can move, a field not returned before one ranked low.
        self.assertIn("q3; still open, 1 question left; the next to aim an edit at: the words people search with in the "
                      "field's #(doc)", shown)
        cmd = re.search(r"(python3 \S+box\.py diagnose --record \S+ --scorecard \S+) prints the evidence", shown)
        self.assertTrue(cmd, shown)
        self.assertIn(f"--record {self.out} ", cmd[1])
        ran = subprocess.run(shlex.split(cmd[1]), capture_output=True, text=True)
        self.assertEqual(ran.returncode, 0, ran.stderr)
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertIn("a search change for the questions the first search did not find, by cause: no_trace", waits[0])
        # Every question was right on every try of the base check, so ending the phase early offers the answer
        # check of the kept edits alone, as the command that works: R measure asks for a reason.
        self.assertEqual(f'or, to end the search phase now, no question is left to fix: the answer check of the '
                         f'edits kept at search alone ({wf}_c2): R measure --why "<why the search phase ends with '
                         f'questions the first search did not find>", R measure, R check, R decide', waits[1])
        # Nor does an edit search cannot test go first, unless the conductor says why.
        said = self.refused("candidate", "--targets", "q3", "--title", "x", "--skip-search", "built wrong")
        self.assertIn("the search phase is open, and this candidate ends it. 1 question(s) the first search did not "
                      "find are open (q3 (no_trace))", said)
        self.assertIn('--why "<the reason>"', said)
        # A second wording aimed at the city's finding: no --why, and kept for free.
        self.served = "good"
        self.R("candidate", "--targets", "q3", "--title", "city, again")
        self.assertEqual(self.rows("opt_candidate__")[-1]["gates"], "")
        self.served = "best"
        self.R("measure", "--search")
        self.assertEqual(self.state()["candidates"]["3"]["search"]["result"], "kept")
        # The search phase ended, and no paid check of the edits kept there is forced: the answer phase is next,
        # and its answer check covers them. With no answer edit wanted, they get that check alone.
        self.assertIn("phase: answer (the first search finds every working item that has a route", self.err)
        # Every question passed both runs of the base check: nothing to diagnose and no question to fix, so the
        # edits kept at search get their answer check alone.
        self.assertIn(f"Next: no question is left to fix: the answer check of the edits kept at search alone "
                      f"({wf}_c2, {wf}_c3): R measure, R measure, R check, R decide", self.err)
        self.assertEqual(len(self.answer_runs()), paid)
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertEqual(len(waits), 1)
        decisions = {r["candidate_id"]: r["result"] for r in self.rows("opt_decision__")
                     if r.get("instrument") == "search"}
        self.assertEqual(decisions, {f"{wf}_c1": "dropped", f"{wf}_c2": "kept", f"{wf}_c3": "kept"})
        # The search loop's standing is stored on each search decision, decided once (search_loop.bar): the
        # history app reads it (history_malloy_test checks the app's views through Publisher). c3 is kept past
        # the bar: the search phase runs on while a search finding is open.
        loop = {r["candidate_id"]: (r["bar_reached"], r["loop_base_found"], r["loop_base_items"], r["loop_lost"])
                for r in self.rows("opt_decision__") if r.get("instrument") == "search"}
        self.assertEqual(loop, {f"{wf}_c1": ("false", "", "", ""), f"{wf}_c2": ("true", "6", "10", "0"),
                                f"{wf}_c3": ("true", "6", "10", "0")})

        # The answer check: the confirm check of the kept edits, on every question. Search found more,
        # and the answers were right before too: net 0, nothing lost. Edits kept at search are kept
        # when their answer check loses no question; the score need not rise.
        self.fake.accept_rules = {"score rises": {"ok": False, "detail": "net +0"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0, "gained": [], "lost": [], "net": 0}
        # The keep rule's own line about targets short of tries is not this check's rule, so it is not printed
        # beside a keep (paid run 3 printed it, then kept).
        self.fake.accept_out = ("  MORE targets tried     undecided: each target needs 5 tries on each side and the "
                                "reruns allowed are done\n")
        for side in "ab":
            self.fake.run_meta[f"q-{wf}-2{side}-k"] = {"modelSha": "hash-best"}
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertEqual(len(self.answer_runs()), paid + 2)
        self.R("decide")
        self.assertNotIn("targets tried", self.err)
        st = self.state()
        self.assertEqual((st["confirm"]["decided"], st["confirmed"]), ("kept", [f"{wf}_c2", f"{wf}_c3"]))
        self.assertIn("kept at search for what search gained and its answer check lost no question", self.err)
        self.assertEqual({r["candidate_id"]: r["reason"] for r in self.rows("opt_candidate_event__")
                          if r["event"] == "kept"}, {f"{wf}_c2": "search_gain_held", f"{wf}_c3": "search_gain_held"})
        self.assertIsNone(st["search"])
        self.assertEqual(st["base_labels"], [f"q-{wf}-2a-k", f"q-{wf}-2b-k"])
        # Then the answer phase: diagnose the answer check's runs, and edits that need an answer run.
        self.assertIn(f"the answer phase: diagnose again (R exec -- EVAL diagnose --set <set> --run q-{wf}-2a-k", self.err)
        self.assertEqual(self.phase()["phase"], "answer")
        self.assertIn("one search phase is run", self.refused("measure", "--search"))
        # q3 was a search edit's target and the base now gets it right: aimed at again only with a reason.
        self.R("candidate", "--targets", "q3", "--title", "a definition", "--target-ok", "q3",
               "--why", "search found it, but the answer still reads the wrong total")
        self.assertEqual(self.R("measure")[0], 0)

    def test_past_the_bar_with_a_question_to_fix_the_way_on_is_diagnose_then_one_answer_candidate(self):
        # Paid run 4: past the bar, with a search finding open and questions still wrong, R show offered the
        # answer check of the search edits alone, which would have cost about $5.60 for nothing.
        self.fake.default = {**self.fake.default, "q3": "no_match"}
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "region")
        self.served = "good"
        self.R("measure", "--search")
        self.assertEqual(self.phase()["phase"], "search")
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertEqual(len(waits), 3, waits)
        self.assertTrue(waits[0].startswith("a search change for the questions the first search did not find, by "
                                            "cause: no_trace"), waits[0])
        self.assertIn("R candidate --targets q3 --title", waits[0])
        self.assertIn(f"or, to end the search phase now, diagnose check 1, once: R exec -- EVAL diagnose --set "
                      f"{self.set} --run", waits[1])
        # Paid run 7, item 1: the command no longer carries --skip-search. Only an edit that changes nothing
        # search can see, opened while the search phase is open, says so.
        self.assertEqual(f'then one answer candidate, a target per failing question, stacked on the edits kept at '
                         f'search ({wf}_c1), whose answer check it is too: R candidate --why "<why the search phase '
                         f'ends with questions the first search did not find>" --targets q3 --title "<what the edits do>" --edit-kind '
                         f'<describe|structure|define|curate|index> (a define edit: --attested-by "<who or what '
                         f'says so>") (an edit that changes only a guide or a convention: --skip-search "<why '
                         f'search cannot see it>"), edit, R measure (an edit that changed the model\'s fields is '
                         f'first sent the searches already sent, with no answer run paid for), R measure, R check, R decide',
                         waits[2])
        self.assertNotIn("alone", " ".join(waits))

    def unsearched_field(self):
        """Paid run 4's case: q3 needs a field the answerer never searched for as a dimension, and a returned
        source's description names it. The base check gets q3 wrong. q4 needs a dimension no search asks for
        (never asked), so search never finds every item and the loop's own stop rule does not end the phase."""
        import run_baseline
        home = "dimension:s:home_city"
        golden = {"kind": "rubric", "rubric": "anything", "status": "verified"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps({
            "qid": q, "split": "dev", "golden": golden,
            "expectedEntities": {"required": [self.REGION if q in self.MISSING else home
                                              if q in self.MISSING_CITY else "dimension:s:zone" if q == "q4"
                                              else self.TOTAL]}}) + "\n"
            for q in QIDS))
        write_routes(self.set, {q: [self.REGION if q in self.MISSING else home if q in self.MISSING_CITY
                                    else "dimension:s:zone" if q == "q4" else self.TOTAL] for q in QIDS},
                     ["c0ffee", "hash-bad", "hash-good", "hash-best"])
        self.fake.searches = lambda q: [{"target_type": "measure", "search_text": f"total {q}"}] + (
            [{"target_type": "dimension", "search_text": f"region {q}"}] if q in self.MISSING else [])
        self.fake.default = {**self.fake.default, "q3": "no_match"}

        def mcp_call(url, tool, args, timeout=None, headers=None):
            got = search_response({"base": [self.TOTAL], "good": [self.TOTAL, self.REGION]}[self.served], args)
            for s in got["sources"]:
                s["source_info"]["doc"] = "Each order ships to the customer's home_city."
            return got
        run_baseline.mcp_call = mcp_call

    def test_a_finding_no_answerer_searched_for_does_not_hold_the_search_phase_open(self):
        self.unsearched_field()
        self.baseline()
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "region")
        self.served = "good"
        self.R("measure", "--search")
        # The region's edit was kept. q3's finding is listed, with why search cannot fix it, and holds nothing open.
        shown = self.R("show")[1]
        # A field named only in a description is not found (SC2), and no answerer asked for its kind.
        self.assertIn("never_asked: dimension:s:home_city", shown)
        self.assertIn("search cannot fix this: it is not the model's to fix (The agent’s guidance (a skill))", shown)
        # So it does not hold the search phase open, and nothing else does: the kept edit made the first
        # search return the region for its three questions, and a field found is no finding.
        ph = self.phase()
        self.assertEqual((ph["phase"], len(ph["open"])), ("answer", 0))
        self.assertNotIn("dimension:s:region", "\n".join(x for x in shown.splitlines() if x.startswith("  fd-")))

    def test_an_edit_a_confirm_check_of_several_dropped_is_confirmed_again_on_its_own(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        for title, targets, served in (("good", "q0,q1,q2", "good"), ("city", "q3", "best")):
            self.R("candidate", "--targets", targets, "--title", title)
            self.served = served
            self.R("measure", "--search")
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0.1, "gained": ["q1", "q2"], "lost": ["q3"], "net": 1}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        # c1 alone: back to kept at search, not confirmed, and its own confirm check is the next answer check.
        self.assertIn("a reopen says why", self.refused("candidate", "--reopen", f"{wf}_c1", "--why", "split"))
        self.served = "good"
        self.R("candidate", "--reopen", f"{wf}_c1", "--why", "confirm the region edit without the city edit")
        st = self.state()
        self.assertEqual((st["candidates"]["1"]["last"], record.confirm_due(record.State.load(self.out))),
                         ("kept", [f"{wf}_c1"]))
        self.assertIn("answer check 1 of at most 3", self.err)
        self.assertEqual(self.phase()["phase"], "confirm")
        self.fake.accept_score = {"rise": 0.1, "gained": ["q1", "q2"], "lost": [], "net": 2}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        st = self.state()
        self.assertEqual((st["confirm"]["cids"], st["confirm"]["decided"]), ([f"{wf}_c1"], "kept"))
        self.assertEqual((st["candidates"]["1"]["last"], st["candidates"]["2"]["last"]), ("kept", "dropped"))
        self.assertEqual(record.answer_checks(record.State.load(self.out)), 1)  # that confirm check counts
        # c2, the edit at fault, confirmed again on its own on top of c1, loses q3 again: dropped, and not again.
        self.R("candidate", "--reopen", f"{wf}_c2", "--why", "confirm the city edit without the region edit")
        self.assertIn("answer check 2 of at most 3", self.err)
        self.fake.accept_score = {"rise": 0, "gained": [], "lost": ["q3"], "net": -1}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        st = record.State.load(self.out)
        self.assertEqual((st.cands()["1"]["last"], st.cands()["2"]["last"], record.answer_checks(st)), ("kept", "dropped", 2))
        self.assertIn("already confirmed again", self.refused("candidate", "--reopen", f"{wf}_c2", "--why",
                                                               "one more time, for the record of it"))

    def test_resume_rebuilds_an_edit_a_confirm_check_dropped_and_one_reopened_to_be_confirmed_again(self):
        # A second a call, as a run's steps are apart: resume orders a reopen and what came after it by time.
        t0, ticks = record_io.utcnow(), itertools.count()
        record_io.utcnow = lambda: t0 + datetime.timedelta(seconds=next(ticks))
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        for title, targets, served in (("good", "q0,q1,q2", "good"), ("city", "q3", "best")):
            self.R("candidate", "--targets", targets, "--title", title)
            self.served = served
            self.R("measure", "--search")
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0.1, "gained": ["q1", "q2"], "lost": ["q3"], "net": 1}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")

        def resumed() -> record.State:
            (self.out / "state.json").unlink()
            self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
            return record.State.load(self.out)
        # Dropped with another edit at the confirm check: resumed, it is still reopened to be confirmed again.
        check = record.State.load(self.out)["confirm"]["check"]
        st = resumed()
        self.assertEqual(st.cands()["1"]["confirm_dropped"], {"check": check, "with": [f"{wf}_c2"], "lost": []})
        self.served = "good"
        self.R("candidate", "--reopen", f"{wf}_c1", "--why", "confirm the region edit without the city edit")
        self.assertIn("kept at search, not confirmed", self.err)
        # Reopened: kept at search and waiting for its own confirm check, not open.
        st = resumed()
        c1 = st.cands()["1"]
        self.assertEqual((c1["last"], c1.get("reconfirm"), record.confirm_due(st), record.answer_checks(st)),
                         ("kept", True, [f"{wf}_c1"], 1))
        self.assertEqual(self.phase()["phase"], "confirm")
        self.fake.accept_score = {"rise": 0.1, "gained": ["q1", "q2"], "lost": [], "net": 2}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        again = record.State.load(self.out)["confirm"]["check"]
        # Confirmed: that confirm check is counted, and nothing waits for another.
        st = resumed()
        self.assertEqual((st.cands()["1"]["last"], st.get("reconfirms"), record.answer_checks(st),
                          record.confirm_due(st)), ("kept", [again], 1, []))

    def test_a_confirm_check_that_loses_a_question_drops_every_search_edit_and_the_app_says_so(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        for title, targets, served in (("good", "q0,q1,q2", "good"), ("city", "q3", "best")):
            self.R("candidate", "--targets", targets, "--title", title)
            self.served = served
            self.R("measure", "--search")
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0.1, "gained": ["q1", "q2"], "lost": ["q3"], "net": 1}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        st = self.state()
        self.assertEqual((st["confirm"]["decided"], st["candidates"]["1"]["last"], st["candidates"]["2"]["last"]),
                         ("dropped", "dropped", "dropped"))
        self.assertIn("kept at search but its answer check lost a question that passed before (lost q3)", self.err)
        # The history app's search check row says answer_dropped, with this reason: history_malloy_test reads
        # it through Publisher (test_a_change_kept_at_search_then_dropped_at_its_answer_check_says_so).
        self.assertIn(f"Nothing finds which of {wf}_c1, {wf}_c2 lost q3. They are not confirmed: to find it, confirm "
                      f"them again one at a time or in halves, each with its own answer check (3 of the 3 answer "
                      f"checks a run tries are left)", self.err)
        # The paid run's c7: an answer-phase edit kept on a check of every question is its own confirm
        # check, so nothing waits for another check of the same model.
        self.R("candidate", "--targets", "q3", "--title", "a definition")
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +3"}, "no held-out question broke": {"ok": True}}
        self.fake.verdicts[f"q-{wf}-3a"] = {**self.fake.default, "q6": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        self.assertEqual(self.state()["candidates"]["3"]["last"], "kept")
        self.assertEqual(record.confirm_due(record.State.load(self.out)), [])
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertNotIn("confirm check", " ".join(waits))
        # q6 failed one try: the one diagnose first, then one answer candidate aimed at it.
        self.assertIn("diagnose check 3, once: R exec -- EVAL diagnose", waits[0])
        # No --skip-search by default (paid run 7, item 1): the script decides whether search can see the edit.
        self.assertIn('then one answer candidate, a target per failing question: R candidate --targets q6 --title',
                      waits[1])
        self.assertNotIn("--skip-search", waits[1])
        self.assertIn("R measure (an edit that changed the model's fields is first sent the searches already sent, "
                      "with no answer run paid for), R measure, R check, R decide", waits[1])
        # Its runs were not diagnosed: R show says so, and how, instead of printing no cluster line at all.
        shown = self.R("show")[1]
        self.assertIn("failure clusters of check 3, the newest valid check of the base model: none stored", shown)
        self.assertIn("next: diagnose check 3, once: R exec -- EVAL diagnose", shown)
        # Diagnosed once, it is good until an edit is kept: R show and R candidate stop asking.
        (self.work / "runs" / f"q-{wf}-3a" / "clusters.jsonl").write_text("")
        self.assertNotIn("diagnose check 3", self.R("show")[1])
        self.R("candidate", "--targets", "q3", "--title", "another definition", "--target-ok", "q3",
               "--why", "the diagnosis found nothing, and q3 still fails on every try")
        self.assertNotIn("was not diagnosed", self.err)
        self.R("reject", "--reason", "other")
        self.assertEqual(self.R("pr", "--url", "https://x/pull/9")[0], 0)

    def first_next(self) -> str:
        """R show's first "waiting for" line, and its phase line's next, which must agree."""
        rep = json.loads(self.R("show", "--json")[1])
        if rep["phase"]["phase"]:
            self.assertEqual(rep["phase"]["next"], rep["waiting_for"][0])
        return rep["waiting_for"][0]

    def test_r_show_names_the_step_the_workflow_takes_at_every_state(self):
        # Paid run 5: after the baseline check R show said "waiting for: nothing: open a candidate, or R end", and
        # left out the repair agent, R judge-check and R measure --search. Walked here from R begin to R end, in
        # improve-quality.md's order.
        record.judge_check_refusal = self._jcr
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        # q4 is wrong on both runs; q5 too, and the judge doubts its golden in run a.
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q4": "no_match", "q5": "no_match"}
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q4": "no_match", "q5": "no_match"}
        self.fake.doubted[f"q-{wf}-1a"] = ["q5"]
        # The model is read before any paid step; once it is, the baseline check comes first.
        steps = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertEqual(steps, [f"read the model before any answer run (one agent call): R exec -- SCRIPT "
                                 f"read_model.py ask --set {self.set} --record {self.out}",
                                 "then the baseline check of the published model: R measure, R measure, R check "
                                 "(no --select)"])
        # A note left by an earlier run in this out folder does not hide the step: it names another run.
        (self.out / "model-reader").mkdir()
        (self.out / "model-reader" / "sb-0.json").write_text(json.dumps({"subject": "sb-0", "workflow": "older",
                                                                           "cost_usd": 0.9}))
        self.assertTrue(self.first_next().startswith("read the model before any answer run"))
        spent = record.spent_usd(argparse.Namespace(out=self.out, workdir=self.work, set_dir=self.set),
                                 record.State.load(self.out))
        (self.out / "model-reader" / "sb-1.json").write_text(json.dumps({"subject": "sb-1", "workflow": wf,
                                                                           "cost_usd": 0.8}))
        self.assertEqual(self.first_next(), "the baseline check of the published model: R measure, R measure, "
                                            "R check (no --select)")
        # What the reading cost is in the run's spend (paid run 6, item 2), and no other run's reading is.
        self.assertEqual(record.spent_usd(argparse.Namespace(out=self.out, workdir=self.work, set_dir=self.set),
                                          record.State.load(self.out)), round(spent + 0.8, 2))
        self.R("measure")
        self.assertEqual(self.first_next(), "check 1: run b (R measure)")
        self.R("measure")
        self.assertEqual(self.first_next(), "check 1: R check")
        self.R("check")
        # 1.1: the repair agent for the doubted golden, with its folder, and the steps after it, as it runs alone.
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertTrue(waits[0].startswith("the repair agent for each golden the judge doubted in the baseline "
                                            "check, not settled yet (q5): start it if it is not running"), waits[0])
        self.assertIn(f"handing it q5, files in {self.out / 'repair' / 'q5'}, then carry on", waits[0])
        self.assertTrue(waits[1].startswith("R judge-check: about $1"), waits)
        self.R("repair", "--qid", "q5", "--clear", "--reason", "the golden, its rubric and the question all agree; "
               "the answers were wrong")
        self.assertTrue(self.first_next().startswith("R judge-check: about $1"))
        self.judged()
        self.assertEqual(self.first_next(), "the search check of the base: R measure --search")
        # 2.1, the search phase: a search edit for each open finding, each checked with no answer run paid for.
        self.R("measure", "--search")
        self.assertTrue(self.first_next().startswith("a search change for the questions the first search did not find"))
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "region")
        self.assertEqual(self.first_next(), f"{wf}_c1: its search check, no answer run paid for (R measure --search)")
        self.served = "good"
        self.R("measure", "--search")
        self.assertTrue(self.first_next().startswith("a search change for the questions the first search did not find"))
        self.R("candidate", "--targets", "q3", "--title", "city")
        self.served = "best"
        self.R("measure", "--search")
        # 2.2, the answer phase: diagnose once, then one answer candidate.
        self.assertTrue(self.first_next().startswith("diagnose check 1, once: R exec -- EVAL diagnose"))
        self.R("exec", "--", *self.first_next().split(": ", 1)[1].split(";")[0].split()[3:])
        nxt = self.first_next()
        self.assertTrue(nxt.startswith("one answer candidate, a target per failing question"), nxt)
        self.assertIn("--targets q4,q5 ", nxt)
        # The fake diagnosis finds q1 and q2, so the targets go past that check with a reason.
        self.R("candidate", "--skip-search", "an answer run tests a definition", "--targets", "q4,q5",
               "--title", "definitions", "--target-ok", "q4,q5", "--why", "both wrong on every try")
        self.served = "c3"
        self.assertEqual(self.first_next(), f"{wf}_c3: its check (R measure, R measure, R check)")
        self.R("measure")
        self.assertEqual(self.first_next(), "check 2: run b (R measure)")
        self.R("measure")
        self.assertEqual(self.first_next(), "check 2: R check")
        self.R("check")
        self.assertEqual(self.first_next(), f"{wf}_c3: R decide")
        # Kept, with q6's golden held for repair: its repair agent comes first.
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +2"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0.2, "gained": ["q4", "q5"], "lost": [], "net": 2}
        self.fake.accept_extra = {"heldForRepair": ["q6"]}
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["3"]["last"], "kept")
        self.assertTrue(self.first_next().startswith(f"the repair agent for each golden {wf}_c3's decision held for "
                                                     f"repair (q6): start it if R decide did not"))
        self.assertIn(f"{wf}_c3: kept, a describe edit, targets q4, q5; gained 2, lost 0, net +2; search check skipped; held for "
                      f"repair q6: waiting for the repair agent", self.R("show")[1])
        self.R("repair", "--qid", "q6", "--hold", "--reason", "the evidence picks no reading of the question, so a "
               "person decides")
        # Once a repair is stored, the line says what it decided and what waits now.
        self.assertIn("; held for repair q6: held for a person, not scored until a person decides it (the run ends "
                      "incomplete)", self.R("show")[1])
        # 4 and 5: every working question right on every try, so the pull request, then R end.
        nxt = self.first_next()
        self.assertTrue(nxt.startswith("every working question is right on every try of check 2, the newest of the "
                                       f"current model: a pull request of the kept edits ({wf}_c1, {wf}_c2, {wf}_c3)"),
                        nxt)
        self.R("pr", "--url", "https://x/pull/9")
        self.assertTrue(self.first_next().endswith(": R end"))
        self.R("end")
        self.assertEqual(self.first_next(), "the step is ended: R push (R flush where your host loads once a turn), "
                                            "then R publish-recording --package <an editable copy of the history "
                                            "package>, then your reply")
        # Paid run 6, item 17: after R push and R publish-recording, R show went on saying they were waiting.
        a = argparse.Namespace(out=self.out)
        record.done_after_end(a, record.AFTER_END_VERBS["push"])
        self.assertEqual(self.first_next(), "the step is ended: R publish-recording --package <an editable copy of "
                                            "the history package>, then your reply")
        record.done_after_end(a, record.AFTER_END_VERBS["publish-recording"])
        self.assertEqual(self.first_next(), "the step is ended: its rows are pushed and the history app is built: "
                                            "your reply")
        # No edit was flagged, and the model was not read in this run: after a kept edit R show does not ask.
        shown = self.R("show")[1]
        self.assertIn("the model reader, once per run on the model it started from (sb-1): 0 finding(s), $0.80",
                      shown)
        self.assertNotIn("not read yet", shown)

    def test_an_invalid_baseline_check_names_its_way_on(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q3": None}
        self.R("measure"), self.R("measure"), self.R("check")
        nxt = self.first_next()
        self.assertTrue(nxt.startswith("check 1 is INVALID (too many answers had no verdict): find and clear the "
                                       "cause"), nxt)
        self.assertIn("R end --status stopped --reason check_invalid", nxt)

    def kept_at_search(self) -> str:
        """The base checked, then two edits kept at search; the search phase ends when search finds every item."""
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        for title, targets, served in (("good", "q0,q1,q2", "good"), ("city", "q3", "best")):
            self.R("candidate", "--targets", targets, "--title", title)
            self.served = served
            self.R("measure", "--search")
        return wf

    def confirmed_at_search(self) -> str:
        wf = self.kept_at_search()
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0.1, "gained": ["q1", "q2"], "lost": [], "net": 2}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        self.assertEqual(self.state()["confirm"]["decided"], "kept")
        return wf

    def test_a_resume_after_a_confirm_check_kept_the_edits_still_stands_on_that_check(self):
        """The edits kept at search were confirmed: the next candidate is compared with the confirm check's
        runs. A resume that fell back to the first baseline check would credit it with their gains."""
        t0, ticks = record_io.utcnow(), itertools.count()
        record_io.utcnow = lambda: t0 + datetime.timedelta(seconds=next(ticks))
        wf = self.confirmed_at_search()
        before = self.resume()
        after = self.state()
        self.assertEqual(before["origin"]["check"], 2)
        for k in ("origin", "baseline_check", "base_labels", "confirmed"):
            self.assertEqual(after[k], before[k], k)
        self.assertEqual(record.base_check(record.State.load(self.out)),
                         (2, [f"q-{wf}-2a-k", f"q-{wf}-2b-k"]))
        self.R("candidate", "--targets", "q4", "--title", "a definition")
        self.assertEqual(self.state()["candidates"]["3"]["base_labels"], [f"q-{wf}-2a-k", f"q-{wf}-2b-k"])

    def test_a_resume_builds_the_next_candidate_on_the_newest_kept_edit(self):
        """Two edits kept at search, then one kept on its answer check: the next candidate is built on that
        last one, and R serves it as the base. (Stored run 8 resumed onto the search edit beneath it.)"""
        wf = self.kept_at_search()
        self.answer_edit_checked(wf)
        before = self.resume()
        self.assertEqual(before["base_candidate"], f"{wf}_c3")
        self.assertEqual(self.state()["base_candidate"], f"{wf}_c3")

    def answer_edit_checked(self, wf: str, lost=(), kept=True) -> dict:
        """An answer-phase edit opened on the edits kept at search, its one answer check and R decide."""
        self.R("candidate", "--targets", "q4", "--title", "a definition")
        self.served = "c3"
        self.fake.accept_rc = 0 if kept else 1
        self.fake.accept_rules = {"score rises": {"ok": kept, "detail": "net +1" if kept else "net +0"},
                                  "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0.1, "gained": ["q4"] if kept else [], "lost": list(lost),
                                  "net": (1 if kept else 0) - len(lost)}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        return self.state()

    def test_one_diagnose_covers_every_question_not_right_on_every_try_but_what_a_search_edit_explains(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        # q0 (a search edit's target), q4 and q5 wrong in both runs; q6 wrong in one run only.
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q0": "no_match", "q4": "no_match",
                                            "q5": "no_match", "q6": "no_match"}
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q0": "no_match", "q4": "no_match",
                                            "q5": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("measure", "--search")
        for title, targets, served in (("good", "q0,q1,q2", "good"), ("city", "q3", "best")):
            self.R("candidate", "--targets", targets, "--title", title)
            self.served = served
            self.R("measure", "--search")
        shown = self.R("show")[1]
        runs = self.work / "runs"
        cmd = (f"R exec -- EVAL diagnose --set {self.set} --run {runs / f'q-{wf}-1a'} --compare-run "
               f"{runs / f'q-{wf}-1b'} --both-arms --verdicts no_match --only q4,q5,q6")
        self.assertIn(cmd, shown)
        # It names what it leaves out and why, and what it costs before it spends.
        self.assertIn("3 questions not right on every try (q0 is left to the search edit aimed at it): about $2.00",
                      shown)
        self.R("exec", "--", *cmd.split()[3:])
        # Diagnosed once, R show stops asking.
        self.assertNotIn("EVAL diagnose", self.R("show")[1])

    def test_an_answer_edit_stacks_on_the_search_edits_and_one_answer_check_covers_them(self):
        wf = self.kept_at_search()
        paid = len(self.answer_runs())
        self.assertEqual((self.phase()["phase"], self.phase()["waiting"]), ("answer", [f"{wf}_c1", f"{wf}_c2"]))
        st = self.answer_edit_checked(wf)
        # One answer check: two runs, decided once by the keep rule against the base check.
        self.assertEqual(len(self.answer_runs()), paid + 2)
        self.assertEqual(len([c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]]), 1)
        self.assertEqual([st["candidates"][n]["last"] for n in "123"], ["kept", "kept", "kept"])
        self.assertEqual(sorted(st["confirmed"]), [f"{wf}_c1", f"{wf}_c2"])
        self.assertEqual({r["candidate_id"]: r["reason"] for r in self.rows("opt_candidate_event__")
                          if r["event"] == "kept" and r["reason"]},
                         {f"{wf}_c1": "search_gain_held", f"{wf}_c2": "search_gain_held",
                          f"{wf}_c3": "keep_rule_held"})
        self.assertIn(f"the edits kept at search ({wf}_c1, {wf}_c2) lost no question on {wf}_c3's answer check", self.err)
        self.assertIsNone(st["search"])
        self.assertEqual(record.confirm_due(record.State.load(self.out)), [])
        # Nothing waits for another check of the same model.
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertNotIn("confirm", " ".join(waits))
        self.assertEqual(self.phase()["phase"], "answer")
        # Resumed, the record says the same: the search edits were covered and kept.
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        st = record.State.load(self.out)
        self.assertEqual((sorted(st.get("confirmed") or []), record.confirm_due(st), st.get("search")),
                         ([f"{wf}_c1", f"{wf}_c2"], [], None))
        self.assertEqual(self.phase()["phase"], "answer")

    def test_a_dropped_answer_edit_still_confirms_the_search_edits_it_lost_nothing_on(self):
        wf = self.kept_at_search()
        st = self.answer_edit_checked(wf, kept=False)
        self.assertEqual([st["candidates"][n]["last"] for n in "123"], ["kept", "kept", "dropped"])
        self.assertEqual(sorted(st["confirmed"]), [f"{wf}_c1", f"{wf}_c2"])
        self.assertEqual(record.confirm_due(record.State.load(self.out)), [])
        # The next candidate starts from the search edits, and is compared with the base check.
        self.assertEqual(st["base_candidate"], f"{wf}_c2")
        self.assertEqual(record.base_check(record.State.load(self.out))[0], 1)

    def test_an_answer_check_that_could_not_read_the_holdout_neither_keeps_nor_drops_the_search_edits(self):
        # The same class at R decide of an answer edit: its check also decides the edits kept at search
        # beneath it, and an unread holdout rule read as "lost no question: kept".
        wf = self.kept_at_search()
        self.R("candidate", "--targets", "q4", "--title", "a definition")
        self.served = "c3"
        self.fake.accept_rc = 5
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"},
                                  "no held-out question broke": {"ok": None, "detail": "hinges on a doubted golden: q7"}}
        self.fake.accept_extra = {"doubtedGoldens": ["q7"], "haltWhy": "the holdout drops only on the doubted question(s)"}
        self.fake.accept_score = {"rise": 0.1, "gained": ["q4"], "lost": [], "net": 1}
        self.R("measure"), self.R("measure"), self.R("check"), self.R("decide")
        st = self.state()
        self.assertEqual([st["candidates"][n]["last"] for n in "123"], ["kept", "kept", "undecided"])
        self.assertEqual(st.get("confirmed") or [], [])
        self.assertIn(f"the edits kept at search ({wf}_c1, {wf}_c2) are not confirmed by {wf}_c3's answer check: "
                      f"undecided", self.err)
        self.assertEqual(record.confirm_due(record.State.load(self.out)), [f"{wf}_c1", f"{wf}_c2"])

    def test_a_combined_check_that_loses_a_question_drops_every_edit_it_measured_and_says_how_to_split(self):
        wf = self.kept_at_search()
        st = self.answer_edit_checked(wf, lost=["q5"])
        self.assertEqual([st["candidates"][n]["last"] for n in "123"], ["dropped", "dropped", "dropped"])
        reasons = {r["candidate_id"]: r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "dropped"}
        self.assertEqual(reasons, {f"{wf}_c1": "lost_at_confirm", f"{wf}_c2": "lost_at_confirm",
                                   f"{wf}_c3": "lost_with_search_edits"})
        self.assertIn(f"Nothing finds which of {wf}_c1, {wf}_c2, {wf}_c3 lost q5", self.err)
        self.assertEqual(st["base_candidate"], "")
        # The path that finds the edit at fault: the search edits alone, reopened, get their own check.
        self.R("candidate", "--reopen", f"{wf}_c1", "--why", "confirm the search edits without the definition")
        self.R("candidate", "--reopen", f"{wf}_c2", "--why", "confirm the search edits without the definition")
        self.assertEqual(self.phase()["phase"], "confirm")
        self.assertEqual(record.confirm_due(record.State.load(self.out)), [f"{wf}_c1", f"{wf}_c2"])
        # Resumed, the definition can still be reopened to be confirmed again.
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        self.assertEqual(record.State.load(self.out).cands()["3"]["confirm_dropped"]["with"], [f"{wf}_c1", f"{wf}_c2"])

    def test_a_candidate_search_cannot_test_waits_for_the_search_findings_or_a_reason(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        # It used to open at once and go to its answer check while search findings were open.
        said = self.refused("candidate", "--targets", "q4", "--title", "t", "--skip-search", "the agent never asked")
        self.assertIn("the search phase is open, and this candidate ends it. 4 question(s) the first search did not "
                      "find are open (q0 (no_trace), q1 (no_trace), q2 (no_trace), q3 (no_trace))", said)
        self.assertIn("try them first: R candidate aimed at them, without --skip-search", said)
        self.assertEqual(len(self.rows("opt_candidate__")), 0)
        # The conductor judges them not worth trying: past the gate with its reason, which is stored.
        self.R("candidate", "--targets", "q4", "--title", "t", "--skip-search", "the agent never asked",
               "--why", "both findings are one wording the docs already hold")
        row = self.rows("opt_candidate__")[0]
        self.assertEqual((row["gates"], row["why"]), ("search_first", "both findings are one wording the docs already hold"))
        self.assertIn("is not decided by the search check: the agent never asked", self.err)
        self.assertEqual(self.phase(), {**self.phase(), "phase": "answer",
                                        "why": "both findings are one wording the docs already hold"})
        self.assertEqual(self.R("measure")[0], 0)
        # Resumed, the phase is read back from the stored gate.
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        self.assertEqual(self.phase()["phase"], "answer")

    def test_a_candidate_the_free_search_check_screens_needs_no_judge_check(self):
        record.judge_check_refusal = self._jcr
        self.baseline()
        self.R("measure", "--search")
        self.assertEqual(self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")[0], 0, self.err)
        self.assertNotIn("judge check", self.err)

    def test_the_answer_check_with_search_findings_open_asks_for_a_reason_and_stores_it(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")
        self.served = "good"
        self.R("measure", "--search")
        self.assertEqual(self.phase()["phase"], "search")
        # The answer check would end the search phase with the city's finding open: it asks why, and names it.
        paid = len(self.answer_runs())
        said = self.refused("measure")
        self.assertIn(f"the answer check of the kept edits ({wf}_c1) ends the search phase. 1 question(s) the first "
                      f"search did not find are open (q3 (no_trace))", said)
        self.assertIn('try them first: R candidate aimed at them, edit, R measure --search; or, with a strong reason to '
                      'go ahead, --why "<the reason>"', said)
        self.assertEqual(len(self.answer_runs()), paid)
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "")
        # With a reason it goes on, and the reason is stored on the row of the candidate it confirms.
        self.assertEqual(self.R("measure", "--why", "the city is not in any table")[0], 0)
        self.assertIn("going past a gate (the answer check of the kept edits, while a question the first search did "
                      "not find was open)", self.err)
        self.assertEqual(len(self.answer_runs()), paid + 1)
        row = self.rows("opt_candidate__")[0]
        self.assertEqual((row["candidate_id"], row["gates"], row["why"]),
                         (f"{wf}_c1", "search_open", "the city is not in any table"))
        self.assertEqual(self.phase()["why"], "the city is not in any table")
        # Run b of the same check asks nothing.
        self.assertEqual(self.R("measure")[0], 0)

    def test_the_stop_rule_ends_the_search_phase_with_nothing_kept_and_no_answer_check(self):
        from boxes import search_loop
        self.baseline()
        self.R("measure", "--search")
        saved = dict(search_loop.SETTINGS)
        search_loop.SETTINGS["no_gain_in_a_row"] = 1
        try:
            self.R("candidate", "--targets", "q3", "--title", "bad")
            self.served = "bad"
            self.R("measure", "--search")
            self.assertIn("phase: answer (stalled: 1 changes in a row gave no question a better search outcome",
                          self.err)
            # Every question was right on every try of the base check: nothing is left to fix.
            self.assertIn("Next: undo the edit, then every working question is right on every try of check 1, the "
                          "newest of the current model: R end", self.err)
            # Questions are still not found, but the phase is stalled: an edit search cannot test opens with no reason.
            self.served = "base"
            self.R("candidate", "--targets", "q0", "--title", "t", "--skip-search", "built wrong")
            self.assertEqual(self.rows("opt_candidate__")[-1]["gates"], "")
        finally:
            search_loop.SETTINGS.clear()
            search_loop.SETTINGS.update(saved)

    def test_a_question_whose_changes_were_dropped_stays_open_until_the_phase_is_stalled(self):
        self.baseline()
        self.R("measure", "--search")
        for n, (targets, served) in enumerate([("q3", "bad"), ("q3", "bad")], 1):
            self.served = "base"
            # The second aims at q3 again: no --why.
            self.R("candidate", "--targets", targets, "--title", f"bad {n}")
            self.assertEqual(self.rows("opt_candidate__")[-1]["gates"], "")
            self.served = served
            self.R("measure", "--search")
            if n == 1:
                # One change that helped no question: the four questions stay open, so the phase does too.
                self.assertEqual((self.phase()["phase"], len(self.phase()["open"])), ("search", 4))
        # Two in a row gave no question a better search outcome: the phase is stalled, and R show says so
        # with what is left, by cause.
        self.assertIn("phase: answer (stalled: 2 changes in a row gave no question a better search outcome",
                      self.err)
        self.assertEqual(len(self.phase()["open"]), 4)
        shown = self.R("show")[1]
        self.assertIn("the search phase is stalled: 2 changes in a row gave no question a better search outcome",
                      shown)
        self.assertIn("What is left, by cause: no_trace 4 (q0, q1, q2, q3)", shown)
        # Nothing was kept, so there is no answer check of search edits: an answer candidate measures at once.
        self.served = "base"
        self.R("candidate", "--targets", "q0", "--title", "a definition")
        self.assertEqual(self.R("measure")[0], 0)

    def test_r_show_lists_each_question_the_first_search_did_not_find_with_its_outcome_cause_and_state(self):
        self.baseline()
        self.R("measure", "--search")
        shown = self.R("show")[1]
        sc = self.state()["search"]["base"]
        # The one sentence of the check, then the questions, each with its search outcome, cause and state.
        self.assertIn("for 6 of 10 questions (6 on the first source returned)", shown)
        self.assertIn(f"the questions the first search did not find, on {sc} (4: 4 open, 0 aimed at by a change not "
                      f"decided yet, 0 left). The search phase goes on while one is not left:", shown)
        self.assertIn("  q3: never returned; open\n    s.city: no_trace (it was searched for and did not come back; "
                      "the check holds no trace of why): a target of its kind was sent and it did "
                      "not come back; the check holds no trace of where it ranked. What moves it: ", shown)
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual([(x["qid"], x["outcome"], x["state"]) for x in rep["not_found_first"]],
                         [(q, "never", "open") for q in ("q0", "q1", "q2", "q3")])
        self.assertEqual(rep["not_found_first"][3]["causes"][0]["cause"], "no_trace")
        # A change still open that aims at a question: aimed at, and said with the change. Dropped, it leaves
        # the question open again.
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q3", "--title", "city")
        self.assertIn(f"  q3: never returned; aimed ({wf}_c1 aims at it)", self.R("show")[1])
        self.served = "bad"
        self.R("measure", "--search")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        self.assertIn("  q3: never returned; open\n", self.R("show")[1])

    def test_a_question_marked_wrong_is_named_before_the_check_and_beside_the_headline(self):
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        cases.append({"qid": "bad", "question": "Which?", "split": "dev", "golden": {"status": "invalid", "value": 1}})
        cases.append({"qid": "hid", "question": "What?", "split": "holdout", "golden": {"status": "invalid", "value": 1}})
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        said = [x for x in self.err.splitlines() if "already marked" in x]
        self.assertEqual(len(said), 1)
        self.assertIn("2 questions already marked in the set as wrong or unclear, so not scored: a person found the "
                      "golden or the question wrong (bad, 1 held out)", said[0])
        self.R("measure")   # run b of the same check says nothing again
        self.assertNotIn("already marked", self.err)
        got = record.headline_lines({"answers": {"start": None, "now": {"check": 1, "right": 18, "of": 19}},
                                     "not_scored": record.not_scored(argparse.Namespace(set_dir=self.set))})
        self.assertIn(f"18 of 19 (check 1) (the start of the run, and now); 1 of {len(cases) - 1} not scored: "
                      f"a person found the golden or the question wrong (bad)", got[0])
        self.assertIn("too easy to drive improvement", got[1])

    def test_a_score_says_what_its_goldens_rest_on(self):
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        by = golden_rules.VERIFIED_BY_CONFIRMED
        for c, side in zip(cases, ("model", "model", "both")):
            c["golden"]["verifiedBy"] = by[side]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        said = record.goldens_rest_on(argparse.Namespace(set_dir=self.set))
        self.assertRegex(said, r"^2 of \d+ goldens rest on the model's definition\. For these the score shows the agent "
                               r"uses the model, not that the model is right\. 1 of \d+ goldens rests on both")
        self.baseline()
        self.assertIn(said, self.err)                 # beside the check's score
        self.assertIn(f"headline: {said}", self.R("show")[1])

    def test_the_first_search_count_is_a_headline_beside_answers_right_at_the_start_and_now(self):
        REPLAY = "the search phase's last replay of stored searches"
        self.baseline()
        self.R("measure", "--search")
        shown = self.R("show")[1]
        sc0 = self.state()["search"]["base"]
        self.assertIn("headline: answers right on every try, working questions: 10 of 10 (check 1) (the start of "
                      "the run, and now)", shown)
        self.assertIn(f"headline: {REPLAY}: found by the first search on every stored try, working questions that have a "
                      f"route: 6 of 10 ({sc0}, model c0ffee) (the start of the run, and now)", shown)
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "region")
        self.served = "good"
        self.R("measure", "--search")
        sc1 = self.state()["candidates"]["1"]["search"]["scorecard"]
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["headline"]["search"], {"start": {"found": 6, "of": 10, "scorecard": sc0, "model": "c0ffee"},
                                                     "now": {"found": 9, "of": 10, "scorecard": sc1, "model": "hash-good"}})
        # Beside right answers, what those answers' own searches did: here none called get_context.
        self.assertEqual(rep["headline"]["answers"]["start"], {"check": 1, "right": 10, "of": 10, "searches": {
            "first_call": {"passed": 0, "of": 10, "unknown": 0}, "first_search": {"passed": 0, "of": 0, "unknown": 10}}})
        self.assertIn("headline: the first get_context call was a complete search, on every try of those answers: 0 of "
                      "10 known, 0 unknown (check 1)", self.R("show")[1])
        self.assertIn(f"6 of 10 ({sc0}, model c0ffee) at the start of the run, 9 of 10 ({sc1}, model hash-good) now", self.R("show")[1])
        # R end says both numbers again, at the end of the run.
        self.R("reject", "--reason", "other", "--note", "n") if self.state().get("open") else None
        self.R("end", "--status", "stopped", "--reason", "turn_limit")
        self.assertIn("# headline: answers right on every try, working questions: 10 of 10 (check 1)", self.err)
        self.assertIn(f"# headline: {REPLAY}: found by the first search on every stored try, working questions that have a "
                      f"route: 6 of 10 ({sc0}, model c0ffee) at the start of the run, 9 of 10 ({sc1}, model hash-good) now", self.err)

    def test_a_question_a_kept_change_aimed_at_and_did_not_fix_is_open_again_and_holds_the_gate_shut(self):
        """Each question the first search did not find is aimed at, left or open. "Aimed at" holds only while
        the change that aims at it is still open. Once that change is decided, kept or dropped, a question
        still not found is open again: a kept change that helped another question did not settle this one."""
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q0,q1,q2,q3", "--title", "region and city")
        # While the change is open, its four questions are aimed at.
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual([(x["qid"], x["state"], x["why"]) for x in rep["not_found_first"]],
                         [(q, "aimed", f"{wf}_c1 aims at it") for q in ("q0", "q1", "q2", "q3")])
        self.served = "good"
        self.R("measure", "--search")
        # Kept: it gave q0, q1 and q2 a better search outcome, and not q3, which is open again.
        self.assertEqual(self.state()["candidates"]["1"]["search"]["result"], "kept")
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual((rep["phase"]["phase"], rep["phase"]["open"]), ("search", ["q3"]))
        self.assertEqual([(x["qid"], x["state"], x["why"]) for x in rep["not_found_first"]], [("q3", "open", "")])
        self.assertIn("(1: 1 open, 0 aimed at by a change not decided yet, 0 left)", self.R("show")[1])
        self.assertIn("1 question(s): R candidate --targets q3", self.first_next())
        # So leaving the search phase is refused: the answer check of the kept edit asks for a reason.
        paid = len(self.answer_runs())
        said = self.refused("measure")
        self.assertIn(f"the answer check of the kept edits ({wf}_c1) ends the search phase. 1 question(s) the first "
                      f"search did not find are open (q3 (no_trace))", said)
        self.assertIn("Reason code: search_open", said)
        self.assertEqual(len(self.answer_runs()), paid)
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "")
        # And so is an answer candidate. With a reason it goes on, and q3 is then left with that reason.
        self.assertIn("this candidate ends it. 1 question(s) the first search did not find are open",
                      self.refused("candidate", "--targets", "q4", "--title", "t", "--skip-search", "a guide"))
        self.assertEqual(self.R("measure", "--why", "the city is in no table")[0], 0)
        self.assertEqual(self.phase()["why"], "the city is in no table")
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual([(x["qid"], x["state"], x["why"]) for x in rep["not_found_first"]],
                         [("q3", "left", "the city is in no table")])

    def probe_agent(self, calls_for=lambda q: True):
        """A fake probe agent: for each question it sends one search, `total <q>` and `region <q>` (which a
        served `good` returns), and costs 2 cents. Returns the list of what it was started with."""
        import search_probe
        started = []

        def spawn(prompt, **kw):
            started.append({"prompt": prompt, **kw})
            q = prompt.split("Question: ")[1].splitlines()[0]
            qid = q.split()[-1].rstrip("?")
            events = [{"type": "assistant", "message": {"content": [{
                "type": "tool_use", "id": "t1", "name": "mcp__publisher__get_context", "input": {
                    "search_targets": [{"target_type": "measure", "search_text": f"total {qid}"},
                                       {"target_type": "dimension", "search_text": f"region {qid}"}],
                    "scopes": [{"environment": "e", "package": TARGET}]}}]}}] if calls_for(qid) else []
            return argparse.Namespace(events=events, cost_usd=0.02, text="{}", error=None)
        saved = search_probe.SPAWN
        search_probe.SPAWN = spawn
        self.addCleanup(setattr, search_probe, "SPAWN", saved)
        return started

    def questions(self):
        """The set's cases with a question text each, as a real set has: the probe asks with it."""
        rows = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        (self.set / "cases.jsonl").write_text("".join(json.dumps({**r, "question": f"what about {r['qid']}?"}) + "\n"
                                                      for r in rows))

    def test_a_server_that_searches_another_way_than_the_stored_tries_is_said_with_the_probe_that_fixes_it(self):
        from boxes import pin
        self.questions()
        self.baseline()
        plain = pin.subject
        with mock.patch.object(pin, "subject", lambda server: dataclasses.replace(plain(server), search_mode="lexical+model")):
            self.R("measure", "--search")
        # (A mode ranked the same way: a check of a server ranked by embeddings waits for an answer that says so.)
        # The stored tries are sent, and the line says why only their first search is like for like.
        self.assertIn("10 question(s) from what the answerer sent", self.err)
        self.assertIn("the stored tries were made on a server that searched as lexical (ranked by keywords, top hits "
                      "only), and the server now searches as lexical+model", self.err)
        self.assertIn("only each try's first search is like for like", self.err)
        self.assertIn("R measure --search --probe (one small agent call a question, about $", self.err)

    def test_a_server_that_searches_as_the_stored_tries_did_is_sent_them_and_nothing_is_said_of_a_probe(self):
        self.baseline()
        self.R("measure", "--search")
        self.assertIn("10 question(s) from what the answerer sent", self.err)
        self.assertNotIn("--probe", self.err)

    def test_the_probe_makes_the_searches_again_and_the_check_sends_them_and_says_so(self):
        from boxes import pin
        self.questions()
        started = self.probe_agent()
        self.baseline()
        wf = self.state()["workflow"]
        plain = pin.subject
        picked = mock.patch.object(pin, "subject", lambda server: dataclasses.replace(
            plain(server), search_mode="lexical+model"))
        with picked:
            self.R("measure", "--search")
            stored = self.state()["search"]
            paid = len(self.answer_runs())
            self.R("measure", "--search", "--probe")
        label = f"p-{wf}-1"
        # One agent a question, with get_context only and the question; no answer run was started.
        self.assertEqual(len(started), 10)
        self.assertEqual(tuple(started[0]["tools"])[0], "mcp__publisher__get_context")
        self.assertIn("mcp__publisher__execute_query", started[0]["blocked"])
        self.assertNotIn("golden", started[0]["prompt"].lower())
        self.assertEqual(len(self.answer_runs()), paid)
        # Its calls are a run of tries, and the base's search check was made again from them.
        self.assertIn(f"# search probe {label}: 10 question(s), one agent call each with get_context only", self.err)
        self.assertIn("search probe: 10 of 10 question(s) searched, $0.20", self.err)
        self.assertIn(f"# searches: the search probe's tries ({label}), made on this model as the server searches now "
                      f"(lexical+model", self.err)
        st = self.state()
        self.assertEqual((st["search"]["runs"], st["search_n"]), ([label], 2))
        self.assertNotEqual(st["search"]["base"], stored["base"])
        self.assertEqual(st["search_probe"], {"label": label, "content": "c0ffee", "mode": "lexical+model"})
        # The check's tries name the probe's run, in the record, and are read by the one measure of search.
        tries = [r for r in self.rows("opt_search_try__") if r["scorecard_id"] == st["search"]["base"]]
        self.assertEqual({r["run"] for r in tries}, {label})
        self.assertEqual(len(tries), 10)
        # What it cost is charged to the run, under its own name.
        self.assertEqual([(r["what"], r["usd"]) for r in self.rows("opt_spend__") if r["what"] == "search_probe"],
                         [("search_probe", "0.2")])
        self.assertIn("the search probe $0.20", self.R("show")[1])
        with picked:
            # A change is then checked with the same searches: the probe's.
            self.R("candidate", "--targets", "q0,q1,q2", "--title", "region")
            self.served = "good"
            self.R("measure", "--search")
            self.assertEqual(self.state()["candidates"]["1"]["search"]["result"], "kept")
            # After a change was decided, the base is not probed again; nor is a change itself.
            self.assertIn("were already decided against the base's search check", self.refused("measure", "--search", "--probe"))
        # Resumed, the loop still names the probe's run as the one whose tries it sends.
        before = self.state()
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        after = self.state()
        self.assertEqual(after["search"]["runs"], [label])
        self.assertEqual((after["search_probe"]["label"], after["probe_n"], after["probe_usd"]), (label, 1, before["probe_usd"]))

    def test_the_probe_lets_search_be_measured_before_the_base_check_is_paid_for(self):
        """The search check took its searches from the base check's answer runs, so it could not be made
        before them. The probe's tries need no answer run: search is measured first, for a few cents."""
        self.questions()
        started = self.probe_agent()
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        # Without the probe there is nothing to send yet.
        self.assertIn("the search check sends the searches of a VALID base check, and there is none",
                      self.refused("measure", "--search"))
        self.R("measure", "--search", "--probe")
        self.assertEqual(len(started), 10)
        self.assertEqual(self.answer_runs(), [])
        self.assertIn(f"# searches: the search probe's tries (p-{wf}-1)", self.err)
        self.assertIn("for 6 of 10 questions (6 on the first source returned)", self.err)
        self.assertIn("Next: the base check (R measure, R measure, R check)", self.err)
        # R show says what search found, and the questions it did not find, before any answer is paid for.
        shown = self.R("show")[1]
        self.assertIn("the questions the first search did not find, on", shown)
        self.assertIn("found by the first search on every stored try, working questions that have a route: 6 of 10", shown)
        # The base check follows, and a search change is then checked with the probe's searches.
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.assertEqual(self.phase()["phase"], "search")
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "region")
        self.served = "good"
        self.R("measure", "--search")
        self.assertEqual(self.state()["candidates"]["1"]["search"]["result"], "kept")

    def test_the_probe_is_a_paid_step_behind_the_budget_and_goes_with_the_search_check(self):
        self.questions()
        started = self.probe_agent()
        self.baseline()
        self.assertIn("--probe makes the searches of the search check again", self.refused("measure", "--probe"))
        st = record.State.load(self.out)
        st["budget_usd"] = 0.0001
        st.save()
        said = self.refused("measure", "--search", "--probe")
        self.assertIn("the search probe of 10 question(s) would cost about $", said)
        self.assertIn("Reason code: budget_reached", said)
        self.assertEqual(started, [])
        # A probe is of the base: with a change open it is refused.
        st = record.State.load(self.out)
        st["budget_usd"] = 1000
        st.save()
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "city")
        self.assertIn("a change is checked with the searches its base was checked with",
                      self.refused("measure", "--search", "--probe"))
        self.assertEqual(started, [])

    def test_a_question_of_an_open_search_finding_is_a_target_of_a_search_candidate(self):
        self.baseline()
        wf = self.state()["workflow"]
        # Diagnose names q1 and q2 only: q3 is in no answer finding, only in the city's search finding.
        self.R("exec", "--", "EVAL", "diagnose", "--set", str(self.set), "--run", f"q-{wf}-1a")
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "city")
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q3"])
        self.assertNotIn("left out of the targets", self.err)
        self.R("reject", "--reason", "other", "--note", "n")
        # An edit search cannot test is no search candidate: q3 is left out, as before.
        self.assertIn("every target was left out", self.refused(
            "candidate", "--targets", "q3", "--title", "t", "--skip-search", "built wrong", "--why", "w"))

    def test_resume_rebuilds_the_search_loop_from_its_stored_decisions(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "bad")
        self.served = "bad"
        self.R("measure", "--search")
        before_phase = self.phase()
        self.assertEqual((before_phase["phase"], len(before_phase["open"])), ("search", 4))
        self.served = "base"
        self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")
        self.served = "good"
        self.R("measure", "--search")
        before, before_phase = self.state(), self.phase()
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        st = self.state()
        for k in ("base", "workload", "subject", "runs", "from", "decisions"):
            self.assertEqual(st["search"][k], before["search"][k], k)
        self.assertEqual((st["search_n"], st["search_screened"], st["base_candidate"]), (1, True, f"{wf}_c2"))
        for n in ("1", "2"):
            self.assertEqual(st["candidates"][n]["search"], before["candidates"][n]["search"])
        self.assertEqual(st["candidates"]["2"]["selection"], "search")
        # The loop goes on where it stood: past its bar, and the city's finding still open.
        self.assertEqual(self.phase(), before_phase)
        self.assertEqual((before_phase["phase"], before_phase["waiting"]), ("search", [f"{wf}_c2"]))


class SelectionTest(SelectionBase):
    """What a run measures (concepts.md, "Selection"): `all` by default,
    `focus` for a candidate when asked and thick enough, `all` with the
    reason stored when not, and a confirm check of every question before
    the pull request when anything screened on focus was kept."""

    def test_focus_is_the_targets_holdout_stable_passes_and_a_seeded_dev_sample(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.assertEqual(self.R("measure", "--select", "focus")[0], 0)
        members = self.expected_focus(wf)
        self.assertEqual(len(members), 17)
        self.assertEqual(self.only(self.runs()[-1]), members)
        self.assertEqual(self.runs()[-1][self.runs()[-1].index("--label") + 1], f"q-{wf}-2a-f")
        # Run b answers exactly run a's questions, from state.json, with no --select.
        self.assertEqual(self.state()["pending"]["members"], members)
        self.R("measure")
        self.assertEqual(self.only(self.runs()[-1]), members)
        self.R("check")
        row = self.measurement(f"q-{wf}-2b-f")
        self.assertEqual(row["selection"], "focus")
        self.assertEqual(json.loads(row["selection_params"]),
                         {"requested": "focus", "seed": wf, "members": 17, "targets": 3, "holdout": 7,
                          "dev_sample": 7, "baseline_check": 1})
        self.assertEqual(self.measurement(f"q-{wf}-1a")["selection"], "all")
        self.assertEqual(json.loads(self.measurement(f"q-{wf}-1a")["selection_params"]),
                         {"requested": "all", "members": 40})
        # Every candidate of the run gets the same guard: only its targets differ.
        guard = set(self.expected_focus(wf, ()))
        self.assertEqual((set(members), set(self.expected_focus(wf, ("s03",)))), (guard | set(self.MISS), guard | {"s03"}))

    def test_a_check_is_judged_on_its_selections_size(self):
        """One answer with no verdict is 1 of 17 on focus: more than 5%, so the
        check is INVALID. Of the 40 in the set it would have passed."""
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.fake.verdicts[f"q-{wf}-2a-f"] = {**self.fake.default, "s25": None}
        self.R("measure", "--select", "focus"), self.R("measure"), self.R("check")
        ck = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual((ck["1"]["cases"], ck["2"]["cases"]), ("40", "17"))
        self.assertEqual((ck["2"]["unscored"], ck["2"]["verdict"], ck["2"]["failed_test"]), ("1", "INVALID", "unscored"))

    def assert_fell_back(self, wf, n, reason):
        call = self.runs()[-1]
        self.assertIsNone(self.only(call))
        self.assertEqual(call[call.index("--label") + 1], f"q-{wf}-{n}a")
        row = self.measurement(f"q-{wf}-{n}a")
        self.assertEqual(row["selection"], "all")
        self.assertEqual(json.loads(row["selection_params"])["requested"], "focus")
        self.assertEqual(json.loads(row["selection_params"])["reason"], reason)
        self.assertIn("fell back to every question", self.err)

    def test_fewer_than_three_targets_fall_back_to_all(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 2, "few_targets")
        # Run b may name focus again: the check keeps run a's selection.
        self.R("measure", "--select", "focus")
        self.assertIsNone(self.only(self.runs()[-1]))
        self.assertEqual(json.loads(self.measurement(f"q-{wf}-2b")["selection_params"])["reason"], "few_targets")

    def test_no_holdout_stable_pass_falls_back_to_all(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, **{f"s{i}": "no_match" for i in range(24, 32)}}
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 2, "no_holdout_stable_pass")

    def test_a_small_set_falls_back_to_all(self):
        self.fake.qids, self.fake.default = QIDS, {q: "match" for q in QIDS}
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": "dev"}) + "\n" for q in QIDS))
        self.baseline()
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q1,q2,q3", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 2, "small_set")

    def test_a_candidate_built_on_one_kept_on_all_falls_back_to_all(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01", "--title", "t")  # falls back: few targets
        self.R("measure", "--select", "focus"), self.R("measure"), self.R("check"), self.R("decide")
        self.R("candidate", "--targets", "s03,s04,s05", "--title", "t2")
        self.R("measure", "--select", "focus")
        self.assert_fell_back(wf, 3, "base_kept_on_all")
        # Nothing was screened on focus, so there is no confirm check: today's loop.
        self.R("measure"), self.R("check"), self.R("decide")
        self.assertEqual(self.R("pr", "--url", "https://x/pull/2")[0], 0)

    def test_focus_needs_the_baseline_check_and_no_quick(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("baseline check", self.refused("measure", "--select", "focus"))
        self.assertIn("--quick", self.refused("measure", "--select", "all", "--quick"))

    def test_refusals_within_a_check(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus")
        self.assertIn("same questions", self.refused("measure", "--select", "all"))
        self.assertIn("slices", self.refused("measure", "--slice", "half-a"))
        self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.R("decide")
        self.assertIn("--select is for a quality check", self.refused("measure", "--rerun", "--select", "all"))
        self.assertEqual(self.state()["workflow"], wf)

    def test_focus_in_a_measure_is_refused(self):
        self.baseline_of_every_question(task="measure-quality")
        self.assertIn("--select focus", self.refused("measure", "--select", "focus"))

    def test_focus_from_a_focus_base_without_the_baseline_is_refused(self):
        self.kept_on_focus()
        st = self.state()
        del st["origin"]
        (self.out / "state.json").write_text(json.dumps(st))
        self.R("candidate", "--targets", "s03,s04,s05", "--title", "t2")
        msg = self.refused("measure", "--select", "focus")
        self.assertIn("the base is", msg)
        self.assertIn("baseline check of every question", msg)

    def test_a_kept_focus_candidate_stacks_on_the_original_baseline(self):
        wf = self.kept_on_focus()
        self.R("candidate", "--targets", "s03,s04,s05", "--title", "t2")
        cid = f"{wf}_c2"
        base = {r["run_id"] for r in self.rows("opt_candidate_run__") if r["candidate_id"] == cid
                and r["role"] == "baseline"}
        self.assertEqual(base, {f"q-{wf}-1a", f"q-{wf}-1b"})
        self.R("measure", "--select", "focus")
        self.assertEqual(self.only(self.runs()[-1]), self.expected_focus(wf, ("s03", "s04", "s05")))
        self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.fake.accept_rerun = {"baseline": ["s03"], "candidate": ["s03"]}
        self.R("decide")
        for _ in range(3):
            self.R("measure", "--rerun")
        self.R("measure", "--rerun")
        self.assertIn("the published model, without any edit of this workflow run", self.err)
        rr = self.measurement(f"q-{wf}-c2r1b1")
        self.assertEqual((rr["selection"], json.loads(rr["selection_params"])), ("rerun", {"requested": "rerun", "members": 1}))
        for _ in range(2):
            self.R("measure", "--rerun")
        self.fake.accept_rc = 0
        self.R("decide")
        accept = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        bases = [pathlib.Path(accept[i + 1]).name for i, w in enumerate(accept) if w == "--baseline"]
        self.assertEqual(bases, [f"q-{wf}-1a", f"q-{wf}-1b"] + [f"q-{wf}-c2r1b{i}" for i in (1, 2, 3)])

    def test_the_confirm_check_answers_every_question_before_the_pull_request(self):
        wf = self.kept_on_focus()
        self.assertIn("confirm check", self.refused("pr", "--url", "https://x/pull/9"))
        self.assertIn("every question", self.refused("measure", "--select", "focus"))
        self.R("measure")
        call = self.runs()[-1]
        self.assertIsNone(self.only(call))
        self.assertEqual(call[call.index("--label") + 1], f"q-{wf}-3a-k")
        self.R("measure"), self.R("check")
        row = self.measurement(f"q-{wf}-3a-k")
        self.assertEqual((row["role"], row["candidate_id"], row["draft"], row["selection"]),
                         ("candidate", f"{wf}_c1", "true", "all"))
        self.assertEqual(json.loads(row["selection_params"])["confirm"], [f"{wf}_c1"])
        links = {(r["run_id"], r["role"]) for r in self.rows("opt_candidate_run__")}
        self.assertIn((f"q-{wf}-3a-k", "confirm"), links)
        ck = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual((ck["3"]["cases"], ck["3"]["role"]), ("40", "candidate"))
        self.assertEqual(self.state()["candidates"]["1"]["check"], 2)  # its own check stays the focus one
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"}, "no held-out question broke": {"ok": True}}
        self.R("decide")
        accept = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        names = lambda flag: [pathlib.Path(accept[i + 1]).name for i, w in enumerate(accept) if w == flag]  # noqa: E731
        self.assertEqual((names("--run"), names("--baseline")),
                         ([f"q-{wf}-3a-k", f"q-{wf}-3b-k"], [f"q-{wf}-1a", f"q-{wf}-1b"]))
        self.assertIn("--final", accept)
        self.assertEqual(accept[accept.index("--targets") + 1], "s00,s01,s02")
        self.assertEqual(self.state()["confirm"]["decided"], "kept")
        self.assertEqual(self.R("pr", "--url", "https://x/pull/9")[0], 0)

    def test_a_run_of_an_undecided_confirm_check_cannot_be_voided(self):
        """R decide reads the confirm check's runs: voiding one before the
        decision left the decision reading a run that must not count."""
        wf = self.kept_on_focus()
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertIn("the confirm check 3", self.refused("void", "--run", f"q-{wf}-3a-k", "--why", "x"))
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +1"}, "no held-out question broke": {"ok": True}}
        self.R("decide")
        self.assertEqual(self.R("void", "--run", f"q-{wf}-3a-k", "--why", "x")[0], 0)

    def test_a_candidate_after_the_confirm_check_started_runs_it_again(self):
        wf = self.kept_on_focus()
        self.R("measure")  # run a of the confirm check
        self.assertEqual(self.R("candidate", "--targets", "s03,s04,s05", "--title", "t2")[0], 0, self.err)
        self.assertIn("runs again, on every question", self.err)
        st = self.state()
        self.assertIsNone(st.get("pending"))
        self.assertIsNone(st.get("confirm"))
        self.assertEqual(st["candidates"]["2"]["last"], "open")
        ck = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual((ck["3"]["verdict"], ck["3"]["failed_test"]), ("INVALID", "abandoned"))
        self.R("reject", "--reason", "other")
        # Candidate 1 is still kept, so its confirm check is due again.
        self.assertIn("confirm check", self.refused("pr", "--url", "https://x/pull/9"))
        self.R("measure")
        self.assertEqual(self.runs()[-1][self.runs()[-1].index("--label") + 1], f"q-{wf}-4a-k")

    def test_a_holdout_drop_at_the_confirm_check_rejects_every_kept_edit(self):
        wf = self.kept_on_focus()
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 1
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +3"},
                                  "no held-out question broke": {"ok": False, "detail": "holdout regressed: s07 (2 of 2 ...)"}}
        self.R("decide")
        events = {(r["candidate_id"], r["event"]): r for r in self.rows("opt_candidate_event__")}
        self.assertEqual(events[(f"{wf}_c1", "dropped")]["reason"], "no_held_out_question_broke")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        self.assertIn("no candidate is kept", self.refused("pr", "--url", "https://x/pull/9"))

    # The outside review of 2026-12-14, P1-1: a held-out question that passed 2 of 2 before and failed 2 of 2
    # with the edits left the holdout rule unread (a stable pass needs three base tries), and the confirm
    # check said kept. It is undecided now, and R reruns the question on the base to settle it.
    UNREAD = {"score rises": {"ok": True, "detail": "net +1"},
              "no held-out question broke": {"ok": None, "detail": "undecided: too few base tries: s07"}}

    def confirm_measured(self, short=None):
        wf = self.kept_on_focus()
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rules = dict(self.UNREAD)
        self.fake.accept_extra = {"heldOutShort": {"s07": 1} if short is None else short}
        return wf

    def serving(self):
        """R can serve each model itself: every serve is recorded, and the checks of the served model pass."""
        from unittest import mock
        served = []
        patches = [mock.patch.object(record, "serve_as", lambda a, st, side, who, tree: served.append(side) or True),
                   mock.patch.object(record, "served_guards", lambda a, st, role: None),
                   mock.patch.object(record, "wait_for_index", lambda a, st: None)]
        for x in patches:
            x.start()
            self.addCleanup(x.stop)
        return served

    def test_an_unread_holdout_at_the_confirm_check_reruns_it_on_the_base_and_then_decides(self):
        wf = self.confirm_measured()
        served = self.serving()
        # The third base try passes: a stable pass that broke. Accept says so once it reads the rerun.
        def third_try_passed():
            self.fake.accept_rc = 1
            self.fake.accept_rules = {**self.UNREAD, "no held-out question broke": {"ok": False, "detail": "s07"}}
            self.fake.accept_extra = {}
        self.fake.after_run = third_try_passed
        self.R("decide")
        rerun = self.runs()[-1]
        self.assertEqual((rerun[rerun.index("--label") + 1], self.only(rerun)), (f"q-{wf}-k3r1b1", ["s07"]))
        # The base is served for the rerun, then the kept edits again.
        self.assertEqual(served, ["baseline", "candidate"])
        row = self.measurement(f"q-{wf}-k3r1b1")
        self.assertEqual((row["role"], row["candidate_id"], row["selection"], row["rerun"], row["full"]),
                         ("baseline", "", "rerun", "1", "false"))
        self.assertEqual(json.loads(row["selection_params"])["confirm_check"], 3)
        accept = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        bases = [pathlib.Path(accept[i + 1]).name for i, w in enumerate(accept) if w == "--baseline"]
        self.assertEqual(bases, [f"q-{wf}-1a", f"q-{wf}-1b", f"q-{wf}-k3r1b1"])
        self.assertEqual((self.state()["confirm"]["decided"], self.state()["candidates"]["1"]["last"]),
                         ("dropped", "dropped"))
        # Held-out questions are counted, never shown: the line names no answer.
        self.assertIn("rerunning 1 held-out question(s) on the model before the edits, round 1 of 2", self.err)

    def test_a_confirm_rerun_the_server_reloaded_under_is_set_aside_and_the_kept_edits_served_again(self):
        """A reload while a candidate's rerun ran stopped it, but one while a confirm check's own rerun ran did
        not: its result was recorded and read as the base's evidence. The confirm reruns now go through the same
        check, and the kept edits are served again after the refusal."""
        wf = self.confirm_measured()
        served = self.serving()
        with mock.patch.object(record, "moved_during", lambda a, st, mark=None: f"the server loaded {TARGET} again while it ran"):
            msg = self.refused("decide")
        self.assertIn(f"q-{wf}-k3r1b1 is not recorded: the server loaded {TARGET} again while it ran", msg)
        self.assertEqual(served, ["baseline", "candidate"])
        self.assertTrue((self.work / "set-aside" / f"q-{wf}-k3r1b1-1" / "run.json").is_file())
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-k3r1b1"])
        self.assertFalse((self.state().get("confirm") or {}).get("reruns"))
        # Decided again with the server still: the round runs again under the same label, and is counted.
        self.R("decide")
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-k3r1b1"])

    def test_a_confirm_rerun_while_kept_edits_are_owed_measures_the_base_it_is_labelled(self):
        """A repair could not serve the kept edits again, so R owed them. The confirm check's reruns then served
        the base, and the guard before the rerun paid the debt by serving the kept edits over it: the rerun
        recorded as "on the model before the edits" measured the edits. Now R decide serves the owed model
        when it starts, and the guard only refuses."""
        wf = self.confirm_measured()
        idx = mock.patch.object(record, "wait_for_index", lambda a, st: None)
        idx.start()
        self.addCleanup(idx.stop)
        served, at_run = [], []
        ok = [False]

        def serve_as(a, st, side, who, tree):
            if ok[0]:
                served.append(side)
            return ok[0]
        patch = mock.patch.object(record, "serve_as", serve_as)
        patch.start()
        self.addCleanup(patch.stop)
        st = record.State.load(self.out)
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            record.put_kept_back(argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None),
                                 st, st.cands()["1"])  # the kept edits could not be served again
        ok[0] = True
        self.fake.after_run = lambda: at_run.append(served[-1])
        self.R("decide")
        self.assertEqual(served[:3], ["candidate", "baseline", "candidate"])
        self.assertEqual(at_run[0], "baseline", "the rerun on the base measured the base")
        self.assertEqual(self.measurement(f"q-{wf}-k3r1b1")["role"], "baseline")

    def test_a_confirm_rerun_set_aside_twice_is_refused_not_paid_again(self):
        wf = self.confirm_measured()
        self.serving()
        aside = self.work / "set-aside"
        for k in (1, 2):
            (aside / f"q-{wf}-k3r1b1-{k}").mkdir(parents=True)
            (aside / f"q-{wf}-k3r1b1-{k}" / record.MOVED_MARK).write_text("the server loaded again\n")
        before = len(self.runs())
        msg = self.refused("decide")
        self.assertIn(f"q-{wf}-k3r1b1 was set aside 2 times", msg)
        self.assertEqual(len(self.runs()), before, "nothing is paid for")

    def test_a_base_try_that_fails_shows_it_never_always_passed_and_the_edits_are_kept(self):
        self.confirm_measured()
        self.serving()
        def third_try_failed():
            self.fake.accept_rules = {**self.UNREAD, "no held-out question broke": {"ok": True}}
            self.fake.accept_extra = {}
        self.fake.after_run = third_try_failed
        self.R("decide")
        self.assertEqual(self.state()["confirm"]["decided"], "kept")
        self.assertNotIn("undecided", self.state()["confirm"])

    def test_still_unread_after_the_rerun_rounds_it_is_undecided_and_no_pull_request_carries_it(self):
        wf = self.confirm_measured()
        self.serving()
        before = len(self.runs())
        self.assertEqual(self.R("decide")[0], 0)
        # Two rounds of reruns, the existing limit (decide_rules.MAX_RERUN_ROUNDS), and no third.
        labels = [c[c.index("--label") + 1] for c in self.runs()[before:]]
        self.assertEqual(labels, [f"q-{wf}-k3r1b1", f"q-{wf}-k3r2b1"])
        cf = self.state()["confirm"]
        self.assertEqual((cf["decided"], cf["undecided"]["reason"], cf["rounds"], cf["reruns"]),
                         (None, "held_out_short", 2, labels))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        self.assertIn("confirm check 3: undecided: a held-out question that passed every try before failed with "
                      "the edits and had too few tries before to say it always passed", self.err)
        self.assertIn("are neither confirmed nor dropped, and nothing goes in a pull request on this check. Next: "
                      "the 2 rounds of reruns are used", self.err)
        events = [(r["candidate_id"], r["event"]) for r in self.rows("opt_candidate_event__")]
        self.assertNotIn((f"{wf}_c1", "dropped"), events)
        self.assertIn("confirm check", self.refused("pr", "--url", "https://x/pull/9"))
        # Deciding again runs nothing more and says the same.
        self.R("decide")
        self.assertEqual(len(self.runs()), before + 2)
        # R show and R end say the kept edits are not confirmed, where they said "open a pull request".
        waits = json.loads(self.R("show", "--json")[1])["waiting_for"]
        self.assertTrue(waits[0].startswith(f"The kept edits ({wf}_c1) are not confirmed: confirm check 3 is "
                                            f"undecided"), waits)
        self.R("end")
        self.assertIn("No pull request carries them until a confirm check keeps them: report them as not "
                      "confirmed.", self.err)
        self.assertNotIn("open one and run R pr", self.err)

    def test_a_resume_keeps_the_reruns_a_confirm_check_already_paid_for(self):
        """The reruns a confirm check ran on its base are measurements that name the check (confirm_reruns).
        A resume reads them back with their rounds, so R decide pays for no round a second time."""
        wf = self.kept_on_focus()
        later = (record_io.utcnow() + datetime.timedelta(hours=1)).isoformat(timespec="seconds")
        for side in "ab":  # a run says when it started, which the fake leaves out: after the keep
            self.fake.run_meta[f"q-{wf}-3{side}-k"] = {"started": later}
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rules = dict(self.UNREAD)
        self.fake.accept_extra = {"heldOutShort": {"s07": 1}}
        self.serving()
        before = len(self.runs())
        decided_at = record_io.utcnow() + datetime.timedelta(hours=2)  # R decide runs after the check's runs started
        record_io.utcnow = lambda: decided_at
        self.R("decide")
        labels = [f"q-{wf}-k3r1b1", f"q-{wf}-k3r2b1"]
        cf = self.state()["confirm"]
        self.assertEqual((cf["decided"], cf["rounds"], cf["reruns"]), (None, 2, labels))
        left = cf["undecided"]
        said = self.R("show")[1]
        self.assertIn("are not confirmed: confirm check 3 is undecided", said)
        self.resume()
        cf = self.state()["confirm"]
        self.assertEqual((cf["check"], cf["decided"], cf["rounds"], cf["reruns"]), (3, None, 2, labels))
        # The undecided check is a stored decision (one for each kept edit), so the resume reads it and
        # R show says "not confirmed" at once, before R decide runs again.
        self.assertEqual(cf.get("undecided"), left)
        self.assertEqual(self.R("show")[1], said)
        stored = [d for d in self.rows("opt_decision__") if d["rule"] == "confirm_check"]
        self.assertEqual({(d["candidate_id"], d["result"], d["reason"]) for d in stored},
                         {(f"{wf}_c1", "undecided", "held_out_short")})
        # Deciding again reads both reruns beside the baseline check, and runs nothing more.
        self.R("decide")
        self.assertEqual(len(self.runs()), before + 2)
        accept = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        bases = [pathlib.Path(accept[i + 1]).name for i, w in enumerate(accept) if w == "--baseline"]
        self.assertEqual(bases, [f"q-{wf}-1a", f"q-{wf}-1b", *labels])
        self.assertEqual(self.state()["confirm"]["undecided"]["reason"], "held_out_short")

    def test_a_resume_after_one_round_of_a_confirm_checks_reruns_goes_on_to_the_second(self):
        wf = self.kept_on_focus()
        later = (record_io.utcnow() + datetime.timedelta(hours=1)).isoformat(timespec="seconds")
        for side in "ab":
            self.fake.run_meta[f"q-{wf}-3{side}-k"] = {"started": later}
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rules = dict(self.UNREAD)
        self.fake.accept_extra = {"heldOutShort": {"s07": 1}}
        self.serving()
        world, real = self.fake, record.call

        def call(words, env_file, capture=False):
            got = world(words, env_file, capture)
            if words[:2] == ["EVAL", "run"] and words[words.index("--label") + 1].endswith("k3r2b1"):
                run = pathlib.Path(words[words.index("--out") + 1]) / "run.json"
                run.write_text(json.dumps({**json.loads(run.read_text()), "status": "incomplete"}))
            return got
        record.call = call
        self.assertIn("a rerun for confirm check 3 stopped", self.refused("decide"))
        record.call = real
        self.assertEqual((self.state()["confirm"]["rounds"], self.state()["confirm"]["reruns"]), (1, [f"q-{wf}-k3r1b1"]))
        self.resume()
        self.serving()
        cf = self.state()["confirm"]
        self.assertEqual((cf["rounds"], cf["reruns"]), (1, [f"q-{wf}-k3r1b1"]))
        before = len(self.runs())
        self.R("decide")
        # Round two again, under a new name: round one is not run a second time, and there is no third.
        labels = [c[c.index("--label") + 1] for c in self.runs()[before:]]
        self.assertEqual(labels, [f"q-{wf}-k3r2b1-2"])
        self.assertEqual(self.state()["confirm"]["rounds"], 2)

    def test_when_r_cannot_serve_the_base_nothing_is_rerun_and_it_is_undecided(self):
        self.confirm_measured()
        before = len(self.runs())
        self.R("decide")
        self.assertEqual(len(self.runs()), before)
        self.assertEqual((self.state()["confirm"]["decided"], self.state()["confirm"]["undecided"]["reason"]),
                         (None, "held_out_short"))
        self.assertIn("R could not serve each model itself here, so the reruns that would settle it were not run",
                      self.err)

    def test_no_auto_names_the_reruns_and_runs_none(self):
        self.confirm_measured()
        self.serving()
        before = len(self.runs())
        self.R("decide", "--no-auto")
        self.assertEqual(len(self.runs()), before)
        self.assertIn("R decide again without --no-auto runs the reruns that would settle it", self.err)

    def test_an_unread_score_or_a_doubted_golden_is_undecided_with_no_rerun(self):
        self.confirm_measured(short={})
        self.serving()
        self.fake.accept_rules = {"score rises": {"ok": None, "detail": "hinges on a doubted golden"},
                                  "no held-out question broke": {"ok": True}}
        self.fake.accept_extra = {"doubtedGoldens": ["s03"], "haltWhy": "net would be above 0 without s03"}
        before = len(self.runs())
        self.R("decide")
        self.assertEqual(len(self.runs()), before)
        self.assertEqual(self.state()["confirm"]["undecided"]["reason"], "doubted_golden")
        self.assertIn("a person repairs the doubted golden (R repair), then R decide again", self.err)

    def test_an_invalid_confirm_check_decides_nothing_and_is_measured_again(self):
        wf = self.kept_on_focus()
        self.fake.doubted[f"q-{wf}-3a-k"] = ["s05", "s06", "s07"]
        for side in "ab":
            self.fake.verdicts[f"q-{wf}-3{side}-k"] = {**self.fake.default, "s05": "no_match", "s06": "no_match",
                                                       "s07": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertIn("INVALID", self.refused("decide"))
        self.R("measure")
        call = self.runs()[-1]
        self.assertEqual(call[call.index("--label") + 1], f"q-{wf}-4a-k")

    def test_resume_rebuilds_a_half_measured_focus_check_from_stored_rows(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01,s02", "--title", "t")
        self.R("measure", "--select", "focus")
        members = self.state()["pending"]["members"]
        stored = self.tmp / "stored"
        shutil.copytree(self.out, stored)
        shutil.rmtree(self.work / "runs" / f"q-{wf}-2a-f")
        shutil.rmtree(self.out)
        self.R("begin", "--resume", wf, "--target", TARGET, "--rows", str(stored))
        p = self.state()["pending"]
        self.assertEqual((p["selection"], p["members"]), ("focus", members))
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["s00", "s01", "s02"])  # from the stored rows
        self.R("measure")
        self.assertEqual(self.only(self.runs()[-1]), members)
        self.assertEqual(self.runs()[-1][self.runs()[-1].index("--label") + 1], f"q-{wf}-2b-f")
        self.R("check")
        ck = {r["check_n"]: r for r in self.rows("opt_check__")}
        self.assertEqual(ck["2"]["cases"], "17")

    def test_resume_knows_a_kept_focus_edit_needs_its_confirm_check(self):
        wf = self.kept_on_focus()
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        st = self.state()
        self.assertEqual((st["origin"]["check"], st["focus_used"], st["candidates"]["1"]["selection"]), (1, True, "focus"))
        self.assertIn("confirm check", self.refused("pr", "--url", "https://x/pull/9"))
        self.R("measure")
        self.assertEqual(self.runs()[-1][self.runs()[-1].index("--label") + 1], f"q-{wf}-3a-k")


class RepairWordsTest(unittest.TestCase):
    def test_each_repair_says_what_it_decided_and_what_waits(self):
        # Paid run 5: after the repair agent changed orders-per-customer's golden, R show still said c3 was
        # "held for repair" it.
        st = record.State({"repairs": [{"qid": "k", "changed": "key"}, {"qid": "r", "changed": "rubric"},
                                       {"qid": "w", "changed": "question"}, {"qid": "c", "changed": "cleared"}],
                           "repaired": ["k", "r", "w", "o"], "held": ["h"]})
        said = {q: record.repair_words(st, q) for q in ("k", "r", "w", "c", "o", "h", "n")}
        self.assertEqual(said["k"], "repaired (its golden changed): waiting for a person's review (R review "
                                    "--accept or --reject, in a review-set run)")
        self.assertEqual(said["r"], "repaired (its rubric changed): waiting for a person's review (R review "
                                    "--accept or --reject, in a review-set run)")
        self.assertEqual(said["w"], "repaired (the question was reworded): waiting for a person's review (R review "
                                    "--accept or --reject, in a review-set run)")
        self.assertEqual(said["c"], "the doubt was cleared: the golden stands, and nothing waits")
        # A run resumed from its rows keeps which questions were repaired, not how.
        self.assertEqual(said["o"], "repaired: waiting for a person's review (R review --accept or --reject, in a "
                                    "review-set run)")
        self.assertEqual(said["h"], "held for a person, not scored until a person decides it (the run ends "
                                    "incomplete)")
        self.assertEqual(said["n"], "waiting for the repair agent")


class HeldOutFailuresTest(unittest.TestCase):
    """After a check, the held-out questions that failed are counted, and nothing else is said of them."""

    def test_a_failing_holdout_is_counted_and_its_patterns_are_not_shown(self):
        """A failed question's patterns, or the working questions that share them, can say which it is."""
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        rows = [{"qid": "d-a", "split": "dev", "family": "fa", "patterns": ["rank", "season"],
                 "question": "q a", "golden": {"value": 1}},
                {"qid": "h-x", "split": "holdout", "family": "fx", "patterns": ["rank", "threshold"],
                 "question": "SECRET-Q", "golden": {"value": "SECRET-KEY", "rubric": "SECRET-RUBRIC"}},
                {"qid": "h-y", "split": "holdout", "family": "fy", "patterns": ["season"]}]
        (d / "cases.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            n = record.held_out_failures(d, [{"h-x": "no_match", "h-y": "match", "d-a": "no_match"},
                                             {"h-x": "match", "h-y": "match"}])
        self.assertEqual(n, 1)
        self.assertEqual(err.getvalue(), "# 1 held out failed: counted, never named or diagnosed. What the loop can "
                                         "learn from is the set audit's list of patterns no working question has "
                                         "(reference/sizing-a-set.md)\n")
        with contextlib.redirect_stderr(io.StringIO()) as none:
            self.assertEqual(record.held_out_failures(d, [{"h-x": "match", "d-a": "no_match"}]), 0)
        self.assertEqual(none.getvalue(), "")


class RouteUnstableTest(unittest.TestCase):
    """Each question that changed result between two runs goes to one owner."""

    def test_each_case_goes_to_its_owner(self):
        flips = [{"qid": "k", "split": "dev", "class": "golden_wrong", "dimension": "grain"},
                 {"qid": "j", "split": "dev", "class": "answerer_slip", "dimension": "other"},
                 {"qid": "m", "split": "dev", "class": "answerer_slip", "dimension": "population"},
                 {"qid": "s", "split": "dev", "class": "answerer_slip", "dimension": "rounding"},
                 {"qid": "held-1", "split": "holdout", "class": "golden_wrong", "dimension": "grain"},
                 {"qid": "held-2", "split": "test", "class": "answerer_slip", "dimension": "grain"},
                 {"qid": "r", "split": "dev", "class": "run_failed", "dimension": ""},
                 {"qid": "o", "split": "dev", "class": "question_or_rubric", "dimension": "period"}]
        lines = record.route_unstable(flips, {"j"})
        got = {line.split()[2].rstrip(":"): line for line in lines}
        self.assertEqual(lines[-1], "# unstable: 2 held out, never diagnosed and never named")
        self.assertNotIn("held-", "".join(lines))
        self.assertIn("Start the repair agent", got["k"])
        self.assertIn("graded inconsistently", got["j"])
        # A slip is the model's first: the answer changed between tries (eval-diagnose, "A question unstable
        # across tries"). The class names where to look, and diagnose's owner decides.
        self.assertEqual(got["m"], "# unstable m: the answerer ignored what the model says (population), "
                                   "owner model. Diagnose both runs (diagnose --both-arms); the owner "
                                   "diagnose finds decides whether it is a target")
        self.assertIn("owner model", got["s"])
        self.assertIn("owner dataset", got["k"])
        self.assertIn("R check --recover answers it again", got["r"])
        # An open question is the set's, never re-routed to the model.
        self.assertIn("owner dataset", got["o"])
        self.assertNotIn("model leaves", got["o"])


class SelectionHistoryTest(SelectionBase):
    """The history model's selection numbers, through a real Publisher, on the rows R wrote."""

    def sql(self, name: str, select: str) -> list[dict]:
        """The fields `select` (comma-separated) of source `name`, one row each."""
        return self.model(f"run: {name} -> {{ select: {select} }}")

    def test_the_recently_asked_headline_is_holdout_and_test_only(self):
        wf = self.baseline_of_every_question(task="measure-quality")
        now = record_io.utcnow()
        at = lambda days: (now - datetime.timedelta(days=days)).isoformat(timespec="seconds")  # noqa: E731
        ask = lambda q, n, users, days=1: {"target": TARGET, "qid": q, "sample_id": "s1", "workflow_run_id": wf,  # noqa: E731
                                           "asks": n, "users": users, "first_seen": at(days + 1), "last_seen": at(days)}
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "case_ask", "manual", [
                ask("s24", 3, 2),  # holdout, failed run b: not passed
                ask("s25", 2, 1), ask("s32", 1, 1),  # holdout and test, passed both runs
                ask("s05", 4, 3),  # dev: in the all-splits figure only
                ask("s33", 9, 9, days=20)])  # asked before the window
            record_io.write(self.out, "log_sample", "manual", [{
                "sample_id": "s1", "workflow_run_id": wf, "target": TARGET, "log_kind": "questions",
                "question_source": "logs", "window_start": at(7), "window_end": at(0), "asks": 20}])
        (row,) = self.model("run: recently_asked -> by_check")
        self.assertEqual((row["n"], row["passed"], row["all_n"], row["all_passed"], row["test_n"], row["test_passed"]),
                         (3, 2, 4, 3, 1, 1))
        low, high = record.wilson(2, 3)
        self.assertAlmostEqual(row["low"], low)
        self.assertAlmostEqual(row["high"], high)
        self.assertAlmostEqual(row["share_of_window_asks"], (3 + 2 + 1) / 20)
        self.assertAlmostEqual(row["users_rate"], 2 / 4)  # s25 and s32's people, of every holdout and test asker
        self.assertEqual(row["window_days"], 7)

    def test_with_no_asks_the_view_has_no_headline(self):
        self.baseline_of_every_question(task="measure-quality")
        (row,) = self.sql("recently_asked", "n, window_asks")
        self.assertEqual((row["n"], row["window_asks"]), (0, None))

    def test_an_old_row_with_no_selection_reads_as_all(self):
        wf = self.baseline_of_every_question(task="measure-quality")
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "measurement", "old", [{"run_id": "old-run", "workflow_run_id": wf, "target": TARGET,
                                                          "kind": "quality"}])
        got = {r["run_id"]: r["selection"] for r in self.sql("measurement_totals", "run_id, selection")}
        self.assertEqual((got["old-run"], got[f"q-{wf}-1a"]), ("all", "all"))

    def test_a_fallback_reads_back_in_words(self):
        wf = self.baseline_of_every_question()
        self.R("candidate", "--targets", "s00,s01", "--title", "t")
        self.R("measure", "--select", "focus")
        got = {r["run_id"]: r for r in self.sql("measurement_totals", "run_id, selection, selection_requested, "
                                                "selection_reason, selection_members")}
        self.assertEqual({k: v for k, v in got[f"q-{wf}-2a"].items() if k != "run_id"},
                         {"selection": "all", "selection_requested": "focus", "selection_reason": "few_targets",
                          "selection_members": 40})
        self.assertEqual((got[f"q-{wf}-1a"]["selection_requested"], got[f"q-{wf}-1a"]["selection_reason"]), ("all", None))

    def test_a_candidates_effect_is_right_of_every_question_asked(self):
        # The baseline's run a has an unsure answer (q2): its effect is still out of every question asked,
        # not of the 9 decided ("10.5 of 14 right" on a set of 15 in the second paid run).
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        qids = [json.loads(x)["qid"] for x in (self.set / "cases.jsonl").read_text().splitlines() if x.strip()]
        self.fake.verdicts = {}
        self.fake.default = {**{q: "match" for q in qids}, "s00": "no_match", "s01": "needs_human"}
        self.baseline()
        self.R("candidate", "--targets", "s00", "--title", "t")
        self.fake.default = {q: "match" for q in qids}
        self.R("measure"), self.R("measure"), self.R("check")
        (c,) = self.sql("candidate_status", "base_a, out_of")
        self.assertEqual((c["base_a"], c["out_of"]), (len(qids) - 2, len(qids)))

    def test_a_focus_candidates_effect_counts_the_same_questions_on_both_sides(self):
        wf = self.kept_on_focus()
        cid = f"{wf}_c1"
        (c,) = self.sql("candidate_status", "base_a, cand_a, out_of, screened_on_focus, effect_from")
        # 17 focus questions: 14 passed on the baseline (the 3 targets failed), all 17 with the edit.
        self.assertEqual((c["base_a"], c["cand_a"], c["out_of"], c["screened_on_focus"], c["effect_from"]),
                         (14, 17, 17, True, "candidate"))
        self.R("measure"), self.R("measure"), self.R("check")
        (c,) = self.sql("candidate_status", "candidate_id, effect_from, effect_before, effect_before_of, effect_after, "
                                             "effect_after_of")
        self.assertEqual((c["candidate_id"], c["effect_from"], c["effect_before"], c["effect_before_of"],
                          c["effect_after"], c["effect_after_of"]), (cid, "confirm_check", 36, 40, 40, 40))  # the lower baseline try: 36
        label = {r["run_id"]: r["label"] for r in self.sql("measurement_totals", "run_id, label")}
        self.assertIn("every kept change, on every question", label[f"q-{wf}-3a-k"])
        self.assertIn("focus questions", label[f"q-{wf}-2a-f"])
        sel = {r["check_n"]: r["selection"] for r in self.sql("checks", "check_n, selection")}
        self.assertEqual(sel, {1: "all", 2: "focus", 3: "all"})  # a run's quality range reads the `all` checks
        tl = [r["label"] for r in self.sql("timeline", "label") if (r["label"] or "").startswith("Compared")]
        self.assertIn("Compared the two tries on every question, with the kept changes", tl)

    def test_the_set_page_counts_the_asks_of_each_window(self):
        wf = self.baseline_of_every_question(task="measure-quality")
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "log_sample", "manual", [{
                "sample_id": "s1", "workflow_run_id": wf, "target": TARGET, "log_kind": "questions",
                "question_source": "logs", "window_start": "2026-11-24", "window_end": "2026-12-01", "asks": 20}])
            record_io.write(self.out, "case_ask", "manual", [
                {"target": TARGET, "qid": q, "sample_id": "s1", "workflow_run_id": wf, "asks": n, "users": 1}
                for q, n in (("s01", 3), ("s30", 4))])
        (w,) = self.sql("log_samples", "sample_id, stored_questions_asked, stored_asks")
        self.assertEqual((w["stored_questions_asked"], w["stored_asks"]), (2, 7))


class StepsTest(Base):
    def test_two_runs_diagnosed_with_one_issue_id_keep_both_issues(self):
        # A script names its issue the same in every run: the stored id is the run's, the reader's the diagnosis's.
        self.baseline()
        wf = self.state()["workflow"]
        for side in ("1a", "1b"):
            self.R("exec", "--", "EVAL", "diagnose", "--set", str(self.set), "--run", f"q-{wf}-{side}")
        issues = record_io.read_rows(self.out, "issue")
        self.assertEqual(sorted(i["run_id"] for i in issues), [f"q-{wf}-1a", f"q-{wf}-1b"])
        self.assertEqual(len({i["finding_id"] for i in issues}), 2)
        got = record.issue_rows(type("A", (), {"out": self.out, "set_dir": self.set})())
        self.assertEqual(len({r["issue_id"] for r in got}), 1, got)
        self.assertEqual(len(got), 4)

    def test_exec_diagnose_records_issues_and_exit_codes(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("exec", "--", "EVAL", "diagnose", "--set", str(self.set), "--run", f"q-{wf}-1a")
        # One `issue` row a Finding of the diagnose agent, and a finding_item row for each question it names.
        (issue,) = record_io.read_rows(self.out, "issue")
        self.assertEqual(issue["code"], "MISSING")
        # Both questions are items of that one issue, once each.
        self.assertEqual(sorted((r["qid"], r["finding_id"]) for r in record_io.read_rows(self.out, "finding_item")),
                         [("q1", issue["finding_id"]), ("q2", issue["finding_id"])])
        self.fake.rc_for["false"] = 2
        self.assertEqual(self.R("exec", "--", "false")[0], 2)
        ended = [r for r in self.rows("opt_step__") if r["event"] == "ended"]
        self.assertEqual(ended[-1]["reason"], "exit 2")
        self.fake.rc_for["slow"] = 3
        seq = self.state()["seq"]
        self.assertEqual(self.R("exec", "--", "slow")[0], 3)
        self.assertNotIn(f"opt_workflow_event__st_{wf}_{seq}_e", self.tables())

    def test_a_diagnosis_named_by_its_label_is_stored(self):
        # A diagnosis is paid for: named by --label (an equals sign or not) it was stored nowhere, silently.
        self.baseline(task="measure-quality")
        run = f"q-{self.state()['workflow']}-1a"
        for flag in (["--label", run], [f"--label={run}"]):
            with self.subTest(flag=flag):
                for f in self.out.glob("opt_finding*"):
                    f.unlink()
                self.assertEqual(self.R("exec", "--", "EVAL", "diagnose", *flag)[0], 0)
                # The call is given the folder R stores from, and the set.
                self.assertEqual(self.fake.calls[-1], ["EVAL", "diagnose", "--set", str(self.set), "--run",
                                                       str(self.work / "runs" / run)])
                self.assertEqual({i["run_id"] for i in record_io.read_rows(self.out, "issue")}, {run})

    def test_a_diagnosis_of_no_run_r_knows_is_refused_before_the_call(self):
        self.baseline(task="measure-quality")
        self.fake.calls.clear()
        for flag, said in (([], "this diagnose names no run"), (["--label", "nope"], "there is no run nope in"),
                           (["--run", "nope"], "there is no run nope in")):
            with self.subTest(flag=flag):
                msg = self.refused("exec", "--", "EVAL", "diagnose", *flag)
                self.assertIn(said, msg)
                self.assertIn(f"R exec -- EVAL diagnose --set {self.set} --run <a run's name", msg)
        self.assertEqual(self.fake.calls, [])

    def test_a_diagnosis_of_another_set_or_another_workflows_run_is_refused_before_the_call(self):
        self.baseline(task="measure-quality")
        run = f"q-{self.state()['workflow']}-1a"
        other = self.tmp / "other-set"
        other.mkdir()
        self.fake.calls.clear()
        for words in (["--set", str(other), "--run", run], ["--set", str(self.set), f"--set={other}", "--run", run]):
            with self.subTest(words=words):
                self.assertIn("is not this workflow's set", self.refused("exec", "--", "EVAL", "diagnose", *words))
        self.R("end")
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--new")
        self.assertIn(f"{run} is a run of another workflow", self.refused("exec", "--", "EVAL", "diagnose", "--run", run))
        self.assertEqual(self.fake.calls, [])

    def goldens(self, **status):
        """The set, every golden verified but the ones named."""
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"{q}?", "split": "holdout" if q == "q9" else "dev",
             "golden": {"kind": "scalar", "authority": "data", "value": {"n": 1},
                        "status": status.get(q, "verified")}}) + "\n" for q in QIDS))

    def counted(self):
        """The newest check's numbers, wherever a person reads them."""
        self.R("end")
        ck = self.rows("opt_check__")[-1]
        run = next(r for r in self.rows("opt_workflow__") if r["quality_out_of"])
        run = [run[k] for k in ("quality_low", "quality_high", "quality_right_every", "quality_out_of")]
        (whole,) = self.model(
            "run: quality_verdicts -> { aggregate: n is v.count(), passes is v.count() { where: v.outcome_now = 'pass' } }")
        return ({k: ck[k] for k in ("cases", "no_golden", "unscored", "passed_a", "passed_b")}, run,
                (whole["passes"], whole["n"]),
                [r["detail"] for r in self.model("run: timeline -> { select: seq, what, detail }") if r["what"] == "check"],
                {(r["side"], r["passed"], r["scored"]) for r in self.rows("opt_check_try_split__") if r["split"] == "all"})

    def test_a_golden_sent_to_review_after_the_answers_leaves_both_the_right_answers_and_the_total(self):
        # The app said "10 and 10 of 9 right": the check took the question out of the total alone.
        self.goldens()
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.R("measure")
        self.goldens(q1="needs_review")
        self.assertEqual(self.R("check")[0], 0)
        self.assertIn("run a: all 9 of 9 right", self.R("show")[1])
        ck, run, whole, said, splits = self.counted()
        self.assertEqual(ck, {"cases": "10", "no_golden": "1", "unscored": "0", "passed_a": "9", "passed_b": "9"})
        self.assertEqual(run, ["9", "9", "9", "9"])
        self.assertEqual(whole, (18, 18))   # the quality page, over both tries
        self.assertEqual(said, ["9 and 9 of 9 right, 1 question left out"])
        self.assertEqual(splits, {("a", "9", "9"), ("b", "9", "9")})

    def test_a_golden_in_review_while_one_try_was_scored_leaves_both_tries(self):
        # Verified again before the check, it was still in the first try's right answers: "10 and 9 of 9".
        for sent, total in ((["q1"], "9"), (QIDS, "0")):
            with self.subTest(sent=len(sent)):
                self.goldens()
                self.R("begin", "--task", "measure-quality", "--target", TARGET, "--new")
                self.R("measure")
                self.fake.after_run = lambda: self.goldens(**{q: "needs_review" for q in sent})
                self.R("measure")
                self.fake.after_run = None
                self.goldens()
                self.R("check")
                wf = self.state()["workflow"]   # both runs may begin in one second, so the last row can be either's
                (ck,) = [r for r in self.rows("opt_check__") if r["workflow_run_id"] == wf]
                self.assertEqual((ck["no_golden"], ck["passed_a"], ck["passed_b"]), (str(len(sent)), total, total))
                self.R("end")

    def test_a_question_out_of_the_total_hides_no_other_that_nothing_scored(self):
        self.goldens()
        self.fake.default = {**self.fake.default, "q2": None}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.R("measure")
        self.goldens(q1="needs_review")
        self.R("check")
        ck = self.rows("opt_check__")[-1]
        self.assertEqual((ck["no_golden"], ck["unscored"], ck["passed_a"]), ("1", "1", "8"))

    def test_a_golden_verified_after_the_answers_is_in_the_total_and_unscored(self):
        self.goldens(q1="needs_review")
        self.fake.qids = [q for q in QIDS if q != "q1"]   # a run asks no question whose golden cannot be scored
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.R("measure")
        self.goldens()
        self.R("check")
        ck = self.rows("opt_check__")[-1]
        self.assertEqual({k: ck[k] for k in ("cases", "no_golden", "unscored", "passed_a", "passed_b")},
                         {"cases": "10", "no_golden": "0", "unscored": "1", "passed_a": "9", "passed_b": "9"})

    def test_a_check_given_up_or_of_one_try_counts_the_same_way(self):
        self.goldens(q1="needs_review")
        self.fake.qids = [q for q in QIDS if q != "q1"]   # a run asks no question whose golden cannot be scored
        for words in (["measure", "--quick"], ["check", "--abandon"]):
            with self.subTest(words=words):
                self.R("begin", "--task", "measure-quality", "--target", TARGET, "--new")
                if words[0] == "check":
                    self.R("measure")
                self.R(*words)
                wf = self.state()["workflow"]
                (ck,) = [r for r in self.rows("opt_check__") if r["workflow_run_id"] == wf]
                self.assertEqual((ck["cases"], ck["no_golden"], ck["passed_a"]), ("10", "1", "9"))
                self.R("end")

    def test_r_show_of_a_measure_quality_run_names_its_check_and_gives_the_causes(self):
        # A plain measurement has no role and no base check: it read "check 1 ():" and "failure clusters of check
        # None", with no cause under any.
        self.baseline(task="measure-quality")
        run = f"q-{self.state()['workflow']}-1b"
        self.R("exec", "--", "EVAL", "diagnose", "--run", run)
        said = {"i1": {"diagnosis": "The model defines no season.", "evidence": "Two answers took June."}}
        with mock.patch.object(record, "cluster_words", lambda a, labels, held: said if labels == [run] else {}):
            shown = self.R("show")[1]
        self.assertIn("\ncheck 1: VALID\n", shown)
        self.assertIn("\nfailure clusters of the runs diagnosed (diagnose):\n", shown)
        self.assertIn("    cause: The model defines no season.\n", shown)
        self.assertNotIn("check None", shown)

    def test_sample_logs_writes_to_the_workdir_by_default(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        rows = self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--since", "2026-11-24", "--until", "2026-12-01")
        pick = next(c for c in self.fake.calls if "sample_logs.py" in " ".join(c))
        self.assertEqual(pick[pick.index("--out") + 1], str(self.work / "logs"))

    def test_sample_logs_pick_then_keys(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--since", "2026-11-24", "--until", "2026-12-01",
               "--logs", str(logs))
        (ls,) = self.rows("opt_log_sample__")
        self.assertEqual((ls["asks"], ls["no_text"], ls["log_kind"], ls["window_end"]),
                         ("12", "3", "questions", "2026-12-01"))
        self.fake.rc_for["derive_keys"] = 3
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 3)
        self.assertEqual(len((self.set / "cases.jsonl").read_text().splitlines()), len(QIDS))
        del self.fake.rc_for["derive_keys"]
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 0)
        self.assertEqual(len((self.set / "cases.jsonl").read_text().splitlines()), len(QIDS) + 3)
        self.assertIn("import_cases.py", " ".join(self.fake.calls[-2]))
        self.assertIn("--stamp", self.fake.calls[-2])
        # Then the one writer of golden.status: a refusal key needs no truth
        # server to be verified, so a set from the logs scores those at once.
        self.assertIn("verify_goldens.py", " ".join(self.fake.calls[-1]))
        self.assertIn("--promote", self.fake.calls[-1])
        derive = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "derive_keys.py"]]
        self.assertNotIn("--mcp-url", derive[-1])  # no eval.toml: derive_keys keeps its default
        self.assertNotIn("--truth-url", derive[-1])

    def test_sample_logs_keys_go_on_when_the_set_holds_a_reviewed_or_repaired_key(self):
        """The importer's check runs for real here. It once knew only the file
        statuses, so a set pulled from storage holding a needs_review or
        repaired golden stopped `sample-logs keys` with exit 1."""
        import subprocess
        fake = self.fake

        def call(words, env_file, capture=False):
            if len(words) > 1 and str(words[1]).endswith("import_cases.py"):
                r = subprocess.run([str(w) for w in words], capture_output=True, text=True)
                self.import_out = r.stdout + r.stderr
                return r.returncode, r.stdout
            return fake(words, env_file, capture)
        record.call = call
        rows = [{"qid": q, "question": f"How many in {i}?", "split": "dev"} for i, q in enumerate(QIDS)]
        rows[0]["golden"] = {"kind": "scalar", "value": {"n": 1}, "status": "needs_review"}
        rows[1]["golden"] = {"kind": "scalar", "value": {"n": 2}, "status": "repaired"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in rows))
        (self.set / "set.json").write_text(json.dumps({"name": "s", "datasetVersion": "1"}))
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, q = self.tmp / "logs", self.tmp / "q.json"
        q.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(q), "--logs", str(logs), "--until", "2026-12-01")
        rc, _ = self.R("sample-logs", "keys", "--logs", str(logs))
        self.assertEqual(rc, 0, self.import_out)

    def test_new_keys_are_stored_verified_only_when_promoted(self):
        """A golden another agent confirmed is stored verified; any other
        needs review. The new cases, their goldens and their asks are stored."""
        import derive_keys
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        self.R("sample-logs", "keys", "--logs", str(logs))
        q1, q2, q3 = (derive_keys.question_id(q) for q in ("how many?", "how many in 2030?", "which is best?"))
        cases = {r["qid"]: r for r in self.rows("opt_case__")}
        self.assertEqual(set(cases), {q1, q2, q3})  # never the duplicate of q1 already in the set
        self.assertEqual({r["state"] for r in cases.values()}, {"selected"})
        goldens = {r["qid"]: r for r in self.rows("opt_golden__")}
        self.assertEqual({q: g["status"] for q, g in goldens.items()}, {q1: "needs_review", q2: "verified"})
        self.assertEqual(json.loads(goldens[q1]["value_json"]), {"n": 7})
        # Why it needs a review is stored with it: no truth model checked it.
        self.assertEqual(goldens[q1]["needs_review_because"], "unchecked")
        asks = {r["qid"]: r for r in self.rows("opt_case_ask__")}
        self.assertEqual(set(asks), {q1, q2, q3})
        self.assertEqual(asks[q1]["sample_id"], self.state()["sample_id"])
        self.assertEqual((asks[q1]["asks"], asks[q1]["users"]), ("5", "2"))

    def test_pick_stores_the_asks_of_questions_the_set_already_holds(self):
        """A covered group is asked again: its asks are stored as case_ask
        rows of this sample, groups that matched one question added up, so
        "asked in this window" is true of questions already in the set."""
        self.fake.covered = [
            {"qid": "q3", "asks": 4, "users": 2, "first_seen": "2026-11-26", "last_seen": "2026-11-29"},
            {"qid": "q3", "asks": 1, "users": 1, "first_seen": "2026-11-24", "last_seen": "2026-11-27"},
            {"qid": "q5", "asks": 2, "users": 1, "first_seen": "2026-11-28", "last_seen": "2026-11-28"}]
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        sid = self.state()["sample_id"]
        asks = {r["qid"]: r for r in self.rows(f"opt_case_ask__{sid}_cov")}
        self.assertEqual({q: (r["asks"], r["users"], r["first_seen"], r["last_seen"], r["sample_id"])
                          for q, r in asks.items()},
                         {"q3": ("5", "2", "2026-11-24", "2026-11-29", sid),
                          "q5": ("2", "1", "2026-11-28", "2026-11-28", sid)})

    def test_keys_are_stored_when_the_seal_fails_the_first_time(self):
        """A seal that fails after the cases reached <set> leaves them to
        store: the next `keys` stores them, and does not store them twice."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        def failing(words, *args, **kw):
            if len(words) > 1 and str(words[1]).endswith("import_cases.py"):
                return 1, ""
            return self.fake(words, *args, **kw)
        record.call = failing
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 1)
        self.assertEqual(self.rows("opt_case__"), [])
        record.call = self.fake
        self.assertEqual(self.R("sample-logs", "keys", "--logs", str(logs))[0], 0)
        self.assertEqual(len(self.rows("opt_case__")), 3)
        self.assertEqual(self.state()["keys_to_store"], [])

    def test_resume_keeps_the_sample_and_the_next_set_batch(self):
        """After a move to a new machine, new cases still name their log
        sample, and their batch does not reuse a stored table's name."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        self.R("sample-logs", "keys", "--logs", str(logs))
        before = self.state()
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", before["workflow"], "--rows", str(self.out), "--target", TARGET)
        after = self.state()
        self.assertEqual(after["sample_id"], before["sample_id"])
        self.assertTrue(after["tag"])  # the next set batch is named apart from the stored ones

    def test_sample_logs_keys_use_the_sets_mcp_url(self):
        # On a laptop the model's MCP is not the box's 4040: a golden deriver
        # pointed at the wrong port derives nothing.
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\n'
                                            'mcp_url = "http://127.0.0.1:5740/mcp"\n')
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--since", "2026-11-24", "--until", "2026-12-01",
               "--logs", str(logs))
        self.R("sample-logs", "keys", "--logs", str(logs))
        (derive,) = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "derive_keys.py"]]
        self.assertEqual(derive[derive.index("--mcp-url") + 1], "http://127.0.0.1:5740/mcp")

    def test_sample_logs_keys_derive_on_the_truth_model(self):
        """With a [truth] server and a truthPackage, keys are derived on the
        truth model in <target>-opt, never through the model server."""
        (self.set / "eval.toml").write_text(
            '[model]\nenvironment = "box"\npackage = "p"\nmcp_url = "http://127.0.0.1:4040/mcp"\n'
            '[truth]\nenvironment = "demo"\npublisher = "https://data.example"\n')
        (self.set / "set.json").write_text(json.dumps({"truthPackage": "p-opt", "truthModel": "truth/truth.malloy"}))
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs), "--until", "2026-12-01")
        self.R("sample-logs", "keys", "--logs", str(logs))
        (derive,) = [c for c in self.fake.calls if c[:2] == ["SCRIPT", "derive_keys.py"]]
        flag = lambda f: derive[derive.index(f) + 1]  # noqa: E731
        self.assertEqual((flag("--truth-url"), flag("--truth-environment"), flag("--truth-package"),
                          flag("--truth-model")), ("https://data.example", "demo", "p-opt", "truth/truth.malloy"))
        self.assertNotIn("--mcp-url", derive)


class ConfirmBase(Base):
    """The real promotion (verify_goldens.py --promote), with a stand-in for the confirming agent."""

    def confirming(self):
        import confirm_golden
        self.verdict, self.confirmed = "confirmed", []   # what the agent says; the question of each paid call

        def agent(item, server, files, **kw):
            self.confirmed.append(item["question"])
            return {"reply": {"verdict": self.verdict, "why": "w", "checks": [{"n": 1, "shows": "s"}]}, "error": None,
                    "ran": {1: {"query": "run: check", "rows": [{"n": 41907}], "outcome": "rows"}}, "costUsd": 0.25}
        send, query = golden_routes.SEND, confirm_golden.verify_goldens.try_query
        same = {"rows": [{"n": 41907}], "error": None, "path": None}
        for p in (mock.patch.object(confirm_golden, "ask_agent", agent),
                  mock.patch.object(golden_routes, "SEND", lambda *a: same if a[4] == "run: check" else send(*a)),
                  mock.patch.object(confirm_golden.verify_goldens, "try_query",
                                    lambda *a, **kw: (same["rows"], None) if a[-1] == "run: check" else query(*a, **kw)),
                  mock.patch.object(confirm_golden, "raw_server", lambda a, givens: (a, {}, givens)),
                  mock.patch.object(golden_routes.publisher_rest, "served_model_files", lambda *a: ({}, None))):
            p.start()
            self.addCleanup(p.stop)

    def promote(self, words):
        import verify_goldens
        qids = {words[i + 1] for i, w in enumerate(words) if w == "--qid"}
        truth = json.loads((self.set / "set.json").read_text()).get("truthPackage")
        with contextlib.redirect_stdout(sys.stderr):
            verify_goldens.verify(self.set, "http://truth" if truth else "", "e", promote=True, qids=qids,
                                  minutes=float(words[words.index("--minutes") + 1]),
                                  for_run=words[words.index("--for-run") + 1],
                                  calls=int(words[words.index("--max-calls") + 1]) if "--max-calls" in words else None)
        return 0, ""


class RoutesForKeysTest(ConfirmBase):
    """`R sample-logs keys` has the routes of the new goldens that rest on the model's definition written and
    run, and then every golden with a value confirmed. The checks and the promotion are the real ones; the
    agents and the two servers are stood in for."""

    QUERY = "run: t -> { aggregate: n is secret_measure }"

    def setUp(self):
        super().setUp()
        import verify_goldens
        (self.tmp / "model").mkdir()
        (self.tmp / "model" / "m.malloy").write_text("source: t is duckdb.table('x') extend {}\n")
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "../model"\n'
                                            'publisher = "http://model"\n')
        (self.set / "set.json").write_text(json.dumps({"name": "s", "datasetVersion": 1, "truthPackage": "truth",
                                                       "targetModelPath": "m.malloy"}))
        self.cases = [self.case("q-dev", "dev"), self.case("q-held", "holdout")]
        self.modelled, self.served = 41907, "hash-1"  # what the model's route gives; what the server serves
        self.reply = None    # the agent's reply; None: a route for every question asked
        self.asked = []

        def agent(text, **kw):
            qids = [q["qid"] for q in json.loads((kw["cwd"] / "questions.json").read_text())["questions"]]
            self.asked.append(qids)
            said = self.reply or {"questions": [{"qid": q, "routes": [{"query": self.QUERY}], "settled": [
                {"term": "how many", "field": "measure:t:secret_measure", "alsoFits": []}]} for q in qids]}
            return mock.Mock(text=json.dumps(said), cost_usd=0.5, cost_estimated_usd=0.0, error=None)

        def call(words, env_file, capture=False):
            if len(words) > 1 and str(words[1]).endswith("verify_goldens.py"):
                return self.promote(words)
            got = self.fake(words, env_file, capture)
            if words[:2] == ["SCRIPT", "derive_keys.py"] and not got[0]:
                (self.logs / "new_cases.jsonl").write_text("".join(
                    json.dumps({**c, "deriveCostUsd": 0.375}) + "\n" for c in self.cases))
            return got
        record.call = call
        path = {"query": {"sourceName": "t", "groupedBy": [], "filteredBy": [], "measures": ["secret_measure"]}}
        for p in (mock.patch.object(golden_routes, "SPAWN", agent),
                  mock.patch.object(golden_routes, "SEND", lambda *a: {"rows": [{"n": self.modelled}], "error": None,
                                                                       "path": path}),
                  mock.patch.object(golden_routes, "ENTITIES", lambda *a: {"t": {"measure:secret_measure"}}),
                  mock.patch.object(golden_routes, "MODEL_PATHS", lambda *a: ["m.malloy"]),
                  mock.patch.object(golden_routes.publisher_rest, "package_identity",
                                    lambda *a: {"sourceContentSha": self.served} if self.served else {}),
                  mock.patch.object(verify_goldens, "try_query", lambda *a, **kw: ([{"n": 41907}], None))):
            p.start()
            self.addCleanup(p.stop)
        self.confirming()
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        self.R("sample-logs", "pick", "--rows", str(rows), "--logs", str(self.logs), "--until", "2026-12-01")

    @staticmethod
    def case(qid, split):
        return {"qid": qid, "question": f"how many for {qid}?", "split": split, "state": "selected", "golden": {
            "authority": "model_definition", "kind": "scalar", "value": {"n": 41907}, "status": "provisional",
            "canonicalQuery": "run: t -> { aggregate: n is count() }"}}

    def keys(self, *more):
        return self.R("sample-logs", "keys", "--logs", str(self.logs), *more)[0]

    def stored(self):
        return {r["qid"]: (r["status"], r["needs_review_because"]) for r in self.rows("opt_golden__")}

    def test_no_line_names_a_held_out_question(self):
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            rc, said = self.R("sample-logs", "keys", "--logs", str(self.logs))
        self.assertEqual(rc, 0)
        said += self.err + out.getvalue()
        self.assertIn("q-dev", said)
        self.assertNotIn("q-held", said)

    def test_a_route_that_gives_the_value_verifies_the_golden(self):
        self.assertEqual(self.keys(), 0)
        self.assertEqual(self.stored(), {"q-dev": ("verified", ""), "q-held": ("verified", "")})
        self.assertEqual(self.asked, [["q-dev", "q-held"]])
        self.assertIn("2 verified, 0 disagreed", self.err)
        # A held-out question's route is beside its sealed golden, and what the call cost is the run's.
        self.assertNotIn("q-held", (self.set / "routes.jsonl").read_text())
        self.assertIn("q-held", (self.set / ledger_sealed() / "routes.jsonl").read_text())
        self.assertEqual([(r["what"], float(r["usd"])) for r in self.rows("opt_spend__")],
                         [("derived_goldens", 0.75), ("golden_routes", 0.5), ("confirmed_goldens", 0.25),
                          ("confirmed_goldens", 0.25)])
        self.assertIn({"step": "the golden agent's routes, for no one candidate", "usd": 0.5},
                      json.loads(self.R("show", "--json")[1])["spend"])
        # Run again, nothing is asked or stored twice.
        self.assertEqual(self.keys(), 0)
        self.assertEqual((len(self.asked), len(self.confirmed), len(self.rows("opt_golden__"))), (1, 2, 2))
        self.assertEqual({r["verified_by"] for r in self.rows("opt_golden__")}, {golden_rules.VERIFIED_BY_CONFIRMED["both"]})

    def test_a_golden_the_agent_does_not_confirm_needs_a_person(self):
        self.verdict = "wrong"
        self.assertEqual(self.keys(), 0)
        self.assertEqual(set(self.stored().values()), {("needs_review", "unchecked")})

    def confirm_in(self, run, qids=("q-dev",), **state):
        """One call of the step in a workflow run of its own; the same name is the same run."""
        self.sts = getattr(self, "sts", {})
        st = self.sts.setdefault(run, record.State({"target": TARGET, "workflow": run, **state}))
        st.path = self.tmp / run / "state.json"
        a = argparse.Namespace(set_dir=self.set, out=self.tmp / run, minutes=7, env_file=None, workdir=None)
        left = record.confirm_goldens(a, st, list(qids), record.time.monotonic())
        return left, len(self.confirmed), round(float(st.get("confirmed_usd") or 0), 2)

    def confirmable(self, *qids):
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {**self.case(q, "dev"), "golden": {**self.case(q, "dev")["golden"], "authority": "data"}}) + "\n" for q in qids))
        shutil.rmtree(self.set / "gold", ignore_errors=True)

    def test_a_golden_with_no_verdict_is_asked_about_again_by_another_run_and_once_by_each(self):
        self.confirmable("q-dev")
        self.verdict = "?"
        self.assertEqual(self.confirm_in("w1"), ([], 1, 0.25))
        self.assertEqual(self.confirm_in("w1"), ([], 1, 0.25))
        self.verdict = "confirmed"
        self.assertEqual(self.confirm_in("w2"), ([], 2, 0.25))

    def test_a_refusal_the_script_settles_beside_a_golden_it_cannot_reach_does_not_ask_for_another_turn(self):
        import confirm_golden
        self.confirmable("q-dev")
        gap = {**self.case("q-gap", "dev"), "golden": {
            "authority": "data", "kind": "unanswerable", "status": "provisional", "rubric": "names the gap",
            "evidence": [{"query": "run: a -> n", "result": "no rows"}]}}
        with (self.set / "cases.jsonl").open("a") as f:
            f.write(json.dumps(gap) + "\n")
        with mock.patch.object(confirm_golden, "sides_of", side_effect=SystemExit("Refused: no server")), \
                mock.patch.object(confirm_golden.verify_goldens, "refusal_check", return_value=(
                    confirm_golden.verify_goldens.Refusal(None, "ran", [], False))):
            self.assertEqual(self.confirm_in("w1", ("q-dev", "q-gap"))[:2], ([], 0))
        self.assertEqual({c["qid"]: c["golden"]["status"] for c in golden_routes.cases_by_qid(self.set).values()},
                         {"q-dev": "provisional", "q-gap": "verified"})

    def test_a_golden_no_agent_was_asked_about_is_looked_at_again(self):
        self.confirmable("q-dev")
        with mock.patch.object(golden_routes, "SEND", lambda *a: {"rows": None, "error": "timed out"}):
            self.assertEqual(self.confirm_in("w1"), ([], 0, 0.0))
        self.assertEqual(self.confirm_in("w1"), ([], 1, 0.25))

    def test_a_verdict_is_charged_once_to_the_run_that_asked(self):
        self.confirmable("q-dev")
        with mock.patch.object(golden_rules, "confirm_outcome", lambda *a: "no_check"):   # still provisional after it
            self.assertEqual([self.confirm_in(w) for w in ("w1", "w2", "w3")], [([], 1, 0.25), ([], 1, 0.0), ([], 1, 0.0)])

    def test_a_turn_cut_off_while_it_asked_is_charged_by_the_next(self):
        import confirm_golden
        self.confirmable("q-dev")
        with mock.patch.object(confirm_golden, "ask_agent", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.confirm_in("w1")
        del self.sts["w1"]   # the state as a kill leaves it: nothing charged yet
        self.assertEqual(self.confirm_in("w1", goldens_asking={"q-dev": 0})[1:], (0, 1.0))
        self.assertEqual(self.confirm_in("w1")[1:], (0, 1.0))      # charged once, and asked once by this run
        self.assertEqual(self.confirm_in("w2")[1:], (1, 0.25))

    def test_a_kept_verdict_whose_status_was_never_written_is_applied_free_by_any_run(self):
        self.confirmable("q-dev")
        with mock.patch.object(golden_routes, "rewrite_cases", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.confirm_in("w1")
        self.assertEqual(self.confirm_in("w2", budget_usd=0.1), ([], 1, 0.0))   # with nothing to pay a call from
        self.assertEqual(golden_routes.cases_by_qid(self.set)["q-dev"]["golden"]["status"], "verified")
        self.assertEqual(self.confirm_in("w1"), ([], 1, 0.25))

    def test_a_kept_verdict_on_an_older_model_is_asked_for_again_by_the_next_run(self):
        self.confirmable("q-dev")
        with mock.patch.object(golden_routes, "rewrite_cases", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.confirm_in("w1")
        self.served = "another version"
        self.assertEqual(self.confirm_in("w2"), ([], 2, 0.25))

    def test_a_question_edited_after_a_verdict_is_asked_about_again(self):
        """Even by the same run, and with the same value: nobody has checked it as it reads now."""
        self.confirmable("q-dev")
        with mock.patch.object(golden_rules, "confirm_outcome", lambda *a: "no_check"):
            self.assertEqual([self.confirm_in(w) for w in ("w1", "w2")], [([], 1, 0.25), ([], 1, 0.0)])
        [case] = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        (self.set / "cases.jsonl").write_text(json.dumps({**case, "question": "how many, in 2020?"}) + "\n")
        self.assertEqual(self.confirm_in("w2"), ([], 2, 0.25))

    def test_a_golden_whose_kept_verdict_could_not_be_applied_yet_stays_provisional(self):
        case = {"golden": {"status": "provisional", "value": {"n": 1}}}
        self.assertEqual([record.golden_status_to_store(case, {"outcome": o}) for o in ("verified", "wrong", "no_check")],
                         ["provisional", "needs_review", "needs_review"])

    def test_a_damaged_record_stops_it_with_the_file_and_asks_nobody(self):
        self.confirmable("q-dev")
        (self.set / "gold").mkdir()
        (self.set / "gold" / "q-dev.json").write_text('{"confirmation": {"costUsd": 1')
        with self.assertRaisesRegex(SystemExit, "Refused: .*q-dev.json"):
            self.confirm_in("w1")
        self.assertEqual(self.confirmed, [])

    def test_each_golden_reserves_the_most_it_may_cost(self):
        self.confirmable("q-0", "q-1", "q-2")
        qids = ["q-0", "q-1", "q-2"]
        self.assertEqual(self.confirm_in("w1", qids, budget_usd=2.1), (["q-2"], 2, 0.5))
        self.assertEqual(self.confirm_in("w1", qids), ([], 3, 0.75))
        self.confirmable("q-0")
        with contextlib.redirect_stderr(io.StringIO()) as err:
            self.assertEqual(self.confirm_in("w2", ["q-0"], budget_usd=0.9), ([], 3, 0.0))
        self.assertIn("1 golden(s) not confirmed, so not scored", err.getvalue())

    def test_a_check_that_came_to_nothing_is_stored_provisional_and_not_for_a_person(self):
        self.verdict = "?"
        self.assertEqual(self.keys(), 0)
        self.assertEqual(set(self.stored().values()), {("provisional", "")})
        self.assertIn("2 golden(s) stay provisional", self.err)

    def test_a_budget_too_small_confirms_nothing_and_says_so(self):
        with mock.patch.object(golden_rules, "CONFIRM_USD", 1e6):
            self.R("begin", "--new", "--task", "sample-logs", "--target", TARGET, "--budget-usd", "50")
            self.R("sample-logs", "pick", "--rows", str(self.tmp / "q.json"), "--logs", str(self.logs), "--until", "2026-12-01")
            self.assertEqual(self.keys(), 0)
        self.assertEqual((self.confirmed, set(self.stored().values())), ([], {("needs_review", "unchecked")}))
        self.assertIn("2 golden(s) not confirmed, so not scored", self.err)

    def test_goldens_left_when_the_turn_is_over_are_confirmed_by_the_next(self):
        self.cases = [self.case(f"q-{i}", "dev") for i in range(6)]
        real = self.promote
        with mock.patch.object(self, "promote", lambda words: real([*words[:words.index("--minutes") + 1], "0",
                                                                    *words[words.index("--minutes") + 2:]])):
            self.assertEqual(self.keys(), 3)   # the routes are in time, and no time is left after them
        self.assertEqual((len(self.confirmed), self.stored()), (4, {}))
        self.assertIn("Run R sample-logs keys again", self.err)
        self.assertEqual(self.keys(), 0)
        self.assertEqual((len(self.confirmed), len(self.asked)), (6, 1))
        self.assertEqual({s for s, _ in self.stored().values()}, {"verified"})
        self.assertEqual(sum(float(r["usd"]) for r in self.rows("opt_spend__") if r["what"] == "confirmed_goldens"), 1.5)

    def test_a_set_with_no_truth_package_verifies_from_the_model_and_says_so(self):
        (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy"}))
        self.assertEqual(self.keys(), 0)
        self.assertEqual(self.stored(), {"q-dev": ("verified", ""), "q-held": ("verified", "")})
        self.assertEqual({r["verified_by"] for r in self.rows("opt_golden__")}, {golden_rules.VERIFIED_BY_CONFIRMED["model"]})
        self.assertIn("2 verified (2 on the model alone, with no raw data check)", self.err)

    def test_a_route_is_stored_when_it_is_made_and_a_pull_into_an_empty_folder_has_it(self):
        # No run has measured anything: a machine that starts from storage paid the golden agent for them again.
        import pull_set
        self.R("set-rows", "--from", str(self.set), "--target", TARGET)   # the set as it was stored before
        self.assertEqual(self.keys(), 0)
        heads, rows = self.rows("opt_routes__"), self.rows("opt_route__")
        self.assertEqual([(h["content_hash"], h["subject_id"]) for h in heads], [("hash-1", "")])
        self.assertEqual({r["qid"] for r in rows}, {"q-dev", "q-held"})
        self.keys()
        self.assertEqual((self.rows("opt_routes__"), self.rows("opt_route__")), (heads, rows))
        pulled = self.tmp / "empty"
        with contextlib.redirect_stdout(io.StringIO()):
            pull_set.main(["--target", TARGET, "--out", str(pulled), "--csv", str(self.out),
                           "--local", str(self.tmp / "none")])
        self.assertEqual({q: x["routes"][0]["query"] for q, x in golden_routes.routes_for(pulled, "hash-1").items()},
                         {"q-dev": self.QUERY, "q-held": self.QUERY})
        self.assertNotIn("q-held", (pulled / "routes.jsonl").read_text())
        # A set written elsewhere and stored whole brings its routes too, once.
        self.out = self.tmp / "other"
        for _ in range(2):
            self.R("set-rows", "--from", str(pulled), "--target", TARGET)
        self.assertEqual({r["qid"] for r in self.rows("opt_route__")}, {"q-dev", "q-held"})
        self.assertEqual(len(self.rows("opt_routes__")), 1)

    def test_a_route_that_gives_another_value_is_stored_disagreed_with_both_values(self):
        self.modelled = 52018
        self.assertEqual(self.keys(), 0)
        self.assertEqual(set(self.stored().values()), {("needs_review", "disagreed")})
        kept = json.loads(self.rows("opt_golden__")[0]["golden_json"])["disagreement"]
        self.assertEqual((kept["rawValue"], kept["modelValue"]), ({"n": 41907}, [{"n": 52018}]))
        self.assertIn("0 verified, 2 disagreed", self.err)
        for secret in ("41907", "52018", "secret_measure"):
            self.assertNotIn(secret, self.err)

    def test_the_served_model_is_asked_about_a_term_the_deriver_found_undefined(self):
        # The deriver saw the raw data alone. The model served defines the term for one question, not the other.
        golden = golden_rules.undefined_golden([{"term": "best", "source": "nobody"}], [{"reading": "a"}, {"reading": "b"}])
        self.cases = [{**self.case(q, "dev"), "golden": golden} for q in ("q-in", "q-out")] + [self.case("q-dev", "dev")]
        term = {"term": "best", "field": "measure:t:secret_measure", "alsoFits": []}
        self.reply = {"questions": [
            {"qid": "q-in", "routes": [{"query": self.QUERY}], "settled": [term]},
            {"qid": "q-out", "routes": [], "missing": [{"term": "best", "why": "no such field"}]},
            {"qid": "q-dev", "routes": [{"query": self.QUERY}], "settled": [{**term, "term": "how many"}]}]}
        self.assertEqual(self.keys(), 0)
        self.assertEqual(self.asked, [["q-in", "q-out", "q-dev"]])   # one paid call for them all
        goldens = {q: c["golden"] for q, c in golden_routes.cases_by_qid(self.set).items()}
        self.assertEqual({q: (goldens[q]["authority"], goldens[q].get("value"), goldens[q]["status"])
                          for q in ("q-in", "q-out")},
                         {"q-in": ("model_definition", {"n": 41907}, "verified"), "q-out": ("nobody", None, "verified")})
        self.assertIn("1 with a term nobody defines", self.err)

    def test_nobody_is_asked_what_a_term_means_on_a_model_that_is_not_merged(self):
        golden = golden_rules.undefined_golden([{"term": "best", "source": "nobody"}], [{"reading": "a"}, {"reading": "b"}])
        self.cases = [{**self.case("q-in", "dev"), "golden": golden}]
        golden_routes.note_version(self.set, "hash-1", madeBy="w_c1")
        self.assertEqual(self.keys(), 0)
        self.assertEqual((self.asked, golden_routes.read_routes(self.set)), ([], []))
        self.assertIn("1 golden(s) are kept as derived, and nobody was asked for their routes, so nothing was paid: "
                      "the eval loop made the model served (w_c1)", self.err)
        self.assertIn("after that, R measure asks about them", self.err)

    def test_a_golden_only_a_merged_model_can_verify_is_not_paid_for_until_it_is_merged(self):
        """The first user's case: no truth package, and a model served that no golden may rest on."""
        import verify_goldens
        (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy"}))
        golden_routes.note_version(self.set, "hash-1", madeBy="w_c1")
        self.assertEqual(self.keys(), 0)
        self.assertEqual((self.asked, [r["what"] for r in self.rows("opt_spend__")]), ([], ["derived_goldens"]))
        self.assertEqual(set(self.stored()), {"q-dev", "q-held"})
        self.assertIn("2 golden(s) are kept as derived", self.err)
        self.assertIn("Fix: name the server that serves what you published", self.err)
        ask = ["ask", "--set", str(self.set), "--qid", "q-dev", "--held-out"]
        self.assertIn(f"after that, have them written: R exec -- SCRIPT golden_routes.py {' '.join(ask)}", self.err)
        # The command itself refuses before it pays, and works once the model is one a person let in.
        with contextlib.redirect_stdout(io.StringIO()) as said:
            self.assertEqual(golden_routes.main(ask), 1)
            self.assertEqual(self.asked, [])
            golden_routes.note_version(self.set, "hash-1", madeBy=None)
            golden_routes.main(ask)
            verify_goldens.verify(self.set, "", "e", promote=True)
        self.assertIn("2 golden(s) not asked about: the eval loop made", said.getvalue())
        self.assertEqual(self.asked, [["q-dev", "q-held"]])
        self.assertEqual({c["golden"]["status"] for c in golden_routes.cases_by_qid(self.set).values()}, {"verified"})

    def test_a_reply_paid_for_before_the_model_was_edited_is_checked_later_not_bought_again(self):
        (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy"}))
        with mock.patch.object(golden_routes, "check", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.keys()
        golden_routes.note_version(self.set, "hash-1", madeBy="w_c1")
        self.assertEqual(self.keys(), 0)
        self.assertIn("have them written: R exec -- SCRIPT golden_routes.py check --set", self.err)
        self.assertEqual(len(self.asked), 1)

    def test_a_truth_server_checks_a_golden_on_a_model_that_is_not_merged(self):
        """Not one the model defines: only a model a person let in says what its words mean."""
        self.cases[1]["golden"]["authority"] = "data"
        with open(self.set / "eval.toml", "a") as f:
            f.write('[truth]\npublisher = "http://truth"\nenvironment = "e"\n')
        golden_routes.note_version(self.set, "hash-1", madeBy="w_c1")
        self.assertEqual(self.keys(), 0)
        self.assertEqual(self.stored(), {"q-dev": ("needs_review", "unchecked"), "q-held": ("verified", "")})

    def test_a_definition_the_model_lacks_is_said_and_needs_review(self):
        self.reply = {"questions": [{"qid": q, "routes": [], "missing": [{"term": "x", "why": "no such field"}]}
                                    for q in ("q-dev", "q-held")]}
        self.assertEqual(self.keys(), 0)
        self.assertEqual(set(self.stored().values()), {("needs_review", "unchecked")})
        self.assertIn("2 where the model lacks a definition, 0 could not be checked", self.err)

    def test_a_stored_route_is_only_a_query_to_run_again(self):
        """What it gave once, on whatever version, verifies nothing: what it gives now does."""
        import verify_goldens
        case = self.cases[0]
        for why, gives, served, want in (("it gives the value now", 41907, "hash-1", ["q-dev"]),
                                         ("it gives another now", 41906, "hash-1", []),
                                         ("the server is not reached", 41907, None, [])):
            with self.subTest(why):
                (self.set / "cases.jsonl").write_text(json.dumps(case) + "\n")
                golden_routes.write_line(self.set, case, {
                    "qid": "q-dev", "model": "hash-0", "goldenSha": golden_routes.golden_sha(self.set, case),
                    "checkedAt": "2026-12-01T00:00:00Z", "state": "reproduces", "missing": [],
                    "routes": [{"state": "reproduces", "query": self.QUERY}]})
                self.modelled, self.served = gives, served
                got = verify_goldens.verify(self.set, "http://truth", "e", promote=True, quiet=True)
                self.assertEqual(got["promoted"], want)

    def test_a_route_of_another_reading_says_nothing_of_the_golden_s_value(self):
        import verify_goldens
        send = golden_routes.SEND
        no = {"rows": None, "error": "HTTP 400: 't' is not defined", "path": None}
        with mock.patch.object(golden_routes, "SEND", lambda *a: send(*a) if a[4] in (self.QUERY, "run: check") else no):
            for reading, want in ((1, []), (0, ["q-dev"])):
                (self.set / "cases.jsonl").write_text(json.dumps(self.cases[0]) + "\n")
                golden_routes.write_line(self.set, self.cases[0], {
                    "qid": "q-dev", "model": "hash-1", "checkedAt": "2026-12-01T00:00:00Z", "state": "reproduces",
                    "missing": [], "goldenSha": sha_of(self.set, "q-dev"),
                    "routes": [{"state": "reproduces", "query": self.QUERY, "reading": reading}]})
                self.assertEqual(verify_goldens.verify(self.set, "http://truth", "e", promote=True, quiet=True)["promoted"],
                                 want)

    def test_a_golden_whose_rows_file_changed_or_is_gone(self):
        import golden_rows
        import ledger
        case = copy.deepcopy(self.cases[0])
        case["golden"].update(kind="rows", path="key.csv")
        del case["golden"]["value"]
        rows = self.set / "key.csv"
        rows.write_text("n\n41906\n")
        (self.set / "cases.jsonl").write_text(json.dumps(case) + "\n")
        old, version = sha_of(self.set, "q-dev"), ledger.dataset_sha(self.set)
        rows.write_text("n\n41907\n")
        # The path is the same, and the golden is another once its rows change.
        self.assertNotEqual((sha_of(self.set, "q-dev"), ledger.dataset_sha(self.set)), (old, version))
        # With the file gone nothing is written or asked for, and the refusals say what to do.
        rows.unlink()
        self.assertEqual(golden_routes.routes_for(self.set, "hash-1"), {})
        with self.assertRaises(golden_rows.GoldenRowsError):
            golden_routes.golden_sha(self.set, case)
        from boxes import pin
        for refused in (lambda: pin.workload(self.set), lambda: golden_routes.sha_or_refuse(self.set, case)):
            with self.assertRaisesRegex(SystemExit, r"(?s)Refused: .*key\.csv.*Fix: put the file"):
                refused()

    def test_goldens_with_an_old_route_and_no_server_stay_in_review(self):
        # The whole step, as `R sample-logs keys` runs it.
        was = copy.deepcopy(self.cases[0])
        was["golden"]["value"]["n"] = 41906
        golden_routes.write_line(self.set, was, {
            "qid": "q-dev", "model": "hash-0", "goldenSha": golden_routes.golden_sha(self.set, was), "state": "reproduces",
            "checkedAt": "2026-12-01T00:00:00Z", "routes": [{"state": "reproduces", "query": self.QUERY}]})
        self.served = None
        self.assertEqual(self.keys(), 0)
        self.assertEqual(self.stored(), {"q-dev": ("needs_review", "unchecked"), "q-held": ("needs_review", "unchecked")})

    def test_a_check_that_cannot_run_still_stores_the_goldens(self):
        self.served = None  # the model server is down: nobody is asked, so nothing is paid
        self.assertEqual(self.keys(), 0)
        self.assertEqual((self.asked, set(self.stored().values())), ([], {("needs_review", "unchecked")}))
        self.assertIn("2 could not be checked", self.err)
        self.assertIn(f"golden_routes.py ask --set {self.set} --qid q-dev --held-out (one paid call)", self.err)
        self.assertNotIn("q-held", self.err[self.err.index("# routes for"):])

    def test_a_failed_call_for_routes_does_not_stop_the_confirming(self):
        with mock.patch.object(golden_routes, "SPAWN", side_effect=OSError("no claude")):
            self.assertEqual(self.keys(), 0)
        self.assertEqual({s for s, _ in self.stored().values()}, {"verified"})   # its own query runs on the model
        self.assertIn("2 verified", self.err)

    def test_a_turn_with_too_little_time_left_waits_once_and_loses_nothing(self):
        # Deriving took 5 of the 7 minutes: the call waits for the next turn, with the cases kept to store.
        clock = iter([0.0, 300.0])
        with mock.patch.object(record.time, "monotonic", lambda: next(clock)):
            self.assertEqual(self.keys(), 3)
        self.assertEqual((self.asked, self.stored(), self.state()["keys_to_store"]), ([], {}, ["q-dev", "q-held"]))
        self.assertEqual(self.keys(), 0)
        self.assertEqual({s for s, _ in self.stored().values()}, {"verified"})

    def test_a_turn_cut_off_after_the_call_does_not_pay_again(self):
        with mock.patch.object(golden_routes, "check", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.keys()
        self.assertEqual(self.keys(), 0)
        self.assertEqual((len(self.asked), {s for s, _ in self.stored().values()}), (1, {"verified"}))


class FirstRoutesTest(ConfirmBase):
    """`R measure` has the routes of goldens that have none on the served model version written before run a
    of a baseline check. Without them the record held no route, every wrong answer's search outcome read
    `undecided`, and nothing could say whether search caused it. The agent, the model server and the answer
    run are stood in for; the routes' own check, the record and Score are the real ones."""

    def setUp(self):
        super().setUp()
        (self.tmp / "model").mkdir()
        (self.tmp / "model" / "m.malloy").write_text("source: s is duckdb.table('x') extend {}\n")
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "../model"\n'
                                            'publisher = "http://model"\n')
        (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy"}))
        golden = {"authority": "data", "kind": "scalar", "value": {"n": 41907}, "status": "verified"}
        # q0 is held out; q8's golden is not scored, and q9's is a rubric with no value: neither needs a route.
        cases = [{"qid": q, "question": f"how many {q}?", "split": "holdout" if q == "q0" else "dev",
                  "golden": {"kind": "rubric", "rubric": "anything", "status": "verified"} if q == "q9"
                  else {**golden, "status": "needs_review"} if q == "q8" else golden} for q in QIDS]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.want = [q for q in QIDS if q not in ("q8", "q9")]
        self.modelled = {}   # qid -> the value the model's route gives, when not the golden's
        self.asked, self.cost = [], 0.5

        def agent(text, **kw):
            qids = [q["qid"] for q in json.loads((kw["cwd"] / "questions.json").read_text())["questions"]]
            self.asked.append(qids)
            return mock.Mock(text=json.dumps({"questions": [{"qid": q, "routes": [
                {"query": f"run: s -> {{ aggregate: n is total }} // {q}"}], "settled": [
                {"term": "best", "field": "measure:s:total"}]} for q in qids]}),
                cost_usd=self.cost, cost_estimated_usd=0.0, error=None)

        def send(publisher, environment, package, path, query):
            return {"rows": [{"n": self.modelled.get(query.rsplit(" ", 1)[1], 41907)}], "error": None, "path": {
                "query": {"sourceName": "s", "groupedBy": [], "filteredBy": [], "measures": ["total"]}}}
        # Every try's search got the field the route reads. FakeEval's run says it measured the model `c0ffee`.
        self.fake.returned = search_response(["measure:s:total"], {"search_targets": [{"search_text": "total"}]})
        self.served = "c0ffee"
        for x in (mock.patch.object(golden_routes, "SPAWN", agent), mock.patch.object(golden_routes, "SEND", send),
                  mock.patch.object(golden_routes, "ENTITIES", lambda *a: {"s": {
                      "measure:count"} if self.served == "older" else {"measure:count", "measure:total"}}),
                  mock.patch.object(golden_routes, "MODEL_PATHS", lambda *a: ["m.malloy"]),
                  mock.patch.object(golden_routes.publisher_rest, "package_identity",
                                    lambda *a: {"sourceContentSha": self.served} if self.served else {}),
                  mock.patch.object(record, "served_guards", lambda a, st, role: None),
                  mock.patch.object(record, "search_ready", lambda a, st: None)):
            x.start()
            self.addCleanup(x.stop)
        self.confirming()
        record.call = lambda words, env_file, capture=False: self.promote(words) if len(words) > 1 and str(
            words[1]).endswith("verify_goldens.py") else self.fake(words, env_file, capture)

    def begin(self, *more):
        self.R("begin", "--task", "improve-quality", "--target", TARGET, *more)
        self.wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{self.wf}-1a"] = {**self.fake.default, "q1": "no_match"}

    def answer_runs(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]

    def outcomes(self):
        return {r["qid"]: r["search_outcome"] for r in self.rows("opt_verdict__")}

    def test_a_set_with_no_routes_has_them_before_the_baseline_is_answered(self):
        self.begin()
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(self.asked, [self.want])
        self.assertEqual({r["qid"] for r in self.rows("opt_route__")}, set(self.want))
        # What it is for: the wrong answer says how its try got the fields.
        self.assertEqual(self.outcomes()["q1"], "first_search")
        self.assertIn(f"{len(self.want)} have a route", self.err)
        # A held-out question's route is in the sealed file alone.
        self.assertNotIn('"q0"', (self.set / "routes.jsonl").read_text())
        self.assertIn('"q0"', (self.set / ledger_sealed() / "routes.jsonl").read_text())
        # Run b asks nobody.
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual((len(self.asked), len(self.answer_runs())), (1, 2))

    def test_an_earlier_version_s_routes_are_run_first_and_only_the_rest_are_asked_for(self):
        by = golden_routes.cases_by_qid(self.set)
        for q in self.want[:-1]:
            golden_routes.write_line(self.set, by[q], {"qid": q, "model": "older", "state": "reproduces", "missing": [],
                                                       "routes": [{"query": f"run: s -> {{ aggregate: n is total }} // {q}",
                                                                   "state": "reproduces"}]})
        self.begin()
        self.R("measure")
        self.assertEqual(self.asked, [self.want[-1:]])
        self.assertEqual(set(golden_routes.routes_for(self.set, "c0ffee")), set(self.want))

    def test_routes_the_server_could_not_run_are_not_paid_for_again(self):
        by = golden_routes.cases_by_qid(self.set)
        for q in self.want:
            golden_routes.write_line(self.set, by[q], {"qid": q, "model": "older", "state": "reproduces", "missing": [],
                                                       "routes": [{"query": f"run: s -> {{ aggregate: n is total }} // {q}",
                                                                   "state": "reproduces"}]})
        self.begin()
        with mock.patch.object(golden_routes, "SEND", lambda *a: {"rows": [], "error": "timed out", "path": None}):
            self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(self.asked, [])
        self.assertIn("not checked: the model server gave no usable answer", self.err)
        self.assertIn("golden_routes.py rerun --set", self.err)
        # Each golden keeps its place in the score: nothing was learned about it.
        self.assertEqual({c["golden"]["status"] for q, c in golden_routes.cases_by_qid(self.set).items()
                          if q in self.want}, {"verified"})
        golden_routes.rerun(self.set, golden_routes.Server(self.set), changed_by="person")
        self.assertEqual({x["state"] for x in golden_routes.routes_for(self.set, "c0ffee").values()}, {"reproduces"})

    def test_routes_checked_against_a_golden_repaired_since_are_written_again(self):
        by = golden_routes.cases_by_qid(self.set)
        for q in self.want:
            golden_routes.write_line(self.set, by[q], {
                "qid": q, "model": "c0ffee", "state": "reproduces", "missing": [],
                "goldenSha": "the-old-golden" if q == "q1" else golden_routes.golden_sha(self.set, by[q]),
                "routes": [{"query": "run: s -> { aggregate: n is total } // old", "state": "reproduces"}]})
        self.modelled["old"] = 1
        self.begin()
        self.R("measure")
        self.assertEqual(self.asked, [["q1"]])

    def test_a_golden_whose_route_gives_another_value_is_marked_and_a_held_out_one_is_only_counted(self):
        # The set was pulled from storage: its goldens name the stored rows they are.
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {**c, "goldenRevision": 3, "goldenSha": "stored-row"}) + "\n" for c in cases))
        self.modelled = {"q0": 52018, "q2": 52018}
        self.begin()
        self.R("measure")
        self.assertIn("2 disagreed", self.err)
        self.assertIn("disagreed: q2, 1 held out.", self.err)
        said = self.err.replace(str(self.set), "<set>")   # a temporary folder's name can hold any of these
        for secret in ("q0", "41907", "52018", "is total"):
            self.assertNotIn(secret, said)
        # The record holds the golden as it is now, not the stored row it was pulled as.
        kept = {r["qid"]: (r["status"], r["needs_review_because"], r["revision"]) for r in self.rows("opt_golden__")}
        self.assertEqual({q: kept.get(q) for q in ("q0", "q2")},
                         dict.fromkeys(("q0", "q2"), ("needs_review", "disagreed", "4")))

    def undefined(self):
        """q9's golden says nobody defines its term, and the set was measured on the model `older`, which the
        golden agent looked at and found no field for it in."""
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        for c in cases:
            if c["qid"] == "q9":
                c["golden"] = {**golden_rules.undefined_golden([{"term": "best", "source": "nobody"}],
                                                               [{"reading": "a"}, {"reading": "b"}]), "status": "verified"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.served = "older"
        self.begin()
        self.R("measure")
        self.R("check", "--abandon")
        self.assertEqual(self.asked, [[*self.want, "q9"]])   # one call, for them all
        self.served = "c0ffee"

    def q9(self):
        return golden_routes.cases_by_qid(self.set)["q9"]["golden"]

    def test_a_term_the_merged_model_defines_moves_the_golden_before_anything_is_answered(self):
        self.undefined()
        self.begin("--new")
        self.R("measure")
        self.assertEqual(self.asked[1:], [["q9"]])   # the rest carried over, free
        g = self.q9()
        self.assertEqual((g["authority"], g["value"], g["status"], g["verifiedBy"], g["repair"]["act"]),
                         ("model_definition", {"n": 41907}, "verified", golden_rules.VERIFIED_BY_CONFIRMED["model"], "defined"))
        self.assertIn("now defined: q9", self.err)
        self.assertNotIn("41907", self.err)
        # Verified once an agent confirmed it, and stored so.
        self.assertIn(("2", "verified"), [(r["revision"], r["status"]) for r in self.rows("opt_golden__") if r["qid"] == "q9"])
        self.assertEqual(self.confirmed, ["how many q9?"])
        self.R("measure")
        self.assertEqual(len(self.asked), 2)

    def on_a_pulled_set(self, stored):
        """The set came from storage or another machine, so it has no model-versions.jsonl: the status of q9's
        golden after a baseline on the model that defines its term, with the older model's fields `stored` or not."""
        from boxes import store, values
        self.undefined()
        (self.set / golden_routes.VERSIONS_FILE).unlink()
        s = store.Store(self.out, TARGET, quiet=True, workflow_run_id=self.wf)
        sid = s.write_subject(values.Subject(content_hash="older", environment="e", package="p", model_path="m.malloy",
                                             mcp_url="", publisher="http://model", search_mode="lexical", gate=""))
        s.write_subject_fields(sid, [{"model_path": "m.malloy", "source": "s", "name": n, "kind": "measure",
                                      "described": False, "indexed": False} for n in stored])
        self.begin("--new")
        self.R("measure")
        return self.q9()["authority"], self.q9()["status"]

    def test_the_fields_of_the_version_that_lacked_the_term_are_read_from_the_record(self):
        self.assertEqual(self.on_a_pulled_set(["count"]), ("model_definition", "verified"))

    def test_a_term_is_for_a_person_when_nobody_kept_what_the_older_version_had(self):
        self.assertEqual(self.on_a_pulled_set([]), ("model_definition", "needs_review"))

    def test_a_model_nothing_shows_to_be_merged_never_defines_a_term(self):
        """No line of the routes says who made the model served: a definition `R definitions` proposed, checked out
        by hand, has none."""
        self.undefined()
        before = self.q9()
        live = {"sha": "older"}
        with open(self.set / "eval.toml", "a") as f:
            f.write('[published]\npublisher = "http://live"\n')
        with mock.patch.object(golden_routes.publisher_rest, "package_identity", lambda base, *a: {
                "sourceContentSha": live["sha"] if base == "http://live" else self.served}):
            self.begin("--new")
            self.R("measure")
            self.assertEqual((len(self.asked), self.q9()), (1, before))
            self.assertIn("stays so on the model served: the model served is not the one http://live serves", self.err)
            # A person publishes it: the golden follows it, asked for once.
            self.R("check", "--abandon")
            live["sha"] = self.served
            self.begin("--new")
            self.R("measure")
        self.assertEqual((self.asked[1:], self.q9()["authority"]), ([["q9"]], "model_definition"))

    def test_a_line_written_while_the_edit_was_the_loops_does_not_stop_the_look_once_it_is_merged(self):
        self.undefined()
        server = golden_routes.Server(self.set)
        golden_routes.rerun(self.set, server, changed_by="loop")
        golden_routes.check(self.set, {"questions": [{"qid": "q9", "routes": [], "missing": [
            {"term": "other", "why": "x"}]}]}, server, mark=False)
        self.begin("--new")
        self.R("measure")
        self.assertEqual(self.asked[1:], [["q9"]])

    def test_what_goes_wrong_is_one_line_and_the_baseline_is_answered(self):
        self.served = None
        self.begin()
        self.assertEqual(self.R("measure")[0], 0)
        self.assertIn("not written: the model server names no content hash", self.err)
        # A budget the answers fit in and the routes with them do not: the answers are what it is for.
        self.served = "c0ffee"
        self.R("check", "--abandon")
        self.begin("--new", "--budget-usd", str(len(QIDS) * record.DEFAULT_ANSWER_USD + 0.1))
        with mock.patch.object(record, "answer_cost", lambda a: record.DEFAULT_ANSWER_USD):
            self.assertEqual(self.R("measure")[0], 0)
        self.assertIn("not written: the golden agent's routes for 8 question(s)", self.err)
        self.assertIn("The baseline goes on", self.err)
        self.assertEqual((self.asked, len(self.answer_runs())), ([], 2))

    def test_a_call_that_times_out_is_counted_as_an_estimate(self):
        import agent_harness
        cut = agent_harness.AgentResult(error="timeout after 900s", cost_usd=0.25, cost_estimated_usd=0.25)
        self.begin()
        with mock.patch.object(golden_routes, "SPAWN", lambda *a, **kw: cut):
            self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual([(r["what"], float(r["usd"]), float(r["estimated_usd"])) for r in self.rows("opt_spend__")],
                         [("golden_routes", 0.25, 0.25)])
        self.assertIn("The call may have been billed: $0.25 is counted for it, as an estimate", self.err)
        self.assertIn("$0.25 of it is an estimate", json.loads(self.R("show", "--json")[1])["spent"])
        # A resume counts it, and still knows it for an estimate.
        before = self.resume()
        self.assertEqual({k: self.state()[k] for k in ("routes_usd", "estimated_usd")},
                         {k: before[k] for k in ("routes_usd", "estimated_usd")})

    def test_a_turn_with_too_little_time_left_waits_once_and_a_cut_off_call_is_not_paid_again(self):
        self.begin()
        clock = iter([0.0, 300.0])
        with mock.patch.object(record.time, "monotonic", lambda: next(clock)):
            self.assertEqual(self.R("measure")[0], 3)
        self.assertEqual((self.asked, self.answer_runs()), ([], []))
        with mock.patch.object(golden_routes, "check", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.R("measure")
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual((len(self.asked), self.outcomes()["q1"]), (1, "first_search"))


class RoleTest(Base):
    def test_roles_are_inferred(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        self.R("measure")
        self.R("check")
        self.R("decide")
        self.R("pr", "--url", "https://x/pull/3")
        wf = self.state()["workflow"]
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--merged", "--version", "1.1.0")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "1.1.0")
        self.R("measure", "--confirm", "1")
        self.R("measure")
        self.R("check")
        roles = {r["check_n"]: r["role"] for r in self.rows("opt_check__")}
        self.assertEqual(roles, {"1": "baseline", "2": "candidate", "3": "confirm"})
        # A valid quality confirm keeps the candidate (Decide's word), and leaves
        # a published one published.
        events = [r["event"] for r in self.rows("opt_candidate_event__")]
        self.assertIn("kept", events)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "published")
        # A second workflow run in the same second gets an id of its own.
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--new")
        self.assertNotEqual(self.state()["workflow"], wf)

    def test_a_quality_confirm_check_keeps_nothing_by_itself(self):
        """`R measure --confirm <candidate>` measures a candidate and decides nothing: no rule read its
        check, so no `kept` is written. A candidate nothing decided is still open after it, and one the
        keep rule kept before stays kept by that Decision alone."""
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure", "--confirm", "1")
        self.R("measure", "--confirm", "1")
        _, out = self.R("check")
        err = self.err
        self.assertEqual([r["role"] for r in self.rows("opt_check__")][-1], "confirm")
        self.assertNotIn("kept", [r["event"] for r in self.rows("opt_candidate_event__")])
        self.assertEqual(self.rows("opt_decision__"), [])
        self.assertNotEqual(self.state()["candidates"]["1"].get("last"), "kept")
        self.assertIn("decides nothing", out + err)

    def test_plain_measure_has_no_role(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        (m,) = self.rows("opt_measurement__")
        self.assertEqual((m["role"], m["side"], m["check_n"]), ("", "a", "1"))

    def test_sample_logs_leads_into_measure_quality(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("end")
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.state()["workflow"], wf)
        self.assertEqual(len(self.rows("opt_workflow__")), 1)


class LatencyTest(Base):
    def test_a_latency_run_needs_no_quality_set(self):
        """A hosted latency run pulls no set: <set> holds no cases, goldens
        or set.json, and the workload comes from the logs."""
        for f in ("cases.jsonl", "slices.json", "workload.jsonl"):
            (self.set / f).unlink()
        wl = self.tmp / "workload.jsonl"
        wl.write_text("{}\n")
        self.R("begin", "--task", "measure-latency", "--target", TARGET, "--origin", "hosted")
        self.assertEqual(self.R("measure", "--workload", str(wl))[0], 0)
        self.assertEqual(len(self.view("timing")), 3)

    def test_a_replay_with_no_workload_says_how_to_make_one(self):
        # Live: R measure printed "no workload file" with no Fix line.
        (self.set / "workload.jsonl").unlink()
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        msg = self.refused("measure")
        self.assertIn(f"there is no workload at {self.set / 'workload.jsonl'}, so a latency replay has no query to "
                      f"time.", msg)
        self.assertIn("Fix: write it from the logs (workload_from_logs.py, workflows/measure-latency.md \"The "
                      "workload\"), or by hand, one query a line: {\"qid\": \"by_category\", \"count\": 1, \"query\": "
                      "\"run: order_items -> by_category\", \"modelPath\": \"storefront.malloy\"}; then R measure "
                      "--workload <file>", msg)
        self.assertEqual(self.fake.calls, [])

    def test_rewritten_goes_only_with_a_confirm_and_its_workload(self):
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        with self.assertRaises(refusals.Refused) as e:
            self.R("measure", "--rewritten", "w0")
        self.assertIn("--rewritten names the queries", str(e.exception))

    def test_a_timing_row_says_what_answered_it_where_it_ran_and_its_tags(self):
        # The first row a stored copy in the lake answered, under the retired tier name.
        self.fake.replay_extra = {
            0: {"served_from": ["storage"], "tags": ["dashboard", "daily"],
                "served_by": {"kind": "materialized", "tableId": "t-s-1", "tier": "storage"}},
            1: {"served_from": ["none"], "served_by": {"kind": "live"}}}
        import rules
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        rows = {r["query_id"]: r for r in self.view("timing")}
        self.assertEqual({k: rows["w0"][k] for k in ("served_from", "table_id", "engine", "tags")},
                         {"served_from": "extract", "table_id": "t-s-1", "engine": rules.LAKE,
                          "tags": "dashboard,daily"})
        self.assertEqual({k: rows["w1"][k] for k in ("served_from", "table_id", "engine", "tags")},
                         {"served_from": "none", "table_id": "", "engine": "warehouse", "tags": ""})

    def test_a_confirm_with_a_slower_query_is_not_kept(self):
        slow = [{"qid": "dash-season", "before_ms": 21, "after_ms": 3809, "ratio": 181.4}]
        # No comparison is no evidence: never confirmed.
        self.assertEqual(record.decide_rules.latency_keep({}), ("undecided", "compare_unreadable"))
        # The same answers with nothing slower and nothing faster is not kept either: undecided.
        self.assertEqual(record.decide_rules.latency_keep({"compared": 3}), ("undecided", "no_measured_gain"))
        self.assertEqual(record.decide_rules.latency_keep({"compared": 3, "measured": ["x"], "faster": [{"qid": "x"}]},
                                                           aimed=["x"]),
                         ("kept", "latency_rule_held"))
        self.assertEqual(record.decide_rules.latency_keep({"compared": 3, "faster": [{"qid": "x"}], "slower": slow}),
                         ("dropped", "slower"))
        # Changed rows refuse first. A query whose data moved is set aside by
        # the comparison, so the slower query on the rest still drops it.
        self.assertEqual(record.decide_rules.latency_keep({"compared": 3, "rows_changed": ["z"], "slower": slow}),
                         ("dropped", "rows_changed"))
        self.assertEqual(record.decide_rules.latency_keep({"compared": 2, "set_aside": ["y"], "data_moved": ["y"],
                                                 "slower": slow}), ("dropped", "slower"))
        # An answer that could not be checked is undecided, not a changed one.
        self.assertEqual(record.decide_rules.latency_keep({"compared": 3, "missing": ["m"]}), ("undecided", "answers_unchecked"))
        self.assertIn("Slower: dash-season 21 -> 3809 ms", record.decision_line(
            "w_c1", "dropped", "slower", {"slower": slow}, None))
        # FeederWatch run 3: a query left out of the comparison is named in the decision line, with why.
        line = record.decision_line("w_c1", "kept", "latency_rule_held",
                                    {"faster": [{"qid": "a"}], "within_band": 1, "unstable": ["heavy-state-profile"]},
                                    None)
        self.assertIn("1 faster, 0 slower, 1 within (band 0%, floor 0 ms). 1 query left out of the comparison: "
                      "heavy-state-profile (its rows differ from call to call: the query is not deterministic).", line)
        self.assertEqual(record_schema.OUTCOMES, ("kept", "dropped", "undecided"))

    def test_a_timing_row_without_tags_carries_the_surfaces_that_ask_it(self):
        # A workload line's `surface` (a replay's `surfaces`) is how the app
        # tells a dashboard tile from an ad hoc query; tags win when present.
        self.fake.replay_extra = {
            0: {"tags": ["daily"], "surfaces": {"dashboard": 40}},
            1: {"tags": [], "surfaces": {"dashboard": 40, "adhoc": 2}}}
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        rows = {r["query_id"]: r for r in self.view("timing")}
        self.assertEqual((rows["w0"]["tags"], rows["w1"]["tags"]), ("daily", "adhoc,dashboard"))

    def test_the_app_counts_a_database_or_extract_answer_as_stored(self):
        # A 0.22 server says `database` for a stored table in the warehouse,
        # never `storage`; the app links a confirm only when one answered.
        self.fake.replay_extra = {
            0: {"served_from": ["database"], "served_by": {"kind": "materialized", "tier": "database"}},
            1: {"served_from": ["none"], "served_by": {"kind": "live"}}}
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        (m,) = self.model("run: measurement_totals -> { select: from_storage }")
        self.assertEqual(m["from_storage"], 1)

    def test_an_extract_answer_keeps_its_age_and_a_refusal_its_reason(self):
        self.fake.replay_extra = {
            0: {"served_from": ["extract"],
                "served_by": {"kind": "extract", "dataAsOf": "2026-12-08T21:14:52.748Z",
                              "extracts": [{"target": "lake.orders", "generation": 1,
                                            "dataAsOf": "2026-12-08T21:14:52.748Z"}]}},
            1: {"error": "EXTRACT_AWAITING_BUILD: HTTP 409: ...", "error_reason": "EXTRACT_AWAITING_BUILD",
                "median_ms": None}}
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        rows = {r["query_id"]: r for r in self.view("timing")}
        self.assertEqual((rows["w0"]["data_as_of"], rows["w0"]["error_reason"]),
                         ("2026-12-08T21:14:52.748Z", ""))
        self.assertEqual((rows["w1"]["error_reason"], rows["w1"]["median_ms"], rows["w1"]["data_as_of"]),
                         ("EXTRACT_AWAITING_BUILD", "", ""))

    def test_each_call_a_replay_sent_is_a_row_and_an_older_replay_is_backfilled(self):
        t0, t1, t2 = "2026-12-08T03:57:51.500Z", "2026-12-08T03:57:52.000Z", "2026-12-08T03:57:52.250Z"
        self.fake.replay_extra = {
            # A replay that kept each call's own numbers.
            0: {"call_log": [{"start": t0, "end": t1, "role": "warmup", "error": False, "ms": 400,
                              "round_trip_ms": 480, "correlation_id": "c-w", "bytes": 10, "tier": "storage",
                              "table_id": "t-1"},
                             {"start": t1, "end": t2, "role": "timed", "error": True, "ms": None,
                              "round_trip_ms": 250, "correlation_id": "c-1", "error_text": "HTTP 500: boom"}],
                "served_by": {"kind": "materialized", "tableId": "t-1", "tier": "storage", "mode": "published",
                              "measuredOn": "table"},
                "served_by_stable": True, "as_of_form": "refine",
                "skipped": [{"kind": "rollup", "tableId": "t-2", "reason": "GRAIN_TOO_COARSE"}]},
            # An older one: start and end only, and the ids on the row.
            1: {"call_log": [{"start": t0, "end": t1, "role": "warmup", "error": False},
                             {"start": t1, "end": t2, "role": "timed", "error": False}],
                "correlation_ids": ["c-old-1"], "warmup_correlation_id": "c-old-w"}}
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        timing = {r["query_id"]: r for r in self.view("timing")}
        self.assertEqual({k: timing["w0"][k] for k in ("served_tier", "served_mode", "measured_on",
                                                       "served_by_stable", "as_of_form")},
                         {"served_tier": "storage", "served_mode": "published", "measured_on": "table",
                          "served_by_stable": "true", "as_of_form": "refine"})
        self.assertEqual(json.loads(timing["w0"]["skipped"])[0]["reason"], "GRAIN_TOO_COARSE")
        self.assertEqual(timing["w2"]["skipped"], "")

        def calls():
            return {(r["query_id"], r["seq"]): r for r in self.view("timing_call")}
        got = calls()
        self.assertEqual(len(got), 4)
        w, e = got[("w0", "0")], got[("w0", "1")]
        self.assertEqual((w["role"], w["ms"], w["round_trip_ms"], w["correlation_id"], w["tier"], w["error"]),
                         ("warmup", "400.0", "480.0", "c-w", "storage", ""))
        self.assertEqual((e["role"], e["error"], e["ms"]), ("timed", "HTTP 500: boom", ""))
        # Older: no server time, the round trip from start and end, the ids in call order.
        ow, ot = got[("w1", "0")], got[("w1", "1")]
        self.assertEqual((ow["ms"], ow["round_trip_ms"], ow["correlation_id"]), ("", "500.0", "c-old-w"))
        self.assertEqual((ot["round_trip_ms"], ot["correlation_id"]), ("250.0", "c-old-1"))

        # Backfill: a replay stored before these fields is stored again from its folder, in its own
        # workflow run; one whose folder is gone is named and left alone.
        rid = timing["w0"]["run_id"]
        for f in [*self.out.glob("opt_measurement__*"), *self.out.glob("opt_measurement_item__*")]:
            f.unlink()
        old = {"target": TARGET, "workflow_run_id": "w-old", "kind": "latency", "instrument": "replay"}
        record_io.write(self.out, "measurement", "old", [{**old, "run_id": rid, "measurement_id": "ms-old"},
                                                      {**old, "run_id": "l-gone", "measurement_id": "ms-gone"}])
        record_io.write(self.out, "measurement_item", rid, [{"target": TARGET, "run_id": rid, "qid": "w0",
                                                          "event_json": json.dumps({"median_ms": 1})}])
        self.assertEqual(self.R("backfill", "--target", TARGET, "--rows", str(self.out),
                                "--runs", str(self.work / "runs"))[0], 0)
        self.assertIn("not here, left as they were: l-gone", self.err)
        again = {r["query_id"]: r for r in self.view("timing") if r["run_id"] == rid}
        self.assertEqual((again["w0"]["workflow_run_id"], again["w0"]["served_tier"], again["w0"]["median_ms"]),
                         ("w-old", "storage", "100.0"))
        self.assertEqual(len(calls()), 4)

    def test_a_replay_writes_one_build_row_per_table_and_an_unknown_time_stays_null(self):
        self.fake.replay_meta = {"materialization": {
            "builds": [{"source": "orders", "origin": "rollup", "table": "s.orders_by_day", "tableId": "t1",
                        "rows": 30, "buildMs": 50, "scannedBytes": 4000, "storedBytes": 2048,
                        "builtAt": "2026-12-01T10:00:00Z"},
                       {"source": "orders", "origin": "rollup", "table": "s.orders_by_month", "tableId": "t2",
                        "rows": 1, "buildMs": None, "scannedBytes": None},
                       {"source": "users", "origin": "persist", "error": "boom"}],
            "serveVerdicts": [{"source": "users", "verdict": "awaiting_build"},
                              {"source": "orders", "verdict": "serves"},
                              {"source": "orders", "verdict": "live"}]}}
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        rows = {r["physical_table"] or r["source"]: r for r in self.rows("opt_build__")}
        self.assertEqual(len(rows), 3)
        day, month, users = rows["s.orders_by_day"], rows["s.orders_by_month"], rows["users"]
        self.assertEqual((day["status"], day["build_ms"], day["rows"], day["stored_bytes"], day["recorded_from"]),
                         ("built", "50", "30", "2048", "replay"))
        # Not reported: null, and `unknown`, never 0 and never `built`.
        self.assertEqual((month["status"], month["build_ms"], month["scanned_bytes"], month["stored_bytes"]),
                         ("unknown", "", "", ""))
        self.assertEqual((users["status"], users["error"], users["serving_state"]),
                         ("failed", "boom", "awaiting_build"))
        # Two tables of one source: a verdict per source names neither.
        self.assertEqual((day["serving_state"], month["serving_state"]), ("", ""))
        self.assertEqual(len({r["build_id"] for r in rows.values()}), 3)

    def test_source_sizes_come_from_the_replay_the_simulation_and_the_set(self):
        self.fake.replay_summary = {"source_rows": {"orders": 1200, "users": None},
                                    "source_rows_calls": {"orders": {"start": "2026-12-08T03:57:47Z",
                                                                     "as_of": "2026-12-08T03:48:00Z"}}}
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        (self.set / "eval.toml").write_text('[performance]\nsource_bytes = { orders = 640000 }\n')
        sims = self.tmp / "sims"
        sim = sims / "sim-a"
        sim.mkdir(parents=True)
        (sim / "options.csv").write_text("option,kind\nall,materialize\n")
        (sims / "row-counts.json").write_text(json.dumps({f"{TARGET}|rollup|orders|region|day": 40,
                                                          f"{TARGET}|materialized|users": None}))
        self.assertEqual(self.R("options", "--simulation", str(sim))[0], 0)
        got = {(r["method"], r["source"], r["kind"], r["grain"]): (r["rows"], r["bytes"], r["error"])
               for r in self.rows("opt_source_size__")}
        self.assertEqual(got[("replay_count", "orders", "source", "all")], ("1200", "", ""))
        # When the count ran, and the cutoff it counted to; none for a count with no record of its call.
        when = {r["source"]: (r["counted_at"], r["as_of"]) for r in self.rows("opt_source_size__")
                if r["method"] == "replay_count"}
        self.assertEqual([v[:10] for v in when["orders"]], ["2026-12-08", "2026-12-08"])
        self.assertEqual(when["users"], ("", ""))
        self.assertEqual(got[("replay_count", "users", "source", "all")][:2], ("", ""))
        self.assertIn("failed", got[("replay_count", "users", "source", "all")][2])
        self.assertEqual(got[("simulate_count", "orders", "rollup", "region,day")], ("40", "", ""))
        self.assertEqual(got[("simulate_count", "users", "materialized", "all")][:2], ("", ""))
        self.assertEqual(got[("eval_toml", "orders", "source", "all")], ("", "640000", ""))

    def test_options_stores_the_price_card_it_priced_with(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        (self.set / "eval.toml").write_text('[performance]\nusd_per_tib_scanned = 6.25\n')
        sim = self.tmp / "sim-p"
        sim.mkdir()
        (sim / "options.csv").write_text("option,kind\nall,materialize\n")
        # A calibration the simulation priced with wins over the set's default.
        (sim / "options.json").write_text(json.dumps({"objective": {"build_factor": 1.7, "table_read_ms": 55}}))
        self.assertEqual(self.R("options", "--simulation", str(sim))[0], 0)
        # The card is on the run's own workflow row, written back whole (record.write_workflow_row).
        card = record_io.read_rows(self.out, "workflow")[-1]
        self.assertTrue(card["price_card_at"] and card["started_at"] and card["record_shape"])
        self.assertEqual((card["build_factor"], card["table_read_ms"]), ("1.7", "55"))
        # The billing mode is resolved once, from which price is set; an unset price stays null.
        self.assertEqual((card["warehouse_billing"], card["usd_per_tib_scanned"], card["usd_per_compute_hour"],
                          card["target"]), ("bytes", "6.25", "", TARGET))
        # A caveat written after the card is the newest row and keeps the card: every rewrite of the run's row is
        # one numbered sequence of batches, the whole row each time.
        self.assertEqual(self.R("caveat", "--text", "after the options")[0], 0)
        row = record_io.read_rows(self.out, "workflow")[-1]
        self.assertEqual((row["caveat"], row["build_factor"], bool(row["price_card_at"])), ("after the options", "1.7", True))

    def test_options_stores_each_options_result_per_domain(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        sim = self.tmp / "sim-d"
        sim.mkdir()
        (sim / "options.csv").write_text("option,kind\ncheapest,rollup\n")
        (sim / "domains.csv").write_text(
            "option,domain,serving,freshness_hours,tail_ms,p95_ms,p95_basis,slowest_report,report_load_ms,"
            "report_tiles,report_load_basis,option_usd_per_day,meets,why_not,closest,chosen\n"
            "cheapest,orders,warehouse,24.0,1000.0,62.0,forecast,sales.malloy,250.0,20,estimate,1.9,yes,,no,yes\n"
            "baseline,orders,warehouse,24.0,1000.0,1500.0,measured,,,,,0.4,no,domain orders: slow,no,no\n")
        self.assertEqual(self.R("options", "--simulation", str(sim))[0], 0)
        got = {r["option"]: r for r in self.rows("opt_domain_result__")}
        c, b = got["cheapest"], got["baseline"]
        self.assertEqual((c["domain"], c["recorded_from"], c["p95_ms"], c["report_load_ms"], c["meets"],
                          c["chosen"], c["simulation_id"]),
                         ("orders", "forecast", "62.0", "250.0", "true", "true", "sim-d"))
        self.assertEqual((b["meets"], b["target_missed_because"], b["report_load_ms"]), ("false", "domain orders: slow", ""))

    def test_dry_walk_to_predict_and_pr(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET, "--origin", "hosted")
        wf = self.state()["workflow"]
        self.assertIn("no baseline replay", self.refused("candidate", "--option", "o1", "--title", "t"))
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        # The newer of the two is the base; the first is compared with nothing,
        # the second with the first, which prints each query's noise.
        self.assertEqual((self.state()["baseline_replay"], self.state()["base_replays"]),
                         (f"l-{wf}-2", [f"l-{wf}-1", f"l-{wf}-2"]))
        first, second = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]]
        self.assertIn("--cold", first)
        self.assertNotIn("--baseline", first)
        self.assertEqual(second[second.index("--baseline") + 1], str(self.work / "runs" / f"l-{wf}-1"))
        sim = self.tmp / "sim1"
        sim.mkdir()
        (sim / "options.csv").write_text("option,kind,usd_per_day,build_bytes,warehouse_bytes_per_day\n"
                                         "o1,materialize,1.5,2500000,9000000\n")
        (sim / "predictions.csv").write_text(
            "option,qid,source,count,bytes,before_ms,predicted_ms,covered,table,why_not\n"
            "o1,wl-1,orders,4,0,1200.0,300.0,yes,orders_stored,\n"
            "o1,wl-2,users,1,52000,800.0,800.0,no,,OTHER_SOURCE: another source\n")
        self.R("options", "--simulation", str(sim))
        (o,) = self.rows("opt_option__")
        self.assertEqual((o["run_id"], o["usd_per_day"]), (f"l-{wf}-2", "1.5"))
        # What a refresh costs the warehouse is stored in bytes.
        self.assertEqual((o["build_bytes"], o["warehouse_bytes_per_day"]), ("2500000", "9000000"))
        # Each option's forecast for each replayed row: what the app's page of one row reads.
        covered, not_covered = self.rows("opt_option_query__")
        self.assertEqual((covered["simulation_id"], covered["option"], covered["query_id"], covered["covered"],
                          covered["before_ms"], covered["predicted_ms"], covered["stored_table"], covered["times_run"]),
                         ("sim1", "o1", "wl-1", "true", "1200.0", "300.0", "orders_stored", "4"))
        self.assertEqual((not_covered["covered"], not_covered["missed_because"], not_covered["missed_code"],
                          not_covered["bytes"]), ("false", "OTHER_SOURCE: another source", "OTHER_SOURCE", "52000"))
        self.assertIn("names the simulated option", self.refused("candidate", "--title", "t"))
        # An option the stored simulation never scored is refused, naming the ones it did.
        self.assertIn("--option o9 is not an option of this workflow run's stored simulation (sim1: o1)",
                      self.refused("candidate", "--option", "o9", "--title", "t"))
        self.R("candidate", "--option", "o1", "--title", "t")
        self.assertIn("measured only over its built tables", self.refused("measure"))
        self.assertIn("kept (quality) or kept or predicted (latency)", self.refused("pr", "--url", "u"))
        self.R("predict", "--metric", "p95_ms", "--before", "2600", "--after", "300", "--basis", "predicted")
        # A hosted run sends the draft for review like any other: the pull
        # request waits for a person before anything is published.
        self.R("pr", "--url", "https://x/pull/9")
        ev = {r["event"]: r for r in self.rows("opt_candidate_event__")}
        self.assertEqual((ev["predicted"]["metric"], ev["predicted"]["basis"]), ("p95_ms", "predicted"))
        self.assertEqual((ev["pr_opened"]["pr_url"], ev["pr_opened"]["pr_number"]), ("https://x/pull/9", "9"))
        self.assertEqual(set(ev), {"open", "predicted", "pr_opened"})
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")

    def test_confirm_replay_against_the_baseline(self):
        self.fake.replay_summary = {"compare": {"compared": 3}}
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("predict", "--metric", "total_ms", "--before", "600", "--after", "300", "--basis", "predicted")
        self.R("pr", "--url", "https://x/pull/9")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--merged", "--version", "2")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        later = record_io.utcnow() + datetime.timedelta(days=1)
        record_io.utcnow = lambda: later
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertNotEqual(self.state()["workflow"], wf)
        # The candidate's aim (w0) came with it from the run that opened it: a table answers it, faster.
        self.assertEqual(self.state()["known"][f"{wf}_c1"]["targets"], ["w0"])
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "median_ms": 4.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        last = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-1]
        # The baseline's folder under --workdir: a bare label is looked up under eval.toml's.
        self.assertEqual(last[last.index("--baseline") + 1], str(self.work / "runs" / f"l-{wf}-2"))
        self.assertIn("kept", {r["event"] for r in self.rows("opt_candidate_event__")})
        self.assertIn("confirm", {r["role"] for r in self.rows("opt_candidate_run__")})

    def test_a_candidate_needs_two_replays_of_the_unchanged_model(self):
        # Run 1: the cold first replay was every candidate's base, and nothing
        # measured the noise before the first confirm.
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.options("o1")
        msg = self.refused("candidate", "--option", "o1", "--title", "t")
        self.assertIn("the base has one replay", msg)
        self.assertIn("Fix: R measure once more on the unchanged model: each query's moves between the replays are "
                      "its noise, and the newest is the base", msg)

    def noisy_confirm(self, confirm_rows, workload=None, w1=(400.0, 200.0), sql=False):
        """Replays of the unchanged model, w1 at each time of `w1` (400 then
        200 ms: its noise 200 ms; every row's timed calls range 90 to 120
        ms), a candidate, then its confirm with `confirm_rows` (row index ->
        fields). `workload`: the base replays' --workload. `sql`: every row
        records the hash of its query's SQL, the same on every replay. Returns
        the confirm's query-replay call."""
        wl = ["--workload", str(workload)] if workload else []
        same = (lambda rows: {i: {**rows.get(i, {}), "sql_sha": f"q{i}"} for i in range(3)}) if sql else (lambda r: r)
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        live = {"served_by": {"kind": "live"}}
        for ms in w1:
            self.fake.replay_extra = same({0: live, 1: {**live, "median_ms": ms}, 2: live})
            self.R("measure", *wl)
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.fake.replay_extra = same(confirm_rows)
        self.R("measure", "--confirm", f"{wf}_c1")
        return wf, [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-1]

    def test_a_live_query_within_its_measured_noise_does_not_drop_a_faster_change(self):
        table = {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}
        live = {"served_by": {"kind": "live"}}
        wf, _ = self.noisy_confirm({0: table, 1: {**live, "median_ms": 260.0}, 2: live})
        events = {(r["event"], r["reason"]) for r in self.rows("opt_candidate_event__") if r["event"] in record_schema.OUTCOMES}
        # Kept, with its reason stored and printed with the numbers.
        self.assertEqual(events, {("kept", "latency_rule_held")})
        self.assertIn(f"# candidate {wf}_c1 is kept: a stored table answered the calls it was aimed at", self.err)
        self.assertIn("1 faster, 0 slower, 2 within (band 20%, floor 30 ms, 1 only by their noise). Within "
                      "their noise: w1 200 -> 260 ms (noise 200 ms: replays 200, base calls 30, confirm calls 30). "
                      f"Noise: each query's largest move with nothing changed, over replays l-{wf}-1, l-{wf}-2 and "
                      "the timed calls of the base and this replay, allowed to a query answered live.", self.err)
        (c,) = [r for r in self.rows("opt_comparison__") if r["instrument"] == "replay"]
        noise = json.loads(c["base_totals_json"])["noise"]
        self.assertEqual((noise["runs"], noise["across"]["w1"], noise["base_calls"]["w1"],
                          noise["confirm_calls"]["w1"], noise["moves"]["w1"], noise["allowed"]),
                         ([f"l-{wf}-1", f"l-{wf}-2"], 200.0, 30.0, 30.0, 200.0, {"w1": 200.0, "w2": 30.0}))
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        self.assertEqual((d["result"], d["reason"], d["lost"]), ("kept", "latency_rule_held", "0"))

    def test_a_live_query_slower_beyond_its_noise_still_drops_it(self):
        table = {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}
        live = {"served_by": {"kind": "live"}}
        self.noisy_confirm({0: table, 1: {**live, "median_ms": 900.0}, 2: live})
        self.assertEqual({r["event"] for r in self.rows("opt_candidate_event__") if r["event"] in record_schema.OUTCOMES},
                         {"dropped"})
        self.assertIn("Slower: w1 200 -> 900 ms (noise 200 ms: replays 200, base calls 30, confirm calls 30)",
                      self.err)

    def test_a_live_query_whose_sql_did_not_change_is_the_noise_however_far_it_moved(self):
        # The owner's ruling L5: the same query as the slower one above, with
        # its SQL recorded the same on both sides, cannot drop the change.
        table = {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}
        live = {"served_by": {"kind": "live"}}
        wf, _ = self.noisy_confirm({0: table, 1: {**live, "median_ms": 900.0}, 2: live}, sql=True)
        self.assertEqual({(r["event"], r["reason"]) for r in self.rows("opt_candidate_event__")
                          if r["event"] in record_schema.OUTCOMES}, {("kept", "latency_rule_held")})
        self.assertIn("1 faster, 0 slower, 2 within (band 20%, floor 30 ms). 2 queries the change cannot have "
                      "touched moved by up to 700 ms: the machine's noise. Noise:", self.err)
        (c,) = [r for r in self.rows("opt_comparison__") if r["instrument"] == "replay"]
        self.assertEqual(json.loads(c["base_totals_json"])["noise"]["control"], {"w1": 700.0, "w2": 0.0})

    def test_a_query_s_noise_counts_every_base_replay_and_the_confirm_s_own_calls(self):
        # FeederWatch run 2: one pair of base replays was too few samples.
        # state-season-top3's three timed calls in the confirm ranged 7487 to
        # 10421 ms, wider than its move with the tables.
        table = {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}
        live = {"served_by": {"kind": "live"}}
        wf, _ = self.noisy_confirm({0: table, 1: {**live, "median_ms": 900.0, "min_ms": 200.0,
                                                  "max_ms": 1000.0}, 2: live})
        self.assertEqual({r["event"] for r in self.rows("opt_candidate_event__") if r["event"] in record_schema.OUTCOMES},
                         {"kept"})
        self.assertIn("w1 200 -> 900 ms (noise 800 ms: replays 200, base calls 30, confirm calls 800)", self.err)
        # Every replay of the unchanged model counts, not the newest two.
        self.R("end")
        record_io.utcnow = (lambda t: (lambda: t))(record_io.utcnow() + datetime.timedelta(minutes=5))
        self.noisy_confirm({0: table, 1: {**live, "median_ms": 600.0}, 2: live}, w1=(700.0, 220.0, 200.0))
        (_, c) = sorted((r for r in self.rows("opt_comparison__") if r["instrument"] == "replay"),
                        key=lambda r: r["at"])
        noise = json.loads(c["base_totals_json"])["noise"]
        self.assertEqual((len(noise["runs"]), noise["across"]["w1"]), (3, 500.0))
        self.assertEqual({r["event"] for r in self.rows("opt_candidate_event__") if r["event"] in record_schema.OUTCOMES},
                         {"kept"})

    def test_a_confirm_prints_one_tally_and_one_verdict(self):
        # Run 2 printed the replay's own tally, then the keep rule's, then the
        # verdict twice ("is tried, not kept", then "is not kept").
        table = {"served_by": {"kind": "materialized"}, "served_from": ["storage"], "median_ms": 4.0}
        live = {"served_by": {"kind": "live"}}
        wf, call = self.noisy_confirm({0: table, 1: {**live, "median_ms": 900.0}, 2: live})
        self.assertIn("--no-tally", call)
        base_calls = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][:2]
        self.assertFalse([c for c in base_calls if "--no-tally" in c])
        verdicts = [l for l in self.err.splitlines() if l.startswith(f"# candidate {wf}_c1 is ")]
        self.assertEqual(len(verdicts), 1, verdicts)
        self.assertEqual(self.err.count(" faster, "), 1)

    def test_a_confirm_replays_the_workload_its_base_replayed(self):
        # Run 1: R measure --confirm refused, "there is no workload at
        # <set>/workload.jsonl", though the base was replayed with --workload.
        team = self.tmp / "team.jsonl"
        team.write_text((self.set / "workload.jsonl").read_text())
        (self.set / "workload.jsonl").unlink()
        _, call = self.noisy_confirm({0: {"served_by": {"kind": "materialized"}}}, workload=team)
        self.assertEqual(call[call.index("--queries") + 1], str(team))

    def test_a_confirm_after_a_resume_replays_the_workload_its_base_replayed(self):
        # Round 2's "not kept": the workload file a base replayed was in the state alone. The record held
        # its hash, so a confirm after a resume replayed the set's own workload, or found none.
        team = self.tmp / "team.jsonl"
        team.write_text((self.set / "workload.jsonl").read_text())
        (self.set / "workload.jsonl").unlink()
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure", "--workload", str(team)), self.R("measure", "--workload", str(team))
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.assertEqual({m["workload_path"] for m in self.rows("opt_measurement__") if m["kind"] == "latency"},
                         {str(team)})
        before = self.resume()
        after = self.state()
        self.assertEqual(after["candidates"]["1"]["workload"], before["candidates"]["1"]["workload"])
        self.assertEqual(after["replay_workloads"], before["replay_workloads"])
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "served_from": ["storage"],
                                      "median_ms": 4.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        call = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-1]
        self.assertEqual(call[call.index("--queries") + 1], str(team))
        # The file is a path on the machine that measured: when it is not here, R says so and names the fix.
        team.unlink()
        self.assertIn("--workload <that file here>", self.refused("measure", "--confirm", f"{wf}_c1"))

    def test_a_kept_candidate_is_the_next_base_and_needs_one_more_replay(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("measure")
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}, "median_ms": 4.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        self.assertEqual(self.state()["base_replays"], [f"l-{wf}-3"])
        self.options("o2")
        self.assertIn("the base has one replay", self.refused("candidate", "--option", "o2", "--title", "t2"))
        self.R("measure")
        self.assertEqual(self.R("candidate", "--option", "o2", "--title", "t2")[0], 0)
        self.assertEqual((self.state()["candidates"]["2"]["baseline"], self.state()["candidates"]["2"]["noise_runs"]),
                         (f"l-{wf}-4", [f"l-{wf}-3"]))

    def test_a_candidate_whose_base_was_replayed_before_the_last_confirm_is_flagged(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("measure")
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.fake.replay_extra = {0: {"served_by": {"kind": "materialized"}}, 1: {"median_ms": 9000.0}}
        self.R("measure", "--confirm", f"{wf}_c1")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        self.options("o2")
        self.R("candidate", "--option", "o2", "--title", "t2")
        self.assertIn(f"# the base l-{wf}-2 was replayed before the last confirm replay: replay the unchanged "
                      f"model again (R measure) right before opening this candidate", self.err)

    def test_a_confirm_over_a_proxy_to_a_host_is_refused_here(self):
        from unittest import mock
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "%s"\n'
                                            'publisher = "http://box"\n' % TARGET)
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        conns = [{"name": "warehouse", "type": "publisher"}]
        with mock.patch.object(record, "served_guards", lambda *a: None), \
                mock.patch.object(record.publisher_rest, "get_json", lambda b, p, timeout=30: conns):
            self.assertIn("proxy to a host (warehouse)", self.refused("measure", "--confirm", "w_c1"))
            conns[0]["type"] = "duckdb"
            # Past the proxy check: w_c1 has no baseline here, so nothing would be compared.
            self.assertIn("its confirm would compare nothing", self.refused("measure", "--confirm", "w_c1"))
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]])

    def test_a_dry_run_that_could_not_check_is_recorded_with_the_prediction(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.assertEqual(self.R("predict", "--metric", "p95_ms", "--before", "1200", "--after", "700",
                                "--basis", "predicted", "--dry-run", "not_checkable")[0], 0)
        (ev,) = [r for r in self.rows("opt_candidate_event__") if r["event"] == "predicted"]
        self.assertEqual(ev["dry_run"], "not_checkable")

    def test_a_candidate_can_take_an_earlier_runs_baseline_of_the_same_model(self):
        from unittest import mock
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "%s"\n'
                                            'publisher = "http://box"\n' % TARGET)
        for n in (1, 2):
            old = self.work / "runs" / f"l-old-{n}"
            old.mkdir(parents=True)
            (old / "run.json").write_text(json.dumps({"phase": "query-replay", "status": "complete",
                                                      "started": "2026-12-01T10:00:00+00:00",
                                                      "packageVersion": {"id": "1.0.0", "contentHash": "h1"}}))
        record_io.utcnow = lambda: datetime.datetime(2026, 12, 3, 10, 0, tzinfo=datetime.timezone.utc)
        watch = {"enabled": True, "environmentName": "e"}
        with mock.patch.object(record.publisher_rest, "get_json", lambda b, p, timeout=30: watch), \
                mock.patch.object(record.publisher_rest, "package_version",
                                  lambda b, e, p: {"id": "1.0.0", "contentHash": "h1"}):
            self.R("begin", "--task", "improve-latency", "--target", TARGET)
            self.assertIn("there is no baseline replay", self.refused("candidate", "--option", "o1", "--title", "t"))
            self.options("o1")
            # One replay cannot measure its own noise.
            self.assertIn("names two or more replays", self.refused("candidate", "--option", "o1", "--title", "t",
                                                             "--baseline-replay", "l-old-2"))
            self.assertEqual(self.R("candidate", "--option", "o1", "--title", "t",
                                    "--baseline-replay", "l-old-1,l-old-2")[0], 0)
        self.assertIn("2 day(s) old, the same model content", self.err)
        self.assertEqual((self.state()["candidates"]["1"]["baseline"], self.state()["candidates"]["1"]["noise_runs"]),
                         ("l-old-2", ["l-old-1"]))
        self.R("reject", "--reason", "other")
        with mock.patch.object(record.publisher_rest, "get_json", lambda b, p, timeout=30: watch), \
                mock.patch.object(record.publisher_rest, "package_version",
                                  lambda b, e, p: {"id": "1.1.0", "contentHash": "h2"}):
            msg = self.refused("candidate", "--option", "o2", "--title", "t", "--baseline-replay", "l-old-1,l-old-2")
        self.assertIn("another model", msg)
        self.assertIn("An edit already in the watched package counts", msg)
        self.assertIn("Fix: open the candidate before editing", msg)

    def test_a_new_replay_of_an_unpublished_package_is_labelled_local(self):
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.R("measure")
        (m,) = self.model("run: measurement_labelled -> { select: label, host, published }")
        # The label says which model in words; whether it was published is a column of its own.
        self.assertEqual((m["label"], m["host"], m["published"]), ("the model · replay", "host.example:443", False))

    def test_options_says_what_it_recorded_and_what_comes_next(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        sim = self.tmp / "sim-x"
        sim.mkdir()
        (sim / "options.csv").write_text("option,kind\n")
        self.assertIn("no options", self.refused("options", "--simulation", str(sim)))
        (sim / "options.csv").write_text("option,kind\nbaseline,none\nall,materialize\n")
        self.assertEqual(self.R("options", "--simulation", str(sim))[0], 0)
        self.assertIn("# recorded 2 options from sim-x (baseline, all)", self.err)
        self.assertIn("R candidate --option <name>", self.err)
        base = self.state()["baseline_replay"]
        self.assertIn(f"against replay {base}.", self.err)
        # A simulation that names its replay is recorded against that one,
        # not the baseline.
        (sim / "options.json").write_text(json.dumps({"from": "/abs/runs/perf-07/"}))
        self.assertEqual(self.R("options", "--simulation", str(sim))[0], 0)
        self.assertIn("against replay perf-07.", self.err)
        self.assertEqual({r["run_id"] for r in self.rows(f"{record_schema.PREFIX}option__")}, {base, "perf-07"})

    def test_an_unversioned_baseline_is_compared_by_the_servers_source_hash(self):
        from unittest import mock
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "%s"\n'
                                            'publisher = "http://box"\n' % TARGET)
        meta = {"phase": "query-replay", "status": "complete", "started": "2026-12-01T10:00:00+00:00",
                "packageVersion": {"id": None, "contentHash": None, "baseVersion": "0.2.4"},
                "packageSha": "s1"}
        for n in (1, 2):
            (self.work / "runs" / f"l-old-{n}").mkdir(parents=True)
            (self.work / "runs" / f"l-old-{n}" / "run.json").write_text(json.dumps(meta))
        old = self.work / "runs" / "l-old-1"
        record_io.utcnow = lambda: datetime.datetime(2026, 12, 3, 10, 0, tzinfo=datetime.timezone.utc)
        watch = {"enabled": True, "environmentName": "e"}

        def served(sha):
            return (mock.patch.object(record.publisher_rest, "get_json", lambda b, p, timeout=30: watch),
                    mock.patch.object(record.publisher_rest, "package_version",
                                      lambda b, e, p: {"id": None, "contentHash": None}),
                    mock.patch.object(record.publisher_rest, "package_identity",
                                      lambda b, e, p: {"sourceContentSha": sha} if sha else {}))
        a, b, c = served("s1")
        with a, b, c:
            self.R("begin", "--task", "improve-latency", "--target", TARGET)
            self.options("o1")
            self.assertEqual(self.R("candidate", "--option", "o1", "--title", "t",
                                    "--baseline-replay", "l-old-2,l-old-1")[0], 0)
        self.assertIn("2 day(s) old, the same model content", self.err)
        self.R("reject", "--reason", "other")
        a, b, c = served("s2")
        with a, b, c:
            self.assertIn("another model", self.refused("candidate", "--option", "o2", "--title", "t",
                                                        "--baseline-replay", "l-old-2,l-old-1"))
        # A replay that recorded no hash says why it cannot be compared, and what to do.
        del meta["packageSha"]
        (old / "run.json").write_text(json.dumps(meta))
        a, b, c = served("s1")
        with a, b, c:
            self.options("o3")
            self.assertEqual(self.R("candidate", "--option", "o3", "--title", "t",
                                    "--baseline-replay", "l-old-2,l-old-1")[0], 0)
        self.assertIn("l-old-1 recorded no hash of the model it replayed", self.err)
        self.assertIn("If the model changed since", self.err)

    def test_a_confirm_beside_another_package_replays_both_now(self):
        # A candidate published as a test package on a staging host, and the
        # untouched package on the same host, replayed side by side.
        self.fake.replay_summary = {"compare": {"compared": 3}}
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("predict", "--metric", "total_ms", "--before", "600", "--after", "300", "--basis", "predicted")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        record_io.utcnow = lambda: datetime.datetime(2030, 1, 1)
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertIn("--baseline-package", self.refused("measure", "--baseline-package", "x"))
        # The untouched package answers live; the candidate's table answers w0, faster.
        self.fake.replay_queue = [{}, {0: {"served_by": {"kind": "materialized"}, "median_ms": 4.0}}]
        self.R("measure", "--confirm", f"{wf}_c1", "--baseline-package", TARGET, "--baseline-version", "1")
        replays = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-2:]
        base, conf = replays
        self.assertEqual((base[base.index("--package") + 1], base[base.index("--target-version") + 1]),
                         (TARGET, "1"))
        self.assertEqual(conf[conf.index("--baseline") + 1], base[base.index("--out") + 1])
        roles = {r["run_id"]: r["role"] for r in self.rows("opt_measurement__")}
        self.assertEqual(roles[base[base.index("--label") + 1]], "baseline")
        self.assertIn("kept", {r["event"] for r in self.rows("opt_candidate_event__")})
        # With a rewritten workload, the untouched package replays the set's own text.
        wl = self.tmp / "rewritten.jsonl"
        wl.write_text("{}\n")
        self.R("measure", "--confirm", f"{wf}_c1", "--baseline-package", TARGET, "--workload", str(wl),
               "--rewritten", "w0")
        base, conf = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-2:]
        self.assertEqual((base[base.index("--queries") + 1], conf[conf.index("--queries") + 1]),
                         (str(self.set / "workload.jsonl"), str(wl)))

    def test_a_candidate_published_as_its_own_package_is_replayed_there(self):
        # The candidate is a test package beside the untouched one: the
        # confirm replays the test package and the baseline replays the
        # untouched one, even when a --package also comes after `--`.
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.R("measure")  # two replays of the unchanged model: the noise, then the base
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("predict", "--metric", "total_ms", "--before", "600", "--after", "300", "--basis", "predicted")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        record_io.utcnow = lambda: datetime.datetime(2030, 1, 1)
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertIn("--candidate-package", self.refused("measure", "--candidate-package", "x"))
        test_pkg = f"{TARGET}_test"
        self.R("measure", "--confirm", f"{wf}_c1", "--baseline-package", TARGET,
               "--candidate-package", test_pkg, "--candidate-version", "2",
               "--", "--package", "stray", "--target-version", "9", "--repeats", "5")
        base, conf = [c for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]][-2:]

        def last(words, f):
            return [words[i + 1] for i, w in enumerate(words[:-1]) if w == f][-1:] or [None]
        self.assertEqual((last(base, "--package")[0], last(base, "--target-version")[0]), (TARGET, None))
        self.assertEqual((last(conf, "--package")[0], last(conf, "--target-version")[0]), (test_pkg, "2"))
        # Every other flag after `--` still reaches both replays.
        self.assertEqual((last(base, "--repeats")[0], last(conf, "--repeats")[0]), ("5", "5"))
        pkgs = {r["run_id"]: r["package"] for r in self.rows("opt_measurement__")}
        self.assertEqual((pkgs[last(base, "--label")[0]], pkgs[last(conf, "--label")[0]]), (TARGET, test_pkg))
        # Where each ran, and whether its version was published (a version pinned by id is).
        got = {r["run_id"]: (r["host"], r["environment"], r["published"]) for r in self.rows("opt_measurement__")}
        self.assertEqual(got[last(conf, "--label")[0]], ("host.example:443", "stg", "true"))
        self.assertEqual(got[last(base, "--label")[0]], ("host.example:443", "stg", "false"))

    def confirm(self, patch=None, status="complete", served=None, summary=None, simulated=False, base=None,
                lose_state=False, workload=None, covers=("w0",), only=None, settings=None):
        """A candidate published, then its confirm replay, whose rows are the
        baseline's with `patch` (qid -> fields) laid over them and whose
        summary.json is `summary`; `base` is the baseline's summary.json.
        `lose_state`: state.json is gone before the run that confirms begins.
        `workload`: the file the base replays ran (--workload).
        `covers`: the queries its option is forecast to answer from a table, which are what it aims at.
        `only`: the confirm replay is narrowed to these queries (R measure --confirm <c> -- --only <qid>).
        `settings`: what the base replays' run.json and the confirm's say of how each was replayed
        (a pair of dicts: `cold`, `repeats`, `asOf`).
        Returns the candidate's events."""
        before, after = settings or (None, None)
        self.fake.replay_meta = before
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.replay_summary = base
        wl = ["--workload", str(workload)] if workload else []
        self.R("measure", *wl)
        self.R("measure", *wl)  # two replays of the unchanged model: the noise, then the base
        self.fake.replay_summary = None
        self.options("fastest", covers=covers)
        self.R("candidate", "--option", "fastest", "--title", "store the source")
        self.R("predict", "--metric", "p95_ms", "--before", "2600", "--after", "300", "--basis", "predicted")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2", "--target", TARGET)
        self.R("end")
        later = record_io.utcnow() + datetime.timedelta(days=1)
        record_io.utcnow = lambda: later
        if lose_state:
            (self.out / "state.json").unlink()
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.fake.replay_meta = after

        def with_compare(words, *args, **kw):
            got = self.fake(words, *args, **kw)
            if words[:2] == ["EVAL", "query-replay"]:
                d = self.fake.work / "runs" / words[words.index("--label") + 1]
                (d / "summary.json").write_text(json.dumps(summary or {}))
                rows = [json.loads(l) for l in (d / "results.jsonl").read_text().splitlines()]
                (d / "results.jsonl").write_text("".join(json.dumps({**r, **(patch or {}).get(r["qid"], {})}) + "\n"
                                                         for r in rows))
                if served is not None:
                    # What answered each query: `served` maps a qid to a path report's kind.
                    rows = [json.loads(l) for l in (d / "results.jsonl").read_text().splitlines()]
                    # A stored table answers fast: the gain the keep rule asks for (a patch may say otherwise).
                    (d / "results.jsonl").write_text("".join(json.dumps(
                        {**r, **({"median_ms": 4.0, "min_ms": 4.0, "max_ms": 4.0} if served.get(r["qid"])
                                 and "median_ms" not in (patch or {}).get(r["qid"], {}) else {}),
                         "served_by": {"kind": served.get(r["qid"], "live")},
                         "served_from": ["storage" if served.get(r["qid"]) else "none"]}) + "\n"
                        for r in rows))
                if status != "complete" or simulated:
                    meta = json.loads((d / "run.json").read_text())
                    (d / "run.json").write_text(json.dumps(
                        {**meta, "status": status,
                         **({"materializationMode": "simulated"} if simulated else {})}))
                if only and "--only" in words:
                    # A narrowed replay, as query_replay.py leaves one: the queries it was narrowed to, and
                    # the `slice` its run.json pins.
                    rows = [json.loads(l) for l in (d / "results.jsonl").read_text().splitlines()]
                    (d / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows if r["qid"] in only))
                    meta = json.loads((d / "run.json").read_text())
                    (d / "run.json").write_text(json.dumps({**meta, "slice": {"name": "only", "qids": sorted(only)}}))
            return got
        record.call = with_compare
        self.R("measure", "--confirm", f"{wf}_c1", *(["--", *(w for q in only for w in ("--only", q))] if only else []))
        return {r["event"] for r in self.rows("opt_candidate_event__")}

    # The reviewer's case for a lost state: the table answers the aimed query (w0) no faster, and two
    # queries the candidate did not aim at got faster, so the workload's typical query did too.
    ONLY_OTHERS_FASTER = dict(patch={"w0": {"median_ms": 100.0, "min_ms": 100.0, "max_ms": 100.0},
                                     "w1": {"median_ms": 10.0, "min_ms": 10.0, "max_ms": 10.0},
                                     "w2": {"median_ms": 10.0, "min_ms": 10.0, "max_ms": 10.0}},
                              served={"w0": "materialized"})

    def decided(self) -> dict:
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        (c,) = [r for r in self.rows("opt_comparison__") if r["instrument"] == "replay"]
        noise = json.loads(c["base_totals_json"])["noise"]
        return {"result": d["result"], "reason": d["reason"], "aims": json.loads(d["aims_json"]),
                "conditions": json.loads(d["conditions_json"]), "detail": d["detail"],
                "noise_runs": [r.rsplit("-", 1)[1] for r in noise["runs"]], "allowed": noise["allowed"]}

    def test_a_confirm_replayed_another_way_than_its_base_is_undecided_never_kept(self):
        # The second review, finding 6: a cold base and a warm confirm. The warm replay may time the cache, so
        # the shared comparison refuses the pair for every caller, and R stores an undecided decision.
        ev = self.confirm(served={"w0": "materialized"}, settings=({"cold": True}, {"cold": False}))
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        self.assertEqual((d["result"], d["reason"], d["comparison_id"]), ("undecided", "compare_unreadable", ""))
        self.assertIn("cold (base True, candidate False: a cold replay times the warehouse and a warm one may time "
                      "its cache)", d["detail"])
        self.assertNotIn("kept", ev)
        self.assertEqual([r for r in self.rows("opt_comparison__") if r["instrument"] == "replay"], [])
        # Replayed the same way, the same rows are compared and kept.
        self.tearDown(), self.setUp()
        self.assertIn("kept", self.confirm(served={"w0": "materialized"}, settings=({"cold": True}, {"cold": True})))

    def test_a_confirm_narrowed_past_a_query_it_aimed_at_is_undecided_never_kept(self):
        # The second review: a candidate aimed at w0 and w1, confirmed with --only w0, was recorded as kept
        # on w0's gain. w1 was never measured with its tables.
        ev = self.confirm(served={"w0": "materialized"}, covers=("w0", "w1"), only=["w0"])
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        self.assertEqual((d["result"], d["reason"], json.loads(d["aims_json"])),
                         ("undecided", "aim_not_measured", ["w0", "w1"]))
        self.assertEqual(d["detail"], "undecided: a call it was aimed at was not measured in both replays so nothing shows how "
                                      "it answered or moved: w1 (the replay was narrowed and did not run it)")
        self.assertNotIn("kept", ev)
        self.assertIn("undecided", ev)
        self.assertIn("is undecided: its confirm replay did not measure w1, which it was aimed at", self.err)
        self.assertIn("R measure --confirm", self.err)
        # Narrowed to every query it aimed at, it is decided: both ran, and w0 got faster.
        self.tearDown(), self.setUp()
        ev = self.confirm(served={"w0": "materialized", "w1": "materialized"}, covers=("w0", "w1"), only=["w0", "w1"])
        self.assertIn("kept", ev)

    def test_a_candidate_decided_after_the_state_is_lost_is_decided_as_with_the_state(self):
        # The same candidate and the same evidence, decided twice. With the state, its recorded aim is w0,
        # which got no faster: undecided. With state.json lost, the aims were not read from the record, so
        # the typical query decided and the change was kept for queries it never aimed at.
        self.confirm(**self.ONLY_OTHERS_FASTER)
        with_state = self.decided()
        self.assertEqual((with_state["result"], with_state["reason"], with_state["aims"]),
                         ("undecided", "no_measured_gain", ["w0"]))
        self.tearDown(), self.setUp()
        self.confirm(**self.ONLY_OTHERS_FASTER, lose_state=True)
        self.assertEqual(self.state().get("known"), {})
        self.assertEqual(self.decided(), with_state)
        # The other reader of a candidate the state does not hold: its target comes from the record too.
        (cid,) = {r["candidate_id"] for r in self.rows("opt_candidate__")}
        self.R("candidate-status", "--candidate", cid, "--merged", "--version", "3")
        self.assertEqual([r["target"] for r in self.rows("opt_candidate_event__") if r["event"] == "merged"], [TARGET])

    def test_a_candidate_s_state_for_a_decision_is_the_same_from_the_state_the_record_and_a_resume(self):
        # What a latency decision reads of a candidate (record.PIN_FIELDS) has three readers: the state the
        # next run carries (`known`), the record when no state knows the candidate (stored_pin), and a
        # resume of the run that opened it. One function builds the last two; all three agree on every field.
        team = self.tmp / "team.jsonl"
        team.write_text((self.set / "workload.jsonl").read_text())
        self.confirm(served={"w0": "materialized"}, workload=team)
        st = self.state()
        (cid,) = st["known"]
        wf = cid.rsplit("_c", 1)[0]
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        carried = st["known"][cid]
        self.assertEqual(sorted(carried), sorted(record.PIN_FIELDS))
        self.assertEqual((carried["targets"], carried["baseline"], carried["noise_runs"], carried["workload"],
                          carried["kind"], carried["target"]),
                         (["w0"], f"l-{wf}-2", [f"l-{wf}-1"], str(team), "latency", TARGET))
        # The record alone. `last` is the one field that moves on after the next run began: the state's
        # copy was taken then, and the record holds every event since (here its confirm kept it).
        stored = record.stored_pin(a, cid)
        self.assertEqual({**stored, "last": carried["last"]}, carried)
        self.assertEqual(stored["last"], "kept")
        # A resume of the run that opened it.
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        (c,) = self.state()["candidates"].values()
        self.assertEqual(record.candidate_pin(c, TARGET), stored)

    def test_a_confirm_replay_that_changed_an_answer_refuses_the_candidate(self):
        ev = self.confirm({"w1": {"rows_sha": "other"}}, served={"w0": "materialized"})
        self.assertIn("dropped", ev)
        self.assertIn("# 1 returned other rows (w1): a wrong answer.", self.err)
        self.assertNotIn("kept", ev)
        # One verdict line: the reasons follow it without a second one.
        self.assertEqual(len([l for l in self.err.splitlines() if l.startswith("# candidate ") and " is " in l
                              and ("kept" in l or "refused" in l)]), 1, self.err)

    def test_a_confirm_replay_with_a_slower_query_drops_it_and_says_which(self):
        ev = self.confirm({"w2": {"median_ms": 900.0}}, served={"w0": "materialized"})
        self.assertIn("dropped", ev)
        # The decision is printed with its numbers, as a kept one is, and
        # names the slower query with the noise it was allowed.
        self.assertIn("is tried, not kept: a call the change could touch was slower with its tables by more than the "
                      "band and the floor and its own measured noise. Typical query 200 ms -> 200 ms, slowest 5% 300 ms -> 900 ms; "
                      "1 faster, 1 slower, 1 within (band 20%, floor 30 ms). Slower: w2 300 -> 900 ms (noise 30 ms: "
                      "replays 0, base calls 30, confirm calls 30).", self.err)

    def test_a_confirm_stores_its_comparison_with_each_querys_move_and_its_decision(self):
        self.confirm({"w2": {"median_ms": 900.0}}, served={"w0": "materialized"})
        (c,) = [r for r in self.rows("opt_comparison__") if r["instrument"] == "replay"]
        conf = [r for r in self.rows("opt_measurement__") if r["role"] == "confirm"][-1]
        base = [r for r in self.rows("opt_measurement__") if r["role"] == "baseline"][-1]
        # The baseline was replayed in the improve run, the confirm in a later one.
        self.assertEqual((c["candidate_id"], c["candidate_run_id"], c["base_run_id"], c["base_kind"]),
                         (conf["candidate_id"], conf["run_id"], base["run_id"], "baseline"))
        moves = {i["qid"]: i["move"] for i in self.rows("opt_comparison_item__")
                 if i["comparison_id"] == c["comparison_id"]}
        self.assertEqual(moves, {"w0": "faster", "w1": "within", "w2": "slower"})
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        self.assertEqual((d["candidate_id"], d["result"], d["reason"], d["comparison_id"], d["rule"]),
                         (conf["candidate_id"], "dropped", "slower", c["comparison_id"], "replay_keep"))

    def test_a_confirm_replay_where_every_query_errored_leaves_it_undecided(self):
        ev = self.confirm({"w1": {"error": "HTTP 500"}, "w2": {"error": "HTTP 500"}}, status="aborted")
        self.assertNotIn("dropped", ev)
        self.assertNotIn("kept", ev)
        (u,) = [r for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"]
        self.assertEqual(u["reason"], "aborted")
        # The keep rule said so, and its Decision is stored: R tests nothing of its own.
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        self.assertEqual((d["result"], d["reason"], bool(d["decision_id"] and d["rule_json"] and d["conditions_json"])),
                         ("undecided", "aborted", True))

    def test_a_confirm_replayed_under_simulation_is_undecided_not_confirmed(self):
        # Same answers, but no table exists: every answer and time is live.
        ev = self.confirm(served={"w1": "rollup"}, simulated=True)
        self.assertNotIn("kept", ev)
        self.assertEqual({r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"},
                         {"simulated"})
        self.assertIn("without --materialize-simulate", self.err)
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        self.assertEqual((d["result"], d["reason"], bool(d["decision_id"] and d["rule_json"] and d["conditions_json"])),
                         ("undecided", "simulated", True))

    def test_a_confirm_replay_no_table_answered_leaves_it_undecided(self):
        ev = self.confirm(served={}, summary={"as_of_extended": ["w0", "w1"]})
        self.assertNotIn("kept", ev)
        self.assertNotIn("dropped", ev)
        self.assertIn("undecided: none of its tables answered a query it was aimed at in its confirm replay",
                      self.err)
        self.assertIn("undecided", ev)
        self.assertEqual({r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"},
                         {"none_from_storage"})
        self.assertIn("as_of_extended (w0, w1)", self.err)
        self.assertIn("run R measure --confirm", self.err)

    def test_a_confirm_replay_a_table_answered_is_confirmed(self):
        self.assertIn("kept", self.confirm(served={"w0": "materialized"}))
        self.assertNotIn("undecided", self.err)

    def test_a_table_that_answers_no_faster_leaves_it_undecided_with_its_numbers(self):
        # The owner's choice of 2026-12-14: kept only with a measured gain where it aimed. Before, the same
        # answers from a stored table with nothing slower was kept though nothing got faster.
        ev = self.confirm({"w0": {"median_ms": 100.0}}, served={"w0": "materialized"})
        self.assertEqual(ev & {"kept", "dropped", "undecided"}, {"undecided"})
        self.assertEqual({r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"},
                         {"no_measured_gain"})
        self.assertIn("is undecided: a stored table answered the calls it was aimed at and every answer held and "
                      "nothing got slower but no call it was aimed at got faster beyond the band and the floor and "
                      "its own measured noise. Typical query 200 ms -> 200 ms, slowest 5% 300 ms -> 300 ms; 0 faster, "
                      "0 slower, 3 within (band 20%, floor 30 ms).", self.err)
        self.assertIn("stays undecided, not dropped: its answers held and nothing got slower.", self.err)
        (d,) = [r for r in self.rows("opt_decision__") if r["instrument"] == "replay"]
        self.assertEqual((d["result"], d["reason"], json.loads(d["rule_json"])["version"]),
                         ("undecided", "no_measured_gain", record.decide_rules.LATENCY_RULE_VERSION))

    def test_a_host_that_does_not_say_what_answered_leaves_it_undecided(self):
        # Nothing shows a table answered: the one latency rule does not keep
        # a candidate on an answer it cannot check.
        ev = self.confirm()
        self.assertNotIn("kept", ev)
        self.assertEqual({r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"},
                         {"answerer_unknown"})
        self.assertIn("the host reported neither servedFrom nor a path", self.err)

    def test_rows_that_differ_because_the_data_moved_do_not_refuse_it(self):
        # Every query was set aside: nothing is left to compare, so undecided.
        ev = self.confirm({"w1": {"rows_sha": "other"}}, served={"w0": "materialized"},
                          summary={"source_rows": {"s": 12}}, base={"source_rows": {"s": 10}})
        self.assertNotIn("answers_changed", ev)
        self.assertNotIn("confirmed", ev)
        # The query it was aimed at (w0, known from the run that opened it) is among them, and that is said first.
        self.assertEqual({r["reason"] for r in self.rows("opt_candidate_event__") if r["event"] == "undecided"},
                         {"data_moved"})

    def test_candidate_status_out_of_order_warns_and_records(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        cid = self.state()["candidates"]["1"]["id"]
        rc, _ = self.R("candidate-status", "--candidate", cid, "--merged", "--version", "2")
        self.assertEqual(rc, 0)
        self.assertIn("usually follows pr_opened", self.err)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "merged")
        self.assertIn((cid, "merged"), {(r["candidate_id"], r["event"]) for r in self.rows("opt_candidate_event__")})

    def test_candidate_status_outside_state_needs_target(self):
        self.assertIn("--target", self.refused("candidate-status", "--candidate", "x_2612011200_c1",
                                               "--merged", "--version", "1"))
        self.R("candidate-status", "--candidate", "x_2612011200_c1", "--merged", "--version", "1",
               "--target", "x")
        (ev,) = self.rows("opt_candidate_event__")
        self.assertEqual((ev["workflow_run_id"], ev["event"]), ("x_2612011200", "merged"))


class IncompleteBaselineReplayTest(Base):
    """P2-d: a baseline replay that did not finish is kept as a run and is never the base, so the next
    R measure is an ordinary retry. The fake refuses a baseline that did not finish, as query_replay does."""

    def setUp(self):
        super().setUp()
        import query_replay
        fake = self.fake

        def call(words, *args, **kw):
            if words[:2] == ["EVAL", "query-replay"]:
                if "--baseline" in words:
                    base = pathlib.Path(words[words.index("--baseline") + 1])
                    if query_replay.unlike_baseline(argparse.Namespace(baseline=base, cold=True, as_of=None)):
                        fake.calls.append(list(words))
                        return 1, ""  # refused before anything is timed: no run folder
                got = fake(words, *args, **kw)
                return (1, "") if fake.replay_meta.get("status") in ("incomplete", "aborted") else got
            return fake(words, *args, **kw)
        record.call = call

    def baselines(self):
        return [pathlib.Path(c[c.index("--baseline") + 1]).name if "--baseline" in c else None
                for c in self.fake.calls if c[:2] == ["EVAL", "query-replay"]]

    def test_an_incomplete_baseline_replay_is_not_the_base_and_a_retry_works(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.replay_meta = {"status": "incomplete"}
        self.assertEqual(self.R("measure")[0], 1)
        st = self.state()
        self.assertIsNone(st.get("baseline_replay"))
        self.assertEqual(st.get("base_replays") or [], [])
        self.assertEqual(st["incomplete_replays"], [f"l-{wf}-1"])
        self.assertIn(f"replay l-{wf}-1 is incomplete", self.err)
        self.assertIn("kept as a run and is not the base", self.err)
        # It is kept as a run, named as incomplete.
        (m,) = self.rows("opt_measurement__")
        self.assertEqual((m["run_id"], m["status"], m["role"]), (f"l-{wf}-1", "incomplete", "baseline"))
        self.assertIn(f"l-{wf}-1 is incomplete and is not the base", self.R("show")[1])
        # The retry is an ordinary R measure: it compares with no base, and it is the base.
        self.fake.replay_meta = {}
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(self.baselines(), [None, None])
        self.assertEqual(self.state()["baseline_replay"], f"l-{wf}-2")
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(self.baselines()[-1], f"l-{wf}-2")
        self.assertEqual(self.state()["base_replays"], [f"l-{wf}-2", f"l-{wf}-3"])
        # A later one that does not finish leaves the base where it was, and so does a resume.
        self.fake.replay_meta = {"status": "aborted"}
        self.assertEqual(self.R("measure")[0], 1)
        self.assertEqual(self.state()["baseline_replay"], f"l-{wf}-3")
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        self.assertEqual(self.state()["baseline_replay"], f"l-{wf}-3")
        self.fake.replay_meta = {}
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(self.baselines()[-1], f"l-{wf}-3")

    def test_an_incomplete_baseline_beside_a_confirm_stops_before_the_confirm_is_replayed(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure"), self.R("measure")
        self.options("fastest")
        self.R("candidate", "--option", "fastest", "--title", "store the source")
        self.R("predict", "--metric", "p95_ms", "--before", "2600", "--after", "300", "--basis", "predicted")
        self.fake.replay_meta = {"status": "incomplete"}
        before = len(self.baselines())
        self.assertEqual(self.R("measure", "--confirm", f"{wf}_c1", "--baseline-package", "untouched")[0], 1)
        self.assertIn("is incomplete", self.err)
        self.assertIn("the confirm was not replayed", self.err)
        self.assertEqual(len(self.baselines()), before + 1)  # the baseline alone: no confirm against it
        self.assertEqual(self.state()["candidates"]["1"]["last"], "predicted")


class BatchedLoadTest(Base):
    """Hosted loads wait for `R flush`, once a turn: a hosted load takes about
    13 seconds a table, and a run that loaded each batch made 46 tables."""

    def walk(self, origin, flush_each_turn):
        """An optimize-quality run over four turns: sample the logs; measure
        the base and check it; open a candidate and measure it;
        decide and record the pull request. Returns the tables loaded."""
        loaded = []

        def turn(*verbs):
            for v in verbs:
                rc, out = self.R(*v)
                loaded.extend(json.loads(l)["table"] for l in out.splitlines() if l.startswith("{"))
            if flush_each_turn:
                rc, out = self.R("flush")
                got = [json.loads(l)["table"] for l in out.splitlines() if l.startswith("{")]
                loaded.extend(got)
                if got:
                    self.R("flush", "--loaded", *got)
        logs, rows = self.tmp / "logs", self.tmp / "q.json"
        rows.write_text("[]")
        turn(("begin", "--task", "sample-logs", "--target", TARGET, "--origin", origin),
             ("sample-logs", "pick", "--rows", str(rows), "--logs", str(logs)),
             ("end",),
             ("begin", "--task", "improve-quality", "--target", TARGET))
        turn(("measure",), ("measure",), ("check",))
        turn(("candidate", "--targets", "q1,q2", "--title", "t"), ("measure",), ("measure",), ("check",))
        turn(("decide",), ("pr", "--url", "https://example.com/o/r/pull/7"), ("end",))
        return loaded

    def test_a_flush_a_turn_loads_far_fewer_tables(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: a flush writes Parquet")
        per_batch = self.walk("local", False)
        shutil.rmtree(self.out)
        shutil.rmtree(self.work)
        record_io.utcnow = lambda: self._utcnow() + datetime.timedelta(minutes=2)  # a new workflow id
        batched = self.walk("hosted", True)
        print(f"\n# tables loaded: {len(per_batch)} one per batch, {len(batched)} flushed once a turn: "
              f"{sorted(t.split('__')[0] for t in batched)}",
              file=sys.stderr)
        self.assertEqual(len(set(per_batch)), len(per_batch))
        # Each new table adds one load to every turn that writes it, so the share grows with the schema. Since the
        # facts are written as the run goes (write_facts), a turn that changed a fact also loads its owner's table.
        self.assertLessEqual(len(batched), len(per_batch) * 0.75)
        # Every row reached a loaded table, with its key, once.
        def keys(names, where):
            got = set()
            for n in names:
                flushed = self.out / "load" / f"{n}.parquet"
                if flushed.is_file():
                    got |= {(n.split("__")[0], r["key"]) for r in record_io.parquet_rows(flushed)}
                    continue
                with (self.out / f"{n}.csv").open() as h:
                    got |= {(n.split("__")[0], r["key"]) for r in csv.DictReader(h)}
            return got
        written = set()
        for f in self.out.glob("opt_*.csv"):
            with f.open() as h:
                written |= {(f.stem.split("__")[0], r["key"]) for r in csv.DictReader(h)}
        self.assertEqual(keys(batched, self.out), written)

    def test_a_merged_table_keeps_the_last_row_per_key(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: a flush writes Parquet")
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--origin", "hosted")
        rc, out = self.R("measure")
        self.assertEqual(out, "")  # nothing to load until the flush
        record_io.write(self.out, "workflow", "w_again", [{"workflow_run_id": self.state()["workflow"],
                                                        "target": TARGET, "origin": "local"}])
        rc, out = self.R("flush")
        lines = [json.loads(l) for l in out.splitlines()]
        wf = self.state()["workflow"]
        (wfl,) = [l for l in lines if l["table"].startswith("opt_workflow__")]
        self.assertEqual((wfl["filename"], wfl["keyed_table"], wfl["load_key"]),
                         (wfl["table"] + ".parquet", "opt.workflow", ["key"]))
        (row,) = record_io.parquet_rows(pathlib.Path(wfl["dir"]) / wfl["filename"])
        self.assertEqual(row["origin"], "local")
        # Every table's batches are merged, measurement's too.
        self.assertIn(f"opt_measurement__{wf}_l001", [l["table"] for l in lines])
        # A load that did not complete is printed again until confirmed.
        tables = [l["table"] for l in lines]
        self.assertEqual([json.loads(l)["table"] for l in self.R("flush")[1].splitlines()], tables)
        self.R("flush", "--loaded", *tables[1:])
        self.assertEqual([json.loads(l)["table"] for l in self.R("flush")[1].splitlines()], tables[:1])
        self.R("flush", "--loaded", tables[0])
        self.assertEqual(self.R("flush")[1], "")

    def test_resume_reads_the_state_from_the_flushed_rows(self):
        """A hosted run's rows reach storage merged, one table per flush: the
        rows, not the tables' names, are what resume reads."""
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: a flush writes Parquet")
        self.R("begin", "--task", "improve-quality", "--target", TARGET, "--origin", "hosted")
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        _, out = self.R("flush")
        before = self.state()
        loaded = [json.loads(l)["table"] for l in out.splitlines()]
        self.assertIn(f"opt_workflow_event__{before['workflow']}_l001", loaded)
        stored = self.tmp / "stored"
        shutil.copytree(self.out / "load", stored)
        shutil.rmtree(self.out)
        self.R("begin", "--resume", before["workflow"], "--rows", str(stored), "--target", TARGET,
               "--origin", "hosted")
        after = self.state()
        for k in ("seq", "step", "last_task", "baseline_check"):
            self.assertEqual(after.get(k), before.get(k), k)
        self.assertEqual(after["candidates"]["1"]["last"], "open")
        self.assertEqual(after["pending"]["n"], 2)
        self.R("measure")
        _, out = self.R("flush")
        # A resumed run's batch names carry its own tag: none is a name the
        # earlier machine loaded.
        names = [json.loads(l)["table"] for l in out.splitlines()]
        self.assertTrue(names and all(f"_l001_r{after['tag']}" in n for n in names), names)

    def test_a_resume_with_no_rows_of_the_run_refuses(self):
        """Starting over would write over the run's own rows."""
        empty = self.tmp / "empty"
        empty.mkdir()
        self.assertIn("no stored row of workflow run", self.refused("begin", "--resume", "261204070312_3fa9c1",
                                                                     "--rows", str(empty), "--target", TARGET))

    def test_print_queries_names_each_table_s_stored_source_and_never_a_derived_one(self):
        # A resume rebuilds the run's state in Python from the rows as stored. The queries named derived
        # sources of the history model: `steps` gave one row a step with no `event` column, and the resume
        # crashed; `measurements` left the search measurements out, and the resume lost the search phase. Each
        # query now names the stored table's own source, which the model exports as stored_<table>.
        _, out = self.R("begin", "--resume", "261204070312_3fa9c1", "--print-queries")
        q = {json.loads(l)["table"]: json.loads(l)["query"] for l in out.splitlines()}
        self.assertEqual(set(q), set(record.RESUME_TABLES))
        text = {form: history_model.model_text(form) for form in ("local", "hosted")}
        for table, query in q.items():
            self.assertEqual(query, f"run: {record_schema.resume_source(table)} -> {{ where: workflow_run_id = "
                                    f"'261204070312_3fa9c1'; select: *; limit: {record.RESUME_ROW_LIMIT} }}", table)
            # A table that holds a golden's content is read through named columns of its stored source
            # (the next test); every other one is read from its stored source itself.
            source = record_schema.stored_source(table)
            if table in record_schema.RESUME_SOURCES:
                continue
            self.assertEqual(record_schema.resume_source(table), source)
            for form, model in text.items():
                # The model exports the record file's source for the table under that name (a line of its one
                # import from record.malloy), that source is the table itself, and nothing else has the name.
                named = history_model.record_sources(form)[table]
                self.assertIn(f"  {source} is {named}", model, (form, table))
                self.assertRegex(model, rf"(?m)^source: {named} is \w+\.table\('[\w./]*{table}(\.parquet)?'\)", (form, table))
                self.assertNotRegex(model, rf"(?m)^source: {source} is", (form, table))
        # Every stored table is exported that way, not only the ones a resume reads.
        self.assertEqual(set(history_model.record_sources("local")), set(record_schema.SCHEMA))

    def test_no_printed_query_returns_a_column_that_can_hold_a_golden_s_content(self):
        # The rows of these queries land in a folder the conductor's session reads, and a conductor never
        # reads a held-out golden. So no printed query returns a column that can hold a golden's value, query
        # or rows, or a judge's reason, which quotes them (golden_audit.CONTENT_COLUMNS): a table that has one
        # is read through a source that leaves it out, and the model defines that source over the stored table.
        import golden_audit
        _, out = self.R("begin", "--resume", "261204070312_3fa9c1", "--print-queries")
        printed = {json.loads(l)["table"]: json.loads(l)["query"] for l in out.splitlines()}
        self.assertEqual(sorted(t for t in printed if t in golden_audit.CONTENT_COLUMNS), ["golden"])
        text = {form: history_model.model_text(form) for form in ("local", "hosted")}
        for table, query in printed.items():
            source = re.match(r"run: (\w+) -> \{ where: workflow_run_id = '[\w]+'; select: \*; limit: \d+ \}$", query)[1]
            columns = [c for c, *_ in record_schema.SCHEMA[table][1]]
            if source != record_schema.stored_source(table):
                # A source of its own, never the stored table's: the model defines it as named columns of
                # the stored table, each row as stored, and nothing else.
                columns = list(record_schema.RESUME_COLUMNS[table])
                self.assertEqual(source, record_schema.resume_source(table))
                for form, model in text.items():
                    self.assertIn(f"source: {source} is {record_schema.stored_source(table)} -> {{ select: {', '.join(columns)} }}\n",
                                  model, (form, table))
                self.assertEqual([c for c in columns if c not in [c for c, *_ in record_schema.SCHEMA[table][1]]], [])
            self.assertEqual([c for c in columns if c in golden_audit.CONTENT_COLUMNS.get(table, ())], [], table)
            # And the audit does not count the query as a read of a golden: a conductor that runs what R
            # printed is not voided for it.
            self.assertEqual([w for rx, w in golden_audit.KEY_PLACES if rx.search(query)], [], table)
        # The content columns are columns the tables have.
        for table, cols in golden_audit.CONTENT_COLUMNS.items():
            self.assertEqual([c for c in cols if c not in [c for c, *_ in record_schema.SCHEMA[table][1]]], [], table)
        # What a resume reads of a golden: which question, which revision, its status, and the run that stored it.
        self.assertEqual(record_schema.RESUME_COLUMNS, {"golden": ("workflow_run_id", "target", "qid", "revision", "status")})

    def test_a_table_cut_at_the_query_s_limit_is_refused(self):
        # Publisher cuts a query at its limit and says so only in the response. A file with as many rows as
        # the limit was cut: the resume refuses it.
        rows = self.tmp / "cut"
        rows.mkdir()
        wf = "261204070312_3fa9c1"
        (rows / "workflow.jsonl").write_text(json.dumps({"workflow_run_id": wf, "target": TARGET}) + "\n")
        with mock.patch.object(record, "RESUME_ROW_LIMIT", 3):
            (rows / "workflow_event.jsonl").write_text("".join(json.dumps(
                {"from_table": "step", "kind_key": f"{wf}|{n}|started", "key": f"step|{wf}|{n}|started",
                 "workflow_run_id": wf, "seq": n, "event": "started", "task": "improve-quality"}) + "\n" for n in range(1, 4)))
            msg = self.refused("begin", "--resume", wf, "--rows", str(rows), "--target", TARGET)
        self.assertIn("workflow_event holds 3 rows, the limit of its query", msg)
        self.assertIn("so rows may be missing", msg)

class StepStatusTest(Base):
    def test_the_next_step_ends_the_one_left_open(self):
        """A step the conductor never ended read as running in the app, then
        lost: the next step of the same run now ends it."""
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        ended = [r for r in self.rows(f"opt_step__{wf}_1_e")]
        self.assertEqual([(r["seq"], r["task"], r["status"]) for r in ended], [("1", "sample-logs", "done")])
        self.assertEqual(self.state()["step"]["seq"], 2)

    def test_begin_names_when_this_runs_own_asks_start(self):
        record_io.utcnow = lambda: datetime.datetime(2026, 12, 2, 19, 5, 30, tzinfo=datetime.timezone.utc)
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.assertIn("own asks in the logs are those since @2026-12-02 19:05:30 (UTC)", self.err)

    def test_a_caveat_is_stored_on_the_run_and_set_again_in_a_later_batch(self):
        # A run's caveat (a flaw planted for a demo, say) is on its workflow
        # row. `R caveat` writes the row again, whole, in a batch of its own,
        # because the first batch may be loaded already.
        self.R("begin", "--task", "improve-quality", "--target", TARGET, "--caveat", "Planted for a demo.")
        [first] = self.rows("opt_workflow__")
        self.assertEqual(first["caveat"], "Planted for a demo.")
        self.R("caveat", "--text", "Planted for a demo. The doc was made wrong first.")
        wf = self.state()["workflow"]
        later = self.rows(f"opt_workflow__{wf}_row1")
        self.assertEqual([r["caveat"] for r in later], ["Planted for a demo. The doc was made wrong first."])
        self.assertEqual({k: v for k, v in later[0].items() if k != "caveat"},
                         {k: v for k, v in first.items() if k != "caveat"})
        # A run begun before begin kept its row: read from its stored rows.
        st = self.state()
        del st["workflow_row"]
        (self.out / "state.json").write_text(json.dumps(st))
        self.R("caveat", "--text", "")
        self.assertEqual(self.rows(f"opt_workflow__{wf}_row2")[0]["caveat"], "")
        self.assertIn("caveat cleared", self.err)
        # The tenth rewrite is the one read, not the ninth.
        for i in range(8):
            self.R("caveat", "--text", f"edit {i + 3}")
        [row] = record_io.read_rows(self.out, "workflow", workflow_run_id=wf)
        self.assertEqual(row["caveat"], "edit 10")

    def test_a_resume_keeps_the_runs_row_whole_and_its_rewrites_in_order(self):
        # Two caveats, then a resume into a fresh out folder from the run's rows: a later rewrite starts from the
        # whole stored row (its origin, its record shape) and sorts after both rewrites before it.
        self.R("begin", "--task", "improve-quality", "--target", TARGET, "--caveat", "first")
        wf = self.state()["workflow"]
        self.R("caveat", "--text", "second")
        self.R("caveat", "--text", "third")
        rows, self.out = self.out, self.tmp / "resumed"
        self.R("begin", "--resume", wf, "--rows", str(rows), "--target", TARGET)
        self.R("caveat", "--text", "fourth")
        (new,) = record_io.read_rows(self.out, "workflow", workflow_run_id=wf)
        (old,) = record_io.read_rows(rows, "workflow", workflow_run_id=wf)
        from boxes import facts
        # Every column the run wrote (its facts are worked out from the folder's rows, which hold no step).
        own = set(record_schema.columns("workflow")) - {"caveat", facts.FACT_RULES} - {c for c, *_ in facts.COLUMNS["workflow"]}
        self.assertEqual({k: new[k] for k in own}, {k: old[k] for k in own})
        self.assertEqual(new["record_shape"], str(record_schema.RECORD_SCHEMA_VERSION))
        # Into the same folder: the resumed rewrite is read after the stored ones.
        self.out = rows
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(rows), "--target", TARGET)
        self.R("caveat", "--text", "fifth")
        self.assertEqual(record_io.read_rows(self.out, "workflow", workflow_run_id=wf)[0]["caveat"], "fifth")

    def test_a_resume_without_the_runs_workflow_row_refuses(self):
        self.baseline()
        wf = self.state()["workflow"]
        part = self.tmp / "part"
        part.mkdir()
        for f in self.out.glob(f"{record_schema.PREFIX}*.csv"):
            if record_io.table_of(f) != "workflow":
                shutil.copy2(f, part / f.name)
        (self.out / "state.json").unlink()
        msg = self.refused("begin", "--resume", wf, "--rows", str(part), "--target", TARGET)
        self.assertIn("no workflow row of workflow run", msg)
        self.assertIn("--print-queries", msg)

    def test_a_resume_of_a_run_a_newer_loop_began_refuses(self):
        # A later loop stores another record shape: this loop refuses its run rather than read it in its own.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        part = self.tmp / "part"
        shutil.copytree(self.out, part)
        for f in part.glob(f"{record_schema.PREFIX}*.csv"):
            if record_io.table_of(f) == "workflow":
                with f.open(newline="") as fh:
                    rows = list(csv.DictReader(fh))
                with f.open("w", newline="") as fh:
                    w = csv.DictWriter(fh, fieldnames=list(rows[0]))
                    w.writeheader()
                    w.writerows({**r, "record_shape": str(record_schema.RECORD_SCHEMA_VERSION + 1)} for r in rows)
        (self.out / "state.json").unlink()
        msg = self.refused("begin", "--resume", wf, "--rows", str(part), "--target", TARGET)
        self.assertIn(f"record shape {record_schema.RECORD_SCHEMA_VERSION + 1}", msg)
        self.assertIn("a newer loop", msg)

    def test_a_fill_that_fails_marks_the_run_facts_pending_until_one_succeeds(self):
        # The facts are a second write after a command's own rows. When it fails, the run's row says so
        # (facts_pending), so a reader never takes a fact left unfilled for the rules' answer.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        with mock.patch.object(record.fact_columns, "derive", side_effect=ValueError("a rule failed")):
            self.R("caveat", "--text", "first")
        self.assertIn("The stored facts were not filled", self.err)
        self.assertEqual(record_io.read_rows(self.out, "workflow", workflow_run_id=wf)[-1]["facts_pending"], "true")
        self.R("caveat", "--text", "second")
        (row,) = record_io.read_rows(self.out, "workflow", workflow_run_id=wf)
        self.assertEqual((row["caveat"], row["facts_pending"]), ("second", "false"))

class ResumeTest(Base):
    def test_resume_from_the_runs_rows(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")  # candidate run a: a half-measured check
        before = self.state()
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", before["workflow"], "--rows", str(self.out), "--target", TARGET)
        after = self.state()
        self.assertEqual(after["seq"], before["seq"])
        self.assertEqual(after["step"], before["step"])
        self.assertEqual(after["baseline_check"], 1)
        self.assertEqual(after["candidates"]["1"]["last"], "open")
        # The edit's kind is a column of the candidate's row, so a resumed run still names it.
        self.assertEqual(after["candidates"]["1"]["edit_kind"], "describe")
        self.assertIn(": open, a describe edit, targets q1", self.R("show")[1])
        self.assertEqual(after["pending"]["n"], 2)
        self.assertEqual([r["label"] for r in after["pending"]["a"]], [r["label"] for r in before["pending"]["a"]])
        # Run b, the check and the decision go on from rebuilt state.
        self.R("measure")
        self.R("check")
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q1"])  # a column, not a name
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")

    def test_resume_never_reuses_a_voided_replays_number(self):
        """Replays 1 and 2, replay 1 voided: a resume counted only replay 2,
        so the next replay was numbered 2 again."""
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure"), self.R("measure")
        self.assertEqual(self.R("void", "--run", f"l-{wf}-1", "--why", "wrong host")[0], 0)
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        self.R("measure")
        runs = sorted(r["run_id"] for r in self.rows("opt_measurement__"))
        self.assertEqual(runs, [f"l-{wf}-1", f"l-{wf}-2", f"l-{wf}-3"])

    def test_a_run_that_is_gone_refuses_with_fix(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        shutil.rmtree(self.work / "runs" / f"q-{self.state()['workflow']}-1a")
        self.assertIn("measure the baseline again", self.refused("decide"))

    def test_a_check_survives_a_new_machine_from_stored_rows(self):
        """Run a was measured on a machine that is gone: its folder and state
        are lost, its rows were stored. Run b on the new machine, then the
        check compares them from those rows."""
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        # The judge doubted q3's golden in run a, and neither run matched it:
        # a doubt the check counts, read back from the stored rows.
        self.fake.doubted[f"q-{wf}-1a"] = ["q3"]
        for side in "ab":
            self.fake.verdicts[f"q-{wf}-1{side}"] = {**self.fake.default, "q3": "no_match"}
        self.R("measure")
        stored = self.tmp / "stored"
        shutil.copytree(self.out, stored)
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        shutil.rmtree(self.out)
        self.R("begin", "--resume", wf, "--target", TARGET, "--rows", str(stored))
        self.R("measure")
        self.assertEqual(self.R("check")[0], 0)
        (ck,) = [r for r in self.rows("opt_check__")]
        self.assertEqual((ck["verdict"], ck["doubted"], ck["passed_a"], ck["passed_b"]), ("VALID", "1", "9", "9"))

    def test_flips_compared_from_stored_rows_are_unclassified(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q2": "no_match"}
        self.R("measure")
        stored = self.tmp / "stored"
        shutil.copytree(self.out, stored)
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        shutil.rmtree(self.out)
        self.R("begin", "--resume", wf, "--target", TARGET, "--rows", str(stored))
        self.R("measure")
        self.R("check")
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["flips"]), ("unverified", "unclassified_flips", "1"))
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["SCRIPT", "flip_triage.py"]])

    def test_a_lost_run_with_no_stored_rows_refuses_with_fix(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        stored = self.tmp / "stored"
        shutil.copytree(self.out, stored)
        for f in [*stored.glob("opt_verdict__*.csv"), *self.out.glob("opt_verdict__*.csv")]:
            f.unlink()  # the run's verdicts never reached storage
        self.R("begin", "--resume", wf, "--target", TARGET, "--rows", str(stored))
        self.R("measure")
        self.assertIn("R check --abandon", self.refused("check"))

    def test_a_runs_objective_is_set_once_and_a_resume_keeps_it(self):
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()) as err:
            record.parser().parse_args(["begin", "--task", "improve-quality", "--objective", "right_answers"])
        for name in record.loop_rules.RUN_OBJECTIVES:
            self.assertIn(name, err.getvalue())
        self.assertIn("--objective is for a quality run", self.refused(
            "begin", "--task", "improve-latency", "--target", TARGET, "--objective", "first_search"))
        self.R("begin", "--task", "improve-quality", "--target", TARGET, "--objective", "first_search")
        wf = self.state()["workflow"]
        self.assertEqual([r["objective"] for r in self.rows("opt_workflow__")], ["first_search"])
        self.assertIn("objective: first_search (", self.R("show")[1])
        self.assertIn("began with the objective first_search, not answer_quality", self.refused(
            "begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET, "--objective", "answer_quality"))
        self.resume()
        self.assertIn("objective: first_search (", self.R("show")[1])
        self.R("end")
        self.assertIn("# objective: first_search (", self.err)

    def test_a_stored_run_with_no_objective_reads_as_the_default(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        (f,) = self.out.glob("opt_workflow__*.csv")
        rows = list(csv.DictReader(f.read_text().splitlines()))
        with f.open("w", newline="") as out:
            w = csv.DictWriter(out, [k for k in rows[0] if k != "objective"], extrasaction="ignore")
            w.writeheader(), w.writerows(rows)
        self.resume()
        self.assertIn("objective: answer_quality (", self.R("show")[1])


class FirstPinSurvivesResumeTest(Base):
    """P1-4: what a run pinned when it began (each golden's hash, who signs off) is in its record, so a
    resume reads it back and never takes it from the set as it is now."""

    def repair(self, n: int = 1) -> str:
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines() if x.strip()]
        cases[n]["golden"] = {**cases[n]["golden"], "rubric": "a repaired rubric"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        return cases[n]["qid"]

    def resume(self) -> str:
        wf = self.state()["workflow"]
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        return wf

    def test_a_golden_repaired_before_a_resume_is_still_caught_and_set_aside(self):
        """Begin with golden A, repair to B, resume: the first pin is still A."""
        self.baseline()
        first = dict(self.state()["first_pin"])
        q = self.repair()
        self.resume()
        self.assertEqual(self.state()["first_pin"], first)
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(list(rep["standing"]["awaiting_signoff"]), [q])
        self.assertIsNone(rep["standing"]["questions"][q]["reading"])
        # The keep rule is handed the same first pin.
        a = argparse.Namespace(out=self.out, set_dir=self.set)
        self.assertEqual(json.loads(record.first_pin(a, record.State.load(self.out)).read_text()), first)

    def test_a_signoff_setting_changed_before_a_resume_is_refused(self):
        setting = {"by": "person", "turnedOnBy": ""}
        with mock.patch.object(record, "signoff_now", lambda a: dict(setting)):
            self.baseline()
            self.judged()
            setting.update(by="review_agent", turnedOnBy="the conductor")
            self.resume()
            self.assertEqual(self.state()["signoff"], {"by": "person", "turnedOnBy": ""})
            said = self.refused("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("the set's [signoff] setting changed during this run (it was person; it is now "
                      "review_agent, turned on by the conductor)", said)


    def test_what_r_starts_is_told_where_the_runs_pin_is(self):
        """An answer run R starts writes who signs off into its run.json, and golden_routes.py resolve asks
        who may settle a value: both read the open run's pin, from the out folder R names for them."""
        from boxes import pin
        setting = {"by": "person", "turnedOnBy": ""}
        with mock.patch.object(record, "signoff_now", lambda a: dict(setting)), \
                mock.patch.dict(os.environ, {"R_OUT": "somewhere-else"}):
            self.baseline()
            self.assertEqual(os.environ["R_OUT"], str(self.out.resolve()))
            on = {"by": "review_agent", "turned_on_by": "the conductor"}
            self.assertEqual(pin.run_signoff(on)[0], {"by": "person", "turnedOnBy": ""})
            self.R("end")
            self.assertEqual(pin.run_signoff(on)[0], {"by": "review_agent", "turnedOnBy": "the conductor"})

    def test_begin_writes_the_pins_once_and_nothing_writes_them_again(self):
        self.baseline()
        st = self.state()
        pins = self.rows("opt_golden_pin__")
        self.assertEqual({r["qid"]: r["golden_sha"] for r in pins}, st["first_pin"])
        self.assertEqual({(r["pin"], r["why"]) for r in pins}, {("1", "begin")})
        (wf,) = self.rows("opt_workflow__")
        self.assertEqual((wf["signoff_by"], wf["signoff_turned_on_by"]), ("person", ""))
        before = {f.name: f.read_bytes() for f in self.out.glob("opt_workflow_event__gp_*.csv")}
        # A caveat writes the workflow row again: who signs off is copied, never read again.
        with mock.patch.object(record, "signoff_now", lambda a: {"by": "review_agent", "turnedOnBy": "x"}):
            self.R("caveat", "--text", "a planted flaw")
            self.repair()
            self.R("show")
        self.assertEqual({r["signoff_by"] for r in self.rows("opt_workflow__")}, {"person"})
        self.assertEqual({f.name: f.read_bytes() for f in self.out.glob("opt_workflow_event__gp_*.csv")}, before)

    def test_a_pin_a_rename_moved_is_a_row_of_its_own_and_a_resume_takes_it(self):
        self.baseline()
        a = argparse.Namespace(out=self.out, set_dir=self.set)
        q = self.repair()
        with contextlib.redirect_stdout(io.StringIO()):
            record.repin(a, record.State.load(self.out), q)  # what R repair does for a rename the model made
        moved = self.state()["first_pin"]
        rows = sorted((r["pin"], r["why"]) for r in self.rows("opt_golden_pin__") if r["qid"] == q)
        self.assertEqual(rows, [("1", "begin"), ("2", "rename")])
        self.resume()
        self.assertEqual(self.state()["first_pin"], moved)
        self.assertEqual(self.state()["pin_n"], {q: 2})
        self.assertEqual(json.loads(self.R("show", "--json")[1])["standing"]["awaiting_signoff"], {})

    def older_record(self) -> str:
        """A run recorded before the pins were stored: no golden_pin row, no sign-off setting on its row."""
        self.baseline()
        for f in self.out.glob("opt_workflow_event__gp_*.csv"):
            f.unlink()
        (f,) = self.out.glob("opt_workflow__*.csv")
        with f.open(newline="") as h:
            rows = [{**r, "signoff_by": "", "signoff_turned_on_by": ""} for r in csv.DictReader(h)]
        record_io.write_csv(f, record_schema.columns("workflow"), rows)
        return self.repair()

    def test_a_record_with_no_pin_says_so_and_takes_none_from_the_set_as_it_is_now(self):
        q = self.older_record()
        with mock.patch.object(record, "signoff_now", lambda a: {"by": "review_agent", "turnedOnBy": "ana"}):
            self.resume()
            said = self.err
            st = self.state()
            self.assertEqual((st["first_pin"], st["first_pin_unknown"]), ({}, True))
            self.assertEqual((st["signoff"], st["signoff_unknown"]), ({"by": "person", "turnedOnBy": ""}, True))
            self.assertIn("first pin unknown: the record of workflow run", said)
            self.assertIn("It is not taken from the set as it is now", said)
            self.assertIn("does not hold the sign-off setting it began with", said)
            self.assertIn("read as the strictest", said)
            rep = json.loads(self.R("show", "--json")[1])
            # Nothing shows a change, so nothing is set aside; every question is named as unknown instead.
            self.assertEqual(rep["standing"]["awaiting_signoff"], {})
            self.assertEqual(rep["standing"]["first_pin_unknown"], {"questions": len(QIDS), "working": QIDS})
            self.assertIn(f"first pin unknown for {len(QIDS)} question(s)", rep["standing"]["line"])
            self.assertIn(q, rep["standing"]["first_pin_unknown"]["working"])
            # A decision later does not pin the set as it is then, either.
            a = argparse.Namespace(out=self.out, set_dir=self.set)
            self.assertEqual(json.loads(record.first_pin(a, record.State.load(self.out)).read_text()), {})
            self.assertEqual(self.rows("opt_golden_pin__"), [])
            # The strictest setting: the review agent the set now names signs nothing in this run, and
            # a candidate is not refused for a change nothing can show.
            self.assertEqual(record.signoff_in_force(a, record.State.load(self.out)),
                             {"by": "person", "turnedOnBy": ""})
            self.judged()
            self.R("candidate", "--targets", "q1", "--title", "t")

    def test_a_take_over_restores_the_pins_from_the_rows(self):
        from boxes import pin
        self.baseline()
        first = dict(self.state()["first_pin"])
        self.R("end")
        st = self.state()
        st["first_pin"], st["signoff"] = {q: "not what it began with" for q in first}, None
        (self.out / "state.json").write_text(json.dumps(st))
        with mock.patch.multiple(pin, served_hash=lambda server: "c0ffee",
                                 server_of=lambda set_dir: argparse.Namespace()):
            self.R("begin", "--take-over")
        self.assertEqual(self.state()["first_pin"], first)
        self.assertEqual(self.state()["signoff"], {"by": "person", "turnedOnBy": ""})

    def test_a_run_that_leads_into_improve_quality_pins_when_that_step_begins(self):
        self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.assertNotIn("first_pin", self.state())
        self.assertEqual(self.rows("opt_golden_pin__"), [])
        self.R("begin", "--task", "improve-quality")
        self.assertEqual(sorted(self.state()["first_pin"]), sorted(QIDS))
        self.assertEqual(len(self.rows("opt_golden_pin__")), len(QIDS))


class AbandonTest(Base):
    def test_an_open_check_can_be_abandoned(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")  # run a only
        self.assertEqual(self.R("check", "--abandon")[0], 0)
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"], ck["check_n"]), ("INVALID", "abandoned", "1"))
        self.assertEqual({r["side"] for r in self.rows("opt_check_run__")}, {"a"})
        self.assertIsNone(self.state()["pending"])
        # The next measure starts check 2 with run a.
        self.R("measure")
        self.assertEqual((self.state()["pending"]["n"], len(self.state()["pending"]["a"])), (2, 1))

    def test_abandon_works_when_the_run_folder_is_gone(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        shutil.rmtree(self.work / "runs" / f"q-{wf}-1a")
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        self.assertEqual(self.R("check", "--abandon")[0], 0)
        self.assertEqual(self.rows("opt_check__")[-1]["failed_test"], "abandoned")

    def test_an_incomplete_run_is_run_again_by_the_next_measure(self):
        self.fake.attempt, self.fake.score = {"cost_usd": 0.2}, {"judge_cost_usd": 0.1}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]

        def incomplete():
            for d in (self.work / "runs").iterdir():
                m = json.loads((d / "run.json").read_text())
                (d / "run.json").write_text(json.dumps({**m, "status": "incomplete"}))
        self.fake.after_run = incomplete
        self.assertEqual(self.R("measure")[0], 1)
        self.assertIn("R check --abandon", self.err)
        self.fake.after_run = None
        calls = len(self.fake.calls)
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(len(self.fake.calls), calls + 1)
        self.assertEqual([r["status"] for r in self.state()["pending"]["a"]], ["complete"])
        # The unfinished run's folder is kept, out of runs/.
        self.assertTrue((self.work / "set-aside" / f"q-{wf}-1a-1" / "run.json").is_file())
        # What its answers cost is still spent (paid run 10: the spend dropped an aborted run's $0.81 when R
        # set it aside): the run's spend holds both the run set aside and the one that replaced it.
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        aside = sum(record.run_costs(self.work / "set-aside" / f"q-{wf}-1a-1")[:2])
        again = sum(record.run_costs(self.work / "runs" / f"q-{wf}-1a")[:2])
        self.assertEqual((round(aside, 2), round(again, 2)), (3.0, 3.0))
        steps = dict(record.spend_by_step(a, st))
        (label,) = [k for k in steps if k.startswith("runs set aside unfinished and run again")]
        self.assertAlmostEqual(steps[label], aside, places=4)
        self.assertAlmostEqual(record.spent_usd(a, st), 6.0, places=2)

    def test_an_interrupted_attempt_set_aside_reads_as_a_first_attempt_with_no_score(self):
        # Its step had no end, so it read done, with the later attempt's score beside it.
        self.R("begin", "--task", "measure-quality", "--target", TARGET)

        def killed():
            (d,) = (self.work / "runs").iterdir()
            m = json.loads((d / "run.json").read_text())
            (d / "run.json").write_text(json.dumps({**m, "status": None}))
            shutil.rmtree(d / "artifacts")   # stopped before its answers were saved
            raise KeyboardInterrupt
        self.fake.after_run = killed
        with self.assertRaises(KeyboardInterrupt):
            self.R("measure")
        self.fake.after_run = None
        self.assertEqual(self.R("measure")[0], 0)
        rows = [r for r in self.model("run: timeline -> { select: seq, label, status, detail, what }") if r["what"] == "step"]
        first, second = sorted(rows, key=lambda r: r["seq"])
        self.assertEqual((first["status"], first["detail"]), ("retried", None))
        self.assertTrue(first["label"].startswith("First attempt to measure "), first)
        self.assertEqual((second["status"], second["detail"]), ("done", "10 of 10 right"))

    def test_a_run_set_aside_keeps_its_measurement_row_under_the_name_of_its_folder(self):
        """Paid run 10 (FeederWatch): an aborted run was recorded, set aside and run again under the same
        label. The new run's measurement row replaced the first one's, so the first run's Scorecard named
        a Measurement with no row, and the history read it as a second Scorecard of the new run."""
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        label = f"q-{wf}-1a"

        def incomplete():
            for d in (self.work / "runs").iterdir():
                m = json.loads((d / "run.json").read_text())
                (d / "run.json").write_text(json.dumps({**m, "status": "incomplete"}))
        self.fake.after_run = incomplete
        self.fake.run_meta[label] = {"started": "2030-01-01T00:00:00+00:00"}
        self.assertEqual(self.R("measure")[0], 1)
        (first,) = record_io.read_rows(self.out, "measurement", run_id=label)
        cards = {r["scorecard_id"] for r in record_io.read_rows(self.out, "scorecard", measurement_id=first["measurement_id"])}
        self.assertTrue(cards)
        first_rows = {t: record_io.read_rows(self.out, t, run_id=label) for t in ("tool_call", "message")}
        self.assertTrue(all(first_rows.values()))
        self.fake.after_run = None
        # The run made again is another Measurement: it started later.
        self.fake.run_meta[label] = {"started": "2031-01-01T00:00:00+00:00"}
        self.assertEqual(self.R("measure")[0], 0)
        rows = {r["run_id"]: r for r in record_io.read_rows(self.out, "measurement", workflow_run_id=wf)}
        # The label is the new run's. The run set aside keeps its row, under the name of its folder.
        self.assertEqual(set(rows), {label, f"{label}-1"})
        self.assertNotEqual(rows[label]["measurement_id"], first["measurement_id"])
        aside = rows[f"{label}-1"]
        self.assertEqual((aside["measurement_id"], aside["status"], aside["started_at"]),
                         (first["measurement_id"], first["status"], first["started_at"]))
        # It is no try of a check: the label's new run is.
        self.assertEqual((aside["check_n"], aside["side"]), ("", ""))
        self.assertEqual({r["qid"] for r in record_io.read_rows(self.out, "measurement_item", run_id=f"{label}-1")},
                         {r["qid"] for r in record_io.read_rows(self.out, "measurement_item", run_id=label)})
        # Its search rows too, though R writes the new run's before its Measurement.
        for t in ("tool_call", "message"):
            self.assertEqual(len(record_io.read_rows(self.out, t, run_id=f"{label}-1")), len(first_rows[t]), t)
        # Every Scorecard names a Measurement that has a row, and the new run's own is not the first run's.
        from boxes import store as box_store
        known = {r["measurement_id"] for r in rows.values()}
        self.assertEqual([r["scorecard_id"] for r in record_io.read_rows(self.out, "scorecard")
                          if r["measurement_id"] not in known], [])
        st = box_store.Store(self.out, TARGET)
        self.assertNotIn(st.run_scorecard_row(label)["scorecard_id"], cards)
        self.assertIn(st.run_scorecard_row(f"{label}-1")["scorecard_id"], cards)
        # Resuming reads the same check: one run a, the label's.
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        self.assertEqual([r["label"] for r in self.state()["pending"]["a"]], [label])
        # Recording the label again with the Measurement it holds, or with one already kept under another
        # name, stores nothing more.
        later = "2031-01-01T00:00:00+00:00"
        self.assertIsNone(st.keep_replaced(label, rows[label]["measurement_id"], later))
        st.put("measurement", label, [{c: first.get(c) or None for c in record_schema.columns("measurement")[1:]}])
        self.assertIsNone(st.keep_replaced(label, rows[label]["measurement_id"], later))
        # The same run recorded again is not another run: it started when the stored one did.
        st.put("measurement", label, [{c: rows[label].get(c) or None for c in record_schema.columns("measurement")[1:]}])
        self.assertIsNone(st.keep_replaced(label, "ms-recorded-again", later))
        self.assertEqual({r["run_id"] for r in record_io.read_rows(self.out, "measurement", workflow_run_id=wf)},
                         {label, f"{label}-1"})

    def test_a_run_whose_rows_were_stored_is_not_measured_again_under_its_label(self):
        # Its batches were loaded (or printed for a host to load): a keyed load cannot take a row back, so a row of
        # the first run the new one does not write again would stay under the label as the new run's.
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        label = f"q-{wf}-1a"

        def incomplete():
            for d in (self.work / "runs").iterdir():
                m = json.loads((d / "run.json").read_text())
                (d / "run.json").write_text(json.dumps({**m, "status": "incomplete"}))
        self.fake.after_run = incomplete
        self.assertEqual(self.R("measure")[0], 1)
        self.fake.after_run = None
        mine = [f.name for f in self.out.glob(f"{record_schema.PREFIX}*.csv") if record.batch_names_run(f, label)]
        self.assertTrue(mine)
        (self.out / ".loaded").write_text("".join(f"{n}\tstore\tsha\n" for n in mine))
        calls = len(self.fake.calls)
        msg = self.refused("measure")
        self.assertIn(f"{label} ended 'incomplete' and would be measured again under the same label, but", msg)
        self.assertIn("already stored", msg)
        self.assertIn("R check --abandon", msg)
        self.assertEqual(len(self.fake.calls), calls)

    def test_a_run_a_person_judged_is_not_measured_again_under_its_label(self):
        # An override of the unfinished run is keyed on its label. Measured again, the label is the new run's,
        # and the override would read as a judgement of the new run's answer: R refuses before it pays.
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        label = f"q-{wf}-1a"

        def incomplete():
            for d in (self.work / "runs").iterdir():
                m = json.loads((d / "run.json").read_text())
                (d / "run.json").write_text(json.dumps({**m, "status": "incomplete"}))
        self.fake.after_run = incomplete
        self.assertEqual(self.R("measure")[0], 1)
        self.fake.after_run = None
        self.R("override", "--run", label, "--qid", "q1", "--outcome", "pass", "--reviewer", "a person",
               "--why", "the golden rounds; the answer is right")
        calls = len(self.fake.calls)
        msg = self.refused("measure")
        self.assertIn(f"{label} ended 'incomplete' and would be measured again under the same label, but "
                      f"answer_override row(s) name it", msg)
        self.assertIn("R check --abandon", msg)
        self.assertEqual(len(self.fake.calls), calls)
        self.assertTrue((self.work / "runs" / label / "run.json").is_file())

    def test_a_run_that_crashed_after_its_answers_were_paid_for_is_sent_to_the_free_rebuild(self):
        """Paid run 6, item 1: the run crashed writing its ledger, after every answer and verdict was paid
        for. R said "R measure runs it again", which would have paid for all of it again."""
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        label = f"q-{wf}-1a"

        def crashed():
            d = self.work / "runs" / label
            m = json.loads((d / "run.json").read_text())
            (d / "run.json").write_text(json.dumps({k: v for k, v in m.items() if k != "status"}))
            (d / "events.jsonl").unlink()
        self.fake.after_run = crashed
        self.fake.rc_for[label] = 1
        self.assertEqual(self.R("measure")[0], 1)
        self.assertIn(f"{label} stopped before it recorded how it ended, after 10 answer(s) and 10 verdict(s) "
                      f"were paid for and saved", self.err)
        self.assertIn("Do not run R measure yet. Fix: rebuild the run from what is saved: R exec -- EVAL run "
                      f"--set {self.set} --label {label} --out {self.work / 'runs' / label} --rebuild "
                      f"--skip-golden-check --no-coverage --conducted. It calls no model.", self.err)
        self.assertNotIn("R measure runs it again", self.err)
        # Measuring again is refused, pays for nothing and leaves the paid run where the rebuild reads it.
        self.fake.after_run = None
        calls = len(self.fake.calls)
        msg = self.refused("measure")
        self.assertIn("Measuring it again would pay for them again", msg)
        self.assertIn("--rebuild --skip-golden-check --no-coverage", msg)
        self.assertEqual(len(self.fake.calls), calls)
        self.assertFalse((self.work / "set-aside").exists())
        self.assertTrue((self.work / "runs" / label / "artifacts" / "q1" / "answerer.jsonl").is_file())
        # Rebuilt (the fake writes a complete run in place), the same command records it and asks nothing.
        self.fake(["EVAL", "run", "--set", str(self.set), "--label", label, "--out",
                   str(self.work / "runs" / label), "--rebuild"], None)
        calls = len(self.fake.calls)
        self.assertEqual(self.R("measure")[0], 0)
        self.assertEqual(len(self.fake.calls), calls)
        self.assertEqual([r["status"] for r in self.state()["pending"]["a"]], ["complete"])

    def test_a_crashed_run_with_no_verdict_saved_is_judged_again_not_answered_again(self):
        d = self.work / "runs" / "q-x-1a"
        (d / "artifacts" / "q1").mkdir(parents=True)
        (d / "run.json").write_text("{}")
        (d / "artifacts" / "q1" / "answerer.jsonl").write_text("{}")
        a = argparse.Namespace(set_dir=self.set)
        said, fix = record.stopped_after_paying(a, d, 1)
        self.assertIn("after 1 answer(s) and 0 verdict(s) were paid for", said)
        self.assertIn("--rejudge --skip-golden-check --no-coverage --conducted. It pays for the judging only", fix)
        # Short of answers, or ended by its own account, it is run again as before.
        self.assertIsNone(record.stopped_after_paying(a, d, 2))
        (d / "run.json").write_text('{"status": "incomplete"}')
        self.assertIsNone(record.stopped_after_paying(a, d, 1))

    def test_nothing_to_abandon(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("no check is open", self.refused("check", "--abandon"))


class RecoverTest(Base):
    """R check --recover (reference/measurement.md, "Voided answers"): a
    check INVALID only because answers were voided answers just those again,
    once, and is taken again on the same runs."""

    def voided_baseline(self, qids=("q3",), reason="answerer_truncated"):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        b = f"q-{wf}-1b"
        self.fake.verdicts[b] = {**self.fake.default, **{q: None for q in qids}}
        self.fake.reasons[b] = {q: reason for q in qids}
        self.R("measure"), self.R("measure"), self.R("check")
        return wf, b

    def test_measure_asks_the_harness_to_recover(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        self.R("measure")
        self.assertIn("--recover", self.fake.calls[-1])

    def test_a_voided_answer_is_answered_again_and_the_check_taken_again(self):
        wf, b = self.voided_baseline()
        (ck,) = self.rows("opt_check__")
        self.assertEqual((ck["verdict"], ck["failed_test"]), ("INVALID", "unscored,voided"))
        self.assertIn("R check --recover answers each once more", self.err)
        # The harness answers q3 again; this time it finishes, and is judged.
        self.fake.verdicts[b] = dict(self.fake.default)
        self.fake.reasons[b] = {}
        self.fake.recovered[b] = ["q3"]
        calls = len(self.fake.calls)
        self.assertEqual(self.R("check", "--recover")[0], 0)
        runs = [c for c in self.fake.calls[calls:] if c[:2] == ["EVAL", "run"]]
        self.assertEqual(len(runs), 1)  # only the run with a voided answer
        self.assertEqual([runs[0][runs[0].index("--label") + 1], "--rebuild" in runs[0], "--recover" in runs[0]],
                         [b, True, True])
        checks = sorted(self.rows("opt_check__"), key=lambda r: int(r["check_n"]))
        self.assertEqual([(c["check_n"], c["verdict"]) for c in checks], [("1", "INVALID"), ("2", "VALID")])
        self.assertIn(f"# recovered: 1 answer(s) voided once and answered again", self.err)
        self.assertIn(f"{b}: q3 (out of turns)", self.err)
        st = self.state()
        self.assertEqual((st["baseline_check"], st["checks"]["2"]["b"]), (2, [b]))
        # The same measurement, written again: its rows now belong to check 2.
        self.assertEqual({r["check_n"] for r in self.rows("opt_measurement__")}, {"2"})
        self.R("candidate", "--targets", "q1", "--title", "t")  # a VALID baseline

    def test_a_held_out_answer_answered_again_is_counted_and_never_named(self):
        """Both `R measure` (it answers a voided answer once more itself) and `R check --recover` listed each
        with why it was voided."""
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "split": "holdout" if q == "q9" else "dev"}) + "\n" for q in QIDS))
        wf, b = self.voided_baseline(qids=("q3", "q9"))
        self.assertNotIn("q9", self.err)
        self.R("check", "--recover")
        self.assertIn("q3 (out of turns), 1 held out", self.err)
        self.assertNotIn("q9", self.err)
        said = io.StringIO()
        with mock.patch.object(record, "call", lambda *a, **k: (0, "")), contextlib.redirect_stderr(said):
            a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                            "--workdir", str(self.work)])
            record.auto_recover(a, record.State.load(self.out), [b])
        self.assertIn("once more before the check: q3 (out of turns), 1 held out", said.getvalue())

    def test_still_voided_after_its_second_attempt_stays_invalid(self):
        wf, b = self.voided_baseline()
        self.fake.recovered[b] = ["q3"]  # answered again, out of turns again
        self.R("check", "--recover")
        checks = sorted(self.rows("opt_check__"), key=lambda r: int(r["check_n"]))
        self.assertEqual((checks[-1]["verdict"], checks[-1]["failed_test"]), ("INVALID", "unscored,voided"))
        self.assertIn("Each was answered twice: the harness is at fault", self.err)
        # Nothing is answered a third time.
        calls = len(self.fake.calls)
        self.R("check", "--recover")
        self.assertEqual([c for c in self.fake.calls[calls:] if c[:2] == ["EVAL", "run"]], [])

    def test_answers_recovered_on_another_model_are_refused_by_measure_too(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        b = f"q-{self.state()['workflow']}-1b"
        self.fake.verdicts[b] = {**self.fake.default, "q3": None}
        self.fake.reasons[b] = {"q3": "answerer_truncated"}
        self.fake.run_meta[b] = {"packageSha": "s1"}
        fake = self.fake

        def call(words, env_file, capture=False):
            if "--rebuild" in words:
                fake.run_meta[b] = {"packageSha": "s2"}  # the model changed under the run
            return fake(words, env_file, capture)
        record.call = call
        self.R("measure")
        self.assertIn("answered on another", self.refused("measure"))

    def test_recovery_stays_inside_the_budget(self):
        # R measure's own recovery skips what the budget cannot pay for, and says so.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        b = f"q-{wf}-1b"
        self.fake.verdicts[b] = {**self.fake.default, "q3": None}
        self.fake.reasons[b] = {"q3": "answerer_truncated"}
        self.R("measure")
        # Room for run b's answers, which then spend all of it.
        ns = argparse.Namespace(out=self.out, workdir=self.work, set_dir=self.set)
        st = record.State.load(self.out)
        st["budget_usd"] = record.spent_usd(ns, st) + len(QIDS) * record.answer_cost(ns) + 0.001
        st.save()
        fake = self.fake

        def call(words, env_file, capture=False):
            rc = fake(words, env_file, capture)
            if b in words and "--rebuild" not in words:
                with (self.work / "runs" / b / "events.jsonl").open("a") as f:
                    f.write(json.dumps({"kind": "attempt", "qid": "q0", "sample": 9, "cost_usd": 100}) + "\n")
            return rc
        record.call = call
        calls = len(self.fake.calls)
        self.R("measure")
        self.assertEqual([c for c in self.fake.calls[calls:] if "--rebuild" in c], [])
        self.assertIn("not answered again: it would cost about", self.err)
        # R check --recover refuses it, as every paid step past the budget is.
        self.R("check")
        said = self.refused("check", "--recover")
        self.assertIn(f"answering 1 voided answer(s) of {b} again would cost about", said)
        self.assertIn("Reason code: budget_reached", said)
        self.assertEqual([c for c in self.fake.calls[calls:] if "--rebuild" in c], [])

    def test_more_than_half_voided_is_refused(self):
        self.voided_baseline(qids=QIDS[:6], reason="contaminated")
        self.assertIn("broken harness", self.refused("check", "--recover"))

    def test_a_check_invalid_for_another_reason_is_not_recovered(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        missed = {**self.fake.default, **{q: "no_match" for q in ("q1", "q2", "q3")}}
        self.fake.verdicts[f"q-{wf}-1a"] = self.fake.verdicts[f"q-{wf}-1b"] = missed
        self.fake.doubted[f"q-{wf}-1b"] = ["q1", "q2", "q3"]
        self.R("measure"), self.R("measure"), self.R("check")
        self.assertIn("only because answers were voided", self.refused("check", "--recover"))

    def test_a_judged_answer_is_never_voided(self):
        # A wrong answer from a run that finished has a verdict: nothing to
        # answer again, however the flip was classed.
        d = self.work / "runs" / "x"
        d.mkdir(parents=True)
        (d / "run.json").write_text("{}")
        (d / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in (
            {"kind": "score", "qid": "a", "verdict": "no_match"},
            {"kind": "score", "qid": "b", "verdict": None, "reason": "golden_provisional"},
            {"kind": "score", "qid": "c", "verdict": None, "reason": "environment_failure: server_dead"},
            {"kind": "score", "qid": "d", "verdict": None, "reason": "contaminated"})))
        self.assertEqual(record.voided_attempts(d), ({"c": "failed", "d": "contaminated"}, {}))


class ServedGuardTest(Base):
    """What the model server serves, checked before every measurement."""

    def setUp(self):
        super().setUp()
        (self.set / "eval.toml").write_text('[model]\nenvironment = "box"\npackage = "%s"\n'
                                            'publisher = "http://box"\n' % TARGET)
        self.served = {TARGET: {"m.malloy": "source: s is d.table('x')"}, "optimize-agents": {}}
        self.published = {TARGET: {"m.malloy": "source: s is d.table('x')"}}
        self._http = record.publisher_rest.get_json
        record.publisher_rest.get_json = self.http
        # How long one load must hold before a measurement (files_served): no fake load here needs the second.
        settle = mock.patch.object(record, "WATCH_SETTLE_S", 0.0)
        settle.start()
        self.addCleanup(settle.stop)

    def tearDown(self):
        record.publisher_rest.get_json = self._http
        super().tearDown()

    watch = {"enabled": True, "environmentName": "box"}
    index = [{"status": "ready"}]  # what embedding-index answers, one per read; the last repeats
    loads: list = []  # what the package's status answers (its served load), one per read; the last repeats

    old_server = False  # a server older than 0.27.0: no watchedEnvironment, and the watch-mode route

    def http(self, base, path, timeout=30):
        if path == "api/v0/status":
            if isinstance(self.watch, Exception):
                raise self.watch
            if self.old_server or not self.watch.get("enabled"):
                return {}
            return {"watchedEnvironment": self.watch["environmentName"]}
        if path.endswith("watch-mode/status"):
            if not self.old_server:
                raise OSError("HTTP Error 404: Not Found")  # removed in 0.27.0
            return self.watch
        if path.endswith(f"/packages/{TARGET}/status") and self.loads:
            return self.loads.pop(0) if len(self.loads) > 1 else self.loads[0]
        if path.endswith("/embedding-index"):
            got = self.index.pop(0) if len(self.index) > 1 else self.index[0]
            if isinstance(got, Exception):
                raise got
            return got
        pkgs = self.served if base == "http://box" else self.published
        path, _, asked = path.partition("?")
        if "includeHidden" in asked:
            raise urllib.error.HTTPError("u", 400, "Bad Request", {}, None)  # a server that hides them
        parts = path.split("/")
        if path.endswith("/packages"):
            return [{"name": n} for n in pkgs]
        pkg = parts[5]
        if parts[-1] == "models":
            return [{"path": m} for m in pkgs[pkg]]
        return {"sourceText": pkgs[pkg][urllib.parse.unquote(parts[-1])]}

    def test_an_improve_loop_needs_a_model_server_that_watches_the_target(self):
        self.watch = {"enabled": False, "environmentName": ""}
        msg = self.refused("begin", "--task", "improve-quality", "--target", TARGET)
        self.assertIn("not in watch mode", msg)
        self.assertIn("--watch-env box (on a release before 0.28.0", msg)
        self.assertFalse((self.out / "state.json").exists())  # nothing recorded
        self.watch = {"enabled": True, "environmentName": "other"}
        self.assertIn("it watches other", self.refused("begin", "--task", "improve-latency", "--target", TARGET))

    def test_a_watched_target_or_a_measurement_alone_begins(self):
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET)[0], 0)
        self.watch = {"enabled": False, "environmentName": ""}
        shutil.rmtree(self.out)
        self.assertEqual(self.R("begin", "--task", "measure-quality", "--target", TARGET)[0], 0)
        # A hosted run edits a host's draft, not a watched folder.
        shutil.rmtree(self.out)
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET,
                                "--origin", "hosted")[0], 0)

    def test_a_server_older_than_0_27_answers_from_its_watch_mode_route(self):
        self.old_server = True
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET)[0], 0)
        shutil.rmtree(self.out)
        self.watch = {"enabled": True, "environmentName": "other"}
        self.assertIn("it watches other", self.refused("begin", "--task", "improve-latency", "--target", TARGET))

    def test_an_unreadable_watch_status_is_a_note_not_a_refusal(self):
        self.watch = OSError("connection refused")
        self.assertEqual(self.R("begin", "--task", "improve-quality", "--target", TARGET)[0], 0)
        self.assertIn("cannot read", self.err)

    def test_a_clean_server_measures(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)

    def test_a_measure_on_an_index_that_is_not_whole_is_refused_before_anything_is_paid_for(self):
        """Paid run 10: checks ran against whatever index they met (281 rows, 131 with most questions missing,
        77 with no vectors). R reads the build's report before a measurement and refuses a partial one."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built(questions={"written": 9, "reused": 0, "missing": 59})]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        msg = self.refused("measure")
        self.assertIn(f"{TARGET}'s search index is not whole: 59 of its 68 fields have no question written. "
                      f"Nothing was measured and nothing was paid for.", msg)
        self.assertIn("embedding-index", msg)
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])
        # A step the build skipped for want of a model, on a server with one, needs a person's reason.
        self.index = [pin_rules_test.built(questions={"nodes": 68, "written": 0, "reused": 0, "missing": 68,
                                                      "skipped": "retrieval.fcj.questions is false"})]
        with mock.patch.object(record, "live_search_mode", lambda a: "semantic+model"):
            msg = self.refused("measure")
            self.assertIn("no question was written, and this run's server has a model", msg)
            self.assertIn('--index-as-is "<the reason>"', msg)
            self.assertEqual(self.R("measure", "--index-as-is", "questions are off on this server")[0], 0)
        self.assertIn("measured on the index as it is: questions are off on this server", self.err)
        # R show says the --index-as-is text as the reason given, not as a measurement that was made.
        shown = self.R("show")[1] + self.err
        self.assertIn("(reason given to measure the index as it is: questions are off on this server)", shown)
        self.assertNotIn("(measured as it is:", shown)

    def test_each_measurement_keeps_the_state_of_the_index_it_ran_on(self):
        from boxes import pin_rules, pin_rules_test
        raw = pin_rules_test.built()
        self.index = [raw]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        line = pin_rules.index_line(pin_rules.index_counts(raw))
        self.assertIn(f"# {TARGET}: {line}", self.err)
        # The run folder holds it for the runner's own Measurement, and R show says the line.
        kept = self.state()["index"]
        self.assertEqual((kept["report"], kept["line"]), (raw, line))
        (m,) = [r for r in self.rows("opt_measurement__") if r.get("settings_json")]
        self.assertEqual(json.loads(m["settings_json"])["index"]["report"], raw)
        # R show says what it holds: the latest index read for a measurement attempt. An attempt refused after
        # that read (the budget, say) never ran, so the line does not say one ran on it.
        shown = self.R("show")[1] + self.err
        self.assertIn(f"latest index read for a measurement attempt: {line}", shown)
        self.assertNotIn("measurement ran on", shown)
        self.assertNotIn("last measurement started", shown)

    def edited(self):
        """A model folder in git, with an edit the test server has not read."""
        repo = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, repo, True)
        (repo / "m.malloy").write_text("source: s is d.table('x')")
        for words in (("init", "-q"), ("add", "-A"),
                      ("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "base")):
            subprocess.run(["git", "-C", str(repo), *words], check=True)
        with (self.set / "eval.toml").open("a") as f:
            f.write(f'repo = "{repo}"\n')
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        (repo / "m.malloy").write_text("source: s is d.table('x') extend { measure: n is count() }")
        for name, value in (("WATCH_SETTLE_S", 0.05), ("WATCH_ADOPT_PAUSE_S", 0.01), ("WATCH_QUIET_S", 0.1),
                            ("WATCH_ADOPT_S", 1.0), ("RELOAD_WAIT_S", 1.0)):
            p = mock.patch.object(record, name, value)
            p.start()
            self.addCleanup(p.stop)
        return repo

    def answered(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]

    def test_a_measure_right_after_an_edit_waits_for_the_server_to_serve_it(self):
        """A watching server loads an edit a moment after the save. A run begun before that was answered, paid
        for, and refused at its end because the server had loaded again under it."""
        repo = self.edited()
        old, new = {"sourceContentSha": "old", "servedRevision": "r1"}, {"sourceContentSha": "new", "servedRevision": "r2"}
        self.loads = [old, {**old, "status": {"loading": True}}, new]
        asked, base = [], self.http

        def http(server, path, timeout=30):
            if path.endswith("?reload=true"):
                asked.append(path)
                self.loads = [{"sourceContentSha": "new", "servedRevision": "r3"}]
                self.served[TARGET] = {"m.malloy": (repo / "m.malloy").read_text()}
                return {"sourceContentSha": "new"}
            return base(server, path, timeout)
        record.publisher_rest.get_json = http
        self.assertEqual(self.R("measure")[0], 0, self.err)
        self.assertEqual((len(asked), len(self.answered())), (1, 1))
        self.assertEqual(self.state()["index_load"]["servedRevision"], "r3")
        # The server said these files are what it serves, so the second run asks for no reload.
        self.assertEqual(self.R("measure")[0], 0, self.err)
        self.assertEqual((len(asked), len(self.answered())), (1, 2))

    def test_a_measure_is_refused_unpaid_when_the_server_does_not_serve_the_files(self):
        repo = self.edited()
        self.served[TARGET] = {"m.malloy": (repo / "m.malloy").read_text()}
        base = self.http
        load = {"sourceContentSha": "old", "servedRevision": "r1"}

        def fails(server, path, timeout=30):
            if path.endswith("?reload=true"):
                raise urllib.error.HTTPError("u", 424, "Failed Dependency", {}, None)
            return base(server, path, timeout)

        def down(server, path, timeout=30):
            if path.endswith("?reload=true"):
                raise urllib.error.URLError(ConnectionRefusedError(61, "Connection refused"))
            return base(server, path, timeout)

        def turns(server, path, timeout=30):
            if path.endswith("?reload=true"):
                return {"sourceContentSha": "new"}
            if path.endswith(f"/packages/{TARGET}/status"):
                turns.n += 1
                return {"sourceContentSha": "new", "servedRevision": f"r{turns.n}"}
            return base(server, path, timeout)
        turns.n = 0
        for http, loads, why in (
                (fails, [load], "could not load the files on disk (HTTP Error 424"),
                (down, [load], "did not answer the reload"),
                (base, [{**load, "status": {"loading": True}}], "still loading"),
                (turns, [load], "did not hold one load")):
            with self.subTest(why):
                self.loads = list(loads)
                record.publisher_rest.get_json = http
                msg = self.refused("measure")
                self.assertIn(why, msg)
                self.assertIn("Nothing was measured and nothing was paid for", msg)
                self.assertEqual(self.answered(), [])

    def reloads(self, repo, answer):
        """The server's reload route answers with `answer(timeout)`, and it serves the files in `repo`."""
        asked, base = [], self.http
        self.served[TARGET] = {f.name: f.read_bytes().decode() for f in repo.glob("*.malloy")}

        def http(server, path, timeout=30):
            if path.endswith("?reload=true"):
                asked.append(timeout)
                return answer(timeout)
            return base(server, path, timeout)
        record.publisher_rest.get_json = http
        return asked

    def test_a_package_that_loads_slowly_is_waited_for_and_asked_to_reload_once(self):
        """Its reload took over 30 s, R's own limit: R said the model did not compile, remembered nothing, and
        every next R measure sent the same reload and was refused the same way."""
        repo = self.edited()
        self.loads = [{"sourceContentSha": "old", "servedRevision": "r1"}]

        def slow(timeout):
            if timeout < 120:
                raise TimeoutError("timed out")
            self.loads = [{"sourceContentSha": "new", "servedRevision": "r2"}]
            return {"sourceContentSha": "new"}
        with mock.patch.object(record, "RELOAD_WAIT_S", 600.0):
            asked = self.reloads(repo, slow)
            self.assertEqual(self.R("measure")[0], 0, self.err)
        self.assertEqual((len(asked), len(self.answered())), (1, 1))
        self.assertIn("up to 10 minutes", self.err)

    def test_a_reload_with_no_answer_yet_is_not_sent_again_nor_called_a_model_that_does_not_compile(self):
        repo = self.edited()
        self.loads = [{"sourceContentSha": "old", "servedRevision": "r1"}]

        def silent(timeout):
            raise TimeoutError("timed out")
        asked = self.reloads(repo, silent)
        for _ in range(2):
            msg = self.refused("measure")
            self.assertIn("has not answered the reload", msg)
            self.assertIn("Nothing was measured and nothing was paid for", msg)
            self.assertNotIn("compile the model and fix", msg)
        self.assertEqual((len(asked), self.answered()), (1, []))
        # It finished: the new load is the one R asked for, of the files as they still are.
        self.loads = [{"sourceContentSha": "new", "servedRevision": "r2"}]
        self.assertEqual(self.R("measure")[0], 0, self.err)
        self.assertEqual((len(asked), len(self.answered())), (1, 1))
        self.assertEqual(list(self.state()["served_shas"].values()), ["new"])

    def test_a_dropped_reload_is_asked_for_again_and_refused_only_on_what_the_server_says(self):
        """One dropped connection had R refuse a healthy server for 20 minutes, without asking it anything."""
        import http.client
        repo = self.edited()
        idle = {"sourceContentSha": "old", "servedRevision": "r1", "status": {"loading": False}}
        self.loads = [idle]
        drops = [ConnectionResetError("reset by peer"), http.client.RemoteDisconnected("closed without response"),
                 http.client.IncompleteRead(b"{"), urllib.error.HTTPError("u", 502, "Bad Gateway", {}, None),
                 urllib.error.URLError(ConnectionResetError("reset by peer"))]
        fails: list = []

        def answer(timeout):
            if fails:
                raise fails.pop(0)
            self.loads = [{"sourceContentSha": "new", "servedRevision": f"r{len(asked) + 1}", "status": {"loading": False}}]
            return {"sourceContentSha": "new"}
        asked = self.reloads(repo, answer)
        st = record.State.load(self.out)
        ask = lambda: record.ask_reload(st, "http://box", "box", "t1")  # noqa: E731
        for drop in drops:
            with self.subTest(drop=repr(drop)):
                fails[:], asked[:], self.loads = [drop], [], [idle]
                self.assertEqual((ask(), len(asked), st.get("reload_open")), ("new", 2, None))
        # Loading still: waited for, and its load is the answer. It is not asked twice.
        fails[:], asked[:] = [drops[0]], []
        busy = {**idle, "status": {"loading": True}}
        self.loads = [idle] + [busy] * 6 + [{"sourceContentSha": "new", "servedRevision": "r9"}]
        self.assertEqual((ask(), len(asked)), ("new", 1))
        # Dropped twice: refused, and the next call asks again at once.
        fails[:], asked[:], self.loads = [drops[0], drops[1]], [], [idle]
        self.assertRaises(record.ReloadUnanswered, ask)
        self.assertEqual((ask(), len(asked)), ("new", 3))
        # A reload with no answer in time is not sent again while the server says it is loading, and is once it is not.
        fails[:], asked[:], self.loads = [TimeoutError("timed out")], [], [idle]
        self.assertRaises(record.ReloadUnanswered, ask)
        self.loads = [busy]
        self.assertRaises(record.ReloadUnanswered, ask)
        self.loads = [idle]
        self.assertEqual((ask(), len(asked)), ("new", 2))

    def test_a_long_load_after_a_save_is_waited_for_past_the_minute(self):
        repo = self.edited()
        now = {"sourceContentSha": "new", "servedRevision": "r2"}
        self.loads = [{"sourceContentSha": "old", "servedRevision": "r1", "status": {"loading": True}}] * 60 + [now]
        self.reloads(repo, lambda timeout: {"sourceContentSha": "new"})
        with mock.patch.object(record, "WATCH_ADOPT_S", 0.2), mock.patch.object(record, "RELOAD_WAIT_S", 30.0):
            self.assertEqual(self.R("measure")[0], 0, self.err)

    def test_a_watched_server_that_reads_another_folder_is_refused_and_its_hash_not_kept(self):
        """Its reload answered for its own folder, and R kept that hash as the hash of the files in [model] repo."""
        repo = self.edited()
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.reloads(repo, lambda timeout: {"sourceContentSha": "c1"})
        self.served[TARGET] = {"m.malloy": "source: s is d.table('x')"}
        for _ in range(2):
            msg = self.refused("measure")
            self.assertIn("m.malloy", msg)
            self.assertIn("another folder", msg)
        self.assertEqual((self.answered(), self.state().get("served_shas") or {}), ([], {}))

    def test_a_malloy_file_that_is_not_the_model_s_is_not_compared(self):
        """The server lists every .malloy file of the package, and config.is_model_file is what the model's own
        are: a helper of an eval set read as a file missing on disk, so a healthy server was refused as one that
        reads another folder."""
        repo = self.edited()
        now = {"sourceContentSha": "new", "servedRevision": "r2"}
        self.loads = [now]
        self.reloads(repo, lambda timeout: {"sourceContentSha": "new"})
        for path in ("evals/helper.malloy", "evals/truth/truth.malloy", ".draft/m.malloy"):
            (repo / path).parent.mkdir(parents=True, exist_ok=True)
            (repo / path).write_text("source: h is d.table('h')")
            self.served[TARGET][path] = "source: h is d.table('h')"
        (repo / "evals/truth/publisher.json").write_text("{}")
        self.assertEqual(self.R("measure")[0], 0, self.err)
        self.assertEqual(list(self.state()["served_shas"].values()), ["new"])
        # A model the server shows and the folder lacks is still another folder's.
        self.served[TARGET]["other.malloy"] = "source: o is d.table('o')"
        self.assertIn("other.malloy", self.refused("measure"))

    def test_an_edit_outside_the_model_leaves_the_hash_as_it_was_on_a_package_that_hides_files(self):
        """Only a model file the server must have read can show that it read another folder."""
        repo = self.edited()
        (repo / "index.malloy").write_text("import 'm.malloy'")
        self.loads = [{"sourceContentSha": "new", "servedRevision": "r2"}]
        self.reloads(repo, lambda timeout: {"sourceContentSha": "new"})
        self.served[TARGET] = {"index.malloy": "import 'm.malloy'"}
        self.assertEqual(self.R("measure")[0], 0, self.err)
        for path in ("evals/helper.malloy", ".draft/m.malloy"):
            (repo / path).parent.mkdir(parents=True, exist_ok=True)
            (repo / path).write_text("source: h is d.table('h')")
        self.assertEqual(self.R("measure")[0], 0, self.err)
        (repo / "m.malloy").write_text("source: s is d.table('y')")
        self.assertIn("did not read the edit", self.refused("measure"))

    def test_a_file_the_server_hides_is_said_not_checked_and_its_hash_is_not_kept_as_checked(self):
        """A package with an index.malloy shows only that file. A healthy run goes on, and says so."""
        repo = self.edited()
        (repo / "index.malloy").write_text("import 'm.malloy'")
        (repo / "page.malloy").write_text("## artifact { layout=grid }\nimport 'm.malloy'")  # a report, no model
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        asked = self.reloads(repo, lambda timeout: {"sourceContentSha": "c1"})
        self.served[TARGET] = {"index.malloy": "import 'm.malloy'"}
        for _ in range(2):
            self.assertEqual(self.R("measure")[0], 0, self.err)
            self.assertIn("cannot tell whether", self.err)
            self.assertIn("it does not show m.malloy, so", self.err)
        self.assertEqual((len(asked), len(self.answered())), (1, 2))
        self.assertEqual(self.state().get("served_shas") or {}, {})
        # A model edit the server answers with the same content is one it did not read.
        (repo / "m.malloy").write_text("source: s is d.table('y')")
        self.assertIn("did not read the edit", self.refused("measure"))
        self.assertEqual(len(self.answered()), 2)
        # Nor is a wrong index.malloy taken: what the server does show is compared.
        self.served[TARGET] = {"index.malloy": "import 'other.malloy'"}
        self.assertIn("index.malloy", self.refused("measure"))

    def test_line_endings_are_compared_as_they_are(self):
        """A model saved with CRLF was read back with LF, and a healthy server was refused as another model."""
        repo = self.edited()
        text = "source: s is d.table('x')\r\n  extend {}\r\n"
        (repo / "m.malloy").write_bytes(text.encode())
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.served[TARGET] = {"m.malloy": text}
        self.watch = {"enabled": False, "environmentName": ""}
        self.assertEqual(self.R("measure")[0], 0, self.err)
        self.served[TARGET] = {"m.malloy": text.replace("\r\n", "\n")}
        self.assertIn("m.malloy", self.refused("measure"))

    def test_a_published_version_that_is_not_the_files_on_disk_is_refused_unpaid(self):
        """A published version never changes, so waiting or reloading would answer for the wrong files."""
        repo = self.edited()
        self.watch = {"enabled": False, "environmentName": ""}
        self.loads = [{"sourceContentSha": "old", "servedRevision": "r1"}]
        msg = self.refused("measure")
        self.assertIn("m.malloy", msg)
        self.assertIn("--watch-env box", msg)
        self.assertEqual(self.answered(), [])
        (repo / "m.malloy").write_text("source: s is d.table('x')")
        self.assertEqual(self.R("measure")[0], 0, self.err)

    def test_a_load_between_r_s_check_and_the_runner_s_start_is_said_to_have_cost_nothing(self):
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        run = record.call

        def stopped(words, env_file, capture=False):
            if words[:2] != ["EVAL", "run"]:
                return run(words, env_file, capture)
            self.assertEqual(words[words.index("--served-load") + 1], "r1")
            self.loads = [{"sourceContentSha": "c2", "servedRevision": "r2"}]
            return 1, ""       # the runner saw r2 and answered nothing
        with mock.patch.object(record, "call", stopped):
            msg = self.refused("measure")
        self.assertIn("No answer was started, so nothing was paid for", msg)
        self.assertNotIn("Its answers were paid for", msg)

    def test_a_measurement_the_server_reloaded_under_is_set_aside_not_recorded(self):
        """R read the index, then the measurement ran. A watching server that took up a save while it ran
        rebuilt its index, and the measurement was recorded with the index R read before, though some of its
        answers came from the new load. Now R reads what is served after the run, and a run that the server
        loaded again under is set aside, its step stopped, and nothing of it recorded."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        before = {"sourceContentSha": "c1", "servedRevision": "r1"}
        self.loads = [before]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.after_run = lambda: setattr(self, "loads", [{"sourceContentSha": "c2", "servedRevision": "r2"}])
        msg = self.refused("measure")
        self.assertIn(f"q-{wf}-1a is not recorded: the server loaded {TARGET} again while it ran (another model", msg)
        self.assertFalse((self.work / "runs" / f"q-{wf}-1a").exists())
        self.assertTrue((self.work / "set-aside" / f"q-{wf}-1a-1" / "run.json").is_file())
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])
        ended = [r for r in self.rows("opt_step__") if r.get("run_id") == f"q-{wf}-1a" and r.get("status")]
        self.assertEqual(ended[-1]["reason"], "served_model_moved")
        # The same load after the run: recorded as before.
        self.fake.after_run = None
        self.assertEqual(self.R("measure")[0], 0)
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])

    def test_a_run_r_stopped_before_checking_is_checked_before_it_is_taken(self):
        """The runner wrote a whole run.json and R stopped before it checked that the server held one load
        through the run. The next R measure found the run.json and recorded it unchecked, though the server
        had loaded again under it. Now R checks it then, against the load read before the run."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.after_run = lambda: setattr(self, "loads", [{"sourceContentSha": "c2", "servedRevision": "r2"}])
        with mock.patch.object(record, "moved_during", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.R("measure")
        self.assertTrue((self.work / "runs" / f"q-{wf}-1a" / "run.json").is_file())
        self.fake.after_run = None
        msg = self.refused("measure")
        self.assertIn(f"q-{wf}-1a is not recorded: the server loaded {TARGET} again while it ran", msg)
        self.assertTrue((self.work / "set-aside" / f"q-{wf}-1a-1" / "run.json").is_file())
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])
        # Run again on one load, it is taken.
        self.assertEqual(self.R("measure")[0], 0)
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])
        self.assertTrue(all(m.get("checked") for m in self.state()["run_marks"].values()))

    def test_a_run_r_stopped_before_checking_is_set_aside_after_a_resume(self):
        """R stopped after the runner wrote run.json and before the movement check, and the run was resumed
        from its rows. The mark that said the run was unchecked lived only in the state, so the next R measure
        took the run as it was. Now a run.json with no measurement row and no mark is set aside: R cannot
        check it, so it runs again."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        with mock.patch.object(record, "moved_during", side_effect=KeyboardInterrupt), \
                self.assertRaises(KeyboardInterrupt):
            self.R("measure")
        self.assertTrue((self.work / "runs" / f"q-{wf}-1a" / "run.json").is_file())
        self.resume()
        msg = self.refused("measure")
        self.assertIn(f"q-{wf}-1a is not recorded: R has no check that the model server held one model through it",
                      msg)
        self.assertTrue((self.work / "set-aside" / f"q-{wf}-1a-1" / "run.json").is_file())
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])
        # Run again, it is checked and taken.
        self.assertEqual(self.R("measure")[0], 0)
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])

    def test_a_run_continued_across_turns_is_checked_against_the_load_it_began_on(self):
        """The runner stopped for the turn with no run.json, the server loaded again, and the next R measure
        continued the run (--recover). R dropped the first turn's mark and wrote a new one on the new load, so
        a run whose answers came from two loads was recorded. Now the first mark stays, and the run is set
        aside."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        label = f"q-{wf}-1a"
        self.fake.no_run.add(label)
        self.assertEqual(self.R("measure")[0], 3)
        run = self.work / "runs" / label
        run.mkdir(parents=True, exist_ok=True)
        (run / "events.jsonl").write_text("{}\n")  # the answers of its first turn
        self.fake.no_run.clear()
        self.loads = [{"sourceContentSha": "c2", "servedRevision": "r2"}]  # reloaded between turns
        msg = self.refused("measure")
        self.assertIn(f"{label} is not recorded: the server loaded {TARGET} again", msg)
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == label])
        # Run again on one load, it is taken.
        self.assertEqual(self.R("measure")[0], 0)
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == label])

    def test_a_run_stopped_for_the_turn_with_no_mark_starts_again(self):
        """After a resume from rows, a run the runner stopped for the turn has no mark from before it began,
        so its answers so far are moved aside and the run starts again."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        label = f"q-{self.state()['workflow']}-1a"
        self.fake.no_run.add(label)
        self.R("measure")
        (self.work / "runs" / label).mkdir(parents=True, exist_ok=True)
        (self.work / "runs" / label / "events.jsonl").write_text("{}\n")
        self.resume()
        self.fake.no_run.clear()
        self.assertEqual(self.R("measure")[0], 0)
        self.assertTrue((self.work / "set-aside" / f"{label}-1" / "events.jsonl").is_file())
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == label])

    def test_a_partial_run_r_cannot_move_aside_is_refused_with_the_path(self):
        """A partial run with no mark is moved aside before it runs again. A folder R could not move crashed R
        with an OSError; now R refuses and names the move to make by hand."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        label = f"q-{self.state()['workflow']}-1a"
        run = self.work / "runs" / label
        run.mkdir(parents=True)
        (run / "events.jsonl").write_text("{}\n")  # a turn's answers, with no mark from before it began
        with mock.patch.object(pathlib.Path, "rename", side_effect=OSError("read-only file system")):
            msg = self.refused("measure")
        self.assertIn(f"{label} stopped part way", msg)
        self.assertIn("read-only file system", msg)
        self.assertIn(f"move {run} to", msg)
        self.assertTrue((run / "events.jsonl").is_file())

    def continued(self, between: dict, r_served: dict | None, rebuilt: dict | None = None,
                  first_index: dict | None = None):
        """A run that stops for one turn on load r1, then goes on from `between` (what the server serves at
        the next turn; `r_served` the load R's own last serve left; `rebuilt` the index the next turn reads,
        by default the same reply). Returns the refusal, or None."""
        from boxes import pin_rules, pin_rules_test
        self.index = [pin_rules_test.built() if first_index is None else first_index]
        first = {"sourceContentSha": "c-base", "servedRevision": "r1"}
        self.loads = [first]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        st = record.State.load(self.out)
        st.update({"index_load": first, "index": pin_rules.index_record(self.index[0])})
        label = "k-rerun"
        run = record.run_dir(a, label)
        words = ["EVAL", "run", "--label", label, "--out", str(run), "--set", str(self.set)]
        self.fake.no_run.add(label)
        self.assertEqual(record.answer_run(a, st, words, run, 1, "", label, "a rerun", "R decide again"), 3)
        run.mkdir(parents=True, exist_ok=True)
        (run / "events.jsonl").write_text("{}\n")  # the first turn's answers
        # Between turns: R served the kept edits back and then the base again (or something else reloaded).
        self.loads = [between]
        if rebuilt is not None:
            self.index = [rebuilt]
        st.update({"index_load": between, "r_served_load": r_served,
                   "index": pin_rules.index_record(self.index[0])})
        self.fake.no_run.clear()
        try:
            record.answer_run(a, st, words, run, 2, "", label, "a rerun", "R decide again")
        except refusals.Refused as exc:
            return str(exc)
        self.assertTrue(st["run_marks"][label].get("checked"))
        return None

    def test_a_rerun_continued_after_rs_own_serve_of_the_same_model_is_taken(self):
        """A confirm check's rerun stopped for a turn. R then served the kept edits back and the base again,
        which on a watching server is a new load each time, so the run was set aside every time and a rerun
        too big for one turn was paid for without end. A load R's own serve made, of the content the run
        began on, is not a move."""
        again = {"sourceContentSha": "c-base", "servedRevision": "r3"}
        self.assertIsNone(self.continued(again, again))
        self.assertFalse((self.work / "set-aside").exists())

    def test_a_rerun_continued_on_a_rebuilt_index_of_the_same_content_is_taken(self):
        """Each serve rebuilds the index, and a rebuild of the same content reads otherwise: another build
        time, and questions reused where they were written. The rerun compared the whole line across R's own
        serve, so it was set aside every time. What the index holds is compared instead."""
        from boxes import pin_rules_test
        again = {"sourceContentSha": "c-base", "servedRevision": "r3"}
        rebuilt = pin_rules_test.built(questions={"written": 68, "reused": 0}, ms=9100,
                                       vectors={"embedded": 281, "reused": 0})
        self.assertIsNone(self.continued(again, again, rebuilt))

    def test_a_rerun_continued_on_an_index_that_holds_other_entities_is_set_aside(self):
        from boxes import pin_rules_test
        again = {"sourceContentSha": "c-base", "servedRevision": "r3"}
        other = pin_rules_test.built()
        other["totalEntities"] = other["embeddedEntities"] = 76
        self.assertIn("is not recorded:", self.continued(again, again, other))

    def test_a_rerun_continued_on_a_server_that_reports_no_index_is_taken(self):
        """A server that reports no index (an older one, or retrieval off) reports none on either turn: the
        same, so a rerun continued after R's own serve is taken. One that reports it on one turn only does
        not hold the same."""
        from boxes import pin_rules_test
        again = {"sourceContentSha": "c-base", "servedRevision": "r3"}
        self.assertIsNone(self.continued(again, again, rebuilt={}, first_index={}))
        shutil.rmtree(self.out)
        shutil.rmtree(self.work, ignore_errors=True)
        self.assertIn("is not recorded:", self.continued(again, again, rebuilt=pin_rules_test.built(),
                                                         first_index={}))

    def test_a_rerun_continued_after_a_reload_r_did_not_make_is_set_aside(self):
        again = {"sourceContentSha": "c-base", "servedRevision": "r3"}
        msg = self.continued(again, {"sourceContentSha": "c-base", "servedRevision": "r2"})
        self.assertIn("k-rerun is not recorded: the server loaded", msg)

    def test_a_rerun_continued_on_other_content_is_set_aside(self):
        other = {"sourceContentSha": "c-edit", "servedRevision": "r3"}
        self.assertIn("is not recorded: the server loaded", self.continued(other, other))

    def test_a_measurement_the_server_moved_under_twice_is_refused_not_paid_again(self):
        """The bound on runs the server keeps moving under covered reruns only; a first measurement was paid for
        again after every set-aside. Now it is refused after two."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        label = f"q-{self.state()['workflow']}-1a"
        for k in (2, 3):  # the server loads again during each run
            self.fake.after_run = lambda k=k: setattr(self, "loads", [{"sourceContentSha": f"c{k}",
                                                                      "servedRevision": f"r{k}"}])
            self.assertIn(f"{label} is not recorded: the server loaded", self.refused("measure"))
        runs = len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])
        msg = self.refused("measure")
        self.assertIn(f"{label} was set aside 2 times", msg)
        self.assertEqual(len([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]), runs, "nothing is paid for")
        self.assertTrue((self.work / "set-aside" / f"{label}-1" / record.MOVED_MARK).is_file())

    def test_an_index_read_while_the_server_loaded_again_is_read_again_on_one_load(self):
        """R read the index, then the served load. A load between the two tied the index of the load before
        to the load after, and a run that then held still was recorded with the earlier load's index. R now
        reads the load on both sides of the index, and reads again when they differ."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        a_load, b_load = {"sourceContentSha": "c1", "servedRevision": "r1"}, {"sourceContentSha": "c1",
                                                                              "servedRevision": "r2"}
        self.loads = [a_load]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        whole, state = record.index_whole, record.index_state
        inside, moved = [], []

        def whole_spy(a, st):
            inside.append(True)
            try:
                return whole(a, st)
            finally:
                inside.pop()

        def state_spy(*args):
            got = state(*args)
            if inside and not moved:
                moved.append(True)
                self.loads = [b_load]  # the server loads again while R reads the index
            return got
        with mock.patch.object(record, "index_whole", whole_spy), mock.patch.object(record, "index_state", state_spy):
            self.assertEqual(self.R("measure")[0], 0)
        self.assertIn("the server loaded the target again while R read its index: R waits for it and reads again",
                      self.err)
        self.assertEqual(self.state()["index_load"], b_load)
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])

    def test_a_server_that_keeps_loading_while_r_reads_the_index_is_refused_before_anything_is_paid(self):
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        revs = itertools.count()
        with mock.patch.object(record.publisher_rest, "package_identity",
                               lambda *_: {"sourceContentSha": "c1", "servedRevision": f"r{next(revs)}"}):
            msg = self.refused("measure")
        self.assertIn(f"the server loaded {TARGET} again each of the 3 times R read its index", msg)
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])

    def test_a_reload_during_a_measurement_is_caught_when_the_index_cannot_be_read(self):
        """The index read timed out and the served load did not. R dropped the load with the index, so a
        reload while the measurement ran went unseen. The load is now kept whether or not the index is."""
        self.index = [OSError("timed out")]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.after_run = lambda: setattr(self, "loads", [{"sourceContentSha": "c2", "servedRevision": "r2"}])
        msg = self.refused("measure")
        self.assertIn(f"q-{wf}-1a is not recorded: the server loaded {TARGET} again while it ran", msg)
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])

    def test_a_run_is_shared_only_after_the_server_is_seen_to_have_held_still(self):
        """`R measure -- --share` let the runner share the run to the store before R checked that the server
        held one model through it, so a run R then refused held its label in the store. R now tells the
        runner not to share, and shares the run itself once it is taken."""
        import run_store
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        shared = []
        with mock.patch.object(run_store, "after_run", lambda cfg, run, share: shared.append((run.name, share))):
            self.fake.after_run = lambda: setattr(self, "loads", [{"sourceContentSha": "c2", "servedRevision": "r2"}])
            self.refused("measure", "--", "--share")
            run = [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]][-1]
            self.assertIn("--no-share", run)
            self.assertNotIn("--share", run)
            self.assertEqual(shared, [], "a run R refused is never shared")
            self.fake.after_run = None
            self.assertEqual(self.R("measure", "--", "--share")[0], 0)
        self.assertEqual(shared, [(f"q-{wf}-1a", True)])

    def test_a_run_the_caller_said_not_to_share_is_not_shared(self):
        """R took `--no-share` off the words to tell the runner not to share, then shared the run itself by the
        store's rule, so `R measure -- --no-share` shared a run that was a record. The caller's word now holds."""
        import run_store
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        shared = []
        with mock.patch.object(run_store, "after_run", lambda cfg, run, share: shared.append((run.name, share))):
            self.assertEqual(self.R("measure", "--", "--no-share")[0], 0)
        run = [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]][-1]
        self.assertEqual(run.count("--no-share"), 1)
        self.assertEqual(shared, [], "the caller said not to share it")

    def test_a_refused_run_r_could_not_move_aside_is_never_recorded(self):
        """A run the server moved under is set aside by moving its folder. When that move failed, the run stayed
        in runs/ with its step stopped, and the next R measure read it back and recorded it. The refusal is now
        kept before the move, and the next R measure moves it first or refuses again."""
        from boxes import pin_rules_test
        self.index = [pin_rules_test.built()]
        self.loads = [{"sourceContentSha": "c1", "servedRevision": "r1"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.work.mkdir(parents=True, exist_ok=True)
        (self.work / "set-aside").write_text("a file where the folder goes\n")
        self.fake.after_run = lambda: setattr(self, "loads", [{"sourceContentSha": "c2", "servedRevision": "r2"}])
        msg = self.refused("measure")
        self.assertIn(f"q-{wf}-1a is not recorded: the server loaded {TARGET} again while it ran", msg)
        self.assertIn("R could not move its run out of the runs folder", msg)
        self.assertTrue((self.work / "runs" / f"q-{wf}-1a" / "run.json").is_file())
        self.fake.after_run = None
        runs = len(self.fake.calls)
        self.assertIn("R could not move its run out of the runs folder", self.refused("measure"))
        self.assertEqual(len(self.fake.calls), runs, "nothing run, nothing read back")
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])
        # Once the folder can be made, the run is moved aside first, and refused as before.
        (self.work / "set-aside").unlink()
        self.assertIn("the run is kept in", self.refused("measure"))
        self.assertTrue((self.work / "set-aside" / f"q-{wf}-1a-1" / "run.json").is_file())
        self.assertFalse([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])
        self.assertEqual(self.R("measure")[0], 0)
        self.assertTrue([r for r in self.rows("opt_measurement__") if r.get("run_id") == f"q-{wf}-1a"])

    def test_an_index_that_cannot_be_read_is_not_kept_from_the_measurement_before(self):
        """R read the index before one measurement, and the server did not answer the read before the next.
        The earlier report is not the next measurement's: it is taken out of the state and of the file the
        runner is handed, so the runner reads the index itself and no run keeps another run's report."""
        from boxes import pin_rules, pin_rules_test
        self.index = [pin_rules_test.built()]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)
        kept = self.out / pin_rules.INDEX_FILE
        self.assertTrue(kept.is_file())
        self.assertIn("--search-index-file", [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]][-1])
        self.index = [OSError("timed out")]
        self.assertEqual(self.R("measure")[0], 0)
        self.assertNotIn("index", self.state())
        self.assertFalse(kept.exists())
        self.assertNotIn("--search-index-file", [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]][-1])
        self.assertNotIn("the search index is ready", self.R("show")[1] + self.err)

    def test_a_server_that_watches_is_not_asked_to_reload_as_well(self):
        """A saved file makes a watching server recompile and build its index. Asking it to reload too started a
        second build over the first (five builds within seconds in the paid run's log)."""
        asked = []
        http = record.publisher_rest.get_json

        def spy(base, path, timeout=30):
            asked.append(path)
            return http(base, path, timeout)
        record.publisher_rest.get_json = spy
        try:
            self.R("begin", "--task", "improve-quality", "--target", TARGET)
            st = record.State.load(self.out)
            a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
            record.reload_target(a, st)
            self.assertFalse([p for p in asked if "reload=true" in p])
            # A server that does not watch gets the one reload: nothing else makes it read the files.
            self.watch = {"enabled": False, "environmentName": ""}
            self.served[f"{TARGET}?reload=true"] = {}
            record.reload_target(a, st)
            self.assertEqual(len([p for p in asked if "reload=true" in p]), 1)
        finally:
            record.publisher_rest.get_json = http

    def test_r_waits_for_a_watching_server_to_take_up_the_files_it_wrote(self):
        """A watching server takes up a saved file by itself, a moment after the save (0.3 s on a small package,
        longer with a larger model). Until then it serves the load it had. R wrote the files, sent no reload,
        and said the model was served at once, so a measurement could start on the model before. R now waits
        until the server serves another load than it did before the write, for a bounded time."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        old = {"sourceContentSha": "c1", "servedRevision": "r1"}
        self.loads = [old]
        self.assertEqual(record.served_load(a, st), old)
        # Two reads still answer the load from before the write; the third answers the new one.
        self.loads = [old, old, {"sourceContentSha": "c2", "servedRevision": "r2"}]
        with mock.patch("time.sleep") as slept, mock.patch.object(record, "WATCH_SETTLE_S", 0):
            self.assertIsNone(record.reload_target(a, st, "t2", old))
        self.assertEqual(slept.call_count, 2)
        # A file that changes no model content (a guide) gives a new load of the same content: taken up.
        self.loads = [old, {"sourceContentSha": "c1", "servedRevision": "r9"}]
        with mock.patch("time.sleep") as slept, mock.patch.object(record, "WATCH_SETTLE_S", 0):
            self.assertIsNone(record.reload_target(a, st, "t3", old))
        self.assertEqual(slept.call_count, 1)
        # Nothing was written (no load was read before) and nothing is known of the tree: no wait at all.
        with mock.patch("time.sleep") as slept:
            self.assertIsNone(record.reload_target(a, st))
        self.assertEqual(slept.call_count, 0)

    def test_a_watching_server_that_never_takes_the_files_up_is_a_failure_the_caller_sees(self):
        """R wrote the files and the watching server kept serving the load before, with its index ready. R
        used to say so in a warning and go on, and the caller recorded the model as served, so a rerun
        could start on the model before. Now the write is not served, and the caller is told why."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        old = {"sourceContentSha": "c1", "servedRevision": "r1"}
        self.loads = [old]
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 25)):
            why = record.reload_target(a, st, "t2", old)
        self.assertIn(f"the watching server still serves the load it had before R wrote {TARGET}'s files", why)
        # Through write_and_reload, as every caller serves a model: False, with the reason said.
        with mock.patch.object(record, "snapshot_tree", return_value="t1"), \
                mock.patch.object(record, "write_tree", return_value=True), \
                mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 25)):
            said = self.err_of(lambda: self.assertFalse(record.write_and_reload(a, st, "t2")))
        self.assertIn(f"{TARGET}: not served: the watching server still serves the load it had before", said)

    def test_a_write_the_server_did_not_take_up_is_not_served_when_asked_again(self):
        """R wrote a model, the watching server kept serving the one before, and R refused. Asked again, the
        files already held the model, so R passed no load from before and took the files as served, though the
        server still served the model before. A write R did not see served is now kept, and asked again R sends
        a reload of its own, which reads the files and says what it read."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        old = {"sourceContentSha": "c1", "servedRevision": "r1"}
        self.loads = [old]
        reloads = []
        http = self.http

        def server(base, path, timeout=30):
            if path.endswith(f"/packages/{TARGET}?reload=true"):
                reloads.append(path)
                got = self.reload_answer
                if isinstance(got, Exception):
                    raise got
                return got
            return http(base, path, timeout)
        record.publisher_rest.get_json = server
        files = ["t1"]
        with mock.patch.object(record, "snapshot_tree", side_effect=lambda a_: files[0]), \
                mock.patch.object(record, "write_tree", side_effect=lambda a_, t: files.__setitem__(0, t) or True), \
                mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 25)):
            said = self.err_of(lambda: self.assertFalse(record.write_and_reload(a, st, "t2")))
            self.assertIn("still serves the load it had before", said)
            self.assertEqual(st["unconfirmed_write"], {"tree": "t2"})
            # Asked again while the server still serves the model before: its reload fails to compile.
            self.reload_answer = ValueError("HTTP 424: the save does not compile")
            said = self.err_of(lambda: self.assertFalse(record.write_and_reload(a, st, "t2")))
        # One reload when the server stayed on the load before the write, one when asked again: the files
        # already hold the model, so R asks the server to read them.
        self.assertEqual(len(reloads), 2)
        self.assertIn("not served: the reload of", said)
        self.assertEqual(st["unconfirmed_write"], {"tree": "t2"})
        # Once the server reads them, the model is served and the write is confirmed.
        self.reload_answer = {"sourceContentSha": "c2"}
        with mock.patch.object(record, "snapshot_tree", side_effect=lambda a_: files[0]), \
                mock.patch.object(record, "write_tree", return_value=True):
            self.assertTrue(record.write_and_reload(a, st, "t2"))
        self.assertNotIn("unconfirmed_write", st)
        self.assertEqual(record.served_shas(st)["t2"], "c2")

    def reload_server(self, reloads):
        http = self.http

        def server(base, path, timeout=30):
            if path.endswith(f"/packages/{TARGET}?reload=true"):
                reloads.append(path)
                if isinstance(self.reload_answer, Exception):
                    raise self.reload_answer
                return self.reload_answer
            return http(base, path, timeout)
        record.publisher_rest.get_json = server

    def test_kept_edits_on_disk_are_read_from_the_server_before_the_block_is_cleared(self):
        """The kept edits were not served again, and the files held them. With no content hash known for
        them and nothing to write, the watching server's wait returned at once without a read, so the block
        was cleared while the server served the model before. R now has the server read the files."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        st.update({"base_candidate": "w_c1",
                   "candidates": {"1": {"id": "w_c1", "base_tree": "tb", "cand_tree": "tk", "last": "kept"}},
                   "owed": {"side": "candidate", "id": "w_c1", "tree": "tk", "files": "tb", "what": "the kept edits"}})
        st.save()
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work, env_file=None)
        self.loads = [{"sourceContentSha": "cb", "servedRevision": "r1"}]  # the model before the kept edits
        reloads = []
        self.reload_server(reloads)
        self.reload_answer = ValueError("HTTP 424: the save does not compile")
        with mock.patch.object(record, "snapshot_tree", return_value="tk"), \
                mock.patch.object(record, "write_tree", return_value=True), \
                mock.patch.object(record, "serve_command", return_value=None), \
                mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 25)):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused):
                record.pay_owed(a, record.State.load(self.out), "R measure")
            self.assertEqual(len(reloads), 1, "R asks the server to read the files")
            self.assertEqual(record.State.load(self.out)["owed"]["id"], "w_c1")
            self.reload_answer = {"sourceContentSha": "ck"}
            with contextlib.redirect_stderr(io.StringIO()):
                record.pay_owed(a, record.State.load(self.out), "R measure")
        st = record.State.load(self.out)
        self.assertNotIn("owed", st)
        self.assertEqual(record.served_shas(st)["tk"], "ck")

    def test_a_write_over_a_server_that_did_not_say_what_it_served_is_read_back(self):
        """R wrote a model while the server said nothing of what it served, before or after. With no load
        from before and no content hash known, the wait returned at once and the model was taken as served.
        R now sends a reload of its own, which says what the server read."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        self.loads = [{}]
        reloads = []
        self.reload_server(reloads)
        self.reload_answer = ValueError("HTTP 503")
        with mock.patch.object(record, "snapshot_tree", return_value="t1"), \
                mock.patch.object(record, "write_tree", return_value=True), mock.patch("time.sleep"):
            said = self.err_of(lambda: self.assertFalse(record.write_and_reload(a, st, "t2")))
        self.assertEqual(len(reloads), 1)
        self.assertIn("not served: the reload of", said)
        self.assertEqual(st["unconfirmed_write"], {"tree": "t2"})

    def test_a_new_load_is_taken_only_after_looks_in_a_row_see_it(self):
        """A new load seen once, then an answer R could not read, then the same load again was taken at once:
        the hold counted across the gap. Now an unreadable or other answer starts the hold again."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        old, new = {"sourceContentSha": "c1", "servedRevision": "r1"}, {"sourceContentSha": "c2",
                                                                          "servedRevision": "r2"}
        self.loads = [new, {}, new]
        clock = [0.0]
        with mock.patch("time.sleep", side_effect=lambda s_: clock.__setitem__(0, clock[0] + 0.6)) as slept, \
                mock.patch.object(record, "WATCH_SETTLE_S", 1.0), \
                mock.patch("time.monotonic", side_effect=lambda: clock[0]):
            self.assertIsNone(record.reload_target(a, st, "t2", old))
        # Looks at 0 (new), 0.6 (unreadable), then 1.2, 1.8, 2.4 (new): taken at 2.4, a second after 1.2.
        self.assertEqual(slept.call_count, 4)

    def test_a_new_load_that_does_not_hold_the_model_r_wrote_is_not_taken(self):
        """A new load proves the server loaded something, not that it read the model R asked for. A tree R saw
        served before must come back with the content hash it had then; a tree new to R that comes back as
        another tree's content is read again with a reload of R's own."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        base, cand = {"sourceContentSha": "c-base", "servedRevision": "r1"}, {"sourceContentSha": "c-cand",
                                                                                 "servedRevision": "r2"}
        # R serves the edit: the server's new load is learned as the edit's content.
        self.loads = [base, cand]
        with mock.patch("time.sleep"), mock.patch.object(record, "WATCH_SETTLE_S", 0):
            self.assertIsNone(record.reload_target(a, st, "t-cand", base))
        # And the base back: the server loads again, but the load still holds the edit (a second load of it).
        # R does not learn the edit's content as the base's: its own reload reads the files R wrote.
        reloads = []
        self.reload_server(reloads)
        self.reload_answer = {"sourceContentSha": "c-base"}
        self.loads = [{"sourceContentSha": "c-cand", "servedRevision": "r3"}]
        with mock.patch("time.sleep"), mock.patch.object(record, "WATCH_SETTLE_S", 0), \
                mock.patch("time.monotonic", side_effect=itertools.count(0, 25)):
            self.assertIsNone(record.reload_target(a, st, "t-base", cand))
        self.assertEqual(len(reloads), 1)
        self.assertEqual(record.served_shas(st)["t-base"], "c-base")
        # Then the edit again must come back as its own content.
        self.loads = [{"sourceContentSha": "c-other", "servedRevision": "r5"}]
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 25)):
            why = record.reload_target(a, st, "t-cand", base)
        self.assertIn("and model tree t-cand was served as c-cand: it does not hold the model R wrote", why)
        self.loads = [{"sourceContentSha": "c-cand", "servedRevision": "r6"}]
        with mock.patch("time.sleep"):
            self.assertIsNone(record.reload_target(a, st, "t-cand", base))

    def test_a_tree_that_changes_no_served_file_is_taken_on_a_watched_server(self):
        """Two model trees that differ only in a file the server does not hash (a data file, a README) are
        served with one content hash. R refused the second, after waiting a minute, as "another tree's
        content", while a server that does not watch took it. Now R asks the watching server to reload and
        takes what that reload read."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        base = {"sourceContentSha": "c-base", "servedRevision": "r1"}
        record.served_shas(st)["t-base"] = "c-base"
        reloads = []
        self.reload_server(reloads)
        self.reload_answer = {"sourceContentSha": "c-base"}
        self.loads = [base, {"sourceContentSha": "c-base", "servedRevision": "r2"}]
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 25)):
            self.assertIsNone(record.reload_target(a, st, "t-readme", base))
        self.assertEqual(len(reloads), 1)
        self.assertEqual(record.served_shas(st), {"t-base": "c-base", "t-readme": "c-base"})
        # A reload that reads other content than a tree was served as is still refused.
        self.reload_answer = {"sourceContentSha": "c-other"}
        self.loads = [{"sourceContentSha": "c-other", "servedRevision": "r3"}]
        self.watch = {"enabled": False, "environmentName": ""}
        self.assertIn("model tree t-readme was served as c-base", record.reload_target(a, st, "t-readme", None))

    def test_a_tree_that_changes_only_a_data_file_is_read_with_a_reload_on_a_watched_server(self):
        """A write that changes only a data file makes a watching server announce the file but load nothing,
        so it went on serving the load from before the write. R waited the whole minute and refused, as if
        the save did not compile. Now, once the server has stayed on that load a short while, R sends a reload
        of its own and takes the content it reads: here the same hash, as nothing the server hashes changed."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        st = record.State.load(self.out)
        a = argparse.Namespace(out=self.out, set_dir=self.set, workdir=self.work)
        before = {"sourceContentSha": "c-base", "servedRevision": "r1"}
        record.served_shas(st)["t-base"] = "c-base"
        reloads = []
        self.reload_server(reloads)
        self.reload_answer = {"sourceContentSha": "c-base"}
        self.loads = [before]  # the watcher never loads again
        clock = itertools.count(0, 1)
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=lambda: next(clock)):
            self.assertIsNone(record.reload_target(a, st, "t-data", before))
            self.assertLess(next(clock), record.WATCH_ADOPT_S, "R does not wait out the whole minute")
        self.assertEqual(len(reloads), 1)
        self.assertEqual(record.served_shas(st)["t-data"], "c-base")
        # A reload that fails (a save that does not compile) is refused as before.
        self.reload_answer = ValueError("HTTP 424: the save does not compile")
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 1)):
            why = record.reload_target(a, st, "t-other", before)
        self.assertIn("still serves the load it had before", why)
        self.assertIn("HTTP 424", why)
        self.assertNotIn("t-other", record.served_shas(st))

    def err_of(self, f) -> str:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            f()
        return err.getvalue()

    def test_a_measure_waits_for_the_retrieval_index_a_reload_started(self):
        self.index = [{"status": "indexing", "embeddedRows": 10, "totalRows": 40},
                      {"status": "indexing"}, {"status": "ready"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        with mock.patch("time.sleep") as slept:
            self.assertEqual(self.R("measure")[0], 0)
        # Two pauses while it builds; none between the two reads that confirm it.
        self.assertEqual(slept.call_count, 2)
        self.assertIn(f"# waiting for {TARGET}'s retrieval index (a reload rebuilds it): 10/40 rows", self.err)
        self.assertIn(f"# {TARGET}'s retrieval index: semantic retrieval ready (2 consecutive probes, 4 total)",
                      self.err)

    def test_an_index_still_building_after_the_wait_is_refused(self):
        self.index = [{"status": "indexing"}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        # No fixed wait: refused once the build stops moving for the stall window.
        with mock.patch("time.sleep"), mock.patch("time.monotonic", side_effect=itertools.count(0, 100)):
            msg = self.refused("measure")
        self.assertIn(f"{TARGET}'s retrieval index is not ready: no progress for 120s", msg)
        self.assertIn("embedding-index shows its progress", msg)
        self.assertFalse(hasattr(record, "INDEX_WAIT_S"))  # one wait, Pin's
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])

    def test_an_index_error_is_refused_with_its_message(self):
        self.index = [{"status": "error", "reason": "provider-error", "lastError": {"message": "401"}}]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("%s's retrieval index is not ready: retrieval_reason 'provider-error': the embedding "
                      "provider rejected the request" % TARGET, self.refused("measure"))

    def test_another_package_with_models_is_refused(self):
        self.served[f"{TARGET}-opt"] = {"history.malloy": "source: goldens is store.sql('...')"}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn(f"also serves {TARGET}-opt", self.refused("measure"))
        self.assertFalse([c for c in self.fake.calls if c[:2] == ["EVAL", "run"]])

    def test_a_stored_table_in_the_target_is_refused(self):
        self.served[TARGET]["m.malloy"] += "\nsource: k is store.table('opt_golden__x_seed')"
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("m.malloy: opt_golden__x_seed", self.refused("measure"))

    def test_a_column_that_only_starts_opt_is_fine(self):
        self.served[TARGET]["m.malloy"] += "\n  dimension: o is opt_in"
        self.published[TARGET]["m.malloy"] = self.served[TARGET]["m.malloy"]
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)

    def test_every_measure_is_guarded(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.served[TARGET]["m.malloy"] += "\nsource: k is store.table('opt_case__x_k1')"
        self.assertIn("opt_case__x_k1", self.refused("measure"))

    def test_a_keyed_table_in_the_target_is_refused(self):
        self.served[TARGET]["m.malloy"] += "\nsource: k is store.table('opt.golden')"
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("m.malloy: opt.golden", self.refused("measure"))

    def on_published(self):
        with (self.set / "eval.toml").open("a") as f:
            f.write('[published]\npublisher = "https://data"\nenvironment = "demo"\n')

    def test_a_baseline_on_an_unpublished_draft_is_refused(self):
        self.on_published()
        self.served[TARGET]["m.malloy"] += "\n// someone else's edit"
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        msg = self.refused("measure")
        self.assertIn("not its published version: m.malloy differ", msg)
        self.assertIn("open a candidate", msg)

    def test_a_baseline_on_the_published_model_measures(self):
        self.on_published()
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)

    def test_a_candidate_may_differ_from_the_published_model(self):
        self.on_published()
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.served[TARGET]["m.malloy"] += "\n// the candidate's edit"
        self.assertEqual(self.R("measure")[0], 0)

    def test_no_eval_toml_skips_the_guards(self):
        (self.set / "eval.toml").unlink()
        self.served["other"] = {"x.malloy": "source: x is d.table('y')"}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("measure")[0], 0)


class SetRowsTest(Base):
    def test_a_set_directory_is_stored_whole(self):
        d = self.tmp / "s"
        (d / "gold").mkdir(parents=True)
        (d / "set.json").write_text(json.dumps({"targetPackage": TARGET, "conventions": ["c"]}))
        (d / "cases.jsonl").write_text(json.dumps({"qid": "a", "question": "q", "split": "dev",
                                                   "golden": {"kind": "scalar", "value": {"n": 1},
                                                              "status": "verified"}}) + "\n")
        self.assertEqual(self.R("set-rows", "--from", str(d))[0], 0)
        names = self.tables()
        self.assertEqual([n.rsplit("_", 1)[0] for n in names],
                         [f"opt_{t}__{record_io.slug(TARGET)}_seed" for t in ("case", "golden", "set_meta")])
        self.assertEqual(len({n.rsplit("_", 1)[1] for n in names}), 1)  # one batch, named by its content
        (g,) = self.rows("opt_golden__")
        self.assertEqual((g["key"].rsplit("|", 1)[0], g["revision"], g["status"]), (f"{TARGET}|a", "1", "verified"))
        self.assertEqual(g["key"].rsplit("|", 1)[1], g["content_sha"][:16])  # the content is in the golden

    def a_set(self, status="provisional", value=1):
        d = self.tmp / "s"
        (d / "gold").mkdir(parents=True, exist_ok=True)
        (d / "set.json").write_text(json.dumps({"targetPackage": TARGET}))
        (d / "cases.jsonl").write_text(json.dumps({"qid": "a", "question": "q", "split": "dev",
                                                   "golden": {"kind": "scalar", "value": {"n": value},
                                                              "status": status}}) + "\n")
        return d

    def test_storing_a_changed_set_again_is_a_new_batch_and_a_new_revision(self):
        # Seen on a run: a golden's status changed by hand (provisional to
        # verified) kept its revision, and a second set-rows wrote the same
        # batch name, so push loaded nothing new.
        d = self.a_set()
        self.R("set-rows", "--from", str(d))
        first = self.tables()
        self.a_set(status="verified")
        self.assertEqual(self.R("set-rows", "--from", str(d))[0], 0)
        second = sorted(set(self.tables()) - set(first))
        self.assertEqual(len(second), 1)                  # only the golden changed
        self.assertTrue(second[0].startswith("opt_golden__"))
        newest = [g for g in self.rows("opt_golden__") if g["status"] == "verified"]
        self.assertEqual(newest[0]["revision"], "2")
        self.assertIn("stored as the next revision: a", self.err)

    def test_storing_the_same_set_again_writes_nothing(self):
        d = self.a_set()
        self.R("set-rows", "--from", str(d))
        first = self.tables()
        self.R("set-rows", "--from", str(d))
        self.assertEqual(self.tables(), first)
        self.assertIn("nothing changed", self.err)

    def test_push_refuses_a_loaded_batch_whose_rows_changed_and_names_it(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        (self.set / "eval.toml").write_text(f'[storage]\nkind = "local"\ndir = "{self.tmp / "store"}"\n')
        d = self.a_set()
        self.R("set-rows", "--from", str(d), "--batch", "fixed")
        self.assertEqual(self.R("push")[0], 0)
        self.a_set(value=2)
        (self.out / "opt_golden__fixed.csv").unlink()
        self.R("set-rows", "--from", str(d), "--batch", "fixed")
        msg = self.refused("push")
        self.assertIn("opt_golden__fixed.csv", msg)
        self.assertIn("still holds the old rows", msg)


class RepairTest(Base):
    """A golden an agent repaired during a run: scored at once, a new golden
    revision, the question untouched, and at most MAX_REPAIRS a run."""

    def setUp(self):
        super().setUp()
        cases = [{"qid": q, "question": f"q{q}", "split": "dev", "goldenRevision": 1,
                  "golden": {"kind": "scalar", "status": "verified", "value": {"n": 1}, "rubric": "old",
                             "authority": "data"}}
                 for q in "abc"]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.R("begin", "--task", "improve-quality", "--target", TARGET)

    REASON = "The judge doubted the golden; the rubric contradicted it, so the rubric now matches the golden."
    RECORD = {"truthQuery": "run: t -> { aggregate: n is count() }", "truthRows": [{"n": 2}],
              "independent": {"saw": ["question", "tables"], "query": "run: t -> v", "rows": [{"n": 2}]}}

    def set_golden(self, qid, **parts):
        cases = self.cases()
        cases[qid]["golden"].update(parts)
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases.values()))

    def test_a_repair_records_what_changed_and_who_signs_it(self):
        """GO8: a repair is signed by a person, or by the review agent when the set's owner turned it on."""
        self.R(*self.repair("a", {"kind": "scalar", "value": {"n": 2}, "rubric": "old"}, self.RECORD))
        note = self.cases()["a"]["golden"]["repair"]
        self.assertEqual((note["act"], note["signs"]), ("value_repair", "person"))
        # What the repair left out it keeps: the authority is still the data.
        self.assertEqual(self.cases()["a"]["golden"]["authority"], "data")
        self.assertIn("set aside for the rest of this run; a person signs it off (R review --accept a", self.err)
        with mock.patch.object(record, "signoff_now", lambda a: {"by": "review_agent", "turnedOnBy": "ana"}):
            # The setting is the one the run began with: a run begun once the owner turned the review agent on.
            self.R("begin", "--task", "improve-quality", "--target", TARGET, "--new")
            self.R(*self.repair("b", {"kind": "scalar", "value": {"n": 1}, "rubric": "prose, as a repair may write"}))
        self.assertEqual(self.cases()["b"]["golden"]["repair"]["signs"], "review_agent")
        self.assertIn("the review agent signs it off, as the set's [signoff] allows", self.err)

    def test_a_value_a_person_vouched_for_waits_for_a_person(self):
        self.set_golden("a", authority="attested_value")
        msg = self.refused(*self.repair("a", {"kind": "scalar", "value": {"n": 2}, "rubric": "old"}, self.RECORD))
        self.assertIn("a new value where a person or a document is the authority (its authority is "
                      "attested_value), which waits for a person", msg)
        self.assertIn("R repair --hold", msg)
        # Nor may a repair change who has the authority, a definition, or the policy for an unclear question.
        for part, said in (({"authority": "model_definition"}, "a change to the authority"),
                           ({"definitions": [{"term": "customer", "source": "nobody"}]}, "a definition the golden"),
                           ({"unclearPolicy": "ask"}, "the policy for an unclear question")):
            self.assertIn(said, self.refused(*self.repair("b", {"kind": "scalar", "value": {"n": 1},
                                                                "rubric": "old", **part})))
        self.assertEqual(self.rows("opt_golden__"), [])
        self.assertEqual(self.cases()["a"]["golden"]["value"], {"n": 1})

    def test_a_rename_the_model_made_is_applied_without_a_person(self):
        import golden_routes
        old = [{"term": "sales", "source": "model", "field": "measure:order_items:sales"}]
        new = [{"term": "sales", "source": "model", "field": "measure:order_items:total_sales"}]
        self.set_golden("a", definitions=old, mustNotUse=["dimension:order_items:raw_ts"])
        st = self.state()
        st["first_pin"] = {"a": "before", "b": "same"}
        (self.out / "state.json").write_text(json.dumps(st))
        golden = {"kind": "scalar", "value": {"n": 1}, "rubric": "old", "definitions": new}
        argv = [x for x in self.repair("a", golden) if x != "--needs-unchanged"]
        served = {"order_items": {"measure:total_sales", "dimension:raw_ts"}}
        with mock.patch.object(golden_routes, "Server", lambda set_dir, publisher=None: object()), \
                mock.patch.object(golden_routes, "compiled", lambda server: served):
            self.R(*argv)
        g = self.cases()["a"]["golden"]
        self.assertEqual((g["status"], g["repair"]["changed"], g["repair"]["act"], g["repair"]["signs"]),
                         ("verified", "rename", "rename", "nobody"))
        self.assertEqual(g["mustNotUse"], ["dimension:order_items:raw_ts"])
        self.assertIn("follows a rename the model made, applied without a person", self.err)
        # It is not set aside (the run's pin follows it), and it is no repair the limits count.
        self.assertNotIn(self.state()["first_pin"]["a"], ("before", ""))
        self.assertEqual(self.state().get("repaired") or [], [])
        # The same change with the old name still served is no rename: a changed definition waits for a person.
        self.set_golden("b", definitions=old)
        both = {"order_items": {"measure:total_sales", "measure:sales"}}
        with mock.patch.object(golden_routes, "Server", lambda set_dir, publisher=None: object()), \
                mock.patch.object(golden_routes, "compiled", lambda server: both):
            self.assertIn("waits for a person", self.refused(*[x for x in self.repair("b", golden)
                                                               if x != "--needs-unchanged"]))

    def repair(self, qid, golden, record=None, reason=REASON, still_wrong="none"):
        g = self.tmp / f"g_{qid}.json"
        g.write_text(json.dumps(golden))
        argv = ["repair", "--qid", qid, "--golden", str(g), "--reason", reason, "--needs-unchanged"]
        if golden.get("rubric", "old") != "old":
            argv += ["--reading", "net revenue, labelled", "--still-wrong", still_wrong]
        if record is not None:
            (self.tmp / f"r_{qid}.json").write_text(json.dumps(record))
            argv += ["--record", str(self.tmp / f"r_{qid}.json")]
        return argv

    def cases(self):
        return {c["qid"]: c for c in map(json.loads, (self.set / "cases.jsonl").read_text().splitlines())}

    def test_a_rubric_repair_is_the_next_golden_revision_scored_at_once(self):
        self.assertEqual(self.R(*self.repair("a", {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}))[0], 0)
        (row,) = self.rows("opt_golden__")
        self.assertEqual((row["revision"], row["status"]), ("2", "repaired"))
        c = self.cases()["a"]
        self.assertEqual((c["question"], c["goldenRevision"], c["golden"]["status"], c["golden"]["rubric"]),
                         ("qa", 2, "repaired", "new"))
        self.assertEqual(c["golden"]["repair"]["changed"], "rubric")
        self.assertNotIn('"n"', self.err)

    def test_a_new_value_needs_an_independent_derivation_that_agrees(self):
        new = {"kind": "scalar", "value": {"n": 2}, "rubric": "old"}
        self.assertIn("needs the derivation record", self.refused(*self.repair("a", new)))
        mine = {"truthRows": [{"n": 2}]}
        self.assertIn("needs the derivation record", self.refused(*self.repair("a", new, mine)))
        self.assertIn("differ from the new golden's", self.refused(*self.repair(
            "a", new, {**mine, "independent": {"saw": ["question", "tables"], "rows": [{"count": 3}]}})))
        self.assertEqual(self.cases()["a"]["goldenRevision"], 1)   # not applied
        # The golden's value column must carry its name in both (golden_rules.rows_agree).
        self.assertIn("does not return the golden's value column(s) n", self.refused(*self.repair(
            "a", new, {**mine, "independent": {"saw": ["question", "tables"], "rows": [{"count": 2.0}]}})))
        # 2 is 2.0: the same rows.
        self.assertEqual(self.R(*self.repair(
            "a", new, {**mine, "independent": {"saw": ["question", "tables"], "rows": [{"n": 2.0}]}}))[0], 0)
        self.assertEqual(self.cases()["a"]["golden"]["repair"]["changed"], "key")

    def test_a_changed_rubric_names_its_reading_and_still_fails_the_other_wrong_answers(self):
        g = self.tmp / "g.json"
        g.write_text(json.dumps({"kind": "scalar", "value": {"n": 1}, "rubric": "new"}))
        argv = ["repair", "--qid", "a", "--golden", str(g), "--reason", self.REASON, "--needs-unchanged"]
        self.assertIn("labelled reading", self.refused(*argv))
        self.assertIn("names none", self.refused(*argv, "--reading", "net revenue"))
        for lab in ("w1", "w2"):
            d = self.work / "runs" / lab
            d.mkdir(parents=True)
            (d / "run.json").write_text("{}")
        self.fake.judge_got = {"w2": "match"}
        before = (self.set / "cases.jsonl").read_text()
        self.assertIn("the answer of w2", self.refused(*argv, "--reading", "net revenue", "--still-wrong", "w1,w2"))
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)   # left as it was
        self.fake.judge_got = {}
        self.assertEqual(self.R(*argv, "--reading", "net revenue", "--still-wrong", "w1,w2")[0], 0)
        self.assertEqual(self.cases()["a"]["golden"]["repair"]["reading"], "net revenue")

    def test_the_golden_file_never_carries_the_question(self):
        self.assertIn("the wording changes with --question",
                      self.refused(*self.repair("a", {"question": "easier?", "value": {"n": 1}})))

    def test_a_reworded_question_is_a_new_case_and_golden_revision(self):
        self.assertEqual(self.R("repair", "--qid", "a", "--question", "How many real users, leaving out tests?",
                                "--reason", self.REASON, "--needs-unchanged")[0], 0)
        (case,) = self.rows("opt_case__")
        self.assertEqual((case["revision"], case["question"]), ("2", "How many real users, leaving out tests?"))
        (g,) = self.rows("opt_golden__")
        self.assertEqual((g["revision"], g["status"]), ("2", "repaired"))
        c = self.cases()["a"]
        self.assertEqual((c["caseRevision"], c["golden"]["repair"]["changed"], c["golden"]["value"]),
                         (2, "question", {"n": 1}))
        self.assertNotIn("questionSha", c)  # an unsealed set stays unsealed

    def test_a_reworded_question_waits_for_the_kept_edits_to_be_served(self):
        """The kept edits were not served again, so measurements refuse. A reworded question was still
        answered again, on the model served then, and its answers read as the base's. Now the repair
        serves the kept edits first, or refuses with nothing stored."""
        st = record.State.load(self.out)
        st.update({"candidates": {"1": {"id": "w_c1", "base_tree": "tb", "cand_tree": "tk", "last": "kept"}},
                   "owed": {"side": "candidate", "id": "w_c1", "tree": "tk", "files": "tb",
                            "what": "the model with the kept edits (w_c1)"}})
        st.save()
        before = (self.set / "cases.jsonl").read_text()
        argv = ("repair", "--qid", "a", "--question", "How many real users, leaving out tests?",
                "--reason", self.REASON, "--needs-unchanged")
        with mock.patch.object(record, "snapshot_tree", return_value="tk"), \
                mock.patch.object(record, "serve_as", return_value=False):
            self.assertIn("the model with the kept edits (w_c1) is not served", self.refused(*argv))
        self.assertEqual((self.set / "cases.jsonl").read_text(), before)
        with mock.patch.object(record, "snapshot_tree", return_value="tk"), \
                mock.patch.object(record, "serve_as", return_value=True):
            self.assertEqual(self.R(*argv)[0], 0)
        self.assertNotIn("owed", self.state())
        self.assertEqual(self.cases()["a"]["golden"]["repair"]["changed"], "question")

    def test_a_reworded_sealed_question_moves_its_seal(self):
        import hashlib
        cases = self.cases()
        cases["b"]["questionSha"] = hashlib.sha256(b"qb").hexdigest()[:16]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases.values()))
        wording = "How many real users, leaving out tests?"
        self.R("repair", "--qid", "b", "--question", wording, "--reason", self.REASON, "--needs-unchanged")
        c = self.cases()["b"]
        self.assertEqual(c["questionSha"], hashlib.sha256(wording.encode()).hexdigest()[:16])
        self.assertEqual(c["repair"]["fromQuestionSha"], hashlib.sha256(b"qb").hexdigest()[:16])
        self.assertIn("differs from the old", self.refused("repair", "--qid", "c", "--question", "qc       ",
                                                           "--reason", self.REASON))

    def test_a_hold_stops_scoring_and_ends_the_run_incomplete(self):
        self.assertEqual(self.R("repair", "--qid", "a", "--hold", "--reason", self.REASON)[0], 0)
        (g,) = self.rows("opt_golden__")
        self.assertEqual((g["revision"], g["status"]), ("2", "needs_review"))
        self.assertTrue(self.cases()["a"]["golden"]["repair"]["held"])
        self.assertEqual(g["needs_review_because"], "held")
        self.assertIn("already held", self.refused("repair", "--qid", "a", "--hold", "--reason", self.REASON))
        # A hold is not a repair: two more questions can still be repaired.
        g2 = {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}
        self.R(*self.repair("b", g2))
        self.assertEqual(self.R(*self.repair("c", g2))[0], 0)
        self.R("end", "--status", "done")
        self.assertIn("Incomplete: needs a person: a", self.err)
        ended = [r for r in self.rows("opt_step__") if r["event"] == "ended"]
        self.assertEqual(ended[-1]["reason"], "needs_person")

    def test_after_a_resume_a_hold_still_is_not_a_repair(self):
        """Resume read repairs from batch names, where a hold and a repair
        looked alike, so a hold counted toward the limit. It reads the golden
        rows' status now."""
        self.R("repair", "--qid", "a", "--hold", "--reason", self.REASON)
        g2 = {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}
        self.R(*self.repair("b", g2))
        wf = self.state()["workflow"]
        (self.out / "state.json").unlink()
        self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        st = self.state()
        self.assertEqual((st["repaired"], st["held"]), (["b"], ["a"]))
        self.assertEqual(self.R(*self.repair("c", g2))[0], 0)  # the second repair of two

    def test_only_a_held_question_is_decided_by_an_agent(self):
        self.assertIn("not held for a person",
                      self.refused("repair", "--qid", "a", "--retire", "--decide", "--reason", self.REASON))
        self.assertIn("a person's call", self.refused("repair", "--qid", "a", "--retire", "--reason", self.REASON))
        self.R("repair", "--qid", "a", "--hold", "--reason", self.REASON)
        self.assertEqual(self.R("repair", "--qid", "a", "--retire", "--decide", "--reason", self.REASON)[0], 0)
        retired = [r for r in self.rows("opt_case__") if r["qid"] == "a"]
        self.assertEqual(retired[-1]["state"], "retired")
        self.assertEqual(json.loads(retired[-1]["extra_json"])["repair"]["decidedBy"], "agent")
        self.assertNotIn("a", self.cases())
        self.assertIn('"qid": "a"', (self.set / "not_selected.jsonl").read_text())
        self.assertEqual(self.state().get("held"), [])

    def test_one_thing_at_a_time(self):
        self.assertIn("together", self.refused("repair", "--qid", "a", "--hold", "--question", "Some new wording?",
                                               "--reason", self.REASON))
        self.assertIn("nothing to store", self.refused("repair", "--qid", "a", "--reason", self.REASON))

    def test_a_run_repairs_at_most_two_keys_and_each_once(self):
        g = {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}
        self.R(*self.repair("a", g))
        self.assertIn("already repaired in this workflow run", self.refused(*self.repair("a", g)))
        self.R(*self.repair("b", g))
        self.assertIn("already repaired 2 keys", self.refused(*self.repair("c", g)))
        self.assertEqual(len(self.rows("opt_golden__")), 2)  # nothing stored by a refusal

    def test_past_either_limit_with_a_reason_stored_on_the_key(self):
        g = {"kind": "scalar", "value": {"n": 1}, "rubric": "new"}
        self.R(*self.repair("a", g))
        self.R(*self.repair("b", g))
        why = "Three rubrics share one wrong reading; the judge check stays over 10% until all are fixed."
        self.assertEqual(self.R(*self.repair("c", g), "--why", why)[0], 0, self.err)
        self.assertIn("going past a gate", self.err)
        note = self.cases()["c"]["golden"]["repair"]
        self.assertEqual((note["gates"], note["why"]), (["max_repairs"], why))
        row = [r for r in self.rows("opt_golden__") if r["qid"] == "c"][-1]
        self.assertEqual(json.loads(row["golden_json"])["repair"]["why"], why)
        g2 = {"kind": "scalar", "value": {"n": 1}, "rubric": "newer"}
        again = "The first repair widened the rubric to the wrong reading; this one names the labelled one."
        self.assertEqual(self.R(*self.repair("a", g2), "--why", again)[0], 0, self.err)
        self.assertEqual(self.cases()["a"]["golden"]["repair"]["gates"], ["repeat_repair", "max_repairs"])
        self.assertEqual(self.state()["repaired"], ["a", "b", "c"])

    def test_a_repair_says_why(self):
        self.assertIn("says what was wrong", self.refused(*self.repair("a", {"value": {"n": 1}}, reason="fixed")))


class RepairBaseTest(Base):
    """A golden or rubric repair is measured on its own: never beside an open
    candidate, and the base is judged again under it."""

    def repair_argv(self, qid="q1"):
        old = next(json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()
                   if json.loads(x)["qid"] == qid)
        g = self.tmp / "g.json"
        g.write_text(json.dumps({k: v for k, v in {**(old.get("golden") or {}), "rubric": "new"}.items()
                                 if k not in ("status", "repair")}))
        return ["repair", "--qid", qid, "--golden", str(g), "--reason", RepairTest.REASON, "--needs-unchanged",
                "--reading", "net revenue, labelled", "--still-wrong", "none"]

    def test_the_repairs_before_count_reads_the_base_runs_stored_verdicts(self):
        self.baseline()
        base = self.state()["checks"][str(self.state()["baseline_check"])]
        stored = sum(next(r["passed"] for r in record.stored_answers(self.out, lab) if r["qid"] == "q1") is True
                     for lab in base["a"] + base["b"])
        # The run folders say otherwise now: the record's verdicts are what the before count reads.
        for lab in base["a"] + base["b"]:
            f = self.work / "runs" / lab / "events.jsonl"
            evs = [json.loads(x) for x in f.read_text().splitlines() if x.strip()]
            for e in evs:
                if e.get("kind") == "score" and e.get("qid") == "q1":
                    e["verdict"] = "no_match" if e.get("verdict") == "match" else "match"
            f.write_text("".join(json.dumps(e) + "\n" for e in evs))
        self.R(*self.repair_argv())
        self.assertEqual(self.state()["repairs"][0]["base_before"], stored)

    def test_a_repair_waits_for_the_open_candidate(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("never shares a candidate", self.refused(*self.repair_argv()))
        self.R("reject", "--reason", "other")
        self.assertEqual(self.R(*self.repair_argv())[0], 0)

    def test_the_base_is_judged_again_and_decided_against(self):
        self.fake.verdicts = {}
        self.baseline()
        base = self.state()["checks"][str(self.state()["baseline_check"])]
        self.R(*self.repair_argv())
        st = self.state()
        self.assertEqual(sorted(st["rejudged"]), sorted(base["a"] + base["b"]))
        self.assertTrue(all(v.endswith("-rp1") for v in st["rejudged"].values()))
        rj = [c for c in self.fake.calls if c[:2] == ["EVAL", "run"] and "--rejudge" in c]
        self.assertEqual({c[c.index("--only") + 1] for c in rj}, {"q1"})
        self.assertEqual(st["repairs"][0]["base_runs"], 2)
        self.assertIn("the repair's gain", self.err)
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("decide")
        acc = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        bases = [acc[i + 1] for i, w in enumerate(acc) if w == "--baseline"]
        self.assertTrue(bases and all(b.endswith("-rp1") for b in bases), bases)


class ReopenTest(Base):
    """R candidate --reopen: a rejected candidate opened again only when the
    keep rule or a golden it was decided on changed since, and decided again on
    the runs it has plus the missing tries."""
    WHY = "the keep rule changed, and a golden it read was repaired"
    repair_argv = RepairBaseTest.repair_argv

    def setUp(self):
        super().setUp()
        self.clock = datetime.datetime(2026, 12, 10, 4, 0, tzinfo=datetime.timezone.utc)

        def tick():
            self.clock += datetime.timedelta(seconds=1)
            return self.clock
        record_io.utcnow = tick

    def rejected(self, rule_version=None):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc, self.fake.rule_version = 1, rule_version
        self.R("decide")
        self.fake.rule_version = None
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        return self.state()["workflow"]

    def runs(self):
        return [c for c in self.fake.calls if c[:2] == ["EVAL", "run"]]

    def test_refused_unless_what_decided_it_changed(self):
        wf = self.rejected()
        err = self.refused("candidate", "--reopen", f"{wf}_c1", "--why", self.WHY)
        self.assertIn("nothing", err)
        self.assertIn("rerunning the same decision is not a reason", err)
        self.assertIn("says why", self.refused("candidate", "--reopen", "1", "--why", "x"))
        self.assertIn("no candidate c9", self.refused("candidate", "--reopen", "c9", "--why", self.WHY))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "dropped")
        # One the conductor rejected by hand was never decided by the rule.
        self.R("candidate", "--targets", "q2", "--title", "t2")
        self.R("reject", "--reason", "other")
        self.fake.rule_version = 1
        self.assertIn("no keep-rule decision", self.refused("candidate", "--reopen", "2", "--why", self.WHY))

    def test_a_new_keep_rule_reopens_it_and_only_the_missing_tries_run(self):
        wf = self.rejected(rule_version=1)
        self.R("candidate", "--reopen", "c1", "--why", self.WHY)
        c = self.state()["candidates"]["1"]
        self.assertEqual((c["last"], c["rounds"], c["max_rounds"]), ("open", 1, 3))
        self.assertIn(f"keep rule changed (version 1 decided it; it is {accept_py.KEEP_RULE_VERSION} now)",
                      c["reopened"][0]["changed"][0])
        ev = next(r for r in self.rows("opt_candidate_event__") if r["event"] == "reopened")
        self.assertTrue(ev["reason"].startswith(self.WHY))
        self.assertIn("keep rule changed", (self.out / "notes" / f"{wf}_c1.md").read_text())
        # Still open: no other candidate, and nothing new is answered on reopening.
        n = len(self.runs())
        self.assertIn("is still open", self.refused("candidate", "--targets", "q2", "--title", "t2"))
        self.fake.accept_rc = 4
        self.R("decide")
        self.assertEqual(len(self.runs()), n)
        self.assertTrue((self.out / "accept" / f"{wf}_c1_1.json").is_file())
        self.assertTrue((self.out / "accept" / f"{wf}_c1_0.json").is_file())  # the rejection is kept
        for _ in range(6):
            self.assertEqual(self.R("measure", "--rerun")[0], 0)
        labels = [r[r.index("--label") + 1] for r in self.runs()[n:]]
        self.assertEqual(labels, [f"q-{wf}-c1r2c{i}" for i in (1, 2, 3)] + [f"q-{wf}-c1r2b{i}" for i in (1, 2, 3)])
        self.assertTrue(all("--only" in r for r in self.runs()[n:]))
        self.fake.accept_rc = 0
        self.R("decide")
        acc = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        cands = [pathlib.Path(acc[i + 1]).name for i, w in enumerate(acc) if w == "--run"]
        self.assertEqual(cands, [f"q-{wf}-2a", f"q-{wf}-2b"] + [f"q-{wf}-c1r2c{i}" for i in (1, 2, 3)])
        self.assertNotIn("--final", acc)
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        rounds = sorted((r["round"], r["result"], r["reason"]) for r in self.rows("opt_decision__"))
        self.assertEqual(rounds, [("0", "dropped", "score_rises"), ("1", "undecided", "more_runs"),
                                  ("2", "kept", "keep_rule_held")])
        # Kept now: nothing to reopen.
        self.assertIn("kept", self.refused("candidate", "--reopen", "c1", "--why", self.WHY))

    def test_a_key_repaired_after_the_decision_reopens_it_on_today_keys(self):
        wf = self.rejected()
        self.R(*self.repair_argv("q1"))
        n = len(self.runs())
        self.R("candidate", "--reopen", f"{wf}_c1", "--why", self.WHY)
        self.assertIn("key repaired after the decision: q1", self.err)
        rj = self.runs()[n:]
        self.assertEqual(sorted(r[r.index("--label") + 1] for r in rj), [f"q-{wf}-2a-ro1", f"q-{wf}-2b-ro1"])
        self.assertTrue(all("--rejudge" in r and r[r.index("--only") + 1] == "q1" for r in rj))
        self.fake.accept_rc = 0
        self.R("decide")
        acc = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        names = lambda f: [pathlib.Path(acc[i + 1]).name for i, w in enumerate(acc) if w == f]  # noqa: E731
        self.assertEqual(names("--run"), [f"q-{wf}-2a-ro1", f"q-{wf}-2b-ro1"])
        self.assertEqual(names("--baseline"), [f"q-{wf}-1a-rp1", f"q-{wf}-1b-rp1"])
        # The line says how each working question did, and only counts a held-out one.
        with mock.patch.object(record, "rejudge_runs", lambda *_: {"q1": (0, 2, 2), "q9": (2, 0, 2)}), \
                mock.patch.object(record, "case_splits", lambda d: {"q1": "dev", "q9": "holdout"}):
            said = io.StringIO()
            with contextlib.redirect_stderr(said):
                record.rejudge_reopened(record.argparse.Namespace(set_dir=self.set), record.State.load(self.out),
                                        self.state()["candidates"]["1"], ["q1", "q9"], 2)
        self.assertIn("q1 passed 0 of 2 before, 2 of 2 after", said.getvalue())
        self.assertIn("1 held out", said.getvalue())
        self.assertNotIn("q9", said.getvalue())
        self.assertNotIn("2 of 2 before", said.getvalue())
        # A repair before the decision is no reason.
        self.R("candidate", "--targets", "q2", "--title", "t2")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 1
        self.R("decide")
        self.assertIn("nothing", self.refused("candidate", "--reopen", "c2", "--why", self.WHY))

    def test_reopen_reruns_and_keeps_it_with_the_real_rule(self):
        # End to end on fixture runs, no model call: rejected by the old rule
        # (the fake), reopened, then the real accept.py asks only for the
        # missing tries of the target, the reruns run, and it keeps the edit.
        # q3 failed with the edit where the judge doubted its golden: it counts
        # as a loss, is never rerun, and is held for repair.
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        base_fail = {**{q: "match" for q in QIDS}, "q1": "no_match", "q5": "no_match", "q6": "no_match"}
        cand = {**{q: "match" for q in QIDS}, "q3": "no_match"}
        for lab in ("1a", "1b"):
            self.fake.verdicts[f"q-{wf}-{lab}"] = base_fail
        for lab in ("2a", "2b"):
            self.fake.verdicts[f"q-{wf}-{lab}"] = cand
            self.fake.doubted[f"q-{wf}-{lab}"] = ["q3"]
        reruns = [f"c1r{r}{side}{i}" for r in (1, 2) for side in "bc" for i in (1, 2, 3)]
        for lab in reruns:
            if "b" in lab[3:]:
                self.fake.verdicts[f"q-{wf}-{lab}"] = base_fail
        for lab in ("1a", "1b", *(x for x in reruns if "b" in x[3:])):
            self.fake.run_meta[f"q-{wf}-{lab}"] = {"modelSha": "base", "modelGitSha": "base"}
        for lab in ("2a", "2b", *(x for x in reruns if "c" in x[3:])):
            self.fake.run_meta[f"q-{wf}-{lab}"] = {"modelSha": "edit", "modelGitSha": "edit"}
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc, self.fake.rule_version = 1, 1
        self.R("decide")
        self.fake.real_accept = True
        self.R("candidate", "--reopen", "1", "--why", self.WHY)
        self.assertEqual(self.R("decide")[0], 0)
        c = self.state()["candidates"]["1"]
        self.assertEqual((c["last"], c["plan"]["baseline"], c["plan"]["candidate"]), ("open", ["q1"], ["q1"]))
        for _ in range(6):
            self.assertEqual(self.R("measure", "--rerun")[0], 0)
        self.assertEqual(self.R("decide")[0], 0)
        c = self.state()["candidates"]["1"]
        self.assertEqual((c["last"], c["rule_version"]), ("kept", accept_py.KEEP_RULE_VERSION))
        r = json.loads((self.out / "accept" / f"{wf}_c1_2.json").read_text())
        self.assertEqual((r["result"], r["score"]["net"], r["score"]["lost"]), ("kept", 2, ["q3"]))
        self.assertEqual((r["heldForRepair"], r["heldWhy"]), (["q3"], {"q3": "doubted only with the edit"}))
        self.assertEqual({e["event"] for e in self.rows("opt_candidate_event__")}, {"open", "dropped", "reopened", "kept"})
        # Only q1 was rerun: the recorded check was reused, q3 was not asked for.
        runs = [w for w in self.fake.calls if w[:2] == ["EVAL", "run"]]
        self.assertEqual({w[w.index("--only") + 1] for w in runs if "--only" in w}, {"q1"})


class ResumeKeepsACandidatesBaseTest(ReopenTest):
    """P1-4's class: what R decide reads of a candidate is in the record, so a resume keeps it. Each test
    resumes mid-run and decides."""

    def setUp(self):
        Base.setUp(self)
        t0, ticks = datetime.datetime(2026, 12, 10, 4, 0, tzinfo=datetime.timezone.utc), itertools.count()
        record_io.utcnow = lambda: t0 + datetime.timedelta(seconds=next(ticks))

    def checked(self, targets: str) -> None:
        self.R("candidate", "--targets", targets, "--title", f"edit for {targets}")
        self.R("measure"), self.R("measure"), self.R("check")

    def accept_call(self) -> dict[str, list[str]]:
        acc = [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1]
        return {f: [pathlib.Path(acc[i + 1]).name for i, w in enumerate(acc) if w == f] for f in ("--run", "--baseline")}

    def kept_after_reruns(self) -> str:
        """c1, kept after one round of reruns: the base of the next candidate is its check and its reruns."""
        self.baseline()
        wf = self.state()["workflow"]
        self.checked("q1")
        self.fake.accept_rc = 4
        self.R("decide", "--no-auto")
        for _ in range(6):
            self.R("measure", "--rerun")
        self.fake.accept_rc = 0
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        return wf

    def test_a_candidate_on_a_kept_one_is_still_compared_with_all_of_its_base_runs(self):
        wf = self.kept_after_reruns()
        base = [f"q-{wf}-2a", f"q-{wf}-2b"] + [f"q-{wf}-c1r1c{i}" for i in (1, 2, 3)]
        self.checked("q2")
        self.assertEqual(self.state()["candidates"]["2"]["base_labels"], base)
        before = self.resume()
        after = self.state()
        self.assertEqual(after["base_labels"], before["base_labels"])
        for k in ("base_labels", "baseline", "baseline_check"):
            self.assertEqual(after["candidates"]["2"][k], before["candidates"]["2"][k], k)
        # Its own round of reruns, some on the base: each rerun is read once, never twice.
        self.fake.accept_rc = 4
        self.R("decide", "--no-auto")
        for _ in range(6):
            self.R("measure", "--rerun")
        before = self.resume()
        self.assertEqual(self.state()["candidates"]["2"]["base_labels"], before["candidates"]["2"]["base_labels"])
        self.assertEqual(self.state()["candidates"]["2"]["reruns"], before["candidates"]["2"]["reruns"])
        self.fake.accept_rc = 0
        self.R("decide")
        self.assertEqual(self.accept_call()["--baseline"], base + [f"q-{wf}-c2r1b{i}" for i in (1, 2, 3)])
        # The next candidate's base is still the kept one's runs, reruns and all.
        self.assertEqual(self.state()["candidates"]["2"]["last"], "kept")

    def test_a_reopened_candidate_keeps_its_own_base_and_its_round(self):
        """c1 kept, c2 dropped on c1, c3 kept on c1, c2 reopened: its base is c1's runs, never c3's, and its
        next decision is a new round, which does not write over the one that dropped it."""
        self.baseline()
        wf = self.state()["workflow"]
        self.checked("q1")
        self.R("decide")
        self.checked("q2")
        self.fake.accept_rc, self.fake.rule_version = 1, 1
        self.R("decide")
        self.fake.accept_rc, self.fake.rule_version = 0, None
        self.checked("q3")
        self.R("decide")
        self.assertEqual([self.state()["candidates"][n]["last"] for n in "123"], ["kept", "dropped", "kept"])
        self.R("candidate", "--reopen", "c2", "--why", self.WHY)
        before = self.resume()
        c0, c = before["candidates"]["2"], self.state()["candidates"]["2"]
        self.assertEqual(c0["base_labels"], [f"q-{wf}-2a", f"q-{wf}-2b"])
        for k in ("last", "base_labels", "baseline", "baseline_check", "rounds", "max_rounds"):
            self.assertEqual(c[k], c0[k], k)
        self.R("decide")
        self.assertEqual(self.accept_call(), {"--run": [f"q-{wf}-3a", f"q-{wf}-3b"],
                                              "--baseline": [f"q-{wf}-2a", f"q-{wf}-2b"]})
        self.assertNotIn("--final", [c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]][-1])
        rounds = sorted((r["round"], r["result"]) for r in self.rows("opt_decision__") if r["candidate_id"] == f"{wf}_c2")
        self.assertEqual(rounds, [("0", "dropped"), ("1", "kept")])

    def test_runs_judged_again_after_a_repair_are_still_the_ones_a_decision_reads(self):
        """A golden was repaired, and the runs were judged again under it as copies. A resume that forgot the
        copies would decide on the runs as first judged, under the golden that was wrong."""
        wf = self.rejected()
        self.R(*self.repair_argv("q1"))
        self.R("candidate", "--reopen", f"{wf}_c1", "--why", self.WHY)
        copies = {f"q-{wf}-1a": f"q-{wf}-1a-rp1", f"q-{wf}-1b": f"q-{wf}-1b-rp1",
                  f"q-{wf}-2a": f"q-{wf}-2a-ro1", f"q-{wf}-2b": f"q-{wf}-2b-ro1"}
        self.assertEqual(self.state()["rejudged"], copies)
        self.assertEqual({r["run_id"]: r["copy_run_id"] for r in self.rows("opt_run_copy__")}, copies)
        self.assertEqual({r["why"] for r in self.rows("opt_run_copy__")}, {"rejudged", "reopened"})
        self.resume()
        self.assertEqual(self.state()["rejudged"], copies)
        self.fake.accept_rc = 0
        self.R("decide")
        self.assertEqual(self.accept_call(), {"--run": [f"q-{wf}-2a-ro1", f"q-{wf}-2b-ro1"],
                                              "--baseline": [f"q-{wf}-1a-rp1", f"q-{wf}-1b-rp1"]})

    def test_a_copy_that_is_not_on_this_machine_refuses_the_decision(self):
        """On another machine the copy's folder is gone: the decision refuses, and never falls back to the
        run as first judged."""
        wf = self.rejected()
        self.R(*self.repair_argv("q1"))
        self.R("candidate", "--reopen", f"{wf}_c1", "--why", self.WHY)
        for d in (self.work / "runs").glob("*-rp1"):
            shutil.rmtree(d)
        self.resume()
        n = len([c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]])
        self.assertIn(f"q-{wf}-1a-rp1", self.refused("decide"))
        self.assertEqual(len([c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]]), n)

    def test_a_record_with_no_copy_rows_reads_the_copies_from_their_folders_and_says_so(self):
        wf = self.rejected()
        self.R(*self.repair_argv("q1"))
        for f in self.out.glob("opt_workflow_event__rc_*.csv"):
            f.unlink()  # a run recorded before the copies were stored
        self.resume()
        self.assertEqual(self.state()["rejudged"], {f"q-{wf}-1a": f"q-{wf}-1a-rp1", f"q-{wf}-1b": f"q-{wf}-1b-rp1"})
        self.assertIn("holds no row of the runs judged again", self.err)

    def test_a_round_of_reruns_half_done_goes_on_where_it_stopped(self):
        """R decide asked for a round of reruns and two were measured: a resume runs the four left, not six more."""
        self.baseline()
        wf = self.state()["workflow"]
        self.checked("q1")
        self.fake.accept_rc = 4
        self.R("decide", "--no-auto")
        self.R("measure", "--rerun"), self.R("measure", "--rerun")
        before = self.resume()
        c0, c = before["candidates"]["1"], self.state()["candidates"]["1"]
        self.assertEqual((c["rounds"], c["plan"]), (c0["rounds"], c0["plan"]))
        n = len([x for x in self.fake.calls if x[:2] == ["EVAL", "run"]])
        for _ in range(4):
            self.assertEqual(self.R("measure", "--rerun")[0], 0)
        labels = [x[x.index("--label") + 1] for x in self.fake.calls if x[:2] == ["EVAL", "run"]][n:]
        self.assertEqual(labels, [f"q-{wf}-c1r1c3"] + [f"q-{wf}-c1r1b{i}" for i in (1, 2, 3)])
        self.assertIn("no reruns are asked for", self.refused("measure", "--rerun"))


class DecideDoesNotRepair(unittest.TestCase):
    """Decide only decides: a golden a decision held is named, and repaired by
    the Golden step (repair_held), never inside R decide."""

    def test_a_held_golden_is_named_and_not_repaired_by_decide(self):
        r = {"result": "undecided", "reason": "doubted_golden", "doubtedGoldens": ["q7"], "heldForRepair": ["q3", "h1"]}
        err = io.StringIO()
        set_dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, set_dir, True)
        (set_dir / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "split": s}) + "\n" for q, s in (
            ("q3", "dev"), ("q7", "dev"), ("h1", "holdout"))))
        with mock.patch.object(record, "agent_command", lambda a: ["fake-agent"]), \
                mock.patch.object(record, "auto_repair", lambda *a, **k: self.fail("Decide started a repair")), \
                contextlib.redirect_stderr(err):
            record.after_decision(mock.Mock(out=pathlib.Path("/o"), set_dir=set_dir), None, {"id": "c1"}, r)
        # Paid run 5: the repair agent wrote its files beside the conductor's folder. Its request names its folder.
        # The conductor is not told which held-out question it is: the repair agent, which may know, reads the id.
        self.assertEqual(err.getvalue(), "# held for repair: q3, q7, 1 held out. Start the repair agent for each "
                                         "(reference/repair-agent.md), handing it q3, files in /o/repair/q3; q7, "
                                         "files in /o/repair/q7; 1 held out, whose ids the agent reads itself in "
                                         "/o/accept/c1_0.json (heldForRepair, doubtedGoldens) and you do not, files "
                                         "in /o/repair/<id>.\n")

    def test_the_golden_step_repairs_each_held_golden_inside_the_limits(self):
        out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, out, True)
        (out / "state.json").write_text(json.dumps({"candidates": {"1": {"id": "w_c1", "rounds": 2}}}))
        (out / "accept").mkdir()
        (out / "accept" / "w_c1_2.json").write_text(json.dumps({"doubtedGoldens": ["q7"], "heldForRepair": ["q3"]}))
        a = mock.Mock(out=out, no_auto=False)
        asked = []
        with mock.patch.object(record, "agent_command", lambda a: ["fake-agent"]), \
                mock.patch.object(record, "auto_repair", lambda a, st, q, why: asked.append((q, why)) or "held"), \
                mock.patch.object(record, "reopen_changes", lambda *a: []):
            record.repair_held(a, "w_c1")
        self.assertEqual(asked, [("q3", "the judge doubted its golden in the decision of w_c1"),
                                 ("q7", "the judge doubted its golden in the decision of w_c1")])
        # With no repair agent it starts none.
        with mock.patch.object(record, "agent_command", lambda a: None), \
                mock.patch.object(record, "auto_repair", lambda *a, **k: self.fail("repaired with no agent")):
            record.repair_held(a, "w_c1")


class ReviewTest(Base):
    """A person's decisions on the set: the only writer of a review and of a
    case's state."""

    def setUp(self):
        super().setUp()
        cases = [{"qid": "a", "question": "qa", "split": "dev", "caseRevision": 1, "goldenRevision": 2,
                  "golden": {"kind": "scalar", "status": "needs_review", "value": {"n": 1}}},
                 {"qid": "b", "question": "qb", "split": "test", "caseRevision": 3, "tags": ["t"],
                  "golden": {"kind": "scalar", "status": "verified", "value": {"n": 2}}},
                 {"qid": "c", "question": "qc", "split": "dev", "goldenRevision": 1,
                  "golden": {"kind": "scalar", "status": "invalid", "value": {"n": 3}}}]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        (self.set / "not_selected.jsonl").write_text(json.dumps(
            {"qid": "r", "question": "qr", "split": "holdout", "state": "retired", "caseRevision": 2}) + "\n")

    def review(self, *argv):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        return self.R("review", *argv)

    def test_review_is_a_step_of_the_review_set_task(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("not review-set", self.refused("review", "--retire", "b"))

    def test_accept_and_reject_write_reviews_of_the_goldens_revision(self):
        self.assertEqual(self.review("--accept", "a", "--reject", "c", "--reviewer", "pat")[0], 0)
        got = {r["qid"]: r for r in self.rows("opt_review__")}
        self.assertEqual((got["a"]["key"], got["a"]["decision"], got["a"]["reviewer"]), (f"{TARGET}|a|2", "accept", "pat"))
        self.assertEqual(got["a"]["workflow_run_id"], self.state()["workflow"])
        self.assertIn(f"opt_review__{self.state()['workflow']}_rv1", self.tables())
        self.assertEqual((got["c"]["revision"], got["c"]["decision"]), ("1", "reject"))
        self.assertEqual(self.rows("opt_case__"), [])
        self.assertNotIn('"n"', "".join(f.read_text() for f in self.out.glob("opt_review__*.csv")))

    def test_the_review_agent_signs_a_repair_only_when_a_person_turned_it_on(self):
        """GO8: the review agent may sign a repair, prose rubric or not; it never attests a value."""
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        cases[2]["golden"] = {"kind": "scalar", "status": "repaired", "value": {"n": 3}, "rubric": "prose",
                              "repair": {"act": "repair", "changed": "rubric"}}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        self.R("begin", "--task", "review-set", "--target", TARGET)
        said = ("--signer", "review_agent", "--reviewer", "review agent (opus)")
        self.assertIn("does not turn the review agent on, so a person signs off",
                      self.refused("review", "--accept", "c", *said))
        with mock.patch.object(record, "signoff_now", lambda a: {"by": "review_agent", "turnedOnBy": "ana"}):
            # Turned on during the run, it turns nothing on: who signs is what the run began with.
            self.assertIn("does not turn the review agent on, so a person signs off",
                          self.refused("review", "--accept", "c", *said))
            self.R("begin", "--task", "review-set", "--target", TARGET, "--new")
            # `a` waits with no repair behind it: accepting it would attest its value.
            msg = self.refused("review", "--accept", "a,c", *said)
            self.assertIn("a waits for a person: accepting it is a new value where a person or a document is the "
                          "authority, which the review agent may not sign", msg)
            self.R("review", "--accept", "c", *said)
        (row,) = self.rows("opt_review__")
        self.assertEqual((row["qid"], row["decision"], row["signer"], row["act"], row["reviewer"]),
                         ("c", "accept", "review_agent", "repair", "review agent (opus)"))
        # A person signs anything, a prose rubric included.
        self.R("review", "--accept", "a", "--reviewer", "pat")
        self.assertEqual({r["qid"]: r["signer"] for r in self.rows("opt_review__")},
                         {"c": "review_agent", "a": "person"})
        self.assertIn("expected one of person, review_agent",
                      self.refused("review", "--accept", "a", "--reviewer", "pat", "--signer", "robot"))

    def test_a_golden_that_does_not_wait_is_refused(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        self.assertIn("b is not waiting for a review (its golden is verified)",
                      self.refused("review", "--accept", "b", "--reviewer", "pat"))
        self.assertEqual(self.rows("opt_review__") + self.rows("opt_case__"), [])

    def test_a_review_names_who_decided(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        self.assertIn("names who decided", self.refused("review", "--accept", "a"))

    def test_retire_and_select_write_the_next_case_revision(self):
        self.assertEqual(self.review("--retire", "b", "--select", "r")[0], 0)
        got = {r["qid"]: r for r in self.rows("opt_case__")}
        self.assertEqual((got["b"]["state"], got["b"]["revision"], got["b"]["split"]), ("retired", "4", "test"))
        self.assertEqual((got["b"]["tags"], got["b"]["extra_json"]), ("t", ""))  # the case is kept whole, no golden
        self.assertEqual((got["r"]["state"], got["r"]["revision"], got["r"]["split"]), ("selected", "3", "holdout"))

    def test_a_question_the_set_does_not_hold_is_refused(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        msg = self.refused("review", "--retire", "nope", "--select", "a")
        self.assertIn("nope is not a measured question", msg)
        self.assertIn("a is not a retired question", msg)

    def test_one_decision_per_question(self):
        self.R("begin", "--task", "review-set", "--target", TARGET)
        self.assertIn("a named more than once",
                      self.refused("review", "--accept", "a", "--retire", "a", "--reviewer", "p"))

    def test_the_rows_read_back_as_the_decisions(self):
        """What review writes is what the next pull reads: a is scored, b is not measured."""
        import set_store
        rows = set_store.rows_from_set(self.set, TARGET, "", "2026-12-01T00:00:00+00:00", only=["a", "b"],
                                       meta=False)
        rows["set_meta"] = [{"target": TARGET, "revision": 1, "set_json": "{}"}]
        self.review("--accept", "a", "--retire", "b", "--reviewer", "pat")
        rows["review"] = self.rows("opt_review__")
        rows["case"] += self.rows("opt_case__")
        dst = self.tmp / "again"
        set_store.write_set(TARGET, rows, dst)
        cases = {c["qid"]: c for c in set_store.read_jsonl(dst / "cases.jsonl")}
        self.assertEqual(set(cases), {"a"})
        self.assertEqual(cases["a"]["golden"]["status"], "verified")
        (held,) = set_store.read_jsonl(dst / set_store.NOT_SELECTED)
        self.assertEqual((held["qid"], held["state"], "golden" in held), ("b", "retired", False))


class WriteCsvTest(unittest.TestCase):
    def test_a_write_killed_part_way_leaves_the_old_file_whole(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, ignore_errors=True)
        f = d / "opt_x__b.csv"
        record_io.write_csv(f, ["a"], [{"a": 1}, {"a": 2}])
        before = f.read_bytes()
        real, n = record.csv.DictWriter.writerow, []

        def boom(self_, row):
            n.append(row)
            if len(n) > 1:
                raise KeyboardInterrupt
            return real(self_, row)
        record.csv.DictWriter.writerow = boom
        try:
            with self.assertRaises(KeyboardInterrupt):
                record_io.write_csv(f, ["a"], [{"a": 3}, {"a": 4}])
        finally:
            record.csv.DictWriter.writerow = real
        self.assertEqual(f.read_bytes(), before)
        self.assertEqual([p.name for p in d.iterdir()], [f.name])


class WriteAgainTest(unittest.TestCase):
    """A batch written again after it shipped goes out under a new name, so its rows reach storage."""

    def setUp(self):
        self.out = pathlib.Path(tempfile.mkdtemp())
        self.row = {"candidate_id": "w_c1", "workflow_run_id": "w", "target": "t", "event": "undecided",
                    "at": "2026-12-04T01:00:00+00:00", "reason": "replay_aborted"}

    def tearDown(self):
        shutil.rmtree(self.out, ignore_errors=True)

    def ship(self, name):
        with (self.out / record_io.FLUSHED).open("a") as f:
            f.write(name + "\n")

    def test_changed_rows_after_shipping_get_the_next_name(self):
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "candidate_event", "w_c1_ud", [self.row])
            self.ship("opt_workflow_event__ce_w_c1_ud.csv")
            record_io.write(self.out, "candidate_event", "w_c1_ud", [{**self.row, "at": "2026-12-04T02:00:00+00:00",
                                                                 "reason": "rows_moved"}])
        names = sorted(f.name for f in self.out.glob("opt_*.csv"))
        self.assertEqual(names, ["opt_workflow_event__ce_w_c1_ud.csv", "opt_workflow_event__ce_w_c1_ud_w2.csv"])
        self.assertIn("replay_aborted", (self.out / names[0]).read_text())  # the shipped file is kept as loaded
        self.assertIn("rows_moved", (self.out / names[1]).read_text())

    def test_a_rewrite_of_a_rewrite_counts_on_from_the_batchs_own_name(self):
        """A batch rewritten under its rewrite's name (R facts passes a file's own name) is `_w3`, never
        `_w2_w2`: that grew past the 63 characters a table name may have, and R end could not write."""
        name = "opt_workflow_event__ce_w_c1_ud"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "candidate_event", "w_c1_ud", [self.row])
            self.ship(f"{name}.csv")
            for n in range(2, 12):
                last = max(self.out.glob("opt_*.csv"), key=record_io.name_order).stem
                rows = [{**r, "reason": f"r{n}"} for r in record_io.read_rows(self.out, "workflow_event")]
                record_io.write_stored(self.out, "workflow_event", last.split("__", 1)[1], rows)
                self.ship(f"{name}_w{n}.csv")
        self.assertEqual({f.stem for f in self.out.glob("opt_*.csv")}, {name, *(f"{name}_w{n}" for n in range(2, 12))})
        self.assertEqual([r["reason"] for r in record_io.read_rows(self.out, "candidate_event")], ["r11"])

    def test_the_same_rows_again_write_nothing_new(self):
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "candidate_event", "w_c1_ud", [self.row])
            self.ship("opt_workflow_event__ce_w_c1_ud.csv")
            record_io.write(self.out, "candidate_event", "w_c1_ud", [self.row])
        self.assertEqual(len(list(self.out.glob("opt_*.csv"))), 1)

    def test_not_yet_shipped_is_overwritten_in_place(self):
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "candidate_event", "w_c1_ud", [self.row])
            record_io.write(self.out, "candidate_event", "w_c1_ud", [{**self.row, "reason": "rows_moved"}])
        self.assertEqual(len(list(self.out.glob("opt_*.csv"))), 1)



class PushTest(Base):
    """Loading with the set's [storage]: the local Parquet store, or the host's
    keyed loader, which a fake stands in for here, recording what it was given."""

    def setUp(self):
        super().setUp()
        self.cmds = []
        self._run, self._wp = record.subprocess.run, record.write_parquet
        self.append_rc = 0

        def run(cmd, **kw):
            if not kw.get("shell"):
                return self._run(cmd, **kw)
            self.cmds.append(shlex.split(cmd))
            return mock_result(self.append_rc if cmd.startswith("fake-append") else 0)
        record.subprocess.run = run

    def tearDown(self):
        record.subprocess.run, record.write_parquet = self._run, self._wp
        super().tearDown()

    def fake_parquet(self):
        """A command loader's Parquet files, written without DuckDB: what the loader is handed is what is checked."""
        def write(jobs):
            for t, files, _, dst in jobs:
                dst.write_text(t + "\n" + "\n".join(f.name for f in files))
        record.write_parquet = write

    def local(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")

    def storage(self, text: str):
        (self.set / "eval.toml").write_text(text)

    COMMAND = '[storage]\nkind = "command"\nappend = "fake-append {database} {table} {parquet} --key {key}"\n'

    def push(self, *extra):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        return self.R("push", *extra)[0]

    def test_no_storage_is_refused_and_says_to_ask(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("no [storage]", self.err)  # said at the start of the run
        msg = self.refused("push")
        self.assertIn("ask the person", msg)
        self.assertIn('kind = "local"', msg)

    def test_a_local_store_not_made_yet_is_said_as_that(self):
        # Live: "storage is not a local folder" for [storage] kind = "local" whose rows folder did not exist yet.
        store = self.tmp / "store"
        self.storage(f'[storage]\nkind = "local"\ndir = "{store}"\n')
        (self.set / "cases.jsonl").write_text(json.dumps({"qid": "q1", "split": "dev"}) + "\n")
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertNotIn("not a local folder", self.err)
        self.assertIn(f"/store holds no rows yet (R push makes it), so the set was compared with this out "
                      f"folder's rows only", self.err)
        self.assertIn("# set check: the local store /", self.err)

    def test_a_command_loader_gets_each_tables_batches_as_one_file_with_its_keyed_table(self):
        self.fake_parquet()
        self.storage(self.COMMAND)
        self.assertEqual(self.push(), 0)
        appends = [c for c in self.cmds if c[0] == "fake-append"]
        self.assertEqual([c[2] for c in appends], ["opt.workflow", "opt.workflow_event"])
        db, table, pq, flag, key = appends[1][1:]
        # The database and the keyed table are record.hosted.malloy's.
        self.assertEqual((db, table, flag, key), (record_schema.hosted_database(), "opt.workflow_event", "--key", "key"))
        self.assertEqual(db, "eval_data")
        self.assertTrue(pq.endswith(".parquet") and pathlib.Path(pq).name.startswith("opt_workflow_event__"))
        # The step's batches went in the one file: the table, then each batch the loader was handed.
        table, *batches = pathlib.Path(pq).read_text().splitlines()
        self.assertEqual(table, "workflow_event")
        self.assertTrue(any(b.startswith(f"{record_schema.PREFIX}workflow_event__{record_schema.KIND_CODE['step']}_") for b in batches),
                        batches)
        self.assertFalse((self.out / "tables.txt").exists())

    def test_the_command_template_is_filled_and_quoted(self):
        """The hosted keyed load, as a host CLI that loads keyed Parquet takes it."""
        self.fake_parquet()
        self.storage('[storage]\nkind = "command"\nappend = "fake-append host add load {database} {table} '
                     '{parquet} --key {key}"\n')
        self.assertEqual(self.push(), 0)
        cmd = next(c for c in self.cmds if c[0] == "fake-append" and c[5] == "opt.workflow")
        self.assertEqual(cmd[1:6] + cmd[7:], ["host", "add", "load", "eval_data", "opt.workflow", "--key", "key"])
        self.assertEqual(pathlib.Path(cmd[6]).parent, self.out / "load")
        self.assertRegex(pathlib.Path(cmd[6]).name, r"^opt_workflow__push_\d{14}\.parquet$")

    def test_a_revisioned_tables_key_includes_its_revision(self):
        self.assertEqual(record_schema.LOAD_KEYS["golden"], ("key", "revision"))
        self.assertEqual(record_schema.LOAD_KEYS["verdict"], ("key",))
        self.assertEqual(record.keyed_table("opt_golden__x.csv"), ("opt.golden", "key,revision"))

    def test_every_table_and_column_fits_the_hosted_naming_rule(self):
        rule = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")
        for t, (_, cols) in record_schema.SCHEMA.items():
            self.assertRegex(t, rule)
            for c in record_schema.columns(t):
                self.assertRegex(c, rule, t)
            self.assertLessEqual(len(record_schema.LOAD_KEYS[t]), 16)

    def test_a_push_that_loaded_rows_runs_the_rebuild_once(self):
        self.fake_parquet()
        self.storage(self.COMMAND + 'rebuild = "fake-rebuild now"\n')
        self.assertEqual(self.push(), 0)
        self.assertEqual([c for c in self.cmds if c[0] == "fake-rebuild"], [["fake-rebuild", "now"]])
        self.assertEqual(self.R("push")[0], 0)  # nothing new loaded: no rebuild
        self.assertEqual(len([c for c in self.cmds if c[0] == "fake-rebuild"]), 1)

    def test_a_failed_load_is_loaded_again_at_the_next_push(self):
        self.fake_parquet()
        self.storage(self.COMMAND)
        self.append_rc = 1
        self.assertEqual(self.push(), 1)
        self.assertFalse((self.out / ".loaded").is_file() and (self.out / ".loaded").read_text().strip())
        self.append_rc = 0
        n = len(self.cmds)
        self.assertEqual(self.R("push")[0], 0)
        self.assertEqual(len(self.cmds) - n, 2)

    def test_the_old_storage_keys_are_refused(self):
        for extra in ('create = "x {name}"\n', 'database = "d"\n', 'exists = "there"\n'):
            self.storage(self.COMMAND + extra)
            self.R("begin", "--task", "measure-quality", "--target", TARGET)
            msg = self.refused("push")
            self.assertIn("which R no longer reads", msg)
            self.assertIn("eval_data", msg)

    def test_flush_fails_while_a_table_it_loads_itself_still_fails(self):
        self.fake_parquet()
        self.storage(self.COMMAND)
        self.append_rc = 1
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(self.R("flush")[0], 1)
        # Nothing new written: the retry still fails, so the flush is not done.
        self.assertEqual(self.R("flush")[0], 1)
        self.append_rc = 0
        self.assertEqual(self.R("flush")[0], 0)

    def test_a_loaded_batch_is_not_loaded_again(self):
        self.fake_parquet()
        self.storage(self.COMMAND)
        self.push()
        n = len(self.cmds)
        self.assertEqual(self.R("push")[0], 0)
        self.assertEqual(len(self.cmds), n)

    def test_a_placeholder_the_command_may_not_use_is_refused(self):
        self.fake_parquet()
        self.storage('[storage]\nkind = "command"\nappend = "x {name}"\n')
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("{name}", self.refused("push"))

    def test_manual_storage_leaves_loading_to_the_host(self):
        self.storage('[storage]\nkind = "manual"\n')
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("your host loads", self.refused("push"))

    def test_local_storage_merges_each_batch_into_its_tables_parquet_file(self):
        self.local()
        store = self.tmp / "opt-pkg" / "rows"
        self.storage(f'[storage]\nkind = "local"\ndir = "{store}"\n')
        self.assertEqual(self.push(), 0)
        self.assertEqual(self.cmds, [])
        for t in record_schema.SCHEMA:  # every table has the file record.local.malloy reads
            self.assertTrue(record.store_file(store, t).is_file(), t)
        self.assertEqual(sorted(store.iterdir()), sorted(record.store_file(store, t) for t in record_schema.SCHEMA))
        steps = record_io.read_rows(store, "step")
        self.R("begin", "--task", "measure-quality")  # a second step: more rows
        self.R("push")
        later = record_io.read_rows(store, "step")
        self.assertGreater(len(later), len(steps))
        self.assertEqual(len({r["key"] for r in later}), len(later))  # one row per key

    def test_local_storage_defaults_to_the_history_packages_rows_folder(self):
        self.local()
        pkg = self.tmp / "t-opt"
        pkg.mkdir()
        self.storage(f'[truth]\npackage_dir = "{pkg}"\n[storage]\nkind = "local"\n')
        self.assertEqual(self.push(), 0)
        self.assertTrue(record_io.parquet_rows(pkg / "rows" / "workflow.parquet"))

    def test_flush_loads_with_a_local_store(self):
        self.local()
        store = self.tmp / "store"
        self.storage(f'[storage]\nkind = "local"\ndir = "{store}"\n')
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--origin", "hosted")
        rc, out = self.R("flush")
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")  # nothing left for a host to load
        self.assertTrue(record_io.read_rows(store, "step"))
        self.assertEqual(self.R("flush")[0], 0)  # nothing printed, nothing to retry

    def test_pull_set_reads_local_storage(self):
        self.local()
        import pull_set
        store = self.tmp / "store"
        src = self.tmp / "batches"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(src, "case", "s", [{"target": TARGET, "qid": "a", "revision": 1, "split": "dev",
                                             "state": "selected", "question": "how many?"}])
        record.local_load(store, [src / "opt_case__s.csv"])
        rows = pull_set.from_csv([store])
        self.assertEqual([r["qid"] for r in rows["case"]], ["a"])

    def test_the_store_keeps_every_revision_and_the_last_write_of_each(self):
        self.local()
        store = self.tmp / "store"
        src = self.tmp / "batches"
        rows = [("b0", 1, "one"), ("b1", 3, "three"), ("b2", 2, "two"), ("b3", 3, "three again")]
        with contextlib.redirect_stdout(io.StringIO()):
            for i, (batch, rev, v) in enumerate(rows):
                record_io.write(src, "golden", batch, [{"target": "t", "qid": "a", "revision": rev,
                                                     "workflow_run_id": "w", "kind": "scalar", "at": f"2026-12-0{i + 1}",
                                                     "status": "verified", "value_json": v}])
        for batch, _, _ in rows:
            record.local_load(store, [src / f"opt_golden__{batch}.csv"])
        got = record_io.parquet_rows(store / "golden.parquet")
        self.assertEqual(sorted((r["revision"], r["value_json"]) for r in got),
                         [("1", "one"), ("2", "two"), ("3", "three"), ("3", "three again")])
        # The two rows at revision 3 differ in content, so both are kept; the reader takes the one written later.
        sql = history_model.table_sql("golden", f"'{store / 'golden.parquet'}'")
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c", f"select value_json from ({sql})"],
                           capture_output=True, text=True)
        self.assertEqual(r.stdout.strip(), "three again", r.stderr)

    def test_a_later_row_of_the_same_key_replaces_the_earlier(self):
        self.local()
        store, src = self.tmp / "store", self.tmp / "batches"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(src, "workflow", "a", [{"workflow_run_id": "w", "target": "t", "origin": "local"}])
            record_io.write(src, "workflow", "b", [{"workflow_run_id": "w", "target": "t", "origin": "hosted"},
                                                {"workflow_run_id": "v", "target": "t", "origin": "local"}])
        record.local_load(store, [src / "opt_workflow__a.csv"])
        record.local_load(store, [src / "opt_workflow__b.csv"])
        got = {r["workflow_run_id"]: r["origin"] for r in record_io.parquet_rows(store / "workflow.parquet")}
        self.assertEqual(got, {"w": "hosted", "v": "local"})

    def test_an_integer_a_boolean_and_a_timestamp_are_stored_typed(self):
        self.local()
        store, src = self.tmp / "store", self.tmp / "batches"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(src, "workflow", "a", [{"workflow_run_id": "w", "target": "t", "harness_dirty": True,
                                                 "started_at": "2026-12-12T10:00:00+02:00"}])
        record.local_load(store, [src / "opt_workflow__a.csv"])
        r = subprocess.run(["duckdb", "-csv", "-noheader", "-c",
                            f"select typeof(started_at), typeof(harness_dirty), started_at, harness_dirty "
                            f"from '{store / 'workflow.parquet'}'"], capture_output=True, text=True)
        # The offset is applied: stored as UTC.
        self.assertEqual(r.stdout.strip(), "TIMESTAMP,BOOLEAN,2026-12-12 08:00:00,true", r.stderr)
        (row,) = record_io.parquet_rows(store / "workflow.parquet")
        self.assertEqual((row["started_at"], row["harness_dirty"]), ("2026-12-12T08:00:00+00:00", "true"))

    def test_a_bad_value_fails_the_push_and_leaves_the_store_as_it_was(self):
        self.local()
        store, src = self.tmp / "store", self.tmp / "batches"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(src, "workflow", "a", [{"workflow_run_id": "w", "target": "t"}])
            record_io.write(src, "workflow", "b", [{"workflow_run_id": "v", "target": "t", "started_at": "not a time"}])
        record.local_load(store, [src / "opt_workflow__a.csv"])
        before = (store / "workflow.parquet").read_bytes()
        with self.assertRaises(OSError) as e:
            record.local_load(store, [src / "opt_workflow__b.csv"])
        self.assertIn("not a time", str(e.exception))
        self.assertEqual((store / "workflow.parquet").read_bytes(), before)
        self.assertEqual([f.name for f in store.iterdir() if f.name.startswith(".")], [])

    def test_with_no_duckdb_and_no_uv_the_writer_refuses(self):
        old = os.environ.get("PATH")
        os.environ["PATH"] = str(self.tmp / "empty-bin")
        try:
            with self.assertRaises(refusals.NoDuckDB) as e:
                record_io.duckdb("select 1")
        finally:
            os.environ["PATH"] = old
        self.assertIn("neither the `duckdb` command nor `uv`", str(e.exception))


def mock_result(rc: int):
    import subprocess
    return subprocess.CompletedProcess([], rc, stdout="", stderr="" if rc == 0 else "Unknown key")


class NamesTest(unittest.TestCase):
    def test_every_name_fits_for_the_longest_target(self):
        wf = record.workflow_id(datetime.datetime(2026, 12, 31, 23, 59, 59))
        cid = record.candidate_id(wf, 3)
        labels = [record.quality_label(wf, 12, "b", "half-a"), record.latency_label(wf, 99)]
        rerun = record.rerun_label(wf, 3, 2, "baseline", 3, {record.rerun_label(wf, 3, 2, "baseline", 3)})
        names = [record_io.table_name("workflow", wf), record_io.table_name("check_item", "facts")]
        names += [record_io.table_name("measurement_void", f"{lab}_v") for lab in (*labels, rerun)]
        for seq in (99,):
            names += [record_io.table_name("step", record.step_batch(wf, seq, "started", t, c))
                      for t in record_schema.TASK_KIND for c in (True, False)]
            names.append(record_io.table_name("step", record.step_batch(wf, seq, "ended")))
            names.append(record_io.table_name("step", record.step_batch(wf, seq, "voided")))
        for lab in labels:
            for t in ("measurement_item", "replay_call", "issue", "build", "source_size", "query_run"):
                names.append(record_io.table_name(t, lab))
            names += [record_io.table_name(t, f"{lab}_bf99") for t in ("measurement",)]
            names += [record_io.table_name(t, b) for t in ("tool_call", "search_target", "search_hit", "message", "host_build", "host_build_unit")
                      for b in (lab, f"{lab}_bf99")]
            names.append(record_io.table_name("issue", f"{lab}_d"))
            for role, k in (("baseline", None), ("candidate", 3), ("confirm", 3), ("", None)):
                names.append(record_io.table_name("measurement", record.measurement_batch(lab, role, k)))
            names.append(record_io.table_name("candidate_run", f"{lab}_f3"))
        for role, k in (("baseline", None), ("candidate", 3), ("confirm", 3), ("", None)):
            for v in ("VALID", "INVALID", "unverified"):
                names += [record_io.table_name(t, record.check_batch(wf, 12, role, k, v))
                          for t in ("check", "check_try_run", "check_try_split")]
        names += [record_io.table_name("finding", f"{wf}_12_fl"), record_io.table_name("candidate", cid),
                  record_io.table_name("candidate_run", f"{cid}_b"), record_io.table_name("option", f"{wf}_o9"),
                  record_io.table_name("option_query", f"{wf}_oq9"), record_io.table_name("source_size", f"{wf}_ss9"),
                  record_io.table_name("workflow", f"{wf}_pc9"), record_io.table_name("domain_result", f"{wf}_dr9"),
                  record_io.table_name("log_sample", f"{wf}_ask_20261231")]
        names += [record_io.table_name("judge_check", lab) for lab in labels]
        names += [record_io.table_name("candidate_event", f"{cid}_{record.EVENT_CODE[e]}") for e in record_schema.EVENTS]
        names += [record_io.table_name(t, f"{wf}_k99") for t in ("case", "golden", "case_ask", "review")]
        names += [record_io.table_name(t, f"{wf}_s99_r0a1b") for t in ("set_version", "set_member", "case", "golden")]
        names += [record_io.table_name(t, f"{cid}_d9_r0a1b") for t in ("decision", "decision_item", "comparison", "comparison_item")]
        names += [record_io.table_name("candidate_target", cid), record_io.table_name("answer_override", f"{wf}_ov99_r0a1b")]
        names += [record_io.table_name("model_edit", cid), record_io.table_name("model_edit", "x" * 40)]
        names += [record_io.table_name("issue", f"{wf}_12"), record_io.table_name("finding_item", f"{wf}_12_is")]
        names += [record_io.table_name("golden_pin", wf), record_io.table_name("golden_pin", f"{wf}_p99_r0a1b")]
        names.append(record_io.table_name("run_copy", f"{wf}_cp99_r0a1b"))
        names.append(record_io.table_name("spend", f"{wf}_sp999_r0a1b"))
        names += [record_io.table_name(t, f"{record_io.slug(TARGET)}_seed_0123abcd") for t in ("case", "golden", "set_meta")]
        names.append(record_io.table_name("target", record.target_batch("e" * 128, "p" * 128, 9_999_999_999)))
        # The boxes name each batch by its value's id (boxes/store.py).
        names += [record_io.table_name(t, "xx-0123456789abcdef") for t in (
            "workload", "workload_item", "subject", "measurement_item", "scorecard", "verdict",
            "comparison", "comparison_item", "search_need", "finding", "finding_item", "subject_field", "scorer",
            "agreement", "agreement_item", "routes", "route", "search_try", "try_field", "search_candidate")]
        for n in names:
            self.assertLessEqual(len(n), 63, n)
        self.assertEqual({n.split("__")[0][4:] for n in names}, set(record_schema.SCHEMA))


def two_target_rows(d: pathlib.Path) -> None:
    """Stored rows for two targets that share question ids (q1, q2) and
    differ in every number, so a source that mixes them shows it: alpha's
    questions pass, beta's fail, and beta ran later. Written as record.py's
    batch CSVs into `d`."""
    for target, wf, day, ok, tokens in (("alpha", "261201090000_aaaaaa", "2026-12-01", True, 100),
                                        ("beta", "261202090000_bbbbbb", "2026-12-02", False, 900)):
        at = f"{day}T09:00:00+00:00"
        later = f"{day}T09:30:00+00:00"
        base = {"workflow_run_id": wf, "target": target}
        w = lambda table, batch, rows: (write_answers(d, rows) if table == "answer"  # noqa: E731
                                        else write_timings(d, table, rows) if table == "timing"
                                        else write_checks(d, table, rows) if table in ("check", "check_run", "check_split", "flip")
                                        else record_io.write(d, table, f"{wf}_{batch}", rows))
        w("workflow", "w", [{**base, "origin": "hosted", "started_at": at}])
        w("step", "s", [{**base, "seq": 1, "task": "improve-quality", "kind": "improve_quality", "event": "started",
                         "at": at, "command": False},
                        {**base, "seq": 1, "task": "improve-quality", "kind": "improve_quality", "event": "ended",
                         "at": later, "status": "done", "command": False}])
        w("case", "c", [{"target": target, "qid": q, "revision": 1, "workflow_run_id": wf, "at": at,
                         "question": f"{target} question {q}", "split": "test", "state": "selected"}
                        for q in ("q1", "q2")])
        w("golden", "g", [{"target": target, "qid": q, "revision": 1, "workflow_run_id": wf, "at": at,
                           "kind": "scalar", "status": "verified" if ok else "needs_review", "value_json": "1"}
                          for q in ("q1", "q2")])
        sample = f"{wf}_ask"
        w("log_sample", "l", [{**base, "sample_id": sample, "log_kind": "questions", "question_source": "logs",
                               "window_start": f"{day}T00:00:00+00:00", "window_end": at, "asks": 7 if ok else 3}])
        w("case_ask", "k", [{"target": target, "qid": q, "sample_id": sample, "workflow_run_id": wf,
                             "asks": 5 if ok else 1, "users": 2, "first_seen": at, "last_seen": at}
                            for q in ("q1", "q2")])
        cid = record.candidate_id(wf, 1)
        w("candidate", "cd", [{**base, "candidate_id": cid, "kind": "quality", "n": 1, "title": f"{target} edit"}])
        w("candidate_event", "ce", [{**base, "candidate_id": cid, "at": later, "event": "kept" if ok else "dropped"}])
        w("candidate_target", "ct", [{**base, "candidate_id": cid, "qid": "q1"}])
        for role, side_ok, n in (("baseline", not ok, 1), ("candidate", ok, 2)):
            for side in ("a", "b"):
                run = f"{wf}_{role}_{side}"
                w("measurement", f"m_{role}_{side}", [{**base, "run_id": run, "kind": "quality", "role": role,
                                                     "candidate_id": cid if role == "candidate" else "",
                                                     "check_n": n, "side": side, "set_sha": f"set_{target}",
                                                     "content_hash": f"model_{target}_{role}", "started_at": at,
                                                     "ended_at": later}])
                w("answer", f"a_{role}_{side}", [{**base, "run_id": run, "qid": q, "attempt": 0, "split": "test",
                                                 "verdict": "match" if side_ok else "no_match", "passed": side_ok,
                                                 "outcome": "pass" if side_ok else "fail",
                                                 "input_tokens": tokens * (2 if role == "candidate" else 1),
                                                 "output_tokens": 10, "turns": 3,
                                                 "entities_required": "dimension:src:f",
                                                 "entities_delivered": "dimension:src:f" if ok else ""}
                                                for q in ("q1", "q2")])
                w("check_run", f"cr_{role}_{side}", [{**base, "check_n": n, "side": side, "position": 0, "run_id": run}])
                w("candidate_run", f"r_{role}_{side}", [{**base, "candidate_id": cid, "run_id": run, "role": role}])
                w("check_split", f"cs_{role}_{side}", [{**base, "check_n": n, "side": side, "split": sp,
                                                       "passed": 2 if side_ok else 0, "scored": 2}
                                                      for sp in ("all", "test")])
            w("check", f"k_{role}", [{**base, "check_n": n, "role": role, "candidate_id": cid if role == "candidate" else "",
                                      "verdict": "VALID", "cases": 2, "compared": 2, "flips": 0,
                                      "passed_a": 2 if side_ok else 0, "passed_b": 2 if side_ok else 0, "at": later}])
        # The questions the decision read: its Comparison and its reading of each.
        import fixture_values
        cmp_id, reading, made = fixture_values.decision_values([
            {**base, "candidate_id": cid, "round": 1, "qid": q, "split": "test",
             "role": "target" if q == "q1" else "held", "base_failed": 2 if ok else 0,
             "base_attempts": 2, "candidate_failed": 0 if ok else 2, "candidate_attempts": 2}
            for q in ("q1", "q2")])
        for table, rows in made.items():
            w(table, "dq", rows)
        w("decision", "d", [{**base, "candidate_id": cid, "round": 1, "at": later, "rule": "pass_rate_rises",
                             "result": "kept" if ok else "dropped", "comparison_id": cmp_id,
                             "questions_json": reading}])
        lat = f"{wf}_latency"
        w("measurement", "m_lat", [{**base, "run_id": lat, "kind": "latency", "role": "", "started_at": later}])
        w("timing", "t", [{**base, "run_id": lat, "query_id": "x1", "source_name": "src",
                           "median_ms": 100 if ok else 9000, "bytes": 10 ** 9, "times_run": 4}])
        w("flip", "f", [{**base, "check_n": 1, "run_a": f"{wf}_baseline_a", "run_b": f"{wf}_baseline_b", "qid": "q2",
                         "split": "test", "verdict_a": "match", "verdict_b": "no_match", "cause": "answerer_slip"}])
    record_io.write(d, "target", "t_alpha", [{"environment": "demo", "target": "alpha", "revision": 1, "workflow_run_id": "",
                                           "quality": True, "latency": True, "removed": False}])
    record_io.write(d, "target", "t_beta", [{"environment": "demo", "target": "beta", "revision": 1, "workflow_run_id": "",
                                          "quality": True, "latency": False, "removed": False}])


def retrieval_split(d: pathlib.Path) -> None:
    """Three checks' tries (the newest aborted) and their answers, each in one search group."""
    base = {"target": TARGET, "workflow_run_id": "w1"}
    m = lambda rid, role, at, side="a": {**base, "run_id": rid, "kind": "quality", "role": role,  # noqa: E731
                                          "check_n": 1, "side": side, "started_at": at,
                                          "content_hash": "h1", "set_sha": "s1", "status": "complete"}
    a = lambda rid, q, outcome, state="", recall=None, req="", got="": {  # noqa: E731
        **base, "run_id": rid, "qid": q, "attempt": 0, "outcome": outcome, "retrieval": state,
        "retrieval_recall": recall, "entities_required": req, "entities_delivered": got}
    with contextlib.redirect_stdout(io.StringIO()):
        record_io.write(d, "measurement", "m", [m("r_a", "", "2026-12-01T00:00:00"),
                                                  m("r_b", "", "2026-12-02T00:00:00", "b"),
                                                  {**m("r_c", "candidate", "2026-12-03T00:00:00"), "check_n": 2},
                                                  # The newest try, aborted part way: it never trends.
                                                  {**m("r_d", "", "2026-12-04T00:00:00"), "check_n": 3,
                                                   "status": "aborted"}])
        write_answers(d, [
            a("r_a", "q1", "pass", "complete", 1.0), a("r_a", "q2", "fail", "complete", 1.0),
            a("r_a", "q3", "pass", "short", 0.5), a("r_a", "q4", "unsure", "short", 0.0),
            a("r_a", "q5", "pass", "not_checkable"), a("r_a", "q6", "none", "complete", 1.0),
            a("r_a", "q7", "fail", "short", 0.5), a("r_a", "q8", "pass", "complete", 1.0),
            a("r_a", "q9", "pass"),
            # No verdict: not scored, as the pass rate reads it.
            a("r_a", "q10", "none", "complete", 1.0),
            a("r_b", "q1", "pass", "complete", 1.0), a("r_c", "q1", "fail", "short", 0.0),
            a("r_d", "q1", "fail", "short", 0.0)])


class TwoTargetTest(unittest.TestCase):
    """One model reads every target. Two targets share question ids, so a join
    or a window on a question id alone mixes them: every view the app reads,
    filtered to one target, must equal the model over that target's rows alone.
    Through a real Publisher (history_server.model_views)."""

    @classmethod
    def setUpClass(cls):
        cls.d = pathlib.Path(tempfile.mkdtemp())
        with contextlib.redirect_stdout(io.StringIO()):
            two_target_rows(cls.d)

    @classmethod
    def tearDownClass(cls):
        shutil.rmtree(cls.d, ignore_errors=True)

    @staticmethod
    def app_calls() -> list[tuple]:
        """Each query app.js writes: (source, view) for a target's whole view, (source, view, field) for one row."""
        app = (pathlib.Path(__file__).parent.parent / "templates/history-package/public/app.js").read_text()
        return (re.findall(r"\ball\('(\w+)', '(\w+)'\)", app)
                + re.findall(r"\bone\('(\w+)', '(\w+)', '(`?\w+`?)'", app))

    @staticmethod
    def same(rows: list[dict]) -> list[str]:
        """Rows as sorted JSON, a float to 9 places: a sum over other rows adds up in another order."""
        def norm(v):
            return round(v, 9) if isinstance(v, float) else [norm(x) for x in v] if isinstance(v, list) else \
                {k: norm(x) for k, x in v.items()} if isinstance(v, dict) else v
        return sorted(json.dumps(norm(r), sort_keys=True, default=str) for r in rows)

    def test_each_view_filtered_to_one_target_equals_that_targets_own_model(self):
        views = sorted({c[:2] for c in self.app_calls() if len(c) == 2})
        self.assertGreater(len(views), 25)
        for target in ("alpha", "beta"):
            # The same batches with only this target's rows, stored on their own.
            one = self.d.parent / f"{self.d.name}-{target}"
            shutil.rmtree(one, ignore_errors=True)
            one.mkdir()
            for f in self.d.glob(f"{record_schema.PREFIX}*__*.csv"):
                with f.open(newline="") as h:
                    rd = csv.DictReader(h)
                    rows = [r for r in rd if r.get("target") == target]
                    record_io.write_csv(one / f.name, list(rd.fieldnames or []), rows)
            self.addCleanup(shutil.rmtree, one, True)
            queries = [f"run: {s} -> {v} + {{ where: target = '{target}' }}" for s, v in views]
            for q, shared, own in zip(queries, history_server.model_views(self.d, queries),
                                      history_server.model_views(one, queries)):
                self.assertEqual(self.same(shared), self.same(own), q)

    def test_every_app_query_runs(self):
        """The history app scopes each query with `where: target = ...` and, for one row, `<field> = ...`, then
        runs a named view. A source missing either column, or the view, fails the query and its block never
        loads. Each query app.js writes, run as it writes it."""
        calls = self.app_calls()
        self.assertGreater(len(calls), 50)
        queries = [f"run: {c[0]} -> {c[1]} + {{ where: target = 'alpha'"
                   + (f", {c[2]} = 'x'" if len(c) > 2 else "") + " }" for c in calls]
        history_server.model_views(self.d, queries)  # a query that fails raises, naming it

    def model(self, query: str) -> list[dict]:
        return history_server.model_rows(self.d, query)

    def test_the_numbers_that_used_to_mix_are_each_targets_own(self):
        q = sorted((r["target"], r["answers_right"], r["asks"])
                   for r in self.model("run: questions -> { where: qid = 'q1'; select: target, answers_right, asks }"))
        # q1 passed twice for each (the candidate's two tries); asked 5 times of alpha and once of beta
        self.assertEqual(q, [("alpha", 2, 5), ("beta", 2, 1)])
        att = self.model("run: attention -> { where: what = 'goldens'; select: target, n }")
        self.assertEqual(sorted((r["target"], r["n"]) for r in att), [("alpha", 0), ("beta", 2)])

    def test_the_target_list_and_whose_turn_is_next(self):
        t = {r["target"]: r for r in self.model("run: targets -> { select: * }")}
        self.assertEqual(set(t), {"alpha", "beta"})
        self.assertEqual((t["alpha"]["latency_on"], t["beta"]["latency_on"]), (True, False))
        # alpha's quality loop ran a day before beta's: it is next
        self.assertLess(t["alpha"]["quality_turn_at"], t["beta"]["quality_turn_at"])

    def test_token_change_beside_the_effect(self):
        c = {r["target"]: r for r in self.model("run: candidate_status -> { select: target, baseline_tokens_per_answer, "
                                                "candidate_tokens_per_answer, token_rise_large, token_change }")}
        # alpha: 110 tokens an answer on the base, 210 with the edit: a large rise, flagged
        self.assertAlmostEqual(c["alpha"]["baseline_tokens_per_answer"], 110)
        self.assertAlmostEqual(c["alpha"]["candidate_tokens_per_answer"], 210)
        self.assertIs(c["alpha"]["token_rise_large"], True)
        self.assertAlmostEqual(c["beta"]["token_change"], 1810 / 910 - 1)

    def test_improve_runs_publish_in_the_order_they_started(self):
        """publish_queue: the running improve runs, the first to start first.
        A running measure run never publishes, so it is not in the queue."""
        import datetime
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        ago = lambda m: (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(minutes=m)).isoformat()
        with contextlib.redirect_stdout(io.StringIO()):
            for w, target, task, kind, m in (("w1", "beta", "improve-latency", "improve_latency", 20),
                                             ("w2", "alpha", "improve-quality", "improve_quality", 30),
                                             ("w3", "gamma", "measure-quality", "measure_quality", 40)):
                record_io.write(d, "step", w, [{"workflow_run_id": w, "target": target, "seq": 1, "task": task,
                                             "kind": kind, "event": "started", "at": ago(m), "status": "",
                                             "command": False}])
                record_io.write(d, "target", f"t_{target}", [{"environment": "demo", "target": target, "revision": 1,
                                                          "workflow_run_id": "", "at": ago(60), "quality": True,
                                                          "latency": True, "removed": False}])
        rows = history_server.model_rows(d, "run: targets -> publish_queue")
        self.assertEqual([r["target"] for r in rows], ["alpha", "beta"])


class SetNoiseTest(unittest.TestCase):
    """A measure-quality check (two runs of one model, stored with no role)
    is an A/A check, as a baseline check is; a candidate's check is not."""

    def test_a_plain_measure_check_counts_as_noise(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        base = {"workflow_run_id": "w", "target": "t"}
        with contextlib.redirect_stdout(io.StringIO()):
            for n, role in ((1, ""), (2, "baseline"), (3, "candidate")):
                write_checks(d, "check", [{**base, "check_n": n, "role": role, "verdict": "VALID",
                                           "compared": 10, "flips": n}])
                write_checks(d, "check_run", [{**base, "check_n": n, "side": "a", "position": 0, "run_id": f"run{n}"}])
                record_io.write(d, "measurement", f"m{n}", [{**base, "run_id": f"run{n}", "kind": "quality",
                                                         "role": role, "set_sha": "s", "content_hash": "h"}])
        got = history_server.model_rows(d, "run: set_noise -> { select: check_n; order_by: check_n }")
        self.assertEqual([r["check_n"] for r in got], [1, 2])


class CandidateOutcomeTest(unittest.TestCase):
    """A candidate's status in the history model: among a confirm's outcomes
    (confirmed, answers_changed, undecided) the latest wins; the lifecycle
    events rank before them."""

    def status(self, events):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        cid = "t_2612040721_c1"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "candidate", cid, [{"candidate_id": cid, "workflow_run_id": "t_2612040721",
                                                "target": "t", "kind": "latency", "title": "x"}])
            for i, (ev, at, reason) in enumerate(events):
                record_io.write(d, "candidate_event", f"{cid}_{i}", [{
                    "candidate_id": cid, "workflow_run_id": "t_2612040721", "target": "t",
                    "at": f"2026-12-04T{at}:00+00:00", "event": ev, "reason": reason}])
        # The model holds the codes; the app says them (words.js candidateWords, tested in words.test.mjs).
        (c,) = history_server.model_rows(d, "run: candidate_status -> { select: status, reason }")
        return c["status"], c["reason"]

    def test_a_later_confirm_replaces_an_earlier_refusal(self):
        got = self.status([("open", "07:23", ""), ("predicted", "07:23", ""), ("dropped", "07:46", "rows_changed"),
                           ("kept", "08:37", "")])
        self.assertEqual(got, ("kept", "rows_changed"))

    def test_a_later_refusal_replaces_an_earlier_confirm(self):
        got = self.status([("open", "07:23", ""), ("kept", "07:46", ""), ("dropped", "08:37", "rows_changed")])
        self.assertEqual(got, ("dropped", "rows_changed"))

    def test_a_later_undecided_replay_replaces_an_earlier_outcome(self):
        got = self.status([("open", "07:23", ""), ("dropped", "07:46", "rows_changed"),
                           ("undecided", "08:37", "none_from_storage")])
        self.assertEqual(got, ("undecided", "none_from_storage"))

    def test_the_lifecycle_ranks_without_an_outcome(self):
        self.assertEqual(self.status([("open", "07:23", ""), ("predicted", "07:24", ""),
                                      ("published", "07:30", "")])[0], "published")
        # A release step after a kept outcome is how far it got; it never hides a drop.
        self.assertEqual(self.status([("open", "07:23", ""), ("kept", "07:40", ""),
                                      ("merged", "09:00", "")])[0], "merged")
        self.assertEqual(self.status([("open", "07:23", ""), ("pr_opened", "07:40", ""),
                                      ("dropped", "09:00", "rows_changed")])[0], "dropped")



class RunLatencyTest(unittest.TestCase):
    def test_a_run_takes_its_latest_replay_that_measured_something(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf = "t_2612040718"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "workflow", wf, [{"workflow_run_id": wf, "target": "t", "origin": "local"}])
            # r1 measured every query; r2, later, had 19 of 20 fail, so Measure
            # stored it incomplete (measure_rules.run_status).
            for rid, at, host, errs, status in (("l-1", "07:18", "localhost:4000", 0, "complete"),
                                                ("l-2", "07:30", "stg.example", 19, "incomplete")):
                record_io.write(d, "measurement", rid, [{"run_id": rid, "workflow_run_id": wf, "target": "t", "seq": 1,
                                                      "kind": "latency", "status": status, "host": host,
                                                      "started_at": f"2026-12-04T{at}:00+00:00"}])
                write_timings(d, "timing", [{"run_id": rid, "workflow_run_id": wf, "target": "t", "query_id": f"w{i}",
                                                 "median_ms": 900 + i, "error": "HTTP 500" if i < errs else ""}
                                                for i in range(20)])
        (f,) = history_server.model_rows(d, "run: run_facts -> { select: latency_run_id, latency_p50_ms, measured_hosts }")
        self.assertEqual((f["latency_run_id"], f["latency_p50_ms"], f["measured_hosts"]),
                         ("l-1", 909, "localhost:4000|stg.example"))


class MeasurementLabelTest(unittest.TestCase):
    """What a measurement is called, in plain words: the first baseline is
    "before any change", a confirm is "with" its change by the change's name.
    The version and the test package stay columns of their own."""

    def test_labels(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        wf, cid = "t_2612040721", "t_2612040721_c1"
        rows = [("l-1", "baseline", "", "t", "0.2.4", "false"),
                ("l-2", "confirm", cid, "t_test", "0.2.5", "true"),
                ("l-3", "confirm", cid, "t", "0.2.5", "true"),
                ("l-4", "baseline", "", "", "0.2.4", "")]
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "workflow", wf, [{"workflow_run_id": wf, "target": "t", "origin": "local"}])
            record_io.write(d, "candidate", cid, [{"candidate_id": cid, "workflow_run_id": wf, "target": "t",
                                                "kind": "latency", "n": 1}])
            for rid, role, c, pkg, ver, pub in rows:
                record_io.write(d, "measurement", rid, [{
                    "run_id": rid, "workflow_run_id": wf, "target": "t", "seq": 1, "kind": "latency", "role": role,
                    "candidate_id": c, "base_version": ver, "package": pkg, "published": pub}])
        got = history_server.model_rows(d, "run: measurement_totals -> { select: run_id, label, test_package_words; "
                                           "order_by: run_id }")
        self.assertEqual([(r["label"], r["test_package_words"]) for r in got], [
            ("before any change · replay", None),
            ("with Latency change 1, its tables built · replay", "test package t_test 0.2.5"),
            ("with Latency change 1, its tables built · replay", None),
            ("before any change · replay", None)])


class ReasonWordsTest(unittest.TestCase):
    def test_no_reason_label_holds_a_comma(self):
        # A check's failed tests are comma-joined codes; runs.malloy reads a comma as the gap between two.
        self.assertEqual([k for k, v in record.decide_rules.REASON_WORDS.items() if "," in v], [])


class SetVersionTest(Base):
    """A quality run stores the version of the set it measured, once per
    workflow run: what it held, and the case rows storage lacked."""

    def setUp(self):
        super().setUp()
        (self.set / "cases.jsonl").write_text("".join(json.dumps({"qid": q, "question": f"what is {q}?",
                                                                  "split": "dev" if q != "q9" else "test"}) + "\n"
                                                      for q in QIDS))

    def test_the_measured_set_is_stored_once_with_its_text(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.R("measure")
        (v,) = self.rows("opt_set_version__")
        self.assertEqual((v["questions"], v["dev"], v["test"]), (str(len(QIDS)), str(len(QIDS) - 1), "1"))
        members = {r["qid"]: r for r in self.rows("opt_set_member__")}
        self.assertEqual(set(members), set(QIDS))
        cases = {r["qid"]: r for r in self.rows("opt_case__")}
        self.assertEqual(cases["q1"]["question"], "what is q1?")
        self.assertEqual(members["q1"]["case_sha"], cases["q1"]["content_sha"])
        ms = self.rows("opt_measurement__")
        self.assertEqual({m["set_sha"] for m in ms}, {v["set_sha"]})
        self.assertEqual({m["workload_sha"] for m in ms}, {""})

    def test_a_run_killed_while_storing_the_set_stores_it_the_next_time(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        real, killed = record_io.write, []

        def write(out, table, batch, rows, strict=False):
            if table == "set_member" and not killed:
                killed.append(table)
                raise KeyboardInterrupt
            return real(out, table, batch, rows, strict)
        record_io.write = write
        try:
            with self.assertRaises(KeyboardInterrupt):
                self.R("measure")
            self.R("measure")
        finally:
            record_io.write = real
        self.assertEqual({r["qid"] for r in self.rows("opt_set_member__")}, set(QIDS))

    def test_a_set_already_stored_is_stored_again_as_stored(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        before = len(self.rows("opt_case__"))
        self.R("end")
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        # a second workflow run writes the version and its cases again (both keyed): the same rows
        self.assertEqual(len(self.rows("opt_case__")), 2 * before)
        self.assertEqual(len({r["key"] for r in self.rows("opt_case__")}), before)
        self.assertEqual(len(self.rows("opt_set_version__")), 2)

    def test_a_set_changed_since_the_run_stores_no_version(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.fake.after_run = lambda: (self.set / "cases.jsonl").write_text("")
        self.R("measure")
        self.assertEqual(self.rows("opt_set_version__"), [])
        self.assertIn("not the one this run scored", self.err)

    def test_the_question_view_reads_the_stored_set(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        (q9,) = self.model("run: questions -> { where: qid = 'q9'; select: split, effective_status, answers_scored }")
        # q9 has no golden, so its answer has no verdict to count.
        self.assertEqual((q9["split"], q9["effective_status"], q9["answers_scored"]), ("test", "no_golden", 0))
        (v,) = self.model("run: set_versions -> { select: questions, measurements }")
        self.assertEqual((v["questions"], v["measurements"]), (len(QIDS), 1))


class StabilityTest(Base):
    """The set's measured noise. Each question's stability is checked through Publisher
    (history_malloy_test, StabilityFamily)."""

    def test_a_valid_baseline_check_is_the_sets_measured_noise(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": "no_match"}
        self.R("measure"), self.R("measure"), self.R("check")
        (n,) = self.model("run: set_noise -> { select: flips, compared, has_set is set_sha is not null, model_key }")
        self.assertEqual((n["flips"], n["compared"], n["has_set"], n["model_key"]), (1, len(QIDS), True, "1.0.0"))


class UnstableQuestionTest(ModelRepoBase):
    """A question right on some tries and not on others is a failure with a
    finding that says which half is flaky (eval-diagnose, "A question
    unstable across tries"), a target like any other, and never counted
    right."""

    def check(self, text_b=None, verdict_b="no_match", cls="question_or_rubric"):
        """A baseline check whose run b fails q1 (run a passes it), answering
        `text_b` there, and fails q3 in both runs."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1a"] = {**self.fake.default, "q3": "no_match"}
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": verdict_b, "q3": "no_match"}
        if text_b:
            self.fake.answers[f"q-{wf}-1b"] = {"q1": text_b}
        self.fake.classes["q1"] = cls
        self.R("measure"), self.R("measure")
        self.R("check")
        return wf

    def unstable(self):
        return [r for r in self.rows("opt_finding__") if r["code"].startswith("UNSTABLE-")]

    def test_different_answers_make_the_answer_flaky_and_the_model_owns_it(self):
        self.check(text_b="It is 9,100 for q1.")
        (f,) = self.unstable()
        self.assertEqual((f["qids"], f["code"], f["owner"]), ("q1", "UNSTABLE-ANSWER", "model"))
        self.assertIn("the answer is flaky", f["cause"])
        self.assertIn(f"# unstable q1: right on 1 of 2 tries; the answer is flaky", self.err)
        self.assertIn(f"finding {f['finding_id']}", self.err)

    def test_the_same_answer_with_different_verdicts_makes_the_judge_flaky(self):
        self.check()
        (f,) = self.unstable()
        self.assertEqual((f["code"], f["owner"]), ("UNSTABLE-JUDGE", "dataset"))
        self.assertIn("a golden repair whose rubric says what counts", self.err)

    def limit(self, verdict_b="no_match"):
        """Paid run 9, item 6: both tries of q1 lead with one figure; one says what it covers and is right,
        the other does not and is wrong, and the judge was sure both times (one vote each, as stored)."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q1": verdict_b}
        self.fake.answers[f"q-{wf}-1a"] = {"q1": "Of the four seasons the data holds, 2022-23 leads with 18,273 "
                                                 "sites. It has no season before 2020-21."}
        self.fake.answers[f"q-{wf}-1b"] = {"q1": "2022-23 leads with 18,273 sites. That covers 2016-17 on."}
        self.fake.classes["q1"] = "question_or_rubric"   # as run 9's classifier said: no evidence the answers differ
        self.R("measure"), self.R("measure")
        self.R("check")
        return wf

    def test_the_same_figure_judged_surely_both_ways_is_diagnosed_not_repaired(self):
        self.limit()
        (f,) = self.unstable()
        self.assertEqual((f["code"], f["owner"]), ("UNSTABLE-UNSORTED", "model"))
        self.judged()
        out = self.R("show")[1]
        self.assertIn("each was judged with no doubt", json.loads(self.R("show", "--json")[1])["unstable"][0]["why"])
        self.assertIn("fix: diagnose both runs (diagnose --both-arms)", out)
        self.assertNotIn("the repair agent for each question whose judging is the flaky half", out)

    def test_a_repair_agent_that_found_nothing_is_not_asked_for_again_and_what_it_found_is_said(self):
        # The judges of one try were not sure, so the script reads the judge's half and R show asks for the
        # repair agent.
        self.limit(verdict_b="needs_human")
        self.judged()
        self.assertIn("the repair agent for each question whose judging is the flaky half (q1", self.R("show")[1])
        found = "The rubric is right: one answer says which seasons its ranking covers and the other does not."
        self.assertIn("no doubt to clear", self.refused("repair", "--qid", "q2", "--clear", "--reason", found))
        self.R("repair", "--qid", "q1", "--clear", "--reason", found)
        self.assertIn("q1: nothing to repair in its golden, as the repair agent found", self.err)
        self.assertFalse(list((self.work / "runs").glob("*-cl*")))   # no copy, no revision: nothing changed
        out = self.R("show")[1]
        self.assertNotIn("the repair agent for each question whose judging is the flaky half", out)
        [line] = [x for x in out.splitlines() if x.strip().startswith("unstable, a failure to fix: q1")]
        self.assertIn(f"the repair agent found nothing to repair in its golden ({found}), so the judge is not "
                      f"the flaky half and no repair is asked for again", line)
        self.assertIn("UNSTABLE-UNSORTED", line)
        self.assertIn("fix: diagnose both runs", line)

    def test_when_the_script_cannot_tell_it_asks_the_diagnoser(self):
        self.check(text_b="It is 7 or 8 for q1.")
        (f,) = self.unstable()
        self.assertEqual((f["code"], f["owner"]), ("UNSTABLE-UNSORTED", "model"))
        self.assertIn("diagnose both runs", self.err)

    def test_an_answerer_slip_means_the_answer_is_flaky(self):
        self.check(text_b="It is 7 or 8 for q1.", cls="answerer_slip")
        self.assertEqual(self.unstable()[0]["code"], "UNSTABLE-ANSWER")

    def test_an_unsure_answer_beside_a_pass_is_unstable_too(self):
        self.check(text_b="It is 9,100 for q1.", verdict_b="needs_human")
        self.assertEqual([f["qids"] for f in self.unstable()], ["q1"])

    def test_a_try_the_judges_left_for_a_person_gives_the_question_one_reading(self):
        """Paid run 8, items 1 and 2: right, then judges that were not sure, on an answer that led with
        the same figure. R show said "steady right" and "unstable, a failure to fix" of one question, R end
        counted it right and listed it as a failure, and the finding blamed the answer."""
        self.check(verdict_b="needs_human")
        (f,) = self.unstable()
        # The answers agree and only the judging differs: the golden's rubric, with sign-off. No model edit.
        self.assertEqual((f["qids"], f["code"], f["owner"]), ("q1", "UNSTABLE-JUDGE", "dataset"))
        self.assertIn("# check 1, its two tries: 8 of 10 right on every try (8 steady right); 1 right on some "
                      "tries; 1 right on no try", self.err)
        shown = self.R("show")[1]
        self.assertIn("where the base model stands, check 1 (2 tries): 8 of 10 right on every try (8 steady right); "
                      "1 right on some tries; 1 right on no try", shown)
        self.assertIn(f"  unstable, a failure to fix: q1: right on 1 of 2 tries, 1 left for a person by judges that "
                      f"were not sure; the judge is flaky: the tries gave the same answer and the judging differs "
                      f"(finding {f['finding_id']}, UNSTABLE-JUDGE, owner dataset); fix: a golden repair whose rubric "
                      f"says what counts", shown)
        self.assertIn("a person signs it off. No model edit", shown)
        self.assertIn("  q1: right on some tries. try 1: right (route not checked, search: not judged); try 2: no "
                      "verdict, the judges left it for a person (", shown)
        # No line calls it steady right, and its question line and its count agree.
        self.assertNotRegex(shown, r"q1[^\n]*: steady right")
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["standing"]["questions"]["q1"], {"reading": "some_tries", "right": 1, "tries": 2,
                                                              "unsure": 1})
        self.assertFalse(rep["standing"]["all_right"])
        # What comes next names the rubric repair, which a person signs off: the conductor reads it here.
        self.assertIn("the repair agent for each question whose judging is the flaky half (q1:", shown)
        self.assertIn("a person signs the repair off", shown)
        self.R("end")
        self.assertIn(f"Where the model stands, check 1 (2 tries): 8 of 10 right on every try (8 steady right); 1 "
                      f"right on some tries; 1 right on no try. Unstable, each a failure with a finding: q1 (finding "
                      f"{f['finding_id']}, UNSTABLE-JUDGE, owner dataset).", self.err)

    def test_judges_shown_another_query_s_rows_is_mismatched_evidence_and_no_rubric_repair(self):
        """Paid run 8, read again: the try left for a person led with the same figure as the right one, and
        its judges were shown rows that hold another figure. That is no flaky judge and needs no rubric
        repair: the try is scored again."""
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        a, b = f"q-{wf}-1a", f"q-{wf}-1b"
        self.fake.verdicts[a] = {**self.fake.default, "q3": "no_match"}
        self.fake.verdicts[b] = {**self.fake.default, "q1": "needs_human", "q3": "no_match"}
        text = "Sales were $267,422.53. Realised revenue is $243,317.77."
        self.fake.answers[a], self.fake.answers[b] = {"q1": text}, {"q1": text}
        self.fake.shown[a] = {"q1": [{"total_sales": 267422.53}]}
        self.fake.shown[b] = {"q1": [{"total_sales": 243317.77}]}
        self.fake.classes["q1"] = "question_or_rubric"
        self.R("measure"), self.R("measure"), self.R("check")
        (f,) = self.unstable()
        self.assertEqual((f["qids"], f["code"], f["owner"], f["failure_group"]),
                         ("q1", "UNSTABLE-EVIDENCE", "dataset", "none"))
        shown = self.R("show")[1]
        self.assertIn(f"  unstable, a failure to fix: q1: right on 1 of 2 tries, 1 left for a person by judges that "
                      f"were not sure; the evidence was mismatched: the tries gave the same answer, and the judges "
                      f"of one were shown rows that do not hold the figure it leads with (finding {f['finding_id']}, "
                      f"UNSTABLE-EVIDENCE, owner dataset); fix: score that try again.", shown)
        self.assertIn("No rubric repair and no model edit", shown)
        # The repair agent is named for a flaky judge only: nothing sends the conductor to repair this rubric.
        self.assertNotIn("the repair agent for each question whose judging is the flaky half", shown)

    def test_the_check_counts_a_question_right_only_on_every_try(self):
        self.check(text_b="It is 9,100 for q1.")
        self.assertIn("# check 1, its two tries: 8 of 10 right on every try (8 steady right); 1 right on some tries; "
                      "1 right on no try",
                      self.err)
        self.assertNotIn("on average", self.err)

    def test_r_show_lists_unstable_questions_apart_from_ones_wrong_on_every_try(self):
        self.check(text_b="It is 9,100 for q1.")
        shown = self.R("show")[1]
        self.assertIn("where the base model stands, check 1 (2 tries): 8 of 10 right on every try (8 steady right); "
                      "1 right on some tries; 1 right on no try", shown)
        fid = self.unstable()[0]["finding_id"]
        self.assertIn(f"  unstable, a failure to fix: q1: right on 1 of 2 tries; the answer is flaky: the tries "
                      f"gave different answers (finding {fid}, UNSTABLE-ANSWER, owner model)", shown)
        self.assertIn("  right on no try: q3: 0 of 2 tries right", shown)
        # Paid run 8, item 9: eval-improve says the searches the failing answers sent are in R show. Each
        # try that was not right, with the run it was in; a right try's searches are not listed.
        wf = self.state()["workflow"]
        self.assertIn("the searches each answer that was not right sent, on check 1 (describe a field in these "
                      "words: eval-improve):", shown)
        self.assertIn(f'  q1: measure "total q1" (q-{wf}-1b)', shown)
        self.assertIn(f'  q3: measure "total q3" (q-{wf}-1a, q-{wf}-1b)', shown)
        self.assertNotIn('measure "total q0"', shown)
        rep = json.loads(self.R("show", "--json")[1])
        self.assertEqual(rep["standing"]["questions"]["q1"], {"reading": "some_tries", "right": 1, "tries": 2})
        self.assertEqual([(u["qid"], u["finding"]) for u in rep["unstable"]], [("q1", fid)])

    def test_r_end_counts_right_only_on_every_try_and_names_the_unstable(self):
        self.check(text_b="It is 9,100 for q1.")
        fid = self.unstable()[0]["finding_id"]
        self.R("end")
        self.assertIn(f"Where the model stands, check 1 (2 tries): 8 of 10 right on every try (8 steady right); 1 right "
                      f"on some tries; 1 right on no try. Unstable, each a failure with a finding: q1 (finding {fid}, "
                      f"UNSTABLE-ANSWER, owner model).", self.err)

    def test_r_end_stores_an_unstable_finding_no_check_stored(self):
        """Paid run 8: summer sales became unstable on the keep rule's rerun, after its check. R show and R
        end named a finding no row of the record held. R end stores it; one R check stored is not doubled."""
        self.check(verdict_b="needs_human")
        (at_check,) = self.unstable()
        # As after a rerun: the record holds no row of it.
        for f in self.out.glob("opt_finding*_un*"):
            f.unlink()
        self.assertEqual(self.unstable(), [])
        self.R("end")
        (f,) = self.unstable()
        self.assertEqual((f["finding_id"], f["code"], f["owner"]), (at_check["finding_id"], "UNSTABLE-JUDGE", "dataset"))
        self.assertIn(f"(finding {f['finding_id']}, UNSTABLE-JUDGE, owner dataset)", self.err)

    def test_r_end_does_not_store_twice_what_r_check_stored(self):
        self.check(text_b="It is 9,100 for q1.")
        self.R("end")
        self.assertEqual(len(self.unstable()), 1)

    def test_r_candidate_takes_an_unstable_question_with_no_reason(self):
        self.check(text_b="It is 9,100 for q1.")
        st = self.state()
        run = self.work / "runs" / st["checks"][str(st["baseline_check"])]["a"][0]
        with (run / "findings.jsonl").open("a") as f:
            # The base was diagnosed, and no finding of its diagnosis names q1.
            e = {"kind": "issue", "issue_id": "x:model", "qids": ["q3"], "owner": "model",
                 "component": "get_context/model", "primary_code": "MISSING", "diagnosis": "d"}
            f.write(json.dumps(e) + "\n")
            f.write(json.dumps({"kind": "issue_status", "issue_id": "x:model", "status": "open"}) + "\n")
        self.R("candidate", "--targets", "q1,q3", "--title", "t")
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q1", "q3"])
        self.assertNotIn("q1 is left out", self.err)
        self.assertEqual(self.rows("opt_candidate__")[0]["gates"], "")


class UnstableSetAsideTest(Base):
    """A decision that sets a question aside as unstable at the base points at
    its finding, so setting aside is never the end of it."""

    def test_the_set_aside_line_names_the_finding(self):
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.verdicts[f"q-{wf}-1b"] = {**self.fake.default, "q4": "no_match"}
        self.fake.answers[f"q-{wf}-1b"] = {"q4": "It is 9,100 for q4."}
        self.R("measure"), self.R("measure"), self.R("check")
        (fid,) = [r["finding_id"] for r in self.rows("opt_finding__") if r["code"] == "UNSTABLE-ANSWER"]
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 1
        self.fake.accept_rules = {"score rises": {"ok": False, "detail": "net +0"}}
        self.fake.accept_questions = [
            {"qid": "q4", "split": "dev", "role": "unstable", "moved": "lost", "baseFailures": 1, "baseAttempts": 2,
             "candidateFailures": 1, "candidateAttempts": 2}]
        self.R("decide")
        self.assertIn(f"# q4: set aside, unstable before the edit: see finding {fid}, aim an edit at it", self.err)
        (q4,) = [q for q in self.questions() if q["qid"] == "q4"]
        self.assertEqual((q4["role"], q4["finding"]), ("unstable", fid))
        cid = self.state()["candidates"]["1"]["id"]
        self.assertIn(f"q4 set aside as unstable: see finding {fid}", (self.out / "notes" / f"{cid}.md").read_text())


class GoldenChangedDuringTheRunTest(Base):
    """CO2: a question whose golden's fixed part changed since the run began is set aside for the rest of
    the run, whichever way the change went, and reported as awaiting sign-off."""

    def test_a_repaired_golden_is_set_aside_and_awaits_sign_off(self):
        self.baseline()
        self.assertTrue(self.state()["first_pin"])
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines() if x.strip()]
        cases[1]["golden"] = {**cases[1]["golden"], "rubric": "a repaired rubric"}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        rep = json.loads(self.R("show", "--json")[1])
        q = cases[1]["qid"]
        self.assertEqual(list(rep["standing"]["awaiting_signoff"]), [q])
        self.assertIn(f"1 set aside, awaiting sign-off (its golden changed during the run): {q}",
                      rep["standing"]["line"])
        self.assertIsNone(rep["standing"]["questions"][q]["reading"])
        # R show names it, what changed and who signs it off: here nothing recorded the change, so a person.
        (line,) = rep["awaiting_signoff"]
        self.assertIn(f"{q}: awaiting sign-off: its golden's fixed part changed since the run began", line)
        self.assertIn(f"no repair recorded what changed; a person signs it off (R review --accept {q}", line)
        self.assertIn(line, self.R("show")[1])
        # The keep rule reads the same first pin.
        pin_file = next((self.out / "accept").glob("*_first_pin.json"))
        self.assertNotEqual(json.loads(pin_file.read_text())[q], "")


class OutcomeTest(Base):
    """One pass rate (score_rules.pass_rate): passes over passes plus fails.
    An answer left for a person is neither, in the check's numbers and in
    every view of the history model. "Near match" is no outcome: close is wrong."""

    def test_each_verdict_has_one_outcome(self):
        self.assertEqual([record.answer_outcome(v) for v in ("match", "no_match", "needs_human", None, "")],
                         ["pass", "fail", "unsure", "none", "none"])
        # A verdict against a golden the judge says is wrong is in no total.
        self.assertEqual(record.answer_outcome("match", counts=False), "not_counted")

    def test_every_view_leaves_an_unsure_answer_out_of_the_rate(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.fake.verdicts = {}
        self.fake.default = {**{q: "match" for q in QIDS}, "q1": "needs_human", "q2": None, "q3": "no_match"}
        self.R("measure")
        run = self.rows("opt_measurement__")[0]["run_id"]
        answers = {a["qid"]: a["outcome"] for a in record.stored_answers(self.out, run)}
        self.assertEqual((answers["q1"], answers["q2"], answers["q3"]), ("unsure", "none", "fail"))
        tries = {a["qid"]: a["try_outcome"] for a in record.stored_answers(self.out, run)}
        self.assertEqual((tries["q0"], tries["q1"], tries["q3"]), ("right", None, "wrong"))
        n = len(QIDS)
        m, q = history_server.model_views(self.out, [
            "run: measurement_totals -> { select: passed, decided, not_scored }",
            "run: questions -> { aggregate: scored is answers_scored.sum() }"])
        self.assertEqual([(r["passed"], r["decided"], r["not_scored"]) for r in m], [(n - 3, n - 2, 2)])
        self.assertEqual(q[0]["scored"], n - 2)

    def test_the_check_says_what_it_left_out_of_the_rate(self):
        # "8 of 9" alone does not say the other one was left for a person.
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.fake.verdicts = {}
        self.fake.default = {**{q: "match" for q in QIDS}, "q1": "no_match", "q2": "needs_human"}
        self.R("measure"), self.R("measure"), self.R("check")
        n = len(QIDS)
        line = next(x for x in self.err.splitlines() if x.startswith("# run a "))
        self.assertEqual(n, 10)
        self.assertIn("all 8 of 10 right; the rate is 8 of 9 (89%, likely 57% to 98%); "
                      "left out of the rate: 1 unsure; dev 8 of 9, 57% to 98%", line)
        # The check's own number counts a question right only when every try was; the rest is whole
        # answers over the tries.
        line = next(x for x in self.err.splitlines() if x.startswith("# check 1, its two tries: "))
        self.assertEqual(line, "# check 1, its two tries: 8 of 10 right on every try (8 steady right); 1 right on "
                               "no try; 1 with no verdict; over its two tries, 2 unsure were left out of the rate")


class DecisionTest(Base):
    """R decide stores what the keep rule decided, each round, and the app's
    evidence reads those rows."""

    def test_each_round_is_stored_and_the_evidence_reads_the_last(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.R("decide")
        for _ in range(2 * record.RERUNS):
            self.R("measure", "--rerun")
        self.fake.accept_rc = 0
        self.fake.accept_rules = {"twice": {"ok": True}, "score rises": {"ok": True}}
        self.R("decide")
        ds = sorted(self.rows("opt_decision__"), key=lambda r: r["round"])
        # Every decision ends with a reason, in the script's words: a kept answer edit too (paid run 6, item
        # 14: its stored reason was blank). The kept event and the candidate's note say the same.
        self.assertEqual([(d["round"], d["result"], d["reason"]) for d in ds],
                         [("0", "undecided", "more_runs"), ("1", "kept", "keep_rule_held")])
        kept = [r for r in self.rows("opt_candidate_event__") if r["event"] == "kept"]
        self.assertEqual([r["reason"] for r in kept], ["keep_rule_held"])
        self.assertIn("Kept by the keep rule: its targets passed and the working questions passed more often with "
                      "it and no rule failed.", (self.out / "notes" / f"{kept[0]['candidate_id']}.md").read_text())
        self.assertEqual((ds[1]["statistic"], ds[1]["rule"], ds[1]["failed_rules"]),
                         ("0.25", "answer_run_keep", ""))
        self.assertEqual((ds[1]["gained"], ds[1]["lost"], ds[1]["net"], ds[1]["regressions"]), ("1", "1", "0", "q3"))
        roles = {(q["round"], q["qid"]): q["role"] for q in self.questions()}
        self.assertEqual(roles[("1", "q3")], "regression")
        # Every try that did not pass, and the fails alone: an unsure answer is in the first only.
        q3 = next(q for q in self.questions() if (q["round"], q["qid"]) == ("1", "q3"))
        self.assertEqual((q3["candidate_failed"], q3["candidate_fails"], q3["base_fails"]), ("2", "1", "0"))
        # Each question's reading, and how it changed, stored with the decision (compare_rules.question_change).
        items = {(q["round"], q["qid"]): q for q in self.rows("opt_decision_item__")}
        self.assertEqual([(items[("1", q)]["role"], items[("1", q)]["change"]) for q in ("q1", "q3")],
                         [("target", "fixed"), ("regression", "regressed")])

    def test_a_latency_decision_is_never_read_as_a_quality_one(self):
        # The latency confirm stores its decisions in the same table, marked
        # `replay`: the flip check, the reopen's decided_at and the decision's
        # questions read the answer rule's only.
        import argparse
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        cid = self.state()["candidates"]["1"]["id"]
        a = argparse.Namespace(out=self.out, set_dir=self.set, env_file=None)
        record_io.write(self.out, "decision", "lat", [
            {"workflow_run_id": "w", "target": TARGET, "candidate_id": cid, "round": 1, "at": "2030-01-01T00:00:00Z",
             "result": "dropped", "instrument": "replay", "decision_id": "dc1", "comparison_id": "cp1"},
            {"workflow_run_id": "w", "target": TARGET, "candidate_id": "w_c9", "round": 1,
             "at": "2030-01-01T00:00:00Z", "result": "kept", "instrument": "replay", "decision_id": "dc2",
             "comparison_id": "cp2", "questions_json": json.dumps([{"qid": "q1", "role": "target", "moved": "gained"}])}])
        self.assertIsNone(record.decided_at(a, {"id": cid}))
        self.assertEqual(record.decision_questions(a), [])
        record_io.write(self.out, "decision", "ans", [
            {"workflow_run_id": "w", "target": TARGET, "candidate_id": cid, "round": 1, "at": "2030-01-02T00:00:00Z",
             "result": "dropped", "instrument": "answer", "rule": "answer_run_keep"}])
        self.assertEqual(record.decided_at(a, {"id": cid}).day, 2)
        # q1 fails every try with this candidate: a quality edit that gained it would be undone. The kept
        # latency decision above gained q1, and is no earlier kept quality edit.
        self.assertEqual(record.earlier_kept(a, record.State.load(self.out), {"id": cid}), {"gained": {}, "lost": {}})


class JudgementTest(Base):
    """R decide asks the conductor to explain an edit before it keeps one the
    keep rule flags: a lot of movement, a lost stable pass or critical
    question, or a flip of an earlier kept edit."""

    def decide_one(self, targets="q1"):
        self.R("candidate", "--targets", targets, "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")

    def test_plus_one_minus_zero_is_kept_with_no_explanation(self):
        self.baseline()
        self.decide_one()
        self.fake.accept_questions = [{"qid": "q1", "split": "dev", "role": "target", "moved": "gained",
                                       "baseFailures": 2, "baseAttempts": 2, "candidateFailures": 0,
                                       "candidateAttempts": 2}]
        self.R("decide")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        (d,) = self.rows("opt_decision__")
        self.assertEqual((d["explain_triggers"], d["explanation"]), ("", ""))

    def test_a_ton_of_movement_is_refused_without_an_explanation_and_recorded_with_one(self):
        self.baseline()
        self.decide_one()
        self.fake.accept_explain = {"movement": [f"l{i}" for i in range(199)]}
        msg = self.refused("decide")
        self.assertIn("asks for your judgement", msg)
        self.assertIn("a lot of movement", msg)
        self.assertTrue(msg.endswith("Reason code: needs_reason"), msg[-80:])
        # The owner's ruling Q1: every question gained and lost is handed over.
        self.assertIn("l198", msg)
        self.assertNotIn("and 179 more", msg)
        self.assertIn("R reject --reason trade", msg)
        # Reading an answer mid-run reads a held-out golden, so the fix names
        # the verdicts and the diagnosis instead.
        self.assertIn("read the lost questions' verdicts in R show and what diagnose wrote about them", msg)
        self.assertNotIn("a sample of the lost questions' answers", msg)
        # Refused: nothing recorded, the candidate still open.
        self.assertEqual((self.rows("opt_decision__"), self.state()["candidates"]["1"]["last"]), ([], "open"))
        why = "It now reads the fiscal year everywhere; the losses were calendar-year readings."
        # A sentence is not enough: the reason defends each lost question by its id.
        self.assertIn("name each lost question by its id", self.refused("decide", "--explain", why))
        self.assertEqual(self.rows("opt_decision__"), [])
        why += " " + ", ".join(f"l{i}" for i in range(199)) + " each asked for the calendar year."
        self.R("decide", "--explain", why)
        (d,) = self.rows("opt_decision__")
        self.assertEqual((d["result"], d["explain_triggers"], d["explanation"]), ("kept", "movement", why))
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")

    def lost(self, trigger):
        self.baseline()
        self.decide_one()
        self.fake.accept_explain = {trigger: ["q3"]}
        self.assertIn("q3", self.refused("decide"))
        self.R("decide", "--explain", "q3 failed on a cut-off answer both times; read them.")
        (d,) = self.rows("opt_decision__")
        self.assertEqual(d["explain_triggers"], trigger)

    def test_a_lost_stable_pass_asks_for_an_explanation(self):
        self.lost("easy_lost")

    def test_a_held_out_question_that_went_unsure_asks_for_an_explanation_and_is_not_named(self):
        held = "q9"
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {**json.loads(x), **({"split": "holdout"} if json.loads(x)["qid"] == held else {})}) + "\n"
            for x in (self.set / "cases.jsonl").read_text().splitlines()))
        self.baseline()
        self.decide_one()
        self.fake.accept_explain = {"easy_neither": ["q3", held]}
        msg = self.refused("decide")
        self.assertIn(": q3, 1 held out", msg)
        self.assertNotIn(held, no_temp_names(msg))

    def test_a_lost_critical_question_asks_for_an_explanation(self):
        self.lost("critical_lost")

    def test_undoing_an_earlier_kept_edit_is_named_and_asks_for_an_explanation(self):
        self.baseline()
        self.decide_one("q1")
        self.R("decide")   # kept: q1 gained
        self.decide_one("q2")
        # This edit fails q1, which the kept c1 gained.
        self.fake.accept_questions = [
            {"qid": "q2", "split": "dev", "role": "target", "moved": "gained", "baseFailures": 2,
             "baseAttempts": 2, "candidateFailures": 0, "candidateAttempts": 2},
            {"qid": "q1", "split": "dev", "role": "other", "moved": "same", "baseFailures": 2,
             "baseAttempts": 2, "candidateFailures": 2, "candidateAttempts": 2}]
        wf = self.state()["workflow"]
        msg = self.refused("decide")
        self.assertIn(f"q1 was gained by the earlier kept {wf}_c1, and fails 2 of 2 tries with this one", msg)
        self.R("decide", "--explain", "c1 answered q1 by a doc this edit replaced; restored in the same edit.")
        ds = [d for d in self.rows("opt_decision__") if d["candidate_id"] == f"{wf}_c2"]
        self.assertEqual(ds[0]["explain_triggers"], "flip")
        flips = {q["qid"]: q["flip"] for q in self.questions() if q["candidate_id"] == f"{wf}_c2"}
        self.assertEqual(flips, {"q1": f"{wf}_c1", "q2": ""})


class OverrideTest(Base):
    """A person's correction of one verdict: the judge's row stays, and the
    history reads the person's outcome."""

    def test_an_override_changes_what_the_history_reads_not_the_judge_row(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.fake.default = {**{q: "match" for q in QIDS}, "q1": "no_match"}
        self.R("measure")
        run = self.rows("opt_measurement__")[0]["run_id"]
        self.assertIn("who decided", self.refused("override", "--run", run, "--qid", "q1", "--outcome", "pass"))
        self.assertIn("--outcome", self.refused("override", "--run", run, "--qid", "q1", "--outcome", "near",
                                                "--reviewer", "p", "--why", "w"))
        self.R("override", "--run", run, "--qid", "q1", "--outcome", "pass", "--reviewer", "a person",
               "--why", "the golden rounds; the answer is right")
        (q1,) = [a for a in record.stored_answers(self.out, run) if a["qid"] == "q1"]
        self.assertEqual(q1["outcome"], "fail")
        (wf,) = self.rows("opt_workflow__")
        self.assertIn(wf["harness_dirty"], ("true", "false"))
        a, m = history_server.model_views(self.out, [
            "run: answers -> { where: qid = 'q1'; select: outcome is outcome_code, judge_outcome, scorer, overridden_by }",
            "run: measurement_totals -> { select: passed }"])
        self.assertEqual([(r["outcome"], r["judge_outcome"], r["scorer"], r["overridden_by"]) for r in a],
                         [("pass", "fail", "person", "a person")])
        self.assertEqual([r["passed"] for r in m], [len(QIDS)])


    def test_a_hosted_override_of_an_earlier_run_is_refused(self):
        # A hosted run's out folder holds its own rows, and the stored outcome is filled from them. An override of
        # a run an earlier workflow measured would be stored and change nothing, so it is refused.
        said = ("--reviewer", "a person", "--why", "the golden rounds; the answer is right")
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--origin", "hosted")
        self.R("measure")
        (first,) = {r["run_id"] for r in self.rows("opt_measurement__")}
        self.R("end")
        shutil.move(str(self.out), str(self.tmp / "first"))
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--origin", "hosted")
        self.fake.default = {**{q: "match" for q in QIDS}, "q1": "no_match"}
        self.R("measure")
        (own,) = {r["run_id"] for r in self.rows("opt_measurement__")}
        msg = self.refused("override", "--run", first, "--qid", "q1", "--outcome", "pass", *said)
        self.assertIn(f"run {first} was not measured by this workflow run", msg)
        self.assertIn(own, msg)
        self.assertEqual(self.rows("opt_answer_override__"), [])
        # An answer of this run's own measurement is corrected, and its stored outcome says so at once.
        self.R("override", "--run", own, "--qid", "q1", "--outcome", "pass", *said)
        (v,) = [v for v in record_io.read_rows(self.out, "verdict") if v["qid"] == "q1"]
        self.assertEqual((v["outcome"], v["outcome_now"], v["overridden_by"]), ("fail", "pass", "a person"))

    def test_an_override_sets_a_framework_outcome_with_a_reason(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.fake.default = {**{q: "match" for q in QIDS}, "q1": "no_match", "q2": "no_match"}
        self.R("measure")
        run = self.rows("opt_measurement__")[0]["run_id"]
        said = ("--reviewer", "a person", "--why", "it divided orders by customers by hand; the number is right")
        self.R("override", "--run", run, "--qid", "q1", "--outcome", "right_other_route", *said)
        self.assertIn("q1: right, by another route, by a person", self.err)
        self.R("override", "--run", run, "--qid", "q2", "--outcome", "wrong", "--tag", "another_population", *said)
        self.assertIn("q2: wrong (another population), by a person", self.err)
        rows = {r["qid"]: (r["outcome"], r["try_outcome"], r["wrong_tag"]) for r in self.rows("opt_answer_override__")}
        self.assertEqual(rows, {"q1": ("pass", "right_other_route", ""), "q2": ("fail", "wrong", "another_population")})
        # A tag says how a wrong answer was wrong; a right one has none, and a reason is always needed.
        self.assertIn("a tag says how a wrong answer was wrong", self.refused(
            "override", "--run", run, "--qid", "q1", "--outcome", "right", "--tag", "outside_tolerance", *said))
        self.assertIn("expected one of another_definition", self.refused(
            "override", "--run", run, "--qid", "q1", "--outcome", "wrong", "--tag", "close", *said))
        self.assertIn("who decided and why", self.refused(
            "override", "--run", run, "--qid", "q1", "--outcome", "followed_policy", "--reviewer", "a person"))


class RedactTest(Base):
    def test_redact_blanks_the_text_and_keeps_the_verdict(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        run = self.rows("opt_measurement__")[0]["run_id"]
        self.assertIn("--qid", self.refused("redact", "--target", TARGET))
        self.R("redact", "--target", TARGET, "--qid", "q1", "--rows", str(self.out))
        got = {r["qid"]: r for r in record.stored_answers(self.out, run)}
        self.assertEqual((got["q1"]["answer_text"], got["q1"]["final_query"], got["q1"]["outcome"]), (None, None, "pass"))
        self.assertEqual(got["q2"]["answer_text"], "It is 7 for q2.")
        self.assertIn("1 measurement_item, 1 verdict", self.err)

    def test_backfill_keeps_a_redacted_answer_redacted(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)

        def transcript():
            for d in (self.work / "runs").iterdir():
                art = d / "artifacts" / "q1"
                art.mkdir(parents=True, exist_ok=True)
                (art / "answerer.jsonl").write_text(json.dumps(
                    {"type": "assistant", "message": {"content": [{"type": "text", "text": "SECRET 42"}]}}) + "\n")
        self.fake.after_run = transcript
        self.R("measure")
        self.assertTrue(any("SECRET" in r["text"] for r in record_io.read_rows(self.out, "message", qid="q1")))
        self.R("redact", "--target", TARGET, "--qid", "q1", "--rows", str(self.out))
        self.R("backfill", "--target", TARGET, "--rows", str(self.out))
        # Whichever batch a reader takes last, the text is blank.
        texts = [r["text"] for r in record_io.read_rows(self.out, "message", qid="q1")]
        self.assertTrue(texts)
        self.assertEqual(set(texts), {""})
        # The backfill's own batch, `<run id>_bf1`, named exactly: a run id is
        # random, so a looser pattern can match a run's first batch too.
        batches = [self.out / f"{record_io.table_name('message', f'{d.name}_bf1')}.csv"
                   for d in (self.work / "runs").iterdir()]
        self.assertTrue(batches)
        for f in batches:
            self.assertNotIn("SECRET", f.read_text())


class HistoryModelTest(unittest.TestCase):
    """The stored record as the model reads it: one source per table in
    record.malloy, in two forms, and the generated SQL reading the same tables."""

    FORMS = {"local": "duckdb.table('rows/{t}.parquet')", "hosted": "eval_data.table('opt.{t}')"}

    def test_the_two_record_files_differ_only_in_each_sources_table_line(self):
        local, hosted = (record_schema.RECORD_FILES[f].read_text().splitlines() for f in ("local", "hosted"))
        self.assertEqual(len(local), len(hosted))
        differ = [(a, b) for a, b in zip(local, hosted) if a != b]
        for a, b in differ:
            self.assertTrue(a.startswith("source: ") and b.startswith("source: "), (a, b))
            self.assertEqual(a.split(" is ", 1)[0], b.split(" is ", 1)[0])
        # One table line per stored table, and the eight constant slots (Malloy has no union).
        self.assertEqual(len(differ), len(record_schema.SCHEMA) + 1)
        self.assertNotIn("eval_data", record_schema.RECORD_FILES["local"].read_text())

    def test_each_record_file_reads_every_stored_table_with_its_key(self):
        for form, line in self.FORMS.items():
            text = record_schema.RECORD_FILES[form].read_text()
            tables = record_schema.record_tables(form)
            self.assertEqual(list(tables), list(record_schema.SCHEMA), form)
            for t in record_schema.SCHEMA:
                name = tables[t][0]
                block = text.split(f"source: {name} is ", 1)[1].split("\n}", 1)[0]
                self.assertTrue(block.startswith(line.format(t=t) + " extend {"), (form, t))
                # The key: `key`, the writer's merge key; with the revision where every revision is kept.
                want = "row_key" if "revision" in record_schema.LOAD_KEYS[t] else "`key`"
                self.assertIn(f"primary_key: {want}", block, (form, t))
                self.assertIn(f"#(doc) Every stored {t} row", text.split(f"source: {name} is ", 1)[0].rsplit("}", 1)[-1])

    def test_the_writer_and_the_sql_name_the_tables_as_the_record_files_do(self):
        self.assertEqual(record_schema.hosted_database(), "eval_data")
        self.assertEqual(history_model.record_refs("hosted"), ("eval_data", {t: f"opt.{t}" for t in record_schema.SCHEMA}))
        self.assertEqual(history_model.record_refs("local"),
                         ("duckdb", {t: f"'rows/{t}.parquet'" for t in record_schema.SCHEMA}))
        self.assertEqual(record.store_file(pathlib.Path("/s"), "case"), pathlib.Path("/s/case.parquet"))
        self.assertIn("\nsource: search_scorecards is eval_data.sql(", history_model.build("hosted"))
        self.assertIn("from opt.verdict", history_model.build("hosted"))
        self.assertIn("from 'rows/verdict.parquet'", history_model.build("local"))

    def test_the_highest_revision_wins_then_the_last_written(self):
        sql = history_model.table_sql("golden", "g")
        self.assertIn('partition by "target", "qid" order by "revision" desc nulls last, "at" desc nulls last', sql)
        # A table with no revision is stored one row per key: read as stored.
        self.assertEqual(history_model.table_sql("verdict", "v"), "select * from v")

    def test_two_contents_at_one_revision_are_decided_by_when_written_not_load_order(self):
        """The demo held one key twice at revision 1, in two batches: the later write must win whichever
        batch is stored last. The store keeps both (their content differs); the reader picks."""
        import shutil as sh
        import subprocess
        import tempfile
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        old = {"target": "t", "qid": "a", "revision": 1, "workflow_run_id": "w", "at": "2026-12-02T10:00:00+00:00",
               "kind": "scalar", "status": "provisional", "value_json": "1"}
        new = {**old, "at": "2026-12-03T10:00:00+00:00", "status": "verified"}
        with contextlib.redirect_stdout(io.StringIO()):
            for name, r in (("seed", old), ("d2", new)):
                record_io.write(d, "golden", name, [r])
        for order in (["d2", "seed"], ["seed", "d2"]):
            store = d / ("store-" + "-".join(order))
            record.local_load(store, [d / f"opt_golden__{b}.csv" for b in order])
            self.assertEqual(len(record_io.parquet_rows(store / "golden.parquet")), 2)
            sql = history_model.table_sql("golden", f"'{store / 'golden.parquet'}'")
            out = subprocess.run(["duckdb", "-json", "-c", f"select status from ({sql})"], capture_output=True, text=True)
            self.assertEqual(json.loads(out.stdout), [{"status": "verified"}], (order, out.stderr))

    def test_the_dedupe_runs_in_duckdb(self):
        import shutil as sh
        import subprocess
        import tempfile
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        rows = [{"target": "t", "qid": "a", "revision": r, "workflow_run_id": "w", "kind": "scalar",
                 "status": "verified", "value_json": str(r)} for r in (1, 3, 2)]
        with contextlib.redirect_stdout(io.StringIO()):
            for i, r in enumerate(rows):
                record_io.write(d, "golden", f"b{i}", [r])
        sql = history_model.table_sql("golden", history_server.stored(d)["golden"])
        r = subprocess.run(["duckdb", "-csv", "-c", f"select qid, revision, value_json from ({sql})"],
                           capture_output=True, text=True)
        self.assertEqual(r.stdout.split(), ["qid,revision,value_json", "a,3,3"], r.stderr)

    def test_a_step_the_run_went_past_is_not_running(self):
        """Seen on two runs: a sample-logs step with no stored end read as
        "Measure quality: running" after the run had gone on and finished."""
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        at = record_io.now()
        def step(wf, seq, task, event, command=None, status=""):
            record_io.write(d, "step", f"{wf}_{seq}_{event[0]}", [{
                "workflow_run_id": wf, "target": "t", "seq": seq, "task": task, "kind": record_schema.TASK_KIND[task],
                "event": event, "at": at, "status": status, "command": command}])
        with contextlib.redirect_stdout(io.StringIO()):
            # The run's first step never ended; the next task began (rows from
            # before `command` was stored, so it is null).
            step("a", 1, "sample-logs", "started")
            step("a", 2, "improve-quality", "started")
            step("a", 2, "improve-quality", "ended", status="done")
            # A command left open (exit 3) and run again later in the step.
            step("b", 1, "improve-quality", "started")
            step("b", 2, "improve-quality", "started", command=True)
            step("b", 3, "improve-quality", "started", command=True)
            step("b", 3, "improve-quality", "ended", command=True, status="done")
            # A run still going: its step and its command are running.
            step("c", 1, "measure-quality", "started")
            step("c", 2, "measure-quality", "started", command=True)
        got = history_server.model_rows(d, "run: steps -> { select: workflow_run_id, seq, status; "
                                           "order_by: workflow_run_id, seq }")
        self.assertEqual([f"{r['workflow_run_id']}{r['seq']}={r['status']}" for r in got],
                         ["a1=done", "a2=done", "b1=running", "b2=done", "b3=done", "c1=running", "c2=running"])

    def test_a_command_that_failed_and_then_passed_is_retried_not_stopped(self):
        """Seen in the app: a measure that failed (exit 1) and passed when it
        was run again read as "Improve quality: stopped: its command failed
        (exit 1)" in the run's story, though the workflow went on and ended
        done."""
        import tempfile
        d = pathlib.Path(tempfile.mkdtemp())
        at = record_io.now()
        def step(wf, seq, task, event, command=False, status="", reason="", label="", run_id=""):
            record_io.write(d, "step", f"{wf}_{seq}_{event[0]}", [{
                "workflow_run_id": wf, "target": "t", "seq": seq, "task": task, "kind": record_schema.TASK_KIND[task],
                "event": event, "at": at, "status": status, "reason": reason, "command": command, "label": label,
                "run_id": run_id}])
        def command(wf, seq, status, reason="", label="", run_id=""):
            step(wf, seq, "improve-quality", "started", True, label=label, run_id=run_id)
            step(wf, seq, "improve-quality", "ended", True, status, reason, label=label, run_id=run_id)
        with contextlib.redirect_stdout(io.StringIO()):
            # r: the same command failed, then passed; the workflow ended done.
            step("r", 1, "improve-quality", "started")
            command("r", 2, "stopped", "exit 1", "Baseline, run a of check 1", "q-r-1a")
            command("r", 3, "done", "", "Baseline, run a of check 1", "q-r-1a")
            command("r", 4, "done", "", "Diagnose the failures", "q-r-1a")
            step("r", 1, "improve-quality", "ended", status="done")
            # o: an older run, which stored no label: the same measurement, run again.
            step("o", 1, "improve-quality", "started")
            command("o", 2, "stopped", "exit 2", run_id="q-o-1a")
            command("o", 3, "done", run_id="q-o-1a")
            step("o", 1, "improve-quality", "ended", status="done")
            # f: a command failed and nothing ran it again, and the workflow went on and ended done.
            step("f", 1, "improve-quality", "started")
            command("f", 2, "stopped", "exit 1", "Check the setup")
            step("f", 1, "improve-quality", "ended", status="done")
            # s: the workflow itself was ended stopped, with its reason.
            step("s", 1, "improve-quality", "started")
            command("s", 2, "stopped", "exit 1", "Check the setup")
            step("s", 1, "improve-quality", "ended", status="stopped", reason="budget_reached")
            # b: the workflow step stopped, then the same task began again and finished: done.
            step("b", 1, "improve-quality", "started")
            step("b", 1, "improve-quality", "ended", status="stopped", reason="too_few_targets")
            step("b", 2, "improve-quality", "started")
            step("b", 2, "improve-quality", "ended", status="done")
            # a: the command that passed the second time was voided, so the first still stopped.
            step("a", 1, "improve-quality", "started")
            command("a", 2, "stopped", "exit 1", "Baseline, run a of check 1", "q-a-1a")
            command("a", 3, "done", "", "Baseline, run a of check 1", "q-a-1a")
            step("a", 3, "improve-quality", "voided", True, label="Baseline, run a of check 1", run_id="q-a-1a")
            step("a", 1, "improve-quality", "ended", status="done")
        steps, kinds, timeline, attention = history_server.model_views(d, [
            "run: steps -> { select: workflow_run_id, seq, status; order_by: workflow_run_id, seq }",
            "run: kind_status -> { select: workflow_run_id, status, reason; order_by: workflow_run_id }",
            "run: timeline -> by_time + { where: workflow_run_id = 'r' and what != 'candidate' }",
            "run: attention -> { where: what = 'stopped'; select: n }"])
        self.assertEqual([f"{r['workflow_run_id']}{r['seq']}={r['status']}" for r in steps],
                         ["a1=done", "a2=stopped", "a3=voided",
                          "b1=stopped", "b2=done", "f1=done", "f2=stopped", "o1=done", "o2=retried", "o3=done",
                          "r1=done", "r2=retried", "r3=done", "r4=done",
                          "s1=stopped", "s2=stopped"])
        # A kind takes its workflow step's status: a command that failed inside a workflow that ended done is
        # not a stop, whether it was run again or not.
        self.assertEqual([f"{r['workflow_run_id']}={r['status']}:{r['reason'] or ''}" for r in kinds],
                         ["a=done:", "b=done:", "f=done:", "o=done:", "r=done:", "s=stopped:budget_reached"])
        # The timeline says which try measured, which was the first attempt, and keeps a diagnosis its own label.
        # A workflow step with no label carries its task, which the app says (words.js timelineWords).
        self.assertEqual([f"{r['label'] or r['task']}|{r['status']}" for r in sorted(timeline, key=lambda r: r["seq"])],
                         ["improve-quality|done", "Baseline, run a of check 1|retried",
                          "Baseline, run a of check 1|done", "Diagnose the failures|done"])
        self.assertEqual(record_schema.STATUS_LABEL["retried"], "failed once, then passed when it was run again")
        # Only a workflow that stopped needs a person.
        self.assertEqual([r["n"] for r in attention], [1])

    def test_two_runs_begun_in_one_second_get_two_ids(self):
        """An id of the target's first 16 characters and the minute gave two
        targets sharing those characters, or two runs in one minute, one id,
        and the keyed tables kept one run."""
        at = datetime.datetime(2026, 12, 3, 5, 42, 7)
        a, b = record.workflow_id(at), record.workflow_id(at)
        self.assertNotEqual(a, b)
        for wf in (a, b):
            self.assertRegex(wf, r"^261203054207_[0-9a-f]{6}$")
            self.assertEqual(record.run_started(wf), "2026-12-03 05:42:07")

    def test_every_source_runs_and_reads_each_stored_table_once(self):
        """Each SQL source is one statement whose parts are named once and read
        once. A source used to carry a copy of a part's SQL for every place
        that read it: a candidate's status read the answers four times. The
        static Malloy files are run through Publisher (history_malloy_test)."""
        import shutil as sh
        import subprocess
        src = history_model.sources({t: f"opt.{t}" for t in record_schema.SCHEMA})
        for name, sql in src.items():
            for t in record_schema.SCHEMA:
                # A shared table is read once for each kind of row it holds (history_model.kind_refs).
                kinds = len(re.findall(rf"\bfrom opt\.{t} where from_table = '(\w+)'", sql))
                self.assertLessEqual(len(re.findall(rf"\bfrom opt\.{t}\b", sql)) - kinds + (1 if kinds else 0),
                                     1, f"{name} reads {t} more than once")
                self.assertEqual(len(re.findall(rf"\bfrom opt\.{t} where from_table = '(\w+)'", sql)),
                                 len(set(re.findall(rf"\bfrom opt\.{t} where from_table = '(\w+)'", sql))),
                                 f"{name} reads one kind of {t} more than once")
        self.assertIn("h_answer as materialized", src["entity_needs"])
        if not sh.which("duckdb"):
            self.skipTest("no DuckDB CLI")
        d = pathlib.Path(tempfile.mkdtemp())
        empty = history_model.sources(history_server.stored(d))
        for name, sql in empty.items():
            r = subprocess.run(["duckdb", "-c", f"select count(*) from ({sql}) x"], capture_output=True, text=True)
            self.assertEqual(r.returncode, 0, f"{name}: {r.stderr[:400]}")


class RepoGuardTest(Base):
    def test_a_model_repo_that_does_not_exist_is_refused_at_begin(self):
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "../gone"\n')
        msg = self.refused("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("[model] repo", msg)
        self.assertFalse((self.out / "state.json").exists())
        (self.tmp / "here").mkdir()
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "../here"\n')
        self.assertEqual(self.R("begin", "--task", "measure-quality", "--target", TARGET)[0], 0)


class WilsonTest(unittest.TestCase):
    """The 95% Wilson score interval, against published values."""

    def test_none_passed(self):
        low, high = record.wilson(0, 10)
        self.assertEqual(low, 0.0)
        self.assertAlmostEqual(high, 0.2775, places=4)

    def test_all_passed(self):
        low, high = record.wilson(10, 10)
        self.assertAlmostEqual(low, 0.7225, places=4)
        self.assertEqual(high, 1.0)

    def test_middle(self):
        low, high = record.wilson(5, 10)
        self.assertAlmostEqual(low, 0.2366, places=4)
        self.assertAlmostEqual(high, 0.7634, places=4)
        low, high = record.wilson(6, 7)
        self.assertAlmostEqual(low, 0.4869, places=4)
        self.assertAlmostEqual(high, 0.9743, places=4)

    def test_an_answer_with_no_verdict_is_named_and_a_held_out_one_only_counted(self):
        runs = [{"label": "r1", "verdicts": {"ok": "match", "lost": None, "h": None, "cut": None, "nokey": None}}]
        self.assertEqual(
            record.unscored_words(runs, {"nokey"}, {"r1: cut"}, {"lost": "dev", "h": "holdout"}),
            "# no verdict, left out of the rate: 2 answer(s) nothing scored (r1: lost, 1 held out)")

    def test_nothing_scored_has_no_range(self):
        self.assertIsNone(record.wilson(0, 0))


class StoredTextTest(Base):
    """What the app's drill-down reads: per answer, measurement, candidate and step."""

    def test_an_answer_stores_what_the_answerer_did(self):
        def detail():
            for d in (self.work / "runs").iterdir():
                art = d / "artifacts" / "q0"
                (art / "answerer.jsonl").write_text(answer_fixtures.transcript(
                    "It is 42.\n" * 400, query="run: s -> { aggregate: total }", cost=0.2))
                (art / "judge.md").write_text(json.dumps({
                    "verdict": "match", "why": "The answer states 42,\n  as the rows do.", "confidence": 9,
                    "model_gap": ["summer, on orders", "active user, on users"]}))
        from boxes import answer_fixtures
        self.fake.after_run = detail
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        run = self.rows("opt_measurement__")[0]["run_id"]
        (a,) = [x for x in record.stored_answers(self.out, run) if x["qid"] == "q0"]
        # The whole answer, so it can be scored again from the record alone.
        self.assertEqual((a["answer_text"], a["final_query"]),
                         (("It is 42.\n" * 400).strip(), "run: s -> { aggregate: total }"))
        self.assertEqual(a["judge_reason"], "The answer states 42,\n  as the rows do.")
        self.assertEqual(a["model_gap"], "summer, on orders; active user, on users")
        item = json.loads(next(r for r in self.rows("opt_measurement_item__") if r["qid"] == "q0")["event_json"])
        self.assertEqual((item["num_turns"], item["cost_usd"]), (3, 0.2))
        (m,) = self.rows("opt_measurement__")
        self.assertEqual((m["answerer_model"], m["judge_model"], m["max_turns"]), ("sonnet", "opus", "30"))
        self.assertNotIn("cost_usd", m)  # a measurement's cost is the sum of its answers' cost_usd
        self.assertTrue(m["ended_at"])

    def test_an_answer_whose_golden_names_no_entity_is_not_checkable(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        v = json.loads(self.rows("opt_verdict__")[0]["detail_json"])
        # A case that names no entity cannot be checked: never counted as found.
        self.assertEqual(v["search"]["retrieval"], "not_checkable")

    def test_every_step_says_what_it_did(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure")
        run = f"q-{self.state()['workflow']}-1a"
        self.R("exec", "--", "EVAL", "diagnose", "--run", run, "--secret", "never stored")
        labels = [r["label"] for r in self.rows("opt_step__") if r["event"] == "started"]
        self.assertEqual(labels, ["Improve quality", "Baseline, run a of check 1", "Baseline, run b of check 1",
                                  "Candidate 1, run a of check 2", "Diagnose the failures"])
        self.assertTrue(all(r["label"] for r in self.rows("opt_step__") if r["command"] == "true"))
        diag = [r for r in self.rows("opt_step__") if r["label"] == "Diagnose the failures"]
        self.assertEqual({r["run_id"] for r in diag}, {run})
        for f in self.out.glob("opt_workflow_event__st_*.csv"):
            self.assertNotIn("never stored", f.read_text())

    def test_a_replay_stores_each_querys_band_and_text(self):
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.R("measure")
        t = sorted(self.view("timing"), key=lambda t: t["query_id"])[0]
        self.assertEqual((t["min_ms"], t["max_ms"], t["query_text"], t["times_run"]),
                         ("90.0", "120.0", "run: s -> v", "4.0"))
        self.assertEqual(self.rows("opt_step__")[1]["label"], "Replay")

    def test_a_replay_stores_the_bytes_each_row_read(self):
        """What a replayed row cost the warehouse: the bytes Publisher's timed
        call reported (queryCostBytes). A row the warehouse reported none for
        stays empty: the app says "not recorded", never zero."""
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.R("measure")
        rows = sorted(self.view("timing"), key=lambda t: t["query_id"])
        self.assertEqual([t["bytes"] for t in rows], ["5000", "10000", ""])


class StrictWriteTest(unittest.TestCase):
    def setUp(self):
        self.out = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.out, True)
        self.row = {c: None for c in record_schema.columns("target")[1:]}
        self.row.update(environment="e", target="t", revision=1)

    def write(self, row, strict=True):
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, "target", "b1", [row], strict=strict)

    def test_a_strict_write_takes_a_row_with_exactly_the_tables_columns(self):
        self.write(self.row)
        self.assertTrue((self.out / "opt_target__b1.csv").is_file())

    def test_a_strict_write_refuses_an_extra_or_a_missing_column(self):
        with self.assertRaises(SystemExit) as e:
            self.write({**self.row, "qualty": True})
        self.assertIn("Invalid target row 1 in batch b1: not a column: qualty.", str(e.exception))
        short = {k: v for k, v in self.row.items() if k != "changed_by"}
        with self.assertRaises(SystemExit) as e:
            self.write(short)
        self.assertIn("missing: changed_by", str(e.exception))
        self.assertIn("Fix: write every column of record_schema.SCHEMA['target']", str(e.exception))
        self.assertFalse(list(self.out.glob("*.csv")))

    def test_loading_this_file_does_not_change_how_another_file_s_rows_are_written(self):
        # This file refuses an unknown column in every row its own tests write. It set the switch when it
        # was loaded, for the whole process, so a test file loaded beside it had its rows refused too.
        code = ("import os, sys\n"
                f"sys.path.insert(0, {str(HERE)!r})\n"
                "import record_io\n"
                "os.environ.pop(record_io.REFUSE_UNKNOWN_COLUMNS, None)\n"
                "import record_test\n"
                "print(os.environ.get(record_io.REFUSE_UNKNOWN_COLUMNS))\n"
                "record_test.setUpModule()\n"
                "print(os.environ.get(record_io.REFUSE_UNKNOWN_COLUMNS))\n"
                "b = record_test.Base()\n"
                "b.setUp(); b.tearDown()\n"
                "print(os.environ.get(record_io.REFUSE_UNKNOWN_COLUMNS))\n"
                "record_test.tearDownModule()\n"
                "print(os.environ.get(record_io.REFUSE_UNKNOWN_COLUMNS))\n"
                "b = record_test.Base()\n"
                "b.setUp()\n"
                "print(os.environ.get(record_io.REFUSE_UNKNOWN_COLUMNS))\n"
                "b.tearDown()\n"
                "print(os.environ.get(record_io.REFUSE_UNKNOWN_COLUMNS))\n")
        r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
        # Off when loaded; on for this file's tests; still on between two of them; off after; and on for a
        # test built on Base in another file (history_malloy_test's fixtures), off again after it.
        self.assertEqual((r.returncode, r.stdout.split()), (0, ["None", "1", "1", "None", "1", "None"]), r.stderr[-800:])

    def test_a_write_that_is_not_strict_still_refuses_an_unknown_column_here(self):
        # R_REFUSE_UNKNOWN_COLUMNS is set for these tests: a column left out is null...
        self.write({"environment": "e", "target": "t", "revision": 1}, strict=False)
        # ...and a misspelt one is refused instead of dropped.
        with self.assertRaises(SystemExit) as e:
            self.write({"environment": "e", "target": "t", "revision": 2, "qualty": True}, strict=False)
        self.assertIn("not a column: qualty", str(e.exception))
        self.assertNotIn("missing", str(e.exception))

    def test_write_csv_strict_refuses_a_row_that_differs(self):
        with self.assertRaises(SystemExit):
            record_io.write_csv(self.out / "x.csv", ["a", "b"], [{"a": 1}], strict=True)
        record_io.write_csv(self.out / "x.csv", ["a", "b"], [{"a": 1, "b": 2}], strict=True)


class PricesTest(unittest.TestCase):
    def test_a_target_with_no_card_is_priced_at_list_prices_and_says_so(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "workflow", "w1", [{"workflow_run_id": "w1", "target": "carded",
                                                "price_card_at": "2026-12-01T00:00:00+00:00", "warehouse_billing": "time"}])
            record_io.write(d, "workflow", "w2", [{"workflow_run_id": "w2", "target": "uncarded"}])
        carded, uncarded = history_server.model_rows(d, "run: prices -> { select: *; order_by: target }", "boxes.malloy")
        # A card's unset price stays unknown; it is never filled from the list.
        self.assertEqual((carded["basis"], carded["warehouse_billing"], carded["usd_per_compute_hour"],
                          carded["usd_per_tib_scanned"]), ("price_card", "time", None, None))
        self.assertEqual((uncarded["basis"], uncarded["warehouse_billing"], uncarded["usd_per_tib_scanned"],
                          uncarded["min_bytes_per_query"]), ("list_price", "bytes", 6.25, 10485760))


class SchemaTest(unittest.TestCase):
    def test_no_forbidden_column(self):
        for t, (_, cols) in record_schema.SCHEMA.items():
            if t not in record_schema.SET_TABLES:
                self.assertFalse({c for c, _, _ in cols} & FORBIDDEN, t)
        self.assertTrue(set(record_schema.SET_TABLES) <= set(record_schema.SCHEMA))

    def test_every_stored_text_column_is_declared_with_a_limit(self):
        """A run's table may hold free text only in a column STORED_TEXT names."""
        text = {"final_query", "answer_text", "judge_reason", "query_text", "title", "summary", "label"}
        # Each kind of a shared table by its own name (record_schema.ROW_KINDS): STORED_TEXT names the writer's kind.
        tables = {**{t: v for t, v in record_schema.SCHEMA.items() if t not in record_schema.MERGED_INTO.values()}, **record_schema.ROW_KINDS}
        have = {(t, c) for t, (_, cols) in tables.items() if t not in record_schema.SET_TABLES
                for c, _, _ in cols if c in text and (t, c) != ("log_sample", "label")}
        # A person's reason for an override is free text too (its name is a code elsewhere).
        self.assertEqual(have | {("answer_override", "reason"), ("build", "error"), ("tool_call", "arguments"),
                                ("tool_call", "error"), ("search_target", "search_text"),
                                ("search_candidate", "target_text"),
                                ("host_build_unit", "message"), ("host_build", "error"),
                                ("decision", "explanation"), ("decision", "detail"), ("candidate", "why"),
                                ("workflow", "caveat"),
                                ("candidate", "attested_source"), ("candidate", "overfit_why"),
                                ("workflow", "skip_reason"), ("candidate_event", "reason"),
                                ("step", "why"), ("measurement_void", "why"), ("query_run", "query"),
                                ("query_run", "error")},
                         set(record_text.STORED_TEXT))
        # A judge's reason is stored whole: a long one is not cut at a few lines.
        self.assertEqual(record_text.clip("tool_call", "error", "x" * 999), "x" * 999)
        self.assertEqual(record_text.clip("tool_call", "error", "x" * 9999)[-len(record_text.CUT):], record_text.CUT)
        self.assertEqual(len(record_text.clip("tool_call", "error", "x" * 9999)), 4000)
        self.assertIsNone(record_text.clip("tool_call", "error", ""))

    def test_no_column_is_value_indexed(self):
        """No question or golden text goes to a value index."""
        model = history_model.model_text("local")
        self.assertNotIn("#(index", model)
        app = (HERE.parent / "templates" / "history-package" / "public" / "app.js").read_text()
        self.assertNotIn("run: goldens", app)  # the app never queries the golden source

    def test_every_row_has_workflow_and_target_and_keys_are_columns(self):
        for t, (keys, cols) in record_schema.SCHEMA.items():
            names = {c for c, _, _ in cols}
            self.assertTrue({"workflow_run_id", "target"} <= names, t)
            self.assertTrue(set(keys) <= names, t)

    def app_views(self, filtered: bool = False) -> set[tuple[str, str]]:
        """The views the app runs whole, or (`filtered`) only filtered to one
        run, measurement, answer, question, candidate or query."""
        app = (HERE.parent / "templates" / "history-package" / "public" / "app.js").read_text()
        if filtered:
            return set(re.findall(r"one\('(\w+)', '(\w+)',", app))
        return {(m[0] or m[2], m[1] or m[3]) for m in re.findall(r"'run: (\w+) -> (\w+)'|all\('(\w+)', '(\w+)'\)", app)}

    def test_every_app_query_is_scoped_to_one_target_but_the_picker(self):
        """The model holds every target's history: a query the app sends
        whole would show another target's rows."""
        app = (HERE.parent / "templates" / "history-package" / "public" / "app.js").read_text()
        self.assertEqual(set(re.findall(r"'run: (\w+) -> (\w+)'", app)), {("targets", "picker")})
        self.assertIn("const all = (source, view) => `run: ${source} -> ${view} ${scope()}`", app)
        self.assertIn("const one = (source, view, field, id) => `run: ${source} -> ${view} ${scope(", app)

    def model(self, form: str = "local") -> str:
        """The whole model's text: history.malloy, then the template's static files it imports."""
        return "\n".join([history_model.build(form), *(
            (history_model.PACKAGE_TEMPLATE / n).read_text() for n in history_model.STATIC_MODELS)])

    def test_the_app_views_exist(self):
        model = self.model()
        views = self.app_views() | self.app_views(filtered=True)
        self.assertIn(("answers", "one"), views)
        self.assertIn(("timeline", "by_time"), views)
        self.assertIn(("questions", "by_question"), views)
        for source, view in views:
            body = model.split(f"source: {source} is", 1)[1].split("\nsource:", 1)[0]
            self.assertIn(f"view: {view} is", body, f"{source} -> {view}")

    def test_the_app_build_runs_every_page_view(self):
        """The build's step that runs each view the page runs names them all."""
        doc = (HERE.parent / "workflows" / "build-history-app.md").read_text()
        named = set(re.findall(r"`(\w+) ->\s+(\w+)`", doc))
        self.assertEqual(self.app_views() - named, set())
        self.assertTrue(self.app_views(filtered=True))

    def test_the_app_shows_a_key_in_one_place(self):
        """The app shows goldens to the person: `-opt` is readable by
        modelers only. One view returns a golden's value and its derivation
        queries, `golden_history -> revisions`, which a question's page and an
        answer's page run filtered to one question. No list the app loads
        whole carries one, so a golden is never fetched for a page that does
        not show it."""
        model = self.model()
        key_cols = ("value_json", "canonical_query", "verify_query", "golden_json", "record_json", "agreement_note")
        shows = set()
        for source, view in self.app_views() | self.app_views(filtered=True):
            body = self.view_body(model, source, view)
            if any(col in body for col in key_cols):
                shows.add((source, view))
        self.assertEqual(shows, {("golden_history", "revisions")})
        self.assertNotIn(("golden_history", "revisions"), self.app_views())  # only ever filtered to one question
        body = self.view_body(model, "golden_history", "revisions")
        for col in ("value_json", "canonical_query", "verify_query", "record_json"):
            self.assertIn(col, body)

    def test_no_sql_says_the_word_a_managed_database_refuses(self):
        """Publisher refuses raw SQL on a managed database that holds the word
        "query" anywhere, a comment or a string included, and the whole model
        then fails to load. Column names such as query_id are fine."""
        model = history_model.build("hosted")
        for block in re.findall(r'sql\("""(.*?)"""\)', model, flags=re.S):
            self.assertIsNone(re.search(r"\bquery\b", block, flags=re.I), re.search(r".{0,60}\bquery\b.{0,20}", block, flags=re.I | re.S))

    def view_body(self, model: str, source: str, view: str) -> str:
        body = model.split(f"source: {source} is", 1)[1].split("\nsource:", 1)[0]
        return body.split(f"view: {view} is", 1)[1].split("\n  view:", 1)[0]

    def test_the_app_shows_what_a_hosted_quality_run_records(self):
        model = history_model.model_text("local")
        detail = self.view_body(model, "workflows", "run_detail")
        row = self.view_body(model, "workflows", "run_row")
        # A rerun is told from a run of the set; flips are counted by class.
        self.assertIn("measurements.rerun", detail)
        self.assertIn("nest: flip_classes", detail)
        self.assertIn("check_splits.low, check_splits.high", detail)
        # Which kept candidate each one was built on, in the runs table too.
        self.assertIn("candidates.base_candidate_id", row)
        self.assertIn("base_candidate_id", self.view_body(model, "candidates", "candidate_row"))
        # An improve run's baseline check, shown even when it is INVALID.
        for m in ("baseline_low", "baseline_high", "baseline_out_of", "baseline_valid", "baseline_checks"):
            self.assertIn(m, row)
        # The run's numbers are stored on its workflow row (loop_rules.run_numbers), and the runs table joins
        # the source that reads them.
        from boxes import facts as fact_columns
        self.assertIn("baseline_valid", [c for c, *_ in fact_columns.COLUMNS["workflow"]])
        self.assertIn("join_one: facts is run_facts on facts.workflow_run_id = workflow_run_id", model)
        self.assertIn("group_by: workflow_run_id, check_n, cause, owner",
                      self.view_body(model, "flips", "by_class"))
        # Decide's three results are statuses, with their words, which the app says from rules.json (R5).
        rules = json.loads((HERE.parent / "templates" / "history-package" / "public" / "rules.json").read_text())
        self.assertEqual(rules["status_words"]["dropped"], "tried, not kept")

    def test_the_app_appends_nested_nodes_not_their_text(self):
        """A list of links in one cell printed each link's full URL: h() must flatten fully."""
        app = (HERE.parent / "templates" / "history-package" / "public" / "app.js").read_text()
        self.assertIn("kids.flat(Infinity)", app)
        self.assertNotIn("innerHTML =", app)  # DOM calls only: a model value is always text

    def test_every_task_name_is_known(self):
        tasks = {f.stem for f in (HERE.parent / "workflows").glob("*.md")} - {"concepts"}
        self.assertEqual(tasks, set(record_schema.TASK_KIND) | set(record.CHAINS))
        for chain, parts in record.CHAINS.items():
            # A chain is recorded as its tasks: each is one, and each after the
            # first stays in the first one's workflow run.
            self.assertNotIn(chain, record_schema.TASK_KIND)
            self.assertTrue(set(parts) <= set(record_schema.TASK_KIND))
            self.assertTrue(set(parts[1:]) <= set(record.LEADS_INTO.get(parts[0], ())))
        tasks |= {f.stem for f in (HERE.parent / "workflows").glob("*.md")} - {"concepts"}
        tasks -= set(record.CHAINS)
        self.assertEqual(tasks - set(record_schema.TASK_KIND), set())
        self.assertTrue(set(record_schema.TASK_KIND.values()) <= set(record_schema.KINDS))
        self.assertEqual(set(record.TASK_CODE), set(record_schema.TASK_KIND))

    def test_unknown_value_is_refused(self):
        with self.assertRaises(SystemExit) as e:
            record_io.check_row("candidate_event", {"candidate_id": "c", "event": "drafted"})
        self.assertIn("Invalid candidate_event.event", str(e.exception))

    def test_eval_word_sources_the_env_file(self):
        argv = record.expand(["EVAL", "diagnose", "--set", "/tmp/set"], pathlib.Path("/tmp/eval-env.sh"))
        self.assertEqual(argv[:2], ["sh", "-c"])
        self.assertIn(". /tmp/eval-env.sh", argv[2])
        self.assertIn("eval.py diagnose --set /tmp/set", argv[2])
        self.assertEqual(record.expand(["true"], pathlib.Path("/x")), ["true"])


class HistoryAppTest(unittest.TestCase):
    """history_model.py --package: the model, the page, the run page and the next version, in one call."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.copy = self.tmp / f"{TARGET}-opt"
        self.copy.mkdir()

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def build(self, *extra):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            history_model.main(["--record", "hosted", "--target", TARGET, "--package", str(self.copy), *extra])
        return out.getvalue()

    def version(self):
        return json.loads((self.copy / "publisher.json").read_text())["version"]

    def test_every_rebuild_is_a_new_version(self):
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt", "version": "0.1.0",
                                                              "description": "kept"}))
        self.assertIn("version 0.1.1", self.build("--run", "w_1"))
        self.build("--run", "w_2")
        meta = json.loads((self.copy / "publisher.json").read_text())
        self.assertEqual((meta["version"], meta["description"]), ("0.1.2", "kept"))

    def test_a_new_copy_starts_at_0_1_0(self):
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        self.build("--new-package")
        self.assertEqual(self.version(), "0.1.0")

    def test_a_copy_with_no_version_goes_above_the_highest_published(self):
        """Seen on a run: the draft's publisher.json named no version, so the
        rebuild printed 0.1.0 while 0.1.2 was already published."""
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        with self.assertRaises(SystemExit) as e:
            self.build()
        self.assertIn("--published-version", str(e.exception))
        self.assertIn("version 0.1.3", self.build("--published-version", "0.1.2"))
        # The copy's own version counts too: the higher of the two is bumped.
        (self.copy / "publisher.json").write_text(json.dumps({"name": "x", "version": "0.2.0"}))
        self.assertIn("version 0.2.1", self.build("--published-version", "0.1.2"))

    def test_the_highest_published_version_is_read_past_latest(self):
        import urllib.error
        from unittest import mock
        sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
        import publisher_rest
        held = {"": {"versionId": "0.1.0"}, "?versionId=0.1.1": {}, "?versionId=0.1.2": {}}

        def get_json(base, path):
            q = path[path.index("?"):] if "?" in path else ""
            if q not in held:
                raise urllib.error.HTTPError(path, 404, "nf", {}, io.BytesIO(b"{}"))
            return held[q]
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        with mock.patch.object(publisher_rest, "get_json", get_json):
            out = self.build("--publisher", "https://d", "--environment", "demo")
        self.assertIn("highest published 0.1.2", out)
        self.assertEqual(self.version(), "0.1.3")
        # A package never published (latest is 404) starts at 0.1.0.
        held.clear()
        (self.copy / "publisher.json").write_text(json.dumps({"name": f"{TARGET}-opt"}))
        with mock.patch.object(publisher_rest, "get_json", get_json):
            self.build("--publisher", "https://d", "--environment", "demo")
        self.assertEqual(self.version(), "0.1.0")

    def test_the_record_form_follows_the_sets_storage_and_is_said(self):
        d = self.tmp / "set"
        d.mkdir()
        (self.copy / "publisher.json").write_text(json.dumps({"name": "x", "version": "0.1.2"}))
        (d / "eval.toml").write_text('[storage]\nkind = "command"\nappend = "x {parquet}"\n')
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            history_model.main(["--package", str(self.copy), "--set", str(d)])
        self.assertIn("record.malloy: the hosted record", out.getvalue())
        self.assertEqual((self.copy / "record.malloy").read_text(), record_schema.RECORD_FILES["hosted"].read_text())
        for n in history_model.STATIC_MODELS:
            self.assertEqual((self.copy / n).read_text(), (history_model.PACKAGE_TEMPLATE / n).read_text())
        # No set and no --record: which record is not known.
        with self.assertRaises(SystemExit) as e, contextlib.redirect_stdout(io.StringIO()):
            history_model.main(["--package", str(self.copy)])
        self.assertIn("--record local", str(e.exception))

    def test_the_app_is_one_page_that_names_the_run_it_was_built_after(self):
        """A console lists every .html file under public/ as a data app, so a
        second page for the run showed as a second app. The one page names the
        run, and the Runs page links to it first."""
        out = self.build("--run", "ev_registrations_2026_20261202_0710", "--new-package")
        self.assertIn("page index.html#/run/ev_registrations_2026_20261202_0710", out)
        self.assertTrue((self.copy / "history.malloy").is_file())
        index = (self.copy / "public" / "index.html").read_text()
        template = (HERE.parent / "templates" / "history-package" / "public" / "index.html").read_text()
        # It names the target too, so the app shows whose history it is before it asks the model anything.
        self.assertEqual(index, template.replace(
            '<html lang="en">',
            f'<html lang="en" data-run="ev_registrations_2026_20261202_0710" data-target="{TARGET}">'))
        self.assertEqual(sorted(f.name for f in (self.copy / "public").rglob("*.html")), ["index.html"])
        app = (self.copy / "public" / "app.js").read_text()
        self.assertIn("dataset.run", app)
        self.assertIn("dataset.target", app)

    def test_only_a_recording_says_so(self):
        """A recording kept to read carries a banner on every page, dated from
        its rows; a live install never does."""
        self.build("--new-package")
        self.assertNotIn("data-recording", (self.copy / "public" / "index.html").read_text())
        self.build("--recording")
        self.assertIn(' data-recording="yes">', (self.copy / "public" / "index.html").read_text())
        self.assertIn("dataset.recording", (self.copy / "public" / "app.js").read_text())
        self.build()
        self.assertNotIn("data-recording", (self.copy / "public" / "index.html").read_text())

    def test_the_app_is_whole_in_the_copy(self):
        """The page, its own script, words and styles, and the data app kit it
        imports: a page whose kit is missing loads blank."""
        self.build("--new-package")
        public = self.copy / "public"
        for f in ("index.html", "app.js", "app.css", "words.js", "guide.js", "kit/kit.js", "kit/kit.css", "kit/themes.css",
                  "kit/vendor/d3.min.js"):
            self.assertTrue((public / f).is_file(), f)
        self.assertFalse((public / "words.test.mjs").exists())
        html = (public / "index.html").read_text()
        for ref in re.findall(r'(?:href|src)="\./([^"]+)"', html):
            self.assertTrue((public / ref).is_file(), ref)
        # A package draft refuses binary files: the kit holds none.
        for f in public.rglob("*"):
            if f.is_file():
                f.read_text()

    def test_an_older_versions_run_page_is_removed(self):
        self.build("--new-package")
        (self.copy / "public" / "run.html").write_text("<html data-run='w_0'>")  # what 0.0.32 wrote
        self.assertIn("page index.html#/run/w_1", self.build("--run", "w_1"))
        self.assertFalse((self.copy / "public" / "run.html").exists())
        # Built again with no run, the page names none.
        self.assertIn("page index.html\n", self.build() + "\n")
        self.assertNotIn("data-run", (self.copy / "public" / "index.html").read_text())

    def test_a_run_id_that_is_not_an_id_is_refused_before_writing(self):
        with self.assertRaises(SystemExit) as e:
            self.build("--run", '"><script>')
        self.assertIn("Invalid --run", str(e.exception))
        self.assertFalse((self.copy / "history.malloy").exists())


# Words retired by the cleanup. Spelled in pieces so this file passes its own check.
OLD_WORDS = ["sp" + "eed", "fla" + "ke", "change" + "_id", "optimize" + "_quality"]
# Host-specific names that never appear under skills/.
HOST_WORDS = ["agent " + "computer", "create_database" + "_table", "load_database" + "_table",
              "stage" + "_work", "cred" + "ible", "cred" + " add", "cred" + " token",
              "ms2data/" + "service"]
TEXT_SUFFIXES = {".py", ".md", ".json", ".jsonl", ".js", ".html", ".css", ".malloy", ".toml", ".txt",
                 ".sh", ".yaml", ".yml", ".csv"}
# Named on purpose: a test that parses a hosted client's real tool names,
# one that asserts the word is absent, and a public samples repository.
HOST_WORD_EXEMPT = {"eval-loop/scripts/agent_harness_test.py", "eval-loop/scripts/platform_target_test.py",
                    "eval-answer/reference/coverage-limits.md"}
# The files the optimize workflows added under skills/eval-loop. Older files
# still use some of the old words.
OWNED = ["record.py", "record_io.py", "record_schema.py", "record_text.py", "refusals.py", "record_test.py",
         "history_model.py", "flip_triage.py", "sample_logs.py", "sample_logs_test.py",
         "derive_keys.py", "derive_keys_test.py", "logs_rows.py", "set_store.py",
         "set_store_test.py", "pull_set.py", "pull_set_test.py", "truth_query.py"]


class VocabularyTest(unittest.TestCase):
    def owned_files(self):
        files = [HERE / f for f in OWNED]
        files += sorted((HERE.parent / "templates" / "history-package" / "public").glob("*"))
        files += sorted(p for p in (PKG / "skill_sets").rglob("*") if p.is_file() and p.suffix != ".md")
        return files

    def test_no_retired_word_in_code(self):
        for f in self.owned_files():
            text = f.read_text().lower()
            for w in OLD_WORDS:
                self.assertFalse(w in text, f"{f.relative_to(PKG)} says {w!r}")

    def test_no_host_name_under_skills(self):
        # Every text file of the eval skills, and the materialization
        # references the optimize loop added. The copyright line names the
        # company and is not a host reference.
        skills = PKG / "skills"
        files = [f for d in sorted(skills.glob("eval-*")) for f in sorted(d.rglob("*"))
                 if f.is_file() and f.suffix in TEXT_SUFFIXES and "__pycache__" not in f.parts]
        files += [skills / "malloy-materialization" / "reference" / n
                  for n in ("estimating.md", "tuning.md", "workload.md")]
        for f in files:
            if f.relative_to(skills).as_posix() in HOST_WORD_EXEMPT:
                continue
            text = "\n".join(l for l in f.read_text().lower().splitlines() if "copyright" not in l)
            for w in HOST_WORDS:
                self.assertFalse(w in text, f"{f.relative_to(PKG)} says {w!r}")

    def test_no_doc_puts_a_flag_before_the_verb(self):
        # record.py takes its verb first: `record.py --set S set-rows` fails
        # with "invalid choice". A doc that defines R that way breaks every
        # command a reader builds from it.
        docs = sorted((HERE.parent).rglob("*.md"))
        for f in docs:
            for n, line in enumerate(f.read_text().splitlines(), 1):
                self.assertNotRegex(line, r"record\.py --(set|out|workdir|env-file)\b",
                                    f"{f.relative_to(PKG)}:{n} puts a flag before record.py's verb")

    def test_every_R_verb_in_markdown_exists(self):
        verbs = set(record.VERBS)
        docs = [*(PKG / "workflows").rglob("*.md"), *(PKG / "skill_sets").rglob("*.md"),
                *(HERE.parent / "workflows").glob("*.md")]
        unknown = set()
        for f in docs:
            for m in re.finditer(r"`R ([a-z][a-z-]*)", f.read_text()):
                if m[1] not in verbs:
                    unknown.add(f"{f.relative_to(PKG)}: R {m[1]}")
        self.assertEqual(unknown, set())


class FlipDefinition(unittest.TestCase):
    """A flip is pass <-> fail only; needs_human and a missing verdict are not flips."""

    def test_flips(self):
        import record

        def item(a, b):
            side = {"match": (1, 1, 0), "no_match": (1, 0, 1), "needs_human": (1, 0, 0), None: (0, 0, 0)}
            (ta, pa, fa), (tb, pb, fb) = side[a], side[b]
            return {"base_tries": ta, "base_passes": pa, "base_fails": fa,
                    "candidate_tries": tb, "candidate_passes": pb, "candidate_fails": fb}
        self.assertTrue(record.flipped(item("match", "no_match")))
        self.assertTrue(record.flipped(item("no_match", "match")))
        self.assertFalse(record.flipped(item("match", "needs_human")))
        self.assertFalse(record.flipped(item("needs_human", "no_match")))
        self.assertFalse(record.flipped(item("match", None)))
        self.assertFalse(record.flipped(item("match", "match")))


class JudgeCheckTest(Base):
    """R judge-check: once per set version, counts only."""

    def fake_check(self, words, env_file, capture=False):
        if words[:2] == ["SCRIPT", "check_judge.py"]:
            out = pathlib.Path(words[words.index("--out") + 1])
            self.checked.append(words[words.index("--from-run") + 1])
            out.write_text(json.dumps({"judgeModel": "sonnet", "repeat": 3, "sampled": 10, "sure": 8,
                                       "sureChanged": 1, "changed": 2, "unstable": 1}))
            return 0, ""
        return self.fake(words, env_file, capture)

    def test_a_quality_candidate_waits_for_the_judge_check(self):
        record.judge_check_refusal = self._jcr
        self.baseline()
        self.assertIn("no judge check", self.refused("candidate", "--targets", "q1", "--title", "t"))
        self.judged(unstable=2, sampled=10)       # 20% mixed: the rubrics first
        self.assertIn("mixed verdicts on 2 of 10 answers",
                      self.refused("candidate", "--targets", "q1", "--title", "t"))
        self.judged(unstable=1, sampled=10)       # after the rubric fix, judged again
        rc, _ = self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertEqual(rc, 0, self.err)

    def test_the_judge_check_gates_open_with_a_reason(self):
        record.judge_check_refusal = self._jcr
        self.baseline()
        why = "No judge model is reachable today; the targets fail the same way on every try."
        self.assertEqual(self.R("candidate", "--targets", "q1", "--title", "t", "--why", why)[0], 0, self.err)
        self.assertIn("no judge check", self.err)
        (row,) = self.rows("opt_candidate__")
        self.assertEqual((row["gates"], row["why"]), ("no_judge_check", why))

    def test_the_judge_check_and_the_repair_limit_never_lock_a_run(self):
        """On 25 questions, 5 with mixed verdicts (20%), two repairs leave 3
        (12%): still over the limit, with the repair limit reached. Before
        --why, no candidate could ever open. Either gate now opens with a
        reason, and the mixed questions are left out of the targets."""
        qids = [f"q{i}" for i in range(25)]
        self.fake.qids, self.fake.default = qids, {q: "match" for q in qids}
        cases = [{"qid": q, "question": f"question {q}", "split": "dev", "goldenRevision": 1,
                  "golden": {"kind": "scalar", "status": "verified", "value": {"n": 1}, "rubric": "old"}}
                 for q in qids]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        record.judge_check_refusal = self._jcr
        self.baseline()
        self.judged(unstable=5, sampled=25, mixed=["q1", "q2", "q3", "q4", "q5"])
        g = self.tmp / "g.json"
        g.write_text(json.dumps({"kind": "scalar", "value": {"n": 1}, "rubric": "new"}))
        repair = ["--golden", str(g), "--reason", RepairTest.REASON, "--reading", "net revenue, labelled",
                  "--still-wrong", "none", "--needs-unchanged"]
        for q in ("q1", "q2"):
            self.assertEqual(self.R("repair", "--qid", q, *repair)[0], 0, self.err)
        self.judged(unstable=3, sampled=25, mixed=["q3", "q4", "q5"])  # R judge-check --again
        # The lock: each gate's own fix is the other gate.
        self.assertIn("mixed verdicts on 3 of 25", self.refused("candidate", "--targets", "q3,q6", "--title", "t"))
        self.assertIn("already repaired 2 keys", self.refused("repair", "--qid", "q3", *repair))
        # Way out 1: a third repair, with a reason.
        why = "Five rubrics share the same wrong reading; two repairs cannot bring the check under 10%."
        self.assertEqual(self.R("repair", "--qid", "q3", *repair, "--why", why)[0], 0, self.err)
        # Way out 2: the candidate, with a reason; the mixed targets are left out.
        why = "The remaining mixed rubrics are held for a person; q6 fails the same way on every try."
        rc, _ = self.R("candidate", "--targets", "q3,q6", "--title", "t", "--why", why)
        self.assertEqual(rc, 0, self.err)
        self.assertIn("q3, q4, q5", self.err)
        self.assertIn("q3 is left out of the targets", self.err)
        self.assertEqual(self.state()["candidates"]["1"]["targets"], ["q6"])
        (row,) = self.rows("opt_candidate__")
        self.assertEqual((row["gates"], row["why"]), ("judge_mixed", why))

    def test_once_per_set_version(self):
        self.checked = []
        record.call = self.fake_check
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        label = self.state()["last_quality_run"]
        self.R("judge-check")
        rows = self.rows("opt_judge_check__")
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["run_id"], rows[0]["sure"], rows[0]["sure_changed"]), (label, "8", "1"))
        self.assertTrue(self.checked[0].endswith(label))
        # The same set version again: nothing runs.
        self.R("judge-check")
        self.assertEqual(len(self.checked), 1)
        self.R("judge-check", "--again")
        self.assertEqual(len(self.checked), 2)

    def test_its_spend_counts_toward_the_run(self):
        self.checked = []

        def costed(words, env_file, capture=False):
            rc, out = self.fake_check(words, env_file, capture)
            if words[:2] == ["SCRIPT", "check_judge.py"]:
                out_ = pathlib.Path(words[words.index("--out") + 1])
                out_.write_text(json.dumps({**json.loads(out_.read_text()), "costUsd": 1.25}))
            return rc, out
        record.call = costed
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                        "--workdir", str(self.work)])
        before = record.spent_usd(a, record.State.load(self.out))
        self.R("judge-check")
        self.assertAlmostEqual(record.spent_usd(a, record.State.load(self.out)) - before, 1.25)
        # It is a row of the run, so a resume still counts it and the budget does not undercount.
        (row,) = self.rows("opt_spend__")
        self.assertEqual((row["what"], row["usd"]), ("judge_check", "1.25"))
        spent = record.spent_usd(a, record.State.load(self.out))
        self.resume()
        self.assertAlmostEqual(record.spent_usd(a, record.State.load(self.out)), spent)

    def test_a_runs_budget_and_what_it_spent_survive_a_resume(self):
        self.checked = []

        def costed(words, env_file, capture=False):
            rc, out = self.fake_check(words, env_file, capture)
            if words[:2] == ["SCRIPT", "check_judge.py"]:
                out_ = pathlib.Path(words[words.index("--out") + 1])
                out_.write_text(json.dumps({**json.loads(out_.read_text()), "costUsd": 2.0}))
            return rc, out
        record.call = costed
        self.R("begin", "--task", "improve-quality", "--target", TARGET, "--budget-usd", "3")
        (wf,) = self.rows("opt_workflow__")
        self.assertEqual((self.state()["budget_usd"], wf["budget_usd"]), (3.0, "3.0"))
        self.R("measure"), self.R("measure"), self.R("check"), self.R("judge-check")
        self.resume()
        st = self.state()
        self.assertEqual((st["budget_usd"], st["extra_usd"]), (3.0, 2.0))
        # $2 of $3 is spent: a check of ten answers at the default cost would pass the budget.
        self.R("candidate", "--targets", "q1", "--title", "t")
        said = self.refused("measure")
        self.assertIn("the run's budget has $1.00 left", said)
        self.assertTrue(said.endswith("Reason code: budget_reached"), said[-60:])

    def test_its_cost_cap_is_passed_on_and_a_capped_check_is_charged_and_refused(self):
        seen = []

        def capped(words, env_file, capture=False):
            if words[:2] != ["SCRIPT", "check_judge.py"]:
                return self.fake(words, env_file, capture)
            seen.append(words)
            pathlib.Path(words[words.index("--out") + 1]).write_text(json.dumps(
                {"costUsd": 0.6, "maxCostUsd": 0.5, "notJudged": ["q3"], "sampled": 1}))
            return 1, ""
        record.call = capped
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set),
                                        "--workdir", str(self.work)])
        before = record.spent_usd(a, record.State.load(self.out))
        msg = self.refused("judge-check", "--max-cost-usd", "0.5")
        self.assertEqual(seen[0][-2:], ["--max-cost-usd", "0.5"])
        self.assertIn("the judge check stopped at its cost cap ($0.60 spent, --max-cost-usd 0.5): 1 answer(s) "
                      "not judged again (q3), so nothing is stored.", msg)
        self.assertIn("Fix: R judge-check --again --max-cost-usd <a larger cap>", msg)
        self.assertAlmostEqual(record.spent_usd(a, record.State.load(self.out)) - before, 0.6)
        self.assertEqual(self.rows("opt_judge_check__"), [])
        # A held-out answer it left is counted.
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "split": "holdout" if q == "q3" else "dev"}) + "\n" for q in QIDS))
        self.assertIn("not judged again (1 held out), so", self.refused("judge-check", "--max-cost-usd", "0.5"))

    def test_a_held_out_mixed_verdict_is_counted_and_never_named(self):
        """The judge disagreeing with itself on a held-out answer says how that question was answered."""
        (self.set / "cases.jsonl").write_text("".join(
            json.dumps({"qid": q, "split": "holdout" if q == "q9" else "dev"}) + "\n" for q in QIDS))
        self.checked = []

        def mixed(words, env_file, capture=False):
            rc, out = self.fake_check(words, env_file, capture)
            if words[:2] == ["SCRIPT", "check_judge.py"]:
                p = pathlib.Path(words[words.index("--out") + 1])
                p.write_text(json.dumps({**json.loads(p.read_text()), "unstable": 2, "rows": [
                    {"qid": q, "mixed": True} for q in ("q2", "q9")]}))
            return rc, out
        record.call = mixed
        record.judge_check_refusal = self._jcr
        self.baseline()
        self.R("judge-check")
        self.assertIn("# mixed verdicts: q2, 1 held out.", self.err)
        self.assertNotIn("q9", self.err)
        said = self.refused("candidate", "--targets", "q1", "--title", "t")
        self.assertIn("(q2, 1 held out)", said)
        self.assertNotIn("q9", said)

    def test_refused_before_any_quality_run(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.refused("judge-check")

    def test_it_refuses_before_spending_when_its_estimate_passes_the_cap(self):
        import check_judge
        from unittest import mock
        seen = []
        record.call = lambda words, env_file, capture=False: seen.append(words) or self.fake(words, env_file, capture)
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        seen.clear()
        with mock.patch.object(check_judge, "sample_answers", lambda run, n: [{}] * 15), \
                mock.patch.object(check_judge, "estimate", lambda run, n, k: (4.01, 6.03)):
            msg = self.refused("judge-check", "--max-cost-usd", "2")
        self.assertIn("the judge check expects about $4.01 for 15 answer(s), past its cost cap $2", msg)
        self.assertIn("Fix: R judge-check --sample 7 or R judge-check --max-cost-usd 7", msg)
        self.assertEqual([w for w in seen if w[:2] == ["SCRIPT", "check_judge.py"]], [])

    def earlier_check(self, store: pathlib.Path, judge_version: str, unstable: int = 0) -> None:
        """A judge check an earlier workflow run of this set stored in local storage."""
        src = self.tmp / f"earlier-{judge_version.replace('/', '-')}"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(src, "judge_check", "earlier", [{
                "workflow_run_id": "261201000000_aaaaaa", "target": TARGET, "run_id": "q-261201000000_aaaaaa-1a",
                "set_sha": self.set_sha(), "judge_version": judge_version, "at": "2026-12-01T00:00:00+00:00",
                "judge_model": "opus", "repeat": 2, "sampled": 5, "sure": 5, "sure_changed": 0, "changed": 0,
                "unstable": unstable}])
        record.local_load(store, [src / f"{record_io.table_name('judge_check', 'earlier')}.csv"])

    def test_a_later_run_of_the_set_with_the_same_judge_and_goldens_reuses_the_judge_check(self):
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        record.judge_check_refusal = self._jcr
        store = self.tmp / "store"
        (self.set / "eval.toml").write_text(f'[storage]\nkind = "local"\ndir = "{store}"\n')
        # With an eval.toml R checks the servers it names: none runs here.
        for name, fn in (("watch_guard", lambda a: None), ("served_guards", lambda a, st, role: None),
                         ("wait_for_index", lambda a, st: None)):
            patcher = mock.patch.object(record, name, fn)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.baseline()
        # Another judge's check does not count for this one.
        self.earlier_check(store, "sonnet/9/caf2e62eecca")
        self.assertIn("no judge check", self.refused("candidate", "--targets", "q1", "--title", "t"))
        # The same judge and the same goldens: the earlier run's check holds, and R show says whose it is.
        self.earlier_check(store, self.judge_version())
        rc, _ = self.R("candidate", "--targets", "q1", "--title", "t")
        self.assertEqual(rc, 0, self.err)
        shown = self.R("show")[1]
        self.assertIn("judge check: relied on the one workflow run 261201000000_aaaaaa stored "
                      "(q-261201000000_aaaaaa-1a, 2026-12-01): 0 of 5 answers split", shown)
        # R judge-check itself says so and spends nothing.
        self.checked = []
        record.call = self.fake_check
        self.R("judge-check")
        self.assertEqual(self.checked, [])
        self.assertIn("261201000000_aaaaaa", self.err)

    def test_the_default_judge_check_is_a_sample_of_about_a_dollar_and_says_its_estimate(self):
        self.checked = []
        seen = []

        def recorded(words, env_file, capture=False):
            seen.append(words)
            return self.fake_check(words, env_file, capture)
        record.call = recorded
        import check_judge
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        with mock.patch.object(check_judge, "sample_answers", lambda run, n: [{}] * min(n, 10)):
            self.R("judge-check")
        words = next(w for w in seen if w[:2] == ["SCRIPT", "check_judge.py"])
        # No judge cost recorded: each judgement priced as one answer, $0.25; two judgements an answer.
        sample = record.measure_rules.judge_check_sample(None, 2, 10)
        self.assertEqual((words[words.index("--sample") + 1], words[words.index("--repeat") + 1]),
                         (str(sample), "2"))
        self.assertEqual(sample, 2)
        self.assertIn("# the judge check: 2 of 10 answers, each judged 2 times: about $1.00", self.err)
        self.assertEqual(self.rows("opt_judge_check__")[0]["judge_version"], self.judge_version_of_last())

    def judge_version_of_last(self):
        label = self.state()["last_quality_run"]
        return record.judge_version_of(json.loads((self.work / "runs" / label / "run.json").read_text()))

    def test_going_past_a_missing_judge_check_is_asked_once(self):
        record.judge_check_refusal = self._jcr
        self.baseline()
        why = "No judge model is reachable today; the targets fail the same way on every try."
        self.assertEqual(self.R("candidate", "--targets", "q1", "--title", "t", "--why", why)[0], 0, self.err)
        self.R("reject", "--reason", "other")
        rc, _ = self.R("candidate", "--targets", "q1", "--title", "t2")
        self.assertEqual(rc, 0, self.err)
        self.assertIn("an earlier candidate of this workflow run went past it with a reason", self.err)


class WrapperTest(unittest.TestCase):
    """scripts/R: record.py with --set and --out from R_SET and R_OUT, the
    verb first. Run against a stub record.py that prints what it got."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        shutil.copy(HERE / "R", self.tmp / "R")
        (self.tmp / "record.py").write_text("import json, sys\nprint(json.dumps(sys.argv[1:]))\n")

    def run_r(self, *args, **env):
        base = {k: v for k, v in os.environ.items() if k not in ("R_SET", "R_OUT")}
        # zsh, where a variable holding the command fails, when it is here.
        shell = shutil.which("zsh") or "sh"
        return subprocess.run([shell, "-c", '"$0" "$@"', str(self.tmp / "R"), *args],
                              env={**base, **env}, capture_output=True, text=True)

    def test_the_verb_comes_first_then_set_and_out(self):
        r = self.run_r("exec", "--", "EVAL", "diagnose", "--run", "a b", R_SET="/s et", R_OUT="/o")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(json.loads(r.stdout),
                         ["exec", "--set", "/s et", "--out", "/o", "--", "EVAL", "diagnose", "--run", "a b"])

    def test_without_both_variables_it_refuses_and_says_how_to_fix(self):
        r = self.run_r("measure", R_SET="/s")
        self.assertEqual((r.returncode, r.stdout), (2, ""))
        self.assertIn("Fix: export R_SET=<set> R_OUT=<work>/opt", r.stderr)

    def test_help_needs_no_variables(self):
        r = self.run_r("--help")
        self.assertEqual(json.loads(r.stdout), ["--help"])

    def test_it_is_executable_posix_sh(self):
        self.assertTrue(os.access(HERE / "R", os.X_OK))
        self.assertEqual((HERE / "R").read_text().splitlines()[0], "#!/bin/sh")
        self.assertEqual(subprocess.run(["sh", "-n", str(HERE / "R")]).returncode, 0)


class NoWorkflowHintTest(unittest.TestCase):
    def test_the_fix_names_the_resume_flags_begin_takes(self):
        # `R begin` takes --resume and --rows; it has no --tables.
        st = record.State.load(pathlib.Path(tempfile.mkdtemp()))
        with self.assertRaises(refusals.Refused) as cm:
            st.wf
        self.assertEqual(str(cm.exception),
                         "Refused: no workflow run is open here.\n"
                         "Fix: R begin --task <task> --target <target>, or R begin --resume <W> --rows <dir>")


class SetAuditBeginTest(Base):
    """R begin audits the set before a new quality run: a gap refuses, a
    written reason runs anyway and is stored, and the row says what it found."""

    def setUp(self):
        super().setUp()
        record.run_set_audit = self._audit
        self.cfg = self.set / "eval.toml"
        self.cfg.write_text('[storage]\nkind = "local"\ndir = "%s"\n' % (self.tmp / "store"))
        if not shutil.which("duckdb"):
            self.skipTest("no DuckDB CLI: the local store is Parquet")
        record.local_load(self.tmp / "store", [])
        # No model server is read here: the test that needs a mode, or the
        # model's fields, sets one.
        self._mode, self._entities = record.configured_retrieval, record.model_entities
        record.configured_retrieval = lambda a: None
        record.model_entities = lambda a: None

    def tearDown(self):
        record.configured_retrieval, record.model_entities = self._mode, self._entities
        super().tearDown()

    def cases(self, rows):
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in rows))

    def tagged(self, n_dev=49, n_hold=21):
        return ([{"qid": f"d{i}", "split": "dev", "family": f"f{i}", "patterns": ["count"]} for i in range(n_dev)]
                + [{"qid": f"h{i}", "split": "holdout", "family": f"g{i}", "patterns": ["count"]} for i in range(n_hold)])

    def audit_rows(self):
        # The set audit is columns of the run's workflow row (set_audit_at says it ran).
        return [r for r in record_io.read_rows(self.out, "workflow") if r.get("set_audit_at")]

    def test_a_gap_refuses_and_names_its_fix(self):
        self.cases([{"qid": "d1", "split": "dev", "family": "a", "patterns": ["count"]},
                    {"qid": "h1", "split": "holdout", "family": "b", "patterns": ["rank"]}])
        msg = self.refused("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("add 2 working questions on pattern rank", msg)
        self.assertIn("--skip-set-audit", msg)
        self.assertIn("eval.py check lists the same gaps; a direct `eval.py run` does not run the set audit; "
                      "R begin does, and refuses a recorded quality run on a gap", msg)
        self.assertEqual(self.audit_rows(), [])

    def test_a_refused_or_print_only_begin_leaves_no_lock(self):
        self.cases([{"qid": "d1", "split": "dev", "family": "a", "patterns": ["count"]},
                    {"qid": "h1", "split": "holdout", "family": "b", "patterns": ["rank"]}])
        self.refused("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertFalse((self.out / record.LOCK_NAME).exists())
        self.assertEqual(self.R("begin", "--resume", "261210000000_aaaaaa", "--print-queries")[0], 0)
        self.assertFalse((self.out / record.LOCK_NAME).exists())

    def test_a_reason_runs_anyway_and_is_stored(self):
        self.cases([{"qid": "d1", "split": "dev", "family": "a", "patterns": ["count"]},
                    {"qid": "h1", "split": "holdout", "family": "b", "patterns": ["rank"]}])
        rc, _ = self.R("begin", "--task", "measure-quality", "--target", TARGET,
                       "--skip-set-audit", "a demo of the audit")
        self.assertEqual(rc, 0)
        [row] = self.audit_rows()
        self.assertEqual((row["ok"], row["skip_reason"], row["tier"]), ("false", "a demo of the audit", "regression"))
        self.assertEqual(json.loads(row["no_working_json"]), {"h1": ["rank"]})

    def test_a_set_with_no_test_group_passes(self):
        self.cases(self.tagged())
        rc, _ = self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(rc, 0)
        [row] = self.audit_rows()
        self.assertEqual((row["ok"], row["dev"], row["holdout"], row["test"], row["skip_reason"]),
                         ("true", "49", "21", "0", ""))
        self.assertIn("can't support a reliability claim", row["label"])

    def test_a_one_group_set_passes_and_says_so(self):
        self.cases([{"qid": f"q{i}", "split": "dev", "patterns": ["count"], "question": f"How many in {i}?"}
                    for i in range(10)])
        rc, _ = \
            self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(rc, 0)
        [row] = self.audit_rows()
        self.assertEqual((row["ok"], row["dev"], row["holdout"]), ("true", "10", "0"))
        self.assertTrue(row["label"].startswith("10 questions, one group."))
        self.assertEqual(json.loads(row["checks_json"])["parity"], "not_run")

    def test_a_run_that_grows_the_set_goes_ahead_on_gaps_growing_closes(self):
        # 120 questions in one group: a `groups` gap that new questions close.
        self.cases([{"qid": f"q{i}", "split": "dev", "patterns": ["count"], "question": f"How many in {i}?"}
                    for i in range(120)])
        self.assertIn("new questions are split into working and holdout",
                      self.refused("begin", "--task", "measure-quality", "--target", TARGET))
        rc, _ = self.R("begin", "--task", "sample-logs", "--target", TARGET)
        self.assertEqual(rc, 0)
        self.assertIn("# set audit: this run grows the set, so it goes ahead with 1 gap(s) that more "
                      "questions close (groups, coverage, pairs, traffic)", self.err)
        [row] = self.audit_rows()
        self.assertEqual(row["ok"], "false")

    def test_a_run_that_grows_the_set_is_still_refused_for_a_duplicate(self):
        self.cases([{"qid": f"q{i}", "split": "dev", "patterns": ["count"], "question": "How many in 2020?"}
                    for i in range(2)])
        self.assertIn("ask nearly the same question", self.refused("begin", "--task", "sample-logs",
                                                                    "--target", TARGET))

    def test_an_unreadable_cases_file_refuses_the_run(self):
        (self.set / "cases.jsonl").write_text('{"qid": "d1", "split": "dev"}\n[]\n')
        msg = self.refused("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("the set audit cannot read", msg)
        self.assertIn("line 2 is not a case", msg)

    def test_a_latency_run_is_not_audited(self):
        self.cases([{"qid": "d1", "split": "dev"}])
        rc, _ = self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.assertEqual((rc, self.audit_rows()), (0, []))

    def test_a_change_of_search_mode_is_warned_and_stored(self):
        self.cases(self.tagged())
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.tmp / "earlier", "measurement", "m", [{
                "run_id": "q-1", "target": TARGET, "kind": "quality", "retrieval_mode": "semantic",
                "started_at": "2026-12-01T00:00:00"}])
        record.local_load(self.tmp / "store", [self.tmp / "earlier" / "opt_measurement__m.csv"])
        record.configured_retrieval = lambda a: "lexical"
        rc, _ = self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(rc, 0)
        self.assertIn("set up for lexical search; the previous run searched semantic", self.err)
        [row] = self.audit_rows()
        self.assertEqual((row["retrieval_configured"], row["retrieval_previous"]), ("lexical", "semantic"))

    def test_a_need_the_model_lacks_is_noted_and_does_not_stop_the_run(self):
        rows = self.tagged()
        rows[0].update(golden={"kind": "scalar", "value": {"n": 2}},
                       expectedEntities={"required": ["dimension:orders:region"]})
        self.cases(rows)
        record.model_entities = lambda a: {"orders": {"source:orders", "measure:region"}}
        rc, _ = self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertEqual(rc, 0)
        self.assertIn("# set audit: ~ needs (a note, it does not stop a run): a need names something the model "
                      "does not have: dimension:orders:region: orders.region is declared measure, not dimension",
                      self.err)
        [row] = self.audit_rows()
        self.assertEqual((row["ok"], json.loads(row["checks_json"])["needs"]), ("true", "note"))

    def test_the_models_fields_are_read_from_the_model_server_eval_toml_names(self):
        import check_findable
        record.model_entities = self._entities
        a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set)])
        self.assertIsNone(record.model_entities(a))  # no [model] environment and package: nothing read
        self.cfg.write_text(self.cfg.read_text() + '[model]\nport = 4984\nenvironment = "e"\npackage = "p"\n')
        old, asked = check_findable.current_entities, []
        check_findable.current_entities = lambda url, env, pkg: (asked.append((url, env, pkg))
                                                                 or ({"o": {"source:o"}}, "e/p is serving a STALE model"))
        err = io.StringIO()
        try:
            with contextlib.redirect_stderr(err):
                self.assertEqual(record.model_entities(a), {"o": {"source:o"}})
        finally:
            check_findable.current_entities = old
        self.assertEqual(asked, [("http://localhost:4984", "e", "p")])
        self.assertEqual(err.getvalue(), "# set audit: needs: e/p is serving a STALE model\n")

    def test_the_search_mode_is_read_from_the_model_servers_index(self):
        import serve
        record.configured_retrieval = self._mode
        self.cfg.write_text(self.cfg.read_text() + '[model]\nport = 4984\nenvironment = "e"\npackage = "p"\n')
        old = serve.read_index
        serve.read_index = lambda port, env, pkg: {"status": "ready"}
        try:
            a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set)])
            self.assertEqual(record.configured_retrieval(a), "semantic")
        finally:
            serve.read_index = old


class RefusalMessageTest(unittest.TestCase):
    """A confirm replay's refusal names what happened to each query: a 403
    INHERITED_FILTER_UNVERIFIED is Publisher refusing the table (fix: an
    import), not a wrong answer (fix: take the table out)."""

    DENIED = ('HTTP 403: {"code":403,"message":"Access denied for source \\"observations\\": a where: it '
              'inherits from a source it is built from could not be verified here (the source that declares '
              'it could not be found from this model; reason: unresolved_declaration)."}')

    def run_dir(self, rows):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        (d / "results.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        return d

    REDEFINED = ('HTTP 403: {"code":403,"message":"Access denied for source \\"observations\\": a where: it '
                 'inherits from a source it is built from could not be verified here (a field it reads is '
                 'defined again on the way to this source, by rename:, except: or a new definition; reason: '
                 'redefined_field). This is not a permission rule"}')

    def test_inherited_filter_403_says_import_not_remove(self):
        run = self.run_dir([{"qid": "tile", "error": self.DENIED}])
        msg = record.refusal_message("c1", run, {"blocked": True, "broke": ["tile"], "compared": 3})
        self.assertIn("reason unresolved_declaration (tile)", msg)
        self.assertIn("bare import", msg)
        self.assertIn("`extend` chain", msg)
        self.assertIn("the same option", msg)
        # The log's declaringFile is synthetic for a rollup: never named as the answer.
        self.assertNotIn("declaringFile", msg)
        self.assertNotIn("--option", msg)
        self.assertNotIn("wrong answer", msg)

    def test_a_redefined_field_403_gets_no_import_advice(self):
        run = self.run_dir([{"qid": "tile", "error": self.REDEFINED}])
        msg = record.refusal_message("c1", run, {"blocked": True, "broke": ["tile"], "compared": 3})
        self.assertIn("reason redefined_field (tile)", msg)
        self.assertIn("defined again", msg)
        self.assertIn("An import does not fix it", msg)
        self.assertNotIn("bare import", msg)
        self.assertNotIn("wrong answer", msg)

    def test_every_reason_class_has_its_own_line(self):
        for reason in ("unrecorded_join", "resolution_bound", "check_failed", "some_new_class"):
            err = self.DENIED.replace("unresolved_declaration", reason)
            self.assertEqual(record.inherited_filter_reason(err), reason)
            msg = record.refusal_message("c1", self.run_dir([{"qid": "t", "error": err}]),
                                         {"blocked": True, "broke": ["t"], "compared": 1})
            self.assertNotIn("bare import", msg, reason)
        # A message cut off before its reason is still the refusal, class unknown.
        self.assertEqual(record.inherited_filter_reason(self.DENIED.split("(the source")[0]), "unknown")

    def test_a_missing_only_block_names_its_cause(self):
        run = self.run_dir([{"qid": "a", "error": None}])
        msg = record.refusal_message("c1", run, {"blocked": True, "missing": ["q7", "q8"], "compared": 4})
        self.assertIn("2 the baseline ran were not run in the confirm replay (q7, q8)", msg)
        self.assertNotIn("0 quer", msg)
        self.assertNotIn("wrong answer", msg)

    def test_a_rows_unverifiable_block_names_its_cause(self):
        run = self.run_dir([])
        msg = record.refusal_message("c1", run, {"blocked": True, "rows_unverifiable": ["cap", "hash"],
                                                 "rows_capped": ["cap"], "compared": 2})
        self.assertIn("row limit cut them off (cap)", msg)
        self.assertIn("another precision", msg)
        self.assertIn("(hash)", msg)
        self.assertNotIn("0 quer", msg)

    def test_nothing_compared_is_named(self):
        msg = record.refusal_message("c1", self.run_dir([]), {"blocked": True, "compared": 0})
        self.assertIn("no answer was compared", msg)

    def test_changed_rows_is_a_wrong_answer(self):
        run = self.run_dir([{"qid": "tile", "error": None}])
        msg = record.refusal_message("c1", run, {"blocked": True, "rows_changed": ["tile"], "compared": 1})
        self.assertIn("wrong answer", msg)
        self.assertNotIn("INHERITED_FILTER_UNVERIFIED", msg)

    def test_other_failure_is_named_for_reading(self):
        run = self.run_dir([{"qid": "a", "error": "HTTP 500: boom"}, {"qid": "b", "error": self.DENIED}])
        msg = record.refusal_message("c1", run, {"blocked": True, "broke": ["a", "b"], "compared": 2})
        self.assertIn("1 failed (a)", msg)
        self.assertIn("INHERITED_FILTER_UNVERIFIED, reason unresolved_declaration (b)", msg)

    def test_a_gate_denial_is_not_mistaken_for_it(self):
        self.assertIsNone(record.inherited_filter_reason('HTTP 403: {"reason":"ACCESS_DENIED"}'))
        self.assertIsNotNone(record.inherited_filter_reason(self.DENIED))




class MissingDuckDBTest(Base):
    """The stored rows are Parquet: with no DuckDB to read them a command stops and says what to install. A
    handler for "nothing recorded yet" that took it for that let R candidate pass its right_target gate."""

    def test_no_reader_of_stored_rows_takes_a_missing_duckdb_for_nothing_recorded(self):
        self.out.mkdir(parents=True, exist_ok=True)
        for kind in ("verdict", "measurement", "finding", "scorecard"):
            (self.out / f"{kind}.parquet").write_bytes(b"x")
        (self.out / "state.json").write_text(json.dumps({
            "workflow": "w", "target": "t", "baseline_check": 1,
            "checks": {"1": {"verdict": "VALID", "runs": ["r1"], "labels": ["r1"]}},
            "candidates": {"1": {"id": "w_c1", "n": 1, "last": "kept", "targets": ["q1"], "kept_check": 1}}}))
        a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.set)])
        st = record.State.load(self.out)
        reads = {
            "standing_now": lambda: record.standing_now(a, st),
            "right_again": lambda: record.right_again(a, st, ["q1"]),
            "overfit_notes": lambda: record.overfit_notes(a, st),
            "judging_unsettled": lambda: record.judging_unsettled(a, st),  # its handler takes any SystemExit
        }
        with mock.patch.dict(os.environ, {"PATH": str(self.tmp / "empty-bin")}), \
                mock.patch.object(record, "current_check", lambda *x: (1, ["r1"])), \
                mock.patch.object(record, "base_check", lambda *x: (1, ["r1"])), \
                mock.patch.object(record, "kept_quality", lambda st: [(1, {"id": "w_c1", "targets": ["q1"]})]):
            for name, read in reads.items():
                with self.subTest(name), self.assertRaises(refusals.NoDuckDB) as e:
                    read()
                self.assertIn("Fix: install the DuckDB CLI", str(e.exception))

    def test_a_refusal_is_one_class_whichever_copy_of_record_raises_it(self):
        # `python3 record.py` runs as __main__ and is imported too: two copies, which must share the class.
        import runpy
        other = runpy.run_path(str(HERE / "record.py"), run_name="record_as_main")
        self.assertIs(other["Refused"], refusals.Refused)
        self.assertIs(record.Refused, refusals.Refused)
        self.assertIs(record_io.Refused, refusals.Refused)


class RefusalCodeTest(unittest.TestCase):
    """P2-e: a refusal a script acts on carries a code. One whose words name a safety matter
    (refusals.SAFETY_WORDS) must carry a code of refusals.SAFETY_REFUSALS, so an unattended run stops for it
    whatever its words become."""

    def refusals(self):
        """Every `Refused(...)` in record.py and record_io.py: (<file> line <n>, the literal text of its reason,
        its code or None)."""
        return [x for f in ("record.py", "record_io.py") for x in self.refusals_in(f)]

    def refusals_in(self, name: str):
        import ast
        tree = ast.parse((HERE / name).read_text())
        consts = {t.id: n.value.value for n in tree.body if isinstance(n, ast.Assign)
                  and isinstance(n.value, ast.Constant) and isinstance(n.value.value, str)
                  for t in n.targets if isinstance(t, ast.Name)}

        def text(node) -> str:
            # The words written in the call: string constants, and module constants named in an f-string.
            return " ".join(consts.get(n.id, "") if isinstance(n, ast.Name) else n.value
                            for n in ast.walk(node)
                            if isinstance(n, ast.Name) or (isinstance(n, ast.Constant) and isinstance(n.value, str)))
        out = []
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "Refused" and node.args:
                code = next((k.value for k in node.keywords if k.arg == "reason"), None)
                out.append((f"{name} line {node.lineno}", text(node.args[0]), code))
        return out

    def test_a_refusal_that_names_a_safety_matter_carries_a_safety_code(self):
        import ast
        found = self.refusals()
        self.assertGreater(len(found), 200)
        named = [(line, words, code) for line, words, code in found
                 if any(w in words for w in refusals.SAFETY_WORDS)]
        self.assertGreaterEqual(len(named), 4)
        for line, words, code in named:
            self.assertIsNotNone(code, f"{line}: a refusal that says {words[:80]!r} has no code")
            if isinstance(code, ast.Constant):
                self.assertIn(code.value, refusals.SAFETY_REFUSALS, line)
        # Every safety code is raised somewhere, and no refusal names a code that is not in a list.
        codes = {c.value for _, _, c in found if isinstance(c, ast.Constant)}
        self.assertEqual(set(refusals.SAFETY_REFUSALS) - codes, set())
        self.assertEqual(codes - set(refusals.REFUSAL_CODES), set())

    def test_a_code_outside_the_lists_is_refused_when_it_is_raised(self):
        with self.assertRaises(ValueError):
            refusals.Refused("why.", "fix", reason="made_up")
        r = refusals.Refused("why.", "fix", reason="golden_read")
        self.assertEqual((r.reason, str(r)), ("golden_read", "Refused: why.\nFix: fix\nReason code: golden_read"))
        self.assertEqual(str(refusals.Refused("why.", "fix")), "Refused: why.\nFix: fix")


class LockRaceTest(unittest.TestCase):
    """A begin that loses the race for a later lock place gives back the
    places it took first, and never a lock that was held before it."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.out, self.repo = self.tmp / "out", self.tmp / "repo-git"
        self.out.mkdir()
        self.repo.mkdir()
        self.a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.tmp)])
        self._places, self._read = record.lock_places, record.read_lock
        record.lock_places = lambda a: [self.out, self.repo]
        self.rival = {"holder": "conductor-2", "workflow": None, "out": "elsewhere", "at": record_io.now()}

        def read_lock(place, name=record.LOCK_NAME, reads=[0]):
            # The repository's lock is free when this conductor reads it (in
            # its check, then in its loop), and another conductor creates it
            # before this one can.
            if place == self.repo and reads[0] < 2:
                reads[0] += 1
                if reads[0] < 2:
                    return None
                (self.repo / record.LOCK_NAME).write_text(json.dumps(self.rival))
                return None
            return self._read(place, name)
        record.read_lock = read_lock
        os.environ["R_HOLDER"] = "conductor-1"

    def tearDown(self):
        record.lock_places, record.read_lock = self._places, self._read
        os.environ.pop("R_HOLDER", None)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def take(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused) as e:
            record.take_lock(self.a, None)
        self.assertIn("conductor-2", str(e.exception))
        self.assertEqual(json.loads((self.repo / record.LOCK_NAME).read_text())["holder"], "conductor-2")

    def test_the_out_folder_lock_this_call_took_is_given_back(self):
        self.take()
        self.assertFalse((self.out / record.LOCK_NAME).exists())

    def test_a_lock_held_before_the_call_stays(self):
        mine = {"holder": "conductor-1", "workflow": "w", "out": str(self.out), "at": record_io.now()}
        (self.out / record.LOCK_NAME).write_text(json.dumps(mine))
        self.take()
        self.assertEqual(json.loads((self.out / record.LOCK_NAME).read_text())["holder"], "conductor-1")


class WriteTreeLinkTest(unittest.TestCase):
    """Serving a recorded tree writes each file as the tree holds it: a
    symlink the conductor left in place of a file is replaced, never
    written through, and a symlink in the tree is made a symlink again."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.repo, self.outside = self.tmp / "repo", self.tmp / "outside.malloy"
        self.repo.mkdir()
        self.outside.write_text("not the model's\n")
        for x in (("init", "-q"), ("config", "user.email", "t@example.com"), ("config", "user.name", "t")):
            self.git(*x)
        (self.tmp / "set").mkdir()
        (self.tmp / "set" / "eval.toml").write_text(f'[model]\nrepo = "{self.repo}"\n')
        self.a = record.parser().parse_args(["show", "--out", str(self.tmp / "out"), "--set", str(self.tmp / "set")])

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def git(self, *x):
        subprocess.run(["git", "-C", str(self.repo), *x], capture_output=True, check=True)

    def test_a_symlink_in_place_of_a_file_is_replaced_not_written_through(self):
        (self.repo / "m.malloy").write_text("base\n")
        self.git("add", "-A")
        self.git("commit", "-qm", "base")
        base = record.snapshot_tree(self.a)
        (self.repo / "m.malloy").unlink()
        (self.repo / "m.malloy").symlink_to(self.outside)
        self.assertTrue(record.write_tree(self.a, base))
        self.assertEqual(self.outside.read_text(), "not the model's\n")
        self.assertFalse((self.repo / "m.malloy").is_symlink())
        self.assertEqual((self.repo / "m.malloy").read_text(), "base\n")

    def test_a_symlink_in_the_tree_is_served_as_a_symlink(self):
        (self.repo / "shared.malloy").write_text("shared\n")
        (self.repo / "m.malloy").symlink_to("shared.malloy")
        self.git("add", "-A")
        self.git("commit", "-qm", "base")
        base = record.snapshot_tree(self.a)
        (self.repo / "m.malloy").unlink()
        (self.repo / "m.malloy").write_text("edit\n")
        self.assertTrue(record.write_tree(self.a, base))
        self.assertTrue((self.repo / "m.malloy").is_symlink())
        self.assertEqual(os.readlink(self.repo / "m.malloy"), "shared.malloy")
        self.assertEqual(record.snapshot_tree(self.a), base)

    def test_a_file_an_edit_made_a_folder_is_a_file_again_and_back(self):
        (self.repo / "models").write_text("a file\n")
        self.git("add", "-A")
        self.git("commit", "-qm", "base")
        base = record.snapshot_tree(self.a)
        (self.repo / "models").unlink()
        (self.repo / "models").mkdir()
        (self.repo / "models" / "a.malloy").write_text("in a folder\n")
        edit = record.snapshot_tree(self.a)
        self.assertTrue(record.write_tree(self.a, base))
        self.assertEqual((self.repo / "models").read_text(), "a file\n")
        self.assertEqual(record.snapshot_tree(self.a), base)
        self.assertTrue(record.write_tree(self.a, edit))
        self.assertEqual((self.repo / "models" / "a.malloy").read_text(), "in a folder\n")
        self.assertEqual(record.snapshot_tree(self.a), edit)


class ReanswerServesKeptTest(unittest.TestCase):
    """A reworded question answered on the model before the kept edits:
    the kept edits are served again whatever stops the answering, and when
    they cannot be, no measurement runs until they are."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.out, self.work = self.tmp / "out", self.tmp / "work"
        (self.tmp / "set").mkdir()
        self.a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.tmp / "set"),
                                             "--workdir", str(self.work)])
        st = record.State.load(self.out)
        st.update({"workflow": "w", "step": {"seq": 1, "task": "improve-quality"}, "seq": 2,
                   "checks": {"2": {"a": ["k-a"], "b": ["k-b"]}}, "baseline_check": 2,
                   "origin": {"a": ["o-a"], "b": []}, "base_candidate": "w_c1",
                   "candidates": {"1": {"id": "w_c1", "base_tree": "T0", "cand_tree": "T1", "last": "kept"}}})
        st.save()
        for lab in ("k-a", "k-b", "o-a"):
            (self.work / "runs" / lab).mkdir(parents=True)
            (self.work / "runs" / lab / "run.json").write_text("{}")
            (self.work / "runs" / lab / "events.jsonl").write_text("")
        self.served, self.serve_ok, self.after_answer = [], True, None
        self._serve, self._wait, self._call = record.serve_model, record.wait_for_index, record.call
        record.serve_model = self.serve
        record.call = self.answer

    def tearDown(self):
        record.serve_model, record.wait_for_index, record.call = self._serve, self._wait, self._call
        shutil.rmtree(self.tmp, ignore_errors=True)

    def answer(self, words, env_file, capture=False):
        d = pathlib.Path(words[words.index("--out") + 1])
        d.mkdir(parents=True)
        (d / "events.jsonl").write_text(json.dumps({"kind": "score", "qid": "q1", "verdict": "match"}) + "\n")
        (d / "run.json").write_text("{}")
        if self.after_answer:
            self.after_answer(d)
        return 0, ""

    def serve(self, a, st, c, side):
        self.served.append((c["id"], side))
        return self.serve_ok or side == "baseline"

    def index_refuses(self, a, st):
        # The served model's index is read for its own runs; the model before the kept edits' index refuses.
        if self.served:
            raise refusals.Refused("the model server cannot build the target's retrieval index.", "fix it")

    def test_an_index_refusal_still_serves_the_kept_edits_again(self):
        record.wait_for_index = self.index_refuses
        st = record.State.load(self.out)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused):
            record.reanswer_base(self.a, st, "q1", 1, "reworded")
        self.assertEqual(self.served, [("w_c1", "baseline"), ("w_c1", "candidate")])

    def test_after_a_confirm_keep_the_baseline_checks_runs_answer_on_the_confirmed_edits(self):
        # A confirm check kept w_c1 (a search edit) and became the baseline check of every question;
        # w_c2 was then kept on its own answer check. The origin's runs answer on w_c1, not the published model.
        record.wait_for_index = lambda a, st: None
        st = record.State.load(self.out)
        st["origin"]["candidate"] = "w_c1"
        st["base_candidate"] = "w_c2"
        st.cands()["2"] = {"id": "w_c2", "base_tree": "T1", "cand_tree": "T2", "last": "kept"}
        st.save()
        with contextlib.redirect_stderr(io.StringIO()):
            record.reanswer_base(self.a, record.State.load(self.out), "q1", 1, "reworded")
        self.assertEqual(self.served, [("w_c1", "candidate"), ("w_c2", "candidate")])
        # The base of a candidate built on the confirm check is w_c1's edit, served as that candidate.
        st = record.State.load(self.out)
        st.cands()["3"] = {"id": "w_c3", "base_labels": ["o-a"], "base_candidate": "w_c1", "last": "open"}
        self.assertEqual(record.base_candidate_of(st, st.cands()["3"])["id"], "w_c1")
        st["origin"]["candidate"] = ""
        self.assertIsNone(record.base_candidate_of(st, st.cands()["3"]))

    def test_kept_edits_not_served_again_block_the_next_measurement_until_they_are(self):
        record.wait_for_index = lambda a, st: None
        self.serve_ok = False
        st = record.State.load(self.out)
        with contextlib.redirect_stderr(io.StringIO()):
            record.reanswer_base(self.a, st, "q1", 1, "reworded")
        self.assertEqual(record.State.load(self.out)["rejudged"]["o-a"], "o-a-rq1")  # the answers are kept
        st = record.State.load(self.out)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused) as e:
            record.served_guards(self.a, st, "baseline")
        self.assertIn("w_c1", str(e.exception))
        self.assertEqual(record.State.load(self.out)["owed"]["id"], "w_c1")

    def test_an_answer_the_server_moved_under_is_set_aside_and_refused(self):
        """A reworded question's re-answers called the runner directly, so a reload while one ran went unseen
        and its answer was read as the run's. They now go through the check every measurement takes: that
        answer is set aside, its run sets the question aside, and R refuses once the others are done."""
        record.wait_for_index = lambda a, st: None
        calls = []

        def moved(a, st, mark=None):
            calls.append(mark)
            return "the server loaded the target again while it ran" if len(calls) == 1 else None
        with mock.patch.object(record, "moved_during", moved), \
                contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused) as e:
            record.reanswer_base(self.a, record.State.load(self.out), "q1", 1, "reworded")
        self.assertEqual(len(calls), 3, "every re-answer is checked")
        self.assertIn("k-a-rq1a is not recorded: the server loaded the target again while it ran", str(e.exception))
        self.assertTrue((self.work / "set-aside" / "k-a-rq1a-1" / "run.json").is_file())
        st = record.State.load(self.out)
        self.assertEqual(st["rejudged"], {"k-b": "k-b-rq1", "o-a": "o-a-rq1"})
        self.assertEqual(st["repairs"][-1]["base_runs"], 2)
        self.assertEqual(self.served, [("w_c1", "baseline"), ("w_c1", "candidate")])

    def test_a_run_whose_model_could_not_be_served_is_not_answered_on_another(self):
        """The model before the kept edits could not be served, so R served the kept edits again. The
        baseline check's run was then answered on the kept edits and its copy read as that run's answer.
        Now that run is not answered again: it sets the question aside."""
        record.wait_for_index = lambda a, st: None
        record.serve_model = lambda a, st, c, side: self.served.append((c["id"], side)) or side == "candidate"
        with contextlib.redirect_stderr(io.StringIO()) as err:
            record.reanswer_base(self.a, record.State.load(self.out), "q1", 1, "reworded")
        m = record.State.load(self.out)["rejudged"]
        self.assertEqual(m, {"k-a": "k-a-rq1", "k-b": "k-b-rq1"})
        self.assertFalse((self.work / "runs" / "o-a-rq1a").exists(), "nothing is answered on the wrong model")
        self.assertIn("o-a: q1 not answered again: the model it measured could not be served", err.getvalue())
        self.assertEqual(self.served, [("w_c1", "baseline"), ("w_c1", "candidate")])
        self.assertNotIn("owed", record.State.load(self.out))


class BaseServedTest(unittest.TestCase):
    """The base R serves for a candidate's reruns is the model its base runs
    measured: the published model under a focus screen, the confirmed edits
    after a confirm check kept them, the kept edit beneath it otherwise."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.out = self.tmp / "out"
        self.out.mkdir()
        self.a = argparse.Namespace(out=self.out, set_dir=self.tmp, env_file=None)
        self.saved = record.write_tree, record.reload_target, record.serve_command, record.call
        self.wrote, self.ran = [], []
        record.write_tree = lambda a, tree: self.wrote.append(tree) or True
        record.reload_target = lambda *_: None
        record.serve_command = lambda a: None
        record.call = lambda words, env_file, capture=False: self.ran.append(words[2]) or (0, "")

    def tearDown(self):
        record.write_tree, record.reload_target, record.serve_command, record.call = self.saved
        shutil.rmtree(self.tmp, ignore_errors=True)

    def state(self, origin_candidate: str, selection: str) -> record.State:
        st = record.State.load(self.out)
        st.update({"workflow": "w", "origin": {"check": 2, "a": ["o-a"], "b": ["o-b"], "candidate": origin_candidate},
                   "candidates": {"1": {"id": "w_c1", "kind": "quality", "base_tree": "T0", "last": "kept",
                                        "selection": selection},
                                  "2": {"id": "w_c2", "kind": "quality", "base_tree": "T1", "base_candidate": "w_c1",
                                        "base_labels": ["o-a", "o-b"], "last": "open"}}})
        return st

    def serve_base(self, st):
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertTrue(record.serve_model(self.a, st, st.cands()["2"], "baseline"))

    def test_a_focus_screened_base_serves_the_published_model(self):
        self.serve_base(self.state("", "focus"))
        self.assertEqual(self.wrote, ["T0"])

    def test_after_a_confirm_keep_the_base_is_the_confirmed_edits(self):
        st = self.state("w_c1", "search")
        self.serve_base(st)
        self.assertEqual(self.wrote, ["T1"])  # w_c2's own base: w_c1 has no tree of its own recorded
        st.cands()["1"]["cand_tree"] = "T1c"
        self.serve_base(st)
        self.assertEqual(self.wrote[-1], "T1c")
        # A serve command is asked for the confirmed edit by its id; `baseline` is the published model.
        record.serve_command = lambda a: "serve {side} {candidate} {tree}"
        self.serve_base(st)
        self.assertEqual(self.ran, ["serve candidate w_c1 T1c"])
        self.serve_base(self.state("", "focus"))
        self.assertEqual(self.ran[-1], "serve baseline w_c2 T0")

    def test_a_candidate_on_an_edit_kept_on_every_question_serves_that_edit(self):
        st = self.state("", "all")
        st.cands()["2"]["base_labels"] = ["w-c1a", "w-c1b"]
        st.cands()["1"]["cand_tree"] = "T1"
        self.serve_base(st)
        self.assertEqual(self.wrote, ["T1"])


class KeptUnservedFilesTest(unittest.TestCase):
    """Kept edits a repair could not serve again are put back only over the
    files the repair left (the model before them): never over an edit the
    conductor made since, which is refused rather than overwritten."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.repo = self.tmp / "repo"
        self.repo.mkdir()
        for x in (("init", "-q"), ("config", "user.email", "t@example.com"), ("config", "user.name", "t")):
            subprocess.run(["git", "-C", str(self.repo), *x], capture_output=True, check=True)
        (self.tmp / "set").mkdir()
        (self.tmp / "set" / "eval.toml").write_text(f'[model]\nrepo = "{self.repo}"\n')
        self.out = self.tmp / "out"
        self.a = record.parser().parse_args(["show", "--out", str(self.out), "--set", str(self.tmp / "set")])
        self.m = self.repo / "m.malloy"
        self.m.write_text("origin\n")
        subprocess.run(["git", "-C", str(self.repo), "add", "-A"], capture_output=True, check=True)
        subprocess.run(["git", "-C", str(self.repo), "commit", "-qm", "o"], capture_output=True, check=True)
        origin = record.snapshot_tree(self.a)
        self.m.write_text("origin\nkept edit\n")
        kept = record.snapshot_tree(self.a)
        st = record.State.load(self.out)
        st.update({"workflow": "w", "base_candidate": "w_c1",
                   "owed": {"side": "candidate", "id": "w_c1", "tree": kept, "files": origin,
                            "what": "the model with the kept edits (w_c1)"},
                   "candidates": {"1": {"id": "w_c1", "base_tree": origin, "cand_tree": kept, "last": "kept"},
                                  "2": {"id": "w_c2", "last": "open", "base_tree": origin}}})
        st.save()
        self._reload = record.reload_target, record.served_load
        record.reload_target = lambda *_: None
        record.served_load = lambda *_: None  # no model server here: nothing to ask what it serves

    def tearDown(self):
        record.reload_target, record.served_load = self._reload
        shutil.rmtree(self.tmp, ignore_errors=True)

    def guard(self):
        with contextlib.redirect_stderr(io.StringIO()):
            record.pay_owed(self.a, record.State.load(self.out), "R measure")

    def test_over_the_model_the_repair_left_the_kept_edits_are_served(self):
        self.m.write_text("origin\n")
        self.guard()
        self.assertEqual(self.m.read_text(), "origin\nkept edit\n")
        self.assertNotIn("owed", record.State.load(self.out))

    def test_kept_edits_already_back_clear_the_block(self):
        self.guard()  # the files are the kept edits already
        self.assertEqual(self.m.read_text(), "origin\nkept edit\n")
        self.assertNotIn("owed", record.State.load(self.out))

    def test_an_edit_made_since_is_refused_never_overwritten(self):
        self.m.write_text("origin\nconductor's new edit\n")
        with self.assertRaises(refusals.Refused) as stop:
            self.guard()
        self.assertIn("the model's files have changed since", str(stop.exception))
        self.assertEqual(self.m.read_text(), "origin\nconductor's new edit\n")
        self.assertIn("owed", record.State.load(self.out))

    def test_kept_edits_back_on_disk_are_not_cleared_until_the_server_is_seen_serving_them(self):
        """R wrote the kept edits back and the server did not take them up. The files held them, so the next
        guard cleared the debt on that alone. Now it asks the server to be seen serving them."""
        record.reload_target = lambda *_: "the watching server still serves the load it had before"
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused):
            record.pay_owed(self.a, record.State.load(self.out), "R measure")
        self.assertIn("owed", record.State.load(self.out))
        record.reload_target = lambda *_: None
        self.guard()
        self.assertNotIn("owed", record.State.load(self.out))

    def test_a_model_a_decision_could_not_serve_is_served_before_the_next_measurement_or_refused(self):
        """R decided a candidate and the server did not take up the model the run goes on from. It used to be
        recorded as served all the same; now it is owed, and nothing is measured until it is served."""
        st = record.State.load(self.out)
        st["owed"]["what"] = "the model the run goes on from after w_c1 was decided"
        st.save()
        self.m.write_text("origin\n")
        record.reload_target = lambda *_: "the watching server still serves the load it had before"
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused) as stop:
            record.pay_owed(self.a, record.State.load(self.out), "R measure")
        self.assertIn("after w_c1 was decided is not served", str(stop.exception))
        self.assertIn("owed", record.State.load(self.out))
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(refusals.Refused):
            record.served_guards(self.a, record.State.load(self.out), "baseline")
        record.reload_target = lambda *_: None
        self.guard()
        self.assertEqual(self.m.read_text(), "origin\nkept edit\n")
        self.assertNotIn("owed", record.State.load(self.out))


class MeasurementRecordTest(Base):
    """What a measurement row says about itself: whether it is full, which
    model it measured, the latency thresholds it used, and how a step or a
    measurement is voided."""

    def measurements(self):
        return {r["run_id"]: r for r in self.rows("opt_measurement__")}

    def test_r_decide_runs_the_reruns_itself_after_an_earlier_no_auto(self):
        """The paid run: R decide --no-auto asked for reruns, and a later R decide refused
        'round 1 of reruns is not done' instead of running them."""
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.fake.accept_rerun = {"baseline": [], "candidate": ["q1"]}
        self.R("decide", "--no-auto")
        self.assertIn("Next: R measure --rerun", self.err)
        saved = record.serve_model, record.served_guards, record.wait_for_index
        record.serve_model = lambda a, st, c, side: True
        record.served_guards = lambda a, st, role: None
        record.wait_for_index = lambda a, st: None
        try:
            self.fake.accept_rc = 0
            self.assertEqual(self.R("decide")[0], 0)
        finally:
            record.serve_model, record.served_guards, record.wait_for_index = saved
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")

    def test_only_a_complete_run_of_every_question_is_full(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        wf = self.state()["workflow"]
        self.fake.accept_rc = 4
        self.R("decide")
        self.R("measure", "--rerun")
        m = self.measurements()
        self.assertEqual((m[f"q-{wf}-1a"]["full"], m[f"q-{wf}-c1r1c1"]["full"]), ("true", "false"))
        self.assertFalse(record.full_measurement("complete", None, "focus"))
        self.assertFalse(record.full_measurement("incomplete", None, "all"))
        self.assertTrue(record.full_measurement("complete", None, ""))

    def test_the_model_a_run_measured_is_its_model_sha(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        self.fake.run_meta[f"q-{wf}-1a"] = {"modelSha": "m1", "packageSha": "p1"}
        self.R("measure")
        m = self.measurements()[f"q-{wf}-1a"]
        self.assertEqual((m["model_sha"], m["content_hash"]), ("m1", "p1"))

    def test_a_replay_stores_the_thresholds_it_compared_with(self):
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]
        self.R("measure")
        self.fake.replay_meta = {"latencyBand": 0.3, "minDeltaMs": 25.0}
        self.R("measure")
        m = self.measurements()
        # The baseline compared with nothing; the second replay with it, by the band and floor it ran with.
        self.assertEqual([(m[r]["latency_band"], m[r]["min_delta_ms"]) for r in sorted(m)],
                         [("", ""), ("0.3", "25.0")])

    def test_a_confirm_whose_comparison_cannot_be_read_is_undecided(self):
        """An error is not evidence: a baseline with no query to compare with is no confirm."""
        self.R("begin", "--task", "improve-latency", "--target", TARGET)
        wf = self.state()["workflow"]

        def empty(words, *args, **kw):
            got = self.fake(words, *args, **kw)
            if words[:2] == ["EVAL", "query-replay"]:
                (self.fake.work / "runs" / words[words.index("--label") + 1] / "results.jsonl").write_text("")
            return got
        record.call = empty
        self.R("measure")
        self.R("measure")
        record.call = self.fake
        self.options("o1")
        self.R("candidate", "--option", "o1", "--title", "t")
        self.R("candidate-status", "--candidate", f"{wf}_c1", "--published", "--version", "2")
        self.R("end")
        self.R("begin", "--task", "measure-latency", "--target", TARGET)
        self.R("measure", "--confirm", f"{wf}_c1")
        (ev,) = [r for r in self.rows("opt_candidate_event__") if r["event"] in record_schema.OUTCOMES]
        self.assertEqual((ev["event"], ev["reason"]), ("undecided", "compare_unreadable"))
        self.assertIn("holds no query to compare with", self.err)
        self.assertIn("holds no query to compare with", (self.out / "notes" / f"{wf}_c1.md").read_text())

    def test_the_keep_rule_reads_only_valid_checks(self):
        """keep-rule.md's "both checks VALID": R decide refuses before accept runs."""
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure", "--quick")
        self.assertIn("the candidate's check is not VALID (unverified)", self.refused("decide"))
        self.assertEqual([c for c in self.fake.calls if c[:2] == ["EVAL", "accept"]], [])

    def test_a_flag_that_narrows_the_questions_is_refused_after_the_dashes(self):
        """`R measure -- --only q1` answered one question and was recorded
        as a full measurement of every question."""
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        for flags in (["--only", "q1"], ["--only=q1"], ["--limit", "3"], ["--slice", "s"], ["--tag", "t"]):
            self.assertIn("narrows the questions", self.refused("measure", "--", *flags))
        self.assertEqual(self.rows("opt_measurement__"), [])
        self.assertEqual(self.R("measure", "--", "--max-cost-usd", "30")[0], 0)

    def test_a_voided_step_is_a_row_of_its_own(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.assertIn("one step or one measurement", self.refused("void", "--step", "2"))
        self.assertIn("is the open step", self.refused("void", "--step", "1", "--why", "x"))
        self.assertEqual(self.R("void", "--step", "2", "--why", "ran on the wrong model")[0], 0)
        voided = [r for r in self.rows("opt_step__") if r["event"] == "voided"]
        self.assertEqual([(r["seq"], r["command"], r["why"]) for r in voided], [("2", "true", "ran on the wrong model")])
        self.assertIn("voided already", self.refused("void", "--step", "2", "--why", "x"))

    def test_a_voided_rerun_is_run_again_under_a_new_label(self):
        self.baseline()
        wf = self.state()["workflow"]
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.R("decide")
        self.R("measure", "--rerun")
        first = f"q-{wf}-c1r1c1"
        # A run a decision still reads is refused, not dropped from under it.
        self.assertIn("the next decision compares with", self.refused("void", "--run", f"q-{wf}-1a", "--why", "x"))
        self.assertEqual(self.R("void", "--run", first, "--why", "served the base by mistake")[0], 0)
        (v,) = self.rows("opt_measurement_void__")
        self.assertEqual((v["run_id"], v["by"], v["why"]), (first, record.holder_name(), "served the base by mistake"))
        self.assertEqual(self.state()["candidates"]["1"]["reruns"]["candidate"], [])
        self.R("measure", "--rerun")
        self.assertEqual(self.state()["candidates"]["1"]["reruns"]["candidate"], [f"{first}-2"])

    def test_voiding_again_finishes_a_void_that_stopped_before_the_state(self):
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.fake.accept_rc = 4
        self.R("decide")
        self.R("measure", "--rerun")
        first = f"q-{self.state()['workflow']}-c1r1c1"
        before = (self.out / "state.json").read_text()
        self.R("void", "--run", first, "--why", "served the base by mistake")
        (self.out / "state.json").write_text(before)  # the row was written, the state was not
        self.assertEqual(self.R("void", "--run", first, "--why", "again")[0], 0)
        self.assertEqual(self.state()["candidates"]["1"]["reruns"]["candidate"], [])
        self.assertIn("voided already", self.refused("void", "--run", first, "--why", "x"))


class SetIntegrityTest(Base):
    """The set rows a run writes: numbered from storage, complete for each
    run, resolvable, and checked against the newest stored keys."""

    def stored(self, table, qid, revision, question=None, golden=None):
        """A row storage already holds, shaped as set_store shapes it, at a
        revision the set file does not know."""
        import set_store
        c = {"qid": qid, "question": question or f"what is {qid}?", "split": "dev",
             "caseRevision": revision, "goldenRevision": revision, "golden": golden}
        at = "2026-12-01T00:00:00+00:00"
        row = (set_store.case_row(c, TARGET, "earlier", at) if table == "case"
               else set_store.golden_row(c, None, TARGET, "earlier", at))
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, table, f"earlier_{table}_{qid}_{revision}", [row])

    def test_every_writer_numbers_a_new_revision_from_storage(self):
        # Seen on a run: a changed case written at revision 1 under a stored
        # revision 2, so the older content read as the newest.
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"what is {q}?", "split": "dev", "caseRevision": 1, "goldenRevision": 1,
             "golden": {"kind": "scalar", "status": "needs_review", "value": {"n": 1}}}) + "\n" for q in QIDS))
        self.stored("case", "q1", 2, question="an older wording")
        self.stored("golden", "q2", 5, golden={"kind": "scalar", "status": "verified", "value": {"n": 9}})
        self.stored("case", "q3", 7)  # the same content as the set file's
        late = "the test measures a set file behind storage on purpose"
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--stale-set", late)
        self.R("measure")
        mine = lambda t, q: [r for r in self.rows(f"opt_{t}__") if r["qid"] == q and r["workflow_run_id"] != "earlier"]
        self.assertEqual([r["revision"] for r in mine("case", "q1")], ["3"])
        stored_again = [r for r in self.rows("opt_case__") if r["qid"] == "q3"]
        self.assertEqual([r["revision"] for r in stored_again], ["7", "7"])  # stored content keeps its number
        self.R("end")
        self.R("begin", "--task", "improve-quality", "--target", TARGET)  # the run stored the file: current
        self.R("repair", "--qid", "q2", "--hold", "--reason", RepairTest.REASON)
        # The measured set's key went in above the stored 5, and the hold above that.
        got = sorted(mine("golden", "q2"), key=lambda r: int(r["revision"]))
        self.assertEqual([r["revision"] for r in got], ["6", "7"])
        self.assertTrue(json.loads(got[-1]["golden_json"])["repair"]["held"])
        self.R("end")
        self.R("begin", "--task", "review-set", "--target", TARGET)
        self.R("review", "--retire", "q3")
        self.assertEqual([r["revision"] for r in mine("case", "q3") if r["state"] == "retired"], ["8"])

    def test_each_run_stores_the_rows_of_the_set_it_measured(self):
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"what is {q}?", "split": "dev",
             "golden": {"kind": "scalar", "status": "verified", "value": {"n": 1}}}) + "\n" for q in QIDS))
        wfs = []
        for _ in range(2):
            self.R("begin", "--task", "measure-quality", "--target", TARGET, "--new")
            wfs.append(self.state()["workflow"])
            self.R("measure")
            self.R("end")
        for wf in wfs:
            mine = lambda t: [r for r in self.rows(f"opt_{t}__") if r["workflow_run_id"] == wf]  # noqa: E731
            cases = {r["content_sha"] for r in self.rows(f"opt_case__{wf}")}
            goldens = {r["content_sha"] for r in self.rows(f"opt_golden__{wf}")}
            members = mine("set_member")
            self.assertEqual(len(members), len(QIDS))
            self.assertTrue(all(m["case_sha"] in cases and m["golden_sha"] in goldens for m in members))
            self.assertTrue(all(r["case_sha"] in cases and r["golden_sha"] in goldens for r in mine("answer")))

    def test_publish_recording_refuses_a_record_that_lost_question_rows_and_names_them(self):
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.R("end")
        self.assertEqual(self.R("publish-recording", "--package", str(self.tmp / "app"))[0], 0)
        wf = self.state()["workflow"]
        f = self.out / f"opt_case__{wf}_s1.csv"
        kept = [r for r in self.rows(f"opt_case__{wf}_s1") if r["qid"] != "q4"]
        record_io.write_csv(f, record_schema.columns("case"), kept)
        msg = self.refused("publish-recording", "--package", str(self.tmp / "app"))
        self.assertIn("1 question(s) name a case or golden row that is not stored", msg)
        self.assertIn(f"{TARGET}/q4: case_sha ", msg)
        self.assertIn("named by set_member ", msg)

    def test_publish_recording_builds_a_hosted_run_on_a_set_pulled_from_storage(self):
        """A set pulled from a database names its stored rows' hashes, and R
        cannot read those rows back: it refused them all as missing."""
        golden = {"kind": "scalar", "status": "verified", "value": {"n": 1}}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"what is {q}?", "split": "dev", "golden": golden,
             "caseSha": f"c{i:063d}", "goldenSha": f"g{i:063d}"}) + "\n" for i, q in enumerate(QIDS)))
        self.R("begin", "--task", "measure-quality", "--target", TARGET, "--origin", "hosted")
        self.R("measure")
        self.R("end")
        self.assertEqual(self.R("publish-recording", "--package", str(self.tmp / "app"))[0], 0)
        self.assertIn("not checked here", self.err)

    def test_a_set_whose_stamps_name_its_own_rows_seeds_an_empty_store(self):
        """A repair stamps the set with its golden row's hash. On an empty store
        that stamp names a row the set file itself makes: it is stored, not read
        as a row pulled from somewhere R cannot read."""
        import set_store
        golden = {"kind": "scalar", "status": "repaired", "value": {"n": 1}}
        cases = [{"qid": q, "question": f"what is {q}?", "split": "dev", "goldenRevision": 2, "golden": golden}
                 for q in QIDS]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        rows = set_store.rows_from_set(self.set, TARGET, "", "")
        stamp = {g["qid"]: record_io.content_sha(g) for g in rows["golden"]}
        (self.set / "cases.jsonl").write_text("".join(json.dumps({**c, "goldenSha": stamp[c["qid"]]}) + "\n"
                                                      for c in cases))
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.R("end")
        self.assertNotIn("not readable here", self.err)
        wf = self.state()["workflow"]
        self.assertEqual({r["qid"]: r["content_sha"] for r in self.rows(f"opt_golden__{wf}")}, stamp)
        self.assertEqual(self.state().get("stored_elsewhere"), None)
        self.assertEqual(self.R("publish-recording", "--package", str(self.tmp / "app"))[0], 0, self.err)

    def test_begin_refuses_a_set_behind_the_stored_keys_unless_given_a_reason(self):
        old = {"kind": "scalar", "status": "verified", "value": {"n": 1}}
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {"qid": q, "question": f"what is {q}?", "split": "dev", "goldenRevision": 1, "golden": old}) + "\n"
            for q in QIDS))
        self.stored("golden", "q4", 1, golden=old)
        self.stored("golden", "q4", 2, golden={**old, "status": "repaired", "value": {"n": 2}})
        msg = self.refused("begin", "--task", "measure-quality", "--target", TARGET)
        self.assertIn("behind the stored rows for 1 question(s): q4 (golden: storage has revision 2, "
                      "the set file 1)", msg)
        self.assertIn("pull_set.py --target", msg)
        self.assertIn("--stale-set", msg)
        self.assertEqual(self.rows("opt_workflow__"), [])     # no run was opened
        self.assertEqual(self.R("begin", "--task", "measure-quality", "--target", TARGET,
                                "--stale-set", "measuring the old golden on purpose, to compare")[0], 0)
        self.assertIn("the reason given: measuring the old golden on purpose", self.err)

    def test_a_key_repair_names_the_fields_its_answer_needs_now(self):
        (self.set / "cases.jsonl").write_text(json.dumps(
            {"qid": "a", "question": "how many states?", "split": "dev", "goldenRevision": 1,
             "expectedEntities": {"required": ["measure:obs:state_count"]},
             "golden": {"kind": "scalar", "status": "verified", "value": {"n": 65}, "rubric": "old"}}) + "\n")
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        g = self.tmp / "g.json"
        g.write_text(json.dumps({"kind": "scalar", "value": {"n": 65}, "rubric": "only US and CA codes"}))
        argv = ["repair", "--qid", "a", "--golden", str(g), "--reason", RepairTest.REASON,
                "--reading", "US and Canada", "--still-wrong", "none"]
        msg = self.refused(*argv)
        self.assertIn("changes the rubric of a, so say whether the fields its answer needs changed too. "
                      "It needs now: measure:obs:state_count.", msg)
        self.assertIn("Invalid --needs on a", self.refused(*argv, "--needs", "state count"))
        self.assertEqual(self.R(*argv, "--needs", "measure:obs:us_ca_state_count, dimension:obs:a | dimension:obs:b")[0],
                         0, self.err)
        self.assertIn("# a needs: measure:obs:us_ca_state_count, dimension:obs:a | dimension:obs:b", self.err)
        (case,) = self.rows("opt_case__")
        self.assertEqual((case["revision"], json.loads(case["extra_json"])["expectedEntities"]),
                         ("2", {"required": ["measure:obs:us_ca_state_count"],
                                "requiredAnyOf": [["dimension:obs:a", "dimension:obs:b"]]}))
        (c,) = map(json.loads, (self.set / "cases.jsonl").read_text().splitlines())
        self.assertEqual((c["caseRevision"], c["caseSha"]), (2, case["content_sha"]))

    def test_a_flip_row_carries_the_earlier_candidates_title(self):
        self.baseline()
        for title in ("Send species totals to the species code", "Add a woodpecker field"):
            self.R("candidate", "--targets", "q1" if title[0] == "S" else "q2", "--title", title)
            self.R("measure"), self.R("measure"), self.R("check")
            if title[0] == "S":
                self.R("decide")   # kept: q1 gained
        self.fake.accept_questions = [
            {"qid": "q2", "split": "dev", "role": "target", "moved": "gained", "baseFailures": 2,
             "baseAttempts": 2, "candidateFailures": 0, "candidateAttempts": 2},
            {"qid": "q1", "split": "dev", "role": "other", "moved": "same", "baseFailures": 2,
             "baseAttempts": 2, "candidateFailures": 2, "candidateAttempts": 2}]
        self.R("decide", "--explain", "c1 answered q1 by a doc this edit replaced; restored in the same edit.")
        wf = self.state()["workflow"]
        got = {q["qid"]: (q["flip"], q["flip_title"]) for q in self.questions()
               if q["candidate_id"] == f"{wf}_c2"}
        self.assertEqual(got, {"q1": (f"{wf}_c1", "Send species totals to the species code"), "q2": ("", "")})


class WhatTheCommandsSay(unittest.TestCase):
    """Messages paid run 9b found untrue or missing, each held to what the command does."""

    def test_r_show_prints_what_diagnose_wrote_under_each_cluster_and_names_no_held_out_question(self):
        """The cause and the evidence were only in the run's folder, which the workflow forbids the conductor
        to open. R reads them there and prints them, less any sentence that names a held-out question."""
        import ledger
        with tempfile.TemporaryDirectory() as d:
            run = pathlib.Path(d) / "q-1a"
            run.mkdir()
            ledger.append_findings(run, [{"kind": "issue", "issue_id": "q-1a:species", "qids": ["set-mallard"],
                                          "primary_code": "WRONG-PICK", "owner": "model",
                                          "diagnosis": "common_name has one name per code. The model names no full species.",
                                          "evidence": "Mallard is short 1,948 birds. The pass on set-held-one shows it."}])
            with mock.patch.object(record, "run_dir", lambda a, label: pathlib.Path(d) / label):
                got = record.cluster_words(None, ["q-1a", "q-absent"], {"set-held-one"})
        self.assertEqual(got, {"q-1a:species": {"diagnosis": "common_name has one name per code. The model names no full species.",
                                                "evidence": "Mallard is short 1,948 birds."}})
        # By its id less the set's prefix too.
        self.assertEqual(record.without_held_out("Fine. The pass on held-one shows it. Also fine.", {"set-held-one"}),
                         "Fine. Also fine.")

    def test_one_why_for_two_gates_says_the_same_words_are_stored_for_each(self):
        a = argparse.Namespace(why="the city is in no table")
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            record.past_gate(a, "search_open", "two findings are open.", "try them first")
            record.past_gate(a, "max_tries", "ten were tried.", "end the run")
        first, second = err.getvalue().strip().splitlines()
        self.assertNotIn("went past", first)
        self.assertIn("This command went past 2 gates on one --why, so the same words are stored for each", second)
        self.assertIn(refusals.GATE_WORDS["search_open"], second)
        self.assertIn("Each gate needs its own reason", second)

    def test_a_refused_gate_says_what_was_recorded(self):
        a = argparse.Namespace(why="")
        with self.assertRaises(refusals.Refused) as e:
            record.past_gate(a, "search_open", "two findings are open.", "try them first")
        self.assertIn("Nothing is recorded.", str(e.exception))
        with self.assertRaises(refusals.Refused) as e:
            record.past_gate(a, "search_open", "the searches do not reach it.", "fix",
                        kept="The search check it just made is recorded. No answer run was started.")
        self.assertNotIn("Nothing is recorded", str(e.exception))
        self.assertIn("The search check it just made is recorded", str(e.exception))

    def test_the_routes_line_promises_only_what_r_measure_does(self):
        said = record.routes_words(argparse.Namespace(set_dir=pathlib.Path("/s")), {"written": {"a": "reproduces"},
                                                                                "not_written": ["b"]})
        self.assertNotIn("the next R measure of the edit asks again", said)
        self.assertIn("asks the golden agent again only when the edit's fields change", said)
        self.assertIn("golden_routes.py rewrite --set /s --qid b", said)

    def test_an_overfit_note_names_a_few_siblings_and_counts_the_rest(self):
        """A definition most of the set rests on made 51 questions siblings, and R end named them all."""
        work = [f"w{i:02d}" for i in range(51)]
        note = {"id": "c4", "kind": "define", "note": "held", "siblings": [*work, "h1", "h2"], "kept_at": "answer",
                "touched": ["the definition season"], "why": ""}
        with mock.patch.object(record, "overfit_notes", lambda a, st: [note]), \
                mock.patch.object(record, "case_splits", lambda d: {**{q: "dev" for q in work}, "h1": "holdout", "h2": "holdout"}):
            said = record.overfit_words(argparse.Namespace(set_dir=None), None)
        self.assertIn("w00, w01, w02, w03, w04, w05, 45 more working, 2 held out; they rest on the definition season", said)
        self.assertNotIn("w06", said)


class OneDecisionWriterTest(Base):
    """P2-c: every decision is written by one function through the boxes Store, whoever made it. So an
    ordinary quality decision R decide recorded has its id, its Comparison, both lists of Scorecards, the
    rule whole with its version, the candidate's aims and every condition's outcome, and it can be made again
    from the record (the reviewer's test)."""

    def kept(self) -> tuple[str, dict]:
        """One quality candidate measured on fixture runs and kept by the real keep rule (accept.py itself)."""
        self.fake.real_accept = True
        self.R("begin", "--task", "improve-quality", "--target", TARGET)
        wf = self.state()["workflow"]
        base = {**{q: "match" for q in QIDS}, "q1": "no_match", "q2": "no_match"}
        self.fake.default = dict(base)
        for lab in ("2a", "2b", *(f"c1r{r}c{i}" for r in (1, 2) for i in (1, 2, 3))):
            self.fake.verdicts[f"q-{wf}-{lab}"] = {q: "match" for q in QIDS}
            self.fake.run_meta[f"q-{wf}-{lab}"] = {"modelSha": "edit", "modelGitSha": "edit"}
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("candidate", "--targets", "q1,q2", "--title", "t")
        self.R("measure"), self.R("measure"), self.R("check")
        self.R("decide", "--no-auto")
        while self.state()["candidates"]["1"]["last"] == "open":
            while record.next_rerun(self.state()["candidates"]["1"]):
                self.assertEqual(self.R("measure", "--rerun")[0], 0)
            self.R("decide", "--no-auto")
        self.assertEqual(self.state()["candidates"]["1"]["last"], "kept")
        (d,) = [r for r in self.rows("opt_decision__") if r["result"] == "kept"]
        return wf, d

    def test_a_recorded_quality_decision_holds_what_it_takes_to_make_it_again(self):
        from boxes import decide as decide_box
        from boxes.store import Store
        wf, d = self.kept()
        self.assertEqual(d["candidate_id"], f"{wf}_c1")
        for column in ("decision_id", "comparison_id", "rule_json", "conditions_json", "aims_json", "detail"):
            self.assertTrue(d[column], column)
        rule = json.loads(d["rule_json"])
        self.assertEqual((d["rule"], d["rule_version"], rule["version"]),
                         (rule["name"], str(accept_py.KEEP_RULE_VERSION), accept_py.KEEP_RULE_VERSION))
        self.assertEqual(json.loads(d["aims_json"]), ["q1", "q2"])
        conds = {x["name"]: x["held"] for x in json.loads(d["conditions_json"])}
        self.assertEqual(set(conds.values()), {True})
        self.assertEqual(sorted(conds), sorted(n for n, _ in decide_box.keep_answer.RULE_NAMES))
        # Every decision of the candidate has the same shape: the one that asked for reruns too.
        for row in self.rows("opt_decision__"):
            self.assertTrue(row["decision_id"] and row["rule_json"] and row["conditions_json"], row["reason"])
        # The Comparison it read is in the record with every Scorecard of both sides.
        st = Store(self.out, TARGET)
        c = st.comparison(d["comparison_id"])
        self.assertTrue(len(c.base_scorecard_ids) >= 2 and len(c.candidate_scorecard_ids) >= 2)
        for sid in (*c.base_scorecard_ids, *c.candidate_scorecard_ids):
            self.assertTrue(st.measurement(st.scorecard(sid).measurement_id).items, sid)
        # Read back, it is the Decision that was made.
        back = st.decision(d["decision_id"])
        self.assertEqual((back.id, back.result, decide_box.reason_code(back)),
                         (d["decision_id"], "kept", "keep_rule_held"))

    def test_a_resume_refuses_a_record_written_before_the_one_writer_and_says_to_start_a_new_one(self):
        # Nothing reads the older shape: a resume reads what the writer stores, and refuses an older record.
        wf, d = self.kept()
        f = next(x for x in self.out.glob("opt_decision__*.csv") if d["decision_id"] in x.read_text())
        rows = list(csv.DictReader(f.open()))
        with f.open("w", newline="") as h:
            w = csv.DictWriter(h, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows({**r, "decision_id": "", "lost_json": "", "rule_json": ""} for r in rows)
        (self.out / "state.json").unlink()
        with self.assertRaises(SystemExit) as e:
            self.R("begin", "--resume", wf, "--rows", str(self.out), "--target", TARGET)
        self.assertIn("written before every decision had one writer", str(e.exception))
        self.assertIn("start a new record", str(e.exception))

    def test_a_resume_reads_the_rule_version_from_the_decision(self):
        # Round 2's "not kept": after a resume the keep rule's version read as 1, so R candidate --reopen
        # could say "the keep rule changed" when it did not.
        wf, d = self.kept()
        self.assertEqual(self.state()["candidates"]["1"]["rule_version"], accept_py.KEEP_RULE_VERSION)
        self.resume()
        self.assertEqual(self.state()["candidates"]["1"]["rule_version"], accept_py.KEEP_RULE_VERSION)

    def test_a_candidate_dropped_by_hand_is_a_stored_decision_with_its_reason_and_no_private_note(self):
        # R reject applies no rule: a person or the conductor drops the candidate. It is a decision all the
        # same, written by the one writer, never kept, and the note written beside it stays out of the rows.
        self.baseline()
        self.R("candidate", "--targets", "q1", "--title", "t")
        self.R("reject", "--reason", "trade", "--note", "a private note about a customer")
        (d,) = self.rows("opt_decision__")
        self.assertEqual((d["rule"], d["result"], d["reason"], d["instrument"], d["comparison_id"]),
                         ("stated", "dropped", "trade", "answer", ""))
        self.assertTrue(d["decision_id"] and d["rule_json"] and json.loads(d["conditions_json"])[0]["held"] is False)
        self.assertEqual(json.loads(d["aims_json"]), ["q1"])
        for f in self.out.glob("opt_*.csv"):
            self.assertNotIn("a private note", f.read_text(), f.name)
        from boxes.store import Store
        wf = self.state()["workflow"]
        self.assertIn(("decision", d["decision_id"]), Store(self.out, TARGET).lineage(f"{wf}_c1"))
        (ev,) = [e for e in self.rows("opt_candidate_event__") if e["event"] == "dropped"]
        self.assertEqual(ev["reason"], d["reason"])

    def test_the_lineage_of_a_candidate_reaches_its_decisions(self):
        from boxes.store import Store
        wf, d = self.kept()
        st = Store(self.out, TARGET)
        mine = [r["decision_id"] for r in self.rows("opt_decision__") if r["candidate_id"] == f"{wf}_c1"]
        self.assertTrue(len(mine) >= 2)
        self.assertEqual(sorted(i for t, i in st.lineage(f"{wf}_c1") if t == "decision"), sorted(mine))
        c = st.comparison(d["comparison_id"])
        self.assertIn(("decision", d["decision_id"]), st.lineage(c.candidate_scorecard_ids[0]))

    def test_redoing_an_ordinary_recorded_quality_decision_makes_a_new_one(self):
        # The reviewer's test. Redo under a keep rule with no more reruns allowed: nothing is measured
        # again, and the candidate gets a new decision beside the old one.
        import box
        from boxes.store import Store
        wf, d = self.kept()
        st = Store(self.out, TARGET)
        sid = st.comparison(d["comparison_id"]).candidate_scorecard_ids[0]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(box.main(["redo", "--record", str(self.out), "--scorecard", sid, "--final"]), 0,
                             out.getvalue())
        self.assertIn(f"(was {d['decision_id']})", out.getvalue())
        made = re.search(rf"decided (dc-[0-9a-f]+): .*\(was {d['decision_id']}\)", out.getvalue())[1]
        (new,) = st.rows("decision", decision_id=made)
        self.assertEqual((new["result"], new["reason"], new["rule_version"]),
                         ("kept", "keep_rule_held", accept_py.KEEP_RULE_VERSION))
        self.assertTrue(json.loads(new["rule_json"])["conditions"][0]["params"]["final"])
        self.assertNotEqual(new["round"], int(d["round"]))
        # The old decision is still there, and both are in the candidate's lineage.
        self.assertEqual({d["decision_id"], new["decision_id"]} - {i for t, i in st.lineage(f"{wf}_c1")}, set())


if __name__ == "__main__":
    unittest.main()


class SharedTablesTest(unittest.TestCase):
    """Record shape 2: rows of several kinds share a stored table (record_schema.MERGED_INTO, the one map). A writer and a
    reader name the kind; the stored table, the history model and every document name the table."""

    def test_a_kind_is_written_into_its_table_and_read_back_as_written(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        row = {"workflow_run_id": "w", "seq": 2, "event": "ended", "task": "measure-quality", "status": "done"}
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(d, "step", "w_2_e", [row])
            record_io.write(d, "candidate_event", "w_c1_op", [{"candidate_id": "w_c1", "event": "open", "workflow_run_id": "w"}])
        self.assertEqual(sorted(f.name for f in d.glob("opt_*.csv")),
                         ["opt_workflow_event__ce_w_c1_op.csv", "opt_workflow_event__st_w_2_e.csv"])
        (got,) = record_io.read_rows(d, "step")
        self.assertEqual((got["key"], got["seq"], got["status"]), ("w|2|ended", "2", "done"))
        self.assertNotIn(record_schema.FROM_TABLE, got)
        stored = {r[record_schema.FROM_TABLE]: r for r in record_io.read_rows(d, "workflow_event")}
        self.assertEqual(stored["step"]["key"], "step|w|2|ended")
        self.assertEqual(stored["candidate_event"]["kind_key"], "w_c1|open")

    def test_the_map_is_one_and_every_stored_table_holds_its_kinds_columns(self):
        for kind, table in record_schema.MERGED_INTO.items():
            self.assertIn(table, record_schema.SCHEMA)
            self.assertTrue(kind not in record_schema.SCHEMA or kind == table, kind)
            have = {c: t for c, t, _ in record_schema.SCHEMA[table][1]}
            for c, t, _ in record_schema.ROW_KINDS[kind][1]:
                self.assertEqual(have.get(c), t, f"{kind}.{c} in {table}")
        self.assertEqual(set(record_schema.KIND_CODE), set(record_schema.MERGED_INTO))
        self.assertEqual(len(set(record_schema.KIND_CODE.values())), len(record_schema.KIND_CODE))
        self.assertEqual(len(record_schema.SCHEMA), 46)

    def test_an_older_record_is_refused_never_read_in_part(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        (d / "opt_step__w_1_b_mq.csv").write_text("key,workflow_run_id,seq,event\nw|1|started,w,1,started\n")
        with self.assertRaises(record_io.OlderRecord) as e:
            record_io.read_rows(d, "step")
        self.assertIn("start a new record", str(e.exception))
        # Record shape 3: a table whose rows are now columns of another row is refused the same way.
        (d / "opt_step__w_1_b_mq.csv").unlink()
        (d / "opt_set_audit__w.csv").write_text("key,workflow_run_id\nw,w\n")
        with self.assertRaises(record_io.OlderRecord) as e:
            record_io.read_rows(d, "workflow")
        self.assertIn("start a new record", str(e.exception))

    def test_the_history_model_names_only_stored_tables(self):
        import history_model
        for name in (*history_model.STATIC_MODELS, "record.local.malloy", "record.hosted.malloy"):
            text = (history_model.PACKAGE_TEMPLATE / name).read_text()
            for kind, table in record_schema.MERGED_INTO.items():
                if kind == table:
                    continue
                self.assertNotRegex(text, rf"(source:\s+{kind}\b|\bis\s+{kind}\b\s*(extend|->|on\b|$))",
                                    f"{name} reads `{kind}` as a source: read {table} where from_table = '{kind}'")

    def test_recording_md_lists_the_stored_tables_as_record_schema_has_them(self):
        text = record_schema.STORAGE_DOC.read_text()
        a, b = text.index(record_schema.STORAGE_BEGIN), text.index(record_schema.STORAGE_END) + len(record_schema.STORAGE_END)
        self.assertEqual(text[a:b], record_schema.storage_reference(),
                         "recording.md's table of stored tables is stale. Fix: python3 -c 'import record_schema; "
                         "record_schema.write_storage_reference()' in eval-loop/scripts")

    def test_a_stale_table_is_written_again_and_the_page_around_it_kept(self):
        page = record_schema.STORAGE_DOC.read_text()
        with tempfile.TemporaryDirectory() as t:
            doc = pathlib.Path(t) / "recording.md"
            doc.write_text(page.replace(record_schema.STORAGE_END, "| `gone` | key | 1 | |\n" + record_schema.STORAGE_END))
            with mock.patch.object(record_schema, "STORAGE_DOC", doc):
                record_schema.write_storage_reference()
            self.assertEqual(doc.read_text(), page)
