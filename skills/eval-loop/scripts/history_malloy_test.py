"""The history model checked through Malloy: a record the real writers made, the
package history_model.py builds over it, and the rows a real Publisher returns
for the views the app runs (history_server.py). No DuckDB command is needed.

The record is record_test.SearchFirstTest's search loop, run with its fake
servers: the base's search check, one change dropped at search, one kept that
reaches the bar, then the answer check of the kept change, which ends the
search phase with a search finding open and says why. It is copied twice:
while the kept change waits for its answer check, and after it. A second
loop keeps two changes at search, and their answer check loses a question.
"""
from __future__ import annotations

import argparse
import contextlib
import csv
import dataclasses
import io
import functools
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import golden_audit  # noqa: E402
import history_model  # noqa: E402
import history_model_test  # noqa: E402
import history_server  # noqa: E402
import pull_set  # noqa: E402
import read_pages  # noqa: E402
import record  # noqa: E402
import record_io  # noqa: E402
import record_schema  # noqa: E402
import record_test  # noqa: E402

TARGET = record_test.TARGET


class _Loop(record_test.SearchFirstTest):
    """The steps of record_test's search-first test, without its asserts, copying R's out folder twice. Named
    with a leading underscore and kept out of the module's tests (load_tests): it is a fixture, not a test."""

    def runTest(self):
        pass

    @contextlib.contextmanager
    def model_repo(self):
        """A git repo holding the model's file, which R reads as the model repo while the block runs."""
        repo = self.tmp / "repo"
        (repo / "model").mkdir(parents=True)
        (repo / "model" / "m.malloy").write_text("source: s is t\n")
        env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
        for args in (["init", "-q", "-b", "main"], ["add", "-A"], ["commit", "-qm", "base"]):
            subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, env=env)
        with mock.patch.object(record, "model_repo", lambda a: repo / "model"):
            yield repo / "model"

    def make(self, wait: pathlib.Path, done: pathlib.Path) -> str:
        self.baseline()
        wf = self.state()["workflow"]
        self.R("measure", "--search")
        self.R("candidate", "--targets", "q3", "--title", "bad")
        self.served = "bad"
        self.R("measure", "--search")
        self.served = "base"
        # The kept change's edit is made in a model repo, so R measure --search stores its diff when search keeps it.
        with self.model_repo() as model:
            self.R("candidate", "--targets", "q0,q1,q2", "--title", "good")
            (model / "m.malloy").write_text("source: s is t extend { dimension: region is 'good' }\n")
            self.served = "good"
            self.R("measure", "--search")
        shutil.copytree(self.out, wait)
        self.fake.accept_rules = {"score rises": {"ok": True, "detail": "net +3"}, "no held-out question broke": {"ok": True}}
        self.fake.accept_score = {"rise": 0.3, "gained": ["q0", "q1", "q2"], "lost": [], "net": 3}
        for side in "ab":
            # The package's content hash is the one the kept change's search check read: one model version.
            self.fake.run_meta[f"q-{wf}-2{side}-k"] = {"modelSha": "hash-good", "packageSha": "hash-good"}
        # The city's finding is still open: the answer check ends the search phase only with a reason.
        self.R("measure", "--why", ENDED_WHY)
        self.R("measure"), self.R("check"), self.R("decide")
        shutil.copytree(self.out, done)
        return wf


# Why the search loop's answer check went ahead with a search finding open.
ENDED_WHY = "the city is in no table, so no search edit can find it"


class _ConfirmLost(record_test.SearchFirstTest):
    """record_test's confirm check that loses a question: two changes kept at search, then their answer check
    loses q3, which drops both. A fixture, not a test."""

    def runTest(self):
        pass

    def make(self, dest: pathlib.Path) -> str:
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
        shutil.copytree(self.out, dest)
        return wf


class _Probed(record_test.SearchFirstTest):
    """A run whose base search check was made again from a search probe's tries: the server searches another
    way than the stored tries did, so `R measure --search --probe` asks one agent a question for its
    searches (a fake agent here) and the check sends those. A fixture, not a test."""

    def runTest(self):
        pass

    def make(self, dest: pathlib.Path) -> str:
        from boxes import pin
        self.questions()
        self.probe_agent()
        self.baseline()
        wf = self.state()["workflow"]
        plain = pin.subject
        with mock.patch.object(pin, "subject", lambda server: dataclasses.replace(plain(server),
                                                                                 search_mode="lexical+model")):
            self.R("measure", "--search")
            self.R("measure", "--search", "--probe")
        shutil.copytree(self.out, dest)
        return wf


def package(rows: pathlib.Path, home: pathlib.Path) -> pathlib.Path:
    """A fixture's stored rows: R's batches in `rows` stored in <home>/rows by the real local writer
    (record.local_load), as R push stores them. The server serves them in the history package in turn."""
    return history_server.store(rows, home / "rows")


def fixture(name: str, *writers) -> pathlib.Path:
    """A record history_model_test's fixture writers make (target `t`), as a folder of R's CSVs."""
    d = TMP / f"rows-{name}"
    d.mkdir()
    with contextlib.redirect_stdout(io.StringIO()):
        for w in writers:
            w(d)
    return d


def voided_try(d: pathlib.Path) -> None:
    """three_checks, with try b of the kept change's check voided."""
    wf = "t_2612100000"
    history_model_test.three_checks(d)
    history_model_test.write(d, "measurement_void", [{"run_id": f"q-{wf}-2b", "workflow_run_id": wf, "by": "a person",
                                                      "at": "2026-12-10T05:00:00+00:00", "why": "ran on the wrong model"}])
    history_model_test.write(d, "check_run", [{"workflow_run_id": wf, "check_n": n, "side": sd, "position": 0,
                                               "run_id": f"q-{wf}-{n}{sd}"} for n in (1, 2, 3) for sd in "ab"])


AUDIT_FOUND = ("a Bash call of the conductor named the sealed held-out goldens (held-out/) "
               "(agent-1.jsonl line 262, call toolu_1)")


def void_run(d: pathlib.Path) -> None:
    """three_checks, as an improve run the golden audit voided: its step ended stopped, golden_read, with what
    the audit found on the step's row (paid run 9: R end now stores it)."""
    wf = "t_2612100000"
    history_model_test.three_checks(d)
    history_model_test.write(d, "check_run", [{"workflow_run_id": wf, "check_n": n, "side": sd, "position": 0,
                                               "run_id": f"q-{wf}-{n}{sd}"} for n in (1, 2, 3) for sd in "ab"])
    history_model_test.write(d, "workflow", [{"workflow_run_id": wf, "origin": "local",
                                              "started_at": "2026-12-10T00:00:00+00:00"}])
    step = {"workflow_run_id": wf, "seq": 1, "task": "improve-quality", "kind": "improve_quality", "command": False}
    history_model_test.write(d, "step", [
        {**step, "event": "started", "at": "2026-12-10T00:00:00+00:00"},
        {**step, "event": "ended", "at": "2026-12-10T06:00:00+00:00", "status": "stopped", "reason": "golden_read",
         "why": AUDIT_FOUND}])


def pulled_set(d: pathlib.Path) -> None:
    """A stored set (set_store_test's four questions) whose newest set version, the set the latest run
    measured, names ONE of them and pins its golden as it was then (revision 2). Stored since: the other three
    questions, and a repair of that golden (revision 3)."""
    import set_store
    import set_store_test
    src = d.parent / "pulled-src"
    set_store_test.make_set(src)
    rows = set_store.rows_from_set(src, "t", "w1", "2026-12-10T00:00:00+00:00")
    for t, rs in rows.items():
        history_model_test.write(d, t, [dict(r) for r in rs])
    measured = next(g for g in rows["golden"] if g["qid"] == "t-scalar")
    at = "2026-12-10T01:00:00+00:00"
    # The hashes the member pins are the stored rows' own.
    sha = {t: next(r["content_sha"] for r in record_io.read_rows(d, t) if r["qid"] == "t-scalar") for t in ("case", "golden")}
    history_model_test.write(d, "set_version", [{"target": "t", "set_sha": "s1", "workflow_run_id": "w1", "at": at,
                                                "questions": 1, "dev": 1}])
    history_model_test.write(d, "set_member", [{"target": "t", "set_sha": "s1", "qid": "t-scalar", "workflow_run_id": "w1",
                                               "split": "dev", "state": "selected",
                                               "case_sha": sha["case"], "golden_sha": sha["golden"]}])
    history_model_test.write(d, "golden", [{**measured, "revision": int(measured["revision"]) + 1, "status": "repaired", "workflow_run_id": "w2",
                                           "at": "2026-12-11T00:00:00+00:00", "value_json": json.dumps({"n": 99})}])


# What `with_golden_content` plants in a record: a golden's value, queries and rows, and a judge's reason.
PLANTED = {"value_json": '{"total": 4477119}', "canonical_query": "run: orders -> { aggregate: planted_canonical }",
           "verify_query": "run: orders -> { aggregate: planted_verify }",
           "golden_json": '{"rubric": "planted rubric 55301"}', "record_json": '{"truthRows": [{"total": 4477119}]}',
           "agreement_note": "planted agreement note", "needs_review_because": "planted review reason",
           "judge_reason": "the golden says 4477119 and the answer says 12", "judge_votes": "planted votes 88123"}


def with_golden_content(src: pathlib.Path, dest: pathlib.Path) -> None:
    """A record, with every golden's content columns and every verdict's judge reason set to PLANTED: text
    a test can look for in whatever a reader fetched."""
    import csv
    shutil.copytree(src, dest)
    with contextlib.redirect_stdout(io.StringIO()):
        for f in dest.glob(f"{record_schema.PREFIX}golden__*.csv"):
            rows = list(csv.DictReader(f.open()))
            record_io.write_csv(f, list(rows[0]), [{**r, **{c: v for c, v in PLANTED.items() if c in r}} for r in rows])
        for f in dest.glob(f"{record_schema.PREFIX}verdict__*.csv"):
            rows = list(csv.DictReader(f.open()))
            out = []
            for r in rows:
                d = json.loads(r.get("detail_json") or "{}")
                if isinstance(d.get("judge"), dict):
                    d["judge"]["reason"] = PLANTED["judge_reason"]
                if "reason" in d:
                    d["reason"] = PLANTED["judge_reason"]
                out.append({**r, "judge_reason": PLANTED["judge_reason"], "judge_votes": PLANTED["judge_votes"],
                            "detail_json": json.dumps(d, sort_keys=True)})
            record_io.write_csv(f, list(rows[0]), out)


TMP: pathlib.Path
SERVER: history_server.Served | None = None
WF = ""
LOST_WF = ""
PROBED_WF = ""
DECIDED = ""
DECIDED_R = ""


def setUpModule():
    """One Publisher for every test here, serving: the search loop's record while its kept change waits for its
    answer check (`wait`) and after it (`done`), and history_model_test's fixtures (target `t`)."""
    global TMP, SERVER, WF, LOST_WF, PROBED_WF, DECIDED, DECIDED_R
    history_server.need_server(unittest.TestCase)
    TMP = pathlib.Path(tempfile.mkdtemp())
    loop = _Loop()
    loop.setUp()
    try:
        WF = loop.make(TMP / "out-wait", TMP / "out-done")
    finally:
        loop.tearDown()
    lost = _ConfirmLost()
    lost.setUp()
    try:
        LOST_WF = lost.make(TMP / "out-lost")
    finally:
        lost.tearDown()
    probed = _Probed()
    probed.setUp()
    try:
        PROBED_WF = probed.make(TMP / "out-probed")
    finally:
        probed.tearDown()
        probed.doCleanups()   # the fake probe agent is taken out again
    decided = _Decided()
    decided.setUp()
    try:
        DECIDED = decided.make(TMP / "out-decided")
        DECIDED_R = DECIDED
        repaired_golden(TMP / "out-decided", TMP / "out-repaired")
        repaired_golden(TMP / "out-decided", TMP / "out-stored-late", revision=1)
    finally:
        decided.tearDown()
    search_again(TMP / "out-done", TMP / "out-again")
    two = _TwoMeasures()
    two.setUp()
    try:
        two.make(TMP / "out-two")
    finally:
        two.tearDown()
    fixtures = {"wait": package(TMP / "out-wait", TMP / "wait"), "done": package(TMP / "out-done", TMP / "done"),
                "two": package(TMP / "out-two", TMP / "two"), "lost": package(TMP / "out-lost", TMP / "lost"),
                "decided": package(TMP / "out-decided", TMP / "decided"),
                "again": package(TMP / "out-again", TMP / "again"),
                "stored_late": package(TMP / "out-stored-late", TMP / "stored_late"),
                "repaired": package(TMP / "out-repaired", TMP / "repaired"),
                "probed": package(TMP / "out-probed", TMP / "probed")}
    with_golden_content(TMP / "out-done", TMP / "out-content")
    fixtures["content"] = package(TMP / "out-content", TMP / "content")
    for name, writers in FIXTURES.items():
        fixtures[name] = package(fixture(name, *writers), TMP / name)
    fixtures["types"] = package(fixture("types", typed_rows), TMP / "types")
    # Records whose facts were filled as they were written, never again: stored as they are (no refill).
    for name, writer in (("silent", silent_run), ("cut_off", cut_off), ("run_only", run_only), ("decided_elsewhere", decided_elsewhere)):
        fixtures[name] = history_server.store(fixture(name, writer), TMP / name / "rows", refill=False)
    fixtures["pulled"] = package(fixture("pulled", pulled_set), TMP / "pulled")
    SERVER = history_server.Served(TMP / "server", fixtures)


def tearDownModule():
    if SERVER:
        SERVER.stop()
    shutil.rmtree(TMP, ignore_errors=True)


def typed_rows(d: pathlib.Path) -> None:
    """One step row with an integer, a boolean and a timestamp with an offset, as R writes them (text, in CSV)."""
    record_io.write(d, "step", "typed", [{"workflow_run_id": "w_typed", "target": "t", "seq": 3, "event": "started",
                                       "task": "measure-quality", "kind": "measure_quality", "command": True,
                                       "at": "2026-12-12T10:00:00+02:00"}])


def a_flip(d: pathlib.Path) -> None:
    """One flip in the kept change's check: q3 right on try a, wrong on try b, classified."""
    wf = "t_2612100000"
    history_model_test.write(d, "flip", [{"workflow_run_id": wf, "check_n": 2, "run_a": f"q-{wf}-2a",
                                          "run_b": f"q-{wf}-2b", "qid": "q3", "split": "dev", "verdict_a": "match",
                                          "verdict_b": "no_match", "cause": "answerer_slip", "dimension": "population"}])


def try_in_parts(d: pathlib.Path) -> None:
    """One try measured in two parts, r_a1 and r_a2."""
    base = {"target": "t", "workflow_run_id": "w1"}
    record_io.write(d, "measurement", "m", [{**base, "run_id": rid, "kind": "quality", "role": "", "check_n": 1, "side": "a",
                                          "started_at": "2026-12-01T00:00:00"} for rid in ("r_a2", "r_a1")])
    history_model_test.write_answers(d, [{**base, "run_id": rid, "qid": q, "attempt": 0, "outcome": "fail"}
                                         for rid, q in (("r_a1", "q1"), ("r_a1", "q2"), ("r_a2", "q3"))])


# Each answer's outcome, what search delivered, and the entities it needed and found.
GROUPED = (("q1", "pass", "complete", 2, 2), ("q2", "fail", "short", 2, 1), ("q3", "near", "short", 3, 2),
           ("q4", "unsure", "complete", 1, 1), ("q5", "near", "not_checkable", None, None),
           ("q6", "none", "complete", 2, 2), ("q7", "not_counted", "short", 2, 0))


def search_groups(d: pathlib.Path) -> None:
    """One measurement whose answers fall in every search group, a near match and an unsure one included."""
    history_model_test.write(d, "measurement", [{"run_id": "r", "workflow_run_id": "w1", "kind": "quality", "role": "",
                                                 "started_at": "2026-12-01T00:00:00"}])
    history_model_test.write(d, "answer", [{"run_id": "r", "qid": q, "attempt": 0, "outcome": o, "retrieval": s,
                                            "retrieval_needed": n, "retrieval_found": f} for q, o, s, n, f in GROUPED])


def verdict_words(d: pathlib.Path) -> None:
    """Answers the judges disagreed on, were not sure of, left with one vote, a near match, and one not counted."""
    history_model_test.write(d, "answer", [{"run_id": "r", "qid": q, "attempt": 0, "verdict": v, "outcome": o,
                                            "judge_agree": g} for q, v, o, g in (
        ("q1", "needs_human", "unsure", "false"), ("q2", "near_match", "near", ""), ("q3", "needs_human", "unsure", "true"),
        ("q4", "needs_human", "unsure", ""), ("q5", "match", "not_counted", "true"))])


def later_runs(d: pathlib.Path) -> None:
    """three_checks, then three complete runs answering q9: a baseline that failed it, the kept change's that
    passed it, and the dropped change's that failed it."""
    history_model_test.three_checks(d)
    history_model_test.write(d, "measurement", [
        {"run_id": r, "workflow_run_id": "t_2612100000", "kind": "quality", "role": role, "candidate_id": c,
         "content_hash": h, "status": "complete", "started_at": f"2026-12-10T0{n}:00:00+00:00"}
        for r, role, c, h, n in (("s1", "baseline", "", "h0", 5), ("s2", "candidate", "t_2612100000_c1", "h1", 6),
                                 ("s3", "candidate", "t_2612100000_c2", "h2", 7))])
    history_model_test.write(d, "answer", [{"run_id": r, "qid": "q9", "attempt": 0, "outcome": o}
                                           for r, o in (("s1", "fail"), ("s2", "pass"), ("s3", "fail"))])


class _TwoMeasures(record_test.Base):
    """Two measure-quality runs of one model: q3 wrong in both, q1 wrong in the second. A fixture, not a test."""

    def runTest(self):
        pass

    def make(self, dest: pathlib.Path) -> None:
        self.fake.default = {**{q: "match" for q in record_test.QIDS}, "q3": "no_match"}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        self.R("end")
        self.fake.default = {**{q: "match" for q in record_test.QIDS}, "q1": "no_match", "q3": "no_match"}
        self.R("begin", "--task", "measure-quality", "--target", TARGET)
        self.R("measure")
        shutil.copytree(self.out, dest)


class _Decided(record_test.Base):
    """record_test's DecisionTest: a candidate kept on its second round, with q3 lost, wrong on one try with it
    and a near match on another. A fixture, not a test."""

    def runTest(self):
        pass

    def make(self, dest: pathlib.Path) -> str:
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
        shutil.copytree(self.out, dest)
        return self.state()["candidates"]["1"]["id"]


def repaired_golden(src: pathlib.Path, dest: pathlib.Path, revision: int = 2) -> None:
    """The decided record, with q1's golden repaired by an agent a second before the last decision: after the
    base's first run, which started a minute before it (the fake answerer records no start). With
    `revision` 1, the stored row is the revision the base's own tries read: a golden repaired before the
    run, which the record first stored during it."""
    import csv
    import datetime
    shutil.copytree(src, dest)
    last = max((r for f in dest.glob(f"{record_schema.PREFIX}decision__*.csv") for r in csv.DictReader(f.open())),
               key=lambda r: int(r["round"]))
    at = datetime.datetime.fromisoformat(last["at"].replace("Z", "+00:00")) - datetime.timedelta(seconds=1)
    started = (at - datetime.timedelta(seconds=59)).isoformat()
    for f in dest.glob(f"{record_schema.PREFIX}measurement__*.csv"):
        rows = list(csv.DictReader(f.open()))
        record_io.write_csv(f, list(rows[0]), [{**r, "started_at": r["started_at"] or started} for r in rows])
    with contextlib.redirect_stdout(io.StringIO()):
        if revision == 1:
            # Every try read revision 1, as a real answer run records it (the fake answerer records none).
            for f in dest.glob(f"{record_schema.PREFIX}verdict__*.csv"):
                rows = list(csv.DictReader(f.open()))
                if rows and "golden_revision" in rows[0]:
                    record_io.write_csv(f, list(rows[0]), [{**r, "golden_revision": "1"} for r in rows])
        record_io.write(dest, "golden", "repaired", [{"target": last["target"], "qid": "q1", "revision": revision,
                                                   "status": "repaired", "at": at.isoformat(), "kind": "value",
                                                   "value_json": "{}"}], strict=False)


def edits(d: pathlib.Path) -> None:
    """A flaw planted for a demo, a change that undoes it, and a box candidate's edit with no full measurement."""
    w = history_model_test.write
    w(d, "candidate", [{"candidate_id": "w1_c2", "workflow_run_id": "w1", "kind": "quality", "n": 2},
                       {"candidate_id": "w1_c3", "workflow_run_id": "w1", "kind": "quality", "n": 3,
                        "base_subject_id": "sj-1"}])
    w(d, "model_edit", [{"edit_id": "w1_planted", "workflow_run_id": "w1", "kind": "planted", "at": "2026-12-01T00:00:00"},
                        {"edit_id": "w1_c2", "candidate_id": "w1_c2", "workflow_run_id": "w1", "kind": "candidate",
                         "undoes": "w1_planted", "at": "2026-12-01T01:00:00"},
                        {"edit_id": "w1_c3", "candidate_id": "w1_c3", "workflow_run_id": "w1", "kind": "candidate",
                         "at": "2026-12-01T02:00:00"}])


def decisions(d: pathlib.Path) -> None:
    """One candidate decided by the search check, by the answer rule, and by a latency confirm."""
    history_model_test.write(d, "decision", [
        {"decision_id": f"d-{i}", "candidate_id": "w1_c1", "workflow_run_id": "w1", "instrument": inst, "round": n,
         "result": "kept", "at": f"2026-12-01T0{n}:00:00"} for i, (inst, n) in enumerate((("search", 1), ("answer", 2),
                                                                                        ("replay", 3)))])


# ---- The latency and before-and-after families: fixtures from history_model_test's writers ----
LWF = "t_2612100000"


def latency_run(d: pathlib.Path) -> None:
    """history_model_test.latency_run, with each confirm's Comparison as the converter stores it."""
    history_model_test.latency_run(d)
    history_model_test.write_confirms(d)


def latency_band(d: pathlib.Path) -> None:
    """latency_run, with the kept change's confirm replay recording a band of 0.3 and a floor of 50 ms."""
    history_model_test.latency_run(d)
    history_model_test.write(d, "measurement", [{"run_id": f"l-{LWF}-3", "workflow_run_id": LWF, "kind": "latency",
                                                 "role": "confirm", "candidate_id": f"{LWF}_c2", "selection": "all",
                                                 "status": "complete", "started_at": "2026-12-10T03:00:00+00:00",
                                                 "latency_band": 0.3, "min_delta_ms": 50}])
    history_model_test.write_confirms(d)


def latency_kept_unreplayed(d: pathlib.Path) -> None:
    """latency_run, and c3 kept with no replay of its own."""
    history_model_test.latency_run(d)
    history_model_test.write(d, "candidate", [{"candidate_id": f"{LWF}_c3", "workflow_run_id": LWF, "kind": "latency",
                                               "n": 3, "title": "edit 3"}])
    history_model_test.write(d, "candidate_event", [{"candidate_id": f"{LWF}_c3", "workflow_run_id": LWF,
                                                     "at": "2026-12-10T04:30:00+00:00", "event": "kept"}])
    history_model_test.write_confirms(d)


def latency_rejected_last(d: pathlib.Path) -> None:
    """latency_run, then a dropped change's replay, the run's newest."""
    history_model_test.latency_run(d)
    history_model_test.write(d, "candidate", [{"candidate_id": f"{LWF}_c3", "workflow_run_id": LWF, "kind": "latency",
                                               "n": 3}])
    history_model_test.write(d, "candidate_event", [{"candidate_id": f"{LWF}_c3", "workflow_run_id": LWF,
                                                     "at": "2026-12-10T05:30:00+00:00", "event": "dropped",
                                                     "reason": "slower"}])
    history_model_test.write(d, "measurement", [{"run_id": f"l-{LWF}-4", "workflow_run_id": LWF, "kind": "latency",
                                                 "role": "confirm", "candidate_id": f"{LWF}_c3", "selection": "all",
                                                 "status": "complete", "started_at": "2026-12-10T05:00:00+00:00"}])
    history_model_test.write(d, "timing", [{"run_id": f"l-{LWF}-4", "workflow_run_id": LWF, "query_id": "q1",
                                            "median_ms": 900.0, "served_from": "database", "times_run": 1}])
    history_model_test.write_confirms(d)


def quality_rerun(d: pathlib.Path) -> None:
    """three_checks, and a rerun of chosen questions, which is not a full measurement."""
    history_model_test.three_checks(d)
    history_model_test.write(d, "measurement", [{"run_id": "rerun", "workflow_run_id": LWF, "kind": "quality",
                                                 "role": "baseline", "rerun": 1, "selection": "rerun",
                                                 "status": "complete", "started_at": "2026-12-10T09:00:00+00:00"}])
    history_model_test.write(d, "answer", [{"run_id": "rerun", "qid": "q1", "attempt": 0, "split": "dev",
                                            "outcome": "pass"}])


def quality_unsure(d: pathlib.Path) -> None:
    """three_checks, with try 1a's wrong answer to q4 one the judges were not sure of."""
    import csv
    history_model_test.three_checks(d)
    mid = history_model_test.ANSWER_RUNS[(d, f"q-{LWF}-1a")]["measurement_id"]
    for f in d.glob(f"{record_schema.PREFIX}verdict__*.csv"):
        rows = list(csv.DictReader(f.open()))
        if (rows[0]["measurement_id"], rows[0]["qid"]) == (mid, "q4"):
            detail = {**json.loads(rows[0]["detail_json"]), "outcome": "unsure"}
            record_io.write_csv(f, list(rows[0]), [{**rows[0], "detail_json": json.dumps(detail), "outcome": "unsure"}])


def model_hashes(d: pathlib.Path) -> None:
    """A quality baseline started after a latency change on another package was kept, its hash the quality
    change's; and one that recorded no hash."""
    w = history_model_test.write
    wf, wl = LWF, "t_2612100500"
    w(d, "candidate", [{"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "kind": "quality", "n": 1},
                       {"candidate_id": f"{wl}_c1", "workflow_run_id": wl, "kind": "latency", "n": 1}])
    w(d, "candidate_event", [
        {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T02:00:00+00:00", "event": "kept"},
        {"candidate_id": f"{wl}_c1", "workflow_run_id": wl, "at": "2026-12-10T06:00:00+00:00", "event": "kept"}])
    base = {"kind": "quality", "selection": "all", "status": "complete", "side": "a"}
    ms = [("q-1", wf, "baseline", "", 1, "t", "h0", "00"), ("q-2", wf, "candidate", f"{wf}_c1", 2, "t", "h1", "01"),
          ("q-3", "t_2612100800", "baseline", "", 1, "t", "h1", "08"),
          ("q-4", "t_2612100900", "baseline", "", 1, "", "", "09")]
    w(d, "measurement", [{**base, "run_id": r, "workflow_run_id": wk, "role": role, "candidate_id": c, "check_n": n,
                          "package": pkg, "content_hash": h, "started_at": f"2026-12-10T{hh}:00:00+00:00"}
                         for r, wk, role, c, n, pkg, h, hh in ms]
      + [{"run_id": "l-1", "workflow_run_id": wl, "kind": "latency", "role": "confirm", "candidate_id": f"{wl}_c1",
          "package": "t-dash", "content_hash": "d1", "status": "complete", "started_at": "2026-12-10T05:00:00+00:00"}])
    w(d, "answer", [{"run_id": r, "qid": "q1", "attempt": 0, "split": "dev", "outcome": "pass"} for r, *_ in ms])


def one_file_hash(d: pathlib.Path) -> None:
    """An edit that does not touch the entry model file: the base check and the kept change's check record one
    model_sha (the hash of that one file) and different content hashes (the package's). A change tried before it
    was kept at search, so it has no check of its own, and is marked kept only when the later change's check ends."""
    w = history_model_test.write
    wf = LWF
    w(d, "candidate", [{"candidate_id": f"{wf}_c{n}", "workflow_run_id": wf, "kind": "quality", "n": n} for n in (1, 2)])
    w(d, "candidate_event", [
        {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T01:00:00+00:00", "event": "open"},
        {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T02:00:00+00:00", "event": "open"},
        {"candidate_id": f"{wf}_c2", "workflow_run_id": wf, "at": "2026-12-10T04:00:00+00:00", "event": "kept"},
        {"candidate_id": f"{wf}_c1", "workflow_run_id": wf, "at": "2026-12-10T04:00:00+00:00", "event": "kept"}])
    base = {"kind": "quality", "selection": "all", "status": "complete", "side": "a", "workflow_run_id": wf,
            "package": "t", "model_sha": "one-file"}
    w(d, "measurement", [
        {**base, "run_id": "q-1", "role": "baseline", "candidate_id": "", "check_n": 1, "content_hash": "h0",
         "started_at": "2026-12-10T00:00:00+00:00"},
        {**base, "run_id": "q-2", "role": "candidate", "candidate_id": f"{wf}_c2", "check_n": 2, "content_hash": "h1",
         "started_at": "2026-12-10T03:00:00+00:00"}])
    w(d, "answer", [{"run_id": r, "qid": "q1", "attempt": 0, "split": "dev", "outcome": o}
                    for r, o in (("q-1", "fail"), ("q-2", "pass"))])


def full_or_not(d: pathlib.Path) -> None:
    """Measurements whose `full` is stored, unstored, a focus run and a rerun."""
    rows = [("old", "", "all", None), ("old-focus", "", "focus", None), ("not-full", "false", "all", None),
            ("full", "true", "all", None), ("rerun", "", "all", 1)]
    history_model_test.write(d, "measurement", [{"run_id": r, "workflow_run_id": "w", "kind": "quality",
                                                 "role": "baseline", "full": f, "selection": sel, "rerun": rr,
                                                 "status": "complete", "started_at": "2026-12-10T01:00:00+00:00"}
                                                for r, f, sel, rr in rows])
    history_model_test.write(d, "answer", [{"run_id": r, "qid": "q1", "attempt": 0, "outcome": "pass"}
                                           for r, *_ in rows])


def two_on_one_option(d: pathlib.Path) -> None:
    """One simulated option two candidates chose, one kept and one dropped."""
    w = history_model_test.write
    sim = "sim-1"
    w(d, "option", [{"workflow_run_id": LWF, "simulation_id": sim, "option": o, "warehouse_bytes_per_day": n, **x}
                    for o, n, x in (("baseline", 9.3e9, {"warehouse_bytes_basis": "measured"}), ("fastest", 11e9, {
                        "warehouse_bytes_per_day_low": 8.2e9, "warehouse_bytes_per_day_high": 11.9e9}))])
    w(d, "option_query", [{"workflow_run_id": LWF, "simulation_id": sim, "option": "fastest", "query_id": q}
                          for q in ("a", "b")])
    w(d, "candidate", [{"candidate_id": f"{LWF}_c{n}", "workflow_run_id": LWF, "kind": "latency", "n": n,
                        "option_id": "fastest", "simulation_id": sim, "title": f"edit {n}"} for n in (1, 2)])
    w(d, "candidate_event", [
        {"candidate_id": f"{LWF}_c2", "workflow_run_id": LWF, "at": "2026-12-10T02:00:00+00:00", "event": "kept"},
        {"candidate_id": f"{LWF}_c1", "workflow_run_id": LWF, "at": "2026-12-10T03:00:00+00:00", "event": "dropped",
         "reason": "slower"}])


CUT_WF = "t_2612120000"


def cut_off(d: pathlib.Path) -> None:
    """A run whose own step started at midnight and never ended, its facts last filled half an hour later: then it
    read running. Nothing more was ever written for it."""
    w = history_model_test.write
    w(d, "workflow", [{"workflow_run_id": CUT_WF, "started_at": "2026-12-12T00:00:00+00:00", "origin": "local"}])
    w(d, "step", [{"workflow_run_id": CUT_WF, "seq": 1, "event": "started", "task": "improve-quality",
                   "kind": "improve_quality", "command": False, "at": "2026-12-12T00:00:00+00:00"}])
    with contextlib.redirect_stdout(io.StringIO()):
        record.fill_facts(d, at="2026-12-12T00:30:00+00:00")


def run_only(d: pathlib.Path) -> None:
    """one_file_hash as a hosted run's own folder fills it: the kept changes' numbers span runs, so they wait for a fill
    over the whole record (facts.within_run)."""
    one_file_hash(d)
    with contextlib.redirect_stdout(io.StringIO()):
        record.fill_facts(d, whole=False)


def decided_elsewhere(d: pathlib.Path) -> None:
    """A latency change of one run, filled over the whole record while it waited; then another run's folder stored its
    confirm's decision (a measure-latency run confirming a published change), with no fill over the whole record."""
    w = history_model_test.write
    cid = f"{LWF}_c1"
    w(d, "candidate", [{"candidate_id": cid, "workflow_run_id": LWF, "kind": "latency", "n": 1, "title": "tables"}])
    w(d, "candidate_event", [{"candidate_id": cid, "workflow_run_id": LWF, "at": "2026-12-10T01:00:00+00:00",
                              "event": "predicted", "metric": "p95_ms", "before": 900.0, "after": 300.0}])
    with contextlib.redirect_stdout(io.StringIO()):
        record.fill_facts(d)
    w(d, "candidate_event", [{"candidate_id": cid, "workflow_run_id": "t_2612130000", "at": "2026-12-13T01:00:00+00:00",
                              "event": "kept"}])


def search_after_run(d: pathlib.Path) -> None:
    """A run that ended at 01:00 with one search check of its own, and one a box added at 03:00 under its id."""
    w = history_model_test.write
    w(d, "step", [{"workflow_run_id": LWF, "seq": 1, "event": e, "task": "improve-quality", "kind": "improve_quality",
                   "command": False, "at": at, **({"status": "done"} if e == "ended" else {})}
                  for e, at in (("started", "2026-12-10T00:00:00+00:00"), ("ended", "2026-12-10T01:00:00+00:00"))])
    w(d, "measurement", [{"run_id": r, "measurement_id": f"m-{r}", "workflow_run_id": LWF, "kind": "quality",
                          "instrument": "search", "status": "complete", "started_at": at}
                         for r, at in (("s-own", "2026-12-10T00:30:00+00:00"), ("s-later", "2026-12-10T03:00:00+00:00"))])


def _timed(run: str, q: str, ms, lo=None, hi=None, sha: str | None = None, **more) -> dict:
    return {"target": "t", "workflow_run_id": "w1", "run_id": run, "query_id": q, "median_ms": ms,
            "min_ms": ms if lo is None else lo, "max_ms": ms if hi is None else hi, "rows_sha": sha, **more}


def pairs_failed(d: pathlib.Path) -> None:
    """A confirm beside its base: q1 timed on both sides with other rows; q2 failed with the change."""
    with contextlib.redirect_stdout(io.StringIO()):
        record_io.write(d, "candidate_run", "c1", [
            {"target": "t", "workflow_run_id": "w1", "candidate_id": "c1", "run_id": "l-1-2", "role": "confirm"},
            {"target": "t", "workflow_run_id": "w1", "candidate_id": "c1", "run_id": "l-1-2b",
             "role": "beside_confirm", "paired_with": "l-1-2"}])
    history_model_test.write_timings(d, "timing", [_timed("l-1-2b", "q1", 900, sha="a"),
                                                   _timed("l-1-2b", "q2", 500, sha="b")])
    history_model_test.write_timings(d, "timing", [
        _timed("l-1-2", "q1", 300, sha="a2"),
        {"target": "t", "workflow_run_id": "w1", "run_id": "l-1-2", "query_id": "q2",
         "error": "HTTP 500: Package is not loaded on any workers"}])
    history_model_test.write_confirms(d)



def pairs_unstable(d: pathlib.Path) -> None:
    """A confirm beside its base: q1's rows differ from call to call with the change, so the confirm left it out
    of its comparison; q2 held its rows and its time."""
    with contextlib.redirect_stdout(io.StringIO()):
        record_io.write(d, "candidate_run", "c1", [
            {"target": "t", "workflow_run_id": "w1", "candidate_id": "c1", "run_id": "l-1-2", "role": "confirm"},
            {"target": "t", "workflow_run_id": "w1", "candidate_id": "c1", "run_id": "l-1-2b",
             "role": "beside_confirm", "paired_with": "l-1-2"}])
    history_model_test.write_timings(d, "timing", [_timed("l-1-2b", "q1", 1000, sha="a"),
                                                   _timed("l-1-2b", "q2", 100, sha="b")])
    history_model_test.write_timings(d, "timing", [_timed("l-1-2", "q1", 500, sha="a2", stable=False),
                                                   _timed("l-1-2", "q2", 101, sha="b")])
    history_model_test.write_confirms(d)

def _noise_rows(d: pathlib.Path) -> None:
    with contextlib.redirect_stdout(io.StringIO()):
        record_io.write(d, "candidate_run", "c1", [
            {"target": "t", "workflow_run_id": "w1", "candidate_id": "c1", "run_id": "l-1-2", "role": "confirm"},
            {"target": "t", "workflow_run_id": "w1", "candidate_id": "c1", "run_id": "l-1-2b",
             "role": "beside_confirm", "paired_with": "l-1-2"}])
    history_model_test.write_timings(d, "timing", [_timed("l-1-2b", "q1", 1000, 900, 1300),
                                                   _timed("l-1-2b", "q2", 100, 100, 101),
                                                   _timed("l-1-2b", "q3", 1000, 990, 1010)])
    history_model_test.write_timings(d, "timing", [_timed("l-1-2", "q1", 1400, 1000, 1500),
                                                   _timed("l-1-2", "q2", 105, 105, 106),
                                                   _timed("l-1-2", "q3", 1250, 1240, 1260)])


def pairs_noise(d: pathlib.Path) -> None:
    """q1's timed runs overlap but its time moved 40%; q2's do not overlap but it moved 5 ms; q3 moved 25%."""
    _noise_rows(d)
    history_model_test.write_confirms(d)


def pairs_noise_band(d: pathlib.Path) -> None:
    """pairs_noise, with the confirm replay recording a band of 0.3 and a floor of 10 ms."""
    _noise_rows(d)
    history_model_test.write(d, "measurement", [{"target": "t", "workflow_run_id": "w1", "run_id": "l-1-2",
                                                 "kind": "latency", "status": "complete", "latency_band": 0.3,
                                                 "min_delta_ms": 10}])
    history_model_test.write_confirms(d)


def confirms_beside(d: pathlib.Path) -> None:
    """A latency candidate's confirms: aborted, no table answered, a table answered with a base replayed beside
    it, and a later one no table answered; and an old baseline."""
    wf, cid = "t_2612040721", "t_2612040721_c1"
    runs = [("l-old", "baseline", "complete", "07:18", 900, "none"), ("l-1", "confirm", "aborted", "07:46", None, ""),
            ("l-2b", "baseline", "complete", "08:29", 800, "none"), ("l-2", "confirm", "complete", "08:30", 790, "none"),
            ("l-3b", "baseline", "complete", "08:35", 700, "none"), ("l-3", "confirm", "complete", "08:36", 100, "storage"),
            ("l-4", "confirm", "complete", "08:50", 650, "none")]
    with contextlib.redirect_stdout(io.StringIO()):
        record_io.write(d, "candidate", cid, [{"candidate_id": cid, "workflow_run_id": wf, "target": "t",
                                            "kind": "latency", "title": "x"}])
        record_io.write(d, "candidate_event", f"{cid}_op", [{"candidate_id": cid, "workflow_run_id": wf, "target": "t",
                                                          "at": "2026-12-04T07:23:00+00:00", "event": "open"}])
        for rid, role, status, at, ms, served in runs:
            record_io.write(d, "measurement", rid, [{"run_id": rid, "workflow_run_id": wf, "target": "t", "seq": 1,
                                                  "kind": "latency", "role": role,
                                                  "candidate_id": cid if role == "confirm" else "", "status": status,
                                                  "started_at": f"2026-12-04T{at}:00+00:00"}])
            history_model_test.write_timings(d, "timing", [{
                "run_id": rid, "workflow_run_id": wf, "target": "t", "query_id": f"w{i}", "median_ms": ms,
                "served_from": served, "error": "" if ms else "HTTP 500"} for i in range(3)])
            if rid == "l-old" or role == "confirm":
                record_io.write(d, "candidate_run", f"{rid}_x", [{"candidate_id": cid, "run_id": rid, "workflow_run_id": wf,
                                                               "target": "t", "role": role}])
            elif rid.endswith("b"):
                record_io.write(d, "candidate_run", f"{rid}_x", [{"candidate_id": cid, "run_id": rid, "workflow_run_id": wf,
                                                               "target": "t", "role": "beside_confirm",
                                                               "paired_with": rid[:-1]}])
    history_model_test.write_confirms(d)


def replay_bytes(d: pathlib.Path) -> None:
    """One replay of three queries: two whose warehouse reported the bytes read, run 4 times each, and one it
    did not."""
    history_model_test.write(d, "measurement", [{"run_id": "l-1", "workflow_run_id": "w1", "kind": "latency",
                                                 "role": "", "status": "complete",
                                                 "started_at": "2026-12-10T01:00:00+00:00"}])
    history_model_test.write(d, "timing", [
        {"run_id": "l-1", "workflow_run_id": "w1", "query_id": q, "median_ms": 10.0, "bytes": b, "times_run": 4}
        for q, b in (("w0", 5000), ("w1", 10000), ("w2", None))])


def latency_noise_first(d: pathlib.Path) -> None:
    """latency_run, with a replay of the unchanged model an hour before the run's baseline: the first replay on the
    line, but not the base the kept change was compared with."""
    history_model_test.write(d, "measurement", [{"run_id": f"l-{LWF}-0", "workflow_run_id": LWF, "kind": "latency",
                                                 "role": "baseline", "selection": "all", "status": "complete",
                                                 "started_at": "2026-12-10T00:00:00+00:00"}])
    history_model_test.write(d, "timing", [{"run_id": f"l-{LWF}-0", "workflow_run_id": LWF, "query_id": "q1",
                                            "median_ms": 700.0, "served_from": "live", "times_run": 1}])
    latency_run(d)


def two_simulations(d: pathlib.Path) -> None:
    """Two simulations of one run: sim-old, whose option the kept change wrote, and sim-new, recorded after it."""
    w = history_model_test.write
    for sim, at in (("sim-old", "2026-12-10T01:00:00+00:00"), ("sim-new", "2026-12-10T02:00:00+00:00")):
        w(d, "option", [{"workflow_run_id": LWF, "simulation_id": sim, "option": "fastest", "simulated_at": at}])
        w(d, "domain_result", [{"workflow_run_id": LWF, "simulation_id": sim, "option": "fastest", "domain": "dash",
                                "recorded_from": "forecast", "chosen": True, "simulated_at": at}])
    w(d, "candidate", [{"candidate_id": f"{LWF}_c1", "workflow_run_id": LWF, "kind": "latency", "n": 1,
                        "option_id": "fastest", "simulation_id": "sim-old", "title": "edit 1"}])
    w(d, "candidate_event", [{"candidate_id": f"{LWF}_c1", "workflow_run_id": LWF, "at": "2026-12-10T01:30:00+00:00",
                              "event": "kept"}])


def with_hand_tables(d: pathlib.Path, wrote: str = "", goal: str = "latency") -> None:
    """A run's own simulation, then one of a table written by hand (`simulate --tables`), recorded an hour later. Under
    the default targets the hand-written one picks nothing of its own, so no row of it is chosen. `wrote`: the
    simulation whose option a kept change wrote."""
    w = history_model_test.write
    for sim, option, hour in (("sim-1", "fastest", 1), ("sim-1-hand-tables", "copy of per_day", 2)):
        at = f"2026-12-10T0{hour}:00:00+00:00"
        w(d, "option", [{"workflow_run_id": LWF, "simulation_id": sim, "option": o, "simulated_at": at}
                        for o in ("baseline", option)])
        w(d, "option_query", [{"workflow_run_id": LWF, "simulation_id": sim, "option": option, "query_id": "q1",
                               "before_ms": 9.0, "predicted_ms": 1.0, "covered": True}])
        w(d, "domain_result", [{"workflow_run_id": LWF, "simulation_id": sim, "option": o, "domain": "dash",
                                "recorded_from": "forecast", "simulated_at": at,
                                "chosen": o == option and (goal == "latency" or sim == "sim-1")} for o in ("baseline", option)])
    if wrote:
        w(d, "candidate", [{"candidate_id": f"{LWF}_c1", "workflow_run_id": LWF, "kind": "latency", "n": 1,
                            "option_id": "copy of per_day", "simulation_id": wrote, "title": "edit 1"}])
        w(d, "candidate_event", [{"candidate_id": f"{LWF}_c1", "workflow_run_id": LWF, "at": "2026-12-10T02:30:00+00:00",
                                  "event": "kept"}])


# The answer page's fixture: each question's routes on the model version, and two tries of five questions.
PAGE_ROUTES = {
    "q1": {"state": "reproduces", "missing": [], "routes": [
        {"query": "run: order_items -> { group_by: category; aggregate: total_sales }", "reading": 0,
         "source": "order_items", "view": "", "joins": [], "fields": ["category", "total_sales"],
         "needs": ["dimension:order_items:category", "measure:order_items:total_sales"], "state": "reproduces",
         "note": ""}]},
    "q2": {"state": "reproduces", "missing": [], "routes": [
        {"query": "run: order_items -> { aggregate: customer_count }", "reading": 0, "source": "order_items",
         "view": "", "joins": [], "fields": ["customer_count"], "needs": ["measure:order_items:customer_count"],
         "state": "reproduces", "note": ""},
        {"query": "run: customers -> { aggregate: customer_count }", "reading": 0, "source": "customers",
         "view": "", "joins": ["orders"], "fields": ["customer_count"], "needs": ["measure:customers:customer_count"],
         "state": "differs", "note": "it gives 1,000, not 974"}]},
    "q3": {"state": "nothing_to_find", "routes": [],
           "missing": [{"term": "summer", "why": "the model has no season field"}]},
    "q4": {"state": "reproduces", "missing": [], "routes": [
        {"query": "run: order_items -> { aggregate: order_count }", "reading": 0, "source": "order_items",
         "view": "", "joins": [], "fields": ["order_count"], "needs": ["measure:order_items:order_count"],
         "state": "reproduces", "note": ""}]},
}
# qid -> (try outcome, wrong tag, route check, retrieval, stale routes, the final query's source and fields) per try.
PAGE_TRIES = {
    "q1": [("right", None, "expected", "complete", False, "order_items", ["category", "total_sales"])] * 2,
    "q2": [("right_other_route", None, "other", "short", False, "customers", ["customer_count"]),
           ("right", None, "expected", "complete", False, "order_items", ["customer_count"])],
    "q3": [("wrong", "another_definition", "unchecked", "nothing_to_find", False, "order_items", ["total_sales"])] * 2,
    "q4": [("right", None, "other", "complete", True, "orders", ["order_count"]),
           ("wrong", "outside_tolerance", "expected", "complete", False, "order_items", ["order_count"])],
    "q5": [("followed_policy", None, "unchecked", "not_checkable", False, None, [])] * 2,
}


def answer_page(d: pathlib.Path) -> None:
    """Two tries of five questions on one model version, as the boxes store them: the golden's routes, each
    query the answers ran, and each try's outcome, route check and search status. A person overrode q3's
    second try to right by another route."""
    from boxes import fixtures, score_rules, values
    from boxes.store import Store
    st, s, at = Store(d, "t"), fixtures.SUBJECT, "2026-12-11T00:00:00+00:00"
    w = values.Workload(set_name="q", version="v1", items=[{"qid": q, "question": f"question {q}"} for q in PAGE_TRIES])
    routes = values.Routes(workload_id=w.id, subject_id=s.id, content_hash=s.content_hash,
                           items=[{"qid": q, "golden_sha": "g", **x} for q, x in PAGE_ROUTES.items()])
    st.write_workload(w)
    st.write_subject(s)
    st.write_routes(routes)
    for n, side in enumerate("ab"):
        items, verdicts = [], []
        for q, tries in PAGE_TRIES.items():
            out, tag, check, got, stale, src, fields = tries[n]
            recs = ([{"seq": 1, "query": "run: order_items -> { select: * }", "source": "order_items", "view": "",
                      "joins": [], "fields": [], "failed": True, "error": "no such field", "final": False, "known": True},
                     {"seq": 2, "query": f"run: {src} -> final", "source": src, "view": "by_x" if q == "q1" else "",
                      "joins": ["orders"] if src == "customers" else [], "fields": fields, "failed": False,
                      "error": None, "final": True, "known": True}] if src else [])
            items.append({"qid": q, "request": {"question": f"question {q}", "settings": {}}, "latency_s": 1.0,
                          "error": None, "event": {"qid": q, "answer_text": "an answer", "final_query": "run: x",
                                                   "query_records": recs}})
            right = out != "wrong"
            verdicts.append({"qid": q, "status": "pass" if right else "fail", "score": 1.0 if right else 0.0,
                             "verdict": "match" if right else "no_match", "outcome": "pass" if right else "fail",
                             "counts": True, "split": "dev", "judge_doubt": None, "doubted": False,
                             "try_outcome": out, "wrong_tag": tag, "route": {"check": check},
                             "search": {"retrieval": got, "stale_routes": stale,
                                        "group": score_rules.answer_search_group(got, "pass" if right else "fail")}})
        m = values.Measurement(instrument="answer", workload_id=w.id, subject_id=s.id, search_mode=s.search_mode,
                               started_at=f"2026-12-11T0{n}:00:00+00:00", ended_at=at, finished=True, items=items)
        sc = values.Scorecard(instrument="answer", measurement_id=m.id, golden_id="ky-1", workload_id=w.id,
                              workload_version=w.version, subject_id=s.id, search_mode=s.search_mode,
                              statuses=["pass", "unsure", "fail"], totals={"items": len(items)}, at=at,
                              items=verdicts, routes_id=routes.id)
        st.write_measurement(m, s, w, run_id=f"r_{side}", bookkeeping={
            "workflow_run_id": "w1", "check_n": 1, "side": side, "role": "", "base_version": "0.1.0"})
        st.write_scorecard(sc)
    with contextlib.redirect_stdout(io.StringIO()):
        record_io.write(d, "answer_override", "ov", [{
            "target": "t", "workflow_run_id": "w1", "run_id": "r_b", "qid": "q3", "attempt": 0, "at": at,
            "outcome": "pass", "reviewer": "a person", "reason": "right, by another route",
            "try_outcome": "right_other_route", "wrong_tag": ""}])
        record_io.write(d, "set_meta", "sm", [{"target": "t", "revision": 1, "workflow_run_id": "w1", "at": at, "set_json": json.dumps(
            {"conventions": [{"id": "summer", "term": "summer", "means": "Summer is 25 May to 15 September.",
                              "source": {"document": "questions.md", "when": "2026-09-21"}}]})}])
        record_io.write(d, "golden", "g", [
            {"target": "t", "qid": "q3", "revision": r, "workflow_run_id": "w1", "at": f"2026-12-1{r}T00:00:00+00:00",
             "kind": "value", "status": "verified", "authority": a, "golden_json": json.dumps({"definitions": [
                 {"term": "summer", "source": "attested", "convention": "summer"},
                 {"term": "sales", "source": "model", "field": "measure:order_items:total_sales"}]})}
            for r, a in ((1, "data"), (2, "business_definition"))])


def page_more(d: pathlib.Path) -> None:
    """answer_page, and what the pages read beside it: a define edit kept at search with no attested source,
    opened two hours before it was kept and measured on the same model version; one more answer whose needs
    were read off its own query (kind `field`), with the model's fields stored; the model reader's finding and a
    stale-routes finding; and a question the change's decision set aside to await sign-off, whose repair a
    review agent signs."""
    import csv
    from boxes import compare_rules, fixtures, values
    from boxes.store import Store
    answer_page(d)
    w, s, st = history_model_test.write, fixtures.SUBJECT, Store(d, "t")
    ms = {r["run_id"]: r["measurement_id"] for f in d.glob(f"{record_schema.PREFIX}measurement__*.csv")
          for r in csv.DictReader(f.open())}
    w(d, "candidate", [{"candidate_id": "w1_c1", "workflow_run_id": "w1", "kind": "quality", "n": 1,
                        "edit_kind": "define", "attested_source": "", "gates": "source_missing",
                        "why": "the owner is away", "overfit": "held", "overfit_siblings": "q2,q4"}])
    w(d, "candidate_event", [
        {"candidate_id": "w1_c1", "workflow_run_id": "w1", "at": "2026-12-11T03:00:00+00:00", "event": "open"},
        {"candidate_id": "w1_c1", "workflow_run_id": "w1", "at": "2026-12-11T05:00:00+00:00", "event": "kept",
         "reason": "search_gain_held"}])
    # Its answer run, on the model version the routes were written for: q6's needs are its own query's fields.
    work = values.Workload(set_name="q", version="v1", items=[{"qid": "q6", "question": "question q6"}])
    m = values.Measurement(instrument="answer", workload_id=work.id, subject_id=s.id, search_mode=s.search_mode,
                           started_at="2026-12-11T04:00:00+00:00", ended_at="2026-12-11T04:10:00+00:00", finished=True,
                           items=[{"qid": "q6", "request": {"question": "question q6", "settings": {}},
                                   "latency_s": 1.0, "error": None, "event": {"qid": "q6", "answer_text": "an answer"}}])
    sc = values.Scorecard(instrument="answer", measurement_id=m.id, golden_id="ky-1", workload_id=work.id,
                          workload_version=work.version, subject_id=s.id, search_mode=s.search_mode,
                          statuses=["pass", "unsure", "fail"], totals={"items": 1}, at="2026-12-11T04:10:00+00:00",
                          items=[{"qid": "q6", "status": "pass", "score": 1.0, "verdict": "match", "outcome": "pass",
                                  "counts": True, "split": "dev", "judge_doubt": None, "doubted": False,
                                  "try_outcome": "right_other_route", "wrong_tag": None, "route": {"check": "other"},
                                  "search": {"retrieval": "complete", "stale_routes": False,
                                             "entities_required": "field:customers:customer_count,field:customers:made_up",
                                             "entities_delivered": "field:customers:customer_count"}}])
    st.write_workload(work)
    st.write_measurement(m, s, work, run_id="r_c", bookkeeping={
        "workflow_run_id": "w1", "check_n": 2, "side": "a", "role": "candidate", "candidate_id": "w1_c1",
        "base_version": "0.1.0"})
    st.write_scorecard(sc)
    st.write_subject_fields(s.id, [{"model_path": "m.malloy", "source": "customers", "name": "customer_count",
                                    "kind": "measure", "described": True, "indexed": False}])
    w(d, "finding", [
        {"finding_id": "fd-read", "instrument": "model_reader", "subject_id": s.id, "code": "AMBIGUOUS",
         "owner": "model", "failure_group": "X3", "cause": "Two fields carry one label",
         "need": "dimension:order_items:gross_margin, measure:order_items:total_margin", "items": 1,
         "qids": "(model)", "items_json": json.dumps([{"qid": "(model)", "checked": "not checked by a script"}]),
         "at": "2026-12-11T00:30:00+00:00"},
        {"finding_id": "fd-stale", "workflow_run_id": "w1", "instrument": "answer", "measurement_id": ms["r_a"],
         "code": "STALE-ROUTES", "owner": "dataset", "failure_group": "X13", "cause": "stale routes", "items": 1,
         "qids": "q4", "items_json": json.dumps([{"qid": "q4", "why": "route 1 fails"}]),
         "at": "2026-12-11T01:30:00+00:00"},
        # Two more findings of the answer instrument, as R check stores them: a flip and an unstable question.
        # Neither is a stale route (paid run 9, item 8: the run's page listed five of these as stale routes).
        {"finding_id": "fd-flip", "workflow_run_id": "w1", "instrument": "answer", "measurement_id": ms["r_a"],
         "code": "flip", "owner": "model", "cause": "answerer_slip", "items": 1, "qids": "q4",
         "items_json": json.dumps([{"qid": "q4", "run_a": "r_a", "run_b": "r_b"}]),
         "at": "2026-12-11T01:40:00+00:00"},
        {"finding_id": "fd-unstable", "workflow_run_id": "w1", "instrument": "answer", "measurement_id": ms["r_a"],
         "code": "UNSTABLE-UNSORTED", "owner": "model", "cause": "unstable, and the script could not tell",
         "items": 1, "qids": "q4", "items_json": json.dumps([{"qid": "q4", "half": "unknown"}]),
         "at": "2026-12-11T01:41:00+00:00"}])
    why = f"{compare_rules.AWAITING_SIGNOFF} (aaaa then, bbbb now)"
    w(d, "decision", [{"decision_id": "d-c1", "candidate_id": "w1_c1", "workflow_run_id": "w1", "instrument": "answer",
                       "round": 1, "result": "kept", "comparison_id": "cp-1", "at": "2026-12-11T05:00:00+00:00"}])
    w(d, "decision_item", [{"candidate_id": "w1_c1", "workflow_run_id": "w1", "round": 1, "qid": "q2",
                            "comparison_id": "cp-1", "role": "set_aside", "moved": ""}])
    w(d, "comparison_item", [{"comparison_id": "cp-1", "workflow_run_id": "w1", "qid": "q2", "seq": 1,
                              "moved": "set_aside", "why": why}])
    w(d, "golden", [{"qid": "q2", "revision": 1, "workflow_run_id": "w1", "at": "2026-12-11T04:30:00+00:00",
                     "kind": "value", "status": "repaired", "authority": "model_definition",
                     "golden_json": json.dumps({"repair": {"act": "repair", "signs": "review_agent"}})}])



# A golden as the storefront set stores it since its rubric became structured: the readings it accepts, a
# tolerance and the named wrong answers. The record says the two ways agreed, and holds no second query.
LATER_RUBRIC = {"notes": "The sales calendar defines summer.",
                "readings": [{"reading": "25 May to 15 September", "value": {"summer_sales": 267422.53}}],
                "tolerance": {"absolute": 1400, "words": "accept 266,000 to 268,800"},
                "traps": [{"name": "June to August", "value": 213939.34, "why": "the meteorological summer"}]}


# Why the second change's overfit note reads "not checked" (compare_rules.overfit_reason writes such a sentence).
LATER_OVERFIT_WHY = "no question asked at the final check rests on what it changed (the field is_summer_season)"


def page_later(d: pathlib.Path) -> None:
    """page_more, as paid run 7 and its replay left their records: a second change kept after the first and
    measured on the same model version, whose answer run's Scorecard names a Routes value the record never
    stored; a newer revision of q3's golden with a structured rubric, both ways said to agree and no second
    query stored. The second change is a define edit with two attested sources, the routes of q2 written again
    for it, an overfit note with its reason, and a search check made before its answer check (no comparison, no
    decision). A third change, still open, has such a check too. One answer has no route to check."""
    from boxes import fixtures, measure_search, score_search, values
    from boxes.store import Store
    page_more(d)
    w, s, st = history_model_test.write, fixtures.SUBJECT, Store(d, "t")
    # The routes of q2 written again for the second change's edit equal the Routes value the record already holds
    # (answer_page stored it, under no run), so R stores none again: the change's run READS that value (its search
    # checks' Scorecards name it), and pin_rules.change_routes takes it from there.
    w(d, "candidate", [
        {"candidate_id": "w1_c2", "workflow_run_id": "w1", "kind": "quality", "n": 2, "edit_kind": "define",
         "title": "Define the summer season", "gates": "search_unreached", "why": "the guide names the field",
         "attested_source": "the set's convention summer: questions.md, 2026-09-21; the finance handbook, s3",
         "overfit": "not_checked", "overfit_why": LATER_OVERFIT_WHY, "routes_written": "q2"},
        {"candidate_id": "w1_c3", "workflow_run_id": "w1", "kind": "quality", "n": 3, "edit_kind": "describe",
         "title": "Say what a label is"}])
    w(d, "candidate_target", [{"candidate_id": c, "workflow_run_id": "w1", "qid": "q2"} for c in ("w1_c2", "w1_c3")])
    # Why q3 failed, as Diagnose left it on the first measurement.
    w(d, "issue", [{"finding_id": "r_a:summer", "workflow_run_id": "w1", "run_id": "r_a", "code": "MISSING",
                    "owner": "model", "failure_group": "X7", "subject": "term: summer (sales season)",
                    "kind": "quality", "status": "open"}])
    w(d, "finding_item", [{"finding_id": "r_a:summer", "workflow_run_id": "w1", "qid": "q3", "seq": 1}])
    w(d, "candidate_event", [
        {"candidate_id": "w1_c2", "workflow_run_id": "w1", "at": "2026-12-11T06:00:00+00:00", "event": "open"},
        {"candidate_id": "w1_c2", "workflow_run_id": "w1", "at": "2026-12-11T08:00:00+00:00", "event": "kept",
         "reason": "keep_rule_held"},
        {"candidate_id": "w1_c3", "workflow_run_id": "w1", "at": "2026-12-11T09:00:00+00:00", "event": "open"}])
    work = values.Workload(set_name="q", version="v1", items=[{"qid": q, "question": f"question {q}"}
                                                              for q in ("q2", "q3")])
    verdict = {"status": "pass", "score": 1.0, "verdict": "match", "outcome": "pass", "counts": True, "split": "dev",
               "judge_doubt": None, "doubted": False, "try_outcome": "right", "wrong_tag": None, "golden_sha": "g"}
    m = values.Measurement(instrument="answer", workload_id=work.id, subject_id=s.id, search_mode=s.search_mode,
                           started_at="2026-12-11T07:00:00+00:00", ended_at="2026-12-11T07:10:00+00:00", finished=True,
                           items=[{"qid": q, "request": {"question": f"question {q}", "settings": {}},
                                   "latency_s": 1.0, "error": None, "event": {"qid": q, "answer_text": "an answer"}}
                                  for q in ("q2", "q3")])
    sc = values.Scorecard(instrument="answer", measurement_id=m.id, golden_id="ky-1", workload_id=work.id,
                          workload_version=work.version, subject_id=s.id, search_mode=s.search_mode,
                          statuses=["pass", "unsure", "fail"], totals={"items": 2}, at="2026-12-11T07:10:00+00:00",
                          items=[{**verdict, "qid": "q2", "route": {"check": "expected"},
                                  "search": {"retrieval": "complete", "stale_routes": False}},
                                 # The model lacks the term q3 rests on, so there is no route to check (score_rules).
                                 {**verdict, "qid": "q3", "route": {"check": "no_route"},
                                  "search": {"retrieval": "nothing_to_find", "stale_routes": False}}],
                          routes_id="rt-never-stored")
    st.write_workload(work)
    st.write_measurement(m, s, work, run_id="r_d", bookkeeping={
        "workflow_run_id": "w1", "check_n": 3, "side": "a", "role": "candidate", "candidate_id": "w1_c2",
        "base_version": "0.1.0"})
    st.write_scorecard(sc)
    # Each change's search check before its answer check: Measure and Score as the search check runs them, stored
    # under the change with no Comparison and no Decision. The search returns the other source's field for q2.
    asked = values.Workload(set_name="q", version="v1", items=[
        {"qid": "q2", "question": "question q2",
         "searchTargets": [{"target_type": "measure", "search_text": "customer count"}]}])
    st.write_workload(asked)
    for n, cid in ((2, "w1_c2"), (3, "w1_c3")):
        sm = measure_search.measure(asked.items, s, asked.id, lambda args: fixtures.response(
            "measure:customers:customer_count", text="customer count"))
        sm = dataclasses.replace(sm, started_at=f"2026-12-11T0{n + 4}:30:00+00:00", ended_at=f"2026-12-11T0{n + 4}:31:00+00:00")
        ssc = score_search.score(sm, values.Golden(workload_id=asked.id, items=[{"qid": "q2"}]), asked,
                                 routes=st.routes_of(None, s.id))
        st.write_measurement(sm, s, asked, run_id=f"s_c{n}", bookkeeping={
            "workflow_run_id": "w1", "candidate_id": cid, "role": "", "base_version": "0.1.0"})
        st.write_scorecard(ssc)
    w(d, "golden", [{"qid": "q3", "revision": 3, "workflow_run_id": "w1", "at": "2026-12-13T00:00:00+00:00",
                     "kind": "scalar", "status": "verified", "authority": "business_definition",
                     "value_json": json.dumps({"summer_sales": 267422.53}), "agree": True,
                     "agreement_note": "window and complement agree",
                     "canonical_query": "run: t_order_items -> { aggregate: summer_sales is sale_price.sum() }",
                     "golden_json": json.dumps({"rubric": LATER_RUBRIC, "definitions": [
                         {"term": "summer", "source": "attested", "convention": "summer"}]})}])


HELD_TEXT = "how many loons were counted on the held-out lake"


def held_out_page(d: pathlib.Path) -> None:
    """page_later, with q2 a held-out question and q4 a working one, and the findings the real Diagnose makes of
    an answer run where a try of each was right though its routes say the model lacks a definition, and where a
    route of each is stale (paid run 10: the run's page printed held-out questions' text beside the queries of
    their right answers). The second change's routes were written again for q2."""
    import csv
    from boxes import diagnose_answer, fixtures, values
    from boxes.store import Store
    page_later(d)
    w, s = history_model_test.write, fixtures.SUBJECT
    w(d, "case", [{"qid": "q2", "revision": 1, "split": "holdout", "state": "selected", "question": HELD_TEXT},
                  {"qid": "q4", "revision": 1, "split": "dev", "state": "selected", "question": "question q4"}])
    ms = {r["run_id"]: r["measurement_id"] for f in d.glob(f"{record_schema.PREFIX}measurement__*.csv")
          for r in csv.DictReader(f.open())}
    stale = "route 1 (run: lakes -> { aggregate: loon_count }) no longer gives the golden's value"
    verdict = lambda q, split: {"qid": q, "status": "pass", "try_outcome": "right", "split": split,  # noqa: E731
                                "search": {"stale_routes": True, "stale_why": stale}}
    sc = values.Scorecard(instrument="answer", measurement_id=ms["r_a"], golden_id="ky-1", workload_id="w-1",
                          workload_version="v1", subject_id=s.id, search_mode=s.search_mode,
                          statuses=["pass", "unsure", "fail"], totals={"items": 2}, at="2026-12-11T01:45:00+00:00",
                          items=[verdict("q2", "holdout"), verdict("q4", "dev")])
    m = values.read_as(values.Measurement(
        instrument="answer", workload_id="w-1", subject_id=s.id, search_mode=s.search_mode,
        started_at="2026-12-11T01:00:00+00:00", ended_at="2026-12-11T01:10:00+00:00", finished=True,
        items=[{"qid": q, "event": {"final_query": f"run: lakes -> {{ aggregate: loons_of_{q} }}"}} for q in ("q2", "q4")]),
        ms["r_a"])
    routes = values.Routes(workload_id="w-1", subject_id=s.id, content_hash=s.content_hash, items=[
        {"qid": q, "routes": [], "missing": [{"term": "loon", "why": "no such family"}]} for q in ("q2", "q4")])
    found = diagnose_answer.diagnose(sc, m, at="2026-12-11T01:45:00+00:00", routes=routes)
    st = Store(d, "t", workflow_run_id="w1")
    st.write_findings(sc.id, found)
    # A route of each taken from a right answer, resting on the judges (the Quality page lists those).
    st.write_routes(values.Routes(workload_id="w-1", subject_id=s.id, content_hash="held0ut", items=[
        {"qid": q, "golden_sha": "g", "state": "reproduces", "missing": [], "routes": [
            {"query": f"run: lakes -> {{ aggregate: judged_{q} }}", "reading": 0, "source": "lakes", "view": "",
             "joins": [], "fields": [f"judged_{q}"], "needs": [f"measure:lakes:judged_{q}"], "state": "runs",
             "note": "", "attested_by": "judges", "origin": "answer", "origin_from": "r_a"}]}
        for q in ("q2", "q4")]))
    # The newest search check of the model in use reads both questions: q2 never gets its field.
    from boxes import measure_search, score_search
    asked = values.Workload(set_name="q", version="v1", items=[
        {"qid": q, "question": f"question {q}", "split": split,
         "searchTargets": [{"target_type": "measure", "search_text": "customer count"}]}
        for q, split in (("q2", "holdout"), ("q4", "dev"))])
    st.write_workload(asked)
    sm = measure_search.measure(asked.items, s, asked.id, lambda args: fixtures.response(
        "measure:customers:customer_count", text="customer count"))
    sm = dataclasses.replace(sm, started_at="2026-12-12T00:00:00+00:00", ended_at="2026-12-12T00:01:00+00:00")
    ssc = score_search.score(sm, values.Golden(workload_id=asked.id, items=[{"qid": "q2"}, {"qid": "q4"}]), asked,
                             routes=st.routes_of(None, s.id))
    st.write_measurement(sm, s, asked, run_id="s_now", bookkeeping={
        "workflow_run_id": "w1", "candidate_id": "", "role": "", "base_version": "0.1.0"})
    st.write_scorecard(ssc)


def held_out_alone_rests_on_the_judges(d: pathlib.Path) -> None:
    """held_out_page, with a route that rests on the judges on the model version the newest search check read,
    for the held-out question alone: the Search page has no working question's route to list, and one to count."""
    from boxes import fixtures, values
    from boxes.store import Store
    held_out_page(d)
    s = fixtures.SUBJECT
    Store(d, "t", workflow_run_id="w1").write_routes(values.Routes(
        workload_id="w-1", subject_id=s.id, content_hash=s.content_hash, items=[
            {"qid": "q2", "golden_sha": "g", "state": "reproduces", "missing": [], "routes": [
                {"query": "run: lakes -> { aggregate: judged_q2 }", "reading": 0, "source": "lakes", "view": "",
                 "joins": [], "fields": ["judged_q2"], "needs": ["measure:lakes:judged_q2"], "state": "runs",
                 "note": "", "attested_by": "judges", "origin": "answer", "origin_from": "r_a"}]}]))


def search_again(src: pathlib.Path, dest: pathlib.Path) -> None:
    """The search loop's finished record (out-done), with two more search checks of its run, as a run a second
    session took over leaves them: an earlier check of the base, which the loop's own base check replaces, and a
    check of the kept change made before an answer run, which no rule decided."""
    from boxes import fixtures, measure_search, score_search, values
    from boxes.store import Store
    shutil.copytree(src, dest)
    st, s = Store(dest, TARGET), fixtures.SUBJECT
    asked = values.Workload(set_name="q", version="v1", items=[
        {"qid": "q0", "question": "question q0",
         "searchTargets": [{"target_type": "measure", "search_text": "total"}]}])
    st.write_workload(asked)
    for run, cid, at in (("s-early-base", "", "2020-01-01T00:00:00+00:00"), ("s-before-answers", f"{WF}_c2", "2099-01-01T00:00:00+00:00")):
        sm = measure_search.measure(asked.items, s, asked.id, lambda args: fixtures.response(
            "measure:customers:customer_count", text="customer count"))
        sm = dataclasses.replace(sm, started_at=at, ended_at=at)
        ssc = score_search.score(sm, values.Golden(workload_id=asked.id, items=[{"qid": "q0"}]), asked,
                                 routes=st.routes_of(None, s.id))
        st.write_measurement(sm, s, asked, run_id=run, bookkeeping={
            "workflow_run_id": WF, "candidate_id": cid, "role": "", "base_version": "0.1.0"})
        st.write_scorecard(ssc)


GUIDE_LWF = "t_2612110000"


def guides(d: pathlib.Path) -> None:
    """A record both guides can follow. Quality (three_checks): q3 was wrong at the first measurement and right at
    the latest, the kept change's, and the keep rule's evidence names q3 as that change's target, wrong on both
    tries before and on neither with it. Latency, in a run of its own: the query took 709 ms live at the first
    replay and 26 ms from a stored table at the kept change's, with the same rows."""
    history_model_test.three_checks(d)
    w = history_model_test.write
    wf, cid = "t_2612100000", "t_2612100000_c1"
    w(d, "decision", [{"decision_id": "d-guide", "candidate_id": cid, "workflow_run_id": wf, "instrument": "answer",
                       "round": 1, "result": "kept", "comparison_id": "cp-guide", "gained": 1, "lost": 0, "net": 1,
                       "at": "2026-12-10T02:40:00+00:00"}])
    w(d, "decision_item", [{"candidate_id": cid, "workflow_run_id": wf, "round": 1, "qid": "q3",
                            "comparison_id": "cp-guide", "role": "target", "moved": "gained"}])
    w(d, "comparison_item", [{"comparison_id": "cp-guide", "workflow_run_id": wf, "qid": "q3", "seq": 1,
                              "moved": "gained", "split": "dev", "base_tries": 2, "base_passes": 0, "base_fails": 2,
                              "candidate_tries": 2, "candidate_passes": 2, "candidate_fails": 0}])
    lw, lc = GUIDE_LWF, f"{GUIDE_LWF}_c1"
    w(d, "candidate", [{"candidate_id": lc, "workflow_run_id": lw, "kind": "latency", "n": 1, "title": "tables"}])
    w(d, "candidate_event", [{"candidate_id": lc, "workflow_run_id": lw, "at": "2026-12-11T03:30:00+00:00",
                              "event": "kept"}])
    runs = ((f"l-{lw}-1", "baseline", "", 1, 709.0, "live", ""), (f"l-{lw}-2", "confirm", lc, 3, 26.0, "database", "tbl_q1"))
    w(d, "measurement", [{"run_id": r, "workflow_run_id": lw, "kind": "latency", "role": role, "candidate_id": c,
                          "selection": "all", "status": "complete", "started_at": f"2026-12-11T0{h}:00:00+00:00"}
                         for r, role, c, h, _, _, _ in runs])
    w(d, "timing", [{"run_id": r, "workflow_run_id": lw, "query_id": "slow", "query_text": "run: flights -> by_carrier",
                     "median_ms": ms, "served_from": sf, "table_id": table, "rows_sha": "same-rows", "times_run": 40}
                    for r, _, _, _, ms, sf, table in runs])
    # Each timed call of the kept change's replay names the table that answered it: what a change's page reads to
    # say which queries a stored table answered.
    w(d, "timing_call", [{"run_id": runs[1][0], "workflow_run_id": lw, "query_id": "slow", "seq": n, "role": "timed",
                          "ms": 26.0, "table_id": "tbl_q1"} for n in (1, 2, 3)]
      # The baseline replay's timed calls ran live: no table answered them.
      + [{"run_id": runs[0][0], "workflow_run_id": lw, "query_id": "slow", "seq": n, "role": "timed", "ms": 709.0}
         for n in (1, 2, 3)])
    w(d, "candidate_run", [{"candidate_id": lc, "run_id": runs[1][0], "workflow_run_id": lw, "role": "confirm"},
                           {"candidate_id": lc, "run_id": runs[0][0], "workflow_run_id": lw, "role": "baseline"}])
    history_model_test.write_confirms(d)


GREW_WF = "t_2612130000"


def set_grew(d: pathlib.Path) -> None:
    """A check of 12 questions with 10 right; then a run whose baseline check asks 16 of the same model and gets 13
    and 14 right, and whose kept change's check asks the same 16 and gets 15 and 16."""
    w = history_model_test.write
    cid = f"{GREW_WF}_c1"
    w(d, "candidate", [{"candidate_id": cid, "workflow_run_id": GREW_WF, "kind": "quality", "n": 1, "title": "edit 1"}])
    w(d, "candidate_event", [{"candidate_id": cid, "workflow_run_id": GREW_WF, "at": "2026-12-13T03:30:00+00:00",
                              "event": "kept"}])
    checks = ((LWF, 1, "baseline", "", 12, (10, 10), "10T01"), (GREW_WF, 1, "baseline", "", 16, (13, 14), "13T01"),
              (GREW_WF, 2, "candidate", cid, 16, (15, 16), "13T03"))
    tries = [(f"q-{wf}-{n}{side}", wf, n, side, role, c, asked, right, f"2026-12-{at}:{m}:00+00:00")
             for wf, n, role, c, asked, rights, at in checks for side, right, m in zip("ab", rights, ("00", "10"))]
    w(d, "measurement", [{"run_id": r, "workflow_run_id": wf, "kind": "quality", "role": role, "candidate_id": c,
                          "check_n": n, "side": side, "selection": "all", "status": "complete", "started_at": at}
                         for r, wf, n, side, role, c, _, _, at in tries])
    w(d, "answer", [{"run_id": r, "workflow_run_id": wf, "qid": f"q{i:02}", "attempt": 0, "split": "dev",
                     "outcome": "pass" if i <= right else "fail"}
                    for r, wf, _, _, _, _, asked, right, _ in tries for i in range(1, asked + 1)])


def scored_changed(d: pathlib.Path) -> None:
    """Nine checks of one set, 16 questions, whose questions and goldens never change (a golden's status is no part of
    its version). q11 to q13 have goldens nobody verified at check 1, are verified by check 2, q13's is in doubt at
    check 4 and settled by check 5, and at check 6 the run leaves all three out, as a run does by default. Every try
    of q16 fails at check 1, and of q10 at check 3: no verdict, for another reason. At check 8 the judge finds q13's
    golden wrong on both tries, and at check 9 on one, where the other try failed."""
    w = history_model_test.write
    verified = {11, 12, 13}
    # check -> (goldens that cannot be scored, questions whose tries fail, questions the run leaves out)
    checks = {1: (verified, {16}, set()), 2: (set(), set(), set()), 3: (set(), {10}, set()), 4: ({13}, set(), set()),
              5: (set(), set(), set()), 6: (set(), set(), verified), 7: (set(), set(), set()), 8: (set(), set(), set()),
              9: (set(), set(), set())}
    judged_wrong = {"q-8a": "not_counted", "q-8b": "not_counted", "q-9a": "not_counted", "q-9b": "none"}   # q13's
    tries = [(f"q-{n}{side}", n, side, f"2026-12-1{n}T01:{m}:00+00:00") for n in checks for side, m in (("a", "00"), ("b", "10"))]
    w(d, "measurement", [{"run_id": r, "workflow_run_id": LWF, "kind": "quality", "role": "baseline", "candidate_id": "",
                          "check_n": n, "side": side, "selection": "all", "status": "complete", "started_at": at}
                         for r, n, side, at in tries])
    w(d, "answer", [{"run_id": r, "workflow_run_id": LWF, "qid": f"q{i:02}", "attempt": 0, "split": "dev",
                     "no_golden": i in checks[n][0],
                     "outcome": judged_wrong[r] if i == 13 and r in judged_wrong else
                     "none" if i in checks[n][0] | checks[n][1] else "pass" if i <= 13 else "fail"}
                    for r, n, _, _ in tries for i in range(1, 17) if i not in checks[n][2]])
    # A Scorecard carries its whole set's versions, the questions the run left out included.
    for f in d.glob(f"{record_schema.PREFIX}scorecard__*.csv"):
        rows = [{**x, "items_version": "iv", "goldens_version": "gv"} for x in csv.DictReader(f.open())]
        record_io.write_csv(f, record_schema.columns("scorecard"), rows)


BLOCKED_WF, ENDED_WF, SILENT_WF = "t_2612140000", "t_2612150000", "t_2612160000"
CRASH = "R candidate failed: TypeError: TarFile.extractall() got an unexpected keyword argument 'filter' (record.py, line 7)"


def blocked_run(d: pathlib.Path) -> None:
    """An improve-latency run that replayed the workload, stored a simulation's three options, and was then blocked:
    R candidate ended with a Python error, so no change was opened and nobody ended the run. Days old by now."""
    w = history_model_test.write
    wf = BLOCKED_WF
    step = {"workflow_run_id": wf, "task": "improve-latency", "kind": "improve_latency"}
    w(d, "workflow", [{"workflow_run_id": wf, "origin": "local", "started_at": "2026-12-14T00:00:00+00:00"}])
    w(d, "step", [{**step, "seq": 1, "event": "started", "at": "2026-12-14T00:00:00+00:00", "command": False},
                  {**step, "seq": 2, "event": "started", "at": "2026-12-14T01:00:00+00:00", "command": True, "label": "R candidate"},
                  {**step, "seq": 2, "event": "ended", "at": "2026-12-14T01:00:00+00:00", "command": True, "label": "R candidate",
                   "status": "stopped", "reason": "crashed", "why": CRASH}])
    w(d, "measurement", [{"run_id": f"l-{wf}-1", "workflow_run_id": wf, "kind": "latency", "role": "baseline",
                          "candidate_id": "", "selection": "all", "status": "complete", "started_at": "2026-12-14T00:10:00+00:00"}])
    w(d, "timing", [{"run_id": f"l-{wf}-1", "workflow_run_id": wf, "query_id": "slow", "query_text": "run: flights -> by_carrier",
                     "median_ms": 709.0, "served_from": "live", "rows_sha": "r", "times_run": 40}])
    w(d, "option", [{"workflow_run_id": wf, "run_id": f"l-{wf}-1", "simulation_id": "sim1", "option": o, "kind": kind,
                     "source": src, "covered": n, "faster_queries": n, "p50_before_ms": 709.0, "p50_after_ms": after,
                     "p95_before_ms": 709.0, "p95_after_ms": after, "simulated_at": "2026-12-14T00:30:00+00:00"}
                    for o, kind, src, n, after in (("baseline", "none", "", 0, 709.0), ("fastest", "materialized", "flights", 1, 26.0),
                                                   ("small", "rollup", "flights", 1, 90.0))])
    # One whose table answers a query in a time nobody knows, and a search that picked no table: not a set of tables.
    w(d, "option", [{"workflow_run_id": wf, "run_id": f"l-{wf}-1", "simulation_id": "sim1", "option": o, "kind": kind,
                     "source": "flights", "covered": n, "faster_queries": "", "p50_before_ms": 709.0, "p95_before_ms": 709.0,
                     "simulated_at": "2026-12-14T00:30:00+00:00"} for o, kind, n in (("whole", "materialized", 1), ("cheapest", "none", 0))])


def silent_run(d: pathlib.Path, wf: str = SILENT_WF, ended: tuple = ()) -> None:
    """A run that started a step and was heard of no more. Served as stored, its facts were never filled."""
    w = history_model_test.write
    step = {"workflow_run_id": wf, "task": "improve-latency", "kind": "improve_latency", "seq": 1, "command": False}
    w(d, "workflow", [{"workflow_run_id": wf, "origin": "local", "started_at": "2026-12-15T00:00:00+00:00"}])
    w(d, "step", [{**step, "event": "started", "at": "2026-12-15T00:00:00+00:00"}, *({**step, **e} for e in ended)])


def blocked_then_ended(d: pathlib.Path) -> None:
    """A run its conductor ended with the reason `blocked`, and why."""
    silent_run(d, ENDED_WF, ({"event": "ended", "at": "2026-12-15T00:20:00+00:00", "status": "stopped", "reason": "blocked",
                              "why": "the host refused every replay"},))


FIXTURES = {"blocked": (blocked_run,), "blocked_ended": (blocked_then_ended,), "set_grew": (set_grew,), "scored_changed": (scored_changed,), "answer_page": (answer_page,), "page_more": (page_more,), "page_later": (page_later,),
            "held_out": (held_out_page,), "held_out_alone": (held_out_alone_rests_on_the_judges,),
            "decisions": (decisions,), "edits": (edits,), "later_runs": (later_runs,), "three_checks": (history_model_test.three_checks, a_flip), "voided": (voided_try,), "void_run": (void_run,),
            "parts": (try_in_parts,), "groups": (search_groups,), "words": (verdict_words,),
            "split": (record_test.retrieval_split,), "latency": (latency_run,), "latency_band": (latency_band,),
            "latency_kept3": (latency_kept_unreplayed,), "latency_last": (latency_rejected_last,),
            "rerun": (quality_rerun,), "unsure": (quality_unsure,), "hashes": (model_hashes,), "full": (full_or_not,),
            "one_file": (one_file_hash,),
            "option_two": (two_on_one_option,), "pairs_failed": (pairs_failed,), "pairs_unstable": (pairs_unstable,), "pairs_noise": (pairs_noise,),
            "pairs_band": (pairs_noise_band,), "beside": (confirms_beside,), "bytes": (replay_bytes,),
            "two_targets": (record_test.two_target_rows,), "noise_first": (latency_noise_first,),
            "two_sims": (two_simulations,), "hand_latency": (with_hand_tables,),
            "hand_targets": (functools.partial(with_hand_tables, goal="targets"),),
            "hand_kept": (functools.partial(with_hand_tables, wrote="sim-1-hand-tables"),), "search_after_run": (search_after_run,),
            # A record both guides can follow: a question wrong at first and right at the latest measurement, with a
            # kept change aimed at it, and a slow query a kept latency change's stored table made fast.
            "guides": (guides,)}


class Served(unittest.TestCase):
    def run_view(self, pkg: str, source: str, view: str, where: str = "", target: str = TARGET) -> list[dict]:
        more = f", {where}" if where else ""
        return SERVER.rows(pkg, f"run: {source} -> {view} + {{ where: target = '{target}'{more} }}")


class BlockedRun(Served):
    def needs(self, pkg):
        return {r["what"]: (r["n"], r["why"], r["ord"]) for r in self.run_view(pkg, "attention", "needs_person", target="t")}

    def kind(self, pkg, wf):
        (run,) = self.run_view(pkg, "workflows", "run_row", f"workflow_run_id = '{wf}'", "t")
        (k,) = run["kinds"]
        return run, (k["status"], k["reason"], k["reason_why"])

    def test_an_error_nothing_got_past_reads_blocked_and_needs_a_person_with_the_error(self):
        run, kind = self.kind("blocked", BLOCKED_WF)
        self.assertEqual(kind, ("blocked", "crashed", CRASH))
        self.assertEqual((run["steps_running"], run["steps_stopped"]), (0, 1))
        self.assertEqual((run["options_scored"], run["options_faster"], run["options_unknown"]), (3, 2, 1))
        needs = self.needs("blocked")
        self.assertEqual(needs["blocked"], (1, CRASH, 0))
        self.assertEqual(needs["stopped"][0], 0)

    def test_a_silent_run_is_lost_even_with_no_facts_stored(self):
        self.assertEqual(self.kind("silent", SILENT_WF)[1][0], "lost")
        self.assertEqual(self.needs("silent")["stopped"][0], 1)

    def test_a_run_ended_blocked_says_why(self):
        self.assertEqual(self.kind("blocked_ended", ENDED_WF)[1], ("stopped", "blocked", "the host refused every replay"))
        needs = self.needs("blocked_ended")
        self.assertEqual((needs["blocked"], needs["stopped"][0]), ((1, "the host refused every replay", 0), 0))

    def test_the_options_of_a_run_that_opened_no_change_are_listed(self):
        got = self.run_view("blocked", "options", "by_option", target="t")
        self.assertEqual(sorted((o["option"], o["chosen"]) for o in got),
                         [("baseline", False), ("cheapest", False), ("fastest", False), ("small", False), ("whole", False)])


class SearchFamily(Served):
    """search_checks, search_items and search_moves, as the app reads them."""

    @classmethod
    def setUpClass(cls):
        cls.wf = WF

    def test_each_check_says_where_its_change_stands(self):
        wf = self.wf
        got = {r["run_id"]: (r["state"], r["working_found"], r["working_items"], r["is_current"], r["bar_reached"])
               for r in self.run_view("wait", "search_checks", "over_time")}
        self.assertEqual(got, {f"s-{wf}-base1": ("base", 6, 10, False, False),
                               f"s-{wf}-c1": ("dropped", 0, 10, False, False),
                               f"s-{wf}-c2": ("waiting", 9, 10, True, True)})
        c2 = {r["run_id"]: r for r in self.run_view("wait", "search_checks", "over_time")}[f"s-{wf}-c2"]
        # The loop's standing as R measure --search stored it on the decision.
        self.assertEqual((c2["loop_base_found"], c2["loop_base_items"], c2["loop_lost"]), (6, 10, 0))
        self.assertEqual((c2["base_working_found"], c2["items_gained"], c2["result"]), (6, 3, "kept"))
        c1 = {r["run_id"]: r for r in self.run_view("wait", "search_checks", "over_time")}[f"s-{wf}-c1"]
        self.assertEqual((c1["result"], c1["answer_checked"]), ("dropped", False))
        self.assertTrue(c1["reason_code"])
        # After the answer check of the kept change, it reads as answer checked.
        done = {r["run_id"]: r["state"] for r in self.run_view("done", "search_checks", "over_time")}
        self.assertEqual(done[f"s-{wf}-c2"], "answer_checked")

    def test_a_change_kept_at_search_then_dropped_at_its_answer_check_says_so(self):
        """Both changes passed the search check; their answer check lost q3, so both were dropped there. The
        reason is the newest event's code, in rules.json's words in the app."""
        wf = LOST_WF
        got = {r["run_id"]: (r["state"], r["result"], r["answer_checked"], r["answer_reason_code"])
               for r in self.run_view("lost", "search_checks", "over_time")}
        self.assertEqual(got, {f"s-{wf}-base1": ("base", None, False, None),
                               f"s-{wf}-c1": ("answer_dropped", "kept", True, "lost_at_confirm"),
                               f"s-{wf}-c2": ("answer_dropped", "kept", True, "lost_at_confirm")})
        rules = json.loads((history_model.TEMPLATE / "rules.json").read_text())
        self.assertEqual(rules["reasons"]["lost_at_confirm"]["words"], record.decide_rules.REASON_WORDS["lost_at_confirm"])
        # A change dropped at its answer check is not one the search check dropped with no answer run.
        (run,) = self.run_view("lost", "search_checks", "by_run")
        self.assertEqual((run["dropped_free"], run["waiting"]), (0, 0))

    def test_the_run_counts_the_answer_checks_it_did_not_pay_for(self):
        self.assertEqual(self.run_view("wait", "search_checks", "by_run"), [
            {"workflow_run_id": self.wf, "changes_checked": 2, "decided": 2, "dropped_free": 1, "waiting": 1, "checks": 3,
         "bar_reached": 1}])

    def test_each_question_at_the_newest_check_with_its_searches_and_causes(self):
        wf = self.wf
        rows = self.run_view("wait", "search_items", "current")
        self.assertEqual({r["run_id"] for r in rows}, {f"s-{wf}-c2"})
        self.assertEqual(len(rows), 10)
        q0 = next(r for r in rows if r["qid"] == "q0")
        self.assertEqual((q0["found"], q0["searches"], q0["searches_sent"]),
                         (True, "measure: total q0; dimension: region q0", 2))
        self.assertTrue(q0["first_hits"])
        # Missed first; a question not found carries the cause and owner Diagnose stored.
        self.assertFalse(rows[0]["found"])
        missed = [r for r in rows if not r["found"]]
        self.assertTrue(all(r["causes"] and r["owners"] for r in missed), missed)

    def test_every_query_the_app_runs_on_these_sources_runs(self):
        """Each all(...) and one(...) call in app.js on a source of the static files, as the app writes it:
        scoped by target, and by its field for one row."""
        static = "\n".join((history_model.PACKAGE_TEMPLATE / n).read_text() for n in history_model.STATIC_MODELS)
        ours = set(re.findall(r"^source: (\w+) is ", static, re.M))
        app = (history_model.TEMPLATE / "app.js").read_text()
        calls = [(s, v, None) for s, v in re.findall(r"\ball\('(\w+)', '(\w+)'\)", app) if s in ours]
        calls += [c for c in re.findall(r"\bone\('(\w+)', '(\w+)', '`?(\w+)`?'", app) if c[0] in ours]
        self.assertGreaterEqual(len(calls), 6)
        answer = f"q-{self.wf}-2a-k|q0|0"
        ids = {"workflow_run_id": self.wf, "candidate_id": f"{self.wf}_c2", "qid": "q0", "run_id": f"q-{self.wf}-2a-k",
               "key": answer, "answer_key": answer, "undone_by": f"{self.wf}_c2", "check_run": f"s-{self.wf}-base1"}
        for source, view, field in calls:
            # a field with no row in this record (a replayed query, an option) still has to run
            where = f"{field} = '{ids.get(field, 'none')}'" if field else ""
            got = self.run_view("done", source, view, where)
            # The fixture's server sent no trace of its ranking, so its record holds no candidates: the view runs.
            # And this record has no held-out question, so the count of those at the newest check has no row.
            if source.startswith("search_") and source != "search_candidates" and view != "held_out_current":
                self.assertTrue(got, f"{source} -> {view} by {field}")

    def test_the_statuses_of_a_check_add_up_to_its_questions(self):
        """Every search outcome, no route and not judged are each a count of their own, on the check and on
        the check it was compared with, and each check says how its searches were ranked."""
        rows = self.run_view("done", "search_checks", "over_time")
        self.assertTrue(rows)
        for r in rows:
            self.assertEqual(r["first_search"] + r["later_search"] + r["listing"] + r["never"] + r["no_route"]
                             + r["undecided"], r["items"], r)
            self.assertEqual((r["found"], r["ranked_by"]), (r["first_search"], "lexical"), r)
            if not r["is_base"]:
                self.assertIsNotNone(r["base_no_route"])

    def test_the_one_measure_reads_try_by_try_from_the_stored_rows(self):
        """search_tries, search_try_pairs, try_fields, search_cards, search_calls and question_routes: the
        sources a person asks the study's questions of, over a record R wrote."""
        wf = self.wf
        checks = {r["run_id"]: r for r in self.run_view("done", "search_checks", "over_time")}
        said = SERVER.rows("done", "run: search_tries -> sentence + { where: instrument = 'search' }")
        self.assertEqual({r["check_run"] for r in said}, set(checks))
        for r in said:
            # The sentence counts working questions, and its parts add up to the check's own counts.
            self.assertEqual(r["by_first_search"] + r["by_later_search"] + r["by_listing_only"] + r["never_returned"],
                             r["questions"], r)
            self.assertEqual(r["questions"] + r["no_route"] + r["not_judged"], checks[r["check_run"]]["working_items"], r)
            self.assertEqual((r["by_first_search"], r["ranked"]), (checks[r["check_run"]]["working_found"], "lexical"), r)
            self.assertLessEqual(r["on_first_source"], r["by_first_search"], r)
            # Of the never: those that read the field's name in a description.
            self.assertLessEqual(r["named_in_description"], r["never_returned"], r)
            # Every stored try's one call was a search, so the stricter first-call count is the same here.
            self.assertEqual((r["first_call_passed"], r["first_call_judged"], r["first_call_unknown"]),
                             (r["by_first_search"], r["questions"], 0), r)
        # The answer run's own reading is a row of the same source, one per try and question.
        own = SERVER.rows("done", "run: search_tries -> { where: instrument = 'answer'; group_by: check_run; "
                                  "aggregate: tries is count(), questions is count(qid) }")
        self.assertTrue(own and all(r["tries"] == r["questions"] for r in own), own)
        # One question at one check: its search outcome, the source that held everything and its rank.
        tries = SERVER.rows("done", f"run: search_tries -> of_question + {{ where: check_run = 's-{wf}-base1' "
                                    f"and qid = 'q0' }}")
        # The base's searches returned the measure and never the dimension: the try says which field, and the
        # search that fell short with what it returned.
        self.assertEqual([(t["try_n"], t["run"], t["search_outcome"], t["missing"], t["fell_short"], t["fell_short_scope"],
                           t["fell_short_returned"], t["searches"], t["listings"]) for t in tries],
                         [(n, f"q-{wf}-1{side}", "never", "dimension:s:region", "measure: total q0; dimension: region q0",
                           "the package", "measure:s:total", 1, 0) for n, side in ((1, "a"), (2, "b"))])
        # The cards of the call that try sent: each source with its rank among the sources returned.
        # A try names where its calls are stored (a check's under its measurement), and `attempt` is the try.
        cards = SERVER.rows("done", f"run: search_cards -> of_call + {{ where: qid = 'q0' and run_id = "
                                    f"'{tries[0]['calls_run_id']}' }}")
        self.assertEqual([(c["attempt"], c["seq"], c["source"], c["source_rank"], c["field_list"]) for c in cards],
                         [(1, 1, "s", 1, "measure:s:total"), (2, 1, "s", 1, "measure:s:total")])
        calls = SERVER.rows("done", "run: search_calls -> by_run")
        self.assertTrue(calls and all(c["calls"] >= c["scoped_calls"] for c in calls), calls)
        # Each route of a question, with where it came from and whether it gives the golden's value.
        routes = SERVER.rows("done", "run: question_routes -> of_question + { where: qid = 'q0' }")
        self.assertTrue(routes and all(r["origin"] == "golden_agent" and r["state"] == "reproduces" for r in routes), routes)
        # The other three run on a record with nothing for them to say.
        for q in ("search_try_pairs -> differences", "try_fields -> by_run", "try_fields -> rescued",
                  "question_routes -> by_origin", "question_routes -> attested"):
            self.assertIsInstance(SERVER.rows("done", f"run: {q}"), list, q)

    def test_the_headline_compares_the_first_and_latest_check_made_the_same_way(self):
        """A base measured twice leaves an earlier check the later one replaces. A check made before an answer
        run decides nothing: it is the newest check of the model in use, and never the latest the headline
        compares. So the headline reads the loop's own base check and the change kept at search."""
        wf = self.wf
        got = {r["run_id"]: (r["state"], r["replaced"], r["compared"], r["is_first_compared"], r["is_latest_compared"],
                             r["is_current"]) for r in self.run_view("again", "search_checks", "over_time")}
        self.assertEqual(got, {
            "s-early-base": ("base", True, False, False, False, False),
            f"s-{wf}-base1": ("base", False, True, True, False, False),
            f"s-{wf}-c1": ("dropped", False, False, False, False, False),
            # Decided by the search rule: a later check of the same change does not replace it.
            f"s-{wf}-c2": ("answer_checked", False, True, False, True, False),
            "s-before-answers": ("before_answers", False, False, False, False, True)})

    def test_each_search_status_reads_beside_the_answers_on_the_same_model_version(self):
        """A search status is no verdict on an answer: the working questions of a check, by status, with how
        the answers of the answer check on the same model version came out. A check whose model version no
        answer run measured has none to show."""
        wf = self.wf
        rows = self.run_view("done", "search_answers", "by_status")
        by = {}
        for r in rows:
            by.setdefault(r["run_id"], []).append(r)
        for run, got in by.items():
            for r in got:
                self.assertEqual(r["right_every"] + r["right_some"] + r["right_none"], r["answered"], r)
                self.assertLessEqual(r["answered"], r["questions"], r)
        checks = {r["run_id"]: r for r in self.run_view("done", "search_checks", "over_time")}
        for run, got in by.items():
            self.assertEqual(sum(r["questions"] for r in got), checks[run]["working_items"], run)
        # The dropped change's model version was never answered. The kept change's was, by its answer check:
        # every working question of its search check has answers beside its status.
        self.assertEqual(sum(r["answered"] for r in by[f"s-{wf}-c1"]), 0)
        self.assertEqual(sum(r["answered"] for r in by[f"s-{wf}-c2"]), checks[f"s-{wf}-c2"]["working_items"])
        # The question search missed was right on every try: missed is no verdict on the answer.
        self.assertEqual({r["status"]: (r["questions"], r["right_every"]) for r in by[f"s-{wf}-c2"]},
                         {"first_search": (9, 9), "never": (1, 1)})
        # Each question of the newest check carries its own answers, or none.
        for r in self.run_view("done", "search_answers", "current_answered"):
            self.assertIn(r["answers_right"], (None, "every", "some", "none"), r)
            self.assertEqual(r["answers_right"] is None, r["answer_tries"] == 0, r)

    def test_the_questions_a_change_moved(self):
        moved = self.run_view("wait", "search_moves", "of_candidate", f"candidate_id = '{self.wf}_c2'")
        self.assertEqual({(r["qid"], r["moved"]) for r in moved if r["moved"] != "same"},
                         {("q0", "gained"), ("q1", "gained"), ("q2", "gained")})


class CheckFamily(Served):
    """checks, check_splits, quality_points and flips, as the app reads them."""

    def test_the_quality_number_pools_each_check_of_the_model_in_use(self):
        """A baseline's check and a kept change's check are points; a dropped change's check never is. Each
        point pools its two tries, with record.wilson's range."""
        got = self.run_view("three_checks", "quality_points", "trend", "split = 'all'", "t")
        self.assertEqual([(r["check_n"], r["passed"], r["scored"], r["questions"]) for r in got],
                         [(1, 3, 8, 4), (2, 7, 8, 4)])
        for r in got:
            low, high = record.wilson(r["passed"], r["scored"])
            self.assertAlmostEqual(r["low"], low, places=12)
            self.assertAlmostEqual(r["high"], high, places=12)
            self.assertEqual(r["rate"], r["passed"] / r["scored"])

    def test_a_check_with_a_voided_try_is_no_point(self):
        self.assertEqual([r["check_n"] for r in self.run_view("voided", "quality_points", "trend", "split = 'all'", "t")],
                         [1])

    def test_each_check_names_its_tries_runs_and_rates(self):
        wf = WF
        k = {r["check_n"]: r for r in self.run_view("done", "checks", "in_run", f"workflow_run_id = '{wf}'")}
        self.assertEqual((k[2]["run_a"], k[2]["run_b"], k[2]["verdict"], k[2]["selection"], k[2]["role"]),
                         (f"q-{wf}-2a-k", f"q-{wf}-2b-k", "VALID", "all", "candidate"))
        rates = {(r["check_n"], r["side"], r["split"]): (r["passed"], r["scored"])
                 for r in self.run_view("done", "check_splits", "in_run", f"workflow_run_id = '{wf}'")}
        self.assertEqual(rates[(2, "b", "all")], (k[2]["passed_b"], k[2]["compared"]))

    def test_a_flip_says_its_class_and_who_fixes_it(self):
        from boxes import diagnose_rules
        (f,) = self.run_view("three_checks", "flips", "by_question", "qid = 'q3'", "t")
        self.assertEqual((f["check_n"], f["verdict_a"], f["verdict_b"], f["cause"], f["dimension"], f["owner"]),
                         (2, "match", "no_match", "answerer_slip", "population", diagnose_rules.flip_owner("answerer_slip")))
        self.assertEqual([(r["cause"], r["flips"]) for r in self.run_view("three_checks", "flips", "by_class", "", "t")],
                         [("answerer_slip", 1)])


class AnswerFamily(Served):
    """answers, measurement_splits, retrieval_points and retrieval_needs, as the app reads them."""

    def test_an_answer_says_its_verdict_in_words(self):
        """A needs_human answer says why it was left for a person; an old near match converts to wrong."""
        got = [r["outcome"] for r in sorted(self.run_view("words", "answers", "by_question", "", "t"), key=lambda r: r["qid"])]
        self.assertEqual(got, ["judges disagreed", "wrong", "judges not sure", "left for a person",
                               "not counted: key judged wrong"])

    def test_search_counts_every_answer_with_a_verdict(self):
        """Whether search delivered does not depend on the verdict: an unsure answer is in the search totals,
        in a group of its own, and an old near match is wrong."""
        (p,) = self.run_view("groups", "retrieval_points", "in_run", "workflow_run_id = 'w1'", "t")
        self.assertEqual([p[c] for c in ("found_right", "found_wrong", "found_neither", "missed_right", "missed_wrong",
                                          "missed_neither", "checked", "found", "not_checkable", "not_scored",
                                          "entities_found", "entities_needed")], [1, 0, 1, 0, 2, 0, 4, 2, 1, 2, 6, 8])
        got = {r["qid"]: r["retrieval_group"] for r in self.run_view("groups", "answers", "by_question", "", "t")}
        self.assertEqual([got[q] for q, *_ in GROUPED], ["found_right", "missed_wrong", "missed_wrong", "found_neither",
                                                         "not_checkable", "not_scored", "not_scored"])

    def test_each_answer_is_in_one_search_group(self):
        got = {r["qid"]: (r["retrieval_group"], r["recall"])
               for r in self.run_view("split", "answers", "by_question", "run_id = 'r_a'")}
        self.assertEqual(got, {"q1": ("found_right", 1.0), "q2": ("found_wrong", 1.0), "q3": ("missed_right", 0.5),
                               # An unsure answer is neither right nor wrong; whether search delivered does not
                               # depend on the verdict, so it is in the split, in a neither group.
                               "q4": ("missed_neither", 0.0), "q5": ("not_checkable", None),
                               "q6": ("not_scored", 1.0), "q7": ("missed_wrong", 0.5), "q8": ("found_right", 1.0),
                               "q9": ("not_checkable", None), "q10": ("not_scored", 1.0)})

    def test_each_try_counts_its_groups_and_only_the_model_in_use_trends(self):
        rows = {r["run_id"]: r for r in self.run_view("split", "retrieval_points", "in_run", "workflow_run_id = 'w1'")}
        p = rows["r_a"]
        # q4's unsure answer has a verdict, so search counts it (missed, neither), and it is not "not scored" (q6 and
        # q10 have no verdict).
        self.assertEqual([p[k] for k in ("found_right", "found_wrong", "found_neither", "missed_right", "missed_wrong",
                                         "missed_neither", "not_checkable", "unsure", "not_scored", "checked",
                                         "found", "scored", "passed")],
                         [2, 1, 0, 1, 1, 1, 2, 1, 2, 6, 3, 7, 5])
        self.assertAlmostEqual(p["mean_recall"], 4 / 6)
        self.assertAlmostEqual(p["found_share"], 0.5)
        # A candidate's draft is never the model in use, nor a run that did not complete; the newest that is, is latest.
        self.assertEqual({r: rows[r]["in_use"] for r in rows}, {"r_a": True, "r_b": True, "r_c": False, "r_d": False})
        self.assertEqual([r["run_id"] for r in self.run_view("split", "retrieval_points", "trend")], ["r_a", "r_b", "r_c"])
        self.assertEqual([r["run_id"] for r in self.run_view("split", "retrieval_points", "by_target")], ["r_b"])

    def test_a_try_measured_in_parts_names_every_part(self):
        (p,) = self.run_view("parts", "retrieval_points", "in_run", "workflow_run_id = 'w1'", "t")
        self.assertEqual((p["run_id"], p["parts"], p["run_ids"]), ("r_a1", 2, "r_a1,r_a2"))

    def test_the_latest_retrieval_point_is_the_kept_candidates_try(self):
        latest = [r["run_id"] for r in self.run_view("three_checks", "retrieval_points", "by_target", "", "t")]
        self.assertEqual(latest, ["q-t_2612100000-2b"])

    def test_a_measurement_s_pass_rate_per_split_and_for_all(self):
        """Try 2a of the kept change: four questions, three working and one holdout, all right."""
        got = {r["split"]: r for r in self.run_view("three_checks", "measurement_splits", "by_split",
                                                     "run_id = 'q-t_2612100000-2a'", "t")}
        self.assertEqual({k: (r["passed"], r["scored"], r["questions"]) for k, r in got.items()},
                         {"all": (4, 4, 4), "dev": (3, 3, 3), "holdout": (1, 1, 1)})
        for r in got.values():
            for got_end, end in zip((r["low"], r["high"]), record.wilson(r["passed"], r["scored"])):
                self.assertAlmostEqual(got_end, end, places=12)
        # Try 1a of the baseline: two right and two wrong. Its old near match is wrong now (fixture_values.py):
        # close is wrong, so it is scored.
        (a,) = self.run_view("three_checks", "measurement_splits", "by_split", "run_id = 'q-t_2612100000-1a' and split = 'all'", "t")
        self.assertEqual((a["passed"], a["scored"], a["questions"], a["not_scored"]), (2, 4, 4, 0))

    def test_an_answer_names_its_measurement_and_its_search_needs(self):
        wf = WF
        rows = self.run_view("done", "answers", "by_question", f"run_id = 'q-{wf}-2a-k'")
        self.assertEqual(len(rows), 10)
        (one,) = self.run_view("done", "answers", "one", f"`key` = '{rows[0]['key']}'")
        # The kept change's check is also the confirm check of the kept edits.
        self.assertEqual(one["measurement_label"], "every kept change, on every question · try 1 of 2")
        qid = one["qid"]
        self.assertEqual((one["answer_text"], one["turns"], one["verdict"], one["outcome"]),
                         (f"It is 7 for {qid}.", 3, "match", "right"))
        # The fake answerer's calls are not in its transcript, so its search could not be judged: said as
        # that, never as a miss, and no need is listed for it.
        self.assertEqual((one["search_outcome"], one["retrieval_state"]), ("undecided", "not_checkable"))
        self.assertEqual(self.run_view("done", "retrieval_needs", "of_answer", f"answer_key = '{rows[0]['key']}'"), [])


class AnswerPage(Served):
    """One answer's page (AP1): the try's outcome, the golden's routes on its model version, what search did,
    and what its queries used."""

    def test_each_try_carries_its_outcome_its_tag_its_route_check_and_its_search_status(self):
        got = {r["qid"]: (r["try_outcome"], r["wrong_tag"], r["route_check"], r["retrieval_state"], r["stale_routes"])
               for q in PAGE_TRIES for r in self.run_view("answer_page", "answers", "one", f"`key` = 'r_a|{q}|0'", "t")}
        self.assertEqual(got, {
            "q1": ("right", "", "expected", "complete", False),
            "q2": ("right_other_route", "", "other", "short", False),
            # The model does not define the term: nothing to find, never a miss.
            "q3": ("wrong", "another_definition", "unchecked", "nothing_to_find", False),
            # A route stored for it on this model version no longer gives the golden's value: its routes are stale,
            # whatever search did for the answer.
            "q4": ("right", "", "other", "complete", True),
            "q5": ("followed_policy", "", "unchecked", "not_checkable", False)})

    def test_a_question_s_tries_on_one_model_version_come_with_their_outcomes_in_order(self):
        rows = sorted(self.run_view("answer_page", "answers", "by_run", "qid = 'q4'", "t"), key=lambda r: r["measured_at"])
        self.assertEqual([(r["run_id"], r["try_outcome"], r["wrong_tag"], r["model_version"]) for r in rows],
                         [("r_a", "right", "", "c0ffee"), ("r_b", "wrong", "outside_tolerance", "c0ffee")])
        # The measurement's list of answers says each try's outcome too.
        listed = {r["qid"]: r["try_outcome"] for r in self.run_view("answer_page", "answers", "by_question", "run_id = 'r_a'", "t")}
        self.assertEqual(listed["q2"], "right_other_route")

    def test_a_person_s_override_states_the_try_s_outcome_over_the_judge_s(self):
        (a,) = self.run_view("answer_page", "answers", "one", "`key` = 'r_b|q3|0'", "t")
        self.assertEqual((a["outcome"], a["passed"], a["scorer"], a["try_outcome"], a["wrong_tag"]),
                         ("right", True, "person", "right_other_route", ""))
        (b,) = self.run_view("answer_page", "answers", "one", "`key` = 'r_a|q3|0'", "t")
        self.assertEqual((b["outcome"], b["try_outcome"], b["wrong_tag"]), ("wrong", "wrong", "another_definition"))

    def test_the_golden_s_routes_on_the_answer_s_model_version_by_source(self):
        rows = self.run_view("answer_page", "answer_routes", "of_answer", "answer_key = 'r_a|q2|0'", "t")
        self.assertEqual([(r["seq"], r["route_source"], r["joins"] or "", json.loads(r["fields_json"]), r["state"],
                           r["why_state"] or "") for r in rows],
                         [(1, "order_items", "", ["customer_count"], "reproduces", ""),
                          (2, "customers", "orders", ["customer_count"], "differs", "it gives 1,000, not 974")])
        # A question that rests on a term the model lacks has one row, with no query and the term.
        (none,) = self.run_view("answer_page", "answer_routes", "of_answer", "answer_key = 'r_a|q3|0'", "t")
        self.assertEqual((none["question_state"], none["query"], json.loads(none["missing_json"])),
                         ("nothing_to_find", None, [{"term": "summer", "why": "the model has no season field"}]))
        # A question with no routes on this model version has no row.
        self.assertEqual(self.run_view("answer_page", "answer_routes", "of_answer", "answer_key = 'r_a|q5|0'", "t"), [])

    def test_each_query_the_answer_ran_with_what_it_read(self):
        rows = self.run_view("answer_page", "answer_queries", "of_answer", "answer_key = 'r_a|q2|0'", "t")
        self.assertEqual([(r["seq"], r["query_source"], r["joins"] or "", json.loads(r["fields_json"]), r["failed"],
                           r["error"] or "", r["final"], r["known"]) for r in rows],
                         [(1, "order_items", "", [], True, "no such field", False, True),
                          (2, "customers", "orders", ["customer_count"], False, "", True, True)])
        (q1,) = [r for r in self.run_view("answer_page", "answer_queries", "of_answer", "answer_key = 'r_a|q1|0'", "t")
                 if r["final"]]
        self.assertEqual(q1["query_view"], "by_x")
        self.assertEqual(self.run_view("answer_page", "answer_queries", "of_answer", "answer_key = 'r_a|q5|0'", "t"), [])

    def test_who_settles_each_revision_of_the_golden_and_the_set_s_own_definitions(self):
        got = self.run_view("answer_page", "golden_authority", "of_question", "qid = 'q3'", "t")
        self.assertEqual([(r["revision"], r["authority"]) for r in got], [(2, "business_definition"), (1, "data")])
        # The set's definitions, as the page asks for them (app.js Q.setMeta).
        (meta,) = SERVER.rows("answer_page", "run: set_meta -> { select: set_json, revision; order_by: revision desc; "
                                             "limit: 1 } + { where: target = 't' }")
        self.assertEqual(json.loads(meta["set_json"])["conventions"][0]["id"], "summer")


class PageMore(Served):
    """What the pages read beside an answer: the groups for nothing to find, when a change was tried, the change
    that defined a term, the findings made without a score, what awaits sign-off, and who settles a golden."""

    def test_a_try_counts_its_answers_with_nothing_to_find_by_verdict_apart_from_the_unchecked(self):
        got = {r["run_id"]: (r["not_checkable"], r["nothing_right"], r["nothing_wrong"], r["nothing_neither"])
               for r in self.run_view("answer_page", "retrieval_points", "in_run", "workflow_run_id = 'w1'", "t")}
        # Try a: q3 wrong with nothing to find, q5 not checked. Try b: a person overrode q3 to right.
        self.assertEqual(got, {"r_a": (2, 0, 1, 0), "r_b": (2, 1, 0, 0)})
        states = {r["qid"]: (r["retrieval_group"], r["retrieval_state"])
                  for r in self.run_view("answer_page", "answers", "by_question", "run_id = 'r_a'", "t")}
        self.assertEqual((states["q3"], states["q5"]), (("not_checkable", "nothing_to_find"),
                                                       ("not_checkable", "not_checkable")))
        (miss,) = self.run_view("answer_page", "answers", "misses", "run_id = 'r_a'", "t")
        self.assertEqual((miss["qid"], miss["retrieval_state"], miss["try_outcome"], miss["wrong_tag"]),
                         ("q3", "nothing_to_find", "wrong", "another_definition"))

    def test_a_change_is_placed_in_time_by_when_it_was_tried_and_says_what_it_states(self):
        (c,) = self.run_view("page_more", "candidates", "candidate_row", "candidate_id = 'w1_c1'", "t")
        self.assertEqual((c["tried_at"][:16], c["last_event_at"][:16]), ("2026-12-11T03:00", "2026-12-11T05:00"))
        self.assertEqual(c["row_kind"], "change")  # the mark the app adds a change's words by (withWords)
        self.assertEqual((c["status"], c["reason"]), ("kept", "search_gain_held"))
        # A define edit with no attested source: flagged by the gate its row stores, with the reason given.
        self.assertEqual((c["edit_kind"], c["attested_source"] or "", c["gates"], c["why"]),
                         ("define", "", "source_missing", "the owner is away"))
        # The overfit note the run's end stored with it: its key (compare_rules.OVERFIT_WORDS) and the siblings read.
        self.assertEqual((c["overfit"], c["overfit_siblings"]), ("held", "q2,q4"))

    def test_a_kept_change_names_the_questions_whose_terms_its_model_version_defines(self):
        got = SERVER.rows("page_more", "run: defined_by_kept -> { select: qid, defined_by; order_by: qid }")
        # q3's routes still say the model lacks a term, and q5 has no route: neither is defined by the change.
        self.assertEqual([(r["qid"], r["defined_by"]) for r in got],
                         [("q1", "w1_c1"), ("q2", "w1_c1"), ("q4", "w1_c1")])
        # With no kept change measured on the model version, nothing is named.
        self.assertEqual(SERVER.rows("answer_page", "run: defined_by_kept -> { select: qid }"), [])

    def test_the_change_that_defined_a_term_is_the_first_kept_one_not_the_newest(self):
        # Paid run 7: change 3 stood on change 2, so its model version had the routes too, and the Search page
        # said change 3 defined what change 2 had.
        got = SERVER.rows("page_later", "run: defined_by_kept -> { select: qid, defined_by; order_by: qid }")
        self.assertEqual([(r["qid"], r["defined_by"]) for r in got],
                         [("q1", "w1_c1"), ("q2", "w1_c1"), ("q4", "w1_c1")])

    def test_an_answer_whose_routes_value_was_never_stored_reads_its_model_version_s_routes(self):
        # Paid run 7: the base answers' Scorecards named a Routes value with no row in the record, and the page
        # said that no route was written for this question on this model version, above a route check that
        # found one.
        self.assertEqual(SERVER.rows("page_later", "run: route -> { where: routes_id = 'rt-never-stored'; "
                                                   "aggregate: n is count() }", "record.malloy")[0]["n"], 0)
        rows = self.run_view("page_later", "answer_routes", "of_answer", "answer_key = 'r_d|q2|0'", "t")
        self.assertEqual([(r["seq"], r["route_source"], r["state"]) for r in rows],
                         [(1, "order_items", "reproduces"), (2, "customers", "differs")])
        # An answer whose Routes value is stored reads that one, as before.
        ids = {r["run_id"]: r["routes_id"] for r in SERVER.rows(
            "page_later", "run: answer -> { where: qid = 'q2'; select: run_id, routes_id }")}
        self.assertEqual(ids["r_a"], ids["r_d"])
        self.assertNotIn("rt-never-stored", ids.values())
        # A question with no route on the model version still has none.
        self.assertEqual(self.run_view("page_later", "answer_routes", "of_answer", "answer_key = 'r_c|q6|0'", "t"), [])

    def test_a_search_check_made_before_a_change_s_answer_check_decides_nothing_and_is_in_use_once_the_change_is_kept(self):
        # The replay of paid run 7: an answer candidate's search check has no comparison and no decision. It read
        # as "undecided" and never as a check of the model in use, so the Search page kept the older check.
        rows = {r["run_id"]: r for r in self.run_view("page_later", "search_checks", "over_time", "", "t")}
        self.assertEqual({k: (r["state"], r["in_use"], r["is_current"], r["last_event"]) for k, r in rows.items()},
                         {"s_c2": ("before_answers", True, True, "kept"),
                          # A change still open: its check is not one of the model in use.
                          "s_c3": ("before_answers", False, False, "open")})
        self.assertEqual((rows["s_c2"]["result"], rows["s_c2"]["base_scorecard_id"], rows["s_c2"]["working_found"]),
                         (None, None, 0))
        # The Search page reads each question from the kept change's check.
        self.assertEqual([(r["qid"], r["status"], r["candidate_id"])
                          for r in self.run_view("page_later", "search_items", "current", "", "t")],
                         [("q2", "never", "w1_c2")])
        # A change's page reads the questions of its own check, whatever became of the change.
        (mine,) = self.run_view("page_later", "search_items", "of_change", "candidate_id = 'w1_c3'", "t")
        self.assertEqual((mine["qid"], mine["status"], mine["run_id"], mine["first_hits"]),
                         ("q2", "never", "s_c3", "measure:customers:customer_count"))
        # Neither is a change dropped at search, or one waiting for its answer check.
        (run,) = self.run_view("page_later", "search_checks", "by_run", "workflow_run_id = 'w1'", "t")
        self.assertEqual((run["checks"], run["dropped_free"], run["waiting"]), (2, 0, 0))

    def test_a_change_carries_the_routes_written_for_it_and_why_its_overfit_note_reads_so(self):
        rows = self.run_view("page_later", "candidate_routes", "of_candidate", "candidate_id = 'w1_c2'", "t")
        # The routes of the question its row names, on the model version the change itself was measured on.
        self.assertEqual([(r["qid"], r["seq"], r["route_source"], json.loads(r["fields_json"]), r["state"]) for r in rows],
                         [("q2", 1, "order_items", ["customer_count"], "reproduces"),
                          ("q2", 2, "customers", ["customer_count"], "differs")])
        # A change whose edit had no route written again has none.
        for cid in ("w1_c1", "w1_c3"):
            self.assertEqual(self.run_view("page_later", "candidate_routes", "of_candidate", f"candidate_id = '{cid}'", "t"), [])
        (c,) = self.run_view("page_later", "candidates", "candidate_row", "candidate_id = 'w1_c2'", "t")
        self.assertEqual((c["overfit"], c["overfit_why"], c["routes_written"], c["gates"]),
                         ("not_checked", LATER_OVERFIT_WHY, "q2", "search_unreached"))
        self.assertEqual(c["attested_source"].split("; ")[1], "the finance handbook, s3")

    def test_an_answer_to_a_question_the_model_lacks_a_definition_for_has_no_route_to_check(self):
        (a,) = self.run_view("page_later", "answers", "one", "`key` = 'r_d|q3|0'", "t")
        self.assertEqual((a["route_check"], a["try_outcome"], a["retrieval_state"]), ("no_route", "right", "nothing_to_find"))
        # Its routes name the term and hold no query: the page says the model does not define it.
        (none,) = self.run_view("page_later", "answer_routes", "of_answer", "answer_key = 'r_d|q3|0'", "t")
        self.assertEqual((none["query"], json.loads(none["missing_json"])[0]["term"]), (None, "summer"))

    def test_a_need_read_off_a_query_takes_its_kind_from_the_model_s_fields(self):
        got = {r["entity"]: (r["kind"], r["kind_label"], r["source_name"], r["field"])
               for r in self.run_view("page_more", "needs", "by_entity", "", "t")}
        self.assertEqual(got["field:customers:customer_count"], ("measure", "Measure", "customers", "customer_count"))
        # One the model does not list stays a field, said with a capital like the other kinds.
        self.assertEqual(got["field:customers:made_up"], ("field", "Field", "customers", "made_up"))

    def test_a_run_the_audit_voided_says_what_the_audit_found(self):
        # Paid run 9, item 10: the app said an agent read a held-out golden. The audit found a call that named
        # the sealed folder, and the run's page now says that, with the call the end stored.
        (run,) = self.run_view("void_run", "workflows", "run_row", "workflow_run_id = 't_2612100000'", "t")
        (kind,) = run["kinds"]
        self.assertEqual((kind["kind"], kind["status"], kind["reason"]), ("improve_quality", "stopped", "golden_read"))
        self.assertEqual(kind["reason_why"], AUDIT_FOUND)

    def test_answers_right_is_the_questions_right_on_every_try_never_an_average(self):
        # The owner, 2026-12-15: a question right on one try and wrong on another is a failure the loop fixes,
        # never half a point. The app said 75.5 of 88, the average of two tries; the loop said 74, right on every
        # try. three_checks: the baseline got q1 and q2 right on try a and q1 on try b. So one question of four
        # is right, one is right on some tries, and no field holds 1.5.
        got = {r["check_n"]: (r["right_every"], r["right_some"], r["answers"])
               for r in SERVER.rows("void_run", "run: quality_history -> { where: target = 't'; select: check_n, "
                                                "right_every, right_some, answers; order_by: check_n }")}
        self.assertEqual(got[1], (1, 1, 4))
        (first,) = [r for r in self.run_view("void_run", "quality_history", "over_time", "", "t") if r["check_n"] == 1]
        self.assertEqual((first["right_every"], first["right_some"], first["right_tries"]), (1, 1, "2, 1"))
        self.assertEqual([k for k in first if "avg" in k], [])

    def test_the_model_reads_a_question_s_tries_as_the_loop_s_commands_do(self):
        # One rule, one home (compare_rules.series_reading, which R show and the keep rule read). For every
        # check of every fixture record, the model's counts are that function's over the same stored answers.
        from boxes import compare_rules
        for record_name in ("void_run", "unsure", "rerun"):
            checks = SERVER.rows(record_name, "run: quality_history -> { where: target = 't'; select: check_n, try_run_ids, "
                                              "answers, right_every, right_some, right_no_try, no_reading; order_by: check_n }")
            self.assertTrue(checks, record_name)
            for c in checks:
                runs = c["try_run_ids"].split(",")
                rows = [r for run in runs for r in SERVER.rows(
                    record_name, f"run: answers -> {{ where: run_id = '{run}'; select: qid, run_id, outcome_code, try_outcome; limit: 5000 }}")]
                by: dict = {}
                # An answer's outcome is its try's, as Score pairs them (score_rules.person_outcome): pass is a
                # right try by some route, fail a wrong one. A row stored before a try had a name holds only that.
                as_try = {"pass": "right", "fail": "wrong"}
                for r in sorted(rows, key=lambda r: runs.index(r["run_id"])):
                    by.setdefault(r["qid"], []).append(compare_rules.series_try(
                        r.get("try_outcome") or as_try.get(r.get("outcome_code")), r.get("outcome_code")))
                readings = [compare_rules.series_reading(v) for v in by.values()]
                want = (len(by), sum(1 for x in readings if compare_rules.right_every_try(x)), readings.count("some_tries"),
                        readings.count("no_try"), readings.count(None))
                self.assertEqual((c["answers"], c["right_every"], c["right_some"], c["right_no_try"], c["no_reading"]), want,
                                 (record_name, c["check_n"]))

    def test_the_findings_made_without_a_score_of_the_target_and_of_one_run(self):
        every = self.run_view("page_more", "model_findings", "every", "", "t")
        self.assertEqual([(r["finding_id"], r["instrument"], r["failure_group"], r["run_id"], r["model_version"])
                          for r in every], [("fd-stale", "answer", "X13", "r_a", ""),
                                            ("fd-read", "model_reader", "X3", None, "c0ffee")])
        # A read of the model has no run of its own: it belongs to each run that measured that model version.
        mine = self.run_view("page_more", "run_model_findings", "in_run", "workflow_run_id = 'w1'", "t")
        self.assertEqual([(r["finding_id"], r["code"], r["owner"]) for r in mine],
                         [("fd-read", "AMBIGUOUS", "model"), ("fd-stale", "STALE-ROUTES", "dataset")])
        self.assertEqual(json.loads(mine[1]["items_json"])[0]["why"], "route 1 fails")
        self.assertEqual(self.run_view("page_more", "run_model_findings", "in_run", "workflow_run_id = 'w9'", "t"), [])
        # The fixture holds a flip and an unstable finding of the answer instrument too: only a stale route is
        # a route a script found stale.
        self.assertEqual({r["code"] for r in every}, {"STALE-ROUTES", "AMBIGUOUS"})

    def test_a_question_set_aside_to_await_sign_off_comes_with_its_golden_s_repair_note(self):
        from boxes import compare_rules
        for where in ("workflow_run_id = 'w1'", "candidate_id = 'w1_c1'"):
            (row,) = self.run_view("page_more", "candidate_evidence", "set_aside", where, "t")
            self.assertEqual((row["candidate_id"], row["qid"]), ("w1_c1", "q2"))
            self.assertTrue(row["set_aside_why"].startswith(compare_rules.AWAITING_SIGNOFF))
            # No list carries a golden: who signs is read from the question's own golden, one question at a time.
            self.assertNotIn("golden_json", row)
        (rev,) = self.run_view("page_more", "golden_history", "revisions", "qid = 'q2'", "t")
        self.assertEqual(json.loads(rev["golden_json"])["repair"]["signs"], "review_agent")

    def test_each_revision_of_a_golden_says_who_settles_it(self):
        got = self.run_view("answer_page", "golden_history", "revisions", "qid = 'q3'", "t")
        self.assertEqual([(r["revision"], r["authority"]) for r in got], [(2, "business_definition"), (1, "data")])


# Every page of one fixture, drawn in a headless browser and read as text with each folded section opened. The
# app's own check (?check=1, the data app kit's) reads only what is drawn, so a fault inside a folded section
# passed it: paid run 7's question pages printed "[object Object]" under "What the judge accepts" and said
# "Check passed". argv: the Playwright module, the browser to run ("" for Playwright's own), the app's address,
# the app's words.js, and the entity pages as JSON. Each page is read once the app's own check has finished (the
# page is drawn) and its words have settled: no query on its way, and the same text three looks running. A part
# drawn from a query of its own comes after the check, and so does the glossary's marking of a term, which moves
# line breaks. It prints {page: {text, errors, queries, ready}} as JSON: `queries` is the text of each query the
# page sent, in the order sent, and `ready` is false for a page still loading when the check gave up on it, or
# one whose words never settled.
READ_PAGES = read_pages.READ_PAGES


class HeldOutOnThePagesTheLoopReads(Served):
    """The agent that runs the loop reads a run's page and each change's, and never a held-out question. What
    those pages are drawn from says how many held-out questions a list holds, and never a held-out question's
    text, its routes, or the query of an answer to it."""

    def test_a_held_out_question_right_with_no_route_is_in_the_finding_with_no_text_and_no_query(self):
        rows = self.run_view("held_out", "run_model_findings", "in_run", "workflow_run_id = 'w1'", "t")
        # page_more's own stale-routes row (fd-stale) is a hand-written one of q4 alone.
        mine = [r for r in rows if r["cause"] in ("right with no route", "stale routes") and r["finding_id"] != "fd-stale"]
        self.assertEqual(sorted(r["cause"] for r in mine), ["right with no route", "stale routes"])
        for r in mine:
            by = {i["qid"]: i for i in json.loads(r["items_json"])}
            # The working question keeps what a person fixes it from.
            self.assertTrue(by["q4"]["why"])
            # The held-out one is counted (it is in the finding, flagged), and that is all the row holds of it.
            self.assertEqual((by["q2"]["why"], by["q2"]["held_out"]), ("", True))
            for leak in ("loons_of_q2", HELD_TEXT, "loon_count }) no longer gives the golden's value\", \"fix"):
                self.assertNotIn(leak, json.dumps(by["q2"]))
            self.assertNotIn(HELD_TEXT, json.dumps(r))
            self.assertNotIn("loons_of_q2", json.dumps(r))
        (right,) = [r for r in mine if r["cause"] == "right with no route"]
        self.assertIn("Its query: run: lakes -> { aggregate: loons_of_q4 }", json.loads(right["items_json"])[1]["why"])
        # The same rows for the whole target (the Quality page's block).
        every = self.run_view("held_out", "model_findings", "every", "", "t")
        self.assertNotIn("loons_of_q2", json.dumps(every))

    def test_every_page_names_a_held_out_question_with_no_text(self):
        names = {r["id"]: r for r in self.run_view("held_out", "names", "every", "", "t") if r["what"] == "question"}
        self.assertEqual((names["q2"]["label"], names["q2"]["kind"]), ("Held-out question q2", "held_out"))
        self.assertEqual((names["q4"]["label"], names["q4"]["kind"]), ("question q4", None))
        self.assertNotIn(HELD_TEXT, json.dumps(list(names.values())))

    def test_a_list_of_questions_and_the_keep_rule_s_evidence_name_it_with_no_text(self):
        # The Questions list, and what a change's page reads of each question (candidate_evidence): the same name.
        listed = {r["qid"]: r["question"] for r in self.run_view("held_out", "questions", "by_question", "", "t")}
        self.assertEqual((listed["q2"], listed["q4"]), ("Held-out question q2", "question q4"))
        # Its own page, which the agent that runs the loop never opens, is where a person reads its text.
        (own,) = self.run_view("held_out", "questions", "one", "qid = 'q2'", "t")
        self.assertEqual(own["question"], HELD_TEXT)
        for view in ("by_question", "story", "set_aside"):
            rows = self.run_view("held_out", "candidate_evidence", view, "", "t")
            self.assertNotIn(HELD_TEXT, json.dumps(rows), view)

    def test_the_quality_page_s_search_table_counts_a_held_out_question_and_lists_none(self):
        # The table of each question at the latest search check listed a held-out question with the searches
        # sent for it, what came back, and the cause of its finding, which names a field its right answer reads.
        rows = self.run_view("held_out", "search_answers", "current_answered", "", "t")
        self.assertTrue(rows, "the fixture's newest search check is the one in use")
        self.assertEqual({r["qid"] for r in rows}, {"q4"})
        held = self.run_view("held_out", "search_answers", "held_out_current", "", "t")
        self.assertEqual([(r["status"], r["questions"]) for r in held], [(held[0]["status"], 1)])
        self.assertEqual(set(held[0]) - {"run_id", "status", "lacks", "questions"}, set())
        # The other view of the same rows, and the tries that fell short, hold to it too.
        self.assertEqual({r["qid"] for r in self.run_view("held_out", "search_items", "current", "", "t")}, {"q4"})
        self.assertNotIn("q2", {r["qid"] for r in self.run_view("held_out", "search_tries", "fell_short_tries",
                                                                 "check_run = 's_now'", "t")})
        # The routes that rest on the judges: a held-out question's source and fields are never listed.
        attested = self.run_view("held_out", "question_routes", "attested", "content_hash = 'held0ut'", "t")
        self.assertEqual([(r["qid"], json.loads(r["fields_json"])) for r in attested], [("q4", ["judged_q4"])])
        (n,) = self.run_view("held_out", "question_routes", "attested_held_out", "content_hash = 'held0ut'", "t")
        self.assertEqual(n["questions"], 1)
        self.assertNotIn("judged_q2", json.dumps([attested, n]))

    def test_a_change_s_page_lists_no_route_written_for_a_held_out_question(self):
        # page_later lists two routes written again for q2 under this change; here q2 is held out.
        self.assertEqual(self.run_view("held_out", "candidate_routes", "of_candidate", "candidate_id = 'w1_c2'", "t"), [])
        (n,) = self.run_view("held_out", "candidate_routes", "held_out_of_candidate", "candidate_id = 'w1_c2'", "t")
        self.assertEqual(n["questions"], 1)
        self.assertEqual(len(self.run_view("page_later", "candidate_routes", "of_candidate", "candidate_id = 'w1_c2'", "t")), 2)
        (none,) = self.run_view("page_later", "candidate_routes", "held_out_of_candidate", "candidate_id = 'w1_c2'", "t") or [{"questions": 0}]
        self.assertEqual(none["questions"], 0)


def page_browser() -> tuple[str, str]:
    """(the Playwright module, the browser to run or "" for Playwright's own) for the tests that draw pages.
    HISTORY_PLAYWRIGHT names the module (default: this repository's node_modules); HISTORY_BROWSER names the
    browser, else the newest headless shell in Playwright's own cache is run. Skips with no node, no module or
    no browser, unless HISTORY_BROWSER_REQUIRED=1.

    These tests are asked for: HISTORY_PAGES=1 (or HISTORY_BROWSER_REQUIRED=1). A browser draws every page.
    Timed on 2026-12-16 on a busy machine: 243 s for the three tests before the reader drew with reduced
    motion (1,347 s of processor time), 153 s after (206 s). That is still too long to run beside every
    other test file, so they stay asked for. Unasked, they skip and say how to run them: the loader finds
    them either way, so a skip is printed, never silent."""
    if os.environ.get("HISTORY_PAGES") != "1" and os.environ.get("HISTORY_BROWSER_REQUIRED") != "1":
        raise unittest.SkipTest("the page tests draw every page in a headless browser (about three minutes): "
                                "run them alone with HISTORY_PAGES=1")

    try:
        return read_pages.find_browser()
    except read_pages.Refused as e:
        if os.environ.get("HISTORY_BROWSER_REQUIRED") == "1":
            raise AssertionError(f"{e}. Fix: {e.fix}.") from None
        raise unittest.SkipTest(str(e)) from None


class EveryPage(Served):
    """Each page of the app, drawn on the page_later fixture, with its folded sections opened. And the pages of
    a run that checked search first, drawn on the search loop's own record."""

    def read_pages(self, module: str, exe: str, target: str, entities: list[str], name: str,
                   every: bool = True) -> dict:
        """Each page's text and errors as a headless browser drew it: every page with no id (unless `every`
        is off), and each of `entities` ("run/<id>", "question/<qid>", or a page with no id by its name).
        HISTORY_PAGES_KEEP names a folder to keep them in, one JSON file a fixture, for a person or a script
        to read."""
        base = (f"http://127.0.0.1:{SERVER.port}/environments/default/packages/history/index.html"
                f"?target={target}&check=1")
        # The command's own reader (read_pages.draw), which a person or an agent runs on a served app.
        pages = read_pages.draw(module, exe, base, [*([read_pages.EVERY_PAGE] if every else []), *entities])
        if os.environ.get("HISTORY_PAGES_KEEP"):
            keep = pathlib.Path(os.environ["HISTORY_PAGES_KEEP"])
            keep.mkdir(parents=True, exist_ok=True)
            (keep / f"{name}.json").write_text(json.dumps(pages))
        # A page read before it finished loading may lack a part, so words found on it prove nothing of the
        # page, and words missing from it prove nothing either. Every test that reads these pages stops here.
        self.assertEqual(sorted(n for n, p in pages.items() if not p["errors"] and p.get("ready") is not True), [],
                         "these pages had not finished loading when they were read")
        return pages

    def test_a_run_that_checked_search_first_says_so_on_its_pages(self):
        """These six lines sat in the test below, on a record that holds no run row, no question row and no
        search phase. The class was never loaded (load_tests listed classes by hand), so nobody saw them fail."""
        from boxes import decide_rules, loop_rules
        module, exe = page_browser()
        SERVER.use("done")
        pages = self.read_pages(module, exe, TARGET, [f"run/{WF}", "question/q0"], "done")
        phases, settled = loop_rules.APP_PHASES, decide_rules.SETTLED_WORDS
        bad = {name: p["errors"] for name, p in pages.items() if p["errors"] or "[object " in p["text"]}
        self.assertEqual(bad, {})
        # Quality: the Search card comes before the Questions card.
        quality = pages["quality"]["text"]
        self.assertLess(quality.index("Answer checks saved"), quality.index("Can be scored"))
        # A quality change says where it was settled, on the Changes page and on its run's page.
        changes = pages["candidates-quality"]["text"]
        self.assertIn("Settled", changes)
        self.assertIn(settled["search"].capitalize(), changes)
        run = pages[f"run/{WF}"]["text"]
        self.assertIn(f"({settled['search']})", run)
        # Runs: the run's line says how its search phase went.
        self.assertRegex(pages["runs"]["text"], r"Search: \d+ changes? checked, \d+ dropped with no answer run; the bar was (not )?reached\.")
        # A run: its timeline is in the parts of the run, and each search check is a row of it.
        self.assertIn(f"{phases['search']['label']}: {phases['search']['words']}.", run)
        self.assertIn("Checked search, with no answer run: the model before any change", run)
        # A question: its status at each search check.
        self.assertIn("At each search check", pages["question/q0"]["text"])

    def test_a_blocked_run_and_the_options_it_stored_are_on_the_pages(self):
        module, exe = page_browser()
        SERVER.use("blocked")
        pages = self.read_pages(module, exe, "t", ["overview", "latency", "latency-options", "runs", f"run/{BLOCKED_WF}"], "blocked", every=False)
        self.assertEqual({n: p["errors"] for n, p in pages.items() if p["errors"]}, {})
        overview = pages["overview"]
        self.assertIn(f"Needs a person: Runs blocked by an error (1): {CRASH}.", overview["text"])
        self.assertIn("attention -> needs_person", overview["queries"][-1])   # the slowest, for one line: sent last
        for name in ("overview", "latency", "runs", f"run/{BLOCKED_WF}"):
            self.assertIn(CRASH, pages[name]["text"], name)
            self.assertNotIn("Still running", pages[name]["text"], name)
        self.assertNotIn("Nothing needs a person", pages["latency"]["text"])
        self.assertIn("2 sets of tables", pages["latency"]["text"])
        self.assertIn("2 sets of tables simulated.", pages["latency-options"]["text"])

    def test_the_search_page_counts_a_held_out_question_s_route_that_rests_on_the_judges(self):
        """The Search page lists the working questions' routes that rest on the judges and counts the held-out
        ones. Here only the held-out question has one. The count was asked for only after a working route came
        back, so the page said nothing of it."""
        module, exe = page_browser()
        SERVER.use("held_out_alone")
        (n,) = self.run_view("held_out_alone", "question_routes", "attested_held_out", "content_hash = 'c0ffee'", "t")
        self.assertEqual(n["questions"], 1)
        self.assertEqual(self.run_view("held_out_alone", "question_routes", "attested", "content_hash = 'c0ffee'", "t"), [])
        pages = self.read_pages(module, exe, "t", ["quality-search"], "held_out_alone", every=False)
        self.assertEqual({n: p["errors"] for n, p in pages.items() if p["errors"]}, {})
        search = pages["quality-search"]["text"]
        self.assertIn("1 held-out question has such a route. It is not shown.", search)
        self.assertNotIn("judged_q2", search)

    def test_no_page_prints_an_object_where_its_words_belong(self):
        module, exe = page_browser()
        SERVER.use("page_later")
        def ids(query: str, col: str, model: str = "history.malloy") -> list[str]:
            return [r[col] for r in SERVER.rows("page_later", query, model) if r[col]]
        entities = ([f"run/{x}" for x in ids("run: measurement -> { group_by: workflow_run_id }", "workflow_run_id",
                                             "record.malloy")]
                    + [f"measurement/{x}" for x in ids("run: answers -> { group_by: run_id }", "run_id")]
                    + [f"answer/{x}" for x in ids("run: answers -> { select: `key` }", "key")]
                    + [f"question/{x}" for x in ids("run: answers -> { group_by: qid }", "qid")]
                    + [f"candidate/{x}" for x in ids("run: candidate -> { group_by: candidate_id }", "candidate_id",
                                                     "record.malloy")])
        self.assertIn("question/q3", entities)
        self.assertIn("candidate/w1_c2", entities)
        pages = self.read_pages(module, exe, "t", entities, "page_later")
        self.assertGreater(len(pages), 30)
        bad = {name: (p["errors"] or re.findall(r".{0,60}\[object .{0,30}", p["text"]))
               for name, p in pages.items() if p["errors"] or "[object " in p["text"]}
        self.assertEqual(bad, {}, "a page printed an object's default text, or did not draw")
        # The pages that hold what paid run 7 got wrong were read, folded sections and all.
        q3 = pages["question/q3"]["text"]
        self.assertIn("What the judge accepts", q3)
        self.assertIn("25 May to 15 September: summer_sales: 267,422.53", q3)
        self.assertIn("June to August (213,939.34): the meteorological summer", q3)
        # The record says the two ways agreed and holds no second query: the page does not say two ways agree.
        self.assertNotIn("Both agree", q3)
        self.assertIn("its text is not stored", q3)
        # The answer whose Routes value was never stored shows its model version's routes.
        self.assertNotIn("holds no route", pages["answer/r_d|q2|0"]["text"])
        self.assertIn("Starting from order_items", pages["answer/r_d|q2|0"]["text"])
        # An answer with no route to check names the term the model lacks, and never says a route is missing.
        lacks = pages["answer/r_d|q3|0"]["text"]
        self.assertIn(f"{record.score_rules.ROUTE_CHECKS['no_route'].capitalize()}: summer.", lacks)
        self.assertNotIn("holds no route", lacks)
        # A change's page, outside any folded section: its kind and each source, the routes written for it, its
        # overfit note with the reason, and a search check that decided nothing.
        self.assertIn("candidate/w1_c3", pages)
        kept = pages["candidate/w1_c2"]["text"]
        # It leads with what it did; the search check, which decides nothing, is after.
        self.assertLess(kept.index("What it did"), kept.index("Its search check"))
        # A failed answer says why it failed.
        self.assertIn("A business definition is missing from the model: summer (sales season).",
                      pages["measurement/r_a"]["text"])
        self.assertIn("Kind of edit: define. Its sources: the set's convention summer: questions.md, 2026-09-21; "
                      "the finance handbook, s3.", kept)
        self.assertIn("The route written for it", kept)
        self.assertIn("Starting from order_items, it reads customer_count.", kept)
        self.assertIn(f"Overfit note: {record.compare_rules.OVERFIT_WORDS['not_checked']}: {LATER_OVERFIT_WHY}.", kept)
        self.assertIn("It decides nothing", kept)
        self.assertIn("The answer check kept the change, so this is a search check of the model in use.", kept)
        self.assertIn("The question it aimed at, at this check", kept)
        self.assertIn("Its answer check decides whether the change is kept.", pages["candidate/w1_c3"]["text"])
        # The Search page reads the kept change's check, and lists both checks with what became of each change.
        search = pages["quality-search"]["text"]
        self.assertIn("Decides nothing; the change was kept at its answer check", search)
        self.assertIn("Decides nothing; the answer check is still to come", search)
        self.assertNotIn("Undecided", search)
        # ---- The pages the review of 12 Dec changed ----
        from boxes import decide_rules, loop_rules
        phases = loop_rules.APP_PHASES
        # How it works: each step of the quality ring belongs to a part of the run, listed under the ring.
        how = pages["(how it works)"]["text"]
        self.assertIn(f"{phases['search']['label']} (steps 5 and 6): {phases['search']['words']}.", how)
        self.assertIn(f"{phases['answer']['label']} (steps 7 to 9)", how)
        # Quality: the Search card comes first, and Quality › Changes is gone: its card opens the Changes page
        # showing the quality changes alone.
        quality = pages["quality"]["text"]
        self.assertNotIn("quality-candidates", pages)
        changes = pages["candidates-quality"]["text"]
        self.assertIn("Quality changes", changes)
        self.assertIn("Show every change", changes)
        # An answer measured with routes and each query stored shows all three lists.
        full = pages["answer/r_d|q2|0"]["text"]
        for part in ("What the right answer rests on", "What search returned", "What the queries used"):
            self.assertIn(part, full)


WALK_GUIDES = r"""
// Each guide, from its first bubble to its last: Next in every bubble. For each bubble: its count line, its words,
// the page it sits on, whether its ring is drawn around something on the screen, and the page's own text.
const [playwright, exe, base] = process.argv.slice(2)
const { chromium } = await import(playwright)
const browser = await chromium.launch(exe ? { executablePath: exe } : {})
const out = {}
const state = (page) => page.evaluate(() => {
  const b = document.querySelector('.guide'); const ring = document.querySelector('.guide-ring')
  if (!b || !b.isConnected) return null
  const r = ring && ring.isConnected ? ring.getBoundingClientRect() : null
  const under = r ? document.elementFromPoint(Math.min(Math.max(r.left + r.width / 2, 1), innerWidth - 2), Math.min(Math.max(r.top + r.height / 2, 1), innerHeight - 2)) : null
  return { count: document.querySelector('#guide-count').textContent, say: document.querySelector('#guide-say').textContent, at: location.hash,
    shown: getComputedStyle(b).visibility !== 'hidden', docked: b.classList.contains('guide--docked'),
    ringed: Boolean(r && r.width > 0 && r.height > 0 && r.bottom > 0 && r.top < innerHeight && under && document.querySelector('#main').contains(under)),
    text: document.querySelector('#main').innerText }
})
for (const guide of ['quality', 'latency']) {
  const page = await browser.newPage({ viewport: { width: 1400, height: 1000 } })
  const errors = []
  page.on('pageerror', (e) => errors.push(`page error: ${e.message}`))
  const steps = []
  let ended = false
  try {
    await page.goto(`${base}&guide=${guide}#/overview`, { waitUntil: 'load', timeout: 180000 })
    let before = ''
    for (let i = 0; i < 20; i += 1) {
      // The next bubble: shown, beside its ring, not the one before, and the same for a second. None within the
      // wait: the guide ended (after a bubble), or never started.
      const began = Date.now()
      let s = null, same = 0, last = ''
      while (Date.now() - began < 40000) {
        const now = await state(page)
        if (!now) { if (steps.length && Date.now() - began > 1500) break } else if (now.shown && now.count !== before && (now.ringed || now.docked)) {
          const key = `${now.count}|${now.at}|${now.text.length}`
          same = key === last ? same + 1 : 0
          last = key
          if (same >= 3) { s = now; break }
        }
        await page.waitForTimeout(250)
      }
      if (!s) { ended = steps.length > 0 && !(await state(page)); break }
      steps.push(s)
      before = s.count
      await page.locator('.guide__btn', { hasText: /^(Next|Done)$/ }).click()
    }
  } catch (e) {
    errors.push(`not walked: ${String(e.message).split('\n')[0]}`)
  }
  out[guide] = { steps, ended, errors }
  await page.close()
}
await browser.close()
console.log(JSON.stringify(out))
"""


class GuideWalk(Served):
    """Both guides ("Show me around"), walked from the first bubble to the last on a record that can carry them."""

    def test_each_guide_has_a_bubble_on_every_step_pointing_at_something_on_its_page(self):
        module, exe = page_browser()
        SERVER.use("guides")
        js = TMP / "walk_guides.mjs"
        js.write_text(WALK_GUIDES)
        base = f"http://127.0.0.1:{SERVER.port}/environments/default/packages/history/index.html?target=t"
        got = subprocess.run(["node", str(js), module, exe, base], capture_output=True, text=True, timeout=900)
        self.assertEqual(got.returncode, 0, got.stderr[-2000:])
        walks = json.loads(got.stdout)
        for guide, pages in (("quality", ["overview", "measurement", "answer", "answer", "answer", "candidate", "answer",
                                          "overview"]),
                             ("latency", ["overview", "measurement", "candidate", "candidate", "query", "overview"])):
            walk = walks[guide]
            said = [(s["count"], s["at"], s["say"]) for s in walk["steps"]]
            self.assertEqual(walk["errors"], [], guide)
            # Every step has its bubble: none was skipped because its thing was not on the page, and the guide
            # ended after its last.
            self.assertEqual([s["count"].split(" · ")[0] for s in walk["steps"]],
                             [f"Step {i} of {len(pages)}" for i in range(1, len(pages) + 1)], said)
            self.assertTrue(walk["ended"], f"the {guide} guide did not end after its last bubble")
            for step, page in zip(walk["steps"], pages):
                where = f"{guide}, {step['count']}, on {step['at']}"
                # The bubble sits on its step's page, beside a ring drawn around something that is on the screen.
                self.assertTrue(step["at"].startswith(f"#/{page}"), where)
                self.assertFalse(step["docked"], f"{where}: the bubble waits for another page")
                self.assertTrue(step["ringed"], f"{where}: the bubble points at nothing on the page")
                # Neither the page nor the bubble prints a value that was never filled in.
                for text in (step["text"], step["say"]):
                    self.assertIsNone(re.search(r"undefined|NaN|\[object ", text), f"{where}: {text[:300]!r}")
        # The answer the quality guide stops on was measured before routes and each query were recorded (the
        # tour's recording is such a record): its block is what search returned, under a heading that says only
        # that, with no part for routes or queries and no promise of one.
        old = walks["quality"]["steps"][3]["text"]
        self.assertIn("What search returned", old)
        for gone in ("What the right answer rests on", "What the queries used", "holds no route", " yet"):
            self.assertNotIn(gone, old)


class StabilityFamily(Served):
    """question_stability: each question over every complete run of the model people use now."""

    def test_two_runs_of_one_model_give_each_question_a_stability(self):
        got = {r["qid"]: (r["runs"], r["tries"], r["passes"], r["stability"])
               for r in self.run_view("two", "question_stability", "by_question")}
        self.assertEqual({q: got[q] for q in ("q0", "q1", "q3")},
                         {"q0": (2, 2, 2, "always_pass"), "q1": (2, 2, 1, "unstable"), "q3": (2, 2, 0, "always_fail")})

    def test_the_latest_model_in_use_is_the_kept_change_s(self):
        """A baseline and a dropped change's run are not the model in use now: only the kept change's run counts."""
        (q9,) = [r for r in self.run_view("later_runs", "question_stability", "by_question", "", "t") if r["qid"] == "q9"]
        self.assertEqual((q9["runs"], q9["stability"]), (1, "always_pass"))

    def test_an_aborted_run_does_not_make_a_question_unstable(self):
        # q1 passed in both complete runs and failed in the aborted one.
        got = {r["qid"]: (r["runs"], r["stability"]) for r in self.run_view("split", "question_stability", "by_question")}
        self.assertEqual(got["q1"], (2, "always_pass"))


class ChangeFamily(Served):
    """model_edits, decisions and candidate_events, as the app reads them."""

    def test_each_edit_names_the_change_that_undoes_it(self):
        got = {r["edit_id"]: r["undone_by"] for r in self.run_view("edits", "model_edits", "every", "", "t")}
        # A box candidate's edit waits until the history shows its candidate.
        self.assertEqual(got, {"w1_planted": "w1_c2", "w1_c2": None})

    def test_a_decision_and_a_candidate_s_life_read_as_stored(self):
        wf = WF
        rounds = self.run_view("done", "decisions", "by_round", f"candidate_id = '{wf}_c2'")
        self.assertEqual([r["result"] for r in rounds], ["kept"])
        life = [(r["event"], r["reason"]) for r in self.run_view("done", "candidate_events", "life",
                                                                  f"candidate_id = '{wf}_c2'")]
        # Kept by its answer check under the confirm rule for edits kept at search (the confirm keep stores the
        # change's kept event again, with that reason).
        self.assertEqual([e for e in life if e[0] == "kept"], [("kept", "search_gain_held")])

    def test_a_question_s_evidence_counts_its_wrong_tries_apart_from_its_failed_ones(self):
        """A change's page says "wrong before" and "wrong with it" from the fails alone: a near match failed, but
        is neither right nor wrong (words.js wrongOfTries). Both views the page reads carry both counts."""
        for view in ("by_question", "story"):
            q3 = next(r for r in self.run_view("decided", "candidate_evidence", view, f"candidate_id = '{DECIDED}'")
                      if r["qid"] == "q3")
            self.assertEqual((q3["candidate_failed"], q3["candidate_fails"], q3["base_fails"]), (2, 1, 0), view)
        # How each question changed, as R decide stored it with its last round.
        got = {r["qid"]: r["change"] for r in self.run_view("decided", "candidate_evidence", "by_change",
                                                            f"candidate_id = '{DECIDED}'")}
        self.assertEqual((got["q1"], got["q3"]), ("fixed", "regressed"))

    def test_a_golden_repaired_between_the_bases_first_run_and_the_decision_is_named(self):
        """paid run 5: a change's page mixed two goldens. A golden stored as repaired after the base's first run and
        no later than the decision is named on the question's evidence, with the revision the decision read."""
        (q1,) = [r for r in self.run_view("repaired", "candidate_evidence", "by_question", f"candidate_id = '{DECIDED_R}'")
                 if r["qid"] == "q1"]
        self.assertIsNotNone(q1["golden_repaired_at"])
        self.assertEqual(q1["golden_revision_decided"], 2)
        others = [r for r in self.run_view("decided", "candidate_evidence", "by_question", f"candidate_id = '{DECIDED}'")]
        self.assertTrue(all(r["golden_repaired_at"] is None for r in others))

    def test_a_golden_repaired_before_the_run_and_stored_during_it_is_not_named(self):
        """paid run 9b: five goldens repaired before the run were first stored at the end of its first answer
        run, after the base had started, and a change's page said they were repaired after the base was
        measured. The base's tries read that same revision, so no try was judged under an earlier golden."""
        late = self.run_view("stored_late", "candidate_evidence", "by_question", f"candidate_id = '{DECIDED_R}'")
        self.assertTrue(late)
        self.assertTrue(all(r["golden_repaired_at"] is None for r in late), [r for r in late if r["golden_repaired_at"]])

    def test_decisions_are_the_answer_rule_s_and_the_search_check_s(self):
        """A latency confirm's decision is read through its Comparison (query_pairs), never here."""
        got = self.run_view("decisions", "decisions", "by_round", "candidate_id = 'w1_c1'", "t")
        self.assertEqual([r["round"] for r in got], [1, 2])

    def test_a_change_kept_at_search_stores_its_diff(self):
        """Its edit is stored when search keeps it, before any answer check, as an answer-phase edit's is when
        R decide decides it."""
        (e,) = self.run_view("wait", "model_edits", "every", f"candidate_id = '{WF}_c2'")
        self.assertEqual((e["edit_id"], e["kind"]), (f"{WF}_c2", "candidate"))
        self.assertIn("good", e["diff"])

    def test_the_change_that_ended_the_search_phase_stores_why(self):
        """The answer check of the kept change went ahead with a search finding open: the gate and the reason are
        stored on that change's row, where the Search page reads them (words.js searchEndedBy)."""
        (c,) = self.run_view("done", "candidates", "candidate_row", f"candidate_id = '{WF}_c2'")
        self.assertIn("search_open", c["gates"].split(","))
        self.assertEqual(c["why"], ENDED_WHY)


class ChangeRows(Served):
    """The app adds a change's words to a row by one mark, `row_kind` = 'change' (app.js withWords)."""

    def test_a_runs_changes_carry_the_mark(self):
        """The run page's table of the changes it tried read "undefined" for a status: run_row's nest had no mark."""
        runs = SERVER.rows("done", f"run: workflows -> run_row + {{ where: workflow_run_id = '{WF}' }}")
        got = [c for r in runs for c in r["candidates"] if c["candidate_id"]]
        self.assertTrue(got)
        self.assertEqual({c["row_kind"] for c in got}, {"change"})
        named = SERVER.rows("done", "run: candidate_named -> { select: row_kind; limit: 5 }")
        self.assertEqual({r["row_kind"] for r in named}, {"change"})


class FactsAsTimePasses(Served):
    """Facts filled once, read later with nothing written since: what a reader sees changes with the clock alone, or
    says it is out of date."""

    def test_a_step_nobody_ended_reads_lost_once_its_deadline_passed_with_no_other_write(self):
        step = SERVER.rows("cut_off", "run: steps -> { where: target = 't'; select: seq, stored_reading, status }")
        self.assertEqual([(r["seq"], r["stored_reading"], r["status"]) for r in step], [(1, "running", "lost")])
        kinds = SERVER.rows("cut_off", "run: kind_status -> { where: target = 't'; select: kind, status }")
        self.assertEqual([(r["kind"], r["status"]) for r in kinds], [("improve_quality", "lost")])
        # The run's row: the count its fill stored, the deadline past which the app reads it as cut off
        # (words.js stillRunning), and its last activity though it never ended.
        run = self.run_view("cut_off", "workflows", "run_row", "", "t")
        self.assertEqual([(r["steps_running"], str(r["running_until"])[:19], r["ended_at"], str(r["last_activity_at"])[:19])
                          for r in run], [(1, "2026-12-12T02:00:00", None, "2026-12-12T00:00:00")])

    def test_a_change_another_run_decided_after_its_facts_were_filled_says_so(self):
        got = self.run_view("decided_elsewhere", "candidates", "candidate_row", "", "t")
        self.assertEqual([(r["candidate_id"], r["status"], r["facts_pending"]) for r in got],
                         [(f"{LWF}_c1", "predicted", True)])
        # A record filled over the whole record never says so.
        self.assertEqual({r["simulation_id"] for r in self.run_view("option_two", "candidates", "candidate_row", "", "t")},
                         {"sim-1"})
        self.assertEqual({r["facts_pending"] for r in self.run_view("option_two", "candidates", "candidate_row", "", "t")},
                         {False})

    def test_a_search_check_added_after_the_run_is_not_in_the_runs_list_or_counts(self):
        every = {r["run_id"] for r in self.run_view("search_after_run", "search_checks", "over_time", "", "t")}
        self.assertEqual(every, {"s-own", "s-later"})
        counts = self.run_view("search_after_run", "search_checks", "by_run", "", "t")
        self.assertEqual([(r["workflow_run_id"], r["checks"]) for r in counts], [(LWF, 1)])
        # The run page's list (app.js Q.runSearchChecks) reads the view of the run's own.
        app = (history_model.TEMPLATE / "app.js").read_text()
        self.assertIn("one('search_checks', 'run_own', 'workflow_run_id', id)", app)
        own = self.run_view("search_after_run", "search_checks", "run_own", f"workflow_run_id = '{LWF}'", "t")
        self.assertEqual([r["run_id"] for r in own], ["s-own"])


class LatencyFamily(Served):
    """The latency pages and a latency candidate's effect, read from the replay's stored columns and the confirm's
    stored Comparison."""

    def test_the_apps_tabled_query_lists_only_the_queries_a_table_answered(self):
        """app.js Q.tabled groups only the timed calls a stored table answered, so its row limit is spent on those
        alone: a replay's live calls (the baseline's here) take no row and cannot push a table's hit past the limit."""
        app = (history_model.TEMPLATE / "app.js").read_text()
        text = re.search(r"^  tabled: `(run: [^`]*)`", app, re.M)[1].replace("${S.lit(TARGET)}", "'t'")
        got = SERVER.rows("guides", text)
        self.assertEqual([(r["run_id"], r["query_id"], r["tabled"]) for r in got], [(f"l-{GUIDE_LWF}-2", "slow", 3)])

    def status(self, pkg: str, cols: str) -> list[dict]:
        return SERVER.rows(pkg, f"run: candidate_status -> {{ where: target = 't'; select: candidate_id, {cols}; "
                                f"order_by: candidate_id }}")

    def test_a_runs_own_baseline_replay_is_a_same_run_base(self):
        """audit N-14: the run's baseline replay, minutes before the confirm on the same server, read as a
        baseline from another server session, because candidate_run links it to the candidates."""
        got = [(r["candidate_id"], r["baseline_basis"], r["side_baseline_run_id"])
               for r in self.status("latency", "baseline_basis, side_baseline_run_id")]
        self.assertEqual(got, [(f"{LWF}_c1", "same_run", f"l-{LWF}-1"), (f"{LWF}_c2", "same_run", f"l-{LWF}-1")])
        self.assertEqual({r["base_kind"] for r in self.run_view("latency", "query_pairs", "by_query", "", "t")},
                         {"same_run"})

    def test_a_candidate_carries_the_noise_allowance_its_confirm_replay_used(self):
        """plan D1: the app assumed the default band and floor for every replay."""
        got = [(r["candidate_id"], r["latency_band"], r["min_delta_ms"])
               for r in self.status("latency_band", "latency_band, min_delta_ms")]
        self.assertEqual(got, [(f"{LWF}_c1", None, None), (f"{LWF}_c2", 0.3, 50.0)])

    def test_a_latency_change_kept_from_a_replay_with_its_tables_says_so(self):
        """A kept latency change whose result came from a replay a stored table answered was built and checked,
        as against one kept with no replay."""
        # The codes the app says it from (words.js candidateWords): a kept latency change with a confirm replay.
        got = [(r["candidate_id"], r["status"], r["reason"], r["confirm_run_id"] is not None)
               for r in self.status("latency_kept3", "status, reason, confirm_run_id")]
        self.assertEqual(got, [(f"{LWF}_c1", "dropped", "slower", True), (f"{LWF}_c2", "kept", None, True),
                               (f"{LWF}_c3", "kept", None, False)])

    def test_a_rejected_replay_is_never_on_the_models_line(self):
        """audit N-7: the 242 ms replay of a change that was not kept was a point on the line, and could be
        "the latest"."""
        line = self.run_view("latency", "latency_history", "over_time", "", "t")
        self.assertEqual([(r["run_id"], r["is_first"], r["is_latest"], r["p50_ms"], r["state_label"]) for r in line], [
            (f"l-{LWF}-1", True, False, 709.0, "Before any change"),
            (f"l-{LWF}-3", False, True, 26.0, "With Latency change 2")])
        off = self.run_view("latency", "latency_history", "not_kept", "", "t")
        self.assertEqual([(r["run_id"], r["state_label"]) for r in off], [(f"l-{LWF}-2", "Not kept: Latency change 1")])
        marks = self.run_view("latency", "kept_changes", "markers", "", "t")
        self.assertEqual([(r["change_n"], r["candidate_id"], r["measured_run_id"]) for r in marks],
                         [(1, f"{LWF}_c2", f"l-{LWF}-3")])

    def test_the_latency_pages_latest_replay_is_never_a_rejected_one(self):
        """The Latency page opened on the target's newest replay, whatever it measured: a rejected change's
        replay at the end of a run made it the workload's "now" (audit N-7, N-10)."""
        rows = SERVER.rows("latency_last", "run: timings -> { where: target = 't' and (in_first_replay or "
                                           "in_latest_replay); select: run_id, in_first_replay, in_latest_replay; "
                                           "order_by: run_id }")
        self.assertEqual([(r["run_id"], r["in_first_replay"], r["in_latest_replay"]) for r in rows],
                         [(f"l-{LWF}-1", True, False), (f"l-{LWF}-3", False, True)])

    def test_an_option_two_candidates_chose_is_one_row_named_by_the_kept_one(self):
        """audit N-9: two candidates on one option doubled the option and every forecast row under it."""
        got = sorted((r["option"], r["chosen"], r["candidate_id"], r["candidates"])
                     for r in self.run_view("option_two", "options", "by_option", "", "t"))
        self.assertEqual(got, [("baseline", False, None, 0), ("fastest", True, f"{LWF}_c2", 2)])
        self.assertEqual(len(self.run_view("option_two", "option_rows", "for_option", "", "t")), 2)

    def test_an_options_bytes_a_day_stand_beside_todays(self):
        cols = ("warehouse_bytes_per_day_low", "warehouse_bytes_per_day_high", "today_bytes_per_day",
                "today_bytes_basis")
        got = {r["option"]: tuple(r[c] for c in cols) for r in self.run_view("option_two", "options", "by_option", "", "t")}
        self.assertEqual(got["fastest"], (8.2e9, 11.9e9, 9.3e9, "measured"))

    def test_an_option_carries_its_writers_status_codes(self):
        """An option's page and a query's page say the status of the change that wrote it from the option's own row,
        never from a list of the newest changes it may have dropped out of."""
        cols = ("candidate_id", "candidate_status", "candidate_reason", "candidate_undecided", "candidate_confirm_run_id")
        got = {r["option"]: tuple(r[c] for c in cols) for r in self.run_view("option_two", "options", "by_option", "", "t")}
        self.assertEqual(got, {"baseline": (None, None, None, None, None),
                               "fastest": (f"{LWF}_c2", "kept", None, False, None)})
        rows = self.run_view("option_two", "option_rows", "for_row", "query_id = 'a'", "t")
        self.assertEqual([tuple(r[c] for c in cols) for r in rows if r["chosen"]], [got["fastest"]])

    def test_a_query_that_failed_on_either_side_is_not_compared(self):
        got = sorted((r["query_id"], r["compared"], r["same_rows"])
                     for r in self.run_view("pairs_failed", "query_pairs", "by_query", "", "t"))
        # q1 was timed on both sides and returned other rows; q2 failed, so neither.
        self.assertEqual(got, [("q1", True, False), ("q2", False, None)])

    def test_within_the_noise_is_the_keep_rules_band_not_overlapping_ranges(self):
        """q1's timed runs overlap but its time moved 40%: slower. q2's ranges do not overlap but it moved 5 ms:
        within. q3 moved 25%: slower by the built-in band, within by the 0.3 its replay recorded. The move is
        the one the confirm stored."""
        for pkg, moves in (("pairs_noise", ["slower", "within", "slower"]), ("pairs_band", ["slower", "within", "within"])):
            got = sorted((r["query_id"], r["move"]) for r in self.run_view(pkg, "query_pairs", "by_query", "", "t"))
            self.assertEqual([m for _, m in got], moves, pkg)

    def test_the_latest_valid_confirm_and_its_side_by_side_baseline(self):
        """A latency candidate's measured effect: its latest valid confirm replay (not aborted, some query
        answered from storage), against the baseline replayed beside it."""
        (c,) = self.status("beside", "confirm_run_id, side_baseline_run_id, effect_kind, effect_before, effect_after")
        self.assertEqual((c["confirm_run_id"], c["side_baseline_run_id"], c["effect_kind"], c["effect_before"],
                          c["effect_after"]), ("l-3", "l-3b", "measured", 2100.0, 300.0))
        runs = self.run_view("beside", "candidate_runs", "of_candidate", "", "t")
        self.assertEqual(sorted((r["run_id"], r["role"], r["paired_with"] or "") for r in runs), [
            ("l-1", "confirm", ""), ("l-2", "confirm", ""), ("l-2b", "beside_confirm", "l-2"), ("l-3", "confirm", ""),
            ("l-3b", "beside_confirm", "l-3"), ("l-4", "confirm", ""), ("l-old", "baseline", "")])

    def test_before_is_the_kept_changes_base_not_the_first_replay(self):
        """latency run 3: the Overview and the Latency headline read the first replay as "before", the change's
        page the base its keep rule compared with. Both read the base now."""
        line = self.run_view("noise_first", "latency_history", "over_time", "", "t")
        self.assertEqual([r["run_id"] for r in line if r["is_first"]], [f"l-{LWF}-1"])
        rows = SERVER.rows("noise_first", "run: timings -> { where: target = 't' and in_first_replay; group_by: run_id }")
        self.assertEqual([r["run_id"] for r in rows], [f"l-{LWF}-1"])

    def test_the_domain_pages_read_the_simulation_the_kept_change_came_from(self):
        """latency run 3: the newer simulation, after the keep, showed the model as it is."""
        got = {r["simulation_id"] for r in self.run_view("two_sims", "domain_results", "by_option", "", "t")}
        self.assertEqual(got, {"sim-old"})
        self.assertEqual({r["simulation_id"] for r in self.run_view("two_sims", "domain_results", "by_domain", "", "t")},
                         {"sim-old"})

    def test_a_simulation_of_tables_written_by_hand_is_shown_only_when_a_kept_change_wrote_one(self):
        for pkg, shown in (("hand_latency", "sim-1"), ("hand_targets", "sim-1"), ("hand_kept", "sim-1-hand-tables")):
            for view, rows in (("by_domain", 1), ("by_option", 2)):
                got = [r["simulation_id"] for r in self.run_view(pkg, "domain_results", view, "", "t")]
                self.assertEqual(got, [shown] * rows, (pkg, view))
        self.assertEqual([r["simulation_id"] for r in self.run_view("hand_latency", "domain_results", "over_time", "", "t")],
                         ["sim-1"])
        for source, view, where in (("options", "by_option", ""), ("option_rows", "for_row", "query_id = 'q1'")):
            got = {(r["simulation_id"], r["hand_written"]) for r in self.run_view("hand_latency", source, view, where, "t")}
            self.assertEqual(got, {("sim-1", False), ("sim-1-hand-tables", True)}, source)

    def test_a_query_left_out_of_the_comparison_has_no_move(self):
        """latency run 3: heavy-state-profile was left out as not deterministic, and its pair read "within"."""
        got = sorted((r["query_id"], r["candidate_status"], r["move"], r["compared"])
                     for r in self.run_view("pairs_unstable", "query_pairs", "by_query", "", "t"))
        self.assertEqual(got, [("q1", "unstable", None, True), ("q2", "same", "within", True)])

    def test_a_query_pair_says_each_sides_status(self):
        rows = self.run_view("pairs_failed", "query_pairs", "by_query", "", "t")
        self.assertTrue(all("candidate_status" in r and "base_status" in r for r in rows))

    def test_a_replay_reads_the_bytes_each_row_read(self):
        """One run of each (bytes_once), a day of the workload (each as often as it runs), and how many reported
        any. A row the warehouse reported none for stays empty: the app says "not recorded", never zero."""
        (m,) = self.run_view("bytes", "measurements", "one", "", "t")
        self.assertEqual((m["bytes_once"], m["bytes_weighted"], m["bytes_recorded"], m["queries"]),
                         (15000.0, 60000.0, 2, 3))
        rows = sorted(self.run_view("bytes", "timings", "latest_replay", "", "t"), key=lambda r: r["query_id"])
        self.assertEqual([r["weighted_bytes"] for r in rows], [20000, 40000, None])

    def test_each_targets_latest_replay_is_its_own(self):
        for target in ("alpha", "beta"):
            rows = self.run_view("two_targets", "timings", "latest_replay", "", target)
            self.assertTrue(rows, target)
            got = SERVER.rows("two_targets", "run: timings -> { where: in_latest_replay; group_by: target }")
            self.assertEqual({r["target"] for r in got}, {"alpha", "beta"})

    def test_the_replays_numbers_read_its_stored_columns(self):
        """p50 and p95 count each query as often as it runs; a replay's calls are its replay_call rows."""
        rows = SERVER.rows("latency", "run: measurements -> { where: target = 't' and kind = 'latency'; "
                                      "select: run_id, queries, p50_ms, p95_ms, usable_replay; order_by: run_id }")
        self.assertEqual([(r["run_id"], r["queries"], r["p50_ms"], r["usable_replay"]) for r in rows], [
            (f"l-{LWF}-1", 1, 709.0, True), (f"l-{LWF}-2", 1, 242.0, True), (f"l-{LWF}-3", 1, 26.0, True)])


class BeforeAndAfter(Served):
    """The first and latest full measurement of the model people use, for quality, each saying which model it
    measured."""

    def test_quality_first_and_latest_count_whole_questions_and_add_up(self):
        got = SERVER.rows("rerun", "run: quality_history -> { where: target = 't'; select: check_n, in_use, is_first, "
                                   "is_latest, right_every, right_some, right_tries, "
                                   "total is right_every + right_some + right_no_try + no_reading, "
                                   "working_right_every, holdout_right_every, holdout_right_some, state_label, open_run_id; "
                                   "order_by: check_n }")
        # Check 2: the held-out question was right on try a and not on try b. It is not right; it is right on
        # some tries. The old headline counted it a half (3.5 of 4).
        self.assertEqual([tuple(r.values()) for r in got], [
            (1, True, True, False, 1, 1, "2, 1", 4, 1, 0, 0, "Before any change", f"q-{LWF}-1a"),
            (2, True, False, True, 3, 1, "4, 3", 4, 3, 0, 1, "With Quality change 1", f"q-{LWF}-2a"),
            (3, False, False, False, 1, 0, "1, 1", 4, 1, 0, 0, "Not kept: Quality change 2", f"q-{LWF}-3a")])
        # Each try adds up to its answers.
        tries = SERVER.rows("rerun", "run: quality_try_rows -> { where: target = 't'; select: *; order_by: started_at, try_key; limit: 5000 }")
        self.assertTrue(all(r["right_answers"] + r["unsure_answers"] + r["wrong_answers"]
                            + r["no_verdict_answers"] == r["answers"] for r in tries))
        self.assertNotIn("rerun", {r["run_id"] for r in tries})

    def test_a_measurement_is_compared_only_with_one_of_the_same_questions_and_goldens(self):
        """The Overview read "10 of 12 to 13 of 16" as progress: the model was the same and the set had grown."""
        got = SERVER.rows("set_grew", "run: quality_history -> { where: target = 't'; select: check_key, right_every, "
                                      "answers, compared_with, edit_between, set_change, answers_before; order_by: check_key }")
        self.assertEqual([tuple(r.values()) for r in got], [
            (f"{LWF}|1", 10, 12, None, None, None, None),
            (f"{GREW_WF}|1", 13, 16, None, None, "grew", 12),
            (f"{GREW_WF}|2", 15, 16, f"{GREW_WF}|1", True, None, 16)])

    def test_a_change_in_which_questions_could_be_scored_is_never_a_before_and_after(self):
        """Three goldens were verified, and the app read "10 of 16 at the check before and 13 of 16 at the latest"."""
        got = SERVER.rows("scored_changed", "run: quality_history -> { where: target = 't'; select: check_n, right_every, "
                                            "answers, no_reading, compared_with, set_change, scored_more; order_by: check_n }")
        self.assertEqual([tuple(r.values()) for r in got], [
            (1, 10, 16, 4, None, None, None),
            (2, 13, 16, 0, None, "scored", 3),
            # every try of one question failed: nothing changed in what is scored
            (3, 12, 16, 1, f"{LWF}|2", None, 0),
            (4, 12, 16, 1, None, "scored", -1),
            # back to what checks 2 and 3 could score: compared with the newest of them
            (5, 13, 16, 0, f"{LWF}|3", "scored", 1),
            # the run left three out: the set did not shrink. Check 1 could score the same ones, but counts of 16
            # and of 13 are never set side by side as the same questions
            (6, 10, 13, 0, None, "scored", -3),
            (7, 13, 16, 0, f"{LWF}|5", "scored", 3),
            # the judge found one golden wrong: a try that does not count is no more scorable than a missing golden.
            # Check 4 could score the same 15
            (8, 12, 16, 1, f"{LWF}|4", "scored", -1),
            (9, 12, 16, 1, f"{LWF}|8", None, 0)])

    def test_an_unsure_answer_is_its_own_count_and_decided_is_right_and_wrong(self):
        """The app's score line names unsure answers apart (score_rules.score_line), and its rate is right
        over decided. The fixture's old near match is wrong now (fixture_values.py): no near match is counted."""
        got = SERVER.rows("unsure", "run: quality_history -> { where: target = 't'; select: check_n, right_total, "
                                    "decided_total, tries, unsure_total; order_by: check_n }")
        # Whole answers over its two tries: 3 right, 7 decided, 1 the judges were not sure of.
        self.assertEqual(tuple(got[0].values()), (1, 3, 7, 2, 1))

    def test_a_check_with_a_voided_try_is_no_quality_measurement(self):
        """Try b of the kept change's check voided: try a alone, with the check's VALID verdict, became the
        latest quality score."""
        got = SERVER.rows("voided", "run: quality_history -> { where: target = 't'; select: check_n, is_latest; "
                                    "order_by: check_n }")
        self.assertEqual([(r["check_n"], r["is_latest"]) for r in got], [(1, True), (3, False)])
        tries = SERVER.rows("voided", "run: quality_try_rows -> { where: target = 't'; select: *; order_by: started_at, try_key; limit: 5000 }")
        self.assertNotIn(f"q-{LWF}-2b", {r["run_id"] for r in tries})

    def test_a_baseline_is_credited_with_the_change_its_model_hash_names(self):
        """plan C1: a quality baseline started after a latency change on another package was kept, and was
        credited with it by the clock, though its hash was the quality change's. q-4 recorded no hash: the clock
        credits the newest change kept before it."""
        got = SERVER.rows("hashes", "run: quality_history -> { where: target = 't'; select: started_at, try_run_ids, state_label; "
                                    "order_by: started_at }")
        self.assertEqual([(r["try_run_ids"], r["state_label"]) for r in got], [
            ("q-1", "Before any change"), ("q-2", "With Quality change 1"), ("q-3", "With Quality change 1"),
            ("q-4", "With Latency change 1")])

    def test_an_edit_outside_the_entry_model_file_is_not_credited_to_the_base_check(self):
        """The base check and the kept change's check share model_sha, the hash of one model file the edit did
        not touch. The package's content hash tells them apart: the base check is before any change, and the
        chart's mark for the change belongs at the change's own check."""
        got = SERVER.rows("one_file", "run: quality_history -> { where: target = 't'; select: started_at, try_run_ids, "
                                      "state_n, state_label, is_first, is_latest, measured_again; order_by: started_at }")
        self.assertEqual([(r["try_run_ids"], r["state_n"], r["state_label"], r["measured_again"]) for r in got], [
            ("q-1", None, "Before any change", False), ("q-2", 2, "With Quality change 2", False)])

    def test_a_point_whose_change_number_is_not_filled_is_never_before_any_change(self):
        """A hosted run's own folder leaves each kept change's number pending (it spans runs). Its points read that,
        and none is a model measured again."""
        got = SERVER.rows("run_only", "run: quality_history -> { where: target = 't'; select: started_at, try_run_ids, "
                                      "state_n, state_label, measured_again; order_by: started_at }")
        self.assertEqual([(r["try_run_ids"], r["state_n"], r["state_label"], r["measured_again"]) for r in got], [
            ("q-1", None, "Not known yet: its facts are not filled", False),
            ("q-2", None, "Not known yet: its facts are not filled", False)])

    def test_kept_changes_are_numbered_in_the_order_they_were_tried(self):
        """Change 1 was tried first and kept at search: it has no check of its own, and is marked kept at the
        same moment as change 2, whose check measured both. It is still change 1."""
        got = self.run_view("one_file", "kept_changes", "markers", "", "t")
        self.assertEqual([(r["change_n"], r["candidate_id"], r["measured_run_id"]) for r in got], [
            (1, f"{LWF}_c1", None), (2, f"{LWF}_c2", "q-2")])
        # Each says it is a change's row: the app adds a change's words to a row by that mark alone (withWords).
        self.assertEqual({r["row_kind"] for r in got}, {"change"})

    def test_a_full_measurement_is_the_stored_column_else_the_old_test(self):
        """plan C2: the writer's `full` decides; a row written before it existed falls back to the same test."""
        got = SERVER.rows("full", "run: quality_try_rows -> { where: target = 't'; select: *; order_by: started_at, try_key; limit: 5000 }")
        self.assertEqual(sorted(r["run_id"] for r in got), ["full", "old"])


# The sources a person reads the record through.
MAIN_SOURCES = ("answers", "search_items", "questions", "candidate_status", "measurement_totals", "timing")


class AdHocJoins(Served):
    """A person's own query may join any two sources of the history model. Publisher refuses a query (403,
    INHERITED_FILTER_UNVERIFIED) when it cannot find the source that declares a filter one of them inherits:
    history_model.FILTER_RULE is what the model's sources follow so that it can."""

    def test_an_ad_hoc_join_across_each_pair_of_the_main_sources_runs(self):
        import itertools
        for a, b in itertools.permutations(MAIN_SOURCES, 2):
            with self.subTest(base=a, joined=b):
                (row,) = SERVER.rows("done", f"run: {a} extend {{ join_cross: j is {b} }} -> "
                                             f"{{ aggregate: n is count(), m is j.count() }}")
                self.assertIsNotNone(row["n"])

    def test_answers_join_the_search_check_on_the_question(self):
        """The join a person asked for first: each answer beside the question's status at a search check."""
        wf = WF
        rows = SERVER.rows("done", "run: answers extend { join_one: s is search_items on s.qid = qid and "
                                   f"s.run_id = 's-{wf}-base1' }} -> {{ group_by: s.status; aggregate: n is count() }}")
        self.assertTrue(rows)
        self.assertTrue(all(r["status"] for r in rows), rows)


class TextLiterals(Served):
    def test_a_quoted_text_is_read_as_the_server_reads_it(self):
        """The scorer reads the stored values a route filters on off its query (score_rules.text_literal). It
        dropped the backslash of every escape, so `\\u0047B` read as `u0047B` where the server reads `GB`."""
        from boxes import score_rules
        for text in (r"'\u0047B'", r"'O\'Hare'", r'"a\"b"', r"'a\\b'", r"'a\nb\tc\r\f\bz'", r"'\Gx\x41'",
                     r"'\ud83d\ude00'", r"'\\u0047'"):
            with self.subTest(text):
                (row,) = SERVER.rows("done", f"run: answers -> {{ group_by: x is {text}; limit: 1 }}")
                self.assertEqual(score_rules.text_literal(text), row["x"])
        # Not whole: the server drops it in silence, so the scorer does not say what was meant.
        self.assertIsNone(score_rules.text_literal(r"'\u00B'"))


class StoredRecord(Served):
    """The local record as the model reads it: typed Parquet in the package's rows/, merged by key."""

    def steps(self) -> list[dict]:
        return SERVER.rows("types", "run: workflow_event -> { where: from_table = 'step'; select: seq, command, `at`, event; "
                           "order_by: event }",
                           model="record.malloy")

    def test_an_integer_a_boolean_and_a_timestamp_survive_a_write_and_a_read_through_the_model(self):
        (row,) = self.steps()
        self.assertIs(type(row["seq"]), int)
        self.assertEqual(row["seq"], 3)
        self.assertIs(row["command"], True)
        # The offset applied: stored as UTC.
        self.assertTrue(str(row["at"]).startswith("2026-12-12T08:00:00"), row["at"])

    def test_a_store_file_replaced_while_served_is_read_by_the_next_query(self):
        """R push replaces a table's file by a rename while the server runs: no reload, no restart. A row of the
        same key replaces the stored one, and a new key is added."""
        src = TMP / "types-more"
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(src, "step", "again", [
                {"workflow_run_id": "w_typed", "target": "t", "seq": 3, "event": "started", "task": "measure-quality",
                 "kind": "measure_quality", "command": False, "at": "2026-12-12T10:00:00+00:00"},
                {"workflow_run_id": "w_typed", "target": "t", "seq": 3, "event": "ended", "task": "measure-quality",
                 "kind": "measure_quality", "command": False, "at": "2026-12-12T11:00:00+00:00", "status": "done"}])
        try:
            record.local_load(SERVER.rows_dir("types"), [src / f"{record_io.table_name('step', 'again')}.csv"])
            got = [(r["event"], r["command"]) for r in self.steps()]
            self.assertEqual(got, [("ended", False), ("started", False)])
        finally:
            # Put the first row back for the other test, whatever the order the tests run in.
            shutil.rmtree(SERVER.rows_dir("types"))
            record.local_load(SERVER.rows_dir("types"), [TMP / "rows-types" / f"{record_io.table_name('step', 'typed')}.csv"])


def hosted_tables_sql() -> str:
    """Empty typed tables named as record.hosted.malloy names them, in a DuckDB connection standing in for the
    hosted database: enough for the hosted form to compile here, not to read rows."""
    out = ["create schema if not exists opt;"]
    for t, (_, _, ref) in record_schema.record_tables("hosted").items():
        cols = ", ".join(['"key" varchar'] + [f'"{c}" {ty}' for c, ty, _ in record_schema.SCHEMA[t][1]])
        schema, name = ref.split(".")
        out.append(f'create table if not exists {schema}."{name}" ({cols});')
    return "\n".join(out)


class Compiles(unittest.TestCase):
    """The whole history package compiles, in the server's check mode, in both its forms."""

    def test_the_hosted_form_compiles_over_tables_of_its_types(self):
        """What cannot be checked here: that a hosted keyed load keeps these types, and that the hosted database
        is reachable as `eval_data`. A DuckDB connection of that name, holding empty tables typed from
        record_schema.SCHEMA, stands in for it."""
        tmp = TMP / "check-hosted"
        pkg = tmp / "optimization"
        shutil.copytree(SERVER.package, pkg, ignore=shutil.ignore_patterns("rows"))
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            history_model.main(["--record", "hosted", "--out", str(pkg / "history.malloy")])
        self.assertEqual((pkg / "record.malloy").read_text(), record_schema.RECORD_FILES["hosted"].read_text())
        (tmp / "root").mkdir(parents=True)
        config = tmp / "publisher.config.json"
        config.write_text(json.dumps({"frozenConfig": False, "environments": [{
            "name": "default", "packages": [{"name": "optimization", "location": str(pkg)}],
            "connections": [{"name": record_schema.hosted_database(), "type": "duckdb",
                             "duckdbConnection": {"setupSQL": hosted_tables_sql()}}]}]}))
        code, out = history_server.check(config, tmp / "root", {"PUBLISHER_ALLOW_DUCKDB_SETUP_SQL": "true"})
        self.assertEqual(code, 0, out[-3000:])
        self.assertIn("PUBLISHER_CHECK_OK", out)

    def test_the_package_compiles(self):
        tmp = TMP / "check"
        config = tmp / "publisher.config.json"
        (tmp / "root").mkdir(parents=True)
        config.write_text('{"frozenConfig": false, "environments": [{"name": "default", "connections": [], '
                          f'"packages": [{{"name": "optimization", "location": "{SERVER.package}"}}]}}]}}')
        code, out = history_server.check(config, tmp / "root")
        self.assertEqual(code, 0, out[-3000:])
        self.assertIn("PUBLISHER_CHECK_OK", out)


class _R(record_test.Base):
    """R on a fresh out folder, for a test that resumes a fixture's run. A fixture, not a test."""

    def runTest(self):
        pass


class _Resumed(record_test.ResumeOnAnotherMachineTest):
    """A run whose answer check waits for its decision. A fixture, not a test."""

    def runTest(self):
        pass


class ReadersOfStoredRows(Served):
    """A reader that rebuilds state in Python reads each stored table's own source through the model, rows as
    stored, and never a derived source. Found by running it, 2026-12-15: a resume's queries
    named derived sources. `steps` gave one row a step with no `event` column, so the resume crashed.
    `measurements` left out the search measurements, so the resume lost the run's search phase."""

    # What differs between two resumes of one run whatever they read: the folder, the mark made now, a tag,
    # and the set's own folder, which is the one the caller passed (a new temporary one here).
    VOLATILE = ("rows_dir", "audit_marks", "tag", "set_dir")

    def fetching(self, r, name: str) -> None:
        """Let `r`'s R begin --resume fetch from this Publisher, as it does from the one eval.toml names."""
        SERVER.use(name)
        (r.set / "eval.toml").write_text(f'[truth]\npublisher = "http://127.0.0.1:{SERVER.port}"\n'
                                         f'environment = "default"\n')
        meta = json.loads((r.set / "set.json").read_text()) if (r.set / "set.json").is_file() else {}
        (r.set / "set.json").write_text(json.dumps({**meta, "truthPackage": "history"}))

        def pull(words):
            with contextlib.redirect_stdout(io.StringIO()):
                return pull_set.main(words)
        r.fake.pull = pull

    def resumed(self, wf: str, name: str, rows: pathlib.Path | None = None) -> tuple[dict, set, pathlib.Path]:
        """(the state a resume rebuilds, the tables it read, the folder it read them from), from `rows`, or fetched
        through the Publisher."""
        r = _R()
        r.setUp()
        read: set[str] = set()
        real = record_io.read_rows

        def spy(d, table, **where):
            read.add(table)
            return real(d, table, **where)
        try:
            # The set stands for the one a pull with --workflow writes: R refuses another than the run's own.
            with mock.patch.object(record_io, "read_rows", spy), mock.patch.object(record, "refuse_another_set"):
                if not rows:
                    self.fetching(r, name)
                r.R("begin", "--resume", wf, *(["--rows", str(rows)] if rows else []), "--target", record_test.TARGET)
            st = r.state()
            if not rows:
                rows = TMP / f"fetched-{name}"
                shutil.rmtree(rows, ignore_errors=True)
                shutil.copytree(st["rows_dir"], rows)
        finally:
            r.tearDown()
        return {k: v for k, v in st.items() if k not in self.VOLATILE}, read, rows

    def test_a_resume_from_the_fetched_rows_is_the_resume_from_the_store(self):
        for name, wf in (("done", WF), ("lost", LOST_WF), ("repaired", DECIDED_R.rsplit("_c", 1)[0]), ("content", WF),
                         ("probed", PROBED_WF)):
            with self.subTest(record=name):
                from_fetched, _, _ = self.resumed(wf, name)
                from_store, read, _ = self.resumed(wf, name, SERVER.rows_dir(name))
                self.assertEqual(from_fetched, from_store)
                # Every table the resume reads is one the fetch brings: a new read cannot be forgotten.
                # A kind of a shared table comes with its table (record.RESUME_KINDS).
                self.assertEqual(sorted(read - set(record.RESUME_TABLES) - set(record.RESUME_KINDS)), [])
                if name == "probed":
                    # A resume after a search probe reads the subject the probe pinned, and rebuilds which
                    # run of tries the base's search check sent, how the server searched, and the next label.
                    self.assertIn("subject", read)
                    label = f"p-{wf}-1"
                    probe = from_fetched["search_probe"]
                    self.assertEqual((probe["label"], probe["mode"]), (label, "lexical+model"))
                    self.assertEqual((from_fetched["search"]["runs"], from_fetched["probe_n"]), ([label], 1))

    def test_a_run_resumed_on_another_machine_decides_as_from_the_store(self):
        """The whole way back: R begin --resume fetches the run's rows through the Publisher, and R decide decides with
        no run folder. Every table the decision reads is one the fetch brings."""
        r, read = _Resumed(), {}
        r.setUp()
        try:
            r.to_the_answer_check()
            # Shared values other writers stored again: the queries by id must bring them (record_schema.RESUME_NAMED).
            r.owned("subject", "")
            r.owned("workload", "another_run"), r.owned("workload_item", "another_run")
            SERVER.fixtures["resumed"] = package(r.out, TMP / "resumed")
            shutil.rmtree(r.work / "runs")
            store = r.out
            for how, rows in (("store", ["--rows", str(store)]), ("fetched", [])):
                r.out = r.tmp / how
                if not rows:
                    self.fetching(r, "resumed")
                r.R("begin", "--resume", r.wf, *rows, "--target", record_test.TARGET)
                self.assertEqual(r.R("decide")[0], 0)
                self.assertEqual(r.state()["candidates"]["2"]["last"], "kept", r.err)
                read[how] = r.decided()["items"]
                shutil.rmtree(r.work / "runs")
            self.assertEqual(read["fetched"], read["store"])
        finally:
            r.tearDown()
            r.doCleanups()

    def test_the_kept_edit_nobody_published_is_found_through_the_publisher_and_in_a_local_store(self):
        """What a refused baseline names (record.unpublished_edit), by its own queries. "new" only ran a command."""
        d = TMP / "unpublished-rows"
        for wf, day, command in (("old", 1, False), ("new", 2, True)):
            row = {"workflow_run_id": wf, "target": record_test.TARGET, "at": f"2026-12-0{day}T00:00:00+00:00"}
            record_io.write(d, "step", f"{wf}_s1", [{**row, "seq": 1, "task": "improve-quality", "event": "ended",
                                                     "kind": record.TASK_KIND["improve-quality"], "command": command}])
            record_io.write(d, "candidate_event", f"{wf}_c1", [{**row, "candidate_id": f"{wf}_c1", "event": "kept"}])
            record_io.write(d, "model_edit", f"{wf}_c1", [record.change_row(
                edit_id=f"{wf}_c1", candidate_id=f"{wf}_c1", workflow_run_id=wf, target=record_test.TARGET,
                diff="diff --git a/m.malloy b/m.malloy\n@@ -1 +1 @@\n-a\n+b\n")])
        SERVER.fixtures["unpublished"] = package(d, TMP / "unpublished")
        r = _R()
        r.setUp()
        try:
            self.fetching(r, "unpublished")
            a = argparse.Namespace(set_dir=r.set, out=r.out)
            for store in (None, d):
                with self.subTest(store=store), mock.patch.object(record, "local_rows_dir", lambda a: store):
                    wf, edits = record.unpublished_edit(a, record.State(), record_test.TARGET, ["m.malloy"])
                    self.assertEqual((wf, list(edits), edits["old_c1"]["files"]), ("old", ["old_c1"], "m.malloy"))
        finally:
            r.tearDown()
            r.doCleanups()

    def test_the_rows_a_resume_fetches_hold_no_golden_s_content(self):
        # The fetched rows land in a folder the conductor's session reads, and a conductor never reads a
        # held-out golden. Before 2026-12-15 the golden query returned every golden's value, queries and rows.
        stored = SERVER.rows_dir("content")
        held = {t: "\n".join(json.dumps(r) for r in record_io.read_rows(stored, t)) for t in ("golden", "verdict")}
        # The record holds each planted text: the test is not passing on a record with nothing to leak.
        for c, v in PLANTED.items():
            self.assertIn(json.dumps(v)[1:-1], held["verdict" if c.startswith("judge") else "golden"], c)
        _, _, folder = self.resumed(WF, "content")
        texts = []

        def strings(v):
            """Every text in a fetched value, and in the JSON a text holds."""
            if isinstance(v, dict):
                for x in v.values():
                    strings(x)
            elif isinstance(v, list):
                for x in v:
                    strings(x)
            elif isinstance(v, str):
                texts.append(v)
                if v[:1] in "[{":
                    try:
                        strings(json.loads(v))
                    except ValueError:
                        pass
        # A verdict's judge reason quotes the golden: that file is one the golden audit counts a read of.
        for f in sorted(folder.iterdir()):
            if record_io.table_of(f) != "verdict":
                strings(list(csv.DictReader(io.StringIO(f.read_text()))))
        self.assertTrue([w for rx, w in golden_audit.KEY_PLACES if rx.search(f"cat {folder}/opt_verdict__{WF}.csv")])
        # The marks every planted text carries: a golden's number, its queries' names, a judge's own words.
        marks = ("4477119", "planted")
        self.assertEqual(sorted({(m, t[:60]) for t in texts for m in marks if m in t}), [])
        # A golden's row is still fetched, without its content: the resume reads which question and status.
        goldens = record_io.read_rows(folder, "golden")
        self.assertTrue(goldens)
        self.assertEqual({c for g in goldens for c, v in g.items() if v not in (None, "")},
                         set(record_schema.RESUME_COLUMNS["golden"]))

    def test_the_fixtures_hold_what_a_derived_source_left_out(self):
        # So the test above runs each case, and does not pass because a record has none of it.
        stored = lambda name, t, wf: record_io.read_rows(SERVER.rows_dir(name), t, workflow_run_id=wf)  # noqa: E731
        SERVER.use("done")
        self.assertTrue([m for m in stored("done", "measurement", WF) if m.get("instrument") == "search"])
        self.assertEqual({s["event"] for s in stored("done", "step", WF)}, {"started", "ended"})
        self.assertGreater(len(stored("done", "step", WF)), len(SERVER.rows("done", f"run: steps -> {{ where: workflow_run_id = '{WF}'; select: seq; limit: 5000 }}")))
        SERVER.use("lost")
        rules = {d["rule"] for d in stored("lost", "decision", LOST_WF)}
        self.assertTrue(rules & {"confirm_check", "stated"}, rules)
        SERVER.use("repaired")
        self.assertGreater(max(int(g["revision"]) for g in record_io.read_rows(SERVER.rows_dir("repaired"), "golden")), 1)
        # A search probe ran: its cost is a spend row of its own kind, and a search check sent its tries.
        SERVER.use("probed")
        self.assertEqual([round(float(s["usd"]), 2) for s in stored("probed", "spend", PROBED_WF)
                          if s["what"] == "search_probe"], [0.2])
        self.assertEqual(len([m for m in stored("probed", "measurement", PROBED_WF) if m.get("instrument") == "search"]), 2)

    def test_a_pull_through_the_model_writes_the_set_a_pull_from_the_store_writes(self):
        import set_store
        through, direct = TMP / "pull-model", TMP / "pull-store"
        with contextlib.redirect_stdout(io.StringIO()):
            set_store.write_set("t", pull_set.from_model(lambda q: SERVER.rows("pulled", q), "t"), through)
            set_store.write_set("t", pull_set.from_csv([SERVER.rows_dir("pulled")]), direct)
        files = lambda d: {str(f.relative_to(d)): f.read_text() for f in sorted(d.rglob("*")) if f.is_file()}  # noqa: E731
        self.assertEqual(files(through), files(direct))
        cases = {c["qid"]: c for c in set_store.read_cases(through)}
        # A pull is the set the NEXT run starts from: the newest stored rows. So it holds the three questions
        # stored since the last measured set version, and the repaired golden, revision 3.
        self.assertEqual(len(cases), 4)
        self.assertEqual((cases["t-scalar"]["goldenRevision"], cases["t-scalar"]["golden"]["value"]), (3, {"n": 99}))
        # The model's `questions` is the set the latest run MEASURED: one question, with the golden it pinned.
        measured = SERVER.rows("pulled", "run: questions -> { where: target = 't'; select: qid, golden_revision }")
        self.assertEqual([(r["qid"], r["golden_revision"]) for r in measured], [("t-scalar", 2)])


def own_test_classes() -> list[type]:
    """Every test class this module defines, in the order written. A class whose name starts with `_` is a
    harness (it drives R to make a record, and inherits record_test's own tests): it is never run here."""
    import inspect
    mine = [c for c in globals().values()
            if inspect.isclass(c) and issubclass(c, unittest.TestCase) and c.__module__ == __name__
            and not c.__name__.startswith("_")]
    return sorted(mine, key=lambda c: inspect.getsourcelines(c)[1])


def load_tests(loader, tests, pattern):
    """Only this module's own tests, and every one of them: not the record_test methods the harness classes
    inherit. The classes are found, not listed: a hand-kept list left EveryPage, GuideWalk and AdHocJoins out,
    and they never ran."""
    suite = unittest.TestSuite()
    for case in own_test_classes():
        suite.addTests(loader.loadTestsFromTestCase(case))
    return suite


if __name__ == "__main__":
    unittest.main()
