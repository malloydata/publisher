"""pull_set.py: the set comes through -opt's Malloy model, page by page, and
this run's own rows are added on top.

  cd skills/eval-loop/scripts && python3 -m unittest pull_set_test
"""
import csv
import io
import json
import os
import pathlib
import re
import shutil
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import golden_routes  # noqa: E402
import pull_set  # noqa: E402
import record  # noqa: E402
import record_io  # noqa: E402
import record_schema  # noqa: E402
import set_store  # noqa: E402
import set_store_test  # noqa: E402
from boxes import golden_rules  # noqa: E402


class FakeModel:
    """`-opt`'s model over REST: answers `run: <source> -> { select: * ... }`
    from rows, honouring the where, order_by and limit pull_set writes."""

    def __init__(self, rows: dict[str, list[dict]]):
        self.rows = rows
        self.queries: list[str] = []

    def __call__(self, malloy: str) -> list[dict]:
        self.queries.append(malloy)
        source = re.match(r"run: (\w+) ->", malloy)[1]
        table = {s: t for t, (s, _) in {**pull_set.SOURCES, **pull_set.ROUTE_SOURCES}.items()}.get(source, source)
        out = [r for r in self.rows.get(table, [])]
        # The where as Python: `=` with its alternatives (`'a' | 'b'`), `>=` and `>`, and, or, parentheses.
        where = re.search(r"where: (.*?); order_by", malloy)[1]
        where = re.sub(r"(\w+) = ('[^']*'(?: \| '[^']*')*)",
                       lambda m: f"(str(r.get('{m[1]}')) in [{m[2].replace(' |', ',')}])", where)
        where = re.sub(r"(\w+) (>=?) ('[^']*')", r"(str(r['\1']) \2 \3)", where)
        out = [r for r in out if eval(where, {"r": r, "str": str})]
        by = [c.strip() for c in re.search(r"order_by: ([\w, ]+?);", malloy)[1].split(",")]
        out.sort(key=lambda r: tuple(str(r[c]).zfill(12) if c == "revision" else str(r[c]) for c in by))
        return out[:int(re.search(r"limit: (\d+)", malloy)[1])]


class LargeFieldTest(unittest.TestCase):
    def test_a_golden_with_a_long_record_reads_back(self):
        """A list key's truthRows went over csv's 131,072-character field
        limit, and reading the record's rows raised before the build. A
        fresh interpreter, so no other test's setting hides it."""
        import subprocess
        d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, d)
        code = f"""
import contextlib, io, pathlib, sys
sys.path.insert(0, {str(pathlib.Path(__file__).resolve().parent)!r})
import pull_set, record_io, set_store
d = pathlib.Path({d!r})
c = {{"qid": "q1", "question": "q?", "split": "dev", "caseRevision": 1, "goldenRevision": 1,
      "golden": {{"kind": "list", "status": "verified", "value": {{"n": 1}}}}}}
row = set_store.golden_row(c, {{"truthRows": [{{"x": "y" * 200000}}]}}, "t", "w", "2026-12-01T00:00:00+00:00")
with contextlib.redirect_stdout(io.StringIO()):
    record_io.write(d, "golden", "w_g", [row])
print(len(pull_set.from_csv([d], tables={{"golden": None}})["golden"]), len(record_io.read_rows(d, "golden")))
"""
        r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
        self.assertEqual((r.returncode, r.stdout.strip()), (0, "1 1"), r.stderr[-500:])


class DroppedConnection(unittest.TestCase):
    def test_a_connection_dropped_part_way_says_to_run_it_again(self):
        import http.client
        import publisher_rest
        for exc in (ConnectionResetError("reset by peer"), http.client.RemoteDisconnected("closed"),
                    http.client.IncompleteRead(b"")):
            with self.subTest(exc), mock.patch.object(publisher_rest, "query", side_effect=exc), \
                    self.assertRaisesRegex(SystemExit, "https://d dropped the connection.*\n.*run the same command again"):
                pull_set.rest_runner("https://d", "e", "p", "m")("run: x -> { select: * }")


class PullTest(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        set_store_test.make_set(self.tmp / "src")
        self.stored = record_schema.SCHEMA and pull_set.set_store.rows_from_set(self.tmp / "src", "t", "w", "x")
        for t, rs in self.stored.items():
            for r in rs:
                # In place: each row then carries `key`, as a row read through the model does (FakeModel
                # pages by it). A write takes a row without one (`unkeyed`).
                record_io.check_row(t, r)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def unkeyed(self, table: str) -> list[dict]:
        """The stored rows of `table` as a writer gives them to record_io.write: without `key`, which the
        write fills itself and refuses in a row wherever R_REFUSE_UNKNOWN_COLUMNS is 1."""
        return [{k: v for k, v in r.items() if k != "key"} for r in self.stored[table]]

    def main(self, *argv):
        out = io.StringIO()
        with redirect_stdout(out):
            rc = pull_set.main(list(argv))
        return rc, json.loads(out.getvalue().splitlines()[-1])

    def cases(self, d="set"):
        return {c["qid"]: c for c in set_store.read_cases(self.tmp / d)}

    def test_through_the_model_with_this_runs_rows_on_top(self):
        model = FakeModel(self.stored)
        local = self.tmp / "opt"
        # This run stored a new case and a new revision of a golden, not yet in
        # the published model.
        new = {"case": [{"target": "t", "qid": "t-new", "revision": 1, "question": "New?", "split": "test",
                         "state": "selected"}],
               "golden": [{"target": "t", "qid": "t-rows", "revision": 1, "kind": "rows", "status": "verified",
                           "value_json": json.dumps([{"a": 9}])}]}
        for t, rs in new.items():
            record_io.write(local, t, "w_k1", rs)
        with mock.patch.object(pull_set, "rest_runner", lambda *a: model), redirect_stdout(io.StringIO()):
            rc, counts = self.main("--target", "t", "--out", str(self.tmp / "set"), "--publisher", "https://d",
                                   "--environment", "demo", "--local", str(local))
        self.assertEqual(rc, 0)
        cases = self.cases()
        self.assertIn("t-new", cases)
        self.assertEqual(cases["t-rows"]["golden"]["value"], [{"a": 9}])  # local wins the tie
        self.assertEqual((counts["cases"], counts["local_rows"]), (5, 2))
        self.assertTrue(all("where: target = 't'" in q for q in model.queries))
        self.assertNotIn("[{", json.dumps(counts))  # counts only: no golden value printed

    def test_pages_until_a_short_page(self):
        many = [{"target": "t", "qid": f"q{i:04d}", "revision": 1, "question": "q", "split": "dev",
                 "state": "selected"} for i in range(1203)]
        model = FakeModel({**self.stored, "case": many})
        rows = pull_set.from_model(model, "t")
        self.assertEqual(len(rows["case"]), 1203)
        self.assertEqual(len([q for q in model.queries if q.startswith("run: stored_case ")]), 3)

    def test_revisions_at_a_page_edge_are_all_read(self):
        # Two revisions of each question: the page edge falls between a
        # question's revisions, and the next page must still read the rest.
        many = [{"target": "t", "qid": f"q{i:04d}", "revision": rev, "question": "q", "split": "dev",
                 "state": "selected"} for i in range(400) for rev in (1, 2, 3)]
        model = FakeModel({**self.stored, "case": many})
        rows = pull_set.from_model(model, "t")
        self.assertEqual(len(rows["case"]), 1200)
        self.assertEqual(len({(r["qid"], r["revision"]) for r in rows["case"]}), 1200)

    def test_a_full_page_of_one_value_is_refused_not_looped(self):
        one = [{"target": "t", "qid": "q", "revision": rev} for rev in range(pull_set.PAGE + 1)]
        with self.assertRaises(SystemExit) as e:
            pull_set.from_model(FakeModel({**self.stored, "case": one}), "t")
        self.assertIn("share qid", str(e.exception))

    def test_its_rows_are_written_where_an_unknown_column_is_refused(self):
        # setUp leaves `key` on each row, and a write refuses `key` wherever R_REFUSE_UNKNOWN_COLUMNS is 1.
        # The offline test wrote those rows as they were. record_test.py set the switch for the whole
        # process, so this file failed when both were loaded in one, and whenever a person set the switch.
        with mock.patch.dict(os.environ, {record_io.REFUSE_UNKNOWN_COLUMNS: "1"}):
            for t in self.stored:
                record_io.write(self.tmp / "strict", t, "t_seed", self.unkeyed(t))
        self.assertEqual(len(record_io.read_rows(self.tmp / "strict", "case")), 4)

    def test_offline_from_csv(self):
        d = self.tmp / "csv"
        for t in self.stored:
            record_io.write(d, t, "t_seed", self.unkeyed(t))
        with redirect_stdout(io.StringIO()):
            rc, counts = self.main("--target", "t", "--out", str(self.tmp / "set"), "--csv", str(d),
                                   "--local", str(self.tmp / "none"))
        self.assertEqual((rc, counts["cases"], counts["goldens"]), (0, 4, 3))
        self.assertEqual(self.cases()["t-scalar"]["golden"]["value"], {"n": 3})

    def test_a_shipped_set_takes_what_later_runs_stored(self):
        """A hosted run added goldens and routes, and the next run started from the package's copy of the set
        without them: the golden agent was paid for the same routes again."""
        base, out = self.tmp / "src", self.tmp / "set"
        rows = {t: [dict(r) for r in self.stored[t]] for t in ("case", "golden")}   # no set_meta: a run stores none
        moved = next(r for r in rows["golden"] if r["qid"] == "t-scalar")
        rows["golden"].append(self.repaired(moved, 2, '{"n": 4}', "w1"))
        rows["case"].append({**rows["case"][0], "qid": "q-new", "key": "t|q-new", "question": "new?", "tags": "from_logs",
                             "content_sha": "s-new"})
        case = next(c for c in set_store.read_cases(base) if c["qid"] == "t-scalar")
        case["golden"]["value"] = {"n": 4}
        sha = golden_routes.golden_sha(self.tmp, case)
        route = {"query": "run: s -> v", "reading": 0, "source": "s", "view": "v", "joins": [], "fields": [],
                 "needs": ["s"], "state": "reproduces", "note": ""}
        from boxes import store
        for r in rows["case"] + rows["golden"]:
            r["left_over"] = "a column an older version wrote"
        rows["routes"], rows["route"] = [], []
        for rid, at, golden, q in (("r1", "2026-01-01", sha, "run: s -> old"), ("r2", "2026-01-02", sha, "run: s -> v"),
                                   ("r3", "2026-01-03", "another golden", "run: s -> stale")):
            rows["routes"].append({"routes_id": rid, "key": rid, "target": "t", "content_hash": "m1", "at": at,
                                   "workflow_run_id": "w1"})
            rows["route"] += [{**r, "key": f"{rid}|{r['qid']}|{r['seq']}"} for r in store.route_rows(
                [{"qid": "t-scalar", "golden_sha": golden, "state": "reproduces", "routes": [{**route, "query": q}]}],
                {"routes_id": rid, "target": "t"})]
        with mock.patch.object(pull_set, "rest_runner", return_value=FakeModel(rows)):
            args = ("--target", "t", "--out", str(out), "--base", str(base), "--publisher", "u",
                    "--environment", "e", "--local", str(self.tmp / "none"), "--take-waiting")
            _, counts = self.main(*args)
            self.assertEqual((counts["cases"], counts["routes"], counts["edited_in_base"]), (5, 1, []))
            self.assertEqual(self.cases()["t-scalar"]["golden"]["value"], {"n": 4})
            line = golden_routes.routes_for(out, "m1")["t-scalar"]
            self.assertEqual((line["routes"][0]["query"], line["goldenSha"]), ("run: s -> v", sha))
            # A golden a person then changed in the shipped set is the one scored, and its old route is not about it.
            cs = set_store.read_jsonl(base / "cases.jsonl")
            next(c for c in cs if c["qid"] == "t-scalar")["golden"]["value"] = {"n": 5}
            (base / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cs))
            shutil.rmtree(out)
            _, counts = self.main(*args[:-1])
            self.assertEqual((counts["routes"], counts["edited_in_base"]), (0, ["t-scalar"]))
            self.assertEqual(self.cases()["t-scalar"]["golden"]["value"], {"n": 5})

    def pull_on(self, rows, base, *how):
        """What a pull of `rows` over the folder `base` writes: its cases, and the counts it prints."""
        out = self.tmp / "out"
        shutil.rmtree(out, ignore_errors=True)
        with mock.patch.object(pull_set, "from_csv", return_value=rows):
            _, counts = self.main("--target", "t", "--out", str(out), "--base", str(base), "--csv", "x",
                                  "--local", str(self.tmp / "none"), *how)
        return self.cases("out"), counts

    def repaired(self, golden, revision, value, wf, reason="wrong"):
        """The row R repair stores for run `wf`, as a later load leaves it: under the id of another run."""
        r = {**golden, "revision": revision, "value_json": value, "status": "repaired", "workflow_run_id": "another",
             "golden_json": json.dumps({**json.loads(golden["golden_json"] or "{}"), "repair": {
                 "reason": reason, "workflowRun": wf, "changed": "key", "fromRevision": revision - 1}})}
        r.pop("key", None), r.pop("content_sha", None)
        return record_io.check_row("golden", r)

    def golden(self, qid):
        return next(r for r in self.stored["golden"] if r["qid"] == qid)

    def measured(self, wf, d, at="2026-12-02T00:00:00+00:00"):
        """The rows R measure leaves of the set in the folder `d`, its members under the id of another run."""
        rows = set_store.rows_from_set(d, "t", wf, "x", meta=False)
        shas = record.member_hashes(rows, set_store.read_cases(d))
        return {"measurement": [{"target": "t", "workflow_run_id": wf, "run_id": f"q-{wf}-1a", "set_sha": f"{wf}{at}",
                                 "started_at": at}],
                "set_member": [{"target": "t", "workflow_run_id": "another", "set_sha": f"{wf}{at}", "qid": r["qid"],
                                "split": r["split"], "case_sha": shas[r["qid"]][0], "golden_sha": shas[r["qid"]][1]}
                               for r in rows["case"]]}

    def edit(self, d, qid, change):
        cs = set_store.read_jsonl(d / "cases.jsonl")
        change(next(c for c in cs if c["qid"] == qid))
        (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cs))

    def test_a_reviewed_golden_nobody_edited_gives_way_to_a_later_repair(self):
        """A pulled folder says `verified` or `invalid` where storage keeps `needs_review`, and that alone read as
        a person's edit, numbered above the repair."""
        first = {t: [dict(r, content_sha=record_io.content_sha(r)) for r in self.stored[t]] for t in ("case", "golden")}
        first["set_meta"] = self.stored["set_meta"]
        for g in first["golden"]:
            g.update(status="needs_review", content_sha=g["qid"] + "-1")
        first["review"] = [{"target": "t", "qid": q, "revision": g["revision"], "golden_sha": g["content_sha"],
                            "decision": d, "at": "2026-12-03"} for q, d in (("t-scalar", "accept"), ("t-rows", "reject"))
                           for g in first["golden"] if g["qid"] == q]
        base = self.tmp / "base"
        set_store.write_set("t", first, base)
        self.assertEqual({q: c["golden"]["status"] for q, c in self.cases("base").items() if "golden" in c},
                         {"t-scalar": "verified", "t-rows": "invalid", "t-gap": "needs_review"})
        later = {**first, "golden": first["golden"] + [
            self.repaired(g, g["revision"] + 1, '{"n": 9}', "w1") for g in first["golden"]]}
        got, counts = self.pull_on(later, base, "--take-waiting")
        self.assertEqual(counts["edited_in_base"], [])
        self.assertEqual({q: (c["golden"]["status"], c["golden"]["value"]) for q, c in got.items() if "golden" in c},
                         dict.fromkeys(("t-scalar", "t-rows", "t-gap"), ("repaired", {"n": 9})))
        # A value a person changed in the folder is the one scored, and is named, whatever the review said.
        self.edit(base, "t-scalar", lambda c: c["golden"].update(value={"n": 5}))
        got, counts = self.pull_on(later, base)
        self.assertEqual((counts["edited_in_base"], got["t-scalar"]["golden"]["value"]), (["t-scalar"], {"n": 5}))

    def test_the_approved_golden_is_scored_and_what_a_run_stored_waits(self):
        """A run's own repair, or a question from the logs, was scored by every later run with nobody's approval."""
        base, out = self.tmp / "src", self.tmp / "out"
        rows = {**self.stored, "review": [],
                "golden": [*self.stored["golden"], self.repaired(self.golden("t-scalar"), 2, '{"n": 777}', "w2")],
                "case": [*self.stored["case"], {**self.stored["case"][0], "qid": "q-new", "question": "new?",
                                                "tags": "from_logs", "workflow_run_id": "w3",
                                                "content_sha": "s-new"}]}
        want = self.cases("src")["t-scalar"]["golden"]["value"]
        got, counts = self.pull_on(rows, base)
        self.assertEqual((got["t-scalar"]["golden"]["value"], "q-new" in got), (want, False))
        self.assertEqual([(w["qid"], w["run"]) for w in counts["waiting"]], [("q-new", "w3"), ("t-scalar", "w2")])
        self.assertIn("golden value", counts["waiting"][1]["changed"])
        for f in (p for p in out.rglob("*") if p.is_file()):
            self.assertNotIn("777", f.read_text(), f)
        # Sampling the logs sees the new question, so it is not derived and paid for again.
        self.assertIn("q-new", {c["qid"] for c in set_store.read_jsonl(out / set_store.NOT_SELECTED)})
        # The run's report says it, R begin does not call the approved set behind, and the pull it prints keeps --base.
        a = record.argparse.Namespace(set_dir=out, target="t", out=self.tmp / "none", stale_set="")
        with mock.patch.object(record, "stored_rows", lambda a, t: rows[t]):
            record.set_behind_check(a)
        self.assertIn("2 proposal(s) wait for a person", record.proposal_lines(a, record.State())[0])
        self.assertIn(f"--base {base.resolve()}", record.pull_again(a))
        # A note a person adds to the golden in the folder settles nothing: the repair still waits.
        self.edit(base, "t-scalar", lambda c: c["golden"].update(note="checked"))
        got, counts = self.pull_on(rows, base)
        self.assertEqual((got["t-scalar"]["golden"]["note"], len(counts["waiting"])), ("checked", 2))
        # A copy with the proposals in it is not the approved set: no run measures it, and the Fix is the right pull.
        taken, _ = self.pull_on(rows, base, "--take-waiting")
        self.assertEqual((taken["t-scalar"]["golden"]["value"], "q-new" in taken), ({"n": 777}, True))
        with self.assertRaisesRegex(SystemExit, "nobody approved(.|\n)*Fix: python3 .*/pull_set.py .*--base"):
            record.refuse_taken(a)
        # One command, on the repository's own folder. Merged, it is scored and waits no more, and neither does the
        # row a run stored of it before the next pull request changed it, nor a question deleted since.
        with mock.patch.object(pull_set, "from_csv", return_value=rows):
            self.main("--target", "t", "--out", str(base), "--base", str(base), "--csv", "x", "--take-waiting",
                      "--local", str(self.tmp / "none"))
        record.refuse_taken(record.argparse.Namespace(set_dir=base))
        got, counts = self.pull_on(rows, base)
        self.assertEqual((got["t-scalar"]["golden"]["value"], counts["waiting"]), ({"n": 777}, []))
        self.edit(base, "t-scalar", lambda c: c["golden"].pop("repair"))
        cs = [c for c in set_store.read_jsonl(base / "cases.jsonl") if c["qid"] != "q-new"]
        (base / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cs))
        got, counts = self.pull_on(rows, base)
        self.assertEqual((counts["waiting"], counts["not_in_base"], "q-new" in got), ([], ["q-new"], False))

    def test_every_repair_waits_until_a_person_settles_it(self):
        """Two runs repaired one question: only the newest was named, and none once it was rejected. And taking
        another proposal in wrote the rejected golden over the approved one, as invalid."""
        base = self.tmp / "src"
        g = self.golden("t-scalar")
        one, two = self.repaired(g, 2, '{"n": 11}', "w1"), self.repaired(g, 3, '{"n": 22}', "w2")
        no = lambda r: {"target": "t", "qid": r["qid"], "revision": r["revision"], "golden_sha": r["content_sha"],  # noqa: E731
                        "decision": "reject", "at": "2026-12-03"}
        rows = {**self.stored, "review": [], "golden": [*self.stored["golden"], one, two,
                                                        self.repaired(self.golden("t-rows"), 2, '[{"a": 8}]', "w2")]}
        runs = lambda c: [(w["qid"], w["run"]) for w in c]  # noqa: E731
        _, counts = self.pull_on(rows, base)
        self.assertEqual(runs(counts["waiting"]), [("t-rows", "w2"), ("t-scalar", "w1"), ("t-scalar", "w2")])
        got, counts = self.pull_on(rows, base, "--take-waiting")
        self.assertEqual((got["t-scalar"]["golden"]["value"], runs(counts["taken"]), runs(counts["waiting"])),
                         ({"n": 22}, [("t-rows", "w2"), ("t-scalar", "w2")], [("t-scalar", "w1")]))
        # The one not taken goes on waiting once the other is merged, until a person rejects it.
        merged = self.tmp / "merged"
        shutil.copytree(self.tmp / "out", merged)
        self.assertEqual(runs(self.pull_on(rows, merged)[1]["waiting"]), [("t-scalar", "w1")])
        self.assertEqual(self.pull_on({**rows, "review": [no(one)]}, merged)[1]["waiting"], [])
        _, counts = self.pull_on({**rows, "review": [no(two)]}, base)
        self.assertEqual(runs(counts["waiting"]), [("t-rows", "w2"), ("t-scalar", "w1")])
        got, counts = self.pull_on({**rows, "review": [no(one), no(two)]}, base, "--take-waiting")
        self.assertEqual(runs(counts["taken"]), [("t-rows", "w2")])
        self.assertEqual(got["t-scalar"]["golden"], self.cases("src")["t-scalar"]["golden"])

    def defined(self, golden, wf, value=9):
        """The row stored of a golden whose undefined term the model now defines, as golden_routes.py writes it."""
        g = golden_rules.undefined_golden([{"term": "active", "source": "nobody"}], [{"reading": "a"}, {"reading": "b"}])
        g = {**golden_rules.defined_golden(g, [{"term": "active", "field": "measure:s:active"}], {"n": value}, "run: s -> v"),
             "status": "verified"}
        r = set_store.golden_row({"qid": golden["qid"], "golden": g, "goldenRevision": 2}, None, "t", wf, "x")
        return record_io.check_row("golden", r)

    def test_a_repair_of_one_question_does_not_settle_another_s(self):
        """R writes one note for each golden a term's definition settles, so merging one question's hid the next's."""
        base = self.tmp / "src"
        rows = {**self.stored, "review": [],
                "golden": [*self.stored["golden"], self.defined(self.golden("t-scalar"), "w1")]}
        with mock.patch.object(pull_set, "from_csv", return_value=rows):
            self.main("--target", "t", "--out", str(base), "--base", str(base), "--csv", "x", "--take-waiting",
                      "--local", str(self.tmp / "none"))
        self.assertEqual(self.cases("src")["t-scalar"]["golden"]["value"], {"n": 9})
        rows["golden"].append(self.defined(self.golden("t-rows"), "w9"))
        _, counts = self.pull_on(rows, base)
        self.assertEqual([(w["qid"], w["run"]) for w in counts["waiting"]], [("t-rows", "w9")])
        # Nor does one value a term's definition gave settle a later run's other value. A note in the folder unsettles none.
        self.edit(base, "t-scalar", lambda c: c["golden"].update(note="checked"))
        rows["golden"].append({**self.defined(self.golden("t-scalar"), "w10", 12), "revision": 3})
        _, counts = self.pull_on(rows, base)
        self.assertEqual([(w["qid"], w["run"]) for w in counts["waiting"]], [("t-rows", "w9"), ("t-scalar", "w10")])

    def reviewed(self, rows, copy, *decision):
        """`rows` with what R review stores of a decision on the set in `copy`."""
        a = record.argparse.Namespace(**{**dict.fromkeys(("accept", "reject", "retire", "select")), "out": self.tmp / "rv",
                                         "set_dir": copy, "reviewer": "a person", "target": "t", decision[0]: decision[1]})
        shutil.rmtree(a.out, ignore_errors=True)
        a.out.mkdir()
        st = record.State(workflow="w-review", target="t", step={"task": "review-set"})
        st.path = a.out / "state.json"
        st.save()
        with mock.patch.object(record, "stored_rows", lambda a, t: rows[t]), redirect_stdout(io.StringIO()):
            record.cmd_review(a)
        return {**rows, **{t: [*rows[t], *record_io.read_rows(a.out, t)] for t in ("case", "review")}}

    def test_a_review_of_a_golden_the_folder_holds_waits_and_is_taken_in(self):
        """A question merged as `needs_review` was never scored: the pull ignored a person's review of it."""
        base = self.tmp / "src"
        g = self.golden("t-scalar")
        g.update(status="needs_review")
        g.pop("content_sha"), record_io.check_row("golden", g)
        rows = {**self.stored, "review": []}
        self.edit(base, "t-scalar", lambda c: c["golden"].update(status="needs_review"))
        copy = self.tmp / "out"
        for decision, status in (("accept", "verified"), ("reject", "invalid")):
            with self.subTest(decision):
                self.pull_on(rows, base, "--take-waiting")
                said = self.reviewed(rows, copy, decision, "t-scalar")
                got, counts = self.pull_on(said, base)
                self.assertEqual(got["t-scalar"]["golden"]["status"], "needs_review")
                self.assertEqual(counts["waiting"], [{"qid": "t-scalar", "changed": ["golden status"], "run": "w-review"}])
                got, _ = self.pull_on(said, base, "--take-waiting")
                self.assertEqual((got["t-scalar"]["golden"]["status"], got["t-scalar"]["golden"]["value"]), (status, {"n": 3}))
                merged = self.tmp / decision
                shutil.copytree(copy, merged)
                self.assertEqual(self.pull_on(said, merged)[1]["waiting"], [])

    def test_a_retire_and_a_disagreement_wait_whatever_the_folder_changed_since(self):
        """A retire was hidden once a run stored the question as a pull request had reworded it since, and a golden a
        route gave another value for was never listed."""
        base = self.tmp / "src"
        self.pull_on({**self.stored, "review": []}, base)
        rows = self.reviewed({**self.stored, "review": []}, self.tmp / "out", "retire", "t-scalar")
        self.edit(base, "t-scalar", lambda c: c.update(question="Reworded?", split="dev", tags=["mine"]))
        later = set_store.rows_from_set(base, "t", "w2", "x", only=["t-scalar"])["case"][0]
        rows["case"].append(record_io.check_row("case", {**later, "revision": 9}))
        # The golden R measure stores when a route gives another value (golden_routes.py marks the set).
        copy = self.tmp / "marked"
        shutil.copytree(self.tmp / "out", copy)
        golden_routes.mark_disagreed_in_set(copy, {"t-rows": {"query": "run: s -> v", "rows": [{"a": 2}]}})
        bad = set_store.rows_from_set(copy, "t", "w3", "x", only=["t-rows"])["golden"][0]
        rows["golden"] = [*rows["golden"], record_io.check_row("golden", bad)]
        _, counts = self.pull_on(rows, base)
        self.assertEqual([(w["qid"], w["run"]) for w in counts["waiting"]], [("t-rows", "w3"), ("t-scalar", "w-review")])
        # Selected again by a person, it waits no more.
        self.pull_on(rows, base, "--take-waiting")
        self.assertNotIn("t-scalar", self.cases("out"))
        merged = self.tmp / "merged"
        shutil.copytree(self.tmp / "out", merged)
        rows = self.reviewed(rows, self.tmp / "out", "select", "t-scalar")
        self.assertEqual([w["qid"] for w in self.pull_on(rows, base)[1]["waiting"]], ["t-rows"])
        # Once the retire is merged, that waits, and --take-waiting puts the question back with its golden.
        self.assertEqual([w["qid"] for w in self.pull_on(rows, merged)[1]["waiting"]], ["t-scalar"])
        self.assertEqual(self.pull_on(rows, merged, "--take-waiting")[0]["t-scalar"]["golden"]["value"], {"n": 3})

    def test_the_newest_proposal_is_the_one_stored_last(self):
        """A rewording with case revision 11 was taken over a golden repaired later, whose revision is 3."""
        note = {"workflowRun": "w1", "reason": "clearer"}
        q = next(r for r in self.stored["case"] if r["qid"] == "t-scalar")
        case = {**q, "revision": 11, "question": "Reworded?", "at": "2026-12-01 10:00:00", "extra_json": json.dumps({"repair": note})}
        gold = {**self.repaired(self.golden("t-scalar"), 3, '{"n": 9}', "w2"), "at": "2026-12-02T09:00:00Z"}
        case.pop("content_sha")
        rows = {**self.stored, "review": [], "case": [*self.stored["case"], record_io.check_row("case", case)],
                "golden": [*self.stored["golden"], gold]}
        _, counts = self.pull_on(rows, self.tmp / "src", "--take-waiting")
        self.assertEqual([[w["run"] for w in counts[k]] for k in ("taken", "waiting")], [["w2"], ["w1"]])

    def test_taking_a_repair_keeps_the_folders_split_and_tags(self):
        """--take-waiting moved a question a person had made a working one back to holdout."""
        base = self.tmp / "src"
        case = next(c for c in self.stored["case"] if c["qid"] == "t-gap")
        held = record_io.check_row("case", {k: v for k, v in {**case, "split": "holdout"}.items() if k != "content_sha"})
        fixed = dict(held, revision=2, question="Reworded?", extra_json=json.dumps({"repair": {
            "reason": "wrong", "workflowRun": "w1", "changed": "question"}}))
        fixed.pop("content_sha")
        rows = {**self.stored, "review": [], "case": [c for c in self.stored["case"] if c is not case] + [
            held, record_io.check_row("case", fixed)]}
        self.edit(base, "t-gap", lambda c: c.update(split="dev", tags=["mine"]))
        got, _ = self.pull_on(rows, base, "--take-waiting")
        self.assertEqual({k: got["t-gap"][k] for k in ("question", "split", "tags")},
                         {"question": "Reworded?", "split": "dev", "tags": ["mine"]})

    def test_a_workflow_id_the_record_does_not_hold_is_refused_and_one_that_measured_nothing_is_not(self):
        rows = {**self.stored, "review": [], "measurement": [], "set_member": [],
                "workflow": [{"target": "t", "workflow_run_id": "w1", "key": "w1"}]}
        with self.assertRaisesRegex(SystemExit, "Invalid --workflow w2: the record holds no such workflow run on t"):
            self.pull_on(rows, self.tmp / "src", "--workflow", "w2")
        self.assertFalse((self.tmp / "out").exists())
        self.assertIn("t-scalar", self.pull_on(rows, self.tmp / "src", "--workflow", "w1")[0])

    def test_a_golden_verified_while_measuring_is_still_verified_after_a_resume(self):
        """Confirming a golden kept the stamp of the row it was pulled from, so the run's set named the old row, a
        resume brought the old status back, and the check was paid for again."""
        import confirm_golden
        import ledger
        base, copy = self.tmp / "src", self.tmp / "copy"
        g = self.golden("t-scalar")
        g.update(status="provisional")
        g.pop("content_sha"), record_io.check_row("golden", g)
        self.edit(base, "t-scalar", lambda c: c["golden"].update(status="provisional"))
        rows = {**self.stored, "review": []}
        self.pull_on(rows, base)
        shutil.copytree(self.tmp / "out", copy)
        confirm_golden.store(copy, golden_routes.cases_by_qid(copy), {"t-scalar": {"outcome": "verified", "at": "x"}})
        a = record.argparse.Namespace(out=self.tmp / "opt", set_dir=copy)
        a.out.mkdir()
        st = record.State(workflow="w1", target="t")
        st.path = a.out / "state.json"
        with mock.patch.object(record, "stored_rows", lambda a, t: rows[t]), redirect_stdout(io.StringIO()):
            sha = ledger.dataset_sha(copy)
            record.measured_set(a, st, sha)
        rows = {**rows, "golden": [*rows["golden"], *record_io.read_rows(a.out, "golden")],
                "set_member": record_io.read_rows(a.out, "set_member"),
                "measurement": [{"target": "t", "workflow_run_id": "w1", "set_sha": sha, "started_at": "2026-12-02"}]}
        got, _ = self.pull_on(rows, base, "--workflow", "w1")
        self.assertEqual(got["t-scalar"]["golden"]["status"], "verified")

    def test_a_run_that_goes_on_keeps_the_set_it_measured(self):
        """Its rows were looked for by its run id, which a later load of the same row replaces: the run got the
        goldens a pull request changed since, and R decide refused."""
        base = self.tmp / "src"
        self.edit(base, "t-gap", lambda c: c["golden"].update(status="needs_review"))
        self.golden("t-gap").update(status="needs_review")
        record_io.check_row("golden", self.golden("t-gap"))
        rows = {**self.stored, "review": [], **self.measured("w1", base)}
        began = self.cases("src")
        self.edit(base, "t-scalar", lambda c: c["golden"].update(value={"n": 5}))
        cs = [c for c in set_store.read_jsonl(base / "cases.jsonl") if c["qid"] != "t-rows"]
        (base / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in [
            *cs, {"qid": "t-more", "question": "More?", "split": "dev", "state": "selected"}]))
        got, counts = self.pull_on(rows, base, "--workflow", "w1")
        self.assertEqual({q: c.get("golden") for q, c in got.items()}, {q: c.get("golden") for q, c in began.items()})
        said = " ".join(set_store.note_lines(self.tmp / "out"))
        self.assertIn("t-more (added), t-rows (removed), t-scalar (golden changed)", said)
        def resumes(*repaired):  # noqa: E306
            a = record.argparse.Namespace(set_dir=self.tmp / "out", target="t", out=self.tmp / "none")
            record.refuse_another_set(a, "w1", "t", rows["measurement"], rows["set_member"], set(repaired), rows["review"], [])
        resumes()
        # With a question gone, or another in, since that pull, it is another set.
        whole = (self.tmp / "out" / "cases.jsonl").read_text()
        for change in (lambda c: c.update(qid="t-gone"), lambda c: c.pop("caseSha") and c.update(question="Else?")):
            self.edit(self.tmp / "out", "t-scalar", change)
            with self.assertRaisesRegex(SystemExit, "not the one workflow run w1 measured: .*t-scalar"):
                resumes()
            (self.tmp / "out" / "cases.jsonl").write_text(whole)
        # Its own repair since is used too, and once a person rejects it the golden before it is.
        fixed = self.repaired(self.golden("t-scalar"), 2, '{"n": 777}', "w1")
        rows["golden"] = [*rows["golden"], fixed]
        got, counts = self.pull_on(rows, base, "--workflow", "w1")
        self.assertEqual((got["t-scalar"]["golden"]["value"], counts["waiting"]), ({"n": 777}, []))
        resumes("t-scalar")
        again = self.measured("w1", self.tmp / "out", "2026-12-04T00:00:00+00:00")
        rows.update({t: rows[t] + again[t] for t in again}, review=[{
            "target": "t", "qid": "t-gap", "revision": 1, "decision": "reject", "at": "2026-12-03"}, {
            "target": "t", "qid": "t-scalar", "revision": 2, "golden_sha": fixed["content_sha"], "decision": "reject",
            "at": "2026-12-05"}])
        got, _ = self.pull_on(rows, base, "--workflow", "w1")
        self.assertEqual((got["t-scalar"]["golden"]["value"], got["t-gap"]["golden"]["status"]), ({"n": 3}, "needs_review"))
        self.assertIn("rejected this run's repair of t-scalar", " ".join(set_store.note_lines(self.tmp / "out")))
        resumes("t-scalar")

    def test_the_folders_routes_and_slices_come_with_it(self):
        base = self.tmp / "src"
        cases = self.cases("src")
        for q, sha, query in (("t-scalar", None, "run: s -> base"), ("t-gap", None, "run: s -> sealed"),
                              ("t-rows", "another golden", "run: s -> stale")):
            golden_routes.write_line(base, cases[q], {
                "qid": q, "model": "m1", "goldenSha": sha or golden_routes.golden_sha(self.tmp, cases[q]),
                "dataHolds": "seasons from 2020", "state": "reproduces", "missing": [], "routes": [{"query": query, "state": "reproduces"}]})
        (base / "slices.json").write_text('{"mine": {"qids": ["t-scalar"]}}')
        _, counts = self.pull_on(self.stored, base)
        out = self.tmp / "out"
        self.assertEqual(counts["routes"], 2)
        self.assertEqual([r["qid"] for r in set_store.read_jsonl(out / "routes.jsonl")], ["t-scalar"])
        self.assertEqual([r["qid"] for r in set_store.read_jsonl(out / "held-out/routes.jsonl")], ["t-gap"])
        self.assertEqual(json.loads((out / "slices.json").read_text()), {"mine": {"qids": ["t-scalar"]}})
        # A stored route for the same model version replaces the folder's.
        rows = {**self.stored, "routes": [{"routes_id": "r1", "target": "t", "content_hash": "m1", "at": "x"}],
                "route": self.route_rows("r1", cases["t-scalar"], "run: s -> stored")}
        self.pull_on(rows, base)
        self.assertEqual({q: r["routes"][0]["query"] for q, r in golden_routes.routes_for(out, "m1").items()},
                         {"t-scalar": "run: s -> stored", "t-gap": "run: s -> sealed"})
        # Storage has no column for what the data holds, so the folder's note stays.
        self.assertEqual(golden_routes.routes_for(out, "m1")["t-scalar"]["dataHolds"], "seasons from 2020")

    def test_a_stored_line_that_names_a_missing_definition_was_looked_at(self):
        """Or the golden agent would be paid to look at the same model version again."""
        rows = self.route_rows("r1", self.cases("src")["t-scalar"], "run: s -> a")
        head = {"routes_id": "r1", "target": "t", "at": "x"}
        for model, missing in (("m1", []), ("m2", [{"term": "best", "why": "no such field"}])):
            pull_set.write_routes("t", {"routes": [{**head, "content_hash": model}], "route": [{**r, "missing_json": json.dumps(missing)}
                                                                    for r in rows]}, self.tmp / "src")
            line = golden_routes.routes_for(self.tmp / "src", model)["t-scalar"]
            self.assertEqual("stillUndefined" in line, bool(missing))

    def route_rows(self, routes_id, case, *queries):
        from boxes import store
        return store.route_rows([{"qid": case["qid"], "golden_sha": golden_routes.golden_sha(self.tmp, case), "state": "reproduces",
                                  "routes": [{"query": q, "reading": 1, "state": "reproduces"} for q in queries]}],
                                {"routes_id": routes_id, "target": "t"})

    def test_a_route_held_in_storage_and_in_local_comes_back_once(self):
        rows = self.route_rows("r1", self.cases("src")["t-scalar"], "run: s -> a", "run: s -> b")
        as_text = [{k: "" if v is None else str(v) for k, v in r.items()} for r in rows]   # as a CSV holds them
        head = {"routes_id": "r1", "target": "t", "content_hash": "m1", "at": "2026-12-01 09:00:00"}
        pull_set.write_routes("t", {"routes": [head, head], "route": rows + as_text}, self.tmp / "src")
        got = golden_routes.routes_for(self.tmp / "src", "m1")["t-scalar"]["routes"]
        self.assertEqual([(r["query"], r["reading"]) for r in got], [("run: s -> a", 1), ("run: s -> b", 1)])
        # The newest wins, whichever way its time is written.
        older = self.route_rows("r0", self.cases("src")["t-scalar"], "run: s -> older")
        pull_set.write_routes("t", {"routes": [{**head, "routes_id": "r0", "at": "2026-12-01T08:00:00Z"}, head],
                                    "route": older + rows}, self.tmp / "src")
        self.assertEqual(golden_routes.routes_for(self.tmp / "src", "m1")["t-scalar"]["routes"], got)

    def test_the_routes_checked_last_win_wherever_they_are(self):
        """Storage's always replaced the folder's, so a route checked on December 1 took the place of one from
        December 3; and a route stored again long after its check read as new."""
        base, case = self.tmp / "src", self.cases("src")["t-scalar"]
        line = lambda query, at: golden_routes.write_line(base, case, {  # noqa: E731
            "qid": "t-scalar", "model": "m1", "goldenSha": golden_routes.golden_sha(self.tmp, case), "checkedAt": at,
            "state": "reproduces", "missing": [], "routes": [{"query": query, "reading": 1, "state": "reproduces"}]})
        head = {"routes_id": "r1", "target": "t", "content_hash": "m1"}
        for folder_at, stored_at, checked_at, wins in (
                ("2026-12-03T09:00:00Z", "2026-12-01 09:00:00", "", "folder"),
                ("2026-12-03T09:00:00Z", "2026-12-04 09:00:00", "", "stored"),
                ("2026-12-03T09:00:00Z", "2026-12-04 09:00:00", "2026-12-01T09:00:00Z", "folder")):
            with self.subTest(stored_at=stored_at, checked_at=checked_at):
                line("run: s -> folder", folder_at)
                self.pull_on({**self.stored, "routes": [{**head, "at": stored_at}], "route": [
                    {**r, "checked_at": checked_at} for r in self.route_rows("r1", case, "run: s -> stored")]}, base)
                got = golden_routes.routes_for(self.tmp / "out", "m1")["t-scalar"]
                self.assertEqual(got["routes"][0]["query"], f"run: s -> {wins}")
                self.assertEqual(got["checkedAt"], folder_at if wins == "folder" else stored_at)
        # At the same time and different, nothing says which is newer.
        tie = {**self.stored, "routes": [{**head, "at": "2026-12-03 09:00:00"}],
               "route": self.route_rows("r1", case, "run: s -> stored")}
        with self.assertRaisesRegex(SystemExit, r"t-scalar \(.*src and storage\).*Fix: delete"):
            self.pull_on(tie, base)
        line("run: s -> stored", "2026-12-03T09:00:00Z")
        self.pull_on(tie, base)

    def test_the_rows_file_a_golden_names_comes_from_the_folder(self):
        """A pulled golden kept its `path` and not the file, so its question could not be scored."""
        import golden_rows
        base, out = self.tmp / "src", self.tmp / "out"
        for q, f, split in (("t-scalar", "rows/dev.csv", "dev"), ("t-gap", "rows/sealed.csv", "holdout")):
            (base / "rows").mkdir(exist_ok=True)
            (base / f).write_text("n\n3\n")
            self.edit(base, q, lambda c: (c.update(golden={"kind": "rows", "status": "verified", "path": f}, split=split),
                                          c.pop("keySealed", None)))
        self.stored["case"] = [{**r, "split": "holdout"} if r["qid"] == "t-gap" else r for r in self.stored["case"]]
        got, counts = self.pull_on(self.stored, base)
        self.assertEqual(counts["rows_files"], 2)
        self.assertNotIn("rows_files_missing", counts)
        self.assertEqual([str(f.relative_to(out)) for f in sorted(out.rglob("*.csv"))],
                         ["held-out/rows/sealed.csv", "rows/dev.csv"])
        for q in ("t-scalar", "t-gap"):
            self.assertEqual(golden_rows.load_rows(got[q]["golden"], out, q), [{"n": 3}])
        # From a folder that sealed it already, too; and what no folder holds is counted, not left to be found.
        self.assertEqual(pull_set.carry_rows_files(out, out), {})
        (out / "held-out/rows/sealed.csv").unlink()
        (out / "rows/dev.csv").unlink()
        self.assertEqual(pull_set.carry_rows_files(None, out),
                         {"rows_files_missing": {"questions": ["t-scalar"], "held_out": 1}})
        (out / "rows/dev.csv").write_text("n\n4\n")
        with self.assertRaisesRegex(SystemExit, "rows file of t-scalar differs"):
            pull_set.carry_rows_files(base, out)

    def test_a_working_question_s_rows_are_never_taken_from_the_sealed_folder(self):
        base, out = self.tmp / "src", self.tmp / "out"
        (base / "held-out" / "rows").mkdir(parents=True, exist_ok=True)
        (base / "held-out" / "rows" / "k.csv").write_text("n\n99\n")
        out.mkdir()
        (out / "cases.jsonl").write_text(json.dumps({"qid": "t-scalar", "question": "How many?", "split": "dev",
                                                     "golden": {"kind": "rows", "path": "rows/k.csv"}}) + "\n")
        with self.assertRaisesRegex(SystemExit, "rows file of t-scalar is only in .*held-out.*Fix: "):
            pull_set.carry_rows_files(base, out)
        self.assertEqual(list(out.rglob("*.csv")), [])

    def test_a_folder_s_newer_route_line_takes_no_note_from_an_older_one(self):
        """`derivation` and `dataHolds` say how that line's own routes were made. Only a stored line, which has no
        column for them, keeps a folder's."""
        base, out, case = self.tmp / "src", self.tmp / "out", self.cases("src")["t-scalar"]
        self.pull_on(self.stored, base)
        for d, at, more in ((out, "2026-12-09T00:00:00Z", {}),
                            (base, "2026-12-02T00:00:00Z", {"derivation": [{"query": "old"}], "dataHolds": "only 2020"})):
            golden_routes.write_line(d, case, {
                "qid": "t-scalar", "model": "m1", "goldenSha": golden_routes.golden_sha(self.tmp, case), "checkedAt": at,
                "state": "reproduces", "missing": [], "routes": [{"query": "run: s -> a", "state": "reproduces"}], **more})
        pull_set.write_routes("t", {}, out, base)
        got = golden_routes.routes_for(out, "m1")["t-scalar"]
        self.assertEqual((got["checkedAt"], got.get("derivation"), got.get("dataHolds")),
                         ("2026-12-09T00:00:00Z", None, None))

    def test_the_folder_is_the_set_and_a_split_it_may_not_move_is_named(self):
        base = self.tmp / "src"
        cs = [c for c in set_store.read_jsonl(base / "cases.jsonl") if c["qid"] != "t-bare"]   # a question deleted
        by = {c["qid"]: c for c in cs}
        by["t-scalar"]["split"] = "holdout"          # a move storage never makes
        by["t-rows"]["split"] = "dev"                # the one it does
        (base / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cs))
        (base / "set.json").write_text('{"name": "t-quality", "note": "mine"}')
        got, counts = self.pull_on(self.stored, base)
        self.assertEqual((got["t-scalar"]["split"], got["t-rows"]["split"]), ("dev", "dev"))
        self.assertEqual({k: counts[k] for k in ("edited_in_base", "split_not_moved", "not_in_base", "waiting")},
                         {"edited_in_base": ["t-rows"], "split_not_moved": ["t-scalar"], "not_in_base": ["t-bare"],
                          "waiting": []})
        self.assertEqual(json.loads((self.tmp / "out/set.json").read_text())["note"], "mine")

    def test_a_set_read_back_is_the_same_version(self):
        """A run resumed on a new machine recorded a second version of the set it had started: the version
        hashed the file, and a set read back from storage orders and stamps its lines its own way."""
        with mock.patch.object(pull_set, "rest_runner", return_value=FakeModel(self.stored)):
            self.main("--target", "t", "--out", str(self.tmp / "set"), "--publisher", "u", "--environment", "e",
                      "--local", str(self.tmp / "none"))
        sha = lambda d: set_store.ledger.dataset_sha(self.tmp / d)  # noqa: E731
        self.assertNotEqual((self.tmp / "src/cases.jsonl").read_bytes(), (self.tmp / "set/cases.jsonl").read_bytes())
        self.assertEqual(sha("src"), sha("set"))
        f = self.tmp / "set" / "cases.jsonl"
        f.write_text(f.read_text().replace('"n": 3', '"n": 4'))
        self.assertNotEqual(sha("src"), sha("set"))

    def test_the_version_the_base_folder_pins_is_read_when_out_pins_none(self):
        import contextlib
        import io
        pin = lambda d, v: ((self.tmp / d).mkdir(exist_ok=True), (self.tmp / d / "eval.toml").write_text(  # noqa: E731
            f'[truth]\nversion = "{v}"\n'))

        def pull(*more):
            out = io.StringIO()
            with mock.patch.object(pull_set, "rest_runner", return_value=FakeModel(self.stored)) as runner, \
                    contextlib.redirect_stdout(out):
                pull_set.main(["--target", "t", "--out", str(self.tmp / "new"), "--base", str(self.tmp / "src"),
                               "--publisher", "u", "--environment", "e", "--local", str(self.tmp / "none"), *more])
            said = json.loads(out.getvalue())
            self.assertEqual(runner.call_args.args[-1], None if said["version"] == "latest" else said["version"])
            return said["version"], said["version_from"]
        self.assertEqual(pull(), ("latest", "its latest"))
        pin("src", "1.2.0")
        self.assertEqual(pull(), ("1.2.0", f"{self.tmp / 'src'}/eval.toml"))
        pin("new", "1.3.0")
        self.assertEqual(pull(), ("1.3.0", f"{self.tmp / 'new'}/eval.toml"))
        self.assertEqual(pull("--version", "1.4.0"), ("1.4.0", "--version"))

    def test_a_name_that_could_break_the_query_is_refused(self):
        with self.assertRaises(SystemExit):
            pull_set.from_model(FakeModel({}), "t' or 1=1 --")

    def test_answers_come_back_as_record_csvs(self):
        base = {"workflow_run_id": "w", "target": "t", "instrument": "answer"}
        verdicts = [{**base, "key": f"sc-1|q{i}", "scorecard_id": "sc-1", "measurement_id": "ms-1", "qid": f"q{i}",
                     "seq": i, "status": "pass", "score": 1.0, "flags": "",
                     "detail_json": json.dumps({"verdict": "match", "outcome": "pass", "counts": True,
                                                "split": "dev", "judge": {}})} for i in range(3)]
        model = FakeModel({"stored_measurement": [{**base, "key": "q-w-1a", "run_id": "q-w-1a", "measurement_id": "ms-1",
                                             "kind": "quality"}],
                           "stored_scorecard": [{**base, "key": "sc-1", "scorecard_id": "sc-1", "measurement_id": "ms-1",
                                           "statuses_json": "[]", "totals_json": "{}", "items": 3, "at": "2026-12-01"}],
                           # A search check's verdicts, its Comparison's questions and its Findings come too: R reads
                           # them of a resumed run, and a resume's own queries fetch none of them.
                           "stored_verdict": [*verdicts, {**verdicts[0], "key": "sc-2|q0", "scorecard_id": "sc-2",
                                                          "instrument": "search"}],
                           "stored_comparison_item": [{**base, "key": "cp-1|q0", "comparison_id": "cp-1", "qid": "q0"}],
                           "stored_finding": [record_schema.as_stored("finding", {
                               **base, "key": "fd-1", "finding_id": "fd-1", "scorecard_id": "sc-2"})]})
        n = pull_set.write_answers(model, "t", "w", self.tmp / "rows", self.tmp)
        self.assertEqual(n, 3)
        with (self.tmp / "rows" / "opt_verdict__w.csv").open() as f:
            self.assertEqual(list(next(csv.DictReader(f))), record_schema.columns("verdict"))
        got = lambda t: [r["key"] for r in record.record_io.read_rows(self.tmp / "rows", t)]  # noqa: E731
        self.assertEqual((len(got("verdict")), got("comparison_item"), got("finding")), (4, ["cp-1|q0"], ["fd-1"]))
        q = record.stored_summary(record.stored_answers(self.tmp / "rows", "q-w-1a"))
        self.assertEqual((q["passed"], q["scored"]), (3, 3))
        # Stopped part way through a table, it leaves the last whole one and no other.
        with mock.patch.object(pull_set, "cell", side_effect=[*["x"] * 5, KeyboardInterrupt]):
            with self.assertRaises(KeyboardInterrupt):
                pull_set.write_answers(model, "t", "w", self.tmp / "cut", self.tmp)
        self.assertEqual(list((self.tmp / "cut").glob("opt_*.csv")), [])

    def test_the_eval_toml_version_pins_every_read(self):
        out = self.tmp / "set"
        out.mkdir()
        (out / "eval.toml").write_text('[truth]\nenvironment = "demo"\npublisher = "https://d"\n'
                                       'version = "0.1.2"\n')
        made = []

        def runner(url, env, pkg, model, version=None):
            made.append((pkg, model, version))
            return FakeModel(self.stored)
        with mock.patch.object(pull_set, "rest_runner", runner), redirect_stdout(io.StringIO()):
            rc, counts = self.main("--target", "t", "--out", str(out), "--publisher", "https://d",
                                   "--environment", "demo", "--local", str(self.tmp / "none"))
        self.assertEqual((rc, made, counts["version"]), (0, [("optimization", "index.malloy", "0.1.2")], "0.1.2"))
        with mock.patch.object(pull_set, "rest_runner", runner), redirect_stdout(io.StringIO()):
            self.main("--target", "t", "--out", str(out), "--publisher", "https://d", "--environment", "demo",
                      "--answers", "w", "--rows-out", str(self.tmp / "rows"))
        self.assertEqual(made[-1][2], "0.1.2")  # the stored answers come from the same version

    def test_a_version_without_the_source_says_how_to_pin_one(self):
        import urllib.error
        import publisher_rest

        def boom(*a, **k):
            raise urllib.error.HTTPError("u", 404, "nf", {}, io.BytesIO(b'{"message":"No source questions"}'))
        with mock.patch.object(publisher_rest, "query", boom), self.assertRaises(SystemExit) as e:
            pull_set.rest_runner("https://d", "demo", "t-opt", "history.malloy")("run: stored_case -> {}")
        self.assertIn("its latest version", str(e.exception))
        self.assertIn("version = ", str(e.exception))

    def test_a_history_package_with_no_index_malloy_says_to_build_it_again(self):
        import urllib.error
        import publisher_rest
        # What a server answers for a package built before it had an index.malloy.
        body = b'{"code":404,"message":"No queryable model \\"index.malloy\\".","retry":"none","scope":"all"}'

        def boom(*a, **k):
            raise urllib.error.HTTPError("u", 404, "nf", {}, io.BytesIO(body))
        with mock.patch.object(publisher_rest, "query", boom), self.assertRaises(SystemExit) as e:
            pull_set.rest_runner("https://d", "demo", "t-opt", "index.malloy")("run: stored_case -> {}")
        self.assertIn("t-opt (its latest version) has no index.malloy", str(e.exception))
        self.assertIn("build it again with history_model.py and publish it", str(e.exception))
        self.assertNotIn("name the version", str(e.exception))


if __name__ == "__main__":
    unittest.main()
