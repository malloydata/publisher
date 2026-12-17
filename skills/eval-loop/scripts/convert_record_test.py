"""convert_record.py on real old rows: the FeederWatch recording's (testdata/convert_record/rows)
and run-folder lines from origin/main's test fixtures (testdata/convert_record/runs)."""
from __future__ import annotations

import contextlib
import csv
import io
import json
import pathlib
import shutil
import sys
import tempfile
import unittest

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import convert_record  # noqa: E402
import record  # noqa: E402
import history_server  # noqa: E402
from boxes import diagnose_rules  # noqa: E402

FIXTURE = HERE / "testdata" / "convert_record"


def need_duckdb(case: unittest.TestCase) -> None:
    if not shutil.which("duckdb"):
        case.skipTest("no DuckDB CLI: the converter writes the Parquet store")


def rows(d: pathlib.Path, table: str) -> list[dict]:
    """A table's rows: the Parquet store's file, else R's CSV folder per table."""
    if record.store_file(d, table).is_file():
        return record.parquet_rows(record.store_file(d, table))
    out = []
    for f in sorted((d / table).glob("*.csv")):
        with f.open(newline="") as fh:
            out += list(csv.DictReader(fh))
    return out


class NormalEnd(unittest.TestCase):
    def test_an_older_stop_with_nothing_to_do_becomes_done(self):
        """An older run stored a nothing_to_do end as stopped, and Needs a person counted it."""
        ended = {"workflow_run_id": "w", "seq": "2", "event": "ended", "status": "stopped", "reason": "nothing_to_do"}
        self.assertEqual(convert_record.convert_row("step", dict(ended), {})["status"], "done")
        other = {**ended, "reason": "budget_reached"}
        self.assertEqual(convert_record.convert_row("step", dict(other), {})["status"], "stopped")


class OldSearchNames(unittest.TestCase):
    """A try's search outcome was stored as its "ladder" (a metaphor nobody defined) until 2026-12-15. The
    converter is the only reader of the old names: the columns, the same key inside the stored JSON, and the
    two reason codes that said a question moved up or down."""

    def test_the_old_columns_become_the_search_outcome_s(self):
        card = convert_record.convert_row("scorecard", {"scorecard_id": "sc-1", "ladder": "0.5", "first_search": "1",
                                                        "totals_json": json.dumps({"ladder": 0.5, "items": 2})}, {})
        self.assertEqual((card["search_outcome_score"], json.loads(card["totals_json"])), ("0.5", {"search_outcome_score": 0.5, "items": 2}))
        self.assertNotIn("ladder", card)
        v = convert_record.convert_row("verdict", {"scorecard_id": "sc-1", "qid": "q", "instrument": "search", "search_ladder": "never",
                                                   "detail_json": json.dumps({"tries": [{"ladder": "never", "missing": []}],
                                                                              "search": {"ladder": "listing"}})}, {})
        self.assertEqual((v["search_outcome"], json.loads(v["detail_json"])),
                         ("never", {"tries": [{"search_outcome": "never", "missing": []}], "search": {"search_outcome": "listing"}}))
        self.assertNotIn("search_ladder", v)
        t = convert_record.convert_row("search_try", {"scorecard_id": "sc-1", "qid": "q", "try_n": "1", "ladder": "listing"}, {})
        self.assertEqual((t["search_outcome"], "ladder" in t), ("listing", False))
        c = convert_record.convert_row("comparison", {"comparison_id": "cp-1", "base_totals_json": json.dumps({"ladder": 0.25}),
                                                      "candidate_totals_json": json.dumps({"ladder": 0.75})}, {})
        self.assertEqual((json.loads(c["base_totals_json"]), json.loads(c["candidate_totals_json"])),
                         ({"search_outcome_score": 0.25}, {"search_outcome_score": 0.75}))

    def test_the_two_reason_codes_that_said_up_and_down_are_renamed(self):
        for old, new in (("no_question_moved_down", "no_question_got_worse"), ("a_question_moved_up", "a_question_got_better")):
            ev = convert_record.convert_row("candidate_event", {"candidate_id": "c", "event": "dropped", "reason": old}, {})
            self.assertEqual(ev["reason"], new)
        self.assertEqual(convert_record.old_search_names_in('[{"name": "no_question_moved_down", "held": true}]'),
                         '[{"name": "no_question_got_worse", "held": true}]')

    def test_a_row_written_today_is_left_as_it_is(self):
        row = {"scorecard_id": "sc-1", "search_outcome_score": "0.5", "totals_json": json.dumps({"search_outcome_score": 0.5})}
        self.assertEqual(convert_record.convert_row("scorecard", dict(row), {}), row)


class Convert(unittest.TestCase):
    def setUp(self):
        need_duckdb(self)
        self.root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.root, True)
        shutil.copytree(FIXTURE, self.root, dirs_exist_ok=True)
        self.rows, self.runs = self.root / "rows", self.root / "runs"
        self.out = io.StringIO()
        with contextlib.redirect_stdout(self.out):
            self.assertEqual(convert_record.main([str(self.rows), "--runs", str(self.runs)]), 0)

    def test_the_old_store_becomes_one_typed_parquet_file_per_table(self):
        self.assertEqual(list(self.rows.rglob("*.csv")), [])
        self.assertEqual(sorted(f.name for f in self.rows.iterdir()),
                         sorted(record.store_file(self.rows, t).name for t in record.SCHEMA))
        for t in record.SCHEMA:
            got = rows(self.rows, t)
            if got:
                self.assertEqual(list(got[0]), record.columns(t), t)
                # One row per key: a later write merges into it.
                keys = [tuple(r[k] for k in record.LOAD_KEYS[t]) for r in got]
                self.assertEqual(len(keys), len(set(keys)), t)
        self.assertIn("stored as one Parquet file per table", self.out.getvalue())

    def test_decisions_and_candidate_events_say_three_words_and_a_reason(self):
        self.assertEqual(sorted((r["result"], r["reason"]) for r in rows(self.rows, "decision")),
                         [("kept", ""), ("undecided", "more_runs")])
        got = sorted((r["candidate_id"], r["event"], r["reason"], r["key"]) for r in rows(self.rows, "candidate_event"))
        self.assertEqual([g[1:3] for g in got], [("dropped", "slower"), ("kept", ""), ("open", ""), ("predicted", ""),
                                                 ("dropped", "other")])
        self.assertEqual(got[-1][3], "t_2612100000_c2|dropped")

    def test_an_answer_becomes_a_verdict_as_the_judge_scored_it(self):
        details = [json.loads(r["detail_json"]) for r in rows(self.rows, "verdict")]
        got = {d["verdict"]: (d["outcome"], d["counts"]) for d in details}
        # A near match is no outcome now: wrong, with a tag. Its stored reason says "the headline is a
        # different population from the golden's", so the tag is another population, not the tolerance.
        self.assertEqual(got, {"needs_human": ("unsure", True), "no_match": ("fail", True), "match": ("pass", True)})
        tried = {d["verdict"]: (d["try_outcome"], d["wrong_tag"]) for d in details}
        self.assertEqual(tried, {"needs_human": (None, None), "no_match": ("wrong", "another_population"),
                                 "match": ("right", None)})
        cards = [c for c in rows(self.rows, "scorecard") if c["instrument"] != "replay"]  # one an answer run
        self.assertEqual({r["scorecard_id"] for r in rows(self.rows, "verdict")}, {c["scorecard_id"] for c in cards})
        self.assertEqual(len(cards), 2)
        self.assertEqual(len([i for i in rows(self.rows, "measurement_item") if "answer_text" in i["event_json"]]), 3)
        self.assertFalse((self.rows / "answer").exists())
        # The verdict's and the item's facts are columns of their own, as Store writes them now.
        self.assertEqual({(r["judge_verdict"], r["outcome"], r["counts"]) for r in rows(self.rows, "verdict")},
                         {("needs_human", "unsure", "true"), ("no_match", "fail", "true"), ("match", "pass", "true")})
        for i in rows(self.rows, "measurement_item"):
            if "answer_text" in i["event_json"]:
                e = json.loads(i["event_json"])
                self.assertEqual((i["turns"], i["final_query"]), (str(e["num_turns"]), e["final_query"] or ""))

    def test_a_replay_s_timings_become_its_measurement_and_read_back_the_same(self):
        """The old timing and timing_call rows (a real replay's) are gone; the
        Measurement's items hold their facts as columns, and its calls are
        replay_call rows (measure_replay.item_summary, call_rows)."""
        self.assertFalse((self.rows / "timing").exists() or (self.rows / "timing_call").exists())
        (m,) = rows(self.rows, "measurement")
        self.assertEqual(m["instrument"], "replay")
        self.assertTrue(m["measurement_id"].startswith("ms-"))
        items = rows(self.rows, "measurement_item")
        replay = [json.loads(i["event_json"]) for i in items if i["run_id"] == m["run_id"]]
        self.assertEqual([len(e["call_log"]) for e in replay], [4, 4])
        old = {}
        for t in ("timing", "timing_call"):
            with (FIXTURE / "rows" / t / f"1__{m['run_id']}.csv").open(newline="") as fh:
                old[t] = list(csv.DictReader(fh))
        item_names = {"query_id": "qid", "bytes": "query_bytes", "stable": "rows_stable", "error": "error_line",
                      "engine": "ran_on"}
        for t, table, key, named in (("timing", "measurement_item", ("query_id",), item_names),
                                     ("timing_call", "replay_call", ("query_id", "seq"), {"query_id": "qid"})):
            now = {tuple(x[named.get(k, k)] for k in key): x for x in rows(self.rows, table)}
            for o in old[t]:
                n = now[tuple(o[k] for k in key)]
                for c, v in o.items():
                    if c in ("key", "workflow_run_id", "target"):
                        continue
                    got = n[named.get(c, c)]
                    if c in ("started_at", "ended_at") and v:
                        self.assertEqual(got[:23], v.replace("Z", "")[:23].replace(" ", "T"), (t, c))
                    elif v != got:
                        self.assertEqual(float(v), float(got), (t, c))

    def test_a_decision_s_questions_become_its_comparison_and_read_back_the_same(self):
        """The old decision_question rows are gone; each decision names a
        Comparison, and its reading of each question is a decision_item row:
        with the Comparison's items they give the old rows back. An old row
        with no fails reads its failed tries as fails, as the old app did."""
        self.assertFalse((self.rows / "decision_question").exists())
        ds = {r["round"]: r for r in rows(self.rows, "decision")}
        self.assertTrue(all(d["comparison_id"].startswith("cp-") for d in ds.values()))
        self.assertEqual({c["comparison_id"] for c in rows(self.rows, "comparison")},
                         {d["comparison_id"] for d in ds.values()})
        self.assertEqual(sorted((i["qid"], i["moved"]) for i in rows(self.rows, "comparison_item")
                                if i["comparison_id"] == ds["1"]["comparison_id"]),
                         [("q-mallard", "gained"), ("q-sparrow", "lost")])
        with (FIXTURE / "rows" / "decision_question" / "1000000000000001__fixture.csv").open(newline="") as fh:
            old = list(csv.DictReader(fh))
        items = {(i["comparison_id"], i["qid"]): i for i in rows(self.rows, "comparison_item")}
        now = {f"{q['candidate_id']}|{q['round']}|{q['qid']}": q for q in rows(self.rows, "decision_item")}
        self.assertEqual(sorted(now), sorted(o["key"] for o in old))
        for o in old:
            q = now[o["key"]]
            i = items[(q["comparison_id"], q["qid"])]
            got = {"split": i["split"], "role": q["role"], "moved": q["moved"], "flip": q["flip"],
                   "flip_title": q["flip_title"], "base_attempts": i["base_tries"],
                   "base_failed": str(int(i["base_tries"]) - int(i["base_passes"])),
                   "candidate_attempts": i["candidate_tries"],
                   "candidate_failed": str(int(i["candidate_tries"]) - int(i["candidate_passes"])),
                   "base_fails": i["base_fails"], "candidate_fails": i["candidate_fails"]}
            for side in ("base", "candidate"):
                o[f"{side}_fails"] = o[f"{side}_fails"] or o[f"{side}_failed"]
            self.assertEqual({k: o[k] for k in got}, got, o["key"])
            self.assertIn(q["change"], ("regressed", "fixed", "unstable", "same"))

    def test_a_check_and_its_flips_become_values_and_read_back_the_same(self):
        """The old check, check_run, check_split and flip rows become the
        stored Check and the flip Findings, and the history model's views give
        the old rows back field for field. An old flip's owner (stored then) is
        read again from its cause."""
        for t in ("check_run", "check_split", "flip"):
            self.assertFalse((self.rows / t).exists(), t)
        (k,) = rows(self.rows, "check")
        self.assertEqual((k["check_id"][:3], k["comparison_id"], k["result"]), ("ck-", "", "valid"))
        flips = [f for f in rows(self.rows, "finding") if f["code"] == "flip"]
        self.assertEqual({(f["cause"], f["owner"]) for f in flips}, {("answerer_slip", diagnose_rules.flip_owner("answerer_slip"))})
        # What the Check and each flip hold as JSON is stored as rows too, as Store writes them now.
        for old_table, table, cols in (("check_run", "check_try_run", ("side", "position", "run_id")),
                                       ("check_split", "check_try_split", ("side", "split", "passed", "scored")),
                                       ("flip", "finding_item", ("qid", "run_a", "run_b", "verdict_a", "verdict_b"))):
            old = [r for f in sorted((FIXTURE / "rows" / old_table).glob("*.csv")) for r in csv.DictReader(f.open())]
            self.assertTrue(old, old_table)
            self.assertEqual(sorted(tuple(r[c] for c in cols) for r in rows(self.rows, table)),
                             sorted(tuple(r[c] for c in cols) for r in old), table)
        views = {"check": "checks", "check_run": "stored_check_try_run", "flip": "flips"}
        got = history_server.model_views(self.rows, [f"run: {v} -> {{ select: * }}" for v in views.values()])
        for (table, view), rows_now in zip(views.items(), got):
            old = []
            for f in sorted((FIXTURE / "rows" / table).glob("*.csv")):
                with f.open(newline="") as fh:
                    old += [{c: v for c, v in r.items() if c != "owner"} for r in csv.DictReader(fh)]
            now = {x["key"]: x for x in rows_now}
            self.assertEqual(sorted(now), sorted(o["key"] for o in old), table)
            for o in old:
                for c, v in o.items():
                    got_v = now[o["key"]][c]
                    got_v = "" if got_v is None else str(got_v).lower() if isinstance(got_v, bool) else str(got_v)
                    if c == "at":
                        self.assertEqual(got_v.replace("T", " ")[:16], v.replace("T", " ")[:16], c)
                    elif v and got_v and v.replace(".", "").isdigit():
                        self.assertEqual(float(got_v), float(v), f"{table}.{c}")
                    else:
                        self.assertEqual(got_v, v, f"{table}.{c}")

    def test_a_golden_s_new_hash_is_followed_by_the_rows_that_name_it(self):
        (g,) = rows(self.rows, "golden")
        (m,) = rows(self.rows, "set_member")
        self.assertEqual(g["content_sha"], record.content_sha({k: g[k] for k in record.columns("golden")[1:]}))
        self.assertEqual(m["golden_sha"], g["content_sha"])
        self.assertTrue(g["key"].endswith(g["content_sha"][:16]))
        self.assertIn("case or golden content hash(es) computed again", self.out.getvalue())

    def test_findings_flips_and_simulations_store_what_they_mean(self):
        for r in rows(self.rows, "issue"):
            self.assertEqual((r["kind"], r["status"]), ("quality", "open"))
            self.assertEqual(r["issue_key"], diagnose_rules.finding_key(r["target"], r["code"], r["component"], r["subject"]))
        with_code, without = rows(self.rows, "option_query")
        self.assertEqual(with_code["missed_code"], with_code["missed_because"].split(":")[0])
        self.assertEqual(without["missed_code"], "")
        (d,) = rows(self.rows, "domain_result")
        self.assertTrue(d["target_missed_because"].startswith("domain "))

    def test_a_run_folder_s_findings_leave_its_events(self):
        run = self.runs / "r1"
        kinds = [json.loads(l)["kind"] for l in (run / "events.jsonl").read_text().splitlines()]
        self.assertEqual(kinds, ["attempt"])
        self.assertIs(json.loads((run / "events.jsonl").read_text())["contaminated"], False)
        found = [json.loads(l) for l in (run / "findings.jsonl").read_text().splitlines()]
        self.assertEqual([e["kind"] for e in found], ["issue", "diagnoser"])
        self.assertEqual(found[1]["cost_usd"], 1.8)
        self.assertNotIn("diagnoseCostUsd", json.loads((run / "run.json").read_text()))

    def test_a_converted_folder_is_refused_and_left_alone(self):
        before = {f: f.read_bytes() for f in self.rows.iterdir()}
        err = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
            self.assertEqual(convert_record.main([str(self.rows)]), 1)
        self.assertIn("no record CSV under", err.getvalue())
        self.assertEqual({f: f.read_bytes() for f in self.rows.iterdir()}, before)

    def test_r_s_out_folder_goes_into_a_store_only_when_named(self):
        out = self.root / "out"
        out.mkdir()
        with contextlib.redirect_stdout(io.StringIO()):
            record.write(out, "workflow", "w", [{"workflow_run_id": "w", "target": "t", "harness_dirty": True}])
            self.assertEqual(convert_record.main([str(out)]), 1)  # today's columns, and no store named
            store = self.root / "store"
            self.assertEqual(convert_record.main([str(out), "--into", str(store)]), 0)
        self.assertTrue((out / "opt_workflow__w.csv").is_file())  # R still reads its batches
        self.assertEqual([r["harness_dirty"] for r in rows(store, "workflow")], ["true"])


class OneWriterShape(unittest.TestCase):
    """A decision row written before every decision had one writer gets that writer's shape, and nothing
    the row did not hold is guessed."""

    def test_a_row_the_boxes_wrote_moves_the_rule_s_words_to_detail(self):
        old = {"candidate_id": "w_c1", "round": "1", "rule": "search_check_keep", "instrument": "search",
               "result": "dropped", "reason": "no_question_got_worse", "regressions": "q1,q2",
               "explanation": "dropped: 2 question(s) got a worse search outcome", "decision_id": "dc-1",
               "comparison_id": "cp-1", "conditions_json": "[]", "aims_json": "[]",
               "rule_json": json.dumps({"name": "search_check_keep", "version": 2, "conditions": []})}
        got = convert_record.one_writer_shape(dict(old), {})
        self.assertEqual((got["detail"], got["explanation"], got["rule_version"], json.loads(got["lost_json"])),
                         ("dropped: 2 question(s) got a worse search outcome", "", 2, ["q1", "q2"]))
        self.assertEqual((got["decision_id"], got["rule"]), ("dc-1", "search_check_keep"))
        # Already in the writer's shape: left as it is, so a second run changes nothing.
        self.assertEqual(convert_record.one_writer_shape(dict(got), {}), got)

    def test_an_r_decide_row_with_no_reading_beside_it_gets_an_id_and_says_what_is_not_known(self):
        old = {"workflow_run_id": "w", "candidate_id": "w_c1", "round": "0", "at": "2026-12-01T00:00:00Z",
               "rule": "dev_pass_rate_rises", "instrument": "answer", "result": "kept", "reason": "keep_rule_held",
               "explanation": "the conductor's own reason", "decision_id": "", "comparison_id": "cp-1"}
        with tempfile.TemporaryDirectory() as d:
            got = convert_record.one_writer_shape(dict(old), {"accept_dir": pathlib.Path(d)})
            again = convert_record.one_writer_shape(dict(old), {"accept_dir": pathlib.Path(d)})
        self.assertEqual(got["rule"], "answer_run_keep")
        self.assertTrue(got["decision_id"].startswith("dc-"))
        self.assertEqual(got["decision_id"], again["decision_id"])
        self.assertEqual((got["conditions_json"], got["aims_json"], got["lost_json"], got["rule_version"]),
                         ("[]", "[]", "[]", ""))
        self.assertEqual(got["detail"], convert_record.CONVERTED_DETAIL)
        self.assertTrue(json.loads(got["rule_json"])["converted"])
        # What the row held is kept as it was: the result, the reason, the written reason, the Comparison.
        self.assertEqual({k: got[k] for k in ("result", "reason", "explanation", "comparison_id")},
                         {k: old[k] for k in ("result", "reason", "explanation", "comparison_id")})

    def test_an_r_decide_row_is_made_again_from_the_reading_r_kept_beside_it(self):
        # R kept accept's result for each decision (<out>/accept/<candidate>_<round>.json), with the
        # Comparison it read. Where it gives the result and reason the row stored, the row is the Decision.
        import accept
        import config
        from boxes import answer_fixtures as F, decide, keep_answer, values
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, ignore_errors=True)
        set_dir = F.write_set(root)
        base = {"fix": "no_match", "fix2": "no_match", "keep": "match", "held": "match"}
        runs = {k: [F.finish(F.make_run(root / "w" / "runs" / f"{k}{i}", v), set_dir, f"m-{k}") for i in range(5)]
                for k, v in (("b", base), ("c", {q: "match" for q in base}))}
        with contextlib.redirect_stdout(io.StringIO()):
            r = accept.check(config.load(set_dir), runs["b"], runs["c"], ["fix", "fix2"], None)
        (root / "accept").mkdir()
        (root / "accept" / "w_c1_0.json").write_text(json.dumps(r))
        c = values.Comparison(**r["comparison"])
        old = {"workflow_run_id": "w", "candidate_id": "w_c1", "round": "0", "at": "2026-12-01T00:00:00Z",
               "rule": "dev_pass_rate_rises", "instrument": "answer", "result": "kept", "reason": "keep_rule_held",
               "explanation": "", "decision_id": "", "comparison_id": c.id}
        got = convert_record.one_writer_shape(dict(old), {"accept_dir": root / "accept"})
        want = decide.decide(c, decide.answer_rule(), ["fix", "fix2"], "w_c1", at=old["at"], keep=r)
        self.assertEqual((got["decision_id"], got["rule_version"], got["detail"]),
                         (want.id, keep_answer.KEEP_RULE_VERSION, want.reason))
        self.assertEqual([x["name"] for x in json.loads(got["conditions_json"])], [x["name"] for x in want.conditions])
        self.assertEqual(json.loads(got["aims_json"]), ["fix", "fix2"])
        # An older kept row stored no reason code: it agrees on its result, and takes the Decision's reason.
        bare = convert_record.one_writer_shape({**old, "reason": ""}, {"accept_dir": root / "accept"})
        self.assertEqual((bare["decision_id"], bare["reason"]), (want.id, "keep_rule_held"))
        # A row that says something the reading does not (it had an earlier edit's flip, or edits kept at
        # search beneath it): not made again, and it says its conditions are not known.
        other = convert_record.one_writer_shape({**old, "result": "dropped", "reason": "lost_with_search_edits"},
                                                {"accept_dir": root / "accept"})
        self.assertEqual((other["conditions_json"], other["detail"]), ("[]", convert_record.CONVERTED_DETAIL))


class ConvertPins(unittest.TestCase):
    def test_an_old_run_gets_no_pin_made_for_it(self):
        """What a run pinned when it began was never stored by an old record, and is not made up here."""
        need_duckdb(self)
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        (root / "workflow").mkdir()
        old = [c for c in record.columns("workflow") if not c.startswith("signoff_")]
        record.write_csv(root / "workflow" / "1__w.csv", old, [
            {"key": "w1", "workflow_run_id": "w1", "target": "t", "origin": "local",
             "started_at": "2026-12-01T00:00:00+00:00"}])
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(convert_record.main([str(root)]), 0)
        (got,) = rows(root, "workflow")
        self.assertEqual((got["workflow_run_id"], got["signoff_by"], got["signoff_turned_on_by"]), ("w1", "", ""))
        self.assertEqual(rows(root, "golden_pin"), [])


class ConvertConfirm(unittest.TestCase):
    def test_an_old_confirm_becomes_its_comparison_and_its_recorded_decision(self):
        """A confirm replay recorded before its Comparison was stored: compared
        with the base the history model chose then (the run's own replay), each
        query's move by the default band, and its recorded outcome as the Decision."""
        need_duckdb(self)
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        t = {"workflow_run_id": "w1", "target": "t"}

        def put(table: str, batch: str, got: list[dict]) -> None:
            (d / table).mkdir(exist_ok=True)
            with (d / table / f"0__{batch}.csv").open("w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=sorted({k for r in got for k in r}))
                w.writeheader()
                w.writerows(got)
        put("measurement", "m", [{**t, "run_id": "l-w1-1", "kind": "latency", "role": "baseline",
                                  "started_at": "2026-12-10T10:00:00Z", "status": "complete"},
                                 {**t, "run_id": "l-w1-2", "kind": "latency", "role": "confirm",
                                  "started_at": "2026-12-10T11:00:00Z", "status": "complete"}])
        put("candidate_run", "c", [{**t, "candidate_id": "w1_c1", "run_id": "l-w1-1", "role": "baseline"},
                                   {**t, "candidate_id": "w1_c1", "run_id": "l-w1-2", "role": "confirm"}])
        put("candidate_event", "e", [{**t, "candidate_id": "w1_c1", "event": "confirmed",
                                      "at": "2026-12-10T11:05:00+00:00"}])
        timing = lambda run, q, ms: {**t, "run_id": run, "query_id": q, "median_ms": ms, "rows_sha": "a",  # noqa: E731
                                     "query_text": f"run: s -> {q}", "source_name": "s", "times_run": 1}
        put("timing", "l", [timing("l-w1-1", "q1", 1000), timing("l-w1-1", "q2", 100),
                            timing("l-w1-2", "q1", 200), timing("l-w1-2", "q2", 104)])
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(convert_record.main([str(d)]), 0)
        (c,) = [r for r in rows(d, "comparison") if r["instrument"] == "replay"]
        self.assertEqual((c["candidate_id"], c["candidate_run_id"], c["base_run_id"], c["base_kind"]),
                         ("w1_c1", "l-w1-2", "l-w1-1", "same_run"))
        self.assertEqual({i["qid"]: i["move"] for i in rows(d, "comparison_item")}, {"q1": "faster", "q2": "within"})
        (dc,) = rows(d, "decision")
        self.assertEqual((dc["instrument"], dc["result"], dc["comparison_id"], dc["at"]),
                         ("replay", "kept", c["comparison_id"], "2026-12-10T11:05:00+00:00"))


    def test_an_older_confirms_left_out_query_loses_its_move(self):
        """FeederWatch latency run 3: heavy-state-profile was left out of the comparison as not deterministic,
        and its stored item still read "within"."""
        got = {q: convert_record.convert_row("comparison_item", {"qid": q, "candidate_status": s, "move": "within"},
                                             {})["move"]
               for q, s in (("left", "unstable"), ("moved", "data_moved"), ("kept", "same"))}
        self.assertEqual(got, {"left": "", "moved": "", "kept": "within"})

class ConvertReplies(unittest.TestCase):
    def test_an_answer_verdict_gets_the_judges_replies_from_its_run_folder_or_none(self):
        from boxes import answer_fixtures as F, chain, store
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        set_dir = F.write_set(root)
        runs = {k: F.finish(F.make_run(root / "w" / "runs" / k, {"fix": "no_match", "keep": "match"}), set_dir, "m")
                for k in ("kept", "gone")}
        rec = root / "record"
        for run in runs.values():
            chain.answer_run(store.Store(rec, "t"), set_dir, run)
        # Stored before verdicts kept the replies.
        def flat(table: str) -> list[dict]:
            return [r for f in sorted(rec.glob(f"opt_{table}__*.csv")) for r in csv.DictReader(f.read_text().splitlines())]
        for f in rec.glob("opt_verdict__*.csv"):
            got = list(csv.DictReader(f.read_text().splitlines()))
            for r in got:
                r["detail_json"] = json.dumps({k: v for k, v in json.loads(r["detail_json"]).items() if k != "replies"})
            record.write_csv(f, list(got[0]), got)
        shutil.rmtree(runs["gone"])
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(convert_record.main([str(rec)]), 0)
        meas = {r["measurement_id"]: r["run_id"] for r in flat("measurement")}
        got = {(meas[r["measurement_id"]], r["qid"]): json.loads(r["detail_json"])["replies"]
               for r in flat("verdict")}
        self.assertEqual(got, {("kept", "fix"): [F.reply("no_match")], ("kept", "keep"): [F.reply("match")],
                               ("gone", "fix"): [], ("gone", "keep"): []})


class ConvertedIds(unittest.TestCase):
    def test_a_converted_scorecard_keeps_its_id_and_its_findings_are_stored_under_it(self):
        """The converter rewrites a stored value's fields to today's and keeps its id, since every row that
        names the value names that id. Read back, the Scorecard took a new id made from the converted
        fields, so `box.py diagnose` stored its findings under an id no scorecard row has, and the app
        showed none of them (FeederWatch's converted record: sc-201d49c6e770e899 read back as
        sc-249c460ce90bd7f2)."""
        import dataclasses
        import box
        from boxes import fixtures, store
        root = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, root, True)
        w, m, _, sc = fixtures.chain(root)
        # As it was stored before the search outcome had its name: the score under `ladder`.
        old = dataclasses.replace(sc, totals={**{k: v for k, v in sc.totals.items() if k != "search_outcome_score"},
                                              "ladder": sc.totals["search_outcome_score"]})
        self.assertNotEqual(old.id, sc.id)
        rec = root / "record"
        st = store.Store(rec, "p")
        st.write_workload(w)
        st.write_subject(fixtures.SUBJECT)
        st.write_measurement(m, fixtures.SUBJECT, w)
        st.write_scorecard(old)
        (f,) = rec.glob("opt_scorecard__*.csv")
        head, _, body = f.read_text().partition("\n")
        f.write_text(head.replace("search_outcome_score", "ladder") + "\n" + body)
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(convert_record.main([str(rec)]), 0)

        def flat(table: str) -> list[dict]:
            return [r for x in sorted(rec.glob(f"opt_{table}__*.csv")) for r in csv.DictReader(x.read_text().splitlines())]
        (card,) = flat("scorecard")
        self.assertEqual(card["scorecard_id"], old.id)
        self.assertEqual(json.loads(card["totals_json"]), sc.totals)
        # Read by its id, it is that value: the id is the one every row names.
        self.assertEqual(store.Store(rec, "p").scorecard(old.id).id, old.id)
        said = io.StringIO()
        with contextlib.redirect_stdout(said):
            self.assertEqual(box.main(["diagnose", "--record", str(rec), "--scorecard", old.id]), 0)
        self.assertIn(f"diagnosed {old.id}: ", said.getvalue())
        found = flat("finding")
        self.assertTrue(found)
        self.assertEqual({r["scorecard_id"] for r in found}, {old.id})
        self.assertEqual([x.name for x in rec.glob("opt_finding__*.csv")],
                         [f"{record.table_name('finding', old.id)}.csv"])


class RouteOrigins(unittest.TestCase):
    def test_a_stored_route_s_copies_become_route_rows_of_their_own(self):
        base = {"routes_id": "rt-1", "qid": "q", "content_hash": "h", "workload_id": "w", "subject_id": "s"}
        old = [{**base, "seq": "1", "query": "run: o -> { aggregate: total }", "source": "o",
                "fields_json": '["total"]', "needs_json": '["measure:o:total"]', "state": "reproduces",
                "copies_json": json.dumps([{"source": "ov", "model_path": "index.malloy", "state": "reproduces",
                                            "query": "run: ov -> { aggregate: total }", "built": "extend"},
                                           {"source": "o2", "model_path": "index.malloy", "state": "differs",
                                            "query": "run: o2 -> { aggregate: total }", "note": "total differ"}])},
               # A second route the golden agent wrote on the copy itself: its copy is not kept twice.
               {**base, "seq": "2", "query": "run: ov -> { aggregate: total }", "source": "ov",
                "fields_json": '["total"]', "needs_json": '["measure:ov:total"]', "state": "reproduces",
                "copies_json": "[]"},
               {**base, "qid": "none", "seq": "0", "query": "", "source": "", "fields_json": "[]",
                "needs_json": "[]", "state": "", "copies_json": ""}]
        out = {pathlib.Path("route/x.csv"): ("route", old)}
        convert_record.fill_route_origins(out)
        rows = out[pathlib.Path("route/x.csv")][1]
        self.assertEqual([(r["qid"], int(r["seq"]), r["source"], r.get("origin") or "", r.get("origin_from") or "",
                           r["state"]) for r in rows],
                         [("q", 1, "o", "golden_agent", "", "reproduces"), ("q", 2, "ov", "golden_agent", "", "reproduces"),
                          ("none", 0, "", "", "", ""), ("q", 3, "o2", "copy", "o", "differs")])
        self.assertEqual((rows[3]["needs_json"], rows[3]["sent_to"], rows[3]["why_state"], rows[3]["built"]),
                         ('["measure:o2:total"]', "index.malloy", "total differ", "extend"))


class SearchOutcome(unittest.TestCase):
    """A search check stored before the one search measure is read again by it, from what the record holds."""
    TOTAL, REGION = "measure:s:total", "dimension:s:region"

    def tables(self):
        P = pathlib.Path
        event = lambda ids: {"tool": "get_context", "retrieval_mode": "lexical", "rankedSummary": {"entityIds": ids},  # noqa: E731
                             "search_targets": [{"target_type": "measure", "search_text": "total"}]}
        item = lambda q, ids: {"run_id": "s-1", "qid": q, "error": "", "request_json": json.dumps(  # noqa: E731
            {"search_targets": [{"target_type": "measure", "search_text": "total"}]}), "event_json": json.dumps(event(ids))}
        route = lambda q, need, missing="[]": {"routes_id": "rt-1", "qid": q, "seq": "1" if need else "0",  # noqa: E731
                                              "query": "run: s" if need else "", "source": "s" if need else "",
                                              "fields_json": json.dumps([need.split(":")[2]] if need else []),
                                              "needs_json": json.dumps([need] if need else []),
                                              "state": "reproduces" if need else "", "missing_json": missing}
        verdict = lambda sid, q, status: {"scorecard_id": sid, "measurement_id": "ms-1", "instrument": "search",  # noqa: E731
                                          "qid": q, "status": status, "detail_json": "{}"}
        return {
            P("measurement/a.csv"): ("measurement", [{"run_id": "s-1", "measurement_id": "ms-1", "instrument": "search"}]),
            P("measurement_item/a.csv"): ("measurement_item", [item("a", [self.TOTAL]), item("b", [self.TOTAL]), item("c", [])]),
            P("route/a.csv"): ("route", [route("a", self.TOTAL), route("b", self.REGION),
                                         route("c", "", json.dumps([{"term": "family", "lacks": "data"}]))]),
            P("workload_item/a.csv"): ("workload_item", [{"workload_id": "wl-1", "qid": q, "split": "dev"} for q in "abc"]),
            P("scorecard/a.csv"): ("scorecard", [{"scorecard_id": "sc-1", "measurement_id": "ms-1", "instrument": "search",
                                                  "routes_id": "rt-1", "workload_id": "wl-1"}]),
            P("verdict/a.csv"): ("verdict", [verdict("sc-1", "a", "shaky"), verdict("sc-1", "b", "miss"),
                                             verdict("sc-1", "c", "nothing_to_find")]),
            P("search_need/a.csv"): ("search_need", [{"scorecard_id": "sc-1", "qid": "a", "need": self.TOTAL, "delivery": "exact"}]),
            P("comparison/a.csv"): ("comparison", [{"comparison_id": "cm-1", "instrument": "search",
                                                    "base_scorecard_id": "sc-1", "candidate_scorecard_id": "sc-1"}]),
            P("decision/a.csv"): ("decision", [{"decision_id": "d-1", "comparison_id": "cm-1", "result": "kept",
                                                "loop_base_found": "2", "loop_base_items": "3", "loop_lost": "0",
                                                "bar_reached": "false"}]),
        }

    def test_an_old_check_becomes_one_try_of_one_call_and_its_verdicts_the_search_outcome_s(self):
        out, new = self.tables(), {}
        convert_record.fill_search_outcome(out, new)
        rows = lambda t: [r for _, (tt, rs) in [*out.items(), *new.items()] if tt == t for r in rs]  # noqa: E731
        self.assertEqual([(v["qid"], v["status"], v["found"], v["search_outcome"]) for v in rows("verdict")],
                         [("a", "first_search", True, "first_search"), ("b", "never", False, "never"),
                          ("c", "no_route", False, "no_route")])
        (card,) = rows("scorecard")
        self.assertEqual((card["first_search"], card["never"], card["no_route"], card["ranked_by"]), (1, 1, 1, "lexical"))
        self.assertEqual([(t["qid"], t["try_n"], t["search_outcome"], t["source_rank"], t["working"], t["lacks"]) for t in rows("search_try")],
                         [("a", 1, "first_search", 1, True, ""), ("b", 1, "never", None, True, ""),
                          ("c", 1, "no_route", None, True, "data")])
        # Each is marked: the old check sent one merged request a question.
        self.assertEqual({t["converted"] for t in rows("search_try")}, {True})
        # Every record made before the picker was recorded was measured with no model picking: said as that.
        self.assertEqual({t["picked_by"] for t in rows("search_try") if t["ranked_by"]}, {"none"})
        self.assertEqual((card["picked_by"], {v["search_picked_by"] for v in rows("verdict") if v.get("search_ranked_by")}),
                         ("none", {"none"}))
        # The stored request and event take the shape Measure writes now: one try of one call.
        item = rows("measurement_item")[0]
        self.assertEqual(len(json.loads(item["request_json"])["tries"][0]["calls"]), 1)
        self.assertEqual(json.loads(item["event_json"])["tries"][0]["calls"][0]["rankedSummary"]["entityIds"], [self.TOTAL])
        # The needs are written again, each with the call that delivered it; the old word is gone.
        self.assertEqual({(n["qid"], n["need"], n["delivery"]) for n in rows("search_need")},
                         {("a", self.TOTAL, "first_search"), ("b", self.REGION, "missing")})
        # A kept change's count at the loop's base is said in the new measure: found by the first search, of
        # the working items that have a route. What the rule of its day decided stays.
        (d,) = rows("decision")
        self.assertEqual((d["loop_base_found"], d["loop_base_items"], d["loop_lost"], d["bar_reached"]), (1, 2, 0, "false"))
        # A record already read by the measure is left as it is.
        again = {}
        convert_record.fill_search_outcome(out, again)
        self.assertEqual(again, {})


class FreshReadings(SearchOutcome):
    """An old check converted WITH fresh readings: each model version served again and its check's calls
    sent as the measure sends them (convert_record.py --gather, then --fresh). The ids stay, and the rows
    hold what a check made today would hold: every try, its listings, and today's routes."""

    def fresh(self):
        # A call as Measure stores it (measure_search.call_event): a tool_call event of its question and try.
        call = lambda q, mode, ids: {"kind": "tool_call", "qid": q, "sample": 1, "tool": "get_context",  # noqa: E731
                                     "retrieval_mode": "lexical" if mode else None, "rankedSummary": {"entityIds": ids},
                                     "scopes": [{"source": "s"}] if not mode else [],
                                     "search_targets": [{"target_type": "dimension", "search_text": "region"}] if mode else []}
        req = lambda mode: {"search_targets": [{"target_type": "dimension", "search_text": "region"}] if mode else [],  # noqa: E731
                            "scopes": [{"environment": "e", "package": "p", **({} if mode else {"source": "s"})}]}
        tries = lambda q, *calls: ({"tries": [{"run": "q-1a", "calls": [req(m) for m, _ in calls]}]},  # noqa: E731
                                   {"tries": [{"run": "q-1a", "calls": [call(q, m, ids) for m, ids in calls]}]})
        items = []
        for q, calls in (("a", [(True, [self.TOTAL])]), ("b", [(True, [self.TOTAL]), (False, [self.REGION])]), ("c", [(True, [])])):
            request, event = tries(q, *calls)
            items.append({"qid": q, "request": request, "event": event, "latency_s": 0.1, "error": None})
        routes = [{"qid": "a", "golden_sha": "", "state": "reproduces", "missing": [], "routes": [
                       {"query": "run: s", "source": "s", "fields": ["total"], "needs": [self.TOTAL], "state": "reproduces",
                        "origin": "golden_agent"}]},
                  {"qid": "b", "golden_sha": "", "state": "reproduces", "missing": [], "routes": [
                       {"query": "run: s", "source": "s", "fields": ["region"], "needs": [self.REGION], "state": "reproduces",
                        "origin": "golden_agent"}]},
                  # A right answer gave the question a route since: it has a search outcome now.
                  {"qid": "c", "golden_sha": "", "state": "", "missing": [{"term": "family", "lacks": "definition"}], "routes": [
                       {"query": "run: s -> x", "source": "s", "fields": ["city"], "needs": ["dimension:s:city"],
                        "state": "runs", "origin": "answer", "from": "q-1a", "attested_by": "judges"}]}]
        return {"c0ffee": {"content_hash": "c0ffee", "items": items, "routes": routes}}

    def tables(self):
        P = pathlib.Path
        out = super().tables()
        out[P("subject/a.csv")] = ("subject", [{"subject_id": "sb-1", "content_hash": "c0ffee"}])
        out[P("scorecard/a.csv")][1][0]["subject_id"] = "sb-1"
        for r in out[P("route/a.csv")][1]:
            r.update(content_hash="c0ffee", subject_id="sb-1", workload_id="wl-1", target="t")
        out[P("tool_call/a.csv")] = ("tool_call", [{"run_id": "ms-1", "qid": q, "attempt": 1, "seq": 1} for q in "abc"]
                                     + [{"run_id": "q-1a", "qid": "a", "attempt": 1, "seq": 1}])
        return out

    def test_a_check_converted_with_fresh_readings_holds_what_a_check_made_today_would(self):
        out, new = self.tables(), {}
        convert_record.fill_search_outcome(out, new, self.fresh())
        rows = lambda t: [r for _, (tt, rs) in [*out.items(), *new.items()] if tt == t for r in rs]  # noqa: E731
        self.assertEqual([(t["qid"], t["try_n"], t["run"], t["search_outcome"], t["searches"], t["listings"], t["converted"])
                          for t in rows("search_try")],
                         [("a", 1, "q-1a", "first_search", 1, 0, False), ("b", 1, "q-1a", "listing", 1, 1, False),
                          ("c", 1, "q-1a", "never", 1, 0, False)])
        self.assertEqual([(v["qid"], v["status"]) for v in rows("verdict")],
                         [("a", "first_search"), ("b", "listing"), ("c", "never")])
        (card,) = rows("scorecard")
        self.assertEqual((card["scorecard_id"], card["first_search"], card["listing"], card["never"], card["no_route"]),
                         ("sc-1", 1, 1, 1, 0))
        # The check's calls are stored as sent, one row a call, in place of the one merged request's.
        calls = [(c["qid"], c["attempt"], c["seq"], c["mode"]) for c in rows("tool_call") if c["run_id"] == "ms-1"]
        self.assertEqual(calls, [("a", 1, 1, "ranked"), ("b", 1, 1, "ranked"), ("b", 1, 2, "listing"), ("c", 1, 1, "ranked")])
        self.assertEqual(len([c for c in rows("tool_call") if c["run_id"] == "q-1a"]), 1)   # an answer run's stay
        # The Routes value keeps its id and holds today's routes for that model version.
        self.assertEqual([(r["routes_id"], r["qid"], r["origin"], r["state"], r["attested_by"]) for r in rows("route")],
                         [("rt-1", "a", "golden_agent", "reproduces", ""), ("rt-1", "b", "golden_agent", "reproduces", ""),
                          ("rt-1", "c", "answer", "runs", "judges")])
        item = next(i for i in rows("measurement_item") if i["qid"] == "b")
        self.assertEqual(len(json.loads(item["request_json"])["tries"][0]["calls"]), 2)

    def test_gather_sends_each_call_the_answerers_made_and_keeps_the_set_s_routes_for_the_version(self):
        from boxes import fixtures
        with tempfile.TemporaryDirectory() as t:
            root = pathlib.Path(t)
            set_dir = fixtures.write_set(root)
            (set_dir / "routes.jsonl").write_text(json.dumps({
                "qid": "found", "model": "c0ffee", "goldenSha": "", "state": "reproduces", "missing": [],
                "routes": [{"query": "run: x", "reading": 0, "source": "s", "fields": ["total_sales"],
                            "needs": [fixtures.SALES], "state": "reproduces", "note": ""}]}) + "\n")
            run = root / "q-1a"
            run.mkdir()
            # The answerer searched, then listed the source: both calls are sent again, as they were.
            (run / "events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in [
                {"kind": "attempt", "qid": "found", "sample": 0},
                {"kind": "tool_call", "qid": "found", "sample": 0, "tool": "get_context",
                 "search_targets": [{"target_type": "measure", "search_text": "revenue"}], "scopes": [{"environment": "e", "package": "p"}]},
                {"kind": "tool_call", "qid": "found", "sample": 0, "tool": "get_context", "search_targets": [],
                 "scopes": [{"environment": "e", "package": "p", "source": "s"}]}]))
            sent = []

            def send(args):
                sent.append(args)
                return fixtures.response(fixtures.SALES, text="revenue")
            got = convert_record.gather_fresh(set_dir, [run], "http://p", "http://m/mcp", "e", "p", "", root / "fresh",
                                              send=send, content_hash="c0ffee")
            self.assertEqual(got["file"], root / "fresh" / "c0ffee.json")
            fresh = convert_record.read_fresh(root / "fresh")
            item = next(i for i in fresh["c0ffee"]["items"] if i["qid"] == "found")
            self.assertEqual([len(c.get("search_targets") or []) for c in item["request"]["tries"][0]["calls"]], [1, 0])
            self.assertEqual(item["request"]["tries"][0]["run"], "q-1a")
            self.assertEqual([r["qid"] for r in fresh["c0ffee"]["routes"]], ["found"])
            # A version the set has no routes for writes nothing: its checks could not be scored.
            with self.assertRaises(SystemExit) as e:
                convert_record.gather_fresh(set_dir, [run], "http://p", "http://m/mcp", "e", "p", "", root / "fresh",
                                            send=send, content_hash="another")
            self.assertIn("the set has no routes for the served model version", str(e.exception))
            self.assertEqual(sorted(f.name for f in (root / "fresh").iterdir()), ["c0ffee.json"])

    def test_a_model_version_with_no_fresh_reading_is_converted_as_before(self):
        out, new = self.tables(), {}
        convert_record.fill_search_outcome(out, new, {"another": {"items": [], "routes": []}})
        rows = lambda t: [r for _, (tt, rs) in [*out.items(), *new.items()] if tt == t for r in rs]  # noqa: E731
        self.assertEqual({t["converted"] for t in rows("search_try")}, {True})


class ConvertSet(unittest.TestCase):
    def test_only_a_stamp_that_changed_is_written_again(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        moved = json.dumps({"qid": "a", "goldenSha": "old"})
        kept = '{"qid":"b","goldenSha":"other"}'
        (d / "cases.jsonl").write_text(moved + "\n" + kept + "\n")
        said = convert_record.convert_set(d, {"old": "new"}, "", False)
        self.assertEqual(said, ["cases.jsonl: 1 stamp(s) pointed at the new hashes"])
        self.assertEqual((d / "cases.jsonl").read_text().splitlines(),
                         [json.dumps({"qid": "a", "goldenSha": "new"}), kept])


class NearMatch(unittest.TestCase):
    def test_a_near_match_is_wrong_and_its_reason_may_name_another_tag(self):
        import convert_record as cr
        self.assertEqual(cr.near_match_tag("Off by a rounding step from the golden"), "outside_tolerance")
        self.assertEqual(cr.near_match_tag("It summed every status, the cancelled orders included"),
                         "another_population")
        self.assertEqual(cr.near_match_tag("It reported net sales instead of gross"), "another_definition")
        self.assertEqual(cr.near_match_tag("Right figure, but it did not state the assumption"), "statement_left_out")
        run = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, run, True)
        (run / "artifacts" / "q1").mkdir(parents=True)
        (run / "artifacts" / "q1" / "judge.md").write_text(
            'thinking\n{"why": "It filtered out the cancelled orders.", "verdict": "near_match", "confidence": 8}')
        (run / "events.jsonl").write_text(json.dumps({"kind": "score", "qid": "q1", "verdict": "near_match",
                                                      "reason": "close"}) + "\n")
        cr.convert_run(run, dry=False)
        from boxes import score_answer
        v = score_answer.parse_verdict((run / "artifacts" / "q1" / "judge.md").read_text())
        self.assertEqual((v["verdict"], v["wrong_tag"]), ("no_match", "another_population"))
        (e,) = [json.loads(x) for x in (run / "events.jsonl").read_text().splitlines()]
        self.assertEqual((e["verdict"], e["wrong_tag"]), ("no_match", "outside_tolerance"))
        d = cr.from_near_match({"verdict": "near_match", "status": "near", "outcome": "near", "reason": "close"})
        self.assertEqual((d["verdict"], d["status"], d["outcome"], d["try_outcome"], d["wrong_tag"]),
                         ("no_match", "fail", "fail", "wrong", "outside_tolerance"))

    def test_an_old_search_finding_s_cause_is_one_of_the_list(self):
        import convert_record as cr
        from boxes import diagnose_rules
        for old, new in cr.OLD_SEARCH_CAUSES.items():
            self.assertIn(new, diagnose_rules.SEARCH_CAUSES, old)
            got = cr.convert_row("finding", {"instrument": "search", "cause": old}, {})
            self.assertEqual(got["cause"], new)
        # A cause of the list, and another instrument's finding, are left as they are.
        self.assertEqual(cr.convert_row("finding", {"instrument": "search", "cause": "never_asked"}, {})["cause"],
                         "never_asked")
        self.assertEqual(cr.convert_row("finding", {"instrument": "answer", "cause": "not returned"}, {})["cause"],
                         "not returned")

    def test_an_old_override_gets_its_try_outcome_and_an_old_candidate_no_kind(self):
        import convert_record as cr
        ctx = {"unsure": {}, "diffs": {}}
        o = cr.convert_row("answer_override", {"run_id": "r", "qid": "q", "attempt": "0", "outcome": "pass"}, ctx)
        self.assertEqual((o["outcome"], o["try_outcome"], o["wrong_tag"]), ("pass", "right", ""))
        o = cr.convert_row("answer_override", {"run_id": "r", "qid": "q", "attempt": "0", "outcome": "fail"}, ctx)
        self.assertEqual((o["try_outcome"], o["wrong_tag"]), ("wrong", ""))
        # One a person stated is kept as stated.
        o = cr.convert_row("answer_override", {"outcome": "pass", "try_outcome": "right_other_route"}, ctx)
        self.assertEqual(o["try_outcome"], "right_other_route")
        # A verdict stored before a try had an outcome gets one from the judge's verdict.
        for verdict, counts, want in (("match", "true", "right"), ("no_match", "true", "wrong"),
                                      ("needs_human", "true", ""), ("match", "false", "")):
            v = {"instrument": "answer", "judge_verdict": verdict, "counts": counts, "detail_json": "{}"}
            cr.fill_verdict(v)
            self.assertEqual(v["try_outcome"], want, (verdict, counts))
        c = cr.convert_row("candidate", {"candidate_id": "c1", "kind": "quality", "title": "t"}, ctx)
        self.assertFalse(c.get("edit_kind") or c.get("attested_source"))
        self.assertIn("edit_kind", record.columns("candidate"))
        # The overfit note of an old run was printed and never stored: both columns stay empty.
        self.assertFalse(c.get("overfit") or c.get("overfit_siblings") or c.get("overfit_why"))
        self.assertIn("overfit_why", record.columns("candidate"))
        self.assertIn("overfit", record.columns("candidate"))
        self.assertIn("overfit_siblings", record.columns("candidate"))


if __name__ == "__main__":
    unittest.main()


class ConvertSimulation(unittest.TestCase):
    def test_an_old_simulation_takes_its_replays_start_else_its_runs(self):
        """Two simulations of one run were both "newest" when each read its run's start: an old row takes the start
        of the replay it was simulated against, and its run's start only when that replay is not stored."""
        ctx = {"started": {"l-2": "2026-12-13T04:12:55+00:00"}, "wf_started": {"w1": "2026-12-13T04:08:35+00:00"}}
        for table in ("option", "domain_result"):
            got = convert_record.convert_row(table, {"run_id": "l-2", "workflow_run_id": "w1"}, ctx)
            self.assertEqual(got["simulated_at"], "2026-12-13T04:12:55+00:00")
            got = convert_record.convert_row(table, {"run_id": "l-9", "workflow_run_id": "w1"}, ctx)
            self.assertEqual(got["simulated_at"], "2026-12-13T04:08:35+00:00")
            kept = convert_record.convert_row(table, {"run_id": "l-2", "simulated_at": "2026-12-14T00:00:00+00:00"}, ctx)
            self.assertEqual(kept["simulated_at"], "2026-12-14T00:00:00+00:00")
