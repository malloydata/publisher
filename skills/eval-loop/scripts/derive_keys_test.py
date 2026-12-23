#!/usr/bin/env python3
"""Tests for derive_keys.py: a derived golden has the shape verify_goldens checks."""
import json
import contextlib
import io
import pathlib
import sys
import tempfile
import types
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import derive_keys  # noqa: E402

C = {"question": "who has the most wins?", "asks": 2}


class Conventions(unittest.TestCase):
    def test_the_deriver_is_told_what_the_business_said_a_word_means(self):
        with tempfile.TemporaryDirectory() as t:
            d = pathlib.Path(t)
            (d / "set.json").write_text(json.dumps({"conventions": [
                {"id": "summer", "term": "summer", "means": "25 May to 15 September", "questions": ["q-summer"]}]}))
            (d / "candidates.jsonl").write_text(json.dumps({"question": "what were summer sales?"}) + "\n")
            asked = []

            def spawn(prompt, **kw):
                asked.append(prompt)
                return types.SimpleNamespace(text="{}", cost_usd=0.1, cost_estimated_usd=0)
            with mock.patch.object(derive_keys.agent_harness, "spawn_agent", spawn), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                derive_keys.main(["--candidates", str(d / "candidates.jsonl"), "--set", t, "--source", "s"])
        self.assertIn("25 May to 15 September", asked[0])
        self.assertIn('"convention": "<id>"', asked[0])
        self.assertNotIn("q-summer", asked[0])

    def test_a_set_with_no_convention_adds_nothing(self):
        with tempfile.TemporaryDirectory() as t:
            self.assertEqual(derive_keys.conventions_text(pathlib.Path(t)), "")


class ToCase(unittest.TestCase):
    def test_a_scalar_key_keeps_its_column_and_stays_provisional(self):
        g = {"kind": "scalar", "value": {"wins": 91}, "canonicalQuery": "run: t -> {}", "status": "verified"}
        case, outcome = derive_keys.to_case(C, {"golden": g}, "logs")
        self.assertEqual(outcome, "key")
        self.assertEqual(case["golden"]["value"], {"wins": 91})
        self.assertEqual(case["golden"]["status"], "provisional")
        self.assertEqual(case["weight"], 2)

    def test_a_kind_that_is_not_scalar_or_rows_is_not_a_key(self):
        g = {"kind": "number", "value": {"n": 8}, "canonicalQuery": "run: t -> {}"}
        case, outcome = derive_keys.to_case(C, {"golden": g}, "logs")
        self.assertEqual(outcome, "failed")
        self.assertNotIn("golden", case)

    def test_a_bare_scalar_value_is_not_a_key(self):
        # verify_goldens cannot check a value that names no column, so it
        # would stay provisional forever and score nothing.
        g = {"kind": "scalar", "value": 113, "canonicalQuery": "run: t -> {}"}
        case, outcome = derive_keys.to_case(C, {"golden": g}, "logs")
        self.assertEqual(outcome, "failed")
        self.assertNotIn("golden", case)

    def test_a_gap_confirmed_twice_is_a_scored_refusal(self):
        got = {"not_answerable": "the data ends in 2017", "missing": "the 2019 season",
               "covered": "seasons 1950 to 2017",
               "evidence": [{"query": "run: r -> { aggregate: lo is min(season), hi is max(season) }",
                             "result": "1950, 2017"},
                            {"query": "run: r -> { where: season = 2019; aggregate: n is count() }",
                             "result": "0"}]}
        case, outcome = derive_keys.to_case({"question": "how many races were held in 2019?"}, got, "logs")
        self.assertEqual(outcome, "refusal_key")
        g = case["golden"]
        self.assertEqual((g["kind"], g["status"]), ("unanswerable", "provisional"))
        self.assertIn("does not hold the 2019 season (it holds seasons 1950 to 2017)", g["rubric"]["notes"])
        self.assertIn("Wrong if it gives a figure", g["rubric"]["notes"])
        self.assertEqual(g["authority"], "data")
        self.assertEqual(len(g["evidence"]), 2)

    def test_a_gap_seen_once_is_only_counted(self):
        one = {"query": "run: r -> { where: season = 2019; aggregate: n is count() }", "result": "0"}
        for got in ({"not_answerable": "x", "missing": "2019", "evidence": [one]},
                    {"not_answerable": "x", "missing": "2019", "evidence": [one, dict(one)]},
                    {"not_answerable": "x", "evidence": [one, {"query": "run: other", "result": ""}]},
                    {"not_answerable": "x"}):
            case, outcome = derive_keys.to_case({"question": "q"}, got, "logs")
            self.assertEqual(outcome, "not_answerable")
            self.assertNotIn("golden", case)

    def test_a_golden_that_names_a_definition_never_rests_on_the_data(self):
        for source, authority in (("model", "model_definition"), ("attested", "business_definition"), ("nobody", "data")):
            g = {"kind": "scalar", "value": {"wins": 91}, "authority": "data", "definitions": [{"term": "win", "source": source}]}
            self.assertEqual(derive_keys.to_case(C, {"golden": g}, "logs")[0]["golden"]["authority"], authority)

    def test_the_prompt_asks_for_one_query(self):
        self.assertNotIn("verifyQuery", derive_keys.PROMPT)
        # One hop to the rules, not a SKILL.md section that only points on.
        p = derive_keys.PROMPT.format(question="?")
        self.assertIn(f"Follow {derive_keys.agent_harness.SKILLS_DIR}/eval-import/reference/deriving-a-golden.md", p)
        self.assertIn('{{"wins": 91}}', derive_keys.PROMPT)

    def test_a_new_case_is_selected_and_split_by_its_qid(self):
        from boxes import collect_rules
        case, _ = derive_keys.to_case(C, None, "logs", set_size=150)
        self.assertEqual(case["state"], "selected")
        self.assertEqual(case["qid"], collect_rules.question_id(C["question"]))
        self.assertEqual(case["split"], collect_rules.split_for(case["qid"], 150))
        self.assertEqual((case["tags"], case["family"]), (["from_logs"], case["qid"]))
        # Under 100 questions with one group, it stays one group.
        self.assertEqual(derive_keys.to_case(C, None, "logs", set_size=40)[0]["split"], "dev")


class GrownSet(unittest.TestCase):
    """A set that sample-logs grows passes its own audit. Before the split rule
    had one home, derive_keys split new cases 60/20/20 whatever the set's
    size, so a small set grew a test group under 100 (a gap), its working
    share fell outside every band (a gap), and its new cases had no patterns
    or family (gaps)."""

    def grow(self, have: list[dict], questions: list[str]) -> list[dict]:
        import tempfile
        from unittest import mock
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in have))
        (tmp / "candidates.jsonl").write_text("".join(json.dumps({"question": q, "asks": 1}) + "\n"
                                                      for q in questions))
        def reply(prompt, **_):
            q = prompt.split("Question: ", 1)[1].split("\n", 1)[0]
            key = {"golden": {"kind": "scalar", "value": {"n": 1}, "canonicalQuery": f"run: t -> {{ where: q = '{q}' }}",
                              "verification": {"verifyQuery": "run: t -> m"}},
                   "expectedEntities": {"required": ["measure:t:n"]}}
            return type("R", (), {"text": json.dumps(key), "cost_usd": 0.1})()
        with mock.patch.object(derive_keys.agent_harness, "spawn_agent", reply), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            rc = derive_keys.main(["--candidates", str(tmp / "candidates.jsonl"), "--set", str(tmp),
                                   "--source", "logs", "--target-dir", str(tmp), "--parallel", "1"])
        self.assertEqual(rc, 0)
        new = [json.loads(l) for l in (tmp / "new_cases.jsonl").read_text().splitlines() if l.strip()]
        return have + new

    def test_a_small_one_group_set_grown_from_logs_passes_its_audit(self):
        import set_audit
        have = [{"qid": f"d{i}", "question": f"How many birds were counted in season {2000 + i}?",
                 "split": "dev", "patterns": ["count", "season"], "family": f"f{i}",
                 "golden": {"canonicalQuery": f"run: t -> c{i}"}, "expectedEntities": {"required": ["m:t:c"]}}
                for i in range(12)]
        asked = [f"which feeder had the most {b} sightings" for b in
                 ("cardinal", "blue jay", "chickadee", "finch", "sparrow", "junco", "robin", "wren",
                  "nuthatch", "titmouse", "woodpecker", "dove", "starling", "grackle", "towhee", "siskin",
                  "redpoll", "bunting", "crow", "hawk")]
        grown = self.grow(have, asked)
        self.assertEqual(len(grown), 32)
        cases = [{**c, "key_query": (c.get("golden") or {}).get("canonicalQuery"), "value_key": False}
                 for c in grown]
        r = set_audit.audit(cases)
        self.assertTrue(r["ok"], r["gaps"])
        self.assertEqual(r["counts"], {"dev": 32, "holdout": 0, "test": 0})

    def test_the_same_question_does_not_enter_twice(self):
        have = [{"qid": "log-0123456789", "question": "Which feeder had the most cardinal sightings",
                 "split": "dev"}]
        grown = self.grow(have, ["which feeder had the most  cardinal sightings"])
        self.assertEqual(len(grown), 1)


class TwoReadings(unittest.TestCase):
    """A question whose term nobody defines is scored: its golden holds every reading, and none is picked."""

    def case(self, said):
        return derive_keys.to_case({"question": "who are our best customers?"}, {"two_readings": said}, "logs")

    def test_it_is_a_golden_the_policy_decides(self):
        from boxes import golden_rules
        case, outcome = self.case({"term": "best", "readings": [
            {"reading": "by spend", "value": {"id": 1}, "query": "run: a"}, {"reading": "by orders"}]})
        g = case["golden"]
        self.assertEqual((outcome, g["authority"], g["kind"], g["status"], "value" in g),
                         ("two_readings", "nobody", "criteria", "provisional", False))
        self.assertEqual(g["definitions"], [{"term": "best", "source": "nobody"}])
        self.assertEqual(g["rubric"]["readings"], [{"reading": "by spend", "value": {"id": 1}}, {"reading": "by orders"}])
        self.assertTrue(golden_rules.policy_applies(g, golden_rules.DEFAULT_UNCLEAR_POLICY))

    def test_no_term_or_one_reading_is_no_golden(self):
        for said in (["a", "b"], {"term": "best", "readings": [{"reading": "by spend"}]},
                     {"readings": [{"reading": "a"}, {"reading": "b"}]}):
            case, outcome = self.case(said)
            self.assertEqual((outcome, "golden" in case), ("failed", False))


class TruthMode(unittest.TestCase):
    """With --truth-url the deriver works on <target>-opt's truth model, over
    REST: no Publisher MCP, and one shell command, truth_query.py."""

    def test_the_deriver_holds_only_truth_query_as_a_shell(self):
        tools = derive_keys.truth_tools()
        shells = [t for t in tools if t.startswith("Bash")]
        self.assertEqual(shells, [f"Bash(python3 {derive_keys.TRUTH_QUERY}:*)"])
        self.assertFalse([t for t in tools if t.startswith("mcp__")])

    def test_it_fetches_the_truth_model_and_spawns_with_no_mcp(self):
        import json
        import os
        import tempfile
        from unittest import mock
        import publisher_rest
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "candidates.jsonl").write_text(json.dumps({"question": "how many races?", "asks": 3}) + "\n")
        served = {"api/v0/environments/demo/packages/t-opt/models": [{"path": "truth/truth.malloy"},
                                                                     {"path": "history.malloy"}],
                  "api/v0/environments/demo/packages/t-opt/models/truth%2Ftruth.malloy":
                      {"sourceText": "source: races is x.table('r')"}}
        spawned = []

        def spawn(prompt, **kw):
            spawned.append(kw)
            r = mock.Mock(cost_estimated_usd=0.0)
            r.text = json.dumps({"two_readings": ["a", "b"]})
            r.cost_usd = 0.4213
            return r
        env = {k: v for k, v in os.environ.items() if not k.startswith("EVAL_TRUTH_")}
        with mock.patch.object(publisher_rest, "get_json", lambda base, path: served[path]), \
                mock.patch.object(derive_keys.agent_harness, "spawn_agent", spawn), \
                mock.patch.dict(os.environ, env, clear=True):
            rc = derive_keys.main(["--candidates", str(tmp / "candidates.jsonl"), "--set", str(tmp),
                                   "--source", "logs", "--truth-url", "https://data.example",
                                   "--truth-environment", "demo", "--truth-package", "t-opt",
                                   "--truth-model", "truth/truth.malloy", "--parallel", "1"])
            self.assertEqual(os.environ["EVAL_TRUTH_PACKAGE"], "t-opt")
        self.assertEqual(rc, 0)
        self.assertEqual((tmp / "truth-model" / "truth" / "truth.malloy").read_text(),
                         "source: races is x.table('r')")
        self.assertFalse((tmp / "truth-model" / "history.malloy").exists())
        self.assertIsNone(spawned[0]["mcp_url"])
        self.assertEqual(spawned[0]["cwd"], tmp / "truth-model")
        # The deriver's files only (agent_harness.ROLE_FILES): before, the
        # eval-import skill pulled in eval-loop and eval-answer whole.
        self.assertEqual((list(spawned[0]["skills"]), spawned[0]["files"]),
                         ([], derive_keys.agent_harness.role_files("deriver")))
        # What each derivation cost travels with its case.
        (case,) = [json.loads(l) for l in (tmp / "new_cases.jsonl").read_text().splitlines()]
        self.assertEqual(case["deriveCostUsd"], 0.4213)

    def test_a_pinned_version_is_read_for_the_model_and_every_query(self):
        """`-opt`'s latest can be a version without the truth model (a version
        whose index failed is never made latest), so the pinned one is read."""
        import json
        import os
        import tempfile
        from unittest import mock
        import publisher_rest
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "candidates.jsonl").write_text(json.dumps({"question": "how many races?"}) + "\n")
        base = "api/v0/environments/demo/packages/t-opt/models"
        served = {f"{base}?versionId=0.1.2": [{"path": "truth/truth.malloy"}],
                  f"{base}/truth%2Ftruth.malloy?versionId=0.1.2": {"sourceText": "source: r is x.table('r')"}}
        paths = []

        def get_json(b, path):
            paths.append(path)
            return served[path]

        def spawn(prompt, **kw):
            r = mock.Mock(cost_estimated_usd=0.0)
            r.text = json.dumps({"two_readings": ["a", "b"]})
            r.cost_usd = None
            return r
        env = {k: v for k, v in os.environ.items() if not k.startswith("EVAL_TRUTH_")}
        with mock.patch.object(publisher_rest, "get_json", get_json), \
                mock.patch.object(derive_keys.agent_harness, "spawn_agent", spawn), \
                mock.patch.dict(os.environ, env, clear=True):
            rc = derive_keys.main(["--candidates", str(tmp / "candidates.jsonl"), "--set", str(tmp),
                                   "--source", "logs", "--truth-url", "https://data.example",
                                   "--truth-environment", "demo", "--truth-package", "t-opt",
                                   "--truth-model", "truth/truth.malloy", "--truth-version", "0.1.2",
                                   "--parallel", "1"])
            # truth_query.py, the deriver's only shell, reads the same version.
            self.assertEqual(os.environ["EVAL_TRUTH_VERSION"], "0.1.2")
        self.assertEqual(rc, 0)
        self.assertTrue(all(p.endswith("?versionId=0.1.2") for p in paths), paths)

    def test_a_version_without_the_truth_model_says_which_to_pin(self):
        import io
        import tempfile
        import urllib.error
        from unittest import mock
        import publisher_rest
        tmp = pathlib.Path(tempfile.mkdtemp())

        def get_json(b, path):
            if path.endswith("/models"):
                return [{"path": "truth/truth.malloy"}, {"path": "history.malloy"}]
            raise urllib.error.HTTPError(path, 404, "nf", {}, io.BytesIO(
                b'{"code":404,"message":"truth/truth.malloy does not exist"}'))
        a = mock.Mock(truth_url="https://d", truth_environment="demo", truth_package="t-opt",
                      truth_model="truth/truth.malloy", truth_version=None)
        with mock.patch.object(publisher_rest, "get_json", get_json), \
                self.assertRaises(SystemExit) as e:
            derive_keys.fetch_truth(a, tmp)
        msg = str(e.exception)
        self.assertIn("its latest version", msg)
        self.assertIn("does not exist", msg)
        self.assertIn("under [truth] in the set's eval.toml", msg)

    def test_record_passes_the_eval_toml_version_to_the_deriver(self):
        import json
        import tempfile
        import record
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "eval.toml").write_text('[model]\nenvironment = "box"\npackage = "t"\n'
                                     '[truth]\nenvironment = "demo"\npublisher = "https://d"\n'
                                     'version = "0.1.2"\n')
        (d / "set.json").write_text(json.dumps({"truthPackage": "t-opt", "truthModel": "truth/truth.malloy"}))
        flags = record.truth_flags(d)
        self.assertEqual(flags[flags.index("--truth-version") + 1], "0.1.2")


class TruthQuery(unittest.TestCase):
    def test_it_needs_its_environment(self):
        import os
        from unittest import mock
        import truth_query
        env = {k: v for k, v in os.environ.items() if not k.startswith("EVAL_TRUTH_")}
        with mock.patch.dict(os.environ, env, clear=True):
            self.assertEqual(truth_query.main(["run: t -> {}"]), 2)

    def test_it_runs_one_query_where_the_environment_says(self):
        import io
        import os
        from contextlib import redirect_stdout
        from unittest import mock
        import truth_query
        got = []

        def q(url, env, pkg, model, malloy, version=None):
            got.append((url, env, pkg, model, malloy, version))
            return [{"n": i} for i in range(250)], None
        env = {"EVAL_TRUTH_URL": "u", "EVAL_TRUTH_ENVIRONMENT": "demo", "EVAL_TRUTH_PACKAGE": "t-opt",
               "EVAL_TRUTH_MODEL": "truth/truth.malloy"}
        out = io.StringIO()
        with mock.patch.dict(os.environ, env), mock.patch.object(truth_query, "try_query", q), redirect_stdout(out):
            self.assertEqual(truth_query.main(["run: t -> {}"]), 0)
        self.assertEqual(got, [("u", "demo", "t-opt", "truth/truth.malloy", "run: t -> {}", None)])
        self.assertEqual(len(json.loads(out.getvalue().splitlines()[0])), truth_query.MAX_ROWS)
        self.assertIn("250 rows", out.getvalue())




class JsonAndCost(unittest.TestCase):
    """A truth model with no dimension for a JSON column the target parses
    fails every derivation that needs it, each one a model call."""

    def test_unparsed_json_names_what_the_truth_model_lacks(self):
        target = ["dimension: c is json_value!(payload, '$.geo.country')\nselect to_json_string(attrs)"]
        self.assertEqual(derive_keys.unparsed_json(target, ["source: t is x.table('e')"]), ["attrs", "payload"])
        self.assertEqual(derive_keys.unparsed_json(
            target, ["dimension: c is json_value!(payload, '$.geo.country')\n"
                     "dimension: a is to_json_string!(attrs)"]), [])

    def run_main(self, truth_text, *extra):
        import json
        import os
        import tempfile
        from unittest import mock
        import publisher_rest
        tmp = pathlib.Path(tempfile.mkdtemp())
        (tmp / "model").mkdir()
        (tmp / "model" / "m.malloy").write_text("dimension: c is json_value!(payload, '$.c')")
        (tmp / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nrepo = "model"\n')
        (tmp / "candidates.jsonl").write_text(json.dumps({"question": "q?"}) + "\n")
        base = "api/v0/environments/demo/packages/t-opt/models"
        served = {base: [{"path": "truth.malloy"}], f"{base}/truth.malloy": {"sourceText": truth_text}}

        def spawn(prompt, **kw):
            r = mock.Mock(cost_estimated_usd=0.0)
            r.text = json.dumps({"two_readings": ["a", "b"]})
            r.cost_usd = 0.25
            return r
        env = {k: v for k, v in os.environ.items() if not k.startswith("EVAL_TRUTH_")}
        err = io.StringIO()
        with mock.patch.object(publisher_rest, "get_json", lambda b, p: served[p]), \
                mock.patch.object(derive_keys.agent_harness, "spawn_agent", spawn), \
                mock.patch.dict(os.environ, env, clear=True), contextlib.redirect_stderr(err), \
                contextlib.redirect_stdout(io.StringIO()) as out:
            rc = derive_keys.main(["--candidates", str(tmp / "candidates.jsonl"), "--set", str(tmp),
                                   "--source", "logs", "--truth-url", "https://d", "--truth-environment",
                                   "demo", "--truth-package", "t-opt", "--parallel", "1", *extra])
        return rc, out.getvalue(), err.getvalue()

    def test_derivation_is_refused_up_front_with_the_fix(self):
        with self.assertRaises(SystemExit) as e:
            self.run_main("source: t is x.table('e')")
        self.assertIn("payload", str(e.exception))
        self.assertIn("Fix: add a JSON-path dimension", str(e.exception))
        rc, _, _ = self.run_main("source: t is x.table('e')", "--allow-unparsed-json")
        self.assertEqual(rc, 0)

    def test_each_question_and_the_run_print_their_cost(self):
        rc, out, err = self.run_main("dimension: c is json_value!(payload, '$.c')")
        self.assertEqual(rc, 0)
        self.assertIn("$0.25", out)
        self.assertIn('"cost_usd": 0.25', out)
        self.assertIn("derived 1 question(s): $0.25 in all", err)

if __name__ == "__main__":
    unittest.main()
