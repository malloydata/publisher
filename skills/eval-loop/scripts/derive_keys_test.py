#!/usr/bin/env python3
"""Tests for derive_keys.py: a derived golden has the shape verify_goldens checks."""
import json
import contextlib
import io
import os
import pathlib
import sys
import tempfile
import time
import types
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import derive_keys  # noqa: E402
import golden_routes  # noqa: E402
import ledger  # noqa: E402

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

    def test_the_deriver_of_a_new_question_is_told_its_givens_and_what_was_asked_before(self):
        line = {"question": "and last year?", "givens": {"ORG": "acme"}, "context": {"priorQuestions": ["how many birds?"]}}
        with tempfile.TemporaryDirectory() as t:
            d = pathlib.Path(t)
            (d / "candidates.jsonl").write_text(json.dumps(line) + "\n")
            asked = []

            def spawn(prompt, **kw):
                asked.append(prompt)
                return types.SimpleNamespace(text="{}", cost_usd=0.1, cost_estimated_usd=0)
            with mock.patch.object(derive_keys.agent_harness, "spawn_agent", spawn), \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                derive_keys.main(["--candidates", str(d / "candidates.jsonl"), "--set", t, "--source", "s"])
            (case,) = [json.loads(x) for x in (d / "new_cases.jsonl").read_text().splitlines()]
        self.assertIn("how many birds?", asked[0])
        self.assertIn('"ORG": "acme"', asked[0])
        # The question keeps both, so the agent that checks its golden is told the same.
        self.assertEqual((case["givens"], case["context"]), (line["givens"], line["context"]))

    def test_the_writer_is_given_the_model_and_what_it_reads_and_no_other_file(self):
        with tempfile.TemporaryDirectory() as t:
            pkg, logs = pathlib.Path(t).resolve() / "pkg", pathlib.Path(t).resolve() / "logs"
            for name, body in {
                    "m.malloy": "source: s is duckdb.table('data/birds.csv') extend { join_one: f is t }\n",
                    "sub/n.malloy": 'source: t is duckdb.table("data/part-*.parquet")\n',
                    "data/birds.csv": "n\n1\n", "data/part-1.parquet": "p", "data/other.csv": "n\n2\n",
                    "tests/questions.json": '["how many birds?"]', "notes.md": "how many birds? 41907",
                    "evals/s/cases.jsonl": "", "evals/s/set.json": "{}", "evals/s/truth.malloy": "source: x is t\n",
                    "evals/s/eval.toml": f'[model]\nrepo = "{pkg}"\n'}.items():
                (pkg / name).parent.mkdir(parents=True, exist_ok=True)
                (pkg / name).write_text(body)
            logs.mkdir()
            (logs / "candidates.jsonl").write_text(json.dumps({"question": "how many birds?"}) + "\n")
            seen = []

            def spawn(prompt, **kw):
                seen.append((kw, {f.relative_to(kw["cwd"]).as_posix() for f in kw["cwd"].rglob("*") if f.is_file()}))
                return types.SimpleNamespace(text="{}", cost_usd=0.1, cost_estimated_usd=0)
            for flags in ([], ["--target-dir", str(pkg)]):
                (logs / "new_cases.jsonl").unlink(missing_ok=True)
                with mock.patch.object(derive_keys.agent_harness, "spawn_agent", spawn), \
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    derive_keys.main(["--candidates", str(logs / "candidates.jsonl"), "--set", str(pkg / "evals" / "s"),
                                      "--source", "s", "--mcp-url", "http://127.0.0.1:9/mcp", *flags])
        self.assertEqual(len(seen), 2)
        for kw, files in seen:
            self.assertEqual(files, {"m.malloy", "sub/n.malloy", "data/birds.csv", "data/part-1.parquet"})
            self.assertEqual(kw["builtins"], ("Read", "Grep", "Glob"))
            for rule in ("Bash", "mcp__publisher__get_skill", f"Read(/{pkg}/**)", f"Read(/{logs}/new_cases.jsonl)"):
                self.assertIn(rule, kw["blocked"])
            self.assertFalse(kw["cwd"].exists(), "the copy is removed")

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
        rows = [{"last": 2017, "x": None}]
        ev = [{"query": "run: a", "result": rows}, {"query": "run: b", "result": "no rows"}]
        self.assertEqual([e["result"] for e in derive_keys.refusal_golden({"missing": "2019", "evidence": ev})["evidence"]],
                         [json.dumps(rows), "no rows"])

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

RAW = "run: raw -> { aggregate: value is count() }"


def held_value(value, **more):
    return {"kind": "rows" if isinstance(value, list) else "scalar", "value": value, "status": "verified",
            "canonicalQuery": RAW, "authority": "data", "mustState": "KEEP", "verifiedBy": "old", **more}


class Rewrite(unittest.TestCase):
    """--rewrite: an existing set's goldens written again by an agent that is not shown them."""
    TOP = [{"bird": "Junco", "n": 9}, {"bird": "Wren", "n": 4}]
    CASES = [
        {"qid": "count", "question": "how many lists?", "split": "dev", "tags": ["t"], "golden": held_value({"value": 7})},
        {"qid": "top", "question": "which birds lead?", "split": "dev", "golden": held_value(TOP)},
        {"qid": "gap", "question": "which families?", "split": "dev",
         "golden": {"kind": "unanswerable", "status": "verified", "authority": "data", "rubric": {"notes": "KEEP"}}},
        {"qid": "secret", "question": "how many sites?", "split": "holdout", "golden": held_value({"value": 31337})}]

    def setUp(self):
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root = pathlib.Path(t.name)
        self.set, self.work = self.root / "set", self.root / "work"
        self.set.mkdir()
        (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy"}))
        (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nport = 1\nmcp_port = 2\n')
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in self.CASES))
        ledger.seal_set(self.set)
        self.calls = []
        self.replies = {
            "how many lists?": self.key({"lists": 7}, "run: lists"),
            "which birds lead?": self.key([{"name": "Wren", "total": 4}], "run: birds"),
            "which families?": {"not_answerable": "no", "missing": "families", "evidence": [
                {"query": "run: a", "result": "1"}, {"query": "run: b", "result": "0 rows"}]},
            "how many sites?": self.key({"sites": 31337}, "run: sites")}
        # By the query's first line: what a last stage renames is not simulated but for the two it is asked of.
        self.rows = {"run: lists": [{"lists": 7}], "run: sites": [{"sites": 31337}],
                     "run: birds": [{"total": 4, "name": "Wren", "x": 1}, {"total": 9, "name": "Junco", "x": 2}]}
        for patch in (
                mock.patch.object(derive_keys.agent_harness, "spawn_agent", self.spawn),
                mock.patch.object(golden_routes, "SEND", self.send),
                mock.patch.object(golden_routes, "MODEL_PATHS", lambda *a: ["m.malloy"]),
                mock.patch.object(golden_routes.publisher_rest, "package_identity",
                                  lambda *a: {"sourceContentSha": "h"}),
                mock.patch.object(derive_keys.publisher_rest, "served_model_files",
                                  lambda *a: ({"m.malloy": "source: birds"}, None))):
            patch.start()
            self.addCleanup(patch.stop)

    @staticmethod
    def key(value, query):
        return {"golden": {"kind": "rows" if isinstance(value, list) else "scalar", "value": value, "canonicalQuery": query,
                           "authority": "model_definition", "definitions": [
                               {"term": "bird", "source": "model", "field": "source:birds"}]}}

    def spawn(self, prompt, **kw):
        self.calls.append((prompt, kw))
        said = next(r for q, r in self.replies.items() if f"Question: {q}" in prompt)
        self.on_call(prompt)
        return types.SimpleNamespace(text=json.dumps(said), cost_usd=0.5, cost_estimated_usd=0)

    def on_call(self, prompt):
        """What happens while an agent works, replaced by a test."""

    def killed(self, *flags, **stops):
        """`rewrite` in a process that dies where `stops` ({module function: (object, name, nth call)}) says."""
        pid = os.fork()
        if pid == 0:
            try:
                for (thing, name), nth in stops["at"].items():
                    real, seen = getattr(thing, name), []

                    def stop(*a, _real=real, _seen=seen, _nth=nth, **k):
                        _seen.append(1)
                        if len(_seen) == _nth:
                            os._exit(77)
                        return _real(*a, **k)
                    setattr(thing, name, stop)
                self.rewrite(*flags)
            finally:
                os._exit(1)
        self.assertEqual(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), 77)

    def open_files(self):
        """Every file outside a held-out folder, as text."""
        return "".join(f.read_text(errors="replace") for f in self.root.rglob("*")
                       if f.is_file() and ledger.SEALED not in f.relative_to(self.root).parts)

    def replies_kept(self):
        return sum("golden" in json.loads(f.read_text()) for f in self.work.rglob("*.json"))

    def send(self, publisher, environment, package, path, query, **kw):
        first, _, tail = query.partition("\n")
        rows = self.rows[first]
        if tail:
            cols = [p.split("` is `") for p in tail.split("select: `")[1].split("` }")[0].split("`;")[0].split("`, `")]
            rows = [{a: r[b.rstrip("`")] for a, b in cols} for r in rows]
            if "order_by: `bird`" in tail:
                rows = sorted(rows, key=lambda r: r["bird"])
        return {"rows": rows, "error": None}

    def rewrite(self, *flags):
        said = io.StringIO()
        with contextlib.redirect_stdout(said), contextlib.redirect_stderr(said):
            rc = derive_keys.main(["--set", str(self.set), "--rewrite", str(self.work), "--parallel", "1", *flags])
        return rc, said.getvalue()

    def files(self):
        return {str(f.relative_to(self.set)): f.read_bytes() for f in sorted(self.set.rglob("*")) if f.is_file()}

    def cases(self):
        return {c["qid"]: c for c in ledger.read_cases(self.set)}

    def test_the_same_value_keeps_the_golden_and_gains_the_new_query(self):
        rc, said = self.rewrite()
        self.assertEqual(rc, 0, said)
        got = self.cases()
        g = got["count"]["golden"]
        self.assertEqual((g["value"], g["canonicalQuery"], g["mustState"], g["status"], g["authority"]),
                         ({"value": 7}, RAW, "KEEP", "provisional", "model_definition"))
        self.assertEqual(g["modelQuery"], "run: lists\n-> { select: `value` is `lists` }")
        self.assertNotIn("verifiedBy", g)
        self.assertEqual((got["count"]["tags"], got["count"]["goldenRevision"]), (["t"], 2))
        # Another order and an extra column are how the query was written: the last stage sets both.
        top = got["top"]["golden"]
        self.assertEqual((top["value"], top["status"]), (self.TOP, "provisional"))
        self.assertEqual(top["modelQuery"], "run: birds\n-> { select: `bird` is `name`, `n` is `total`; order_by: `bird` }")
        gap = got["gap"]["golden"]
        self.assertEqual((gap["rubric"], len(gap["evidence"]), gap["status"]), ({"notes": "KEEP"}, 2, "provisional"))
        self.assertEqual(got["gap"].get("goldenRevision"), None)   # it says what it said

    def test_a_date_written_another_way_is_the_same_value(self):
        day = "2024-01-01T00:00:00.000Z"
        for wrote, gave, sets in (("2024-01-01", day, "cast(`d`::date as string)"),
                                  ("2024-01", day, "substr(cast(`d`::date as string), 1, 7)"),
                                  ("2023-24", 2023, "concat(substr(cast(`d` as string), 1, 4), '-', substr(cast(`d` + 1 as string), 3, 2))")):
            self.assertEqual(derive_keys.as_golden_names("run: q", [{"d": gave}], [{"when": wrote}]),
                             f"run: q\n-> {{ select: `when` is {sets} }}")
        for wrote, gave in (("2024-02", day), ("2022-23", 2023), (4, 5), ("Wren", "Wren, House"), (0.057, 5.7)):
            self.assertIsNone(derive_keys.as_golden_names("run: q", [{"d": gave}], [{"when": wrote}]))

    def test_a_held_out_golden_is_sealed_and_nothing_of_it_is_printed(self):
        self.rows["run: sites"] = [{"sites": 41414}]
        _, said = self.rewrite()
        g = self.cases()["secret"]["golden"]
        self.assertEqual((g["value"], g["status"], g["needsReviewBecause"], g["disagreement"]["modelValue"]),
                         ({"value": 31337}, "needs_review", "disagreed", [{"sites": 41414}]))
        self.assertIn("differs: 1 (1 held out)", said)
        self.assertNotIn("secret", said)
        for text in (said, self.open_files()):
            self.assertNotIn("31337", text)
            self.assertNotIn("41414", text)
        self.assertFalse((self.set / "gold" / "secret.json").exists())
        self.assertTrue((self.set / "held-out" / "gold" / "secret.json").is_file())

    def test_the_writer_is_not_shown_the_golden_and_reads_its_own_folder_only(self):
        self.rewrite()
        for prompt, kw in self.calls:
            for word in ("KEEP", "31337", "Junco", RAW):
                self.assertNotIn(word, prompt)
            self.assertEqual(kw["cwd"].parent, self.work / "model")
            self.assertEqual(kw["builtins"], ("Read", "Grep", "Glob"))
            self.assertIn("Bash", kw["blocked"])
            self.assertFalse({"Read", "Bash"} & set(kw["tools"]))
        self.assertEqual([f.name for f in (self.work / "model").rglob("*.*")], ["m.malloy"])

    def test_it_stops_at_the_limit_keeps_what_is_done_and_goes_on_without_paying_twice(self):
        rc, said = self.rewrite("--max-usd", "2.1")   # each call may take 1.5 and takes 0.5: two start
        self.assertEqual((rc, len(self.calls)), (3, 2))
        self.assertEqual({q: "modelQuery" in c["golden"] for q, c in self.cases().items()},
                         {"count": True, "top": True, "gap": False, "secret": False})
        self.assertIn("not asked: 2 (gap, 1 held out)", said)
        self.assertEqual({kw["max_usd"] for _, kw in self.calls}, {derive_keys.DERIVE_USD})
        rc, _ = self.rewrite("--max-usd", "2.1")   # what the folder's replies cost counts
        self.assertEqual((rc, len(self.calls)), (3, 2))
        rc, _ = self.rewrite("--max-usd", "9")
        self.assertEqual((rc, len(self.calls)), (0, 4))

    def test_a_kill_anywhere_leaves_a_whole_set_and_the_next_run_goes_on(self):
        self.rows["run: sites"] = [{"sites": 41414}]
        for at in ({(ledger, "seal_set"): n} for n in (1, 2, 3, 4)):
            self.one_kill(at)
        for n in range(1, 23):   # before each file it replaces
            self.one_kill({(os, "replace"): n})

    def one_kill(self, at):
        with self.subTest(at=str(at)):
            self.root = pathlib.Path(tempfile.mkdtemp(dir=self.root))
            self.set, self.work = self.root / "set", self.root / "work"
            self.set.mkdir()
            (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy"}))
            (self.set / "eval.toml").write_text('[model]\nenvironment = "e"\npackage = "p"\nport = 1\nmcp_port = 2\n')
            (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in self.CASES))
            ledger.seal_set(self.set)
            self.killed(at=at)
            self.assertEqual(set(self.cases()), {"count", "top", "gap", "secret"})
            for value in ("31337", "41414"):
                self.assertNotIn(value, self.open_files())
            self.assertEqual(self.rewrite()[0], 0)
            got = {q: (c["golden"]["status"], c.get("goldenRevision")) for q, c in self.cases().items()}
            self.assertEqual(got, {"count": ("provisional", 2), "top": ("provisional", 2), "gap": ("provisional", None),
                                   "secret": ("needs_review", None)})

    def test_a_reply_is_kept_the_moment_it_arrives(self):
        # The first question is slow, and the run is killed while its agent still works.
        def slow(prompt):
            if "how many lists?" in prompt:
                until = time.monotonic() + 10
                while self.replies_kept() < 3 and time.monotonic() < until:
                    time.sleep(.01)
                os._exit(77)
        self.on_call = slow
        self.killed("--parallel", "4", at={})
        self.assertEqual(self.replies_kept(), 3)
        self.on_call = lambda prompt: None
        self.calls.clear()
        # Three replies at 0.5, and the call the kill cut off at its limit of 1.5: 3 in all, so 4.4 is not enough.
        self.assertEqual((self.rewrite("--max-usd", "4.4")[0], len(self.calls)), (3, 0))
        self.assertEqual((self.rewrite("--max-usd", "4.5")[0], len(self.calls)), (0, 1))

    def test_a_finished_folder_run_again_changes_nothing(self):
        self.rewrite()
        cases = ledger.read_cases(self.set)
        for c in cases:
            c["golden"].update(status="verified", verifiedBy="agent")
        (self.set / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))
        ledger.seal_set(self.set)
        before, n = self.files(), len(self.calls)
        rc, said = self.rewrite()
        self.assertEqual((rc, len(self.calls), self.files()), (0, n, before))
        self.assertIn("written before: 4", said)

    def test_a_reply_counts_for_the_question_conventions_and_model_it_was_given(self):
        text = (self.set / "cases.jsonl").read_text()

        def reword():
            self.replies["how many lists in 2020?"] = self.replies["how many lists?"]
            (self.set / "cases.jsonl").write_text(text.replace("how many lists?", "how many lists in 2020?"))

        def define():
            (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy", "conventions": [
                {"id": "list", "term": "list", "means": "one visit", "source": {"by": "the owner", "when": "2026-01-01"}}]}))

        def serve():
            patch = mock.patch.object(golden_routes.publisher_rest, "package_identity", lambda *a: {"sourceContentSha": "i"})
            patch.start()
            self.addCleanup(patch.stop)
        self.rewrite("--qid", "count")
        for n, change in enumerate((reword, define, serve), 2):
            with self.subTest(change=change.__name__):
                change()
                self.assertEqual((self.rewrite("--qid", "count")[0], len(self.calls)), (0, n))
                self.assertEqual((self.rewrite("--qid", "count")[0], len(self.calls)), (0, n))

    def test_a_second_copy_is_refused_before_it_pays(self):
        said = []

        def second(prompt):
            self.on_call = lambda prompt: None
            for work in (self.work, self.root / "other"):
                with self.assertRaises(SystemExit) as e:
                    derive_keys.main(["--set", str(self.set), "--rewrite", str(work)])
                said.append(str(e.exception))
        self.on_call = second
        self.assertEqual((self.rewrite()[0], len(self.calls)), (0, 4))
        self.assertEqual(["another --rewrite is at work" in s for s in said], [True, True])

    def test_an_edit_made_to_the_set_meanwhile_is_kept(self):
        f = self.set / "cases.jsonl"

        def edit(prompt):
            if "how many lists?" in prompt:
                f.write_text(f.read_text().replace("which birds lead?", "which two birds lead?").replace('["t"]', '["u"]'))
        self.on_call = edit
        rc, said = self.rewrite()
        got = self.cases()
        self.assertEqual((got["count"]["tags"], got["count"]["golden"]["status"]), (["u"], "provisional"))
        # Its reply is for the question as it was, so its golden is left alone.
        self.assertEqual((rc, got["top"]["question"], got["top"]["golden"]["status"]), (3, "which two birds lead?", "verified"))
        self.assertIn("changed: 1 (top)", said)

    def test_the_set_may_be_the_folder_it_is_run_in(self):
        here = os.getcwd()
        self.addCleanup(os.chdir, here)
        os.chdir(self.set)
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(derive_keys.main(["--set", ".", "--rewrite", str(self.work), "--qid", "count"]), 0)
        self.assertEqual(self.cases()["count"]["golden"]["status"], "provisional")

    def test_only_the_columns_of_the_reply_s_value_are_compared(self):
        # 7 is another column of the same row: it was read as the golden's 7.
        self.rows["run: lists"] = [{"lists": 9, "states": 7}]
        self.assertIn("differs: 1 (count)", self.rewrite("--qid", "count")[1])
        self.assertEqual(self.cases()["count"]["golden"]["disagreement"]["modelValue"], [{"lists": 9, "states": 7}])
        same = derive_keys.as_golden_names
        self.assertIsNone(same("run: q", [{"value": 9, "states": 7}], [{"value": 7}]))   # its own name is that column
        self.assertIsNone(same("run: q", [{"n": 7}], [{"a": 7, "b": 7}]))   # one column is not two
        self.assertIsNone(same("run: q", [{"n": 7}], [{"n": 7}], ["m"]))   # the query gives no such column

    def test_a_damaged_reply_is_refused_before_any_call_and_names_the_file_and_the_fix(self):
        self.rewrite()
        n = len(self.calls)
        for f, named in ((self.work / "replies" / "top.json", True), (self.work / "held-out" / "secret.json", False)):
            whole = f.read_text()
            for damaged in (whole[:20], "[]", "{}"):
                with self.subTest(f=f.name, damaged=damaged):
                    f.write_text(damaged)
                    with self.assertRaises(SystemExit) as e:
                        self.rewrite()
                    said = str(e.exception)
                    self.assertIn(str(f) if named else f"a held-out reply in {f.parent}", said)
                    self.assertNotIn("secret", said)
                    self.assertIn("Fix: ", said)
            f.write_text(whole)
        self.assertEqual(len(self.calls), n)

    def test_a_golden_whose_rows_cannot_be_read_fails_alone_and_names_no_held_out_question(self):
        def read(golden, set_dir, qid):
            if qid == "secret":
                raise derive_keys.golden_rows.GoldenRowsError(f"{qid}: no such file")
            return golden.get("value")
        with mock.patch.object(derive_keys.golden_rows, "key_value", read):
            rc, said = self.rewrite()
        self.assertIn("failed: 1 (1 held out)", said)
        self.assertNotIn("secret", said)
        self.assertEqual(self.cases()["count"]["golden"]["status"], "provisional")

    def test_a_convention_written_as_plain_text_is_refused_before_any_call(self):
        for said, words in ((["a list is one visit"], "conventions[0] is str, expected an object"),
                            ("a list is one visit", "conventions is str, expected a list"),
                            ([{"term": "list"}], "conventions[0] has no id or no meaning")):
            with self.subTest(words=words):
                (self.set / "set.json").write_text(json.dumps({"name": "s", "targetModelPath": "m.malloy", "conventions": said}))
                with self.assertRaises(SystemExit) as e:
                    self.rewrite()
                self.assertIn(words, str(e.exception))
                self.assertIn("Fix: ", str(e.exception))
        self.assertEqual(self.calls, [])

    def test_a_failure_while_it_writes_leaves_the_set_as_it_was(self):
        before = self.files()
        with mock.patch.object(golden_routes, "rewrite_cases", side_effect=OSError("disk full")), \
                self.assertRaises(OSError):
            self.rewrite()
        self.assertEqual(self.files(), before)

    def with_cases(self, *cases):
        """More questions in the set, chosen and split already."""
        f = self.set / "cases.jsonl"
        f.write_text(f.read_text() + "".join(json.dumps(c) + "\n" for c in cases))

    def test_the_writer_is_told_the_question_s_givens_and_what_was_asked_before_it(self):
        """A model that refuses a query without a given refused the writer, which nobody had told of the given, and
        a follow-up was read as a question of its own. The agent that checks the golden is told both."""
        self.with_cases({"qid": "after", "question": "and last year?", "split": "dev", "givens": {"ORG": "acme"},
                         "context": {"priorQuestions": ["how many lists did we get?"]},
                         "golden": held_value({"value": 3})})
        self.replies["and last year?"] = self.key({"n": 3}, "run: last")
        self.rows["run: last"] = [{"n": 3}]
        sent = []
        real = self.send

        def send(*args, **kw):
            sent.append((args[4].split("\n")[0], kw.get("givens")))
            return real(*args, **kw)
        with mock.patch.object(golden_routes, "SEND", send):
            self.rewrite("--qid", "after")
        (prompt, _), = self.calls
        self.assertIn("how many lists did we get?", prompt)
        self.assertIn('"ORG": "acme"', prompt)
        self.assertIn("on every execute_query call", prompt)
        self.assertIn(("run: last", {"ORG": "acme"}), sent)
        # They are part of what a reply is for: with another given it is asked again.
        cases = [json.loads(x) for x in (self.set / "cases.jsonl").read_text().splitlines()]
        (self.set / "cases.jsonl").write_text("".join(json.dumps(
            {**c, "givens": {"ORG": "other"}} if c["qid"] == "after" else c) + "\n" for c in cases))
        self.rewrite("--qid", "after")
        self.assertEqual(len(self.calls), 2)

    def test_a_question_asked_alone_adds_nothing_to_the_prompt(self):
        self.rewrite("--qid", "count")
        self.assertNotIn("askedAfter", self.calls[0][0])

    def test_a_question_with_no_golden_gets_its_first_under_its_own_id_and_split(self):
        self.with_cases({"qid": "q-01", "question": "how many wrens?", "split": "dev", "tags": ["t"]},
                        {"qid": "hidden", "question": "how many owls?", "split": "test"})
        self.replies["how many wrens?"] = {**self.key({"wrens": 5}, "run: wrens"),
                                           "expectedEntities": {"required": ["measure:birds:wrens"]}}
        self.replies["how many owls?"] = self.key({"owls": 90210}, "run: owls")
        self.rows.update({"run: wrens": [{"wrens": 5}], "run: owls": [{"owls": 90210}]})
        rc, said = self.rewrite()
        self.assertEqual(rc, 0, said)
        got = self.cases()
        c = got["q-01"]
        self.assertEqual((c["split"], c["tags"], c["goldenRevision"], c["expectedEntities"]),
                         ("dev", ["t"], 1, {"required": ["measure:birds:wrens"]}))
        self.assertEqual({k: c["golden"].get(k) for k in ("kind", "value", "status", "authority", "modelQuery")},
                         {"kind": "scalar", "value": {"wrens": 5}, "status": "provisional",
                          "authority": "model_definition", "modelQuery": "run: wrens"})
        self.assertEqual(got["hidden"]["golden"]["value"], {"owls": 90210})
        self.assertIn("first: 2 (q-01, 1 held out)", said)
        self.assertNotIn("hidden", said)
        for text in (said, self.open_files()):
            self.assertNotIn("90210", text)
        before, calls = self.files(), len(self.calls)
        self.rewrite()   # a finished folder pays for nothing and changes nothing
        self.assertEqual((self.files(), len(self.calls)), (before, calls))

    def test_the_fields_a_person_said_the_answer_needs_are_kept(self):
        mine = {"required": ["measure:birds:mine"], "requiredAnyOf": [["dimension:birds:a"], ["dimension:birds:b"]]}
        self.with_cases({"qid": "q-01", "question": "how many wrens?", "split": "dev", "expectedEntities": mine})
        self.replies["how many wrens?"] = {**self.key({"wrens": 5}, "run: wrens"),
                                           "expectedEntities": {"required": ["measure:birds:wrens"]}}
        self.rows["run: wrens"] = [{"wrens": 5}]
        self.rewrite("--qid", "q-01")
        c = self.cases()["q-01"]
        self.assertEqual((c["golden"]["value"], c["expectedEntities"]), ({"wrens": 5}, mine))

    def test_the_query_of_a_first_golden_is_run_with_the_question_s_givens(self):
        self.with_cases({"qid": "q-01", "question": "how many wrens?", "split": "dev", "givens": {"ORG": "acme"}})
        self.replies["how many wrens?"] = self.key({"wrens": 5}, "run: wrens")
        sent = []

        def send(publisher, environment, package, path, query, givens=None, **kw):
            sent.append(givens)
            return {"rows": [{"wrens": 5 if givens == {"ORG": "acme"} else 90}], "error": None}
        with mock.patch.object(golden_routes, "SEND", send):
            _, said = self.rewrite("--qid", "q-01")
        self.assertEqual((self.cases()["q-01"].get("golden") or {}).get("value"), {"wrens": 5}, said)
        self.assertTrue(sent and all(g == {"ORG": "acme"} for g in sent), sent)

    def test_a_first_golden_is_not_written_from_a_value_its_query_does_not_give(self):
        self.with_cases({"qid": "q-01", "question": "how many wrens?", "split": "dev"})
        self.replies["how many wrens?"] = self.key({"wrens": 5}, "run: wrens")
        self.rows["run: wrens"] = [{"wrens": 6}]
        _, said = self.rewrite("--qid", "q-01")
        self.assertNotIn("golden", self.cases()["q-01"])
        self.assertIn("failed: 1 (q-01)", said)

    def test_a_kill_after_a_first_golden_is_written_leaves_it_as_written(self):
        self.with_cases({"qid": "q-01", "question": "how many wrens?", "split": "dev"})
        self.replies["how many wrens?"] = self.key({"wrens": 5}, "run: wrens")
        self.rows["run: wrens"] = [{"wrens": 5}]
        self.killed("--qid", "q-01", at={(ledger, "seal_set"): 1})
        before = self.cases()["q-01"]
        self.assertTrue(before["golden"])
        rc, said = self.rewrite("--qid", "q-01")
        self.assertEqual((rc, self.cases()["q-01"], len(self.calls)), (0, before, 0), said)

    def test_a_first_golden_written_before_a_stop_is_left_as_it_is_when_the_data_moved(self):
        self.with_cases({"qid": "q-01", "question": "which wrens?", "split": "dev"})
        self.replies["which wrens?"] = self.key([{"bird": "Wren"}], "run: wrens")
        self.rows["run: wrens"] = [{"name": "Wren"}]
        self.killed("--qid", "q-01", at={(ledger, "seal_set"): 1})
        before = self.cases()["q-01"]
        self.assertTrue(before["golden"])
        self.rows["run: wrens"] = [{"name": "Junco"}]
        rc, said = self.rewrite("--qid", "q-01")
        self.assertEqual((rc, self.cases()["q-01"]), (0, before), said)

    def test_rows_with_no_value_are_no_golden_and_no_rows_that_match_are_one(self):
        self.with_cases({"qid": "bare", "question": "which wrens?", "split": "dev"},
                        {"qid": "empty", "question": "which owls?", "split": "dev"},
                        {"qid": "some", "question": "which hawks?", "split": "dev"})
        self.replies["which wrens?"] = self.key([], "run: wrens")
        self.replies["which wrens?"]["golden"]["value"] = None
        self.replies["which wrens?"]["golden"]["kind"] = "rows"
        self.replies["which owls?"] = self.key([], "run: owls")
        self.replies["which hawks?"] = self.key([], "run: hawks")
        self.rows.update({"run: wrens": [], "run: owls": [], "run: hawks": [{"name": "Hawk"}]})
        self.rewrite("--qid", "bare", "--qid", "empty", "--qid", "some")
        got = self.cases()
        self.assertEqual([q for q in ("bare", "empty", "some") if got[q].get("golden")], ["empty"])
        self.assertEqual((got["empty"]["golden"]["value"], got["empty"]["golden"]["modelQuery"]), ([], "run: owls"))

    def test_a_first_golden_that_is_a_refusal_or_two_readings_is_written_as_it_was_given(self):
        self.with_cases({"qid": "none", "question": "how many in 1950?", "split": "dev"},
                        {"qid": "two", "question": "who is best?", "split": "dev"})
        self.replies["how many in 1950?"] = {"not_answerable": "no", "missing": "1950", "evidence": [
            {"query": "run: a", "result": "1"}, {"query": "run: b", "result": "0 rows"}]}
        self.replies["who is best?"] = {"two_readings": {"term": "best", "readings": [
            {"reading": "most birds"}, {"reading": "most lists"}]}}
        self.rewrite("--qid", "none", "--qid", "two")
        got = self.cases()
        self.assertEqual((got["none"]["golden"]["kind"], got["none"]["golden"]["status"]), ("unanswerable", "provisional"))
        self.assertEqual(got["two"]["golden"]["authority"], "nobody")

    def test_only_the_named_questions_are_written(self):
        self.assertEqual(self.rewrite("--qid", "count")[0], 0)
        self.assertEqual(len(self.calls), 1)
        self.assertEqual(self.cases()["top"]["golden"]["status"], "verified")
        with self.assertRaises(SystemExit):
            self.rewrite("--qid", "nope")

    def test_another_kind_of_golden_waits_for_a_person_with_both_kept(self):
        self.replies["how many lists?"] = {"two_readings": {"term": "list", "readings": [
            {"reading": "a", "value": {"n": 7}, "query": "run: a"}, {"reading": "b", "query": "run: b"}]}}
        rc, said = self.rewrite("--qid", "count")
        g = self.cases()["count"]["golden"]
        self.assertEqual((rc, g["value"], g["status"]), (0, {"value": 7}, "needs_review"))
        kept = json.loads((self.set / "gold" / "count.json").read_text())["rewrite"]
        self.assertEqual([r["reading"] for r in kept["rubric"]["readings"]], ["a", "b"])

    def test_a_reply_with_no_golden_changes_nothing_and_is_asked_again(self):
        self.replies["how many lists?"] = {}
        before = self.files()
        self.assertIn("failed: 1 (count)", self.rewrite("--qid", "count")[1])
        self.assertEqual(self.files()["cases.jsonl"], before["cases.jsonl"])
        self.rewrite("--qid", "count")
        self.assertEqual(len(self.calls), 2)


if __name__ == "__main__":
    unittest.main()
