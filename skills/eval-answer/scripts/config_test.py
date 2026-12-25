#!/usr/bin/env python3
"""Tests for config.py: where each setting comes from, and what a gap says."""
import json
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import config  # noqa: E402

TOUR = config.CLONE / "examples" / "storefront-evals" / "storefront-tour"
LATENCY = config.CLONE / "examples" / "feederwatch-evals" / "latency" / "set"


def make_set(files: dict[str, str]) -> pathlib.Path:
    d = pathlib.Path(tempfile.mkdtemp(prefix="config-test-")) / "myset"
    d.mkdir()
    for name, text in files.items():
        (d / name).write_text(text)
    return d


class Precedence(unittest.TestCase):
    def test_a_flag_beats_the_file(self):
        cfg = config.load(make_set({"eval.toml": '[model]\nenvironment = "file"\n'}))
        self.assertEqual(cfg.need("flag", "model", "environment", "--environment"),
                         "flag")

    def test_the_file_beats_set_json(self):
        cfg = config.load(make_set({
            "eval.toml": '[model]\npackage = "from-file"\n',
            "set.json": json.dumps({"targetPackage": "from-set"})}))
        self.assertEqual(cfg.get("model", "package"), "from-file")

    def test_the_documented_optimize_serve_is_a_key(self):
        # keep-rule.md documents `[optimize] serve`; record.py reads it. Once
        # every command failed on the section with ConfigError.
        cfg = config.load(make_set({"eval.toml": '[optimize]\nserve = "./serve {side}"\n'}))
        self.assertEqual(cfg.get("optimize", "serve"), "./serve {side}")

    def test_set_json_supplies_the_package_when_the_file_does_not(self):
        cfg = config.load(make_set({"set.json": json.dumps({"targetPackage": "p"})}))
        self.assertEqual(cfg.get("model", "package"), "p")

    def test_ports_have_built_ins_and_urls_derive_from_them(self):
        cfg = config.load(make_set({"eval.toml": "[model]\nport = 4000\n"}))
        self.assertEqual(cfg.model_publisher(), "http://localhost:4000")
        self.assertEqual(cfg.model_mcp_url(), "http://localhost:4812/mcp")

    def test_an_empty_truth_section_takes_the_truth_built_ins(self):
        cfg = config.load(make_set({"eval.toml": "[model]\nport = 4000\n[truth]\n"}))
        self.assertEqual(cfg.truth_publisher(), "http://localhost:4881")
        self.assertEqual(cfg.get("truth", "environment"), "truth")


class NoExampleDefault(unittest.TestCase):
    def test_a_missing_environment_names_the_key_and_the_flag(self):
        d = make_set({"set.json": json.dumps({"name": "tour"})})
        with self.assertRaises(config.ConfigError) as e:
            config.load(d).need(None, "model", "environment", "--environment")
        self.assertEqual(
            str(e.exception),
            "No model environment for set 'tour'. Fix: add `environment = "
            f"\"<value>\"` under [model] in {d.resolve() / 'eval.toml'}, or "
            "pass --environment.")

    def test_an_empty_flag_is_refused_not_used(self):
        cfg = config.load(make_set({"eval.toml": '[model]\nenvironment = "e"\n'}))
        with self.assertRaises(config.ConfigError) as e:
            cfg.need("", "model", "environment", "--environment")
        self.assertIn("Invalid --environment", str(e.exception))

    def test_no_truth_section_means_no_truth_server(self):
        # Nothing started a truth server from these values, so no port is
        # assumed: a guessed address that answers nothing would score every
        # golden as drifted instead of saying the check could not run.
        for files in ({}, {"eval.toml": '[model]\nenvironment = "e"\n'}):
            cfg = config.load(make_set(files))
            self.assertIsNone(cfg.truth_publisher())
            self.assertIsNone(cfg.get("truth", "environment"))
            self.assertIsNone(cfg.get("truth", "port"))


class Paths(unittest.TestCase):
    def test_relative_paths_resolve_against_the_file(self):
        d = make_set({"eval.toml": '[model]\nrepo = "../pkg"\n'})
        self.assertEqual(config.load(d).get("model", "repo"),
                         (d.parent / "pkg").resolve())

    def test_the_workdir_is_outside_the_repository_by_default(self):
        cfg = config.load(make_set({"set.json": json.dumps({"name": "tour"})}))
        self.assertEqual(cfg.workdir().parent, pathlib.Path.home() / ".malloy-eval")
        self.assertRegex(cfg.workdir().name, r"^tour-[0-9a-f]{8}$")

    def test_two_sets_with_one_name_get_two_workdirs(self):
        meta = {"set.json": json.dumps({"name": "tour"})}
        a, b = config.load(make_set(meta)), config.load(make_set(meta))
        self.assertNotEqual(a.workdir(), b.workdir())
        self.assertEqual(a.workdir(), config.load(a.set_dir).workdir())


class Within(unittest.TestCase):
    def test_inside_and_at_are_within_and_a_sibling_is_not(self):
        root = pathlib.Path(tempfile.mkdtemp(prefix="within-test-"))
        (root / "pkg" / "t").mkdir(parents=True)
        (root / "other").mkdir()
        self.assertTrue(config.within(root / "pkg" / "t", root / "pkg"))
        self.assertTrue(config.within(root / "pkg", root / "pkg"))
        self.assertTrue(config.within(root / "pkg" / "not-yet", root / "pkg"))
        self.assertFalse(config.within(root / "other", root / "pkg"))

    def test_a_case_difference_does_not_hide_containment(self):
        root = pathlib.Path(tempfile.mkdtemp(prefix="within-test-"))
        (root / "pkg" / "t").mkdir(parents=True)
        if not (root / "PKG").exists():
            self.skipTest("this filesystem is case-sensitive")
        self.assertTrue(config.within(root / "pkg" / "t", root / "PKG"))
        self.assertTrue(config.within(root / "PKG" / "t", root / "pkg"))


class Performance(unittest.TestCase):
    def test_defaults_and_values(self):
        cfg = config.load(make_set({"eval.toml": "[performance]\nbudget_ms = 2000\n"}))
        self.assertEqual((cfg.get("performance", "budget_ms"), cfg.get("performance", "repeats"),
                          cfg.get("performance", "latency_band")), (2000, 3, 0.2))
        self.assertIsNone(config.load(make_set({})).get("performance", "budget_ms"))

    def test_the_objective_defaults_and_takes_limits_and_prices(self):
        cfg = config.load(make_set({}))
        self.assertEqual((cfg.get("performance", "objective"),
                          cfg.get("performance", "table_read_ms")), ("targets", 40.0))
        # Build cost is a limit with a default: a daily refresh, and an hour
        # of warehouse time a day to build in. A second is a slow query.
        self.assertEqual((cfg.get("performance", "max_staleness_hours"),
                          cfg.get("performance", "max_build_ms_per_day"),
                          cfg.get("performance", "slow_query_ms")), (24.0, 3_600_000.0, 1000.0))
        cfg = config.load(make_set({"eval.toml": "[performance]\nobjective = \"p95_ms\"\n"
                                                 "max_staleness_hours = 24\n"
                                                 "usd_per_compute_hour = 2.5\n"}))
        self.assertEqual((cfg.get("performance", "objective"),
                          cfg.get("performance", "max_staleness_hours"),
                          cfg.get("performance", "usd_per_compute_hour")), ("p95_ms", 24.0, 2.5))
        cfg = config.load(make_set({"eval.toml": "[performance]\n"
                                                 "source_bytes = { observations = 9.2e9 }\n"}))
        self.assertEqual(cfg.get("performance", "source_bytes"), {"observations": 9.2e9})

    def test_a_domain_overrides_the_package_targets_and_serving_sets_where_tables_live(self):
        cfg = config.load(make_set({"eval.toml": "[performance]\ntail_ms = 900\n"
                                                 "[performance.domain.orders]\nfreshness_hours = 1\n"}))
        self.assertEqual(cfg.get("performance", "domain"), {"orders": {"freshness_hours": 1.0}})
        self.assertEqual(cfg.get("performance", "tail_ms"), 900.0)
        self.assertEqual(config.table_storage(config.load(make_set({}))), "lake")
        warehouse = config.load(make_set({"eval.toml": "[performance]\nserving = \"warehouse\"\n"}))
        self.assertEqual(config.table_storage(warehouse), "warehouse")
        self.assertEqual([config.table_storage_set(c) for c in (warehouse, config.load(make_set({})))], [True, False])
        for key in ("serving", "table_storage"):
            either = config.load(make_set({"eval.toml": f"[performance]\n{key} = \"either\"\n"}))
            self.assertEqual((config.table_storage(either), config.table_storage_set(either)), ("either", True))
        both = config.load(make_set({"eval.toml": "[performance]\nserving = \"lake\"\n"
                                                  "table_storage = \"warehouse\"\n"}))
        with self.assertRaises(SystemExit) as e:
            config.table_storage(both)
        self.assertIn("delete table_storage", str(e.exception))
        with self.assertRaises(config.ConfigError) as e:
            config.load(make_set({"eval.toml": "[performance.domain.orders]\ntail = 800\n"}))
        self.assertIn("freshness_hours and tail_ms", str(e.exception))

    def test_bad_values_say_what_was_expected(self):
        for text, expect in (("budget_ms = 0", "at least 1"),
                             ("repeats = true", "at least 1"),
                             ("latency_band = 20", "between 0 and 1"),
                             ("max_staleness_hours = 0", "above 0"),
                             ("usd_per_compute_hour = true", "above 0"),
                             ("source_bytes = 9e9", "source names to sizes in bytes"),
                             ("source_bytes = { orders = 0 }", "source names to sizes in bytes")):
            with self.assertRaises(config.ConfigError) as e:
                config.load(make_set({"eval.toml": f"[performance]\n{text}\n"}))
            self.assertIn(expect, str(e.exception))


class Formats(unittest.TestCase):
    def test_eval_json_is_read_the_same_way(self):
        d = make_set({"eval.json": json.dumps({"model": {"environment": "e"}})})
        self.assertEqual(config.load(d).get("model", "environment"), "e")

    def test_toml_without_tomllib_says_how_to_fix_it(self):
        d = make_set({"eval.toml": '[model]\nenvironment = "e"\n'})
        with mock.patch.object(config, "tomllib", None):
            with self.assertRaises(config.ConfigError) as e:
                config.load(d)
        self.assertIn("needs Python 3.11 or newer", str(e.exception))
        self.assertIn("eval.json", str(e.exception))

    def test_both_files_is_refused(self):
        with self.assertRaises(config.ConfigError):
            config.load(make_set({"eval.toml": "", "eval.json": "{}"}))

    def test_an_unknown_key_is_refused(self):
        # A guard bypass is not a key, so it cannot be switched on from a file.
        with self.assertRaises(config.ConfigError) as e:
            config.load(make_set({"eval.toml": "[model]\nskip_golden_check = true\n"}))
        self.assertIn("'skip_golden_check' under [model]", str(e.exception))

    def test_a_malformed_set_json_is_a_config_error(self):
        with self.assertRaises(config.ConfigError) as e:
            config.load(make_set({"set.json": '{"truthPackage": '}))
        self.assertIn("set.json is not valid JSON", str(e.exception))

    def test_a_set_json_that_is_not_an_object_is_a_config_error(self):
        with self.assertRaises(config.ConfigError) as e:
            config.load(make_set({"set.json": "[]"}))
        self.assertIn("expected a JSON object at the top level, got list",
                      str(e.exception))

    def test_a_port_out_of_range_is_refused(self):
        with self.assertRaises(config.ConfigError) as e:
            config.load(make_set({"eval.json": json.dumps({"model": {"port": 0}})}))
        self.assertIn("expected a port from 1 to 65535, got 0", str(e.exception))

    def test_a_wrong_type_is_refused(self):
        with self.assertRaises(config.ConfigError) as e:
            config.load(make_set({"eval.toml": '[model]\nport = "4000"\n'}))
        self.assertIn("expected an integer", str(e.exception))


class TourSet(unittest.TestCase):
    @unittest.skipIf(config.tomllib is None, "reading eval.toml needs 3.11+")
    @unittest.skipUnless(TOUR.is_dir(), "the example set lives in a Publisher checkout, not in a copy of the skills")
    def test_the_tour_config_points_at_things_that_exist(self):
        cfg = config.load(TOUR)
        self.assertTrue((cfg.get("model", "repo") / "publisher.json").exists())
        self.assertNotEqual(cfg.model_publisher(), cfg.truth_publisher())
        # The truth server serves the README's copy of the truth package under the workdir, and R's rows go
        # inside that served copy, where the history app is built. Paid run 4 followed a README that pointed
        # only [storage] dir at the copy: the app was built where no server served it.
        source = config.CLONE / "examples" / "storefront-tour-truth"
        self.assertTrue(source.is_dir())
        self.assertEqual(cfg.truth_package_dir(), cfg.get("paths", "workdir") / source.name)
        self.assertIsNone(cfg.get("storage", "dir"))
        readme = (TOUR / "README.md").read_text()
        self.assertIn(f"cp -R examples/{source.name} ~/.malloy-eval/storefront-tour/", readme)


    @unittest.skipIf(config.tomllib is None, "reading eval.toml needs 3.11+")
    @unittest.skipUnless(LATENCY.is_dir(), "the example set lives in a Publisher checkout, not in a copy of the skills")
    def test_the_latency_readme_keeps_its_runs_beside_the_copy_of_the_set(self):
        # FeederWatch latency run 3: the README's copy of the set left [paths] workdir unset, so the first
        # `eval.py serve` wrote its server roots under ~/.malloy-eval, away from the copy.
        readme = (LATENCY.parent / "README.md").read_text()
        run_again = readme[readme.index("## Run it again"):]
        line = 'workdir = "../work"'
        self.assertIn(line, run_again)
        w = pathlib.Path(tempfile.mkdtemp(prefix="latency-copy-")).resolve()
        self.addCleanup(__import__("shutil").rmtree, w, ignore_errors=True)
        (w / "set").mkdir()
        text = (LATENCY / "eval.toml").read_text().replace("[paths]\n", f"[paths]\n{line}\n", 1)
        (w / "set" / "eval.toml").write_text(text)
        self.assertEqual(config.load(w / "set").workdir(), w / "work")
        # It says what goes where.
        for where in ("$W/work", "$W/opt", "$W/feederwatch-truth/rows"):
            self.assertIn(where, run_again)




class MalloyFiles(unittest.TestCase):
    """A host's dev command writes AGENTS.md, CLAUDE.md, .mcp.json and a
    `.<host>/` server root (with its own copy of every package) into the
    folder it serves. A package's model files are never read from those."""

    def test_a_host_server_root_and_agent_files_are_not_models(self):
        import tempfile, shutil
        d = pathlib.Path(tempfile.mkdtemp())
        try:
            for f in ("m.malloy", "sub/n.malloy", ".host/publisher_data/e/p/1.0.0/m.malloy",
                      "node_modules/x/y.malloy", "evals/s/t.malloy", "truth/publisher.json",
                      "truth/raw.malloy", "goldens/cases.jsonl", "goldens/model/m.malloy", "AGENTS.md", "CLAUDE.md", ".mcp.json"):
                (d / f).parent.mkdir(parents=True, exist_ok=True)
                (d / f).write_text("x")
            self.assertEqual([str(f.relative_to(d)) for f in config.malloy_files(d)],
                             ["m.malloy", "sub/n.malloy"])
            self.assertEqual([f.name for f in config.malloy_files(d, recursive=False)], ["m.malloy"])
        finally:
            shutil.rmtree(d, ignore_errors=True)

if __name__ == "__main__":
    unittest.main()
