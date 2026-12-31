#!/usr/bin/env python3
"""Tests for serve.py: when it seeds the store, and how it warms retrieval.

`--init` used to be passed on every start. It sets `force=true` on
`initializeSchema`, whose `dropAllTables` list included the retrieval index, so
each restart wiped the semantic retrieval index. The sync that rebuilds it is
lazy and non-blocking, so `get_context` calls arriving during the rebuild fall
back to lexical retrieval without recording that they did -- a measurement
error, not merely a slow start.

It cannot just be dropped: `--init` is also what makes the server read
`publisher.config.json` rather than the database, so a config edit does not
take without it. Both halves are pinned here.
"""
import io
import contextlib
import itertools
import json
import os
import pathlib
import signal
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import serve  # noqa: E402

SERVER = pathlib.Path("/p/packages/server/dist/server.mjs")


class InitDecision(unittest.TestCase):
    def setUp(self):
        self.root = pathlib.Path(tempfile.mkdtemp(prefix="serve-test-"))

    def db(self):
        (self.root / serve.DB_NAME).write_text("")

    def test_a_fresh_root_is_seeded(self):
        seed, why = serve.init_decision(self.root, reinit=False)
        self.assertTrue(seed)
        self.assertIn("fresh server root", why)

    def test_an_existing_store_is_preserved(self):
        self.db()
        seed, why = serve.init_decision(self.root, reinit=False)
        self.assertFalse(seed)
        self.assertIn("preserving", why)

    def test_preserving_names_the_flag_that_rereads_the_config(self):
        # The one silent failure this replaces: an edited publisher.config.json
        # does nothing on a preserved root, because reading it is --init's
        # other job. The line has to say so or nobody can find out why.
        self.db()
        _, why = serve.init_decision(self.root, reinit=False)
        self.assertIn("--reinit", why)
        self.assertIn("publisher.config.json", why)

    def test_reinit_seeds_an_existing_store(self):
        self.db()
        seed, why = serve.init_decision(self.root, reinit=True)
        self.assertTrue(seed)
        self.assertIn("--reinit", why)

    def test_reinit_on_a_fresh_root_is_not_reported_as_a_drop(self):
        # Nothing to drop, so the line should not claim one.
        seed, why = serve.init_decision(self.root, reinit=True)
        self.assertTrue(seed)
        self.assertIn("fresh server root", why)

    def test_every_decision_explains_itself(self):
        for reset in (False, True):
            for existing in (False, True):
                with self.subTest(reinit=reset, existing=existing):
                    r = pathlib.Path(tempfile.mkdtemp(prefix="serve-test-"))
                    if existing:
                        (r / serve.DB_NAME).write_text("")
                    _, why = serve.init_decision(r, reinit=reset)
                    self.assertTrue(why.strip())


class WarmArguments(unittest.TestCase):
    """The warm-up call has to RANK, and has to be unscoped.

    Both are easy to get wrong in a way that still looks like it worked. An
    earlier version passed `search_text` at the TOP level, which is not a
    parameter of the tool at all: the server ignored it, logged
    `hasQuery:false`, never reached the ranking path, and kicked no sync. It
    read as a 300-second timeout.
    """

    def args(self):
        return serve.warm_arguments("examples", "storefront")

    def test_it_ranks_rather_than_enumerating(self):
        # A target with no search_text enumerates; enumeration embeds nothing,
        # so a warm-up built from one reports success having done no work.
        targets = self.args()["search_targets"]
        self.assertTrue(targets)
        for t in targets:
            self.assertTrue(t.get("search_text"))

    def test_the_search_text_is_nested_in_a_target(self):
        # The own-goal above: not a top-level key.
        self.assertNotIn("search_text", self.args())
        self.assertNotIn("query", self.args())

    def test_it_names_exactly_one_scope(self):
        scopes = self.args()["scopes"]
        self.assertEqual(len(scopes), 1)
        self.assertEqual(scopes[0]["environment"], "examples")
        self.assertEqual(scopes[0]["package"], "storefront")

    def test_the_scope_narrows_nothing(self):
        # A narrowed scope is what the sync used to be handed as its desired
        # row set, and it deleted everything outside it.
        for key in ("source", "model_path", "entity_name"):
            self.assertNotIn(key, self.args()["scopes"][0])


class WarmRetrievalSeparatesFailureFromAbsence(unittest.TestCase):
    """A transport failure is not a verdict on the server's capability.

    `except: status = None` handed None a second meaning `index_status` is
    written not to have -- "no embedding provider configured" -- so a 404 from
    a mistyped env or package reported as a capability finding. And the caller
    RETURNED on the first failure, inside a poll loop whose whole premise is
    that the server may not be answering cleanly yet.
    """

    def warm(self, responses, wait=30):
        """Run warm_retrieval over a scripted sequence of urlopen outcomes."""
        it = iter(responses)

        class Resp:
            def __init__(self, payload):
                self.payload = payload

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps(self.payload).encode()

        # Each scripted outcome is a package-resource payload or an error. A
        # payload carrying `embeddingIndex` is served the way a current server
        # serves it, from `GET …/embedding-index`; one without it is an older
        # server, whose `/embedding-index` 404s and whose package resource
        # answers instead.
        pending = []

        def urlopen(req, timeout=None):
            url = req if isinstance(req, str) else req.full_url
            r = pending.pop() if pending else next(it)
            if isinstance(r, Exception):
                raise r
            if url.endswith("/embedding-index"):
                if "embeddingIndex" in r:
                    return Resp(r["embeddingIndex"])
                pending.append(r)
                raise serve.urllib.error.HTTPError(url, 404, "Not Found",
                                                   None, None)
            return Resp(r)

        # The clock moves ten seconds a read, so a build that stops moving
        # meets pin_rules' stall window in a few reads, not two real minutes.
        with mock.patch.object(serve, "_mcp_call", lambda *a, **k: None), \
             mock.patch.object(serve.urllib.request, "urlopen", urlopen), \
             mock.patch.object(serve.time, "sleep", lambda _s: None), \
             mock.patch.object(serve.time, "monotonic", side_effect=itertools.count(0, 10)):
            return serve.warm_retrieval(47915, 47912, "e", "p")

    def test_an_early_failure_is_retried_rather_than_ending_the_warm_up(self):
        # The expected case at startup, not the exotic one: a 503, then the
        # server answers. Returning on the first one ended the warm-up.
        status, line = self.warm([OSError("connection refused"),
                                  {"embeddingIndex": {"status": "ready"}},
                                  {"embeddingIndex": {"status": "ready"}}])
        self.assertEqual(status, "ready")
        self.assertIn("semantic", line)

    def test_a_failure_that_never_clears_is_not_a_capability_verdict(self):
        status, line = self.warm([OSError("HTTP Error 404: Not Found")] * 4000)
        self.assertIsNone(status)
        self.assertNotIn("no embedding provider", line)
        self.assertIn("could not read", line)
        # The actionable part: a 404 here is a typo, not a missing provider.
        self.assertIn("environment and package names", line)

    def test_a_parsed_payload_with_no_index_still_reports_absence(self):
        # An older server: no `embeddingIndex` field at all. Not waited on:
        # no embedding provider, ready as lexical (pin_rules' one meaning).
        status, line = self.warm([{"someOtherField": 1}])
        self.assertEqual(status, "lexical")
        self.assertIn("no embedding provider or predates the status field",
                      line)
        self.assertIn("LEXICAL", line)

    def test_ready_is_the_only_state_that_licenses_semantic_findings(self):
        # Two ready reads in a row (pin_rules.CONFIRMATIONS).
        status, line = self.warm([{"embeddingIndex": {"status": "ready"}}] * 2)
        self.assertEqual(status, "ready")
        self.assertEqual(line, "retrieval index ready: rankings are semantic")

    def test_indexing_is_polled_until_it_becomes_ready(self):
        status, line = self.warm([
            {"embeddingIndex": {"status": "indexing"}},
            {"embeddingIndex": {"status": "indexing"}},
            {"embeddingIndex": {"status": "ready"}},
            {"embeddingIndex": {"status": "ready"}}])
        self.assertEqual(status, "ready")
        self.assertIn("semantic", line)

    def test_lexical_is_terminal_and_says_there_is_no_provider(self):
        # Only one response is scripted: a second read would raise
        # StopIteration, so passing proves the loop stopped on `lexical`.
        status, line = self.warm([{"embeddingIndex": {"status": "lexical"}}])
        self.assertEqual(status, "lexical")
        self.assertIn("no embedding provider is configured", line)
        self.assertIn("do not report discoverability findings", line)
        self.assertNotIn("semantic index", line)

    def test_lexical_with_a_withheld_key_is_not_called_a_missing_provider(self):
        status, line = self.warm([{"embeddingIndex": {
            "status": "lexical", "reason": "credential-withheld"}}])
        self.assertEqual(status, "lexical")
        self.assertNotIn("no embedding provider", line)
        self.assertIn("holds no key for now", line)
        self.assertIn("re-run", line)

    def test_lexical_after_a_failed_rebuild_names_the_failure_and_the_retry(self):
        status, line = self.warm([{"embeddingIndex": {
            "status": "lexical", "reason": "cooldown",
            "lastError": {"message": "429 from provider",
                          "retryAt": "2026-12-06T10:00:00Z"}}}])
        self.assertEqual(status, "lexical")
        self.assertNotIn("no embedding provider", line)
        self.assertIn("429 from provider", line)
        self.assertIn("2026-12-06T10:00:00Z", line)

    def test_error_is_terminal_and_prints_the_reason_and_the_message(self):
        status, line = self.warm([{"embeddingIndex": {
            "status": "error", "reason": "provider-error",
            "lastError": {"message": "401 invalid api key",
                          "retryAt": "2026-10-01T00:00:00Z"}}}])
        self.assertEqual(status, "error")
        self.assertIn("reason: provider-error", line)
        self.assertIn("401 invalid api key", line)
        self.assertIn("do not report discoverability findings", line)

    def test_error_with_a_cooldown_reason_names_it(self):
        _status, line = self.warm([{"embeddingIndex": {
            "status": "error", "reason": "cooldown",
            "lastError": {"message": "rate limited"}}}])
        self.assertIn("reason: cooldown", line)

    def test_error_with_neither_reason_nor_message_still_prints_something(self):
        status, line = self.warm([{"embeddingIndex": {"status": "error"}}])
        self.assertEqual(status, "error")
        self.assertIn("reason: unknown", line)
        self.assertIn("no message given", line)

    def test_indexing_that_never_settles_is_reported_as_not_an_answer(self):
        status, line = self.warm(
            [{"embeddingIndex": {"status": "indexing"}}] * 4000)
        self.assertEqual(status, "indexing")
        self.assertIn("still indexing: no progress for 120s", line)
        self.assertIn("nothing measured now is semantic", line)


class ServerCmd(unittest.TestCase):
    def test_simulate_adds_the_flag_and_only_then(self):
        on = serve.server_cmd(SERVER, pathlib.Path("/root"), 4811, 4040, seed=False,
                              simulate=True)
        off = serve.server_cmd(SERVER, pathlib.Path("/root"), 4811, 4040, seed=False)
        self.assertIn("--materialize-simulate", on)
        self.assertNotIn("--materialize-simulate", off)

    def test_simulate_without_watch_env_is_refused_before_anything_starts(self):
        with self.assertRaises(SystemExit) as e:
            serve.main(["--publisher-dir", "/nowhere", "--server-root", "/tmp/x",
                        "--materialize-simulate"])
        self.assertIn("needs --watch-env", str(e.exception))

    def test_a_model_query_is_not_cut_at_the_default_1000_rows(self):
        # The flag is query.defaultRowLimit's derived name, and the value is
        # query.maxRows's default, past which the server refuses the query.
        src = pathlib.Path(__file__).resolve().parents[3] / "packages" / "server" / "src"
        if not (src / "constants.ts").is_file():
            self.skipTest("not in a clone of the Publisher repository")
        import re
        consts = (src / "constants.ts").read_text()
        max_rows = int(re.search(r"DEFAULT_MAX_QUERY_ROWS = ([\d_]+)", consts)[1].replace("_", ""))
        self.assertIn('key: "query.defaultRowLimit"', (src / "settings" / "registry" / "query.ts").read_text())
        self.assertEqual(serve.HARNESS_ROW_LIMIT, max_rows)
        cmd = serve.server_cmd(SERVER, pathlib.Path("/root"), 4811, 4040, seed=False)
        self.assertEqual(cmd[cmd.index("--query-default-row-limit") + 1], str(max_rows))
        # An older release is given the variable every release reads instead.
        old = serve.server_cmd(serve.npx_launch("0.11.0"), pathlib.Path("/root"), 4811, 4040,
                               seed=False, derived=False)
        self.assertNotIn("--query-default-row-limit", old)

    def test_seeding_passes_init(self):
        cmd = serve.server_cmd(SERVER, pathlib.Path("/root"), 4811, 4040,
                               seed=True)
        self.assertIn("--init", cmd)

    def test_launches_with_node_not_bun(self):
        cmd = serve.server_cmd(SERVER, pathlib.Path("/root"), 4811, 4040,
                               seed=False)
        self.assertEqual(cmd[:2], ["node", str(SERVER)])

    def test_preserving_does_not_pass_init(self):
        cmd = serve.server_cmd(SERVER, pathlib.Path("/root"), 4811, 4040,
                               seed=False)
        self.assertNotIn("--init", cmd)

    def test_the_ports_and_root_are_passed_either_way(self):
        for seed in (True, False):
            with self.subTest(seed=seed):
                cmd = serve.server_cmd(SERVER, pathlib.Path("/root"), 4811,
                                       4040, seed=seed)
                self.assertEqual(cmd[cmd.index("--root") + 1], "/root")
                self.assertEqual(cmd[cmd.index("--port") + 1], "4811")
                self.assertEqual(cmd[cmd.index("--mcp-port") + 1], "4040")

    def test_without_a_clone_the_pinned_release_runs_through_npx(self):
        cmd = serve.server_cmd(serve.npx_launch("0.12.5"), pathlib.Path("/root"),
                               4811, 4040, seed=False)
        self.assertEqual(cmd[:3], ["npx", "-y", "@malloy-publisher/server@0.12.5"])
        self.assertIn("--no-mcp-config-file-enabled", cmd)
        self.assertEqual(serve.npx_launch(None)[2], "@malloy-publisher/server@latest")

    def test_a_release_before_the_derived_names_gets_the_names_it_reads(self):
        self.assertFalse(serve.derived_names("0.12.2"))
        self.assertTrue(serve.derived_names("0.12.3"))
        self.assertTrue(serve.derived_names(None))
        cmd = serve.server_cmd(serve.npx_launch("0.11.0"), pathlib.Path("/root"), 4811, 4040,
                               seed=False, derived=False)
        self.assertIn("--no-mcp-config", cmd)
        self.assertEqual(cmd[cmd.index("--server_root") + 1], "/root")
        self.assertEqual(cmd[cmd.index("--mcp_port") + 1], "4040")

    def test_a_second_server_gets_its_own_mcp_port(self):
        # Two Publishers on one machine (the model under test and the truth
        # server) collide on the default MCP port otherwise.
        cmd = serve.server_cmd(SERVER, pathlib.Path("/r2"), 4812, 4102,
                               seed=False)
        self.assertEqual(cmd[cmd.index("--mcp-port") + 1], "4102")


def a_set(toml: str, truth_package: bool = True) -> pathlib.Path:
    d = pathlib.Path(tempfile.mkdtemp(prefix="serve-set-"))
    (d / "set.json").write_text(json.dumps({"name": "s", "truthPackage": "s-truth"}))
    (d / "eval.toml").write_text(toml)
    (d / "pkg").mkdir()
    if truth_package:
        (d / "truth-package").mkdir()
    return d.resolve()


# Ports nothing uses. A test here starts only a dummy process, but a default port (4000, 4040) may be a
# person's own server, and a test must never take one for its own or wait on it.
TOML = """
[model]
environment = "examples"
package = "storefront"
repo = "pkg"
port = 47911
mcp_port = 47912
[truth]
port = 47913
mcp_port = 47914
"""


class Roles(unittest.TestCase):
    def test_the_model_role_serves_the_model_package(self):
        d = a_set(TOML)
        got = serve.role_config(serve.config.load(d), "model")
        self.assertEqual(got, {"frozenConfig": False, "environments": [
            {"name": "examples", "connections": [], "packages": [
                {"name": "storefront", "location": str((d / "pkg").resolve())}]}]})

    def test_the_model_role_takes_its_connections_and_destinations_from_the_environment_file(self):
        env = {"connections": [{"name": "lake", "type": "ducklake", "managed": True}],
               "storageDestinations": [{"name": "lake", "type": "ducklake"}]}
        d = a_set(TOML.replace('mcp_port = 47912', 'mcp_port = 47912\nenvironment_file = "env.json"'))
        (d / "env.json").write_text(json.dumps(env))
        (e,) = serve.role_config(serve.config.load(d), "model")["environments"]
        self.assertEqual((e["connections"], e["storageDestinations"]),
                         (env["connections"], env["storageDestinations"]))
        # Never the truth server's: it serves only the history package.
        (t,) = serve.role_config(serve.config.load(d), "truth")["environments"]
        self.assertEqual(t["connections"], [])
        self.assertNotIn("storageDestinations", t)
        # A key it does not know is refused, not dropped.
        (d / "env.json").write_text(json.dumps({"storageDestination": []}))
        with self.assertRaises(SystemExit) as e:
            serve.role_config(serve.config.load(d), "model")
        self.assertIn("got ['storageDestination']", str(e.exception))

    def test_the_truth_role_serves_only_the_truth_package(self):
        # This is the heredoc the tour README used to have people paste.
        d = a_set(TOML)
        got = serve.role_config(serve.config.load(d), "truth")
        self.assertEqual(got, {"frozenConfig": False, "environments": [
            {"name": "truth", "connections": [], "packages": [
                {"name": "s-truth",
                 "location": str((d / "truth-package").resolve())}]}]})

    def test_a_truth_package_inside_the_model_package_is_refused_by_both_roles(self):
        # The leak is the MODEL server serving the truth package's .malloy, so
        # refusing only the truth role would still leave it open.
        d = a_set(TOML + 'package_dir = "pkg/evals/truth"\n')
        (d / "pkg" / "evals" / "truth").mkdir(parents=True)
        for role in ("model", "truth"):
            with self.subTest(role=role):
                with self.assertRaises(SystemExit) as e:
                    serve.role_config(serve.config.load(d), role)
                self.assertIn("the model server serves it to the answerer",
                              str(e.exception))

    def test_a_truth_package_at_the_model_package_is_refused(self):
        d = a_set(TOML + 'package_dir = "pkg"\n')
        with self.assertRaises(SystemExit) as e:
            serve.role_config(serve.config.load(d), "truth")
        self.assertIn("the model server serves it to the answerer", str(e.exception))

    def test_a_truth_package_with_no_model_repo_is_refused_not_passed(self):
        d = a_set("[truth]\n")
        with self.assertRaises(SystemExit) as e:
            serve.role_config(serve.config.load(d), "truth")
        self.assertIn("names no model package directory", str(e.exception))

    def test_the_truth_role_needs_a_truth_section(self):
        d = a_set("[model]\nrepo = \"pkg\"\n")
        with self.assertRaises(SystemExit) as e:
            serve.main(["--role", "truth", "--set", str(d)])
        self.assertIn("has no [truth] section", str(e.exception))

    def test_a_keyless_server_says_it_ranks_lexically(self):
        self.assertIn("ranks get_context lexically", serve.retrieval_note({}))
        self.assertIn("lexically",
                      serve.retrieval_note({"EMBEDDING_API_KEY": "  "}))
        self.assertIsNone(serve.retrieval_note({"EMBEDDING_API_KEY": "k"}))

    def test_a_server_with_no_model_to_pick_the_fields_says_so(self):
        """Every search number of two paid runs was measured with no chat model configured, and nothing told
        the person who started the server. The harness does not refuse: it says it, where a person will see."""
        note = serve.picker_note({}, None)
        self.assertEqual(note, "  ! get_context is serving each target's top 3 measures and top 5 dimensions: no model "
                               "picks. Set PUBLISHER_RETRIEVAL_LLM_PROVIDER, _MODEL and _API_KEY to turn the picker on.")
        self.assertIsNone(serve.picker_note({"PUBLISHER_RETRIEVAL_LLM_PROVIDER": "anthropic"}, None))
        # The config file can name the model too (`retrieval.llm`).
        self.assertIsNone(serve.picker_note({}, {"retrieval": {"llm": {"provider": "openai", "model": "m"}}}))
        self.assertIsNotNone(serve.picker_note({"PUBLISHER_RETRIEVAL_LLM_PROVIDER": " "}, {"retrieval": {}}))

    def test_a_role_on_the_other_roles_port_is_refused(self):
        cfg = serve.config.load(a_set(TOML))
        err = serve.port_clash(cfg, "truth", 47911, 47914)
        self.assertIn("which the model server uses", err)
        self.assertIsNone(serve.port_clash(cfg, "truth", 47913, 47914))

    def test_a_changed_config_forces_init(self):
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        self.assertEqual(serve.write_config(root, {"a": 1}), (True, None))
        self.assertEqual(serve.write_config(root, {"a": 1})[0], False)
        self.assertEqual(serve.write_config(root, {"a": 2})[0], True)
        (root / serve.DB_NAME).write_text("")
        seed, why = serve.init_decision(root, reinit=False, config_changed=True)
        self.assertTrue(seed)
        self.assertIn("publisher.config.json changed", why)

    def test_a_store_with_no_config_file_is_re_read(self):
        """A store seeded by a start without --role has no file to compare."""
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        (root / serve.DB_NAME).write_text("")
        changed, _ = serve.write_config(root, {"a": 1})
        self.assertTrue(changed)
        self.assertTrue(serve.init_decision(root, False, changed)[0])

    def test_a_failed_start_puts_the_old_config_back(self):
        """So the next start still sees the change, and still passes --init."""
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        serve.write_config(root, {"a": 1})
        _, previous = serve.write_config(root, {"a": 2})
        serve.restore_config(root, previous)
        self.assertEqual(serve.write_config(root, {"a": 2})[0], True)

    def test_a_port_flag_that_disagrees_with_eval_toml_is_refused(self):
        d = a_set(TOML)
        with self.assertRaises(SystemExit) as e:
            serve.main(["--role", "model", "--set", str(d), "--port", "4999"])
        self.assertIn("every later step reads [model] port = 47911", str(e.exception))
        self.assertIn("Fix: set `port = 4999` under [model]", str(e.exception))

    def test_a_taken_mcp_port_is_refused_not_shared(self):
        # The REST port is free and the MCP port is not: the case `alive`
        # missed, where two servers ended up listening on one MCP port.
        d = a_set(TOML)
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        server = root / "pub" / "dist" / "server.mjs"
        server.parent.mkdir(parents=True)
        server.write_text("")
        with mock.patch.object(serve, "listening", side_effect=lambda p: p == 47912):
            with self.assertRaises(SystemExit) as e:
                serve.main(["--role", "model", "--set", str(d),
                            "--server-root", str(root),
                            "--publisher-dir", str(root / "pub")])
        self.assertIn("port 47912 is already in use", str(e.exception))
        self.assertIn("change `mcp_port` under [model]", str(e.exception))

    def test_listening_sees_a_bound_socket(self):
        import socket
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        s.listen()
        try:
            self.assertTrue(serve.listening(s.getsockname()[1]))
        finally:
            s.close()

    def test_listening_sees_a_server_on_the_other_loopback_address_only(self):
        import socket
        s = socket.socket(socket.AF_INET6)
        self.addCleanup(s.close)
        try:
            s.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            s.bind(("::1", 0))
        except OSError:
            self.skipTest("no IPv6 loopback here")
        s.listen()
        self.assertTrue(serve.listening(s.getsockname()[1]))

    def test_the_address_the_server_would_bind_is_tried_too(self):
        with mock.patch.dict(os.environ, {"PUBLISHER_HOST": "0.0.0.0", "PUBLISHER_MCP_HOST": "192.0.2.7"}), \
                mock.patch.object(serve.socket, "create_connection", side_effect=OSError) as tried:
            self.assertFalse(serve.listening(4999))
        self.assertEqual([c.args[0] for c in tried.call_args_list],
                         [("127.0.0.1", 4999), ("::1", 4999), ("192.0.2.7", 4999)])

    def test_a_relative_publisher_dir_is_resolved_before_use(self):
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        with mock.patch.object(serve, "alive", return_value=False):
            with self.assertRaises(SystemExit) as e:
                serve.main(["--server-root", str(root),
                            "--publisher-dir", "no/such/server"])
        self.assertIn(str(pathlib.Path("no/such/server").resolve()),
                      str(e.exception))

    def test_a_server_that_reports_init_failed_is_a_failed_start(self):
        """Its port can answer while storage failed; its own signal decides."""
        d = a_set(TOML)
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        (root / "publisher.log").write_text("PUBLISHER_INIT_FAILED from an earlier start\n")
        pub = pathlib.Path(tempfile.mkdtemp(prefix="serve-pub-"))
        (pub / "dist").mkdir()
        (pub / "dist" / "server.mjs").write_text("")
        says = [sys.executable, "-c",
                "import time; print('PUBLISHER_INIT_FAILED error=lock', flush=True); time.sleep(30)"]
        out = io.StringIO()
        with mock.patch.object(serve, "listening", return_value=False), \
             mock.patch.object(serve, "alive", return_value=True), \
             mock.patch.object(serve, "server_cmd", return_value=says), \
             contextlib.redirect_stdout(out):
            code = serve.main(["--role", "model", "--set", str(d), "--server-root", str(root),
                               "--publisher-dir", str(pub), "--wait", "5",
                               "--no-warm-retrieval"])
        self.assertEqual(code, 1, out.getvalue())
        self.assertIn("failed to initialise", out.getvalue())

    def test_a_start_that_never_answers_is_stopped_and_the_config_restored(self):
        """A timeout ends like a crash: nothing left running, the old config back."""
        d = a_set(TOML)
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        (root / "publisher.config.json").write_text('{"old": true}\n')
        pub = pathlib.Path(tempfile.mkdtemp(prefix="serve-pub-"))
        (pub / "dist").mkdir()
        (pub / "dist" / "server.mjs").write_text("")
        # A process that outlives --wait without binding, the way a stuck start does.
        stuck = [sys.executable, "-c", "import time; time.sleep(60)"]
        with mock.patch.object(serve, "listening", return_value=False), \
             mock.patch.object(serve, "alive", return_value=False), \
             mock.patch.object(serve, "server_cmd", return_value=stuck):
            code = serve.main(["--role", "model", "--set", str(d),
                               "--server-root", str(root),
                               "--publisher-dir", str(pub), "--wait", "1",
                               "--no-warm-retrieval"])
        self.assertEqual(code, 1)
        self.assertEqual((root / "publisher.config.json").read_text(),
                         '{"old": true}\n')
        self.assertFalse((root / "publisher.pid").exists())

    def test_watch_env_reaches_the_server_as_publisher_watch(self):
        """Watch mode is the one way an edit reaches a served package."""
        d = a_set(TOML)
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        pub = pathlib.Path(tempfile.mkdtemp(prefix="serve-pub-"))
        (pub / "dist").mkdir()
        (pub / "dist" / "server.mjs").write_text("")
        stuck = [sys.executable, "-c", "import time; time.sleep(60)"]
        seen = {}
        real_popen = serve.subprocess.Popen

        def spy(cmd, **kwargs):
            seen.update(kwargs["env"])
            return real_popen(cmd, **kwargs)

        with mock.patch.object(serve, "listening", return_value=False), \
             mock.patch.object(serve, "alive", return_value=False), \
             mock.patch.object(serve, "server_cmd", return_value=stuck), \
             mock.patch.object(serve.subprocess, "Popen", side_effect=spy):
            serve.main(["--role", "model", "--set", str(d),
                        "--server-root", str(root), "--publisher-dir", str(pub),
                        "--wait", "1", "--no-warm-retrieval",
                        "--watch-env", "evals"])
        self.assertEqual(seen.get("PUBLISHER_WATCH_ENVIRONMENTS"), "evals")
        self.assertEqual(seen.get("PUBLISHER_ROOT"), str(root.resolve()))


class WatchNote(unittest.TestCase):
    """Before 0.28.0, --watch-env mounts in place only on a start that seeds the store."""

    OLD = "0.27.0"

    def test_a_preserved_root_is_warned_on_an_older_release(self):
        note = serve.watch_note("evals", seed=False, version=self.OLD)
        self.assertIn("--reinit", note)
        self.assertIn("immutable version", note)

    def test_from_0_28_a_preserved_root_is_not(self):
        """0.28.0 serves a watched package from its source on any boot."""
        self.assertIsNone(serve.watch_note("evals", seed=False))
        self.assertIsNone(serve.watch_note("evals", seed=False, version="0.28.0"))

    def test_a_seeding_start_is_not(self):
        self.assertIsNone(serve.watch_note("evals", seed=True, version=self.OLD))

    def test_no_watch_env_is_not(self):
        self.assertIsNone(serve.watch_note(None, seed=False, version=self.OLD))

    def test_a_root_first_served_watching_gets_no_warning(self):
        """Paid run 9b: the warning told a conductor to pass --reinit on a root whose package was already
        mounted in place, a link to its folder. A copied package still warns."""
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        src = root / "src"
        src.mkdir()
        env = root / "publisher_data" / "evals"
        env.mkdir(parents=True)
        self.assertIsNotNone(serve.watch_note("evals", seed=False, root=root, version=self.OLD))  # no package yet
        (env / "pkg").symlink_to(src)
        self.assertIsNone(serve.watch_note("evals", seed=False, root=root, version=self.OLD))
        (env / "copied").mkdir()
        self.assertIsNotNone(serve.watch_note("evals", seed=False, root=root, version=self.OLD))


class WarmByDefault(unittest.TestCase):
    def test_the_model_role_warms_when_there_is_a_key(self):
        self.assertTrue(serve.warm_by_default("model", False, {"EMBEDDING_API_KEY": "k"}))

    def test_no_key_nothing_to_warm(self):
        self.assertFalse(serve.warm_by_default("model", False, {}))
        self.assertFalse(serve.warm_by_default("model", False, {"EMBEDDING_API_KEY": " "}))

    def test_the_flag_opts_out(self):
        self.assertFalse(serve.warm_by_default("model", True, {"EMBEDDING_API_KEY": "k"}))

    def test_the_truth_server_is_never_warmed(self):
        """Nothing ranks on it; the answerer never reaches it."""
        self.assertFalse(serve.warm_by_default("truth", False, {"EMBEDDING_API_KEY": "k"}))


class EmbeddingKeyNames(unittest.TestCase):
    def test_either_name_counts(self):
        self.assertTrue(serve.has_embedding_key({"PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY": "k"}))
        self.assertTrue(serve.has_embedding_key({"EMBEDDING_API_KEY": "k"}))
        self.assertFalse(serve.has_embedding_key({"PUBLISHER_RETRIEVAL_EMBEDDING_API_KEY": " "}))


class OldNode(unittest.TestCase):
    """A server that exits on an old Node says which Node, and which it needs."""

    def test_the_versions_are_named(self):
        log = ("PUBLISHER_UNSUPPORTED_NODE required=>=24 detected=v20.19.6\n"
               "Malloy Publisher supports Node.js 24 and newer\n")
        msg = serve.old_node(log)
        self.assertIn("needs Node >=24", msg)
        self.assertIn("v20.19.6", msg)

    def test_any_other_exit_is_not_blamed_on_node(self):
        self.assertIsNone(serve.old_node("Error: listen EADDRINUSE :::4851\n"))


class ServerEnv(unittest.TestCase):
    def test_the_logs_store_is_off_on_every_harness_server(self):
        # Even when the caller's shell turned it on.
        for derived in (True, False):
            env = serve.server_env({"PUBLISHER_LOGS_ENABLED": "true"},
                                   pathlib.Path("/r"), derived)
            self.assertEqual(env["PUBLISHER_LOGS_ENABLED"], "false")
        self.assertEqual(serve.server_env({}, pathlib.Path("/r"), True)["PUBLISHER_ROOT"], "/r")
        self.assertEqual(serve.server_env({}, pathlib.Path("/r"), False)["SERVER_ROOT"], "/r")


class ThePickerIsOnWhenItsSettingsAre(unittest.TestCase):
    """The owner's ruling of 2026-12-15: a server the harness starts picks with the server's model whenever
    the model's settings are in the environment. The harness passes them on by name, says which mode the
    server ended up in, and never prints a value that is a secret or names a project or a path."""
    VERTEX = {"PUBLISHER_RETRIEVAL_LLM_PROVIDER": "vertex", "PUBLISHER_RETRIEVAL_LLM_MODEL": "a-chat-model",
              "PUBLISHER_RETRIEVAL_LLM_PROJECT_ID": "my-project", "PUBLISHER_RETRIEVAL_LLM_LOCATION": "a-region",
              "GOOGLE_APPLICATION_CREDENTIALS": "/keys/adc.json"}

    def test_every_setting_of_the_model_reaches_the_model_server(self):
        every = {k: f"v-{n}" for n, k in enumerate(serve.PICKER_SETTINGS)}
        env = serve.server_env({**every, "OTHER": "x"}, pathlib.Path("/r"), True)
        for k, v in every.items():
            self.assertEqual(env[k], v, k)
        self.assertEqual(set(serve.PICKER_SETTINGS), {
            "PUBLISHER_RETRIEVAL_LLM_PROVIDER", "PUBLISHER_RETRIEVAL_LLM_MODEL", "PUBLISHER_RETRIEVAL_LLM_PROJECT_ID",
            "PUBLISHER_RETRIEVAL_LLM_LOCATION", "PUBLISHER_RETRIEVAL_LLM_API_KEY", "PUBLISHER_RETRIEVAL_LLM_BASE_URL",
            "PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE", "GOOGLE_APPLICATION_CREDENTIALS"})

    def test_the_truth_server_gets_no_model(self):
        # No answerer searches the truth server, and a model there would be paid for at every index build.
        # The Google credentials stay: a truth package may read a warehouse with them.
        env = serve.server_env({**self.VERTEX, "PUBLISHER_RETRIEVAL_LLM_API_KEY": "s3cret"}, pathlib.Path("/r"), True,
                               picker=False)
        self.assertEqual([k for k in env if k.startswith("PUBLISHER_RETRIEVAL_LLM_")], [])
        self.assertEqual(env["GOOGLE_APPLICATION_CREDENTIALS"], "/keys/adc.json")

    def test_the_start_says_the_model_is_on_and_prints_no_secret_project_or_path(self):
        env = {**self.VERTEX, "PUBLISHER_RETRIEVAL_LLM_API_KEY": "s3cret", "PUBLISHER_RETRIEVAL_LLM_BASE_URL": "https://h/v1"}
        line = serve.picker_line(env, None)
        self.assertEqual(line, "  the server's model picks the fields of get_context answers: vertex, a-chat-model "
                               "(also set: PUBLISHER_RETRIEVAL_LLM_PROJECT_ID, PUBLISHER_RETRIEVAL_LLM_LOCATION, "
                               "PUBLISHER_RETRIEVAL_LLM_API_KEY, PUBLISHER_RETRIEVAL_LLM_BASE_URL, "
                               "GOOGLE_APPLICATION_CREDENTIALS)")
        for value in ("s3cret", "my-project", "a-region", "/keys/adc.json", "https://h/v1"):
            self.assertNotIn(value, line)
        # Named in the config file instead: said as that, with no value read from the environment.
        self.assertEqual(serve.picker_line({}, {"retrieval": {"llm": {"provider": "openai", "model": "m"}}}),
                         "  the server's model picks the fields of get_context answers: openai, m (from "
                         "publisher.config.json)")
        # With none, the line a person already knows, and the server starts all the same.
        self.assertEqual(serve.picker_line({}, None), serve.picker_note({}, None))
        self.assertIn("no model picks", serve.picker_line({"PUBLISHER_RETRIEVAL_LLM_MODEL": "m"}, None))

    def answers(self, *payloads):
        sent = []
        it = iter(payloads)

        def call(url, tool, args, timeout=None, headers=None):
            sent.append((url, tool, args))
            return next(it)
        return call, sent

    def test_the_readiness_line_says_the_mode_the_server_ended_up_in(self):
        on = {"retrieval": "semantic", "judge_model": "vertex/a-chat-model", "ranking": "relevance", "sources": []}
        call, sent = self.answers({"retrieval": "indexing"}, on)
        mode, line = serve.search_mode_line(4987, "e", "p", self.VERTEX, None, call=call, pause=0)
        self.assertEqual((mode, line), ("semantic+model", "  search mode: semantic+model (ranked by embeddings, fields "
                                                         "picked by the server's model vertex/a-chat-model)"))
        self.assertEqual([(u, t) for u, t, _ in sent], [("http://localhost:4987/mcp", "get_context")] * 2)
        # No settings: lexical, top hits only.
        some = [{"entities": [{"entity_id": "measure:s:f"}]}]
        call, _ = self.answers({"retrieval": "lexical", "judge_model": "off", "sources": some})
        self.assertEqual(serve.search_mode_line(4987, "e", "p", {}, None, call=call, pause=0),
                         ("lexical", "  search mode: lexical (ranked by keywords, top hits only: no model picks)"))
        # A search that returned no field had nothing to pick from: its answer names no model on any server.
        call, _ = self.answers({"retrieval": "semantic", "judge_model": "off", "sources": []})
        mode, line = serve.search_mode_line(4987, "e", "p", self.VERTEX, None, call=call, pause=0)
        self.assertEqual(mode, "semantic")
        self.assertIn("this search returned no field, so its answer does not say whether the server's model picks", line)

    def test_settings_that_are_set_and_a_model_that_did_not_pick_is_said_plainly(self):
        # A dead key: the server starts, ranks, and its model's step does not answer. Not a refusal: a line.
        off = {"retrieval": "semantic", "judge_model": "vertex/a-chat-model", "ranking": "search", "sources": [],
               "warnings": ["The final ranking step did not answer."]}
        call, _ = self.answers(off)
        mode, line = serve.search_mode_line(4987, "e", "p", self.VERTEX, None, call=call, pause=0)
        self.assertEqual(mode, "semantic+model")
        self.assertIn("! search mode: semantic+model", line)
        self.assertIn("the model's settings are set and its picking step did not answer", line)
        self.assertIn("check its key", line)
        # Settings set, and the answer names no model: the server did not take them.
        call, _ = self.answers({"retrieval": "lexical", "judge_model": "off",
                                "sources": [{"entities": [{"entity_id": "measure:s:f"}]}]})
        mode, line = serve.search_mode_line(4987, "e", "p", self.VERTEX, None, call=call, pause=0)
        self.assertEqual(mode, "lexical")
        self.assertIn("! search mode: lexical", line)
        self.assertIn("the model's settings are set and the answer names no model", line)

    def test_a_start_passes_the_settings_on_and_says_the_mode_and_prints_no_secret(self):
        # End to end with a fake server: a process that says it is ready, and a get_context that answers
        # as a server whose model picked.
        import run_baseline
        d = a_set(TOML)
        root = pathlib.Path(tempfile.mkdtemp(prefix="serve-root-"))
        pub = pathlib.Path(tempfile.mkdtemp(prefix="serve-pub-"))
        (pub / "dist").mkdir()
        (pub / "dist" / "server.mjs").write_text("")
        ready = [sys.executable, "-c", "import time; print('PUBLISHER_READY load_errors=0', flush=True); time.sleep(30)"]
        seen, asked = {}, []
        real_popen = serve.subprocess.Popen

        def spy(cmd, **kwargs):
            seen.update(kwargs["env"])
            return real_popen(cmd, **kwargs)

        def answer(url, tool, args, timeout=None, headers=None):
            asked.append((url, args["scopes"]))
            return {"retrieval": "lexical", "judge_model": "vertex/a-chat-model", "ranking": "relevance", "sources": []}
        env = {**self.VERTEX, "PUBLISHER_RETRIEVAL_LLM_API_KEY": "s3cret"}
        out = io.StringIO()
        try:
            with mock.patch.dict(os.environ, env), mock.patch.object(serve, "listening", return_value=False), \
                 mock.patch.object(serve, "alive", return_value=True), mock.patch.object(serve, "server_cmd", return_value=ready), \
                 mock.patch.object(serve.subprocess, "Popen", side_effect=spy), \
                 mock.patch.object(run_baseline, "mcp_call", answer), contextlib.redirect_stdout(out):
                code = serve.main(["--role", "model", "--set", str(d), "--server-root", str(root),
                                   "--publisher-dir", str(pub), "--wait", "20", "--no-warm-retrieval"])
        finally:
            pid = json.loads((root / "publisher.pid").read_text())["pid"] if (root / "publisher.pid").exists() else None
            if pid:
                os.killpg(pid, signal.SIGTERM)
        said = out.getvalue()
        self.assertEqual(code, 0, said)
        for k, v in env.items():
            self.assertEqual(seen.get(k), v, k)
        self.assertIn("the server's model picks the fields of get_context answers: vertex, a-chat-model", said)
        self.assertIn("  search mode: lexical+model (ranked by keywords, fields picked by the server's model "
                      "vertex/a-chat-model)", said)
        self.assertLess(said.index("serving: "), said.index("search mode: "))
        self.assertEqual(len(asked), 1)
        for value in ("s3cret", "my-project", "a-region", "/keys/adc.json"):
            self.assertNotIn(value, said)

    def test_a_server_that_never_ranks_the_probe_says_the_mode_was_not_read(self):
        call, sent = self.answers(*[{"retrieval": "indexing"}] * 3)
        mode, line = serve.search_mode_line(4987, "e", "p", {}, None, call=call, pause=0, tries=3)
        self.assertEqual((mode, len(sent)), ("", 3))
        self.assertIn("search mode not read", line)

        def boom(url, tool, args, timeout=None, headers=None):
            raise OSError("refused")
        self.assertIn("search mode not read", serve.search_mode_line(4987, "e", "p", {}, None, call=boom, pause=0, tries=2)[1])


if __name__ == "__main__":
    unittest.main(verbosity=1)
