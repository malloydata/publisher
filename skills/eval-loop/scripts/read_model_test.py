"""The model reader (DI2): a script checks the agent's claims and stores what holds, under the Subject."""
import contextlib
import io
import json
import pathlib
import shutil
import tempfile
import types
import unittest
from unittest import mock

import agent_harness
import read_model as rm
from boxes import diagnose_rules, fixtures, pin
from boxes.store import Store

MODEL = """source: order_items is duckdb.table('order_items.parquet') extend {
  measure:
    total_sales is sale_price.sum()
    revenue is   sale_price.sum()
  #(doc) Count customers: `run: order_items -> { aggregate: customer_count is count(customer) }`
  measure: customer_count is count(customers.customer_id)
}
"""


def compiles(text):
    return (None, "compile error: 'customer' is not defined") if "count(customer)" in text else ("select 1", None)


class Claims(unittest.TestCase):
    def reply(self, *findings):
        return rm.check({"findings": list(findings)}, MODEL, compiles)

    def test_a_shared_expression_is_confirmed_only_when_both_are_quoted_and_equal(self):
        same = {"code": "CONFLICTING-DEFINITIONS", "fields": ["measure:order_items:total_sales"],
                "what": "two names for one sum",
                "claim": {"kind": "same_expression",
                          "definitions": ["total_sales is sale_price.sum()", "revenue is sale_price.sum()"]}}
        (got,) = self.reply(same)
        self.assertEqual(got["checked"], "confirmed")
        other = {**same, "claim": {"kind": "same_expression",
                                   "definitions": ["total_sales is sale_price.sum()", "revenue is cost.sum()"]}}
        self.assertEqual(self.reply(other)[0]["checked"], "refuted")

    def test_an_example_that_does_not_compile_is_confirmed_by_the_compiler(self):
        bad = {"code": "MISLED", "fields": ["measure:order_items:customer_count"], "what": "its example fails",
               "claim": {"kind": "example_fails",
                         "example": "run: order_items -> { aggregate: customer_count is count(customer) }"}}
        self.assertEqual(self.reply(bad)[0]["checked"], "confirmed")
        # An example not quoted from the model is refuted, whatever it does.
        made_up = {**bad, "claim": {"kind": "example_fails", "example": "run: x -> { aggregate: count(customer) }"}}
        self.assertEqual(self.reply(made_up)[0]["checked"], "refuted")

    def test_a_quote_is_kept_unchecked_and_a_code_outside_the_list_is_refuted(self):
        q = {"code": "AMBIGUOUS", "fields": [], "what": "no default between two sales",
             "claim": {"kind": "quote", "text": "measure: total_sales"}}
        self.assertEqual(self.reply(q)[0]["checked"], "not checked by a script")
        self.assertEqual(self.reply({**q, "code": "SYNTAX"})[0]["checked"], "refuted")
        self.assertEqual(set(diagnose_rules.MODEL_READER_CODES) <= set(diagnose_rules.CODES), True)

    def test_what_holds_is_stored_with_the_subject_as_its_parent_and_its_group(self):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        checked = self.reply(
            {"code": "MISLED", "fields": ["measure:order_items:customer_count"], "what": "its example fails",
             "claim": {"kind": "example_fails",
                       "example": "run: order_items -> { aggregate: customer_count is count(customer) }"}},
            {"code": "CONFLICTING-DEFINITIONS", "fields": [], "what": "x",
             "claim": {"kind": "same_expression", "definitions": ["a is b", "c is d"]}})
        fs = rm.findings(checked, fixtures.SUBJECT.id, at="2026-12-13T00:00:00Z")
        self.assertEqual([(f.code, f.failure_group, f.parents()) for f in fs],
                         [("MISLED", "X11", [fixtures.SUBJECT.id])])
        st = Store(d, "p")
        st.write_findings(fixtures.SUBJECT.id, fs, batch=f"model_{fixtures.SUBJECT.id}")
        self.assertEqual(st.model_findings(fixtures.SUBJECT.id), fs)
        self.assertEqual(rm.lines(fs), ["X11 MISLED: measure:order_items:customer_count: its example fails (confirmed)"])

    def test_the_request_names_the_codes_and_the_skill(self):
        self.assertIn("malloy-review", rm.REQUEST)
        self.assertIn('"claim"', rm.REQUEST)

    def test_the_request_asks_for_what_paid_run_6_showed_matters(self):
        # The reader missed two `customer_count` measures, both "Distinct customers", that return 1,000 and
        # 974; `total_sales` with no word on cancelled lines; and a doc the model's own rows contradict.
        for words in ("one name, one label or one description", "does not say which rows it counts",
                      "the model's own filters or joins contradict", '"kind": "different_numbers"'):
            self.assertIn(words, rm.REQUEST)
        # It formats: the braces of the example queries are escaped.
        text = rm.REQUEST.format(skills_dir="S", files="model/a.malloy", codes="- `MISLED`", environment="e",
                                 package="p")
        self.assertIn("run: <source> -> { aggregate: n is <the first field> }", text)


TWO_COUNTS = {"code": "CONFLICTING-DEFINITIONS",
              "fields": ["measure:customers:customer_count", "measure:order_items:customer_count"],
              "what": "two measures named customer_count, both described as distinct customers",
              "claim": {"kind": "different_numbers",
                        "queries": ["run: customers -> { aggregate: n is customer_count }",
                                    "run: order_items -> { aggregate: n is customer_count }"]}}


class DifferentNumbers(unittest.TestCase):
    """The reader has no query tool: it names two queries, and the script runs both for free."""

    def checked(self, finding, answers):
        sent = []

        def run_on(text):
            sent.append(text)
            return answers[len(sent) - 1]
        (got,) = rm.check({"findings": [finding]}, MODEL, compiles, run_on)
        return got, sent

    def test_two_queries_that_differ_are_confirmed_with_both_numbers(self):
        got, sent = self.checked(TWO_COUNTS, [{"rows": [{"n": 1000}]}, {"rows": [{"n": 974}]}])
        self.assertEqual((got["checked"], got["check_why"]), ("confirmed", "they differ: 1000 against 974"))
        self.assertEqual(sent, TWO_COUNTS["claim"]["queries"])

    def test_two_queries_that_agree_refute_the_claim_whatever_the_column_is_called(self):
        got, _ = self.checked(TWO_COUNTS, [{"rows": [{"n": 1000}]}, {"rows": [{"customers": 1000.0}]}])
        self.assertEqual((got["checked"], got["check_why"]), ("refuted", "both return 1000"))
        self.assertEqual(rm.findings([got], "sb-1"), [])

    def test_a_query_that_does_not_run_proves_nothing_so_the_claim_is_kept_unchecked(self):
        # An error carries no evidence either way: it is not the same as the two numbers agreeing.
        got, sent = self.checked(TWO_COUNTS, [{"rows": [{"n": 1000}]}, {"rows": None, "error": "HTTP 424: no field"}])
        self.assertEqual(got["checked"], "not checked by a script")
        self.assertEqual(got["check_why"], "query 2 did not run: HTTP 424: no field")
        self.assertEqual(len(rm.findings([got], "sb-1")), 1)

    def test_a_query_over_a_raw_table_is_refused_and_never_sent(self):
        raw = {**TWO_COUNTS, "claim": {"kind": "different_numbers", "queries": [
            "run: duckdb.table('customers.parquet') -> { aggregate: n is count() }",
            "run: customers -> { aggregate: n is customer_count }"]}}
        got, sent = self.checked(raw, [])
        self.assertEqual((got["checked"], sent), ("refuted", []))
        self.assertIn(".table(", got["check_why"])
        one = {**TWO_COUNTS, "claim": {"kind": "different_numbers", "queries": ["run: customers -> { select: * }"]}}
        self.assertEqual(self.checked(one, [])[0]["check_why"], "the claim names no two queries")

    def test_with_no_server_to_run_on_it_is_kept_unchecked(self):
        (got,) = rm.check({"findings": [TWO_COUNTS]}, MODEL, compiles)
        self.assertEqual(got["checked"], "not checked by a script")


COPIES = {"code": "REACHABLE-WRONG-ROUTE", "fields": ["source:overview", "source:scoped_orders"],
          "what": "overview and scoped_orders are built on order_items, and the package publishes all three",
          "claim": {"kind": "published_copy", "built_on": "order_items", "sources": ["overview", "scoped_orders"]}}


class PublishedCopy(unittest.TestCase):
    """A source built on another source, both published: the reader reads the files for which is built
    on which, and the script reads the served model for which are published."""
    DEFS = {"order_items": {"parent": None}, "overview": {"parent": "order_items"},
            "scoped_orders": {"parent": "order_items"}, "tiles": {"parent": "overview"},
            "customers": {"parent": None}}

    def checked(self, finding, published, defs=None):
        (got,) = rm.check({"findings": [finding]}, MODEL, compiles,
                          surface_of=lambda: (defs or self.DEFS, set(published)))
        return got["checked"], got["check_why"]

    def test_sources_built_on_a_published_source_and_published_too_are_confirmed(self):
        # Every published source built on it is named, through another source too, claimed or not.
        self.assertEqual(self.checked(COPIES, {"order_items", "overview", "scoped_orders", "tiles", "customers"}),
                         ("confirmed", "the served model publishes order_items and, built on it, overview, "
                                       "scoped_orders, tiles"))

    def test_a_curated_package_refutes_it_from_what_the_server_publishes(self):
        # An index.malloy that exports only order_items: the files still declare the sources, and the
        # served model publishes none of them. Read from the server, not guessed from the files.
        state, why = self.checked(COPIES, {"order_items", "customers"})
        self.assertEqual(state, "refuted")
        self.assertEqual(why, "the served model publishes none of the sources built on order_items (overview, "
                              "scoped_orders, tiles)")
        self.assertEqual(self.checked(COPIES, {"overview"})[1], "the served model does not publish order_items")

    def test_a_source_the_files_do_not_declare_on_it_refutes_the_claim(self):
        wrong = {**COPIES, "claim": {**COPIES["claim"], "sources": ["customers"]}}
        self.assertEqual(self.checked(wrong, {"order_items", "customers"}),
                         ("refuted", "the model's files do not declare customers on order_items"))
        self.assertEqual(self.checked({**COPIES, "claim": {"kind": "published_copy"}}, set())[0], "refuted")

    def test_with_no_server_to_read_it_is_kept_unchecked(self):
        (got,) = rm.check({"findings": [COPIES]}, MODEL, compiles)
        self.assertEqual(got["checked"], rm.UNCHECKED)

        def down():
            raise OSError("connection refused")
        (got,) = rm.check({"findings": [COPIES]}, MODEL, compiles, surface_of=down)
        self.assertEqual((got["checked"], got["check_why"]),
                         (rm.UNCHECKED, "the published sources could not be read: connection refused"))

    def test_it_is_stored_as_a_wrong_route_left_reachable_whose_fix_is_a_curate_edit(self):
        checked = rm.check({"findings": [COPIES]}, MODEL, compiles,
                           surface_of=lambda: (self.DEFS, {"order_items", "overview", "scoped_orders"}))
        (f,) = rm.findings(checked, "sb-1")
        self.assertEqual((f.code, f.owner, f.failure_group), ("REACHABLE-WRONG-ROUTE", "model", "X9"))
        self.assertEqual(diagnose_rules.FAILURE_GROUPS["X9"]["fix"], "Curate")
        self.assertIn("X9 REACHABLE-WRONG-ROUTE: source:overview, source:scoped_orders", rm.lines([f])[0])

    def test_the_request_asks_for_it_and_says_a_script_reads_the_served_model(self):
        for words in ("Look in particular for these four", "A source built on another source of the package",
                      "it has no\n  `index.malloy` at its root", '"kind": "published_copy"',
                      "A script reads the served model for\n  whether each is published"):
            self.assertIn(words, rm.REQUEST)
        text = rm.REQUEST.format(skills_dir="S", files="model/a.malloy", codes="- `MISLED`", environment="e",
                                 package="p")
        self.assertIn("`source: tiles is orders extend { ... }`", text)
        self.assertIn("published_copy", rm.CLAIMS)


class TheCall(unittest.TestCase):
    """What the agent call costs and holds: paid run 6's reader printed and stored no cost, kept no
    transcript, and held Bash."""

    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp, True)
        repo = self.tmp / "pkg"
        repo.mkdir()
        (repo / "m.malloy").write_text(MODEL)
        self.record = self.tmp / "opt"
        self.record.mkdir()
        server = types.SimpleNamespace(repo=repo, environment="e", package=fixtures.SUBJECT.package,
                                       publisher="http://p", model_path="m.malloy", mcp_url="http://m/mcp")
        for target, name, value in ((rm, "SERVER", lambda set_dir, publisher=None: server),
                                    (rm, "COMPILE", lambda *a: ("select 1", None)),
                                    (rm, "QUERY", lambda url, env, pkg, path, text: {
                                        "rows": [{"n": 974 if "order_items" in text else 1000}]}),
                                    (pin, "server_of", lambda set_dir: server),
                                    (pin, "subject", lambda s: fixtures.SUBJECT),
                                    # What the server lists now: a tool it gained since the known list.
                                    (agent_harness, "mcp_tool_names", lambda url, timeout=10: (
                                        "get_context", "compile_model", "execute_query", "a_tool_gained_since"))):
            patch = mock.patch.object(target, name, value)
            patch.start()
            self.addCleanup(patch.stop)

    def spawn(self, **left):
        seen = {}

        def fake(prompt, **kw):
            seen.update(kw, prompt=prompt)
            if kw.get("save_transcript"):
                kw["save_transcript"].parent.mkdir(parents=True, exist_ok=True)
                kw["save_transcript"].write_text('{"type": "result"}\n')
            return types.SimpleNamespace(text="Read it.\n" + json.dumps({"findings": [TWO_COUNTS]}),
                                         **{"cost_usd": 0.83, "num_turns": 9, "events": [], **left})
        return fake, seen

    def test_the_command_line_gives_the_reader_its_tools_and_no_other(self):
        seen = {}

        def fake_cli(cmd, **k):
            seen["cmd"] = cmd
            return [agent_harness_init(["Read", "Grep", "Glob"])], "{}", "", 1, 0.0
        with mock.patch.object(agent_harness, "run_cli", fake_cli):
            rm.ask(self.tmp, self.tmp / "work")
        cmd = seen["cmd"]
        # No built-in but these three exists in its session; the edit and shell tools are blocked by name too.
        self.assertEqual(cmd[cmd.index("--tools") + 1:cmd.index("--allowedTools")], ["Read", "Grep", "Glob"])
        denied = cmd[cmd.index("--disallowedTools") + 1:cmd.index("--strict-mcp-config")]
        for tool in ("Bash", "Edit", "Write", "NotebookEdit", "Task", "WebFetch"):
            self.assertIn(tool, denied)
        allowed = cmd[cmd.index("--allowedTools") + 1:cmd.index("--add-dir")]
        self.assertEqual(sorted(allowed), sorted(["mcp__publisher__get_context", "mcp__publisher__compile_model",
                                                  "Read", "Grep", "Glob"]))
        # Paid run 7: the session listed all thirteen Publisher tools, and 4 of the reader's 13 turns went
        # on execute_query calls that were refused. Every Publisher tool but its two is removed by name:
        # the ones this server is known to offer, and one it lists now that the known list does not hold.
        import run_baseline
        mcp = sorted(t for t in denied if t.startswith("mcp__"))
        self.assertEqual(mcp, sorted(f"mcp__publisher__{t}" for t in (
            *(set(run_baseline.PUBLISHER_MCP_TOOLS) - {"get_context", "compile_model"}), "a_tool_gained_since")))
        self.assertIn("mcp__publisher__execute_query", denied)
        for own in ("mcp__publisher__get_context", "mcp__publisher__compile_model"):
            self.assertNotIn(own, denied)   # deny beats allow: one of its own here would be lost

    def test_every_publisher_tool_is_the_readers_or_removed(self):
        # With a server that lists nothing, the known list alone still leaves the reader its two.
        import run_baseline
        with mock.patch.object(agent_harness, "mcp_tool_names", lambda url, timeout=10: ()):
            denied = rm.mcp_denied("http://m/mcp")
        self.assertEqual({t.split("__")[-1] for t in denied} | set(rm.MCP_TOOLS), set(run_baseline.PUBLISHER_MCP_TOOLS))
        self.assertEqual({t.split("__")[-1] for t in denied} & set(rm.MCP_TOOLS), set())
        self.assertEqual(sorted(t for t in rm.TOOLS if t.startswith("mcp__")),
                         sorted(f"mcp__publisher__{t}" for t in rm.MCP_TOOLS))

    def test_a_state_that_cannot_be_read_is_refused_before_the_agent_is_paid(self):
        (self.record / "state.json").write_text('{"workflow": "2612')
        calls = []
        rm.SPAWN = lambda *a, **kw: calls.append(a)
        self.addCleanup(setattr, rm, "SPAWN", None)
        with self.assertRaises(SystemExit) as e:
            rm.read(self.tmp, self.record, work=self.tmp / "work")
        self.assertIn("is not valid JSON", str(e.exception))
        self.assertEqual(calls, [])

    def test_the_cost_and_the_transcript_are_kept_in_the_reading_note_with_the_open_workflow(self):
        (self.record / "state.json").write_text(json.dumps({"workflow": "261213095612_117e4b"}))
        rm.SPAWN, seen = self.spawn()
        self.addCleanup(setattr, rm, "SPAWN", None)
        fs, refuted, call = rm.read(self.tmp, self.record, work=self.tmp / "work")
        self.assertEqual([f.code for f in fs], ["CONFLICTING-DEFINITIONS"])
        self.assertEqual(fs[0].items[0]["check_why"], "they differ: 1000 against 974")
        note = json.loads(rm.reading_file(self.record, fixtures.SUBJECT.id).read_text())
        self.assertEqual((note["cost_usd"], note["turns"], note["workflow"]), (0.83, 9, "261213095612_117e4b"))
        self.assertTrue(note["transcript"].startswith("model-reader/reading-"))
        self.assertTrue((self.record / note["transcript"]).is_file())
        self.assertEqual(seen["builtins"], rm.BUILTINS)
        self.assertEqual(rm.cost_said(call), "$0.83, 9 turns")
        # Its rows carry the workflow run's id. A resume on another machine reads the subject; the note, which says
        # that this model was read, stays on this machine.
        self.assertEqual({r["workflow_run_id"] for t in ("subject", "finding", "finding_item")
                          for r in Store(self.record, "").rows(t)}, {"261213095612_117e4b"})
        # Read again in the same workflow run: the note keeps what both calls cost.
        rm.read(self.tmp, self.record, work=self.tmp / "work2")
        note = json.loads(rm.reading_file(self.record, fixtures.SUBJECT.id).read_text())
        self.assertEqual((note["cost_usd"], note["calls"]), (1.66, 2))
        self.assertEqual([n["subject"] for n in rm.read_in(self.record, "261213095612_117e4b")], [fixtures.SUBJECT.id])
        self.assertEqual(rm.read_in(self.record, "another_run"), [])

    def test_the_command_prints_the_cost_and_a_tool_the_session_should_not_have_held(self):
        rm.SPAWN, _ = self.spawn(events=[agent_harness_init(["Read", "Bash", "mcp__publisher__get_context"])])
        self.addCleanup(setattr, rm, "SPAWN", None)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = rm.main(["ask", "--set", str(self.tmp), "--record", str(self.record), "--work", str(self.tmp / "w")])
        self.assertEqual(rc, 0)
        self.assertIn("1 finding(s) stored, 0 claim(s) refuted; the agent call: $0.83, 9 turns", out.getvalue())
        self.assertIn("! the reader's session held tools that are not its own: Bash", out.getvalue())
        self.assertIn("transcript: ", out.getvalue())

    def test_a_reply_checked_from_a_file_has_no_cost_and_no_workflow(self):
        reply = self.tmp / "reply.json"
        reply.write_text(json.dumps({"findings": []}))
        with contextlib.redirect_stdout(io.StringIO()):
            rm.main(["check", "--set", str(self.tmp), "--record", str(self.record), "--reply", str(reply)])
        note = json.loads(rm.reading_file(self.record, fixtures.SUBJECT.id).read_text())
        self.assertEqual((note["cost_usd"], note["transcript"], note["workflow"]), (None, None, None))
        self.assertEqual(rm.cost_said({"cost_usd": None}), "cost not reported by the agent")


def agent_harness_init(tools):
    return {"type": "system", "subtype": "init", "tools": list(tools)}


if __name__ == "__main__":
    unittest.main()
