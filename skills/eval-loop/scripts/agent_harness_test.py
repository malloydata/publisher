#!/usr/bin/env python3
"""Tests for the fence every spawned eval agent runs behind.

Two things go wrong here silently, and both went wrong: a tool the agent
should not hold, and an MCP server it should not reach. Neither shows up in a
transcript as an error, so neither is caught by anything except an assertion
about the command that was built. `check_contamination.py` reads the ANSWERER's
transcript, so a judge or a clustering agent that reached an outside oracle
leaves nothing behind that anyone looks at.
"""
import argparse
import contextlib
import inspect
import io
import pathlib
import shutil
import sys
import tempfile
import time
import unittest
import urllib.error
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
import agent_harness as ah  # noqa: E402
import run_baseline as rb  # noqa: E402
from boxes import pin_rules  # noqa: E402
from boxes import measure_answer as ma  # noqa: E402

SKILLS_ROOT = HERE.parent.parent


def spawn_cmd(**kw) -> list[str]:
    """The argv `spawn_agent` would exec, without execing it."""
    with mock.patch.object(ah, "run_cli",
                           return_value=([], "{}", "", 1, 0.0)) as run:
        ah.spawn_agent("q", skills=["eval-judge"], skills_root=SKILLS_ROOT,
                       model="sonnet", **kw)
    return run.call_args.args[0]


class CliCheck(unittest.TestCase):
    """The CLI is checked before the first paid call, once per process."""

    def cli(self, flags):
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d)
        f = d / "claude"
        f.write_text(f"""#!/bin/sh
echo "$1" >> {d}/calls
case "$1" in
  --help) echo "{' '.join(flags)}";;
  --version) echo "1.0.0 (Claude Code)";;
  *) echo '{{"type": "system", "subtype": "init", "model": "claude-sonnet-4-5"}}';;
esac
""")
        f.chmod(0o755)
        return d

    def run_twice(self, d, model="opus"):
        err = io.StringIO()
        with mock.patch.dict("os.environ", {"PATH": f"{d}:/usr/bin:/bin"}), contextlib.redirect_stderr(err):
            for _ in range(2):
                ah.run_cli(["claude", "-p", "q", "--model", model], cwd=str(d), timeout=30)
        return err.getvalue(), (d / "calls").read_text().split()

    def test_a_cli_without_a_needed_flag_is_refused_before_any_call(self):
        d = self.cli([f for f in ah.NEEDED_FLAGS if f != "--restricted"])
        with self.assertRaises(SystemExit) as got:
            self.run_twice(d)
        said = str(got.exception)
        for part in (str(d / "claude"), "1.0.0", "has no --restricted,", "claude update"):
            self.assertIn(part, said)
        self.assertNotIn("-p", (d / "calls").read_text().split())

    def test_a_good_cli_is_asked_once_and_another_model_is_said_once(self):
        ah._MODEL_WARNED.clear()
        err, calls = self.run_twice(self.cli(ah.NEEDED_FLAGS))
        self.assertEqual(calls, ["--help", "--version", "-p", "-p"])
        self.assertEqual(err.count("asked claude for the model opus and it ran on claude-sonnet-4-5"), 1)

    def test_what_counts_as_another_model(self):
        for asked, used, differs in (
                ("opus", "claude-opus-5-6", False), ("opus", "claude-sonnet-5", True),
                ("claude-opus-5-6", "claude-opus-4-1-20250805", True),
                ("claude-opus-5-6", "claude-opus-5-6[1m]", False),
                ("claude-sonnet-4", "claude-sonnet-4-20250514", False),
                ("claude-3-5-sonnet-20241022", "us.anthropic.claude-3-5-sonnet-20241022-v2:0", False),
                ("my-gateway-model", "claude-opus-5-6", False), ("opus", None, False)):
            self.assertEqual(ah.model_differs(asked, used), differs, (asked, used))


def claude_cmd(**kw) -> list[str]:
    """The argv `run_baseline.claude` would exec."""
    with mock.patch.object(ah, "run_cli",
                           return_value=([], "", "", 1, 0.0)) as run:
        ah.claude("q", str(HERE), "sonnet", **kw)
    return run.call_args.args[0]


class StrictMcpConfig(unittest.TestCase):
    """`--strict-mcp-config` is what confines an agent to the servers named on
    its own command line. Gating it on there BEING a config read "no config" as
    "no restriction", and the agents called with no MCP at all -- the judge,
    the clustering agent, the coverage judge -- inherited the operator's
    account-level connectors: a live `execute_query` against real workspaces,
    plus Gmail send and Drive share."""

    def test_spawn_with_no_mcp_still_restricts(self):
        cmd = spawn_cmd(mcp_url=None)
        self.assertIn("--strict-mcp-config", cmd)
        self.assertNotIn("--mcp-config", cmd)

    def test_spawn_with_an_mcp_url_names_its_config(self):
        cmd = spawn_cmd(mcp_url="http://localhost:4040/mcp")
        self.assertIn("--strict-mcp-config", cmd)
        self.assertIn("--mcp-config", cmd)

    def test_the_judge_arm_restricts(self):
        # run_baseline.py calls the judge with mcp=None explicitly.
        cmd = claude_cmd(mcp=None, skills=False)
        self.assertIn("--strict-mcp-config", cmd)
        self.assertNotIn("--mcp-config", cmd)

    def test_the_answerer_arm_names_its_config(self):
        cmd = claude_cmd(mcp="/tmp/mcp.json", skills=False)
        self.assertIn("--strict-mcp-config", cmd)
        self.assertEqual(cmd[cmd.index("--mcp-config") + 1], "/tmp/mcp.json")

    def test_the_coverage_judge_restricts(self):
        import check_coverage as cc
        a = argparse.Namespace(agent_model="sonnet", set_dir=HERE,
                               timeout=1, retries=0, publisher=None)
        with mock.patch.object(cc, "run_cli",
                               return_value=([], "", "", 1, 0.0)) as run:
            cc.judge_case({"qid": "q", "question": "?"}, "source: s is x",
                          a, cc.verdicts())
        cmd = run.call_args.args[0]
        self.assertIn("--strict-mcp-config", cmd)
        self.assertNotIn("--mcp-config", cmd)


class TheFence(unittest.TestCase):
    """One definition of the deny-list. It was two -- 28 names for the
    answerer, 2 for everything spawned through `spawn_agent` -- so the agent
    under measurement was confined and the instrumentation scoring it was
    not."""

    def test_every_spawned_agent_is_denied_the_dangerous_tools(self):
        # Each of these was measured as GRANTED to the clustering agent on
        # 2026-09-08. `Task` spawns a sub-agent confined by nothing;
        # `ReportFindings` cost the coverage judge its only turn.
        # `Artifact` was measured as granted to a headless answerer on
        # 2026-09-22; it alone flagged the attempt contaminated.
        for tool in ("Task", "ReportFindings", "SendMessage", "Workflow",
                     "ScheduleWakeup", "RemoteTrigger", "ShareOnboardingGuide",
                     "WebFetch", "WebSearch", "ReadMcpResourceTool", "Artifact"):
            with self.subTest(tool=tool):
                self.assertIn(tool, ah.ALWAYS_BLOCKED)
                self.assertIn(tool, spawn_cmd(mcp_url=None))

    def test_the_edit_tools_are_role_dependent_not_always_blocked(self):
        # skill:eval-improve must edit the model and run its reload script, and
        # --disallowedTools beats --allowedTools, so naming these globally
        # would make IMPROVE_TOOLS unusable rather than merely redundant.
        for tool in ("Edit", "Write", "NotebookEdit", "Bash"):
            with self.subTest(tool=tool):
                self.assertNotIn(tool, ah.ALWAYS_BLOCKED)

    def test_the_answerer_fence_is_the_core_plus_both_groups(self):
        self.assertEqual(set(ah.BLOCKED_TOOLS),
                         set(ah.ALWAYS_BLOCKED) | set(ah.NO_EDITS)
                         | set(ah.NO_SHELL))

    def test_the_answerer_fence_has_no_duplicate_names(self):
        self.assertEqual(len(ah.BLOCKED_TOOLS), len(set(ah.BLOCKED_TOOLS)))

    def test_a_caller_can_only_add_to_the_fence(self):
        cmd = spawn_cmd(mcp_url=None, blocked=("Glob",))
        denied = cmd[cmd.index("--disallowedTools") + 1:]
        self.assertIn("Glob", denied)
        for tool in ah.ALWAYS_BLOCKED:
            self.assertIn(tool, denied)


class TheBuiltInsARoleHolds(unittest.TestCase):
    """`--allowedTools` removes nothing. Paid run 6's model reader was given
    Read, Grep, Glob and two Publisher tools that way, held Bash all the same,
    and ran `wc -l` with it."""

    def test_allowed_tools_alone_leave_the_shell_and_the_edit_tools_in_the_session(self):
        cmd = spawn_cmd(mcp_url=None, tools=("Read", "Grep", "Glob"))
        denied = cmd[cmd.index("--disallowedTools") + 1:cmd.index("--strict-mcp-config")]
        self.assertNotIn("Bash", denied)
        self.assertNotIn("--tools", cmd)

    def test_builtins_name_the_only_built_in_tools_of_the_session(self):
        cmd = spawn_cmd(mcp_url=None, tools=("mcp__publisher__get_context", "Read"), builtins=("Read", "Grep"),
                        blocked=(*ah.NO_EDITS, *ah.NO_SHELL))
        i = cmd.index("--tools")
        self.assertEqual(cmd[i + 1:cmd.index("--allowedTools")], ["Read", "Grep"])
        denied = cmd[cmd.index("--disallowedTools") + 1:cmd.index("--strict-mcp-config")]
        for tool in ("Bash", "Edit", "Write", "NotebookEdit"):
            self.assertIn(tool, denied)
        # The MCP tool is not a built-in: it stays allowed.
        self.assertEqual(cmd[cmd.index("--allowedTools") + 1:], ["mcp__publisher__get_context", "Read"])

    def test_no_builtins_at_all_is_said_with_an_empty_name(self):
        cmd = spawn_cmd(mcp_url=None, builtins=())
        self.assertEqual(cmd[cmd.index("--tools") + 1], "")

    def test_the_tools_a_session_held_are_read_from_its_init_event(self):
        self.assertEqual(ah.held_tools([{"type": "assistant"}, init_event(["Read", "Bash"])]), ["Read", "Bash"])
        self.assertEqual(ah.held_tools([{"type": "result"}]), [])


def init_event(tools):
    return {"type": "system", "subtype": "init", "tools": list(tools)}


def tool_use(name):
    return {"type": "assistant",
            "message": {"content": [{"type": "tool_use", "name": name}]}}


class TheAnswerersMcpSurface(unittest.TestCase):
    """`--allowedTools` grants permission; it does not restrict availability.
    So naming four tools left all eight this server exposes on offer, and two
    of the extras undo the measurement: `search_database_schema` finds the raw
    table behind a gap the answerer is told to report, and `reload_package`
    recompiles the model mid-attempt."""

    def test_the_answerer_is_denied_the_off_list_publisher_tools(self):
        cmd = claude_cmd(mcp="/tmp/m.json", skills=True,
                         tools=ma.ANSWER_TOOLS, denied=ma.ANSWER_DENIED)
        denied = cmd[cmd.index("--disallowedTools") + 1:]
        for tool in ("search_database_schema", "reload_package",
                     "compile_model"):
            with self.subTest(tool=tool):
                self.assertIn(f"mcp__publisher__{tool}", denied)

    def test_the_answerer_holds_no_authoring_tool(self):
        # It reads a fixed, published model and never edits one.
        for tool in ("compile_model", "reload_package"):
            with self.subTest(tool=tool):
                self.assertNotIn(f"mcp__publisher__{tool}", ma.ANSWER_TOOLS)

    def test_the_two_arms_hold_the_same_capabilities(self):
        # A local-vs-platform comparison is only a comparison if both agents
        # could do the same things.
        self.assertEqual(
            tuple(t.split("__")[-1] for t in ma.ANSWER_TOOLS),
            rb.HOSTED_TOOLS_DEFAULT)

    def test_the_tool_arm_is_the_default_plus_get_skill(self):
        for mode, extra in (("tool", ["get_skill"]), ("install", []),
                            ("off", [])):
            with self.subTest(mode=mode):
                a = argparse.Namespace(target="local", package_skills=mode)
                self.assertEqual(
                    [t.split("__")[-1] for t in ma.answer_tools(a)],
                    list(rb.HOSTED_TOOLS_DEFAULT) + extra)
                denied = {t.split("__")[-1] for t in ma.answer_denied(a)}
                self.assertEqual("get_skill" in denied, mode != "tool")

    def test_the_lists_partition_the_publisher_surface(self):
        # The alarm for the one weakness of an enumerated deny-list: a tool
        # Publisher gains later is offered to the answerer unless it is placed
        # on one side or the other, and this is what says so out loud.
        placed = {t.split("__")[-1] for t in
                  (*ma.ANSWER_TOOLS, *ma.TOOL_ARM_TOOLS, *ma.ANSWER_DENIED)}
        self.assertEqual(placed, set(rb.PUBLISHER_MCP_TOOLS),
                         "every Publisher MCP tool must be either allowed to "
                         "the answerer or explicitly denied; an unplaced one "
                         "is granted by default")

    def test_allow_and_deny_partition_the_surface_with_no_overlap(self):
        # A tool in both lists is denied, because deny beats allow -- so an
        # overlap silently removes something the answerer is meant to have.
        self.assertEqual(set(ma.ANSWER_TOOLS) & set(ma.ANSWER_DENIED), set())

    def test_the_tools_that_read_a_named_brief_or_skill_set_are_denied(self):
        # A named workflow or skill set hands the answerer guidance the run did
        # not pin, so it measures the guidance and not the model.
        denied = {t.split("__")[-1] for t in ma.ANSWER_DENIED}
        self.assertLessEqual({"get_workflow", "get_skill_set"}, denied)

    def test_denied_can_only_add_to_the_fence(self):
        cmd = claude_cmd(mcp=None, skills=True, denied=("mcp__x__y",))
        denied = cmd[cmd.index("--disallowedTools") + 1:]
        self.assertIn("mcp__x__y", denied)
        for tool in ah.BLOCKED_TOOLS:
            self.assertIn(tool, denied)

    def test_a_role_that_holds_some_of_a_servers_tools_denies_the_rest_by_name(self):
        # `--allowedTools` removes nothing and `--tools` names built-ins only, so the others are named.
        self.assertEqual(ah.mcp_denied(("get_context", "mcp__publisher__compile_model"),
                                       ("compile_model", "execute_query", "get_context", "execute_query",
                                        "reload_package")),
                         ("mcp__publisher__execute_query", "mcp__publisher__reload_package"))
        self.assertEqual(ah.mcp_denied(("a",), ("a", "b"), server="hosted"), ("mcp__hosted__b",))

    def test_a_servers_own_tool_list_is_read_and_a_silent_server_adds_nothing(self):
        import io
        import urllib.request
        sse = 'event: message\ndata: {"result": {"tools": [{"name": "get_context"}, {"name": "new_tool"}]}}\n'
        with mock.patch.object(urllib.request, "urlopen", return_value=io.BytesIO(sse.encode())):
            self.assertEqual(ah.mcp_tool_names("http://x/mcp"), ("get_context", "new_tool"))
        with mock.patch.object(urllib.request, "urlopen",
                               return_value=io.BytesIO(b'{"result": {"tools": [{"name": "t"}]}}')):
            self.assertEqual(ah.mcp_tool_names("http://x/mcp"), ("t",))
        with mock.patch.object(urllib.request, "urlopen", side_effect=OSError("refused")):
            self.assertEqual(ah.mcp_tool_names("http://x/mcp"), ())
        self.assertEqual(ah.mcp_tool_names(None), ())

    def test_the_platform_arm_is_not_handed_publisher_deny_names(self):
        # The hosted server has its own tool names; denying Publisher's would
        # be noise there, and its surface is not ours to enumerate.
        self.assertTrue(all(t.startswith("mcp__publisher__")
                            for t in ma.ANSWER_DENIED))


class BreachesSeparateGrantFromUse(unittest.TestCase):
    """`breaches` is not a soft signal: downstream, a non-empty list sets
    `verdict = None`. So a tool merely offered must not land here, or every
    platform attempt would be voided by the hosted server's own surface."""

    def test_an_off_list_tool_merely_granted_is_not_a_breach(self):
        ev = [init_event([*ma.ANSWER_TOOLS,
                          "mcp__publisher__search_database_schema"])]
        self.assertEqual(ma.isolation_breaches(ev, ma.ANSWER_TOOLS), [])

    def test_calling_an_off_list_mcp_tool_is_a_breach(self):
        ev = [init_event([*ma.ANSWER_TOOLS,
                          "mcp__publisher__search_database_schema"]),
              tool_use("mcp__publisher__search_database_schema")]
        b = ma.isolation_breaches(ev, ma.ANSWER_TOOLS)
        self.assertEqual(len(b), 1)
        self.assertIn("search_database_schema", b[0])

    def test_calling_an_allowed_tool_is_not_a_breach(self):
        ev = [init_event(ma.ANSWER_TOOLS),
              tool_use("mcp__publisher__execute_query"),
              tool_use("mcp__publisher__get_context")]
        self.assertEqual(ma.isolation_breaches(ev, ma.ANSWER_TOOLS), [])

    def test_an_account_connector_that_gets_called_is_caught(self):
        # The leak this PR closes. If one ever returns, using it is a breach
        # rather than something the mcp__ prefix exempts.
        ev = [init_event([*ma.ANSWER_TOOLS,
                          "mcp__claude_ai_Credible__execute_query"]),
              tool_use("mcp__claude_ai_Credible__execute_query")]
        b = ma.isolation_breaches(ev, ma.ANSWER_TOOLS)
        self.assertEqual(len(b), 1)
        self.assertIn("Credible", b[0])

    def test_a_granted_host_tool_is_still_a_breach_on_grant_alone(self):
        # Unchanged: the host surface is fully enumerable, so a grant there is
        # a fact about the fence rather than a guess about someone's server.
        ev = [init_event([*ma.ANSWER_TOOLS, "Bash"])]
        b = ma.isolation_breaches(ev, ma.ANSWER_TOOLS)
        self.assertEqual(len(b), 1)
        self.assertIn("Bash", b[0])

    def test_used_tools_reads_every_invocation(self):
        ev = [tool_use("Read"), tool_use("mcp__publisher__get_context")]
        self.assertEqual(ma.used_tools(ev),
                         {"Read", "mcp__publisher__get_context"})


class RetrievalGate(unittest.TestCase):
    """A restart leaves the semantic index cold even when its rows survived:
    the sync memo is per-process, so the first `get_context` after a boot kicks
    a sync it never awaits and answers lexically. An arm started immediately
    measures two retrievers and reports one number."""

    def gate(self, replies, **kw):
        """Run the gate over scripted probes on a fake clock: each pause
        advances it by the pause, so a stall window is a probe count."""
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        it = iter(replies)
        clock = [0.0]

        def probe(_a):
            r = next(it)
            if isinstance(r, Exception):
                raise r
            return r

        def sleep(s):
            clock[0] += s
        kw.setdefault("pause", 10.0)
        with mock.patch.object(rb, "retrieval_probe", probe), \
             mock.patch.object(time, "sleep", sleep):
            return pin_rules.ready(lambda: rb.retrieval_probe(a), clock=lambda: clock[0], **kw)[:2]

    def test_a_cold_index_is_waited_out(self):
        # indexing, indexing, then two semantic reads: proceeds, and it
        # slept between the indexing probes (pause is patched to a no-op, so
        # count probes through the iterator instead).
        ready, said = self.gate([("indexing", "3/10"), ("indexing", "9/10"),
                                 ("semantic", None), ("semantic", None)])
        self.assertTrue(ready)
        self.assertIn("semantic retrieval ready", said)
        self.assertIn("4 total", said)

    def test_indexing_that_stops_moving_fails_after_the_window(self):
        # The same count for 30 seconds of 10-second pauses: four probes.
        ready, said = self.gate([("indexing", "3/10")] * 4, stall_window=30)
        self.assertFalse(ready)
        self.assertIn("no progress for 30s (4 probes)", said)
        self.assertIn("3/10", said)

    def test_indexing_that_keeps_moving_is_waited_out_past_any_fixed_total(self):
        # Forty probes, far past the old twelve, each embedding more: the
        # window never runs out while the count rises.
        rising = [("indexing", f"{n}/100") for n in range(40)]
        ready, said = self.gate(rising + [("semantic", None)] * 2,
                                stall_window=30)
        self.assertTrue(ready)
        self.assertIn("42 total", said)

    def test_one_semantic_read_is_not_enough(self):
        ready, _ = self.gate([("semantic", None), ValueError("gone")],
                             stall_window=0)
        self.assertFalse(ready)

    def test_an_indexing_read_resets_the_confirmations(self):
        ready, said = self.gate([("semantic", None), ("indexing", "9/10"),
                                 ("semantic", None), ("semantic", None)])
        self.assertTrue(ready)
        self.assertIn("4 total", said)

    def test_no_embedding_provider_is_ready_not_a_wait(self):
        # `retrieval` is absent, never defaulted, when nothing can embed. That
        # is a permanently lexical server: consistent, and a legitimate thing
        # to measure. Waiting for semantic there would hang the run forever.
        ready, said = self.gate([(None, None)])
        self.assertTrue(ready)
        self.assertIn("no embedding provider", said)

    def test_an_error_result_is_refused_not_retried(self):
        # Each reason names itself and its remedy, and the second reply in the
        # script is never read: a retry would raise StopIteration.
        remedy = {"too-many-entities": "Upgrade Publisher",
                  "cooldown": "Wait, then re-run",
                  "provider-error": "provider settings",
                  "unavailable": "Publisher log"}
        for reason, text in remedy.items():
            with self.subTest(reason=reason):
                ready, said = self.gate([("error", reason)])
                self.assertFalse(ready)
                self.assertIn(f"retrieval_reason '{reason}'", said)
                self.assertIn(text, said)

    def test_an_error_after_indexing_stops_there(self):
        ready, said = self.gate([("indexing", "1/10"),
                                 ("error", "too-many-entities")])
        self.assertFalse(ready)
        self.assertIn("Upgrade Publisher", said)

    def test_an_unknown_retrieval_value_is_refused(self):
        # An old server that still answered "lexical" with a provider
        # configured, and no reason, is not the contract this gate reads.
        ready, said = self.gate([("lexical", None)])
        self.assertFalse(ready)
        self.assertIn("unrecognised retrieval value 'lexical'", said)

    def test_a_withheld_key_stops_at_once(self):
        # `lexical` with a reason: the Publisher's credential file has no key
        # for now. Waiting here cannot give it one.
        ready, said = self.gate([("lexical", "credential-withheld")])
        self.assertFalse(ready)
        self.assertIn("no embedding key for now", said)
        self.assertIn("'credential-withheld'", said)

    def test_a_failed_rebuild_stops_at_once(self):
        # `lexical`, `vectors-rebuild-failed`: a key arrived and building the
        # vectors failed. The server tries again after a cool-down; the gate
        # does not wait on a provider that is failing.
        ready, said = self.gate([("lexical", "vectors-rebuild-failed")])
        self.assertFalse(ready)
        self.assertIn("building them with its new embedding key failed", said)

    def test_no_credential_says_the_publisher_has_no_key(self):
        ready, said = self.gate([("error", "no-credential")])
        self.assertFalse(ready)
        self.assertIn("the Publisher has no embedding key", said)

    def test_a_probe_that_never_succeeds_fails_the_gate(self):
        ready, said = self.gate([ValueError("boom")] * 3, stall_window=20)
        self.assertFalse(ready)
        self.assertIn("boom", said)

    def test_a_probe_error_resets_the_confirmations(self):
        ready, _ = self.gate([("semantic", None), ValueError("blip")],
                             stall_window=0)
        self.assertFalse(ready)


class TheRetrievalGateIsWired(unittest.TestCase):
    """The gate ran nowhere: defined, tested, and never called.

    A readiness wait had two passing tests and no caller, and
    `--no-retrieval-gate` was parsed and never read -- so the suite was green
    over a gate that never fired, while an opt-OUT flag told every reader it
    was on. The two tests above cover the waiting; these cover the wiring, so
    the same hole cannot reopen silently.
    """

    def ns(self, **kw):
        base = dict(rebuild=False, rejudge=False, no_retrieval_gate=False)
        return argparse.Namespace(**{**base, **kw})

    def test_main_calls_the_gate(self):
        # The regression itself: an inert gate is invisible to every behaviour
        # test, because every behaviour test calls it directly.
        self.assertIn("run_retrieval_gate(", inspect.getsource(rb.main))

    def test_the_opt_out_flag_is_read(self):
        # The flag was declared and never consulted, which is what made the
        # dead gate read as live.
        self.assertIn("no_retrieval_gate", inspect.getsource(rb.run_retrieval_gate))

    def gate(self, replies=(), **kw):
        """run_retrieval_gate over scripted probe replies, with no pauses."""
        it = iter(replies)

        def probe(_a):
            r = next(it)
            if isinstance(r, Exception):
                raise r
            return r
        with mock.patch.object(rb, "retrieval_probe", probe), \
             mock.patch.object(time, "sleep", lambda _s: None):
            return rb.run_retrieval_gate(self.ns(**kw))

    def test_a_ready_gate_returns_a_line_for_run_json(self):
        note = self.gate([("semantic", None), ("semantic", None)])
        self.assertEqual(note, "ready: semantic retrieval ready (2 consecutive probes)")

    def test_a_cold_gate_aborts_rather_than_warning(self):
        # A warning is one scrollback away from being missed, and the arm it
        # would have let through measures two retrievers and reports one.
        with self.assertRaises(SystemExit) as e:
            self.gate([("lexical", "credential-withheld")])
        self.assertIn("two retrievers", str(e.exception))
        self.assertIn("--no-retrieval-gate", str(e.exception))

    def test_opting_out_is_recorded_not_silent(self):
        # An opt-out must not read back as a gate that passed.
        note = rb.run_retrieval_gate(self.ns(no_retrieval_gate=True))
        self.assertIn("--no-retrieval-gate", note)
        self.assertNotIn("ready", note)

    def test_a_rebuild_does_not_wait_on_a_server(self):
        # Nothing is answered, so there is no retriever to hold steady.
        def boom(_a):
            raise AssertionError("the gate ran with no answering phase")
        with mock.patch.object(rb, "retrieval_probe", boom):
            self.assertEqual(rb.run_retrieval_gate(self.ns(rebuild=True)),
                             "not run (no answering phase)")
            self.assertEqual(rb.run_retrieval_gate(self.ns(rejudge=True)),
                             "not run (no answering phase)")

    def test_a_refused_sign_in_refuses_the_run_once_and_names_the_opt_out(self):
        # One answer to a sign-in failure for every runner (pin_rules.ready):
        # not ready, not retried, and not a warming index.
        with self.assertRaises(SystemExit) as e:
            self.gate([rb.AuthRequired(401, "https://hosted/mcp")])
        self.assertIn("refused the probe's sign-in (https://hosted/mcp returned 401)", str(e.exception))
        self.assertIn("--no-retrieval-gate", str(e.exception))

    def test_two_semantic_probe_replies_are_the_two_confirmations(self):
        # The reachability probe's calls went through the CLI, so they WERE
        # authenticated; two of them are the same check a local run makes.
        note = self.gate([], probe_payloads=[{"retrieval": "semantic"}] * 2)
        self.assertIn("semantic retrieval ready (2 consecutive probes)", note)
        self.assertIn("2 of the answers came from the hosted reachability probe", note)

    def test_one_semantic_probe_reply_needs_a_second_confirmation(self):
        note = self.gate([("semantic", None)], probe_payloads=[{"retrieval": "semantic"}])
        self.assertIn("2 consecutive probes", note)
        with self.assertRaises(SystemExit) as e:
            self.gate([rb.AuthRequired(401, "https://hosted/mcp")],
                      probe_payloads=[{"retrieval": "semantic"}])
        self.assertIn("sign-in", str(e.exception))

    def test_an_indexing_probe_reply_still_waits(self):
        # One indexing read is exactly the cold-start case the gate exists for.
        note = self.gate([("semantic", None), ("semantic", None)], probe_payloads=[{
            "retrieval": "indexing", "retrieval_progress": {"embedded": 1, "total": 9}}])
        self.assertIn("2 consecutive probes, 3 total", note)

    def test_an_error_probe_reply_stops_without_probing_again(self):
        with self.assertRaises(SystemExit) as cm:
            self.gate([], probe_payloads=[{"retrieval": "error",
                                           "retrieval_reason": "too-many-entities"}])
        self.assertIn("Upgrade Publisher", str(cm.exception))

    def test_a_stale_model_is_refused_even_with_the_gate_skipped(self):
        stale = {"read": True, "stale": True, "message": "compile failed"}
        with mock.patch.object(rb.pin_rules, "model_state", lambda *_a: stale), \
                self.assertRaises(SystemExit) as e:
            rb.run_retrieval_gate(self.ns(no_retrieval_gate=True, publisher="http://p",
                                          environment="e", package="pk", target="local"))
        self.assertIn("serves package pk in e stale", str(e.exception))
        self.assertIn("compile failed", str(e.exception))


class RetrievalOf(unittest.TestCase):
    """`retrieval_of` reads the three states and the absent field."""

    def test_indexing_carries_its_progress(self):
        self.assertEqual(rb.retrieval_of({
            "retrieval": "indexing", "sources": [],
            "retrieval_progress": {"embedded": 4, "total": 10}}),
            ("indexing", "4/10"))

    def test_error_carries_its_reason(self):
        self.assertEqual(rb.retrieval_of(
            {"retrieval": "error", "retrieval_reason": "cooldown"}),
            ("error", "cooldown"))

    def test_semantic_and_absent(self):
        self.assertEqual(rb.retrieval_of({"retrieval": "semantic"}),
                         ("semantic", None))
        self.assertEqual(rb.retrieval_of({"sources": []}), (None, None))

    def test_lexical_carries_its_reason(self):
        self.assertEqual(rb.retrieval_of(
            {"retrieval": "lexical", "retrieval_reason": "credential-withheld"}),
            ("lexical", "credential-withheld"))

    def test_lexical_while_vectors_build_reads_as_indexing(self):
        self.assertEqual(rb.retrieval_of({
            "retrieval": "lexical", "retrieval_reason": "vectors-rebuilding",
            "retrieval_progress": {"embedded": 4, "total": 10}}),
            ("indexing", "4/10"))
        self.assertEqual(rb.retrieval_of(
            {"retrieval": "lexical", "retrieval_reason": "vectors-rebuilding"}),
            ("indexing", None))


class RetrievalModels(unittest.TestCase):
    """The models each search reported, and the run's one value of each."""

    def test_a_call_records_the_models_its_answer_named(self):
        self.assertEqual(ma.retrieval_models({
            "retrieval": "semantic", "judge_model": "openai/m",
            "retrieval_model": "text-embedding-3-small@512"}),
            {"retrieval_model": "text-embedding-3-small@512",
             "judge_model": "openai/m"})
        self.assertEqual(ma.retrieval_models({"retrieval": "semantic"}), {})
        self.assertEqual(ma.retrieval_models(None), {})

    def test_the_run_keeps_one_value_or_lists_a_change(self):
        call = lambda **kw: {"tool": "get_context", **kw}
        same = [{"calls": [call(retrieval_model="e@512", judge_model="off"),
                           {"tool": "execute_query"}]},
                {"calls": [call(retrieval_model="e@512", judge_model="off")]}]
        self.assertEqual(rb.models_of_run(same),
                         {"retrievalModel": "e@512",
                          "retrievalJudgeModel": "off"})
        changed = same + [{"calls": [call(retrieval_model="e@256",
                                          judge_model="off")]}]
        self.assertEqual(rb.models_of_run(changed)["retrievalModel"],
                         ["e@256", "e@512"])
        self.assertEqual(rb.models_of_run([]),
                         {"retrievalModel": None,
                          "retrievalJudgeModel": None})


class AuthIsNotAColdIndex(unittest.TestCase):
    """`retrieval_probe` separates "refused me" from "not warm yet"."""

    def probe(self, code):
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        err = urllib.error.HTTPError("http://x/mcp", code, "no", {}, None)

        def boom(*_a, **_kw):
            raise err
        with mock.patch.object(rb, "mcp_call", boom):
            return rb.retrieval_probe(a)

    def test_401_and_403_are_auth(self):
        for code in (401, 403):
            with self.subTest(code=code):
                with self.assertRaises(rb.AuthRequired) as e:
                    self.probe(code)
                self.assertEqual(e.exception.code, code)

    def test_another_http_error_is_left_alone(self):
        # A 503 IS worth retrying, so it must not take the auth path.
        with self.assertRaises(urllib.error.HTTPError):
            self.probe(503)

    def test_waiting_does_not_swallow_it(self):
        # A bare `except Exception` in the wait would catch it and record
        # "probe failed", which reads as a warming index. It is the sign-in,
        # said once, with no second probe.
        calls = []

        def denied(_a):
            calls.append(1)
            raise rb.AuthRequired(401, "http://x/mcp")
        a = argparse.Namespace(mcp_url="http://x/mcp", environment="e",
                               package="p")
        with mock.patch.object(rb, "retrieval_probe", denied), \
             mock.patch.object(time, "sleep", lambda _s: None):
            ready, said, _ = pin_rules.ready(lambda: rb.retrieval_probe(a), pause=0)
        self.assertEqual((ready, len(calls)), (False, 1))
        self.assertIn("refused the probe's sign-in", said)


class ReadOnlyRoles(unittest.TestCase):
    def test_diagnose_and_cluster_block_the_shell_too(self):
        # Blocking Edit/Write while leaving Bash granted only looks like a
        # fence: `bash -c` writes whatever Edit cannot.
        sys.path.insert(0, str(SKILLS_ROOT / "eval-diagnose" / "scripts"))
        import diagnose
        self.assertIn("Bash", diagnose.READ_ONLY)
        for tool in ah.NO_EDITS:
            self.assertIn(tool, diagnose.READ_ONLY)



class TaskToolsAreBlocked(unittest.TestCase):
    """The newer task-management surface joins the blocklist.

    `--allowedTools` grants permission without restricting availability, so the
    denylist is the only lever. `Task` was on it; TaskCreate/Get/List/Update
    were not, and alone flagged every attempt in a 37-case run.
    """

    def test_the_task_management_tools_are_always_blocked(self):
        for name in ("Task", "TaskCreate", "TaskGet", "TaskList", "TaskUpdate",
                     "TaskOutput", "TaskStop"):
            self.assertIn(name, ah.ALWAYS_BLOCKED, name)


class VerdictScanner(unittest.TestCase):
    """`last_json_object` is how a diagnosis reaches `diagnose.py`.

    It counted braces by hand, which cannot see that a brace sits inside a
    string or a comment. `eval-diagnose` asks its agent to READ MALLOY SOURCE
    and reason over it before emitting the verdict last, so one stray `{` in a
    quoted snippet left the depth counter above zero for the rest of the reply
    and a perfectly good trailing verdict read as no object at all. The case
    then came back `unparseable` and left the denominator. It routes through
    `json_scan` now, the one scanner in this harness.
    """

    REPLY = (
        'Looking at the model:\n\n```malloy\n'
        'source: orders is duckdb.table(\'o\') extend {\n'
        '  # a brace in a comment: "{"\n'
        '  measure: total is sum(amount)\n'
        '}\n```\n\n'
        'Verdict:\n{"code": "NOT-RETURNED", "owner": "model"}\n')

    def test_a_brace_in_a_quoted_snippet_does_not_eat_the_verdict(self):
        self.assertEqual(ah.last_json_object(self.REPLY),
                         {"code": "NOT-RETURNED", "owner": "model"})

    def test_it_takes_the_LAST_object_because_the_verdict_comes_last(self):
        text = '{"draft": 1} thinking... {"final": 2}'
        self.assertEqual(ah.last_json_object(text), {"final": 2})

    def test_prose_with_no_object_is_none(self):
        self.assertIsNone(ah.last_json_object("no verdict here {not json"))

    def test_a_json_array_is_not_a_verdict(self):
        self.assertIsNone(ah.last_json_object("[1, 2, 3]"))

    def test_it_is_the_shared_scanner_not_a_second_copy(self):
        # The drift this harness spent several commits removing. If a local
        # brace-counter comes back, this is what says so.
        import json_scan
        self.assertEqual(ah.last_json_object(self.REPLY),
                         json_scan.json_objects(self.REPLY)[-1])




class CompileFallbackNote(unittest.TestCase):
    """compile_model at `append` can answer 403 INHERITED_FILTER_UNVERIFIED
    for a query /query serves: every agent that holds the tool is told to
    check at `file` scope instead, and to say so."""

    def test_only_an_agent_with_compile_model_is_told(self):
        told = ah.with_tool_notes("Diagnose.", ["mcp__publisher__compile_model", "Read"])
        self.assertIn("INHERITED_FILTER_UNVERIFIED", told)
        self.assertIn("scope `file`", told)
        self.assertEqual(ah.with_tool_notes("Answer.", ["mcp__publisher__execute_query"]), "Answer.")

if __name__ == "__main__":
    unittest.main(verbosity=1)


class RoleFiles(unittest.TestCase):
    """Each spawned role's workspace holds the files reference/roles.md names
    for it and nothing else. Before, a `skill:` name in eval-diagnose or
    eval-improve pulled in eval-loop and eval-answer whole, scripts and test
    data included, and the modeling group came on top: about 10 MB each."""

    def installed(self, role):
        import os
        import shutil
        work = ah.build_workspace([], ah.skills_roots(), None, files=ah.role_files(role))
        try:
            root = work / ".claude" / "skills"
            names = sorted(str(p.relative_to(root)) for p in root.rglob("*") if p.is_file())
            size = sum(os.path.getsize(root / n) for n in names)
            return names, size
        finally:
            shutil.rmtree(work)

    def test_every_role_builds_and_stays_small(self):
        for role in ah.ROLE_FILES:
            with self.subTest(role=role):
                names, size = self.installed(role)
                self.assertLess(size, 400_000, names)
                self.assertFalse([n for n in names if "/scripts/" in n or "testdata" in n], names)
                # No eval skill registers whole except the role's own.
                own = {n.split("/")[0] for n in names if n.endswith("/SKILL.md") and n.startswith("eval-")}
                self.assertLessEqual(len(own), 1, own)

    def test_the_lists_hold_what_roles_md_names(self):
        self.assertEqual([n for n in self.installed("diagnoser")[0] if n.startswith("eval-")],
                         ["eval-diagnose/SKILL.md", "eval-diagnose/reference/output-contract.md",
                          "eval-loop/reference/query-performance.md"])
        self.assertEqual([n for n in self.installed("cluster")[0]],
                         ["eval-diagnose/SKILL.md", "eval-diagnose/reference/output-contract.md"])
        self.assertEqual([n for n in self.installed("improver")[0] if n.startswith("eval-")],
                         ["eval-improve/SKILL.md", "eval-improve/reference/output-contract.md",
                          "eval-loop/reference/latency-concepts.md", "eval-loop/reference/query-performance.md"])
        self.assertEqual([n for n in self.installed("deriver")[0] if n.startswith("eval-")],
                         ["eval-import/reference/deriving-a-golden.md", "eval-loop/reference/framework.md"])
        # The rubric goes in the reviewer's prompt; the default one is not installed beside it.
        self.assertEqual([n for n in self.installed("reviewer")[0] if n.startswith("eval-")],
                         ["eval-transcript-review/SKILL.md"])

    def test_a_missing_file_is_fatal(self):
        with self.assertRaises(FileNotFoundError):
            ah.build_workspace([], ah.skills_roots(), None, files=("eval-diagnose/reference/nope.md",))

    def test_spawn_agent_installs_the_list_and_fills_in_where(self):
        seen = {}

        def fake_cli(cmd, **k):
            work = pathlib.Path(k["env"]["CLAUDE_PROJECT_DIR"])
            seen["prompt"] = cmd[cmd.index("-p") + 1]
            seen["files"] = sorted(str(p.relative_to(work / ".claude" / "skills"))
                                   for p in (work / ".claude" / "skills").rglob("*") if p.is_file())
            seen["work"] = work
            return [], "", "", 1, 0.0
        with mock.patch.object(ah, "run_cli", fake_cli):
            ah.spawn_agent(f"read {ah.SKILLS_DIR}/eval-diagnose/SKILL.md", skills=[],
                           files=ah.role_files("cluster"), skills_root=ah.skills_roots(), model="m")
        self.assertEqual(seen["files"], ["eval-diagnose/SKILL.md", "eval-diagnose/reference/output-contract.md"])
        self.assertIn(f"read {seen['work'] / '.claude' / 'skills'}/eval-diagnose/SKILL.md", seen["prompt"])


class WhatACallCost(unittest.TestCase):
    """A call's cost is in the last line of its reply. A call cut off never prints it, and one made again
    drops the earlier reply: both were billed, and neither may read as free."""

    SAY = "import json, sys, time\nsay = lambda e: print(json.dumps(e), flush=True)\n"
    TEXT = 'say({"type": "assistant", "message": {"content": [{"type": "text", "text": "hi"}]}})\n'
    RESULT = 'say({"type": "result", "subtype": "success", "total_cost_usd": 0.4})\n'

    def run_cli(self, code, **kw):
        bill, err = [], io.StringIO()
        with contextlib.redirect_stderr(err):
            events, text, stderr, attempts, _ = ah.run_cli(
                [sys.executable, "-c", self.SAY + code], cwd=str(HERE), backoff=0, bill=bill,
                **{"timeout": 30, "retries": 0, **kw})
        usd, estimated = ah.cost_of([*events, *bill])
        return {"events": len(events), "text": text, "attempts": attempts, "stderr": stderr,
                "usd": usd, "estimated": estimated, "said": err.getvalue()}

    def test_a_call_cut_off_is_counted_as_an_estimate_and_said(self):
        got = self.run_cli(self.TEXT + "time.sleep(60)", timeout=2, estimate_usd=0.3)
        self.assertEqual((got["events"], got["text"], got["usd"], got["estimated"]), (0, "", 0.3, 0.3))
        self.assertIn("cut off (timeout after 2s)", got["said"])
        self.assertIn("may have been billed, so $0.30 is counted for it, as an estimate", got["said"])

    def test_a_call_that_finished_before_the_time_ran_out_is_a_finished_call(self):
        got = self.run_cli(self.TEXT + self.RESULT + "time.sleep(60)", timeout=2)
        self.assertEqual((got["text"], got["usd"], got["estimated"], got["said"]), ("hi", 0.4, 0.0, ""))

    def test_a_call_killed_partway_is_an_estimate_and_one_that_never_ran_is_nothing(self):
        got = self.run_cli(self.TEXT + "sys.exit(1)")
        self.assertEqual((got["usd"], got["estimated"]), (ah.CUT_OFF_USD, ah.CUT_OFF_USD))
        self.assertEqual((self.run_cli("sys.exit(1)")["usd"], self.run_cli("sys.exit(1)")["said"]), (None, ""))

    def test_every_attempt_of_a_call_made_again_is_counted(self):
        got = self.run_cli(self.RESULT, retry_when=ah.no_text, retries=2)
        self.assertEqual((got["attempts"], round(got["usd"], 4), got["estimated"]), (3, 1.2, 0.0))

    def test_both_spawners_return_it(self):
        def fake(cmd, *, bill, estimate_usd=ah.CUT_OFF_USD, **kw):
            bill.append({"type": ah.OTHER_COST, "usd": estimate_usd, "estimated": True, "why": "cut"})
            return [], "", "timeout after 5s", 1, 5.0
        with mock.patch.object(ah, "run_cli", fake):
            r = ah.spawn_agent("p", skills=[], files=(), skills_root=ah.skills_roots(), model="m", estimate_usd=0.5)
            events = ah.claude("q", str(HERE), "sonnet", mcp=None)
        self.assertEqual((r.cost_usd, r.cost_estimated_usd, r.error), (0.5, 0.5, "timeout after 5s"))
        self.assertEqual((ah.result_of(events)["subtype"], ah.cost_of(events)), ("timeout", (0.25, 0.25)))


class Subagents(unittest.TestCase):
    def cmd(self, **kw):
        seen = {}

        def fake_cli(cmd, **k):
            seen["cmd"] = cmd
            return [], "", "", 1, 0.0
        with mock.patch.object(ah, "run_cli", fake_cli):
            ah.spawn_agent("p", skills=[], files=(), skills_root=ah.skills_roots(), model="m", **kw)
        cmd = seen["cmd"]
        blocked = cmd[cmd.index("--disallowedTools") + 1:cmd.index("--strict-mcp-config")]
        allowed = cmd[cmd.index("--allowedTools") + 1:] if "--allowedTools" in cmd else []
        return blocked, allowed

    def test_only_a_role_that_asks_may_start_a_sub_agent(self):
        blocked, allowed = self.cmd()
        self.assertIn("Task", blocked)
        self.assertNotIn("Task", allowed)
        blocked, allowed = self.cmd(subagents=True, tools=("Read",))
        self.assertNotIn("Task", blocked)
        self.assertEqual(allowed, ["Read", "Task", "Agent"])
        # Everything else in the fence stays.
        self.assertIn("WebFetch", blocked)
