"""The search probe: fresh searches for the search check, made by an agent that holds get_context only."""
import sys as _sys; _sys.dont_write_bytecode = True  # a host may mount this package read-only

import argparse
import json
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
import search_probe


def use(tool: str, args: dict, uid: str = "t1") -> dict:
    """One assistant turn of a session's stream that calls a tool."""
    return {"type": "assistant", "message": {"content": [{"type": "tool_use", "id": uid, "name": tool, "input": args}]}}


def failed(uid: str) -> dict:
    return {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": uid, "is_error": True,
                                                     "content": "refused"}]}}


SEARCH = {"search_targets": [{"target_type": "measure", "search_text": "count of birds"},
                             {"target_type": "dimension", "search_text": "species name", "example_values": ["Mallard"]}],
          "scopes": [{"environment": "e", "package": "p"}]}
LISTING = {"scopes": [{"environment": "e", "package": "p", "source": "observations"}]}


class Calls(unittest.TestCase):
    def test_each_get_context_call_is_kept_as_it_was_sent_in_order(self):
        events = [{"type": "system", "subtype": "init", "tools": ["mcp__publisher__get_context"]},
                  use("mcp__publisher__get_context", SEARCH, "a"), use("mcp__publisher__get_context", LISTING, "b")]
        got = search_probe.calls_of(events, "q1")
        self.assertEqual([(e["kind"], e["tool"], e["qid"], e["sample"], e["phase"]) for e in got],
                         [("tool_call", "get_context", "q1", 1, "probe")] * 2)
        self.assertEqual(got[0]["search_targets"], SEARCH["search_targets"])
        self.assertEqual((got[0]["scopes"], got[1]["scopes"], got[1]["search_targets"]),
                         (SEARCH["scopes"], LISTING["scopes"], []))
        self.assertIsNone(got[0]["error"])

    def test_a_call_that_failed_is_marked_and_another_tool_is_no_search(self):
        events = [use("mcp__publisher__get_context", SEARCH, "a"), failed("a"),
                  use("mcp__publisher__execute_query", {"query": "run: x"}, "b")]
        got = search_probe.calls_of(events, "q1")
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["error"], "the call failed in the probe's own session")
        self.assertEqual(search_probe.other_tools(events), ["mcp__publisher__execute_query"])


class Probe(unittest.TestCase):
    def setUp(self):
        self.tmp = pathlib.Path(tempfile.mkdtemp())
        self.spawned: list[dict] = []
        self.saved = search_probe.SPAWN
        search_probe.SPAWN = self.spawn

    def tearDown(self):
        search_probe.SPAWN = self.saved

    def spawn(self, prompt, **kw):
        self.spawned.append({"prompt": prompt, **kw})
        q = prompt.split("Question: ")[1].splitlines()[0]
        events = [] if q == "silent?" else [use("mcp__publisher__get_context", {
            **SEARCH, "search_targets": [{"target_type": "measure", "search_text": q}]})]
        return argparse.Namespace(events=events, cost_usd=0.02, text='{"fields": ["observations.birds_counted"]}',
                                  error=None)

    def test_one_agent_a_question_holds_get_context_only_and_its_calls_become_a_run_of_tries(self):
        items = [{"qid": "q1", "question": "how many birds?"}, {"qid": "q2", "question": "silent?"}]
        run = self.tmp / "runs" / "p-wf-1"
        got = search_probe.probe(items, run, mcp_url="http://m/mcp", environment="e", package="p", model="sonnet",
                                 skills=["malloy-analysis"])
        self.assertEqual((got["questions"], got["searched"], got["cost_usd"]), (2, 1, 0.04))
        self.assertEqual(got["no_search"], ["q2"])
        events = [json.loads(x) for x in (run / "events.jsonl").read_text().splitlines()]
        self.assertEqual([(e["qid"], e["search_targets"]) for e in events],
                         [("q1", [{"target_type": "measure", "search_text": "how many birds?"}])])
        # The agent holds get_context and nothing that queries or edits; no built-in but the ones a reader needs.
        s = self.spawned[0]
        self.assertEqual(tuple(s["tools"])[:1], ("mcp__publisher__get_context",))
        self.assertIn("mcp__publisher__execute_query", s["blocked"])
        self.assertNotIn("mcp__publisher__get_context", s["blocked"])
        self.assertEqual((s["model"], list(s["skills"]), s["mcp_url"]), ("sonnet", ["malloy-analysis"], "http://m/mcp"))
        self.assertIn("Do not answer the question", s["prompt"])
        self.assertIn('package "p" in environment "e"', s["prompt"])
        # The search check reads the run like an answer run's: each question's calls, as they were sent.
        import sys
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "eval-import" / "scripts"))
        from targets_from_run import sent_calls
        self.assertEqual(sent_calls(events, "q1"), [{"search_targets": [{"target_type": "measure",
                                                                         "search_text": "how many birds?"}],
                                                     "scopes": SEARCH["scopes"]}])
        self.assertEqual(sent_calls(events, "q2"), [])
        note = json.loads((run / "probe.json").read_text())
        self.assertEqual((note["questions"], note["cost_usd"], note["model"]), (2, 0.04, "sonnet"))
        self.assertTrue((run / "transcripts" / "q1.jsonl").is_file())

    def test_no_golden_reaches_the_agent(self):
        items = [{"qid": "q1", "question": "how many birds?", "golden": {"value": 42}, "expectedEntities": ["x"]}]
        with self.assertRaises(ValueError) as e:
            search_probe.probe(items, self.tmp / "r", mcp_url="u", environment="e", package="p")
        self.assertIn("carries expectedEntities, golden", str(e.exception))
        self.assertEqual(self.spawned, [])

    def test_the_estimate_is_a_share_of_what_an_answer_costs(self):
        from boxes import measure_rules
        self.assertEqual(search_probe.estimate_usd(10, 0.2), round(10 * 0.2 * measure_rules.SEARCH_PROBE_ANSWER_SHARE, 2))


if __name__ == "__main__":
    unittest.main()
