#!/usr/bin/env python3
"""Tests for ledger.py, the event contract. Stdlib only: python ledger_test.py"""
from __future__ import annotations

import ast
import json
import os
import shutil
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import ledger  # noqa: E402


ATTEMPT = {"qid": "q1", "sample": 0, "phase": "baseline", "submitted": True,
           "final_query": "run: order_items -> by_month", "answer_text": "42",
           "transcriptPath": "artifacts/q1/answerer.jsonl"}

RUN = {"runId": "set-baseline-01", "target": "local", "answererModel": "m",
       "phase": "baseline", "started": "2026-09-03T00:00:00Z"}


class PublicUrl(unittest.TestCase):
    def test_a_token_in_the_url_is_not_recorded(self):
        self.assertEqual(ledger.public_url("https://me:pw@h.example:8443/mcp?token=x#f"),
                         "https://h.example:8443/mcp")
        self.assertEqual(ledger.public_url("http://127.0.0.1:4040/mcp"), "http://127.0.0.1:4040/mcp")
        self.assertIsNone(ledger.public_url(None))


class Contaminated(unittest.TestCase):
    """`contaminated` is `bool or "unknown"` (the `attempt` and `score` events of
    ledger-schema-events.md).

    The drift this pins: run_baseline wrote the strings "true"/"false", which
    `bool()` reads as True in BOTH cases. A consumer taking the documented type
    at face value marks every clean attempt contaminated, and contamination
    nulls the verdict, so the run silently voids.
    """

    def test_bools_are_accepted_on_write(self):
        for v in (True, False):
            e = ledger.event("attempt", **ATTEMPT, contaminated=v)
            self.assertIs(e["contaminated"], v)

    def test_unknown_is_accepted_on_write(self):
        e = ledger.event("attempt", **ATTEMPT, contaminated="unknown")
        self.assertEqual(e["contaminated"], "unknown")

    def test_the_legacy_strings_are_rejected_on_write(self):
        for v in ("true", "false"):
            with self.assertRaises(ValueError) as cm:
                ledger.event("attempt", **ATTEMPT, contaminated=v)
            self.assertIn("expected bool", str(cm.exception))

    def test_score_events_are_held_to_the_same_type(self):
        score = {"qid": "q1", "sample": 0, "phase": "baseline",
                 "verdict": "match", "reason": "ok"}
        self.assertIs(
            ledger.event("score", **score, contaminated=False)["contaminated"],
            False)
        with self.assertRaises(ValueError):
            ledger.event("score", **score, contaminated="false")

    def test_is_contaminated_reads_a_bool_and_refuses_a_string(self):
        # An old run's string is converted, never read: "false" read as a bool is True.
        with self.assertRaisesRegex(ValueError, "got 'false'. Fix: start a new run"):
            ledger.is_contaminated({"contaminated": "false"})
        self.assertFalse(ledger.is_contaminated({"contaminated": False}))
        self.assertTrue(ledger.is_contaminated({"contaminated": True}))

    def test_unknown_is_not_clean(self):
        # No host log means contamination could not be ruled out.
        self.assertTrue(ledger.is_contaminated({"contaminated": "unknown"}))

    def test_absent_is_clean(self):
        self.assertFalse(ledger.is_contaminated({}))


class StoredRuns(unittest.TestCase):
    def _run_dir(self, events: list[dict], cfg: dict | None = None):
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "run.json").write_text(json.dumps(cfg if cfg is not None else RUN))
        (d / "events.jsonl").write_text(
            "".join(json.dumps(e) + "\n" for e in events))
        return d

    def test_a_string_on_disk_is_an_error(self):
        # An old run's "false" string is refused, never read as contaminated:
        # nothing of an older run is converted.
        d = self._run_dir([{"kind": "attempt", **ATTEMPT,
                            "contaminated": "false"}])
        errors, _ = ledger.validate_run(d)
        self.assertIn("events.jsonl:1: attempt: contaminated='false'; expected bool or \"unknown\"", errors)

    def test_a_bool_on_disk_is_clean(self):
        d = self._run_dir([{"kind": "attempt", **ATTEMPT,
                            "contaminated": False}])
        errors, warnings = ledger.validate_run(d)
        self.assertEqual(errors, [])
        self.assertFalse([w for w in warnings if "contaminated" in w])

    def test_a_missing_required_field_is_still_an_error(self):
        partial = {k: v for k, v in ATTEMPT.items() if k != "transcriptPath"}
        d = self._run_dir([{"kind": "attempt", **partial}])
        errors, _ = ledger.validate_run(d)
        self.assertTrue(any("transcriptPath" in e for e in errors), errors)

    def test_two_scores_for_one_attempt_is_an_error(self):
        score = {"kind": "score", "qid": "q1", "sample": 0,
                 "phase": "baseline", "verdict": "match", "reason": "ok"}
        d = self._run_dir([score, dict(score)])
        errors, _ = ledger.validate_run(d)
        self.assertTrue(any("second score" in e for e in errors), errors)


class TheUnderReportFloor(unittest.TestCase):
    """The floor consults two fields and used to be gated on a third.

    `mcp_tool_uses` was bound and conjoined into the condition without ever
    being compared, and it is OPTIONAL on an attempt event -- so the check
    written to catch an under-reporting answerer skipped every attempt that
    omitted it. It was applied to exactly the attempts carrying a field it
    never read.
    """

    def _run_dir(self, attempt: dict):
        d = pathlib.Path(tempfile.mkdtemp())
        (d / "run.json").write_text(json.dumps(RUN))
        (d / "events.jsonl").write_text(
            json.dumps({"kind": "attempt", **ATTEMPT, **attempt}) + "\n")
        return d

    def _floor_warnings(self, attempt: dict):
        _, warnings = ledger.validate_run(self._run_dir(attempt))
        return [w for w in warnings if "reported_calls" in w]

    def test_it_fires_without_mcp_tool_uses(self):
        # The regression: this attempt under-reports and carries no
        # `mcp_tool_uses`, which used to be enough to skip the floor entirely.
        self.assertTrue(self._floor_warnings(
            {"reported_calls": 9, "host_tool_uses": 2}))

    def test_it_still_fires_with_mcp_tool_uses(self):
        self.assertTrue(self._floor_warnings(
            {"reported_calls": 9, "host_tool_uses": 2, "mcp_tool_uses": 1}))

    def test_a_consistent_attempt_is_clean(self):
        self.assertEqual(self._floor_warnings(
            {"reported_calls": 2, "host_tool_uses": 5}), [])

    def test_an_attempt_reporting_neither_number_is_not_judged(self):
        # Absent is not "zero calls"; there is nothing to compare.
        self.assertEqual(self._floor_warnings({}), [])


class WriteContract(unittest.TestCase):
    def test_an_unknown_field_raises_on_write(self):
        with self.assertRaises(ValueError) as cm:
            ledger.event("attempt", **ATTEMPT, notAField=1)
        self.assertIn("unknown field", str(cm.exception))

    def test_an_unknown_kind_raises(self):
        with self.assertRaises(ValueError):
            ledger.event("not_a_kind", qid="q1")

    def test_a_bad_verdict_raises(self):
        with self.assertRaises(ValueError):
            ledger.event("score", qid="q1", sample=0, phase="baseline",
                         verdict="probably", reason="r")

    # DEPRECATED FEATURE COVERAGE -- delete together with `filterParams`
    # (see RELEASE_NOTES deprecations). The givens test below is the current
    # form.
    def test_a_tool_call_records_the_filters_it_ran_under(self):
        """`query`, `modelPath` and `filterParams` are one fact about one call.

        A re-execution replays the query; the file and the filter values decide
        what it means. Sent under another call's `report_id` it returns real
        rows for the wrong population and nothing says so -- unlike the wrong
        file, which at least errors. The field has to be writable for that
        pairing to be auditable from the ledger at all.
        """
        e = ledger.event("tool_call", qid="q1", sample=0, phase="baseline",
                         tool="execute_query", query="run: x -> y",
                         modelPath="a.malloy",
                         filterParams={"report_id": "123"})
        self.assertEqual(e["filterParams"], {"report_id": "123"})

    def test_a_tool_call_carries_the_retrieval_models_get_context_named(self):
        """A server with an embedding key names its models on every ranked
        get_context answer, and run_baseline copies both onto the call. The
        schema refused them, so every semantic run crashed writing its ledger."""
        e = ledger.event("tool_call", qid="q1", sample=0, phase="baseline",
                         tool="get_context", retrieval_mode="semantic",
                         retrieval_model="text-embedding-3-small/1536",
                         judge_model="off")
        self.assertEqual(e["retrieval_model"], "text-embedding-3-small/1536")
        self.assertEqual(e["judge_model"], "off")

    def test_a_tool_call_and_an_attempt_may_carry_givens(self):
        g = {"region": "West"}
        e = ledger.event("tool_call", qid="q1", sample=0, phase="baseline",
                         tool="execute_query", query="run: x -> y",
                         modelPath="a.malloy", givens=g)
        self.assertEqual(e["givens"], g)
        e = ledger.event("attempt", qid="q1", sample=0, phase="baseline",
                         submitted=True, final_query="run: x -> y",
                         answer_text="a", transcriptPath="t", final_givens=g)
        self.assertEqual(e["final_givens"], g)

    def test_an_attempt_may_carry_cache_write_tokens(self):
        # The fourth token column. Without it the ledger held a cache-inclusive
        # cost_usd and a breakdown that could not reproduce it.
        e = ledger.event("attempt", **ATTEMPT, cache_read_tokens=2435273,
                         cache_write_tokens=900000)
        self.assertEqual(e["cache_write_tokens"], 900000)

    def test_a_run_may_carry_the_search_index_it_answered_on(self):
        # The runner keeps the index's state in run.json as `searchIndex`. A field
        # the ledger does not know stops the run before a question is answered.
        index = {"line": "semantic, whole", "counts": {"vectors": 281}}
        self.assertEqual(ledger.run_config(**RUN, searchIndex=index)["searchIndex"], index)

    def test_run_config_requires_identity(self):
        with self.assertRaises(ValueError) as cm:
            ledger.run_config(**{k: v for k, v in RUN.items()
                                 if k != "answererModel"})
        self.assertIn("answererModel", str(cm.exception))


class EveryWriterMatchesTheSchema(unittest.TestCase):
    """A field a script writes and the schema lacks crashes that script after its agents were paid for. Read
    from the source, so a write no test reaches is checked too."""

    def test_every_event_and_run_field_written_is_in_the_schema(self):
        skills = pathlib.Path(__file__).resolve().parents[2]
        known = {k: v["required"] | v["optional"] for k, v in ledger.EVENTS.items()}
        run = ledger.RUN_REQUIRED | ledger.RUN_OPTIONAL
        seen, bad = 0, []
        for f in sorted(skills.glob("eval-*/scripts/**/*.py")):
            if f.name.endswith("_test.py"):
                continue
            for n in ast.walk(ast.parse(f.read_text())):
                if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                        and getattr(n.func.value, "id", "") == "ledger"):
                    continue
                if n.func.attr == "event" and n.args and isinstance(n.args[0], ast.Constant):
                    fields = known.get(n.args[0].value, set())
                elif n.func.attr in ("update_run", "run_config"):
                    fields = run
                else:
                    continue
                seen += 1
                bad += [f"{f.name}:{n.lineno} {k.arg}" for k in n.keywords if k.arg and k.arg not in fields]
        self.assertGreater(seen, 10)
        self.assertEqual(bad, [])


if __name__ == "__main__":
    unittest.main()


class RunConfigFieldsTest(unittest.TestCase):
    def test_every_field_run_baseline_writes_is_allowed(self):
        # A field run_baseline.py passes to run_config but the schema lacks
        # stops every hosted measurement (skippedUnscorable did, 2026-12-03).
        import pathlib, re
        src = (pathlib.Path(__file__).resolve().parents[2]
               / "eval-loop/scripts/run_baseline.py").read_text().split("\n")
        # The pins go through Pin's one writer (boxes/pin_rules.write_pins).
        start = next(i for i, l in enumerate(src) if "write_pins(a.out, dict(" in l)
        keys, depth = set(), 0
        for j, l in enumerate(src[start:start + 200]):
            m = re.match(r"\s+([a-zA-Z_][a-zA-Z0-9_]*)=", l)
            if m:
                keys.add(m.group(1))
            depth += l.count("(") - l.count(")")
            if j and depth <= 0:
                break
        allowed = (ledger.RUN_REQUIRED | ledger.RUN_OPTIONAL
                   | getattr(ledger, "RUN_RECOMMENDED", set()))
        self.assertEqual(sorted(keys - allowed), [])


class Findings(unittest.TestCase):
    """Diagnose's findings live in the run's findings.jsonl, never in events.jsonl."""

    def run_dir(self) -> pathlib.Path:
        d = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, d, True)
        (d / "run.json").write_text(json.dumps({"runId": "r", "target": "t", "answererModel": "m",
                                                "phase": "baseline", "started": "now"}))
        (d / "events.jsonl").write_text(json.dumps({"kind": "score", "qid": "a", "sample": 1,
                                                    "phase": "baseline", "verdict": "match",
                                                    "reason": "ok"}) + "\n")
        return d

    def test_append_replace_and_read(self):
        d = self.run_dir()
        issue = ledger.event("issue", issue_id="r:c1", qids=["a"], primary_code="MISSING",
                             component="get_context/model", owner="model", diagnosis="d")
        ledger.append_findings(d, [issue, ledger.event("issue_status", issue_id="r:c1", status="open")])
        ledger.replace_findings(d, keep=lambda e: e.get("kind") != "issue_status",
                                new=[ledger.event("diagnoser", model="opus", cost_usd=1.5)])
        self.assertEqual([e["kind"] for e in ledger.read_findings(d)], ["issue", "diagnoser"])
        self.assertEqual(ledger.diagnoser(d)["cost_usd"], 1.5)
        self.assertEqual(ledger.validate_run(d)[0], [])

    def test_only_findings_go_in_the_file(self):
        with self.assertRaisesRegex(ValueError, "not score"):
            ledger.append_findings(self.run_dir(), [{"kind": "score"}])

    def test_an_issue_in_events_jsonl_is_an_error(self):
        d = self.run_dir()
        with (d / "events.jsonl").open("a") as f:
            f.write(json.dumps({"kind": "issue", "issue_id": "x"}) + "\n")
        errors, _ = ledger.validate_run(d)
        self.assertIn("events.jsonl:2: a issue event belongs in findings.jsonl "
                      "(an older run's ledger is not converted: start a new run)", errors)
