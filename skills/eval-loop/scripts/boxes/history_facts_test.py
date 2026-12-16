"""The rules for the facts the history model alone computed, each tested on what the model says today.

`testdata/history_facts/<record>.json` holds, for three real records, the stored rows a rule reads and the
history model's answers to the app's queries, frozen on 2026-12-16 (history_freeze.py). A rule here must
give the model's value from the stored rows, except where a ruling says the stored rows or the loop's own
account win: those tests name the ruling and hold both values, the model's and the ruled one."""
import collections
import json
import pathlib
import unittest

from boxes import compare_rules, decide_rules, loop_rules, measure_rules, propose_rules, search_loop

DATA = pathlib.Path(__file__).resolve().parents[1] / "testdata" / "history_facts"
RECORDS = ("feederwatch-paidrun10", "storefront-paidrun8", "latency-run-3")


def record(name: str) -> dict:
    return json.loads((DATA / f"{name}.json").read_text())


def by(rows: list[dict], key: str) -> dict[str, list[dict]]:
    out = collections.defaultdict(list)
    for r in rows:
        out[r[key]].append(r)
    return out


def made_by(fx: dict) -> dict[str, str]:
    """Who made each stored measurement of a record."""
    ended = {wf: loop_rules.run_ended_at(rows) for wf, rows in by(fx["steps"], "workflow_run_id").items()}
    return {m["run_id"]: measure_rules.made_by(m["run_id"], m["measurement_id"], m["started_at"],
                                                ended.get(m["workflow_run_id"])) for m in fx["measurements"]}


def instants(rows: list[dict], keys: tuple[str, ...]) -> list[dict]:
    """Rows with their times as instants: the model answers `…Z`, a stored row holds `+00:00`."""
    return [{k: measure_rules.instant(r[k]) if k.endswith("_at") else r[k] for k in keys} for r in rows]


class Steps(unittest.TestCase):
    """Fact 17, ruling 4: the stored rows say what happened; how a reader takes a step is a rule."""

    def test_each_step_reads_as_the_model_reads_it(self):
        for name in RECORDS:
            fx = record(name)
            got = {f"{wf}|{seq}": s for wf, rows in by(fx["steps"], "workflow_run_id").items()
                   for seq, s in loop_rules.step_readings(rows).items()}
            self.assertEqual(got, fx["model_step_status"], name)

    def test_a_command_that_stopped_and_was_done_again_reads_retried_and_stays_stopped_in_its_rows(self):
        fx = record("feederwatch-paidrun10")
        ended = [r["status"] for r in fx["steps"] if r["event"] == "ended"]
        self.assertEqual(collections.Counter(ended), {"done": 6, "stopped": 2})
        read = collections.Counter(loop_rules.step_readings(fx["steps"]).values())
        self.assertEqual(read, {"done": 6, "stopped": 1, "retried": 1})

    def test_a_step_nobody_ended(self):
        rows = [{"seq": 1, "event": "started", "at": "2026-01-01T00:00:00+00:00", "task": "measure-quality"}]
        self.assertEqual(loop_rules.step_readings(rows), {1: "running"})
        self.assertEqual(loop_rules.step_readings(rows, now="2026-01-01T01:59:00+00:00"), {1: "running"})
        self.assertEqual(loop_rules.step_readings(rows, now="2026-01-01T02:00:01+00:00"), {1: "lost"})
        # The run went on to another task: the step is done.
        later = [*rows, {"seq": 2, "event": "started", "at": "2026-01-01T00:10:00+00:00", "task": "report"}]
        self.assertEqual(loop_rules.step_readings(later), {1: "done", 2: "running"})
        # A command with no end and a later step is done; voided wins over all.
        cmd = [{"seq": 1, "event": "started", "at": "2026-01-01T00:00:00+00:00", "command": True, "label": "x"},
               {"seq": 2, "event": "started", "at": "2026-01-01T00:01:00+00:00", "command": True, "label": "y"},
               {"seq": 2, "event": "ended", "at": "2026-01-01T00:02:00+00:00", "status": "stopped", "label": "y"},
               {"seq": 2, "event": "voided", "at": "2026-01-01T00:03:00+00:00"}]
        self.assertEqual(loop_rules.step_readings(cmd), {1: "done", 2: "voided"})
        self.assertEqual(loop_rules.step_readings([]), {})


class Measurements(unittest.TestCase):
    """Facts 34 and 13, and ruling 2's "who added it"."""

    def test_the_loops_own_measurements_are_the_ones_the_model_names(self):
        for name in RECORDS:
            fx = record(name)
            own = sorted(m["run_id"] for m in fx["measurements"]
                         if measure_rules.loop_measurement(m["kind"], m["instrument"], m["run_id"], m["measurement_id"]))
            self.assertEqual(own, fx["model_named_measurements"], name)

    def test_a_check_added_after_the_run_ended_is_not_the_runs(self):
        fx = record("storefront-paidrun8")
        made = collections.Counter(v for m, v in made_by(fx).items() if m.startswith("s-"))
        self.assertEqual(made, {"run": 7, "after_run": 10})
        self.assertEqual(loop_rules.run_ended_at(fx["steps"]), "2026-12-13T14:52:49+00:00")
        self.assertEqual(measure_rules.made_by("q-1a", None), "run")
        self.assertEqual(measure_rules.made_by("ms-1", "ms-1", "2026-01-02", "2026-01-01"), "box")
        self.assertEqual(measure_rules.made_by("q-1a", "ms-1", "2026-01-01T00:00:00.000Z", "2026-01-01T00:00:00+00:00"),
                         "run")
        self.assertIsNone(loop_rules.run_ended_at([]))
        self.assertEqual(loop_rules.run_ended_at([{"seq": 1, "event": "started", "at": "1"},
                                                  {"seq": 1, "event": "ended", "at": "3"},
                                                  {"seq": 2, "event": "started", "at": "2"}]), "3")

    def test_a_usable_replay(self):
        fx = record("latency-run-3")
        usable = sorted(m["run_id"] for m in fx["measurements"] if measure_rules.usable_replay(
            m["kind"], m["status"], (fx["replays"].get(m["run_id"]) or {}).get("p50_ms"), False))
        self.assertEqual(usable, sorted(r["run_id"] for r in fx["model_latency"]))
        self.assertFalse(measure_rules.usable_replay("latency", "complete", 7, True))
        self.assertFalse(measure_rules.usable_replay("latency", "aborted", 7, False))
        self.assertFalse(measure_rules.usable_replay("latency", "complete", None, False))
        self.assertFalse(measure_rules.usable_replay("quality", "complete", 7, False))


class Changes(unittest.TestCase):
    """Facts 4, 8, 9 and 33."""

    def test_the_kept_changes_are_numbered_as_the_model_numbers_them(self):
        for name in RECORDS:
            fx = record(name)
            keys = ("candidate_id", "change_n", "kept_at", "tried_at")
            self.assertEqual(instants(decide_rules.kept_changes(fx["candidate_events"]), keys),
                             instants(sorted(fx["model_kept_changes"], key=lambda c: c["change_n"]), keys), name)
        self.assertEqual(len(record("storefront-paidrun8")["model_kept_changes"]), 3)

    def test_a_change_dropped_after_it_was_kept_is_not_numbered(self):
        ev = [{"candidate_id": "a", "event": "open", "at": "1"}, {"candidate_id": "a", "event": "kept", "at": "2"},
              {"candidate_id": "a", "event": "dropped", "at": "3"},
              {"candidate_id": "b", "event": "open", "at": "2"}, {"candidate_id": "b", "event": "kept", "at": "4"},
              {"candidate_id": "b", "event": "merged", "at": "5"}]
        self.assertEqual(decide_rules.kept_changes(ev), [
            {"candidate_id": "b", "status": "merged", "tried_at": "2", "kept_at": "4", "change_n": 1}])

    def tries(self, fx: dict, cid: str, role: str) -> list[dict]:
        """A change's tries of one role: its full answer runs that are no rerun of chosen questions."""
        full = {m["run_id"] for m in fx["measurements"] if not m["rerun"] and m["status"] == "complete"}
        return [fx["tries"][r["run_id"]] for r in sorted(fx["candidate_runs"], key=lambda r: r["run_id"])
                if r["candidate_id"] == cid and r["role"] == role and r["run_id"] in full]

    def test_a_changes_effect_is_the_questions_right_on_every_try(self):
        """Ruling 3. The model showed one try's passes on FeederWatch (77 to 86) beside its own count of
        questions right on every try (74 to 86). The rule holds the second on both sides."""
        fx = record("feederwatch-paidrun10")
        (cid,) = [c for c, m in fx["model_candidates"].items() if m["effect_after"] is not None]
        m = fx["model_candidates"][cid]
        self.assertEqual((m["effect_before"], m["effect_after"]), (77, 86))  # today's model: one try
        self.assertEqual((m["base_right_every"], m["cand_right_every"], m["out_of"]), (74, 86, 88))
        got = decide_rules.quality_effect(self.tries(fx, cid, "baseline"), self.tries(fx, cid, "candidate"))
        self.assertEqual(got, {"kind": "measured", "unit": "questions", "before": 74, "before_of": 88,
                               "after": 86, "after_of": 88})

    def test_the_effect_equals_the_model_where_the_model_already_read_it_that_way(self):
        fx = record("storefront-paidrun8")
        for cid, m in fx["model_candidates"].items():
            got = decide_rules.quality_effect(self.tries(fx, cid, "baseline"), self.tries(fx, cid, "candidate"))
            if m["effect_after"] is None:
                self.assertIsNone(got, cid)
            else:
                self.assertEqual((got["before"], got["after"], got["after_of"]),
                                 (m["effect_before"], m["effect_after"], m["out_of"]), cid)
                self.assertEqual((got["before"], got["after"]), (m["base_right_every"], m["cand_right_every"]))

    def test_a_question_right_on_one_try_and_wrong_on_the_other_is_not_right(self):
        a = {"q1": ("right", "pass"), "q2": ("right", "pass"), "q3": ("", "unsure")}
        b = {"q1": ("right", "pass"), "q2": ("wrong_value", "fail")}
        self.assertEqual(decide_rules.right_on_every_try([a, b]), (1, 3))
        self.assertEqual(decide_rules.right_on_every_try([a, b], ["q1", "q9"]), (1, 1))
        self.assertIsNone(decide_rules.quality_effect([a], []))

    def test_a_latency_changes_confirm_and_its_base(self):
        fx = record("latency-run-3")
        (cid,) = fx["model_candidates"]
        m = fx["model_candidates"][cid]
        confirms = [{"run_id": r["run_id"], "started_at": x["started_at"], "from_storage": fx["replays"][r["run_id"]]["from_storage"],
                     "usable": measure_rules.usable_replay(x["kind"], x["status"], fx["replays"][r["run_id"]]["p50_ms"], False)}
                    for r in fx["candidate_runs"] if r["role"] == "confirm"
                    for x in fx["measurements"] if x["run_id"] == r["run_id"]]
        run = decide_rules.latest_confirm(confirms)
        self.assertEqual(run, m["confirm_run_id"])
        self.assertEqual(decide_rules.side_baseline(fx["comparisons"], run),
                         (m["side_baseline_run_id"], m["baseline_basis"]))
        self.assertEqual(m["baseline_basis"], "same_run")

    def test_a_confirm_no_table_answered_is_not_the_changes_effect(self):
        c = [{"run_id": "old", "started_at": "1", "usable": True, "from_storage": 3},
             {"run_id": "live", "started_at": "2", "usable": True, "from_storage": 0},
             {"run_id": "aborted", "started_at": "3", "usable": False, "from_storage": 3}]
        self.assertEqual(decide_rules.latest_confirm(c), "old")
        self.assertIsNone(decide_rules.latest_confirm(c[1:]))
        cmp = [{"instrument": "replay", "candidate_run_id": "old", "base_run_id": "b0", "base_kind": "baseline",
                "at": "1", "comparison_id": "x"}]
        self.assertEqual(decide_rules.side_baseline(cmp, "old"), (None, None))
        self.assertEqual(decide_rules.side_baseline(cmp, None), (None, None))

    def test_the_edit_that_undoes_an_edit(self):
        for name in RECORDS:
            fx = record(name)
            undone = propose_rules.undone_by(fx["model_edits"])
            self.assertEqual({c: undone.get(c) for c in fx["model_undone_by"]}, fx["model_undone_by"], name)
        edits = [{"candidate_id": "c3", "undoes": "c1"}, {"candidate_id": "c2", "undoes": "c1"}, {"candidate_id": "c1"}]
        self.assertEqual(propose_rules.undone_by(edits), {"c1": "c2"})


class SearchChecks(unittest.TestCase):
    """Fact 2, ruling 2: the loop's account says which check a run stands on."""

    def states(self, fx: dict) -> dict[str, dict]:
        made = made_by(fx)
        checks = [{"scorecard_id": c["scorecard_id"], "candidate_id": c["candidate_id"] or "", "made_by": made[c["run_id"]],
                   "last_event": c["last_event"], "answer_checked": c["answer_checked"]}
                  for c in sorted(fx["model_search_checks"], key=lambda c: (c["started_at"], c["run_id"]))]
        cmp = {c["comparison_id"]: c for c in fx["comparisons"]}
        steps = [{"result": d["result"], **{k: cmp[d["comparison_id"]][k] for k in ("base_scorecard_id", "candidate_scorecard_id")}}
                 for d in sorted(fx["decisions"], key=lambda d: d["at"]) if d["instrument"] == "search"]
        return search_loop.check_states(checks, steps)

    def test_each_of_the_runs_checks_stands_where_the_model_says(self):
        fx = record("storefront-paidrun8")
        got = self.states(fx)
        model = {c["scorecard_id"]: c for c in fx["model_search_checks"]}
        self.assertEqual(len(got), 7)  # the run's own; the ten a box added later have no state
        self.assertEqual({s: v["state"] for s, v in got.items()}, {s: model[s]["state"] for s in got})
        self.assertEqual(collections.Counter(v["state"] for v in got.values()),
                         {"base": 1, "answer_checked": 2, "before_answers": 4})

    def test_the_current_check_is_the_loops_not_one_added_later(self):
        fx = record("storefront-paidrun8")
        (model,) = [c for c in fx["model_search_checks"] if c["is_current"]]
        self.assertTrue(model["run_id"].endswith("-tr-end-smm"))  # today's model: added two days after the run
        (mine,) = [s for s, v in self.states(fx).items() if v["current"]]
        self.assertEqual(mine, fx["search_scorecards"]["s-261213142557_9efa75-c2"])  # the newest change kept at search
        self.assertNotIn(model["scorecard_id"], self.states(fx))

    def test_a_checks_state(self):
        s = search_loop.check_state
        self.assertEqual([s(True, None, None, False), s(False, None, "kept", True), s(False, "dropped", "dropped", False),
                          s(False, "kept", "dropped", True), s(False, "kept", "kept", True), s(False, "kept", "open", False),
                          s(False, "undecided", "open", False)], list(search_loop.CHECK_STATES))

    def test_a_decision_against_a_check_off_the_loop_moves_nothing(self):
        self.assertEqual(search_loop.walk("b", [("kept", "b", "c1", True), ("dropped", "c1", "c2", True),
                                                ("kept", "x", "c3", True), ("kept", "c1", "c4", False)]),
                         ("c1", [True, True, False, False]))


if __name__ == "__main__":
    unittest.main()
