"""The search check reads each stored try over repeats: a question stands on its worst.

The owner's ruling of 2026-12-15, built after run 3 (2026-12-17): the server's field picker
answers one stored search another way from call to call, so a search check with one sending a
side dropped every change on a question that "lost" on the picker alone. Each stored try is now
sent N times on each side, a question stands on its worst search outcome over its repeats, and a
loss counts only when the candidate's worst is below the base's worst.

The real-data tests replay run 3's stored calls (repeats_run3.json): species-10k, which c4 "lost"
though c4 only adds a measure, and biggest-count, which c4 gained.
"""
import json
import pathlib
import unittest

import boxes  # noqa: F401
from boxes import compare, compare_rules, decide, diagnose_search, fixtures, measure_search, score_search, values

HERE = pathlib.Path(__file__).resolve().parent
RUN3 = json.loads((HERE / "repeats_run3.json").read_text())["questions"]
SPECIES = "feederwatch-species-10k-checklists-2023"
BIGGEST = "feederwatch-biggest-count-2023"
LEVEL = "dimension:observations:species.species_level_code"
# What run 3's model versions said each join reads (score_rules.joins_of over their stored fields): the
# same on the base and on c4.
JOINS = {"observations": {"species": "species", "sites": "sites"}}


def routes_of(w: values.Workload, side: str, subject: values.Subject) -> values.Routes:
    items = [{"qid": q, "golden_sha": "", "state": "reproduces", "missing": [],
              "routes": [{"query": "run: x", "reading": 0, "source": r["source"], "view": "", "joins": r["joins"],
                          "fields": [n.split(":")[2] for n in r["needs"]], "needs": r["needs"], "state": r["state"],
                          "note": ""} for r in RUN3[q][side]["routes"]]}
             for q in (SPECIES, BIGGEST)]
    return values.Routes(workload_id=w.id, subject_id=subject.id, content_hash=subject.content_hash, items=items)


def scorecard(plan: dict[str, list[list[str]]], side: str) -> tuple[values.Measurement, values.Scorecard]:
    """A search check of the two questions, built from run 3's stored calls. `plan`: per question, per
    stored try, which side's stored answer each repeat got ("base" or "c4"). One repeat a try is the check
    run 3 made."""
    subject = values.Subject(content_hash="c0ffee" + side, environment="examples", package="feederwatch",
                             model_path="index.malloy", mcp_url="", publisher="", search_mode="semantic+model",
                             gate="")
    items, work = [], []
    for q in (SPECIES, BIGGEST):
        sent = []
        for k, reps in enumerate(plan[q], 1):
            for r, who in enumerate(reps, 1):
                t = RUN3[q][who]["tries"][k - 1]
                calls = [{**c, "sample": k, **({"repeat": r} if len(reps) > 1 else {})} for c in t["calls"]]
                sent.append({"run": t["run"], **({"try": k, "repeat": r} if len(reps) > 1 else {}), "calls": calls})
        n = len(plan[q][0])
        items.append({"qid": q, "request": {"tries": [], **({"repeats": n} if n > 1 else {})},
                      "event": {"tries": sent}, "latency_s": 0.0, "error": None})
        work.append({"qid": q, "question": q, "split": "dev"})
    w = values.Workload(set_name="feederwatch", version="v", items=work)
    n = len(plan[SPECIES][0])
    m = values.Measurement(instrument="search", workload_id=w.id, subject_id=subject.id,
                           search_mode="semantic+model", started_at="t0", ended_at="t1", finished=True,
                           items=items, settings={"scope": {}, **({"repeats": n} if n > 1 else {})})
    k = values.Golden(workload_id=w.id, items=[{"qid": SPECIES}, {"qid": BIGGEST}])
    return m, score_search.score(m, k, w, routes=routes_of(w, "c4" if side == "c4" else "base", subject), joins=JOINS)


def decided(base: values.Scorecard, cand: values.Scorecard) -> tuple[values.Decision, dict[str, str]]:
    c = compare.compare(base, cand)
    d = decide.decide(c, decide.SEARCH_RULE, [BIGGEST], "c4", at="t")
    return d, {i["qid"]: i["moved"] for i in c.items}


class Run3(unittest.TestCase):
    """Run 3's c4 on its own stored calls, with one sending a side and with three."""

    def test_one_sending_a_side_drops_c4_on_species_10k(self):
        # What run 3 did: c4 gained biggest-count and "lost" species-10k on its second stored try.
        _, base = scorecard({SPECIES: [["base"], ["base"]], BIGGEST: [["base"], ["base"]]}, "base")
        _, cand = scorecard({SPECIES: [["c4"], ["c4"]], BIGGEST: [["c4"], ["c4"]]}, "c4")
        d, moved = decided(base, cand)
        self.assertEqual(moved, {SPECIES: "lost", BIGGEST: "gained"})
        self.assertEqual(d.result, "dropped")

    def test_over_repeats_the_base_reads_its_own_worst_and_c4_is_kept(self):
        # c4 adds one measure on another field, so its species answers are the base's: the second stored
        # try's repeats on the base got each of the two answers run 3 saw for the same search.
        _, base = scorecard({SPECIES: [["base"] * 3, ["base", "c4", "base"]], BIGGEST: [["base"] * 3] * 2}, "base")
        _, cand = scorecard({SPECIES: [["c4"] * 3, ["c4", "c4", "base"]], BIGGEST: [["c4"] * 3] * 2}, "c4")
        v = next(v for v in base.items if v["qid"] == SPECIES)
        # The question stands on its worst repeat, and its score is each stored try's worst.
        self.assertEqual((v["status"], v["score"]), ("never", 0.5))
        d, moved = decided(base, cand)
        self.assertEqual(moved, {SPECIES: "same", BIGGEST: "gained"})
        self.assertEqual(d.result, "kept")

    def test_a_loss_counts_only_when_the_candidates_worst_is_below_the_bases(self):
        _, base = scorecard({SPECIES: [["base"] * 3, ["base"] * 3], BIGGEST: [["base"] * 3] * 2}, "base")
        _, cand = scorecard({SPECIES: [["c4"] * 3, ["base", "c4", "base"]], BIGGEST: [["c4"] * 3] * 2}, "c4")
        d, moved = decided(base, cand)
        self.assertEqual((moved[SPECIES], d.result), ("lost", "dropped"))

    def test_a_question_whose_repeats_differ_on_the_base_is_unsteady_and_names_what_it_competes_with(self):
        m, base = scorecard({SPECIES: [["base"] * 3, ["base", "c4", "base"]], BIGGEST: [["base"] * 3] * 2}, "base")
        v = next(v for v in base.items if v["qid"] == SPECIES)
        [u] = v["unsteady"]
        self.assertEqual((u["try"], u["outcomes"], u["lacked"]), (2, ["first_search", "never", "first_search"], [LEVEL]))
        # What the picker served for "species name" on the repeat that lacked it.
        self.assertEqual(u["competing"], ["dimension:observations:species.common_name",
                                          "dimension:observations:species.latin_name",
                                          "dimension:species:common_name", "dimension:species:latin_name"])
        self.assertEqual(base.totals["unsteady"], [SPECIES])
        # A finding, the model's: publish each field once.
        [f] = [f for f in diagnose_search.diagnose(base, m, at="t") if f.cause == "unsteady"]
        self.assertEqual((f.need, f.owner, f.code, [i["qid"] for i in f.items]), (LEVEL, "model", "SCOPE", [SPECIES]))
        self.assertIn("competes with dimension:observations:species.common_name", "\n".join(diagnose_search.lines(f)))
        # The stored rows: one per stored try, with its repeats.
        rows = [r for r in score_search.need_rows(base)["search_try"] if r["qid"] == SPECIES]
        self.assertEqual([(r["try_n"], r["search_outcome"], r["repeats"], r["repeat_outcomes"], r["unsteady"])
                          for r in rows],
                         [(1, "first_search", 3, "first_search,first_search,first_search", False),
                          (2, "never", 3, "first_search,never,first_search", True)])
        self.assertIn("species.common_name", rows[1]["competing"])
        # The headline counts each stored try once, at its worst.
        self.assertEqual([t["every"]["of"] for t in base.totals["tries"]], [2, 2])

    def test_a_steady_question_is_not_unsteady(self):
        _, base = scorecard({SPECIES: [["base"] * 3] * 2, BIGGEST: [["base"] * 3] * 2}, "base")
        self.assertEqual(base.totals["unsteady"], [])
        self.assertFalse(any(v.get("unsteady") for v in base.items))


class SentNTimes(unittest.TestCase):
    def test_each_stored_try_is_sent_n_times_and_each_sending_is_kept(self):
        fixtures.SENT.clear()
        search = {"search_targets": [{"target_type": "measure", "search_text": "revenue"}]}
        item = {"qid": "q", "question": "q?", "tries": [{"run": "r1", "calls": [search]}, {"run": "r2", "calls": [search]}]}
        m = measure_search.measure([item], fixtures.SUBJECT, "wl-1", fixtures.send, repeats=3)
        self.assertEqual(len(fixtures.SENT), 6)
        it = m.items[0]
        self.assertEqual([(t["run"], t["try"], t["repeat"]) for t in it["event"]["tries"]],
                         [("r1", 1, 1), ("r1", 1, 2), ("r1", 1, 3), ("r2", 2, 1), ("r2", 2, 2), ("r2", 2, 3)])
        self.assertEqual([(c["sample"], c["repeat"]) for t in it["event"]["tries"] for c in t["calls"]],
                         [(1, 1), (1, 2), (1, 3), (2, 1), (2, 2), (2, 3)])
        self.assertEqual(it["request"]["repeats"], 3)
        self.assertEqual(measure_search.item_summary(it["request"], it["event"])["searches_sent"], 6)

    def test_one_repeat_sends_as_before(self):
        fixtures.SENT.clear()
        search = {"search_targets": [{"target_type": "measure", "search_text": "revenue"}]}
        m = measure_search.measure([{"qid": "q", "tries": [{"run": "r1", "calls": [search]}]}], fixtures.SUBJECT,
                                   "wl-1", fixtures.send)
        self.assertEqual((len(fixtures.SENT), sorted(m.items[0]["request"]), [sorted(t) for t in m.items[0]["event"]["tries"]]),
                         (1, ["tries"], [["calls", "run"]]))


class SameRepeatsOrRefused(unittest.TestCase):
    def test_compare_refuses_a_base_sent_once_and_a_candidate_sent_three_times(self):
        _, base = scorecard({SPECIES: [["base"], ["base"]], BIGGEST: [["base"], ["base"]]}, "base")
        _, cand = scorecard({SPECIES: [["c4"] * 3] * 2, BIGGEST: [["c4"] * 3] * 2}, "c4")
        self.assertEqual(cand.totals["settings"]["repeats"], 3)
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(base, cand)
        self.assertIn("repeats (base 1, candidate 3", str(e.exception))
        self.assertIn(("search", "repeats"), compare_rules.UNRECORDED)

    def test_the_setting_reads_eval_toml_and_defaults_to_three(self):
        from boxes import measure_rules

        class Cfg:
            def __init__(self, v):
                self.v = v

            def get(self, section, key):
                return self.v if (section, key) == ("search", "repeats") else None
        self.assertEqual((measure_rules.search_repeats(), measure_rules.search_repeats(Cfg(5)),
                          measure_rules.search_repeats(Cfg(None))), (3, 5, 3))
        with self.assertRaises(ValueError) as e:
            measure_rules.search_repeats(Cfg(0))
        self.assertIn("search.repeats", str(e.exception))


if __name__ == "__main__":
    unittest.main()
