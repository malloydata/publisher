"""The replay through the boxes reaches today's outcome (query_replay.compare,
then record.confirm_outcome), and keeps its rows when stored."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, decide_rules, measure_replay, score_replay, values
from boxes.store import Store

import query_replay as qr  # noqa: E402
import record  # noqa: E402
from query_replay_test import result  # noqa: E402

BAND, FLOOR = 0.2, 10.0


def row(qid, ms, sha="s1", source="orders", **kw):
    """query_replay_test's replay row, with what a real row also carries."""
    return result(qid, ms, sha, source=source, served_by={"kind": "live"}, served_from=["none"], **kw)


def items_of(rows):
    return [{"qid": r["qid"], "query": r["query"], "givens": r["givens"], "modelPath": "m.malloy", "count": 1}
            for r in rows]


def boxes_outcome(old, new, before=None, after=None, readable=True):
    """Measure (from the rows), Score, Compare and Decide: (result, reason), and the Decision."""
    w = values.Workload(set_name="t", version="v1", items=items_of(old))
    base = measure_replay.measurement_of(w.items, old, before or {}, "sb-base", w.id, "t0", "t1")
    cand = measure_replay.measurement_of(items_of(new), new, after or {}, "sb-cand", w.id, "t2", "t3")
    k = score_replay.goldens(base if readable else None, w.id)
    c = compare.compare(score_replay.score(base, k, w), score_replay.score(cand, k, w))
    d = decide.decide(c, decide.replay_rule(BAND, FLOOR), [], "cd-1")
    detail = d.conditions[0]["detail"]
    reason = next((k for k, w in decide_rules.REASON_WORDS.items() if detail.startswith(w)), None)
    return (d.result, reason), d


def today(old, new, before=None, after=None, readable=True):
    if not readable:
        return record.confirm_outcome({})
    return record.confirm_outcome(qr.compare(old, new, BAND, FLOOR, qr.data_moved(before, after)))


BASE = [row("a", 100), row("b", 200), row("c", 300, source="users")]
CASES = {
    "confirmed": (BASE, [row("a", 50), row("b", 205), row("c", 300, source="users")], None, None),
    "slower": (BASE, [row("a", 50), row("b", 400), row("c", 300, source="users")], None, None),
    "answers changed, and slower": (BASE, [row("a", 50, "s2"), row("b", 400), row("c", 300, source="users")],
                                    None, None),
    "a query now fails": (BASE, [row("a", None, None, error="HTTP 500"), row("b", 200),
                                 row("c", 300, source="users")], None, None),
    "a query went missing": (BASE, [row("a", 100), row("b", 200)], None, None),
    # a's source moved: a is set aside, and b, on a source that did not
    # move, is still found slower.
    "data moved under one query, and another slower": (
        [row("a", 100), row("b", 200, source="users"), row("c", 300, source="users")],
        [row("a", 50, "s2"), row("b", 400, source="users"), row("c", 300, source="users")],
        {"orders": 500, "users": 9}, {"orders": 520, "users": 9}),
    # a's source moved and its rows held: a is still set aside, so its slower
    # time is not read (Score marks it data_moved).
    "data moved under a query whose rows held": (
        [row("a", 100), row("b", 200, source="users"), row("c", 300, source="users")],
        [row("a", 400), row("b", 200, source="users"), row("c", 300, source="users")],
        {"orders": 500, "users": 9}, {"orders": 520, "users": 9}),
}


class Referee(unittest.TestCase):
    def test_each_case_reaches_todays_outcome(self):
        got = {}
        for name, (old, new, before, after) in CASES.items():
            got[name] = (today(old, new, before, after), boxes_outcome(old, new, before, after)[0])
        got["undecided: the comparison could not be read"] = (
            today(BASE, BASE, readable=False), boxes_outcome(BASE, BASE, readable=False)[0])
        both = {name: (a,) * 2 for name, a in {
            "confirmed": ("kept", None),
            "slower": ("dropped", "slower"),
            "answers changed, and slower": ("dropped", "rows_changed"),
            "a query now fails": ("dropped", "query_failed"),
            "a query went missing": ("undecided", "answers_unchecked"),
            "data moved under one query, and another slower": ("dropped", "slower"),
            "data moved under a query whose rows held": ("kept", None),
            "undecided: the comparison could not be read": ("undecided", "compare_unreadable")}.items()}
        self.assertEqual(got, both)

    def test_each_decision_says_why(self):
        reasons = {name: boxes_outcome(*case)[1].reason for name, case in CASES.items()}
        self.assertEqual(reasons["slower"],
                         "dropped: a call was slower with its tables by more than the band (20% and 10 ms): "
                         "b 200 -> 400 ms; items lost (1): b")
        self.assertEqual(reasons["answers changed, and slower"],
                         "dropped: a call returned other rows with its tables: a; items lost (2): a, b")
        self.assertEqual(reasons["a query went missing"],
                         "undecided: an answer could not be checked: a call was missing or cut off or hashed at "
                         "another precision: c")
        self.assertEqual(boxes_outcome(BASE, BASE, readable=False)[1].reason,
                         "undecided: its comparison with the baseline (summary.json) could not be read")


class Verdicts(unittest.TestCase):
    def test_each_query_is_judged_against_its_key_row_and_timed(self):
        w = values.Workload(set_name="t", version="v1", items=items_of(BASE))
        base = measure_replay.measurement_of(w.items, BASE, {}, "sb", w.id, "t0", "t1")
        new = [row("a", 50, "s2"), row("b", 200, result_cache="every call")]
        cand = measure_replay.measurement_of(items_of(new), new, {}, "sb2", w.id, "t2", "t3")
        sc = score_replay.score(cand, score_replay.goldens(base, w.id), w)
        self.assertEqual([(v["qid"], v["status"], v["score"]) for v in sc.items],
                         [("a", "changed", None), ("b", "same", None), ("c", "missing", None)])
        self.assertEqual({k: sc.totals[k] for k in ("items", "same", "changed", "missing", "compared",
                                                    "weighted_ms", "goldens_from")},
                         {"items": 3, "same": 1, "changed": 1, "missing": 1, "compared": 2, "weighted_ms": 250.0,
                          "goldens_from": base.id})

    def test_a_scorecard_and_its_measurement_read_back_equal(self):
        w = values.Workload(set_name="t", version="v1", items=items_of(BASE))
        m = measure_replay.measurement_of(w.items, [{**r, "rows": [{"n": 1}]} for r in BASE], {"orders": 5}, "sb",
                                          w.id, "t0", "t1")
        sc = score_replay.score(m, score_replay.goldens(m, w.id), w)
        with tempfile.TemporaryDirectory() as t:
            st = Store(pathlib.Path(t), "p")
            s = values.Subject(content_hash="c", environment="e", package="p", model_path="m.malloy", mcp_url="",
                               publisher="http://localhost:1", search_mode="")
            st.write_measurement(m, s, w)
            st.write_scorecard(sc)
            self.assertEqual(st.measurement(m.id), m)
            self.assertEqual(st.scorecard(sc.id), sc)
            self.assertEqual(st.rows("measurement", run_id=m.id)[0]["kind"], "latency")


if __name__ == "__main__":
    unittest.main()
