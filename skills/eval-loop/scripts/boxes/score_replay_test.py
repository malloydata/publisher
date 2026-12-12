"""The replay through the boxes reaches R measure --confirm's outcome
(query_replay.compare, what answered each query, then decide_rules.latency_keep),
with the same result and reason code, and keeps its rows when stored."""
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, decide_rules, measure_replay, score_replay, values
from boxes.store import Store, decision_reason

import query_replay as qr  # noqa: E402
from query_replay_test import result  # noqa: E402

BAND, FLOOR = 0.2, 10.0


def row(qid, ms, sha="s1", source="orders", by="live", **kw):
    """query_replay_test's replay row, with what a real row also carries:
    what answered it (`by`: live, a table kind such as rollup, or None when
    the server did not say)."""
    return result(qid, ms, sha, source=source, served_by={"kind": by} if by else None,
                  served_from=(["none"] if by == "live" else ["storage"] if by else []), **kw)


def items_of(rows):
    return [{"qid": r["qid"], "query": r["query"], "givens": r["givens"], "modelPath": "m.malloy", "count": 1}
            for r in rows]


def boxes_outcome(old, new, before=None, after=None, readable=True, aims=(), rewritten=None, expected=None):
    """Measure (from the rows), Score, Compare and Decide: (result, reason code), and the Decision."""
    w = values.Workload(set_name="t", version="v1", items=items_of(old))
    base = measure_replay.measurement_of(w.items, old, before or {}, "sb-base", w.id, "t0", "t1")
    cand = measure_replay.measurement_of(items_of(new), new, after or {}, "sb-cand", w.id, "t2", "t3")
    k = score_replay.goldens(base if readable else None, w.id)
    c = compare.compare(score_replay.score(base, k, w),
                        score_replay.score(cand, k, w, rewritten=rewritten, expected=expected))
    d = decide.decide(c, decide.replay_rule(BAND, FLOOR), list(aims), "cd-1")
    return (d.result, decision_reason(d) or None), d


def today(old, new, before=None, after=None, readable=True, aims=(), rewritten=None, expected=None):
    """R measure --confirm's decision: record.confirm_decision over the replay's
    summary.json compare and what answered each query (record.answered_by)."""
    answered = {r["qid"]: score_replay.answered_from(r) for r in new if not r.get("error")}
    cmp_ = qr.compare(old, new, BAND, FLOOR, qr.data_moved(before, after), expected, None, rewritten) \
        if readable else {}
    return decide_rules.latency_keep(cmp_, answered=answered, aimed=list(aims))


BASE = [row("a", 100), row("b", 200), row("c", 300, source="users")]
T = "rollup"  # a stored table answered it
CASES = {
    "confirmed": (BASE, [row("a", 50, by=T), row("b", 205), row("c", 300, source="users")], None, None),
    "slower": (BASE, [row("a", 50, by=T), row("b", 400), row("c", 300, source="users")], None, None),
    "answers changed, and slower": (BASE, [row("a", 50, "s2", by=T), row("b", 400), row("c", 300, source="users")],
                                    None, None),
    "a query now fails": (BASE, [row("a", None, None, error="HTTP 500"), row("b", 200, by=T),
                                 row("c", 300, source="users")], None, None),
    "a query went missing": (BASE, [row("a", 100, by=T), row("b", 200)], None, None),
    # a's source moved: a is set aside, and b, on a source that did not
    # move, is still found slower.
    "data moved under one query, and another slower": (
        [row("a", 100), row("b", 200, source="users"), row("c", 300, source="users")],
        [row("a", 50, "s2", by=T), row("b", 400, source="users"), row("c", 300, source="users")],
        {"orders": 500, "users": 9}, {"orders": 520, "users": 9}),
    # a's source moved and its rows held: a is still set aside, so its slower
    # time is not read (Score marks it data_moved).
    "data moved under a query whose rows held": (
        [row("a", 100), row("b", 200, source="users"), row("c", 300, source="users")],
        [row("a", 400, by=T), row("b", 200, source="users"), row("c", 300, source="users")],
        {"orders": 500, "users": 9}, {"orders": 520, "users": 9}),
    # Every query ran live: no stored table answered anything.
    "no stored table answered": (BASE, [row("a", 50), row("b", 200), row("c", 300, source="users")], None, None),
    # The server said nothing about what answered.
    "the server did not say what answered": (
        BASE, [row("a", 50, by=None), row("b", 200, by=None), row("c", 300, source="users", by=None)], None, None),
}
# Cases with more inputs: (old, new, before, after, aims, rewritten, expected).
MORE = {
    # The candidate rewrote a's caller on purpose: compared across the rewrite.
    "a declared rewrite": (BASE, [{**row("a", 50, by=T), "query": "run: s -> a_stored"}, row("b", 200),
                                  row("c", 300, source="users")], None, None, (), {"a"}, None),
    # The same rewrite, not declared: its answer cannot be compared.
    "an undeclared rewrite": (BASE, [{**row("a", 50, by=T), "query": "run: s -> a_stored"}, row("b", 200),
                                     row("c", 300, source="users")], None, None, (), None, None),
    # A replay narrowed to a and b: c, which it did not set out to run, is not missing.
    "a narrowed replay": (BASE, [row("a", 50, by=T), row("b", 200)], None, None, (), None, {"a", "b"}),
    # Aimed at b, which ran live: no stored table answered what it was aimed at.
    "aimed at a query that ran live": (BASE, [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")],
                                       None, None, ("b",), None, None),
    "aimed at a query a table answered": (BASE, [row("a", 50, by=T), row("b", 200), row("c", 300, source="users")],
                                          None, None, ("a",), None, None),
}


class Referee(unittest.TestCase):
    def test_each_case_reaches_todays_outcome(self):
        got = {}
        for name, (old, new, before, after) in CASES.items():
            got[name] = (today(old, new, before, after), boxes_outcome(old, new, before, after)[0])
        new = [row("a", 50, by=T), *BASE[1:]]
        got["undecided: the comparison could not be read"] = (
            today(BASE, new, readable=False), boxes_outcome(BASE, new, readable=False)[0])
        for name, (old, new, before, after, aims, rewritten, expected) in MORE.items():
            got[name] = (today(old, new, before, after, aims=aims, rewritten=rewritten, expected=expected),
                         boxes_outcome(old, new, before, after, aims=aims, rewritten=rewritten,
                                       expected=expected)[0])
        both = {name: (a,) * 2 for name, a in {
            "confirmed": ("kept", None),
            "slower": ("dropped", "slower"),
            "answers changed, and slower": ("dropped", "rows_changed"),
            "a query now fails": ("dropped", "query_failed"),
            "a query went missing": ("undecided", "answers_unchecked"),
            "data moved under one query, and another slower": ("dropped", "slower"),
            "data moved under a query whose rows held": ("kept", None),
            "no stored table answered": ("undecided", "none_from_storage"),
            "the server did not say what answered": ("undecided", "answerer_unknown"),
            "undecided: the comparison could not be read": ("undecided", "compare_unreadable"),
            "a declared rewrite": ("kept", None),
            # Not compared, and not blocking, on both paths (query_replay.compare lists it as query_changed).
            "an undeclared rewrite": ("kept", None),
            "a narrowed replay": ("kept", None),
            "aimed at a query that ran live": ("undecided", "none_from_storage"),
            "aimed at a query a table answered": ("kept", None)}.items()}
        self.assertEqual(got, both)

    def test_the_comparison_carries_what_answered_the_rewrite_and_the_narrowing(self):
        old, new = MORE["a declared rewrite"][:2]
        w = values.Workload(set_name="t", version="v1", items=items_of(old))
        base = measure_replay.measurement_of(w.items, old, {}, "sb-base", w.id, "t0", "t1")
        k = score_replay.goldens(base, w.id)

        def cand(rows, **kw):
            m = measure_replay.measurement_of(items_of(rows), rows, {}, "sb-cand", w.id, "t2", "t3")
            return compare.compare(score_replay.score(base, k, w), score_replay.score(m, k, w, **kw))
        c = cand(new, rewritten={"a"})
        self.assertEqual((c.candidate_totals["answered"], c.candidate_totals["rewritten"],
                          c.candidate_totals["narrowed_to"]),
                         ({"a": "table", "b": "live", "c": "live"}, ["a"], None))
        c = cand(MORE["a narrowed replay"][1], expected={"a", "b"})
        self.assertEqual(([(i["qid"], i["candidate_status"]) for i in c.items], c.candidate_totals["narrowed_to"]),
                         ([("a", "same"), ("b", "same"), ("c", "undecided")], ["a", "b"]))

    def test_each_decision_says_why(self):
        reasons = {name: boxes_outcome(*case)[1].reason for name, case in CASES.items()}
        self.assertEqual(reasons["no stored table answered"],
                         "undecided: no stored table answered the calls it was aimed at: a, b, c")
        self.assertEqual(reasons["slower"],
                         "dropped: a call was slower with its tables by more than the band (20% and 10 ms): "
                         "b 200 -> 400 ms; items lost (1): b")
        self.assertEqual(reasons["answers changed, and slower"],
                         "dropped: a call returned other rows with its tables: a; items lost (2): a, b")
        self.assertEqual(reasons["a query went missing"],
                         "undecided: an answer could not be checked: a call was missing or cut off or hashed at "
                         "another precision: c")
        self.assertEqual(boxes_outcome(BASE, [row("a", 50, by=T), *BASE[1:]], readable=False)[1].reason,
                         "undecided: its comparison with the baseline (summary.json) could not be read")


def comparison(old, new, before=None, after=None, rewritten=None, expected=None, touched=None):
    w = values.Workload(set_name="t", version="v1", items=items_of(old))
    base = measure_replay.measurement_of(w.items, old, before or {}, "sb-base", w.id, "t0", "t1")
    cand = measure_replay.measurement_of(items_of(new), new, after or {}, "sb-cand", w.id, "t2", "t3")
    k = score_replay.goldens(base, w.id)
    return compare.compare(score_replay.score(base, k, w),
                           score_replay.score(cand, k, w, rewritten=rewritten, expected=expected, touched=touched))


# More shapes for the lists: faster, float noise, rows that move between calls, an untimed query, cut results.
LISTS = {
    "faster, and float noise": ([row("a", 100, rows=[{"x": 0.1 + 0.2}], n_rows=1), *BASE[1:]],
                                [row("a", 20, "s2", by=T, rows=[{"x": 0.3}], n_rows=1), row("b", 200),
                                 row("c", 900, source="users")], None, None, None, None, None),
    "rows that move between calls, an untimed query, a new query": (
        BASE, [row("a", 100, "s2", unstable_rows=True), row("b", 30, result_cache="every call"),
               row("c", 300, source="users"), row("d", 5)], None, None, None, None, None),
    "cut results, one on a source the edit did not touch": (
        BASE, [row("a", 100, rows_capped=1000), row("b", 200), row("c", 300, source="users", rows_capped=1000)],
        None, None, None, None, {"orders"}),
}


class Lists(unittest.TestCase):
    def test_the_comparison_gives_the_replay_s_own_lists(self):
        cases = {**{n: (*c, None, None, None) for n, c in CASES.items()},
                 **{n: (o, nw, b, af, rw, ex, None) for n, (o, nw, b, af, _, rw, ex) in MORE.items()}, **LISTS}
        for name, (old, new, before, after, rewritten, expected, touched) in cases.items():
            want = qr.compare(old, new, BAND, FLOOR, qr.data_moved(before, after), expected, touched, rewritten)
            got = decide.replay_lists(comparison(old, new, before, after, rewritten, expected, touched), BAND, FLOOR)
            self.assertEqual(got, want, name)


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
