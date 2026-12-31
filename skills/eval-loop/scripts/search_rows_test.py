#!/usr/bin/env python3
"""Tests for search_rows.py: what each answer searched for and got back."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import search_rows  # noqa: E402


def hit(eid, pos, in_source, *texts):
    src = eid.split(":")[1]
    return {"entity_id": eid, "source": src, "relevance": None, "position": pos, "position_in_source": in_source,
            "matched_targets": [{"search_text": t, "relevance": None} for t in texts] if eid[:7] != "source:" else None}


def search(qid, targets, hits, **extra):
    return {"kind": "tool_call", "qid": qid, "sample": None, "phase": "baseline", "tool": "get_context",
            "search_targets": [{"target_type": k, "search_text": t} for k, t in targets],
            # Real events carry both, as run_baseline writes them.
            "targets": [f"{k}: {t}" for k, t in targets],
            "scopes": [{"environment": "e", "package": "p"}], "error": None,
            "rankedSummary": {"entityIds": [h["entity_id"] for h in hits], "hits": hits}, **extra}


def attempt(qid):
    return {"kind": "attempt", "qid": qid, "sample": None, "phase": "baseline"}


CASE = {"qid": "q1", "coverage": "covered",
        "expectedEntities": {"required": ["measure:orders:revenue", "dimension:orders:region", "view:orders:by_month"]}}

EVENTS = [
    search("q1", [("measure", "revenue"), ("dimension", "sales region"), ("dimension", "nothing here")], [
        hit("source:customers:customers", 1, 0),
        hit("dimension:customers:territory", 2, 1, "sales region"),
        hit("source:orders:orders", 3, 0),
        hit("measure:orders:count", 4, 1, "revenue"),
        hit("measure:orders:revenue", 5, 2, "revenue"),
        hit("dimension:orders:state", 6, 3, "sales region"),
    ]),
    {"kind": "tool_call", "qid": "q1", "sample": None, "phase": "baseline", "tool": "execute_query",
     "query": "run: orders -> { aggregate: revenue }", "modelPath": "m.malloy", "error": None, "rankedSummary": None},
    attempt("q1"),
]


class Rows(unittest.TestCase):
    def setUp(self):
        self.out = search_rows.rows(EVENTS, {"q1": CASE})

    def test_each_call_is_a_row_in_order_with_its_mode(self):
        calls = self.out["tool_call"]
        self.assertEqual([(c["seq"], c["tool"], c["mode"], c["entities_returned"]) for c in calls],
                         [(1, "get_context", "ranked", 6), (2, "execute_query", "", None)])
        self.assertIn('"query": "run: orders', calls[1]["arguments"])

    def test_a_target_that_got_nothing_is_kept(self):
        got = {t["search_text"]: (t["entities_returned"], t["required_returned"]) for t in self.out["search_target"]}
        self.assertEqual(got, {"revenue": (2, 1), "sales region": (2, 0), "nothing here": (0, 0)})

    def test_hits_are_ranked_by_position_within_each_source_for_their_target(self):
        rows = [(h["target_index"], h["source_rank"], h["source"], h["entity_rank_in_target"], h["entity_id"])
                for h in self.out["search_hit"]]
        self.assertEqual(rows, [
            (1, 2, "orders", 1, "measure:orders:count"),
            (1, 2, "orders", 2, "measure:orders:revenue"),
            (2, 1, "customers", 1, "dimension:customers:territory"),
            (2, 2, "orders", 1, "dimension:orders:state"),
            # Matched no target: the source cards, so every source has a row.
            (0, 1, "customers", 1, "source:customers:customers"),
            (0, 2, "orders", 1, "source:orders:orders"),
        ])
        self.assertEqual([h["entity_id"] for h in self.out["search_hit"] if h["is_required"]],
                         ["measure:orders:revenue"])
        self.assertEqual([h["matched"] for h in self.out["search_hit"]], [True] * 4 + [False] * 2)

    def test_a_missed_need_is_never_asked_or_undecided(self):
        needs = search_rows.needs(CASE, EVENTS, ("q1", None, "baseline"))
        got = {n["need"]: (n["found"], n["delivery"], n["miss_reason"]) for n in needs}
        self.assertEqual(got, {
            "measure:orders:revenue": (True, "exact", ""),
            # A dimension target was sent and region did not come back.
            "dimension:orders:region": (False, "missing", "undecided"),
            # No view target was sent at all.
            "view:orders:by_month": (False, "missing", "never_asked"),
        })

    def test_a_call_whose_response_was_not_recorded_leaves_misses_unknown(self):
        spilled = {**EVENTS[0], "rankedSummary": None}
        out = search_rows.rows([spilled, attempt("q1")], {"q1": CASE})
        self.assertEqual((out["tool_call"][0]["unmeasured"], out["tool_call"][0]["entities_returned"]), (True, None))
        self.assertEqual(out["search_hit"], [])
        needs = search_rows.needs(CASE, [spilled], ("q1", None, "baseline"))
        self.assertEqual({(n["found"], n["miss_reason"], n["unmeasured"]) for n in needs},
                         {(None, "", True)})

    def test_an_older_event_with_only_target_strings_is_read(self):
        old = {**EVENTS[0], "search_targets": None, "targets": ["measure: revenue"]}
        out = search_rows.rows([old], {"q1": CASE})
        self.assertEqual([(t["target_type"], t["search_text"]) for t in out["search_target"]], [("measure", "revenue")])

    def test_a_listing_is_its_own_mode(self):
        listing = {**EVENTS[0], "search_targets": [], "targets": None, "target_shapes": None}
        self.assertEqual(search_rows.mode(listing), "listing")
        enum = {**EVENTS[0], "search_targets": [{"target_type": "measure"}]}
        self.assertEqual(search_rows.mode(enum), "enumerated")


if __name__ == "__main__":
    unittest.main()
