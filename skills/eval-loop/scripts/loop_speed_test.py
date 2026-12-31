#!/usr/bin/env python3
"""The speed part of the evaluation loop (loop_speed.py): the rules that decide a result, and where its queries go.
Stdlib only, no server: `python3 -m unittest loop_speed_test`, a second in all."""
from __future__ import annotations

import itertools
import json
import os
import pathlib
import re
import tempfile
import types
import unittest
from typing import Any
from unittest import mock

import loop
import costmodel
import loop_speed
import publisher_client
import simulate
from boxes import same_rows

LIVE = ("http://there", "live", "sales")
PICK = {"kind": "rollup", "source": "s", "grain": ["g"], "measures": ["n"]}
T = {"tableId": "new", "kind": "rollup", "source": "s", "grain": ["g"]}


def times(*ms: float, h: str | None = "h", table: dict | None = None, error: str | None = None) -> list[dict[str, Any]]:
    by = json.dumps(table) if table else None
    if error:
        return [{"ms": None, "bytes": None, "rows_hash": None, "served_from": None, "answered_by": by, "error": error}]
    return [{"ms": m, "bytes": 10, "rows_hash": h, "served_from": "stored_table" if table else "database", "answered_by": by, "error": None} for m in ms]


SLOW, FAST = times(900, 910, 920) * 2, times(90, 95, 99, table=T) * 2        # two rounds of timing that agree


TIMED = loop_speed.measure_replay.timed_query        # the real one: the steps below put a stand-in in its place


class DayCost(unittest.TestCase):
    """costmodel.day_cost and build_pays: one query run ten times a day, with a table that answers it, for each way of billing."""
    TIB = 2 ** 40
    Q = {"a": {"runs": 10, "ms": 3600.0, "bytes": TIB / 100}, "b": {"runs": 1, "ms": 3600.0, "bytes": TIB / 100}}
    TABLE = {"stored_bytes": 3e9, "build_bytes": TIB / 50, "build_ms": 7200.0, "refreshes_per_day": 2, "reads": {"a": {"ms": 360.0, "bytes": 1000}}}

    def cost(self, prices, *tables, queries=None):
        return costmodel.day_cost(prices, queries or self.Q, tables)

    def test_billed_by_data_read_each_part_is_priced_and_a_small_read_costs_the_least_that_is_billed(self):
        prices = {"usd_per_tib": 5.0, "store_usd_per_gb_month": 0.1}
        self.assertAlmostEqual(self.cost(prices)["usd"][0], 11 * 0.05)
        got, small = self.cost(prices, self.TABLE), costmodel.MIN_BYTES / self.TIB * 5.0
        for part, usd in (("still live", 0.05), ("from the table", 10 * small), ("builds", 2 * 0.1), ("storage", 0.01)):
            self.assertAlmostEqual(got["parts"][part][0], usd, msg=part)
        self.assertAlmostEqual(got["amount"], 0.26 + 10 * small)
        self.assertEqual(costmodel.build_pays(prices, self.Q, self.TABLE)[:2], ("yes", 5.0))
        self.assertEqual(costmodel.build_pays(prices, self.Q, {**self.TABLE, "refreshes_per_day": 10})[0], "no")

    def test_billed_by_running_time_is_a_range_and_never_more_than_a_day(self):
        got = self.cost({"usd_per_compute_hour": 1.0}, self.TABLE)
        self.assertAlmostEqual(got["usd"][0], (3.6 + 3.6 + 14.4) / 3600)        # the warehouse runs for others too
        self.assertAlmostEqual(got["usd"][1], (13 * 600 + 21.6) / 3600)         # it wakes for each run, and stays up ten minutes
        self.assertEqual(got["unknown"], ["storage"])
        busy = {"a": {"runs": 9999, "ms": 3600.0, "bytes": None}}
        self.assertAlmostEqual(self.cost({"usd_per_compute_hour": 1.0}, self.TABLE, queries=busy)["usd"][1], 24.0)

    def test_with_no_price_there_are_no_dollars_and_an_unknown_number_is_never_nothing(self):
        plain = {q: {**x, "bytes": None} for q, x in self.Q.items()}
        got = self.cost({}, self.TABLE, queries=plain)
        self.assertEqual((got["usd"], got["unit"], got["amount"]), (None, "ms", 3600.0 + 3600.0 + 14400.0))
        self.assertFalse(self.cost({}, {**self.TABLE, "build_ms": None}, queries=plain)["builds_known"])
        half = self.cost({"usd_per_tib": 5.0}, queries={**self.Q, "c": {"runs": 1, "ms": None, "bytes": None}})
        self.assertEqual((half["left_out"], round(half["usd"][0], 6)), (["c"], 0.55))

    def test_a_copy_in_managed_storage_reads_nothing_from_the_warehouse_and_has_its_own_price(self):
        got = self.cost({"usd_per_tib": 5.0, "managed": True, "store_usd_per_compute_hour": 100.0}, self.TABLE)
        self.assertAlmostEqual(got["parts"]["from the table"][0], 0.1)
        self.assertAlmostEqual(got["parts"]["builds"][0], 0.2 + 0.4)            # read from the warehouse, and written there
        self.assertEqual(self.cost({"usd_per_tib": 5.0, "managed": True}, self.TABLE)["unknown"], ["from the table", "builds", "storage"])


class Decide(unittest.TestCase):
    def decide(self, **pairs):
        mine = loop_speed.answers_from(PICK, [r for b, _ in pairs.values() for r in b])
        got = {q: loop_speed.query_result(b, a, mine) for q, (b, a) in pairs.items()}
        return loop_speed.decide(got)["result"], {q: r["move"] for q, r in got.items()}

    def test_a_faster_query_with_the_same_rows_is_kept(self):
        self.assertEqual(self.decide(a=(SLOW, FAST), b=(times(500, 505, 510), times(500, 505, 510))), ("kept", {"a": "faster", "b": "same"}))

    def test_a_gain_inside_the_spread_of_the_times_waits_for_a_person_unless_the_times_lie_apart(self):
        """A gain the spread hides is no keep and no reason to go back. Timed again, it is a gain when no time with the table reaches one without."""
        self.assertEqual(self.decide(a=(times(600, 1000, 1500), times(500, 700, 900, table=T))), ("waits", {"a": "noisy"}))
        wide, low = times(361, 166, 189, 185, 190, 200), times(54, 58, 48, 52, 55, 50, table=T)        # the first three of each were seen on a busy machine
        self.assertEqual(self.decide(a=(wide, low)), ("kept", {"a": "faster"}))
        self.assertEqual(self.decide(a=(wide[:3], low[:3])), ("waits", {"a": "noisy"}))                   # not timed again yet
        got = loop_speed.query_result(wide, low[:5] + times(170, table=T), loop_speed.answers_from(PICK, wide))
        self.assertEqual(got["move"], "noisy")
        reason = loop_speed.decide({"a": got})["reason"]
        self.assertIn("a took 190 ms before (166 ms to 361 ms), 54 ms now (48 ms to 170 ms). That is no reason to go back: a person decides", reason)
        self.assertEqual(self.decide(a=(SLOW, times(900, 910, 920, table=T)))[0], "dropped")                # it clearly gains nothing

    def test_one_round_of_timing_never_settles_a_query_and_two_that_agree_do(self):
        """A real run: one of a host's servers was slow for two minutes. Round one of a good table took 10 s, and round two 0.1 s."""
        old = times(1316, 1746, 2107), times(1400, 1746, 1900), times(1350, 1700, 2000)
        slow, fast, level = times(10158, 9711, 10502, table=T), times(93, 139, 145, table=T), times(1500, 1700, 1900, table=T)
        for rounds, more, found in (((slow,), True, ("waits", "noisy")), ((slow, fast), True, ("waits", "noisy")),
                                    ((slow, fast, fast), False, ("kept", "faster")), ((slow, slow), False, ("dropped", "slower")),
                                    ((slow, fast, slow), False, ("dropped", "slower")), ((slow, fast, level), False, ("waits", "noisy")),
                                    ((fast,), True, ("waits", "noisy")), ((fast, fast), False, ("kept", "faster")),            # and one lucky round
                                    ((fast, slow, slow), False, ("dropped", "slower")), ((fast, level, level), False, ("dropped", "same"))):
            before, after = (sum(x, []) for x in (old[:len(rounds)], rounds))
            got = loop_speed.query_result(before, after, loop_speed.answers_from(PICK, before))
            self.assertEqual((got["open"], (loop_speed.decide({"a": got})["result"], got["move"])), (more, found), after)
        # Another query's gain keeps no table that a round called slower and the others do not settle.
        said = loop_speed.decide({"a": loop_speed.query_result(sum(old, []), slow + fast + level, bool), "b": loop_speed.query_result(SLOW, FAST, bool)})
        self.assertEqual(said["result"], "waits")
        self.assertIn("the rounds of timing do not agree on whether the table makes a query slower: a took 1,7", said["reason"])

    def test_slower_or_different_rows_are_never_a_keep(self):
        self.assertEqual(self.decide(a=(SLOW, times(1500, 1510, 1520, table=T) * 2))[0], "dropped")
        # A query no picked table answered: nothing in the publish changed how it runs. It keeps the table from a keep, and drops none.
        self.assertEqual(self.decide(a=(SLOW, FAST), b=(times(100, 101, 102) * 2, times(400, 401, 402) * 2))[0], "waits")
        self.assertEqual(self.decide(a=(SLOW, times(90, 95, 99, h="other", table=T)))[0], "dropped")
        self.assertEqual(self.decide(a=(SLOW, times(90, 95, 99, h=None, table=T)))[0], "waits")

    def test_with_the_goal_cost_a_slower_query_drops_nothing_and_a_dearer_day_does(self):
        def said(before, after, a=(SLOW, times(1500, 1510, 1520, table=T) * 2), known=True):
            got = {"a": loop_speed.query_result(*a, loop_speed.answers_from(PICK, a[0]))}
            return loop_speed.decide(got, ({"amount": before, "unit": "bytes"}, {"amount": after, "unit": "bytes", "reads_in": "bytes", "builds_known": known}))
        kept = said(100, 60)
        self.assertEqual((kept["result"], kept["lost"]), ("kept", 1))
        self.assertIn("a day costs less with it, and every row that can be compared is the same. a got slower", kept["reason"])
        self.assertEqual(said(100, 100)["result"], "dropped")
        self.assertEqual(said(100, 60, known=False)["result"], "waits")
        self.assertEqual(said(100, 60, a=(SLOW, times(90, 95, 99, table=T, h="x")))["result"], "dropped")     # other rows

    def test_with_the_goal_cost_a_gain_that_noise_can_explain_keeps_no_table(self):
        """The day is priced with the time before, so only a gain that shows can lower it. The same times wait under both goals."""
        a = (times(600, 1000, 1500, 700, 1100, 1400), times(500, 700, 900, 650, 750, 1300, table=T))
        got = {"a": loop_speed.query_result(*a, loop_speed.answers_from(PICK, a[0]))}
        self.assertEqual(got["a"]["move"], "noisy")
        s = mock.Mock(run=dict.fromkeys(loop_speed.PRICES), queries={"a": {"runs_per_day": 100}})
        before = [{"query_id": "a", "base_ms": got["a"]["base_ms"], "base_bytes": None, "predicted_ms": None, "predicted_bytes": None}]
        after = [{**before[0], "move": "noisy", "predicted_ms": got["a"]["candidate_ms"]}]
        table = {"stored_bytes": 1, "build_bytes": None, "build_ms": 5000, "refreshes_per_day": 1}
        cost = loop_speed.day(s, before), loop_speed.day(s, after, [(table, after)])
        self.assertGreater(cost[1]["amount"], cost[0]["amount"])
        self.assertEqual([loop_speed.decide(got, c)["result"] for c in (cost, None)], ["waits", "waits"])

    def test_a_table_whose_reads_nobody_counted_waits(self):
        a = ([{**r, "bytes": 10 ** 10} for r in SLOW], [{**r, "bytes": None} for r in FAST])        # the server gives no bytes for a read of the table
        got = {"a": loop_speed.query_result(*a, loop_speed.answers_from(PICK, a[0]))}
        said = loop_speed.decide(got, ({"amount": 100, "unit": "bytes"}, {"amount": 110, "unit": "bytes", "reads_in": "bytes", "builds_known": True}))
        self.assertEqual(said["result"], "waits")
        self.assertIn("what a costs is not known, since the server does not say how many bytes it reads", said["reason"])

    def test_only_the_picked_table_gets_the_credit(self):
        older = {**T, "tableId": "old"}
        self.assertEqual(self.decide(a=(times(900, 910, 920, table=older), times(90, 95, 99, table=older)))[0], "waits")
        self.assertEqual(self.decide(a=(SLOW, times(90, 95, 99, table={**T, "grain": ["other"]})))[0], "waits")

    def test_a_query_the_table_did_not_answer_is_never_marked_faster(self):
        self.assertEqual(self.decide(a=(SLOW, FAST), b=(SLOW, times(90, 95, 99))), ("kept", {"a": "faster", "b": "noisy"}))

    def test_a_failure_drops_the_table_only_when_the_table_answers_that_query(self):
        self.assertEqual(self.decide(a=(SLOW, FAST), b=(SLOW, times(error="HTTP 500: x")))[0], "waits")
        self.assertEqual(self.decide(a=(SLOW, FAST), b=(SLOW, times(95, table=T) + times(error="HTTP 500: x")))[0], "dropped")

    def test_a_query_the_server_refuses_for_the_picked_copy_is_a_reason_to_go_back(self):
        """A query on a copy in managed storage is never answered live. The refusal names the copy; one that is only not built is none."""
        spec = {"kind": "extract", "stored_as": "lake.t"}
        no = 'EXTRACT_REFINEMENT_REFUSED: HTTP 400: {"message":"EXTRACT_REFINEMENT_REFUSED: the extract into lake.t (view s.v in m.malloy) cannot answer: a refinement'
        wait = no.replace("REFINEMENT_REFUSED", "AWAITING_BUILD")
        for error, result in ((no, "dropped"), (no.replace("lake.t ", "lake.other "), "waits"), (wait, "waits")):
            after = times(error=error)
            broke = loop_speed.query_result(SLOW, after, lambda by: False)
            broke["refused"] = broke["broke"] and loop_speed.refused_by(spec, after)
            said = loop_speed.decide({"a": loop_speed.query_result(SLOW, FAST, bool), "b": broke})
            self.assertEqual(said["result"], result, error)
        self.assertIn("b runs without the table and is refused with it", loop_speed.decide({"b": {**broke, "refused": True}})["reason"])

    def test_a_query_that_timed_out_before_and_answers_now_is_kept_and_never_a_measured_gain(self):
        results = {"a": loop_speed.query_result(times(error="timed out after 30 s: x"), FAST, bool)}
        said = loop_speed.decide(results)
        self.assertEqual((said["result"], said["gained"], results["a"]["base_ms"], results["a"]["move"]), ("kept", 0, None, "not_measured"))
        self.assertIn("was not measured", said["reason"])

    def test_a_time_out_is_told_from_the_warehouse_cache(self):
        self.assertEqual(self.decide(a=(SLOW, times(error=loop_speed.CACHED, table=T)))[0], "waits")


class SameRows(unittest.TestCase):
    """The rows are what a server gave for one query over 50 million order lines, live and from a rollup."""
    LIVE = [{"region": "South", "sales": 1562364160.0053692, "n": 18716000}, {"region": "West", "sales": 977436119.9997596, "n": 11896000},
            {"region": "Midwest", "sales": 839453899.9999756, "n": 10250000}, {"region": "Northeast", "sales": 817101759.9996245, "n": 9850000}]
    TABLE = [{"region": "South", "sales": 1562364160.0000005, "n": 18716000}, {"region": "West", "sales": 977436120.0000004, "n": 11896000},
             {"region": "Midwest", "sales": 839453900.0000004, "n": 10250000}, {"region": "Northeast", "sales": 817101760, "n": 9850000}]

    def compare(self, new, old=LIVE, by=("sales",)):
        return same_rows.compare(old, new, lambda: list(by))

    def test_rounding_is_not_another_answer(self):
        got = self.compare(self.TABLE)
        self.assertTrue(got["same"])
        self.assertEqual((f"{got['largest']:.1e}", got["said"]), ("3.4e-12", "South: sales 1562364160.0053692 and 1562364160.0000005"))

    def test_a_real_difference_is_one(self):
        first, rest = self.TABLE[0], self.TABLE[1:]
        for new, said in ((self.TABLE[:3], "4 rows and 3 rows"), ([{**first, "sales": first["sales"] * 1.0001}, *rest], "South: sales"),
                          ([{**first, "n": first["n"] + 1}, *rest], "South: n 18716000 and 18716001"), ([{**first, "n": None}, *rest], "one side only"),
                          ([{**first, "region": "north"}, *rest], "one side only"), ([first, first, *rest[1:]], "one side only")):
            got = self.compare(new)
            self.assertFalse(got["same"], new)
            self.assertIn(said, got["said"])
        self.assertFalse(self.compare([{"n": 1562364161}], [{"n": 1562364160}])["same"])        # two whole numbers are exact at any size
        self.assertFalse(self.compare([{"n": "9007199254740993"}], [{"n": "9007199254740992"}])["same"])
        self.assertTrue(self.compare([{"n": 1e-17}], [{"n": 0}])["same"])

    def test_only_the_order_a_query_sets_counts(self):
        a, b, c = {"k": "a", "n": 2}, {"k": "b", "n": 2}, {"k": "c", "n": 1}
        self.assertTrue(self.compare([b, a, c], [a, b, c], ["n"])["same"])       # a tie
        self.assertTrue(self.compare([c, a, b], [a, b, c], [])["same"])
        got = self.compare([c, a, b], [a, b, c], ["n"])
        self.assertEqual((got["same"], got["said"]), (False, "the rows are the same and their order by n is not, from row 1"))
        self.assertEqual(same_rows.ordered_by({"annotations": [{"value": "#(malloy) limit = 3 drillable ordered_by = [{ s = desc }, { \"my k\" }]\n"}]}), ["s", "my k"])


    def test_every_set_of_readings_has_one_verdict(self):
        yes, no, none = True, False, None
        table = {       # (hashes, pair, itself)
            (yes, yes, yes): "same", (yes, yes, no): "same", (yes, yes, none): "same",
            (yes, no, yes): "different", (yes, no, no): "blind", (yes, no, none): "unread",
            (yes, none, yes): "same", (yes, none, no): "same", (yes, none, none): "same",
            (no, yes, yes): "same", (no, yes, no): "same", (no, yes, none): "same",
            (no, no, yes): "different", (no, no, no): "unread", (no, no, none): "unread",
            (no, none, yes): "unread", (no, none, no): "unread", (no, none, none): "unread",
            (none, yes, yes): "same", (none, yes, no): "blind", (none, yes, none): "blind",
            (none, no, yes): "unread", (none, no, no): "blind", (none, no, none): "unread",
            (none, none, yes): "blind", (none, none, no): "blind", (none, none, none): "blind"}
        self.assertEqual({k: same_rows.verdict(*k) for k in itertools.product((yes, no, none), repeat=3)}, table)


class Answers(unittest.TestCase):
    """What the server would build a rollup with, and which queries it then answers."""
    SQL = """SELECT
   products_0."category" as "category",
   base."day" as "day",
   regions_0."region" as "region",
   COALESCE(SUM(base."price"),0) as "sales__partial"
FROM 'orders' as base
 LEFT JOIN 'products' AS products_0
  ON products_0."id"=base."product_id"
 LEFT JOIN 'customers' AS customers_0
  ON customers_0."id"=base."customer_id"
 LEFT JOIN 'regions' AS regions_0
  ON regions_0."state"=customers_0."state"
GROUP BY 1,2,3"""

    def test_a_query_that_passes_over_a_join_is_not_promised(self):
        def says(*fields, grain=("category", "day", "region"), sql=self.SQL, unique=True):
            return loop_speed.loop_tables.answers({"grain": list(grain), "sql": sql}, {"groupedBy": fields, "measures": ["sales"]}, lambda *a: unique)
        self.assertEqual((says("region"), says("region", unique=False), says("region", "category", unique=False)), ("yes", "may", "yes"))
        self.assertEqual((says("day"), says("category")), ("no", "no"))         # regions is reached through customers, and never checked
        self.assertEqual((says("day", sql=None), says("region", "day", "category", sql=None)), ("may", "yes"))
        self.assertEqual(says("day", sql='SELECT base."day" as "day"\nFROM x as base'), "yes")


class WriteIn(unittest.TestCase):
    MODEL = """source: base is d.table('x') extend {
  // n is not here
  #(doc) how many. n is a count
  measure: n is count(), cost is
    price.sum()
  view: by_day is { aggregate: n }
}
source: child is base extend { dimension: x is 1 }
"""

    def write(self, **table):
        with tempfile.TemporaryDirectory() as tmp:
            (pathlib.Path(tmp) / "m.malloy").write_text(self.MODEL)
            done = loop_speed.loop_tables.write_in(pathlib.Path(tmp), {"source": "base", "grain": ["g", "j.h"], "measures": [], **table})
            return done, (pathlib.Path(tmp) / "m.malloy").read_text()

    def test_a_table_is_written_before_what_declares_it(self):
        note = '\n#(rollup) grain=["g", "j.h"]\n'
        self.assertEqual(self.write(kind="rollup", measures=["n", "cost"]),
                         (True, self.MODEL.replace("n is count()", note + "n is count()").replace("cost is", note + "cost is")))
        self.assertEqual(self.write(kind="answer", form="view", name="stored view base.by_day", view="by_day"), (True, self.MODEL.replace("view:", "\n#(materialize)\nview:")))
        self.assertEqual(self.write(kind="materialized", source="child"), (True, self.MODEL.replace("source: child", "\n#(materialize)\nsource: child")))
        self.assertFalse(self.write(kind="rollup", source="child", measures=["none"])[0])

    def test_a_draft_is_the_published_model_with_the_picked_table_s_lines_and_nothing_else(self):
        was = """source: s is d.table('x') extend {
  where: st = 'NY'   -- one state
  measure:
    #(doc) How many.
    #(classification) public
    n is count(), m is sum(a)
  view: v is { aggregate: n }  view: w is { aggregate: m }
}
"""
        note = '#(rollup) grain=["g", "h"]\n'
        two, view = {**PICK, "grain": ["g", "h"], "measures": ["n", "m"]}, {"kind": "answer", "form": "view", "source": "s", "view": "v"}
        one = {**two, "measures": ["n"]}

        def beside(now, table=one, before=was):
            return loop_speed.loop_tables.beside_table({"m.malloy": before}, {"m.malloy": now}, [table])
        ok = was.replace("    #(doc)", f"    {note}    #(doc)")
        self.assertEqual(beside(ok), [])
        self.assertEqual(beside(ok.replace('"g", "h"', "h,g").replace("\n", "\r\n")), [])
        self.assertEqual(beside(ok.replace(", m is", f",\n{note} m is"), two), [])
        self.assertIn("belongs directly before n, m", beside(was.replace("measure:", f"{note}  measure:"), two)[0])     # the server refuses it there
        single = was.replace(", m is sum(a)", " { where: a is not null }")
        self.assertEqual(beside(single.replace("measure:", f"{note}  measure:"), one, single), [])
        filtered = was.replace("n is count(), m", "n is count() {\n where: a > 1 }\n `m`")
        self.assertEqual(beside(filtered.replace("n is", f"{note} n is").replace("`m`", f"{note} `m`"), two, filtered), [])
        self.assertEqual(beside(was.replace("view: v", "\n#(materialize)\n view: v"), view), [])
        for now, table, said in (
                (ok.replace("  where: st = 'NY'", "  "), one, "where: st = 'NY'"),
                (ok.replace("sum(a)", "sum(b)"), one, "line 7: added: n is count(), m is sum(b)"),
                (ok.replace("    #(doc) How many.\n", ""), one, "taken out or changed: #(doc) How many."),
                (ok.replace("    #(classification) public\n", ""), one, "#(classification) public"),
                (ok.replace("st = 'NY'", "st = 'NY '"), one, "'NY '"),
                (ok + "// more\n", one, "// more"),
                (was, one, "no #(rollup)"), (ok, two, "before m"),
                (ok.replace('"g", ', ""), one, "the picked table's line is"),
                (ok.replace('"h"]', '"h"] name="t"'), one, "the picked table's line is"),
                (was.replace("measure:", f"{note}  measure:"), one, "belongs directly before n"),
                (ok.replace("view: v", "\n#(materialize)\n view: v"), one, "line 9: #(materialize)"),
                (was.replace("view: w", "\n#(materialize)\n view: w"), view, "belongs directly before v"),
                (was.replace("view: v", "\n#(materialize)\n view: v").replace("}  view: w", "}  w"), view, "view: w")):
            self.assertIn(said, "\n".join(beside(now, table)), now)
        # A description in a block is no code, whatever it says, between the table's line and what it is for.
        block = was.replace("#(doc) How many.", "#|(doc)\n    How many. n is a count, and view: v is { a list }\n    |#")
        self.assertEqual(beside(block.replace("    #|(doc)", f"    {note}    #|(doc)"), one, block), [])
        self.assertEqual(beside(block.replace("view: v is { aggregate", "\n#(materialize)\n view: v is { aggregate"), view, block), [])
        both = was.replace("}  view: w", "}  w")        # one `view:` that declares two
        self.assertIn("belongs", beside(both.replace("view: v", "\n#(materialize)\n view: v"), view, both)[0])
        self.assertEqual(beside(both.replace("view: v", "view:\n#(materialize)\n v"), view, both), [])
        # A line the model already had, taken from one measure and put before another.
        self.assertTrue(beside(was.replace("    #(doc)", f"    {note}    #(doc)"), one, was.replace("m is sum", f"\n{note} m is sum")))

    def test_a_rollup_refused_beside_others_and_built_alone_is_offered(self):
        other = {**PICK, "grain": ["h"]}

        def plan(at, repo, tables):
            return [{**t, "verdict": "serves"} for t in tables if len(tables) == 1 or t is other], [], ""
        with mock.patch.object(loop_speed.loop_tables, "plan", plan):
            built, _, why = loop_speed.loop_tables.would_build({}, pathlib.Path("."), [PICK, other])
        self.assertEqual(([b["grain"] for b in built], why), ([["g"], ["h"]], {}))

    def test_the_refusal_of_a_stored_view_is_found_by_the_server_s_name_for_it(self):
        view = {"kind": "answer", "form": "view", "source": "s", "view": "v", "name": "stored view s.v"}
        for name in ("s__v__view", "s", "(package)"):
            refused = [{"source": name, "kind": "refused", "verdict": "refused", "verdict_message": "it needs a dataset"}]
            with mock.patch.object(loop_speed.loop_tables, "plan", lambda *a: (refused, [], "")):
                self.assertEqual(loop_speed.loop_tables.would_build({}, pathlib.Path("."), [view])[2], {0: "it needs a dataset"})

    def test_the_refusal_of_a_rollup_is_found_by_its_grain_in_the_server_s_name_for_it(self):
        wide = ["order_date.month", "customer_region_name", "a_channel_of_the_sale"]
        rollups = [{"kind": "rollup", "source": "s", "grain": g, "measures": ["n"]} for g in (["g"], ["g", "a"], wide)]
        names = ["s__rollup__g__ee6cc102", "s__rollup__a_g__0123abcd", "s__rollup__a_channel_of_the_sale_customer_region_na__00000000"]
        for said in ('its name= places its table in schema "nowhere", which connection "c" does not hold', "where a table needs a dataset"):
            refused = [{"source": x, "kind": "refused", "verdict": "refused", "verdict_message": f"{x}: {said}"} for x in names]
            with mock.patch.object(loop_speed.loop_tables, "plan", lambda *a: (refused, [], "")):
                _, _, why = loop_speed.loop_tables.would_build({}, pathlib.Path("."), rollups)
            self.assertEqual(why, {n: f"{x}: {said}" for n, x in enumerate(names)})
            self.assertTrue(all(loop_speed.loop_tables.NO_DATASET.search(w) for w in why.values()))

    def test_a_brace_or_a_colon_in_quotes_does_not_end_a_measure_block(self):
        code = "measure: a is count() { where: x = 'b } c: ' }, b is count()\n  dimension: d is 1 }"
        self.assertEqual([code[i:j].strip() for i, j in loop_speed.loop_tables.measure_blocks(code, 0, len(code))],
                         ["a is count() { where: x = 'b } c: ' }, b is count()"])

    def test_the_server_says_which_field_a_measure_needs(self):
        said = ['#(rollup) on measure "cost" of source "s" is not built, so the measure is served live: it aggregates through join `p`, whose key `pid` '
                'is not in the grain, so a row could be counted twice.',
                'm.malloy: #(rollup) on measure "u" of source "s": it counts `a`. [rollup-not-mergeable]\nm.malloy: other']
        with mock.patch.object(loop_speed.loop_tables, "plan", lambda *a: ([], said, "")):
            self.assertEqual(loop_speed.loop_tables.refused_measures({}, pathlib.Path("."), [PICK]), {("s", "cost"): {"pid"}, ("s", "u"): None})


class Host:
    """The rows in memory, and a model no step may ask for unless the test says so."""
    save_s = 0.0

    def __init__(self, folder: pathlib.Path):
        self.folder, self.repo, self.schema, self.tables = folder, folder, loop.schema(), {}
        self.edits: list[tuple[str, str, str]] = []
        self.settings = {"target": "sales", "publisher": "http://here", "environment": "draft", "package": "sales", "model_path": "m.malloy",
                         "repo": str(folder), "speed": {"publisher": LIVE[0], "environment": LIVE[1], "queries": "q.jsonl", "store": "warehouse"}}
        (folder / "q.jsonl").write_text('{"query": "run: s -> a", "count": 9}\n{"query": "run: s -> b"}\n')

    def changed(self, kept):
        return self.edits

    def rows(self, table, **where):
        return [dict(r) for r in self.tables.get(table, {}).values() if all(r.get(k) == v for k, v in where.items())]

    def load_all(self, tables):
        for table, rows in tables.items():
            self.load(table, rows)

    def load(self, table, rows):
        for r in rows:
            self.tables.setdefault(table, {})[tuple(r[k] for k in self.schema[table]["key"])] = {**dict.fromkeys(self.schema[table]["columns"]), **r}


class Steps(unittest.TestCase):
    """The steps against a stand-in place. `self.asked` is every place anything was asked of."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.host, self.asked, self.sent = Host(pathlib.Path(tmp.name)), set(), []
        (self.host.repo / "m.malloy").write_text("source: s is t extend { measure: n is count() }\n")
        self.model, self.built, self.options, self.answer = "m1", True, [], {}
        self.bytes = None
        test = self

        def get(package, path="", timeout=60):
            if not test.model:
                raise publisher_client.CannotAsk("did not answer")
            test.asked.add((package.base, package.environment, package.package))
            return {"sourceContentSha": test.model, "versionId": "v-" + test.model, "manifestBindingStatus": "bound" if test.built else "unbound"}

        def timed(base, environment, package, model, malloy, timeout=0, givens=None, version=None, sign_in=""):
            test.asked.add((base, environment, package))
            test.sent.append((malloy.split(" +")[0], version))
            table = version == "v-m2"
            used = {"kind": "rollup", "tableId": "new", "sourceName": "s", "grain": ["g"], "outcome": "used"}
            got = {"rows": [{"n": 1}], "error": None, "executionTimeMs": 50 if table else 900, "servedFrom": "database" if table else None,
                   "queryCostBytes": self.bytes, "queryCorrelationId": None, "roundTripMs": 901, "rowsCapped": None,
                   "path": {"query": {"sourceName": "s", "groupedBy": ["g"]}, "servedBy": {"kind": "rollup", "tableId": "new"} if table else {"kind": "live"},
                            "considered": [used] if table else []}}
            said = test.answer.get((malloy.split(" +")[0], version)) or test.answer.get(version) or test.answer.get(malloy.split(" +")[0]) or {}
            return {**got, **(said.pop(0) if isinstance(said, list) else said)}

        def predict(rows, repo, target, publisher, environment, package, version, sign_in, refused, table_read_ms, send=None, file_of=None, store="warehouse", unread=()):
            test.store = store
            test.asked.add((publisher, environment, package))
            return {"options": test.options, "result_skips": [], "predictions": [
                {"option": o["option"], "qid": r["qid"], "covered": True, "cannot_tell": None, "predicted_ms": 60, "bytes": 1, "why_not": None}
                for o in test.options for r in rows]}

        for target, name, stub in ((publisher_client.Package, "get", get), (simulate, "predict", predict), (loop_speed, "RETRY_S", 0),
                                   (publisher_client.Package, "server", lambda p: {"version": "1"})):
            patch = mock.patch.object(target, name, stub)
            patch.start()
            self.addCleanup(patch.stop)
        clock = itertools.count(10)
        for patch in (mock.patch.object(loop_speed, "now", lambda: f"2026-01-01T00:00:{next(clock)}Z"),
                      mock.patch.object(loop_speed.measure_replay, "timed_query", timed)):
            patch.start()
            self.addCleanup(patch.stop)

    def test_a_host_whose_saves_are_slow_gets_the_times_in_one(self):
        self.host.save_s, loads, load_all = 60.0, [], self.host.load_all
        self.host.load_all = lambda tables: (loads.append(sorted(t for t, rows in tables.items() if rows)), load_all(tables))
        loop_speed.cmd_next(self.host, "measure_latency")
        self.assertIn("Timed 2 queries", loop_speed.cmd_next(self.host, "measure_latency"))
        self.assertEqual(loads, [["query", "query_time"]])
        self.assertEqual(len(self.host.rows("query_time")), 2 * loop_speed.REPEATS)
        self.assertEqual({q["source_name"] for q in self.host.rows("query")}, {"s"})

    def test_two_packages_may_time_the_same_query(self):
        for target in ("sales", "sales-eu"):
            self.host.settings["target"] = target
            said = [loop_speed.cmd_next(self.host, "measure_latency") for _ in range(3)]
            self.assertIn("2 queries", said[0])
        kept = {t: {q["query_id"] for q in self.host.rows("query", target=t)} for t in ("sales", "sales-eu")}
        self.assertEqual([len(x) for x in kept.values()], [2, 2])
        self.assertFalse(kept["sales"] & kept["sales-eu"])
        for r in self.host.rows("run"):
            self.assertEqual((r["status"], r["kind"]), ("ended", "measure_latency"))
            self.assertEqual({x["query_id"] for x in self.host.rows("query_time", run_id=r["run_id"])}, kept[r["target"]])

    def next(self, n: int = 1) -> str:
        for _ in range(n):
            said = loop_speed.cmd_next(self.host, None)
        return said

    def timed(self) -> None:
        """A new run, and as many turns of timing as its rounds need."""
        self.next()
        while loop_speed.step(loop_speed.State(self.host)) == "time":
            self.next()

    def decided(self) -> str:
        """After a publish: the queries timed on both versions, and what the deciding step says."""
        self.timed()
        return self.next()

    def submit(self, **given: Any) -> str:
        (self.host.folder / "given.json").write_text(json.dumps(given))
        return loop_speed.cmd_submit(self.host, self.host.folder / "given.json")

    def offer(self) -> None:
        self.options = [{"option": "o1", "feasible": True, "changes_shape": False, "saved_ms_per_day": 5, "stored_bytes": 1, "build_bytes": 1,
                         "refreshes_per_day": 1, "tables": [PICK]}]

    def picked(self) -> None:
        self.offer()
        self.assertIn("PICK", self.next(3))
        self.assertIn("DRAFT", self.submit(pick=1, picked_by="the owner"))
        self.host.load("candidate", [{**self.host.rows("candidate")[0], "diff": "+#(rollup)"}])

    def run_row(self) -> dict[str, Any]:
        return loop_speed.State(self.host).run

    def test_the_slowest_in_the_log_are_timed_beside_those_run_most(self):
        def pinned(*lines, top=3):
            self.host.tables, self.host.settings["speed"]["top"] = {}, top
            (self.host.folder / "q.jsonl").write_text("".join(json.dumps({"query": f"run: s -> {v}", "count": n, **({"loggedMs": ms} if ms else {})}) + "\n" for v, n, ms in lines))
            said = loop_speed.cmd_next(self.host, "measure_latency")
            text = {q["query_id"]: q["query_text"][-1] for q in self.host.rows("query")}
            return "".join(text[q] for q in json.loads(self.host.rows("run")[-1]["query_ids"])), said
        ids, said = pinned(("a", 90, 100), ("b", 80, 100), ("c", 70, 100), ("d", 1, 60_000))
        self.assertEqual(ids, "adb")
        self.assertRegex(said, r"(?s)3 queries on .*\(1 more are left out\).*: run 90 times a day  .*: slow: .* in the log  .*: run 80 times a day")
        self.assertEqual(pinned(("a", 90, 9000), ("b", 80, 100), ("c", 70, 8000))[0], "acb")      # the slowest is the most run too: none twice
        self.assertEqual(pinned(("a", 90, None), ("b", 80, None), ("c", 70, None), ("d", 1, None))[0], "abc")     # no times: as it was
        self.assertEqual(pinned(("a", 90, None), ("b", 80, None), ("c", 1, 5), top=20)[0], "acb")

    def test_a_query_logged_with_given_names_only_is_timed_with_the_values_a_person_set(self):
        (self.host.folder / "q.jsonl").write_text('{"query": "run: s -> a", "givenKeys": ["REPORT_ID"], "count": 9}\n'
                                                  '{"query": "run: s -> b", "givenKeys": ["REPORT_ID", "DAY"], "givens": {"DAY": 3}}\n'
                                                  '{"query": "run: s -> c", "givenKeys": ["AREA"]}\n')
        with self.assertRaisesRegex(loop.Stop, r"3 queries are left out: .* AREA, REPORT_ID .* givens = \{ AREA = \.\.\., REPORT_ID = \.\.\. \}"):
            loop_speed.cmd_next(self.host, "measure_latency")
        self.host.settings["speed"]["givens"] = {"REPORT_ID": 7, "DAY": 5}
        said = loop_speed.cmd_next(self.host, "measure_latency")
        self.assertIn('timed with those of [speed]: {"REPORT_ID": 7}', said)
        self.assertIn("1 queries are left out: the log names the givens AREA without a value", said)
        self.assertEqual({q["query_text"]: q["givens"] for q in self.host.rows("query")},
                         {"run: s -> a": '{"REPORT_ID": 7}', "run: s -> b": '{"DAY": 3, "REPORT_ID": 7}'})

    def test_a_table_goes_from_its_prediction_to_a_keep_and_every_step_asks_the_one_place(self):
        self.picked()
        self.assertIn("PUBLISH", self.next())           # still the old model: nothing is timed
        self.model, self.built = "m2", False
        self.assertIn("none of its tables is built yet", self.next())
        self.built = True
        self.assertIn("keep the table", self.decided())   # the host has no draft methods, so a step that asked for one fails
        self.assertEqual(self.asked, {LIVE})
        turns = [v for q, v in self.sent[self.sent.index(("run: s -> a", "v-m2")) - 2:] if q == "run: s -> a"][:12]
        self.assertEqual(turns, ["v-m1", "v-m1", "v-m2", "v-m2"] * 3)       # the two versions take turns, warm-ups too
        self.assertEqual((self.host.rows("decision")[0]["result"], self.run_row()["status"]), ("kept", "ended"))
        self.assertEqual({r["status"] for r in self.host.rows("run")}, {"ended"})
        self.assertEqual({(r["predicted_ms"], r["candidate_ms"], r["move"]) for r in self.host.rows("query_change")}, {(60, 50, "faster")})

    def test_the_goal_sets_what_is_recommended_and_a_query_the_cheap_table_makes_slower_is_named(self):
        """The first table is fast and dear to build. The second is slow and cheap."""
        self.bytes = 10 ** 10
        (self.host.repo / "m.malloy").write_text("source: s is t extend {\n  measure: n is count()\n  measure: m is count()\n}\n")
        self.host.settings.update(usd_per_tib=5.0, store_usd_per_gb_month=0.0)
        self.host.settings["speed"]["store_in"] = "marts"
        option = {"feasible": True, "changes_shape": False, "saved_ms_per_day": 5, "stored_bytes": 1, "build_ms": 900, "refreshes_per_day": 1}
        self.options = [{**option, "option": "fast", "build_bytes": 10 ** 12, "tables": [PICK]},
                        {**option, "option": "cheap", "build_bytes": 10 ** 10, "tables": [{**PICK, "measures": ["n", "m"]}]}]
        plain = simulate.predict
        with mock.patch.object(simulate, "predict", lambda *a, **k: (lambda got: {**got, "predictions": [
                {**p, "predicted_ms": 60 if p["option"] == "fast" else 2000} for p in got["predictions"]]})(plain(*a, **k))):
            said = {}
            for goal in loop_speed.GOALS:
                self.host.tables.clear()
                self.host.settings["speed"]["goal"] = goal
                said[goal] = self.next(3)
        by_title = {c["title"]: c["candidate_n"] for c in self.host.rows("candidate")}
        cheap = next(n for title, n in by_title.items() if "n, m" in title)
        self.assertEqual(cheap, 1)                                                      # listed first, by what it saves
        self.assertIn(f"Recommended for cost: table {cheap}. A day costs $0.", said["cost"])
        self.assertIn(f'{{"pick": [{cheap}]', said["cost"])
        self.assertRegex(said["cost"], r"It makes slower: q\w+ \(900 ms now, 2,000 ms predicted\)")
        self.assertIn("The fastest set: table 2.", said["cost"])
        self.assertIn("pays for its builds: no.", said["cost"])
        self.assertIn("The set that costs least: table", said["faster"])
        self.assertIn("Recommended for cost", self.run_row()["stop_reason"])           # the results page shows it from there
        self.host.tables.clear()
        self.host.settings["speed"]["goal"] = "cheap"
        with self.assertRaisesRegex(loop.Stop, '"faster" or "cost"'):
            self.next()

    def test_a_costly_query_with_no_table_says_why_and_a_cheap_one_does_not(self):
        skips = [f"{q}: {simulate.ONE_ROW_WHY}" for q in ("big", "small")]
        s = mock.Mock(run={"goal": "cost"}, queries={q: {"runs_per_day": 1, "query_text": f"run: s -> {q}"} for q in ("big", "small", "other")})
        timed = {q: [{**times(100)[0], "bytes": b}] for q, b in (("big", 60), ("small", 5), ("other", 35))}
        self.assertEqual(loop_speed.no_table_said(s, timed, set(), skips), ". No table is listed for `run: s -> big`, 60% of the data read of a day: "
                         "it gives one row, and the Publisher never reads a stored table for such a query")
        self.assertEqual(loop_speed.no_table_said(s, timed, {"big"}, skips), "")

    def test_a_run_on_bigquery_with_no_price_set_gets_its_list_price_and_no_other_run_does(self):
        self.next(2)
        self.assertIsNone(self.run_row()["usd_per_tib"])        # it read no bytes that the server told of
        self.host.tables.clear()
        self.bytes = 10 ** 9
        self.next(2)
        r = self.run_row()
        self.assertEqual((r["usd_per_tib"], round(r["store_usd_per_gb_month"], 4)), (6.25, 0.0186))
        self.host.tables.clear()
        self.host.settings["usd_per_tib"] = 0        # a price somebody set, and not a missing one
        self.next(2)
        self.assertEqual(self.run_row()["usd_per_tib"], 0)
        self.host.tables.clear()
        del self.host.settings["usd_per_tib"]
        self.host.settings.update(usd_per_compute_hour=3.0, store_usd_per_gb_month=0.5)
        self.next(2)
        r = self.run_row()
        self.assertEqual((r["usd_per_tib"], r["usd_per_compute_hour"], r["store_usd_per_gb_month"]), (None, 3.0, 0.5))

    def test_the_second_run_decides_by_the_goal_and_saves_what_the_build_read_and_took(self):
        self.bytes = 10 ** 10
        self.host.settings["speed"].update(goal="cost", store_in="marts")
        self.picked()
        self.model, self.host.settings["speed"]["goal"] = "m2", "faster"        # the goal it was picked for stands
        self.answer = {"v-m2": {"queryCostBytes": 1000}}
        plain = publisher_client.Package.get
        ran = [{"completedAt": "2026-01-01", "manifest": {"entries": {"new": {"buildDurationMs": 1200, "queryCostBytes": 10 ** 9}}}}]
        with mock.patch.object(publisher_client.Package, "get", lambda p, path="", timeout=60: ran if path.startswith("/materializations") else plain(p, path)):
            said = self.decided()
        self.assertIn("a day costs less with it", said)
        self.assertIn("measured, its builds counted (when it was picked: $", said)
        [d] = self.host.rows("decision")
        self.assertEqual((d["result"], d["build_bytes"], d["build_ms"], self.run_row()["goal"]), ("kept", 10 ** 9, 1200, "cost"))

    def test_a_sign_in_header_is_never_sent_in_the_clear_or_on_a_redirect(self):
        with mock.patch.dict(os.environ, {"A_HEADER": "Bearer hush"}), mock.patch.object(loop_speed.measure_replay.urllib.request, "urlopen") as sent:
            with self.assertRaises(publisher_client.CannotAsk) as e:
                loop_speed.measure_replay.SignedIn("http://far.example.com", "e", "p", "A_HEADER").send("http://far.example.com/x")
            self.assertNotIn("hush", str(e.exception))
            sent.assert_not_called()
            loop_speed.measure_replay.SignedIn("https://far.example.com", "e", "p", "A_HEADER").send("https://far.example.com/x")
        self.assertNotIn("Authorization", sent.call_args.args[0].headers)

    def test_a_sign_in_header_goes_only_to_the_server_it_was_named_for(self):
        here = {**self.host.settings, "sign_in": "HERE"}
        self.assertEqual(loop_speed.Place(here).sign_in, "")
        self.assertEqual(loop_speed.Place({**here, "speed": {"environment": "live"}}).sign_in, "HERE")

    def test_one_slow_moment_does_not_change_which_tables_are_listed(self):
        def option(name, *grains):
            return {**self.options[0], "option": name, "tables": [{**self.options[0]["tables"][0], "grain": list(g)} for g in grains]}
        listed = []
        for best in (("a", "b"), ("ab",)):              # the simulator's own best set moves with the times
            self.offer()
            self.options = [option("cheapest", *best), option("one", "a"), option("two", "b"), option("three", "ab")]
            self.host.tables.clear()
            self.next(3)
            listed.append([c["title"] for c in self.host.rows("candidate")])
        self.assertEqual(sorted(set(listed[0])), sorted(set(listed[1])))
        self.assertEqual(len(listed[0]), 3)

    def test_a_version_that_no_longer_answers_is_not_read_as_a_table_that_does_not_help(self):
        self.picked()
        self.model, self.answer = "m2", {"v-m1": {"error": "HTTP 400: x", "httpStatus": 400}}
        self.assertIn("nothing to compare", self.next(2))
        self.assertEqual((self.run_row()["status"], self.host.rows("decision")[0]["result"]), ("waiting_for_person", "waits"))

    def test_one_named_version_cannot_be_improved(self):
        self.host.settings["speed"]["version"] = "1.2.0"
        with self.assertRaisesRegex(loop.Stop, "take `version` out"):
            self.next()
        self.assertEqual(self.run_row()["status"], "failed")

    def test_a_504_is_the_query_s_own_and_one_500_is_sent_again(self):
        self.answer = {"run: s -> a": {"error": "HTTP 504: x", "httpStatus": 504}, "run: s -> b": [{"error": "HTTP 500: x", "httpStatus": 500}]}
        self.answer["run: s -> b"] += [{}] * 9
        self.host.folder.joinpath("q.jsonl").write_text(self.host.folder.joinpath("q.jsonl").read_text() + '{"query": "run: s -> big"}\n')
        self.answer["run: s -> big"] = {"error": "HTTP 503: QUERY_RESOURCES_EXHAUSTED", "httpStatus": 503}
        self.assertIn("Timed 3 queries", self.next(2))
        self.assertEqual(sorted({r["error"] for r in self.host.rows("query_time")}, key=str),
                         ["HTTP 503: QUERY_RESOURCES_EXHAUSTED", None, "timed out after 0 s: HTTP 504: x"])

    def test_the_draft_has_to_be_the_picked_table(self):
        def plan(**other):
            table = {**PICK, "verdict": "serves", **other}
            return mock.patch.multiple(simulate, dry_run_publish=lambda *a: {}, planned_tables=lambda *a: ([table], [], []))
        self.picked()
        self.host.settings["publisher"] = "http://localhost:1"
        s = loop_speed.State(self.host)
        with plan():
            self.assertEqual(loop_speed.check_draft(s), "")
        for wrong in ({"source": "t"}, {"kind": "materialized"}, {"grain": ["g", "h"]}, {"measures": []}):
            with plan(**wrong), self.assertRaisesRegex(loop.Stop, "a person picked"):
                loop_speed.check_draft(s)

    def test_submit_refuses_a_draft_that_changes_anything_else_in_the_published_model(self):
        self.picked()
        s, line = loop_speed.State(self.host), '#(rollup) grain=["g"]\n'
        now = f"source: s is t extend {{ measure: {{}}\n{line} n is count() }}\n".replace("{} ", "").replace("{}", "")
        model = now.replace(line, "")
        (self.host.repo / "m.malloy").write_text(now)
        changed = [("m.malloy", model, now)]
        with mock.patch.object(loop_speed.Place, "model_files", lambda *a: {"m.malloy": model}):
            self.assertEqual(loop_speed.beside_table(s, changed), ([], ""))
        with mock.patch.object(loop_speed.Place, "model_files", lambda *a: {"m.malloy": model, "evals/z.malloy": "source: z is t"}):    # served, and not of the model
            self.assertEqual(loop_speed.beside_table(s, [*changed, ("evals/y.malloy", None, "source: y is t")]), ([], ""))
        with mock.patch.object(loop_speed.Place, "model_files", lambda *a: {"m.malloy": model}):
            self.assertEqual(loop_speed.beside_table(s, [*changed, ("publisher.json", "{}", "{ }")])[0], ["publisher.json: this file changed"])
        with mock.patch.object(loop_speed.Place, "model_files", lambda *a: {"m.malloy": model.replace("count()", "count(a)")}):   # committed, not published
            self.host.edits = changed
            with self.assertRaisesRegex(loop.Stop, r"(?s)more or less than what was picked.*taken out or changed: n is count\(a\)"):
                self.submit(draft="x")
        with mock.patch.object(loop_speed.Place, "model_files", lambda *a: {}):         # the server shows none of its files
            self.assertEqual(loop_speed.beside_table(s, changed)[0], [])
            self.assertIn("published text of m.malloy could not be read from the server, so that was compared with the model as it was before the draft", loop_speed.beside_table(s, changed)[1])
            self.assertIn("m.malloy: the file is new", loop_speed.beside_table(s, [("m.malloy", None, now)])[0])

    def test_tables_with_no_place_to_store_them_are_told_and_never_a_pick_nor_nothing_to_do(self):
        why = "s is refused: its connection 'w' is BigQuery, where a table needs a dataset, and neither the rollup nor its base names one."
        wrong = 'its name= places its table in dataset "d", which connection "w" does not hold.'
        for local, kind, dataset in ((True, "improve_latency", None), (True, "measure_latency", None), (False, "improve_latency", None), (True, "improve_latency", "d")):
            self.setUp()
            self.host.settings["speed"]["store_in"] = dataset
            self.offer()
            self.host.settings["publisher"], self.bytes = "http://localhost:1" if local else "http://draft.example.com", 5
            loop_speed.cmd_next(self.host, kind)
            with mock.patch.object(loop_speed.loop_tables, "would_build", lambda at, repo, tables: ([None] * len(tables), "", {0: wrong if dataset else why})):
                shown = self.next(2)
            said = self.run_row()["stop_reason"]
            self.assertIn("The server says: its name= places its table in dataset" if dataset else
                          "Not checked by the server: no place to store it is set, and on this warehouse a table needs a dataset. ", said)
            self.assertIn(" The tables: a rollup of s by g, holding n: ", said)
            self.assertIn("(900 ms now, 60 ms predicted)", said)
            self.assertIn("A person has to name one that the connection may write to", said)
            self.assertNotIn("nothing to do", shown)
            self.assertEqual((self.run_row()["status"], self.host.rows("candidate")), ("ended", []))

    def test_what_a_person_has_to_do_is_in_the_part_of_the_reason_a_page_shows(self):
        tables = [f"a rollup of s by g{n}, holding n: " + "q0123456789 (900 ms now, 60 ms predicted), " * 5 for n in range(3)]
        for dataset, where in ((None, "under [speed] in loop.toml"), ("my-project.analytics", "in the settings of the package " * 4)):
            said = loop_speed.no_place_said(tables, dataset, "the server's long reason " * 40, "How it was predicted.", 2, where)
            self.assertIn(" How it was predicted. 2 others would not be clearly faster. The tables: a rollup of s by g0", said)
            self.assertTrue(said.startswith("3 tables would help, and none can be picked. Not checked by the server: "))
            self.assertLess(said.index("Then start a new run.") + len("Then start a new run."), 400)
            self.assertLess(said.index("Then start a new run."), said.index("a rollup of s by g0"))

    def test_a_host_says_where_the_place_is_set_and_a_table_with_no_gain_is_counted(self):
        self.offer()
        self.bytes = 5
        self.host.settings.update(publisher="http://draft.example.com")
        self.host.settings["speed"]["store_is_set"] = "in the settings of the package."
        self.answer = {"run: s -> b": {"executionTimeMs": 62}}
        self.next(2)
        slow, quick = [{**self.options[0], "option": o} for o in ("slow", "quick")]
        self.options = [slow, quick]
        ids = {q["query_text"]: q["query_id"] for q in self.host.rows("query")}

        def predict(*a, **k):
            return {"options": self.options, "result_skips": [], "predictions": [
                {"option": o, "qid": ids[q], "covered": True, "cannot_tell": None, "predicted_ms": 60, "bytes": 1, "why_not": None}
                for o, q in (("slow", "run: s -> a"), ("quick", "run: s -> b"))]}
        with mock.patch.object(simulate, "predict", predict):
            self.next()
        said = self.run_row()["stop_reason"]
        self.assertIn("may write to, as `store_in` in the settings of the package. Then start a new run. A small stored table is assumed to answer as fast as "
                      "the fastest query of this run (62 ms). 1 other would not be clearly faster. The tables: a rollup of s by g, holding n: ", said)
        self.assertTrue(said.startswith("1 table would help, and none can be picked. "))

    def test_a_source_is_asked_about_through_a_file_that_can_read_it(self):
        self.next(2)
        models = {"/models?": [{"path": "board.malloy"}, {"path": "m.malloy"}, {"path": "old.malloynb"}],
                  "/models/board.malloy?": {"sources": [{"name": "s"}]}, "/models/m.malloy?": {"sources": [{"name": "s"}, {"name": "sites"}]}}

        def get(package, path="", timeout=60):
            return models[path.partition("versionId")[0]]
        with mock.patch.object(publisher_client.Package, "get", get):
            asked = loop_speed.Asked(loop_speed.State(self.host))
            self.assertEqual([asked.file_of(x, "board.malloy") for x in ("s", "sites", "hidden")], ["board.malloy", "m.malloy", None])
        with mock.patch.object(publisher_client.Package, "get", side_effect=publisher_client.CannotAsk("no")):
            self.assertEqual(loop_speed.Asked(loop_speed.State(self.host)).file_of("sites", "board.malloy"), "board.malloy")
        sent = []

        def send(*a, **k):
            sent.append((a[3], a[4]))
            return {"error": None, "rows": [{"rows__": 7}]}
        cfg = simulate.config.Config({"model": {"environment": "e", "package": "p", "publisher": "http://x"}})
        cfg.send, cfg.file_of = send, asked.file_of
        tables = [{"kind": "materialized", "source": x, "grain": []} for x in ("sites", "hidden")]
        simulate.count_rows(cfg, [{"qid": "q", "modelPath": "board.malloy", "shape": {"sourceName": "s"}}], tables)
        self.assertEqual(sent, [("m.malloy", "run: sites -> { aggregate: rows__ is count() }")])
        self.assertEqual([t["rows"] for t in tables], [7, None])

    def test_a_named_dataset_is_on_the_line_the_agent_writes(self):
        self.host.settings["speed"]["store_in"] = "my-project.scratch"
        self.bytes = 5
        self.offer()
        self.assertRegex(self.next(3), r"kept as my-project\.scratch\.sales_s_by_g_[0-9a-f]{6}\n")
        line = re.search(r"`(#\(rollup\)[^`]*)`", self.submit(pick=1, picked_by="x"))[1]
        self.assertRegex(line, r'^#\(rollup\) grain=\["g"\] name="my-project\.scratch\.sales_s_by_g_[0-9a-f]{6}"$')
        was = (self.host.repo / "m.malloy").read_text()
        now, spec = was.replace("measure:", f"\n{line}\n measure:"), json.loads(self.host.rows("candidate")[0]["table_spec"])
        beside = loop_speed.loop_tables.beside_table
        self.assertEqual(beside({"m": was}, {"m": now}, [spec]), [])
        self.assertIn("the picked table's line is", beside({"m": was}, {"m": re.sub(' name="[^"]*"', "", now)}, [spec])[0])
        self.host.settings["speed"]["store_in"] = 'x" y'
        self.host.tables.clear()
        with self.assertRaisesRegex(loop.Stop, "it names one dataset"):
            self.next(3)

    def test_no_run_that_improves_starts_until_a_person_has_chosen_where_tables_are_kept(self):
        """The two places are equals: the reason names both, and what differs, and neither as the one to take. A run that
        measures needs no place: it times the queries, proposes no table and ends with the same choice. A place that is
        set and not valid stops both."""
        choice = ('"warehouse": ', '"managed": ', "answered live", "never live", "allowed to write", "only read", "stays in the warehouse", "leaves the warehouse")
        for kind in ("improve_latency", "measure_latency"):
            for speed, said in (({}, "A person has to choose"), ({"store": "either"}, "one of two words"),
                                ({"store": "managed", "store_in": "lake"}, "fresh_for"), ({"store": "managed", "fresh_for": "7d"}, "store_in")):
                self.setUp()
                self.offer()
                self.host.settings["speed"] = {**{k: v for k, v in self.host.settings["speed"].items() if k != "store"}, **speed}
                if kind == "measure_latency" and not speed:
                    loop_speed.cmd_next(self.host, kind)
                    self.next(2)
                    why = self.run_row()["stop_reason"]
                    self.assertEqual((self.run_row()["status"], len(self.host.rows("query_time")), self.host.rows("candidate")), ("ended", 2 * loop_speed.REPEATS, []))
                    self.assertIn("the queries are timed, and no table is proposed. To see which tables would help, a person first chooses where stored tables are kept. Set `store`", why)
                else:
                    with self.assertRaisesRegex(loop.Stop, said) as stop:
                        loop_speed.cmd_next(self.host, kind)
                    why = str(stop.exception)
                    self.assertEqual((self.run_row()["status"], self.sent, self.host.rows("candidate")), ("failed", [], []))
                if not speed:
                    for word in choice:
                        self.assertIn(word, why)
                    self.assertNotRegex(why, r"(?i)\b(prefer|recommend|default|better|should)\b")

    def test_a_copy_in_managed_storage_goes_from_its_prediction_to_a_keep(self):
        """One path for both places: the same steps, and the candidate's own fields say where it is kept."""
        self.host.settings["speed"].update(store="managed", store_in="lake", fresh_for="7d")
        self.options = [{"option": "o1", "feasible": True, "changes_shape": False, "saved_ms_per_day": 5, "stored_bytes": 1, "build_bytes": 1,
                         "refreshes_per_day": 1, "tables": [{"kind": "answer", "form": "view", "source": "s", "view": "a", "grain": [], "measures": []}]}]
        shown = self.next(3)
        [c] = self.host.rows("candidate")
        spec = json.loads(c["table_spec"])
        self.assertEqual((self.store, spec["kind"], spec["form"], c["title"]), ("managed", "extract", "view", "the result of the view s.a, in managed storage"))
        self.assertRegex(spec["stored_as"], r"^lake\.sales_s_a_[0-9a-f]{6}$")
        self.assertEqual(sorted(spec), ["form", "kind", "source", "stored_as", "view"])     # the candidate keeps no field a warehouse table lacks
        self.assertAlmostEqual(c["refreshes_per_day"], 1 / 7)
        for word in ("in managed storage is predicted to answer in 170 ms", "measured once", "never live", "built 0.14 time(s) a day"):
            self.assertIn(word, shown)
        line = f'#(extract) into="{spec["stored_as"]}" freshness.window="7d"'
        self.assertIn(f"the line `{line}` before the view a\n", self.submit(pick=1, picked_by="the owner"))
        self.host.load("candidate", [{**c, "diff": f"+{line}"}])
        self.model = "m2"
        with mock.patch.object(publisher_client.Package, "get", lambda *a, **k: {"sourceContentSha": "m2", "versionId": "v-m2", "manifestBindingStatus": "unbound",
                                                                               "serveVerdicts": [{"sourceName": "s.a", "verdict": "awaiting_build"}]}):
            self.assertIn(f"its copy in {spec['stored_as']} does not serve yet (awaiting_build)", self.next())
        # A server that names no copy serves a version only once its copies are built; its other tables being unbound says nothing.
        self.built = False
        copy = {"servedFrom": "extract", "path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "extract", "extracts": [{"target": spec["stored_as"]}]}}}
        self.answer = {"v-m2": copy}
        self.assertIn("keep the table", self.decided())
        by = lambda target: json.dumps({"tableId": target, "kind": "extract", "source": None, "grain": None})  # noqa: E731
        mine = loop_speed.answers_from(spec, [])
        self.assertEqual([mine(by(spec["stored_as"])), mine(by("lake.another")), mine(json.dumps(T))], [True, False, False])
        self.assertFalse(loop_speed.answers_from(spec, times(5, table=json.loads(by(spec["stored_as"]))))(by(spec["stored_as"])))     # it answered before too

    def test_several_tables_go_in_one_publish_and_each_is_decided_on_the_queries_it_answered(self):
        self.host.settings["speed"].update(store="managed", store_in="lake", fresh_for="7d")
        self.options = [{"option": f"o{v}", "feasible": True, "changes_shape": False, "saved_ms_per_day": 5, "stored_bytes": 1, "build_bytes": 1, "refreshes_per_day": 1,
                         "tables": [{"kind": "answer", "form": "view", "source": "s", "view": v, "grain": [], "measures": []}]} for v in "ab"]
        shown = self.next(3)
        a, b = (json.loads(c["table_spec"]) for c in sorted(self.host.rows("candidate"), key=lambda c: c["candidate_n"]))
        # The stand-in predicts both tables for both queries, so the smaller of two sets that do the same is one table.
        for word in ("the recommended set, some of the numbers, or none", "Recommended: table 1.", '{"pick": [1]'):
            self.assertIn(word, shown)
        with self.assertRaisesRegex(loop.Stop, "each once"):
            self.submit(pick=[1, 1], picked_by="the owner")
        said = self.submit(pick=[1, 2], picked_by="the owner")
        lines = [f'#(extract) into="{t["stored_as"]}" freshness.window="7d"' for t in (a, b)]
        for line, view in zip(lines, "ab"):
            self.assertIn(f"the line `{line}` before the view {view}\n", said)
        self.assertEqual([c["candidate_n"] for c in loop_speed.State(self.host).picked], [1, 2])
        was = "source: s is t extend {\n  view: a is { group_by: g }\n  view: b is { group_by: g }\n}\n"
        both = was.replace("  view: a", f"  {lines[0]}\n  view: a").replace("  view: b", f"  {lines[1]}\n  view: b")
        specs, beside = [{**a, "fresh_for": "7d"}, {**b, "fresh_for": "7d"}], loop_speed.loop_tables.beside_table
        self.assertEqual(beside({"m": was}, {"m": both}, specs), [])
        self.assertNotEqual(beside({"m": was}, {"m": both.replace(f"  {lines[1]}\n", "")}, specs), [])      # one picked line is missing
        self.host.load("candidate", [{**c, "diff": "+both lines"} for c in self.host.rows("candidate")])
        self.model = "m2"
        copy = {"servedFrom": "extract", "path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "extract", "extracts": [{"target": a["stored_as"]}]}}}
        no = f'HTTP 400: {{"message":"EXTRACT_REFINEMENT_REFUSED: the extract into {b["stored_as"]} (view s.b in m.malloy) cannot answer: a refinement'
        self.answer = {("run: s -> a", "v-m2"): copy, ("run: s -> b", "v-m2"): {"error": no, "httpStatus": 400}}
        said = self.decided()         # one publish for both, and one second run
        self.assertEqual({d["candidate_n"]: (d["result"], d["gained"]) for d in self.host.rows("decision")}, {1: ("kept", 1), 2: ("dropped", 0)})
        for word in ("Table 1: keep the table", "Table 2: go back", "GO BACK. Take this line out", f"  {lines[1]}   before the view b", "The other tables of this publish stay"):
            self.assertIn(word, said)
        self.assertNotIn(f"  {lines[0]}   before", said)
        moves = {(x["candidate_n"], self.host.rows("query", query_id=x["query_id"])[0]["query_text"][-1]): x["move"] for x in self.host.rows("query_change")}
        self.assertEqual(moves, {(1, "a"): "faster", (1, "b"): "not_measured", (2, "a"): "not_measured", (2, "b"): "not_measured"})     # each table's own queries

    def views(self, *names: str) -> None:
        self.options = [{"option": f"o{v}", "feasible": True, "changes_shape": False, "saved_ms_per_day": 5, "stored_bytes": 1, "build_bytes": 1, "refreshes_per_day": 1,
                         "tables": [{"kind": "answer", "form": "view", "source": "s", "view": v, "grain": [], "measures": []}]} for v in names]

    def test_a_table_the_server_does_not_name_is_credited_by_the_view_the_query_calls(self):
        """An older server names no view for a stored result. Two picked ones then fit the same reply: the query's own call says which."""
        unnamed = lambda ms: {"executionTimeMs": ms, "servedFrom": "database", "path": {"query": {"sourceName": "s"}, "servedBy": {"tableId": f"t{ms}"}}}  # noqa: E731
        live = {"servedFrom": None, "path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "live"}}}
        for b, found in ((unnamed(51), {1: "kept", 2: "kept"}), (unnamed(5000), {1: "kept", 2: "dropped"}), (live, {1: "kept", 2: "waits"})):
            self.setUp()
            self.views("a", "b")
            self.next(3)
            self.submit(pick=[1, 2], picked_by="the owner")
            self.host.load("candidate", [{**c, "diff": "+lines"} for c in self.host.rows("candidate")])
            self.model, self.answer = "m2", {("run: s -> a", "v-m2"): unnamed(50), ("run: s -> b", "v-m2"): b}
            self.decided()
            self.assertEqual({d["candidate_n"]: d["result"] for d in self.host.rows("decision")}, found)
        # Two rollups it does not name cannot be told apart by a call: the query counts for neither, and neither is kept.
        self.setUp()
        self.offer()
        self.options = [{**self.options[0], "option": f"o{g}", "tables": [{**PICK, "grain": [g]}]} for g in "gh"]
        self.next(3)
        self.submit(pick=[1, 2], picked_by="the owner")
        self.host.load("candidate", [{**c, "diff": "+lines"} for c in self.host.rows("candidate")])
        self.model, self.answer = "m2", {"v-m2": unnamed(50)}
        self.decided()
        self.assertEqual({d["result"] for d in self.host.rows("decision")}, {"waits"})
        self.assertIn("the server did not say which of the picked ones, so it is a gain for none", self.host.rows("decision")[0]["reason"])

    def test_a_query_that_a_table_answers_already_is_not_counted_for_a_new_one(self):
        self.offer()
        real = simulate.predict

        def already(*a, **k):
            got = real(*a, **k)
            return {**got, "predictions": [{**p, "method": simulate.ALREADY} for p in got["predictions"]]}
        with mock.patch.object(simulate, "predict", already):
            self.assertIn("nothing to do", self.next(3))
        self.assertEqual(self.host.rows("candidate"), [])

    def test_a_query_that_looks_slower_is_timed_again_and_then_waits_for_a_person(self):
        self.picked()
        self.model, self.answer = "m2", {("run: s -> b", "v-m2"): {"executionTimeMs": 2000, "servedFrom": None, "path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "live"}}}}
        said = self.decided()
        calls = {(self.host.rows("query", query_id=r["query_id"])[0]["query_text"][-1], r["model_version"]) for r in self.host.rows("query_time", run_id=self.run_row()["run_id"])}
        count = lambda q: len([r for r in self.host.rows("query_time", run_id=self.run_row()["run_id"]) if self.host.rows("query", query_id=r["query_id"])[0]["query_text"].endswith(q)])  # noqa: E731
        self.assertEqual((len(calls), count("a"), count("b")), (4, 4 * loop_speed.REPEATS, 4 * loop_speed.REPEATS))
        d = self.host.rows("decision")[0]
        self.assertEqual((d["result"], d["gained"], d["lost"]), ("waits", 1, 0))
        self.assertIn("got slower on the new version, also when timed again, and no picked table answered it", said)
        self.assertIn("kept by the owner", self.submit(keep="it runs the same way", picked_by="the owner"))

    def test_a_slow_minute_or_a_quick_one_does_not_decide_a_table(self):
        """The host is slow, or quick, for the first round only, or stays so. The third round is asked for only when two do not agree."""
        for name, first, later, found, rounds in (("a slow minute", 10_000, 95, "kept", 3), ("slow", 10_000, 10_000, "dropped", 2),
                                                  ("fast", 95, 95, "kept", 2), ("a quick minute", 95, 10_000, "dropped", 3)):
            self.setUp()
            self.picked()
            calls = 2 * loop_speed.REPEATS          # a call that is not counted goes before each
            self.model, self.answer = "m2", {(f"run: s -> {q}", "v-m2"): [{"executionTimeMs": ms} for ms in [first] * calls + [later] * calls * 2] for q in "ab"}
            self.decided()
            self.assertEqual(self.host.rows("decision")[0]["result"], found, name)
            self.assertEqual(len(self.host.rows("query_time", run_id=self.run_row()["run_id"])), 2 * 2 * loop_speed.REPEATS * rounds, name)

    def test_the_one_400_that_is_not_the_query_s_fault_is_sent_again(self):
        """A server that cannot find its environment for a moment says so with HTTP 400. The same call works a moment later."""
        away = 'HTTP 400 from http://x: {"message":"Environment \\"a b\\" could not be resolved to a path."}'
        for said, sent in ((away, 2), ('HTTP 400 from http://x: {"message":"no such field"}', 1)):
            tries = []

            def send(url, body=None, timeout=60):
                tries.append(url)
                if len(tries) == 1:
                    raise publisher_client.CannotAsk(said, publisher_client.payload_of(said.split(": ", 1)[1]), 400)
                return json.dumps({"result": "[]", "path": {"query": {}}})
            with mock.patch.object(publisher_client, "AWAY_S", 0.2), mock.patch.object(loop_speed.measure_replay.SignedIn, "send", lambda p, *a: send(*a)), \
                    mock.patch.object(publisher_client.Package, "send", staticmethod(send)), mock.patch.object(publisher_client.Package, "not_sent", lambda *a: ""):
                self.assertEqual(publisher_client.Package("http://x", "a b", "p").query("m.malloy", "run: q")[2], None if sent == 2 else "no such field")
                self.assertEqual(len(tries), sent)
                tries.clear()
                got = TIMED("http://x", "a b", "p", "m.malloy", "run: q")
            self.assertEqual((len(tries), got["error"] is None), (sent, sent == 2))
            self.assertTrue(got["roundTripMs"] is None or got["roundTripMs"] < 150, got)         # the wait is in no time

    def test_a_gain_the_spread_hides_is_timed_again_and_is_kept_or_waits_and_is_never_sent_back(self):
        live = {"executionTimeMs": 900, "servedFrom": None, "path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "live"}}}
        for with_table, found in ((50, "kept"), (150, "waits")):
            self.setUp()
            self.picked()
            self.model, self.answer = "m2", {("run: s -> b", "v-m2"): live, ("run: s -> a", "v-m1"): [{"executionTimeMs": ms} for ms in (100, 400, 700)] * 9,
                                             ("run: s -> a", "v-m2"): [{"executionTimeMs": ms} for ms in (50, 60, with_table)] * 9}
            said = self.decided()
            rows = self.host.rows("query_time", run_id=self.run_row()["run_id"])
            count = lambda q: len([r for r in rows if self.host.rows("query", query_id=r["query_id"])[0]["query_text"].endswith(q)])  # noqa: E731
            self.assertEqual((count("a"), count("b")), (4 * loop_speed.REPEATS, 2 * loop_speed.REPEATS))
            self.assertEqual(self.host.rows("decision")[0]["result"], found)
            self.assertNotIn("GO BACK", said)
        self.assertIn("took 400 ms before (100 ms to 700 ms), 60 ms now (50 ms to 150 ms). That is no reason to go back: a person decides", said)
        self.assertIn("kept by the owner", self.submit(keep="it is faster every day", picked_by="the owner"))

    def test_a_slower_query_that_a_table_the_server_did_not_name_answered_counts_against_each_that_fits(self):
        unnamed = lambda ms: {"executionTimeMs": ms, "servedFrom": "database", "path": {"query": {"sourceName": "s"}, "servedBy": {"tableId": "t"}}}  # noqa: E731
        self.offer()
        self.options = [{**self.options[0], "option": f"o{g}", "tables": [{**PICK, "grain": [g]}]} for g in "gh"]
        self.next(3)
        self.submit(pick=[1, 2], picked_by="the owner")
        self.host.load("candidate", [{**c, "diff": "+lines"} for c in self.host.rows("candidate")])
        self.model, self.answer = "m2", {"v-m2": unnamed(5000)}
        self.decided()
        self.assertEqual({d["lost"] for d in self.host.rows("decision")}, {2})
        with self.assertRaisesRegex(loop.Stop, "cannot be kept"):
            self.submit(keep="x", picked_by="the owner")

    def test_the_set_counts_no_gain_inside_a_query_s_spread_and_holds_no_needless_table(self):
        (self.host.folder / "q.jsonl").write_text("".join(f'{{"query": "run: s -> {v}"}}\n' for v in "abcd"))
        self.views("a", "b", "c")
        self.next(3)
        s = loop_speed.State(self.host)
        q = {x["query_text"][-1]: x["query_id"] for x in s.queries.values()}
        helps = {1: "ab", 2: "ac", 3: "bd"}
        self.host.load("query_change", [{**x, "predicted_ms": 60 if x["query_id"] in [q[v] for v in helps[x["candidate_n"]]] else None} for x in self.host.rows("query_change")])
        taken, best, _ = loop_speed.recommended(loop_speed.State(self.host))
        self.assertEqual(([c["candidate_n"] for c in taken], sorted(best)), ([2, 3], sorted(q.values())))        # table 1 adds nothing to these two
        wide = iter((400, 900, 1500))
        self.host.load("query_time", [{**r, "ms": next(wide)} for r in self.host.rows("query_time", query_id=q["d"])])
        taken, best, _ = loop_speed.recommended(loop_speed.State(self.host))
        self.assertEqual(([c["candidate_n"] for c in taken], q["d"] in best), ([1, 2], False))          # 900 to 60 ms is inside 400 to 1,500
        self.assertIn("predicted to make 3 of the 4 queries faster", loop_speed.set_said(loop_speed.State(self.host)))

    def test_the_line_of_a_copy_is_checked_like_any_other(self):
        tables, was = loop_speed.loop_tables, "source: s is t extend {\n  view: a is { group_by: g }\n  view: b is { group_by: g }\n}\nquery: q is s -> a\nsource: c is t -> { select: * }\n"
        for form, before in (("view", "  view: a is"), ("query", "query: q is"), ("source", "source: c is")):
            spec = {"kind": "extract", "form": form, "source": "c" if form == "source" else "s", "view": {"view": "a", "query": "q"}.get(form),
                    "stored_as": "lake.x", "fresh_for": "7d"}
            line = tables.line_of(spec)
            self.assertEqual(line, '#(extract) into="lake.x" freshness.window="7d"')
            self.assertEqual(tables.beside_table({"m": was}, {"m": was.replace(before, f"{line}\n{before}")}, [spec]), [])
            for wrong in (was.replace(before, f'{line[:-4]}30d"\n{before}'), was.replace("  view: b is", f"{line}\n  view: b is"),
                          was.replace(before, f'{line} refresh="incremental"\n{before}'), was):
                self.assertNotEqual(tables.beside_table({"m": was}, {"m": wrong}, [spec]), [])
            built = {"kind": "extract", "verdict": "planned", "form": form, "source": spec["source"], "view": spec["view"], "target": "lake.x"}
            self.assertTrue(tables.is_table(built, spec))
            self.assertFalse(tables.is_table({**built, "target": "lake.y"}, spec))
            self.assertFalse(tables.is_table({**built, "verdict": "refused"}, spec))

    def test_the_names_of_two_tables_differ(self):
        name = lambda e, p, **t: loop_speed.loop_tables.stored_as("d", e, p, {**PICK, **t})  # noqa: E731
        view = {"kind": "answer", "form": "view", "view": "v"}
        got = [name("e", "a", source="b_c"), name("e", "a_b", source="c"), name("e2", "a", source="b_c"), name("e", "a", source="b__c"), name("e", "9a", **view),
               name("e", "a", grain=[f"a_long_field_{n}" for n in range(9)]), name("e", "a", grain=[f"a_long_field_{n}" for n in range(8)])]
        self.assertEqual(len(set(got)), len(got))
        for x in got:
            self.assertRegex(x, r"^d\.[a-z](?!.*__)[a-z0-9_]{1,60}$")

    def test_a_table_whose_dataset_is_missing_is_not_offered(self):
        """The server keeps it in its plan and warns. Its build would fail."""
        t = {**PICK, "stored_as": "d.x"}
        said = 'x: its name= places its table in dataset "d", which connection "w" does not hold, and no build creates one'
        with mock.patch.object(loop_speed.loop_tables, "plan", lambda *a: ([{**PICK, "verdict": "serves"}], [said], "")):
            self.assertEqual(loop_speed.loop_tables.would_build({}, pathlib.Path("."), [t]), ([None], "", {0: said}))

    def test_a_query_that_only_a_change_to_the_model_helps_is_said_and_never_offered(self):
        model = """source: base is d.table('x') extend { measure: n is count() view: v is { aggregate: n } }
source: s is base extend {
  view: a is v + { where: st ~ $ST }
  view: b is { aggregate: n }
}
"""
        (self.host.repo / "m.malloy").write_text(model)
        self.assertEqual(loop_speed.loop_tables.given_views(self.host.repo), {"s.a": {"$ST"}})
        self.assertEqual(loop_speed.loop_tables.not_declared(self.host.repo, {**PICK, "measures": ["n", "odd"]}), {"n": True, "odd": False})
        for text, said, offered in ((model, "queries on s (1, 2) cannot use a rollup while n is not declared on s itself", 0),
                                    (model.replace("extend {\n", "extend {\n measure: n is count()\n"), "a (1) cannot use a stored table made for it while $ST is read inside the view", 1)):
            self.setUp()
            (self.host.repo / "m.malloy").write_text(text)
            self.offer()
            loop_speed.cmd_next(self.host, "measure_latency")
            shown = self.next(2)
            ids = {q["query_text"]: q["query_id"] for q in self.host.rows("query")}
            said = said.replace("(1, 2)", f"({', '.join(sorted(ids.values()))})").replace("(1)", f"({ids['run: s -> a']})")
            self.assertIn(said, shown)
            self.assertIn(said, self.run_row()["stop_reason"])
            self.assertEqual(len(self.host.rows("candidate")), offered)
            self.assertNotIn(ids["run: s -> a"], {r["query_id"] for r in self.host.rows("query_change") if r["predicted_ms"] is not None})

    def test_a_draft_is_checked_without_the_extracts_its_server_has_no_place_for(self):
        def planned(got, folder):
            if "\n#(extract)" in (folder / "m.malloy").read_text():
                return [{"source": "(package)", "kind": "refused", "verdict": "load_fails", "verdict_message": "no", "load_codes": ["extract-into-invalid"]}], [], []
            return [{**PICK, "verdict": "serves"}], [], []
        self.picked()
        self.host.settings["publisher"] = "http://localhost:1"
        model = self.host.repo / "m.malloy"
        model.write_text('// a\n#(extract) into="lake.t"\nsource: x is y')
        with mock.patch.multiple(simulate, dry_run_publish=lambda *a: {}, planned_tables=planned):
            self.assertIn("extracts were not checked", loop_speed.check_draft(loop_speed.State(self.host)))
        self.assertIn("\n#(extract)", model.read_text())

    def test_a_table_the_server_would_not_build_is_not_offered(self):
        self.offer()
        self.host.settings["publisher"] = "http://localhost:1"
        with mock.patch.object(loop_speed.loop_tables, "would_build", lambda at, repo, tables: ([None] * len(tables), "", {0: "it joins t"})):
            self.assertRegex(self.next(3), r"would not build .*a rollup of s by g, holding n \(it joins t\)")
        self.assertEqual((self.run_row()["status"], self.host.rows("candidate")), ("ended", []))

    def test_a_query_the_table_may_answer_is_named_and_not_counted(self):
        self.offer()
        self.host.settings["publisher"] = "http://localhost:1"
        reach = iter(["yes", "may"])
        with mock.patch.object(loop_speed.loop_tables, "would_build", lambda at, repo, tables: (list(tables), "", {})), \
                mock.patch.object(loop_speed.loop_tables, "answers", lambda *a: next(reach)):
            self.assertIn("may answer 1 more", self.next(3))
        self.assertEqual(sorted(str(r["predicted_ms"]) for r in self.host.rows("query_change")), ["60", "None"])

    def test_rounding_is_kept_and_says_so_and_a_changed_sum_goes_back(self):
        for n, result, said in ((1562364160.0000005, "kept", "3.4e-12 of the value"), (1562520396.4, "dropped", "n 1562364160.0053692 and 1562520396.4")):
            self.setUp()
            self.picked()
            self.model = "m2"
            self.answer = {"v-m1": {"rows": [{"n": 1562364160.0053692}]}, "v-m2": {"rows": [{"n": n}]}}
            self.decided()
            d = next(d for d in self.host.rows("decision") if d["result"] != "waits")
            self.assertEqual(d["result"], result)
            self.assertIn(said, d["reason"])

    def test_different_rows_that_cannot_be_read_again_wait_for_a_person(self):
        """run: s -> b, which the table does not answer, has other rows on the new version."""
        live = {"path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "live"}, "considered": []}, "servedFrom": None}
        for cut_short in (False, True):
            self.setUp()
            self.picked()
            self.model, stub = "m2", loop_speed.measure_replay.timed_query

            def timed(*a, version=None, **k):
                got = stub(*a, version=version, **k)
                if "-> b" not in a[4]:
                    return got
                if self.reading and not cut_short:
                    return {**got, "error": "HTTP 400: no"}
                return {**got, **live, "rows": [{"n": 1 if version == "v-m1" else 2}]}
            self.reading = False
            with mock.patch.object(loop_speed.measure_replay, "timed_query", timed):
                self.timed()            # a new run, and its times
                self.reading = True
                with mock.patch.object(loop_speed, "STEP_S", -1 if cut_short else 420):
                    self.assertIn("could not be read again", self.next())
            self.assertEqual((self.host.rows("decision")[0]["result"], self.run_row()["status"]), ("waits", "waiting_for_person"))

    def test_measuring_proposes_tables_and_asks_nobody(self):
        self.offer()
        loop_speed.cmd_next(self.host, "measure_latency")
        self.assertIn("Recommended: table 1. It is predicted to make 2 of the 2 queries faster: over a day's runs these take 9,000 ms now and 600 ms predicted", self.next(2))
        self.assertIn("1 tables are proposed, and nothing was built. Recommended: table 1. It is predicted", self.run_row()["stop_reason"])
        self.assertEqual((self.run_row()["status"], len(self.host.rows("candidate")), self.host.rows("decision")), ("ended", 1, []))
        self.assertEqual({r["predicted_ms"] for r in self.host.rows("query_change")}, {60})
        self.assertEqual(loop_speed.step(loop_speed.State(self.host)), "pin")       # no pick waits
        self.assertIn("PICK", self.next(3))                                         # and an improving run still asks for one
        self.setUp()
        loop_speed.cmd_next(self.host, "measure_latency")
        self.assertIn("nothing to do: no table is predicted", self.next(2))
        self.assertEqual(self.run_row()["status"], "ended")

    def test_measuring_ends_with_its_times_when_no_table_can_be_worked_out(self):
        for error, tries, why in ((ValueError("odd"), 1, "the model cannot be read: "), (loop.Stop("the server is down"), 2, "this failed twice: the server is down")):
            self.setUp()
            loop_speed.cmd_next(self.host, "measure_latency")
            self.next()
            with mock.patch.object(simulate, "predict", side_effect=error):
                if tries == 2:          # the first time it may only be down for a moment
                    with self.assertRaisesRegex(loop.Stop, "is down"):
                        self.next()
                    self.assertEqual(self.run_row()["status"], "running")
                self.assertIn(why, self.next())
            self.assertEqual((self.run_row()["status"], len(self.host.rows("query_time"))), ("ended", 6))

    def test_a_reason_that_ends_in_a_full_stop_gets_no_second_one(self):
        self.picked()
        self.host.load("run", [{**self.run_row(), "stop_reason": "added above its source: line."}])
        self.model = "m2"
        self.next()
        self.assertIn("source: line. Run ", loop_speed.State(self.host).runs[0]["stop_reason"])

    def test_measuring_says_that_an_older_run_waits(self):
        self.offer()
        self.next(3)
        with self.assertRaisesRegex(loop.Stop, r"nothing was measured: run \S+ \(improve_latency\) is still open: a person picks from"):
            loop_speed.cmd_next(self.host, "measure_latency")
        self.assertIn("PICK", self.next())

    def test_a_query_whose_last_digits_change_is_compared_and_what_cannot_be_is_counted(self):
        """run: s -> b, which the table does not answer, never gives the same last digits twice."""
        live = {"path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "live"}, "considered": []}, "servedFrom": None}
        for new, flaky, result, said in ((5.5, False, "kept", None), (6.5, False, "waits", "cannot be compared"),
                                         (5.5, True, "kept", "The rows of 1 of 2 queries could not be compared: ")):
            self.setUp()
            self.picked()
            self.assertIn("Next: a person publishes", loop_speed.cmd_status(self.host))
            self.model, stub, n = "m2", loop_speed.measure_replay.timed_query, itertools.count()
            self.assertIn("with plain `next`", loop_speed.cmd_status(self.host))

            def timed(*a, version=None, **k):
                got = stub(*a, version=version, **k)
                value = (5.5 if version == "v-m1" else new) * (1 + next(n) * (0.1 if flaky else 5e-12))
                return {**got, **live, "rows": [{"n": value}]} if "-> b" in a[4] else got
            with mock.patch.object(loop_speed.measure_replay, "timed_query", timed):
                self.decided()
            d = self.host.rows("decision")[0]
            self.assertEqual(d["result"], result)
            self.assertIn(said, d["reason"]) if said else self.assertNotIn("could not be compared", d["reason"])

    def test_rows_that_differ_wait_when_the_third_call_fails(self):
        live = {"path": {"query": {"sourceName": "s"}, "servedBy": {"kind": "live"}, "considered": []}, "servedFrom": None}
        self.picked()
        self.model, stub, asked = "m2", loop_speed.measure_replay.timed_query, []

        def timed(*a, version=None, **k):
            got = stub(*a, version=version, **k)
            if "-> b" not in a[4]:
                return got
            asked.append(version)
            if self.deciding and asked.count("v-m1") > 1:
                return {**got, "error": "HTTP 400: no", "httpStatus": 400}
            return {**got, **live, "rows": [{"n": 1 if version == "v-m1" else 2}]}
        with mock.patch.object(loop_speed.measure_replay, "timed_query", timed):
            self.deciding = False
            self.timed()
            self.deciding = True
            asked.clear()
            self.assertIn("did differ once: {\"n\": 1}: n 1 and 2", self.next())
        self.assertEqual((asked[:3], self.host.rows("decision")[0]["result"]), (["v-m1", "v-m2", "v-m1"], "waits"))

    def test_a_deciding_step_with_no_time_left_ends_and_asks_nothing(self):
        for rows, result in (({}, "kept"), ({"v-m2": {"rows": [{"n": 2}]}}, "waits")):      # equal hashes stand; others were not read
            self.setUp()
            self.picked()
            self.model, self.answer = "m2", rows
            self.timed()
            self.sent.clear()
            with mock.patch.object(loop_speed, "STEP_S", 0):
                self.next()
            self.assertEqual((self.sent, self.host.rows("decision")[0]["result"]), ([], result))
            self.assertNotEqual(self.run_row()["status"], "running")

    def test_no_call_of_the_deciding_step_may_take_longer_than_the_step(self):
        self.picked()
        self.model, stub, allowed = "m2", loop_speed.measure_replay.timed_query, []
        self.timed()
        with mock.patch.object(loop_speed, "STEP_S", 5), \
                mock.patch.object(loop_speed.measure_replay, "timed_query", lambda *a, **k: allowed.append(k["timeout"]) or stub(*a, **k)):
            self.next()
        self.assertTrue(allowed and max(allowed) <= 5, allowed)

    def test_another_pick_takes_the_place_of_a_table_that_cannot_be_drafted(self):
        self.picked()
        self.host.load("candidate", [{**c, **other} for c in self.host.rows("candidate") for other in ({"diff": None}, {"candidate_n": 2, "diff": None})])
        self.submit(pick=2, picked_by="the owner")
        self.assertEqual([c["candidate_n"] for c in loop_speed.State(self.host).picked], [2])
        self.submit(pick=0, picked_by="the owner")
        self.assertEqual((loop_speed.State(self.host).picked, self.run_row()["status"]), ([], "ended"))

    def test_a_pick_says_who_decided_and_counts_nothing_yet(self):
        self.offer()
        self.next(3)
        with self.assertRaisesRegex(loop.Stop, "decided_by"):
            self.submit(pick=1, picked_by="x", decided_by="nobody")
        for said, by in (({}, "person"), ({"decided_by": "script"}, "script")):
            self.submit(pick=1, picked_by="x", **said)
            d = self.host.rows("decision")[0]
            self.assertEqual((d["decided_by"], d["gained"], d["lost"]), (by, None, None))

    def test_a_refused_draft_is_out_of_the_files_before_another_pick_or_run(self):
        self.offer()
        self.next(3)
        self.submit(pick=1, picked_by="x")
        self.host.edits = [("m.malloy", "source: s", "#(rollup) grain=[g]\nsource: s")]
        for n in (1, 0):
            with self.assertRaisesRegex(loop.Stop, "m.malloy: #\\(rollup\\)"):
                self.submit(pick=n, picked_by="x")
        self.host.edits = []
        self.submit(pick=0, picked_by="x")
        self.host.edits = [("m.malloy", "source: s", "#(rollup) grain=[g]\nsource: s")]
        with self.assertRaisesRegex(loop.Stop, "still holds a table"):
            self.next()

    def test_a_small_table_is_not_predicted_slower_than_the_fastest_query_here(self):
        self.assertEqual(loop_speed.table_read({"a": times(900, 910, 920), "b": times(24, 25, 26)}), 25)
        self.assertEqual(loop_speed.table_read({"a": times(900, 910, 920)}), 40)       # a warehouse: as before
        self.assertEqual(loop_speed.table_read({"a": times(900, 910, 920), "b": times(410, 420, 430)}, True), 420)     # never 40 on BigQuery
        self.assertEqual(loop_speed.table_read({"a": times(9000, 9100)}, True), 1000)

    def test_nothing_helps_ends_the_run_and_says_so(self):
        self.assertIn("nothing to do", self.next(3))
        self.assertEqual((self.run_row()["status"], self.host.rows("candidate")), ("ended", []))

    def test_a_place_that_does_not_answer_ends_the_run_with_its_reason(self):
        self.model = None
        with self.assertRaisesRegex(loop.Stop, "did not answer"):
            self.next()
        self.assertEqual(self.run_row()["status"], "failed")
        self.model = "m1"
        self.next()
        self.model = None                               # it went away between the start and the first query
        with self.assertRaisesRegex(loop.Stop, "did not answer"):
            self.next()
        self.assertEqual(self.run_row()["status"], "running")
        self.assertIn("did not answer", self.run_row()["stop_reason"])
        self.model = "m1"                               # it is back, and the run goes on
        self.assertIn("Timed 2 queries", self.next())
        self.assertIsNone(self.run_row()["stop_reason"])

    def test_a_step_cut_short_goes_on_from_its_saved_rows(self):
        self.offer()
        self.next(2)
        first = self.host.rows("query_time")[0]["query_id"]
        self.host.tables["query_time"] = {k: r for k, r in self.host.tables["query_time"].items() if r["query_id"] == first}
        self.assertIn("Timed 1 queries", self.next())
        with mock.patch.object(self.host, "load_all", side_effect=KeyboardInterrupt), self.assertRaises(KeyboardInterrupt):
            self.next()                                 # stopped as the options were being saved
        self.assertIn("PICK", self.next())
        self.assertEqual(len(self.host.rows("candidate")), 1)

    def slow_server(self, takes: Any, step_s: int, query_s: int) -> list[float]:
        """Every query takes `takes(text, version)` seconds of a clock that only queries move. Returns when each `next` began."""
        at, inner = [0.0], loop_speed.measure_replay.timed_query

        def timed(*a, timeout=0, version=None, **k):
            took = takes(a[4], version)
            at[0] += min(took, timeout)
            return {**inner(*a, version=version, **k), **({"error": "timed out", "rows": []} if took > timeout else {})}
        clock = types.SimpleNamespace(monotonic=lambda: at[0], sleep=lambda s: None)
        for patch in (mock.patch.object(loop_speed, "time", clock), mock.patch.object(loop_speed.measure_replay, "timed_query", timed),
                      mock.patch.object(loop_speed, "STEP_S", step_s), mock.patch.object(loop_speed, "QUERY_S", query_s)):
            patch.start()
            self.addCleanup(patch.stop)
        return at

    def test_short_turns_go_on_inside_a_query_and_ask_no_query_twice_to_propose(self):
        self.offer()
        at = self.slow_server(lambda text, version: 60, step_s=130, query_s=100)
        self.next()
        said, turns, sent = "", 0, []
        while "PICK" not in said:
            began, turns, before = at[0], turns + 1, len(self.host.rows("query_time"))
            timing = loop_speed.step(loop_speed.State(self.host)) == "time"
            if not timing and not sent:
                self.sent.clear()
            said = self.next()
            sent += [] if timing else self.sent
            self.sent.clear()
            self.assertLessEqual(at[0] - began, 130)        # no call goes on after the turn
            self.assertTrue(not timing or len(self.host.rows("query_time")) > before)
            self.assertLess(turns, 12)
        self.assertEqual(sorted(sent), [("run: s -> a", "v-m1"), ("run: s -> b", "v-m1")])
        self.assertEqual(sorted((r["query_id"], r["repeat_n"]) for r in self.host.rows("query_time")),
                         sorted((q["query_id"], n) for q in self.host.rows("query") for n in (1, 2, 3)))

    def test_a_model_that_changes_while_tables_are_worked_out_fails_the_run(self):
        for cut_short in (True, False):         # between two turns, and inside one
            with self.subTest(cut_short=cut_short):
                self.offer()
                self.model = "m1"
                self.next(2)
                if cut_short:
                    with mock.patch.object(loop_speed, "simulated", side_effect=loop_speed.Later):
                        self.assertIn("not worked out yet", self.next())
                    self.model = "m2"
                    said = self.next()
                else:
                    real = loop_speed.simulated

                    def changes(*a):
                        got, self.model = real(*a), "m2"
                        return got
                    with mock.patch.object(loop_speed, "simulated", changes):
                        said = self.next()
                self.assertIn("changed while the tables were worked out", said)
                self.assertEqual((self.run_row()["status"], self.host.rows("candidate")), ("failed", []))

    def test_a_long_query_that_fails_does_not_hold_up_the_rest(self):
        self.answer = {"run: s -> a": {"error": "HTTP 400: x", "httpStatus": 400}}
        self.slow_server(lambda text, version: 80, step_s=130, query_s=100)      # no second call fits in a turn
        for _ in range(9):
            if self.next() and self.run_row()["status"] != "running":
                break
        self.assertEqual([r["error"] for r in self.host.rows("query_time")].count("HTTP 400: x"), 1)
        self.assertIn("nothing to do", self.run_row()["stop_reason"])

    def test_a_query_over_the_limit_counts_with_at_least_that_time_and_never_as_measured(self):
        self.offer()
        self.slow_server(lambda text, version: 999 if text.startswith("run: s -> a") and version == "v-m1" and "where: false" not in text else 1, 420, 540)
        said = self.next(4)       # the long call takes a whole turn
        self.assertRegex(said, r"at least 540.0 s now, 60 ms predicted \(faster\)")
        late = next(q["query_id"] for q in self.host.rows("query") if q["query_text"] == "run: s -> a")
        self.assertEqual(json.loads(self.host.rows("candidate")[0]["table_spec"])["at_least_ms"], {late: 540_000})
        self.assertIsNone(next(r for r in self.host.rows("query_change") if r["query_id"] == late)["base_ms"])
        self.submit(pick=1, picked_by="the owner")
        self.host.load("candidate", [{**self.host.rows("candidate")[0], "diff": "+#(rollup)"}])
        self.model = "m2"
        said = self.decided()
        self.assertIn("at least 540.0 s before", said)
        self.assertIn("what it saves was not measured", said)
        self.assertEqual((self.host.rows("decision")[0]["result"], self.host.rows("decision")[0]["gained"]), ("kept", 1))   # the other query

    def test_a_command_is_for_speed_when_the_kind_or_the_newest_run_says_so(self):
        self.assertFalse(loop.about_speed(self.host, "next", None))
        self.assertTrue(loop.about_speed(self.host, "next", "improve_latency"))
        self.next()
        self.assertTrue(loop.about_speed(self.host, "next", None))
        self.assertFalse(loop.about_speed(self.host, "next", "improve_quality"))
        self.next(2)                                    # nothing helps, so it ended
        self.assertEqual([loop.about_speed(self.host, c, None) for c in ("next", "status")], [False, True])

    def test_only_a_person_settles_and_never_for_a_slower_table(self):
        self.picked()
        self.model, self.answer = "m2", {"v-m2": {"path": {"servedBy": {"kind": "live"}}}}
        self.assertIn("not decided", self.decided())      # published, and no table answers
        with self.assertRaisesRegex(loop.Stop, "picked_by"):
            self.submit(keep="fine")
        self.host.load("decision", [{**self.host.rows("decision")[0], "lost": 1}])
        with self.assertRaisesRegex(loop.Stop, "cannot be kept: a query it answered got slower"):
            self.submit(keep="fine", picked_by="the owner")
        self.submit(reject="not worth it", picked_by="the owner")
        self.assertIn("  #(rollup) grain=", self.next())        # it is still in the served model, so its line is shown
        self.model = "m3"
        self.assertIn("started", self.next())


if __name__ == "__main__":
    unittest.main()
