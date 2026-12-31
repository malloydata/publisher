"""A workload's items and keys are versioned apart: a golden repair keeps the Measurement, and Compare sets aside
only the item that changed."""
import json
import pathlib
import tempfile
import unittest

import boxes  # noqa: F401
from boxes import compare, decide, fixtures, measure_search, pin, score_search
from boxes.store import Store


def repair_key(set_dir: pathlib.Path, qid: str, required: list[str], golden: bool = True) -> None:
    """New needs for one question's first target, and, with `golden`, a change
    to its golden's fixed part (golden_rules.FIXED_PART) as well."""
    cases = [json.loads(x) for x in (set_dir / "cases.jsonl").read_text().splitlines()]
    for c in cases:
        if c["qid"] == qid:
            c["searchTargets"][0]["expectedEntities"] = {"required": required}
            if golden:
                c["golden"] = {**(c.get("golden") or {}), "mustState": "a figure, stated"}
    (set_dir / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in cases))


class KeyRepair(unittest.TestCase):
    def setUp(self):
        self.t = tempfile.TemporaryDirectory()
        self.addCleanup(self.t.cleanup)
        self.root = pathlib.Path(self.t.name)
        self.set = fixtures.write_set(self.root)
        self.w = pin.workload(self.set)
        self.m = measure_search.measure(self.w.items, fixtures.SUBJECT, self.w.id, fixtures.send)

    def test_a_key_repair_keeps_the_workload_and_moves_only_its_keys_version(self):
        repair_key(self.set, "missed", [fixtures.SALES])
        now = pin.workload(self.set)
        self.assertEqual((now.id, now.items_version), (self.w.id, self.w.items_version))
        self.assertNotEqual(now.goldens_version, self.w.goldens_version)
        self.assertEqual(pin.moved(self.w, now), {"items": [], "keys": ["missed"]})
        st = Store(self.root / "record", "p")
        st.write_workload(self.w)
        st.write_workload(now)
        self.assertEqual(st.workload(self.w.id, self.w.goldens_version), self.w)
        self.assertEqual(st.workload(self.w.id, now.goldens_version), now)
        # A newer version whose items another run is still loading is passed over.
        items = next(st.out.glob(f"opt_workload_item__*{now.goldens_version[:8]}.csv"))
        items.write_text("".join(items.read_text().splitlines(keepends=True)[:2]))
        self.assertEqual(st.workload(self.w.id), self.w)
        for f in st.out.glob("opt_workload_item__*.csv"):
            f.unlink()
        with self.assertRaisesRegex(SystemExit, "no version of workload .* has all of its items"):
            st.workload(self.w.id)

    def test_new_needs_alone_are_not_a_golden_change(self):
        """GO4: the needs sit outside the golden's fixed part, so an edit that
        changes them never sets its own question aside."""
        repair_key(self.set, "missed", [fixtures.SALES], golden=False)
        now = pin.workload(self.set)
        self.assertEqual((now.id, now.goldens_version), (self.w.id, self.w.goldens_version))
        self.assertEqual(pin.moved(self.w, now), {"items": [], "keys": []})

    def test_compare_sets_aside_the_repaired_item_and_decides_on_the_rest(self):
        before = score_search.score(self.m, score_search.goldens(self.set, self.w.id), self.w,
                                    routes=fixtures.routes(self.w))
        repair_key(self.set, "missed", [fixtures.SALES])
        now = pin.workload(self.set)
        after = score_search.score(self.m, score_search.goldens(self.set, now.id), now,
                                   routes=fixtures.routes(now, {**fixtures.ROUTE_NEEDS, "missed": [fixtures.SALES]}))
        c = compare.compare(before, after)
        aside = [i for i in c.items if i["moved"] == "set_aside"]
        self.assertEqual([i["qid"] for i in aside], ["missed"])
        self.assertTrue(aside[0]["why"].startswith("its golden changed ("))
        # The repaired golden made "missed" ready; set aside, it is neither a gain nor in the totals.
        self.assertEqual((c.base_totals["set_aside"], c.base_totals["totals_over"], c.base_totals["items"]),
                         (1, "the rest", 3))
        self.assertEqual(compare.moves(c, "gained"), [])
        d = decide.decide(c, decide.SEARCH_RULE, ["missed"], "cd-1")
        self.assertEqual(d.conditions[1]["detail"],
                         "no question's search outcome got better; aimed at and set aside, so not read: missed")
        st = Store(self.root / "record", "p")
        st.write_comparison(c)
        self.assertEqual(st.comparison(c.id), c)
        self.assertEqual(st.rows("comparison", comparison_id=c.id)[0]["set_aside"], 1)

    def test_two_instruments_are_still_refused(self):
        sc = score_search.score(self.m, score_search.goldens(self.set, self.w.id), self.w)
        other = fixtures.scorecard([], instrument="answer", items_version="x")
        with self.assertRaises(compare.CompareRefused) as e:
            compare.compare(sc, other)
        # Two workload versions are no longer a refusal once items are hashed: only the instrument is.
        self.assertEqual(str(e.exception), "Refused: these scorecards were not measured the same way, so they "
                                           "are not compared: instrument (base 'search', candidate 'answer') differ.")


if __name__ == "__main__":
    unittest.main()
