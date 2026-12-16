"""Collect's reader of Publisher's query log: each access record read with Measure's one query reader."""
import json
import unittest

import query_log as ql
from boxes import measure_rules


def line(**r):
    return json.dumps({"level": "info", "message": "Access record", **r})


OK = dict(environment="examples", package="storefront", modelPath="storefront.malloy", source="order_items",
          outcome="ok", shape={"key": "k1", "dimensions": ["category"], "measures": ["total_sales"],
                               "filteredDimensions": ["status"]},
          fieldsRead=[{"path": "category"}, {"path": "status"}, {"path": "total_sales"}])


class QueryLog(unittest.TestCase):
    def test_each_shape_once_with_its_counts_and_failures(self):
        console = "\x1b[32minfo\x1b[39m: Access record " + json.dumps({**OK, "timestamp": "t0"})
        log = [console, line(**OK, timestamp="t1"), "not json", json.dumps({"message": "other"}),
               line(**{**OK, "outcome": "bad_request", "error": "no field"}, timestamp="t2"),
               line(**{**OK, "package": "other", "shape": {"key": "k2"}})]
        recs = ql.access_records(log)
        self.assertEqual(len(recs), 4)
        (got,) = ql.query_lines(recs, "storefront")
        self.assertEqual((got["source"], got["fields"], got["count"], got["failed"], got["error"]),
                         ("order_items", ["category", "status", "total_sales"], 3, 1, "no field"))
        self.assertEqual((got["first_at"], got["last_at"]), ("t0", "t2"))
        # The same reader as an answer's query.
        self.assertEqual(got["fields"], measure_rules.query_record(OK)["fields"])


if __name__ == "__main__":
    unittest.main()
