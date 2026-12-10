#!/usr/bin/env python3
"""Reading a Publisher's logs store (publisher_rest.logs_rows), against a
replay of a real server's.

`testdata/logs_store_live.json` was recorded from one Publisher: the
logs-store queries the readers sent, four rows a page, with the server's
answers, and the same server's log. `replay` answers only a query that was
recorded, so a reader that pages differently fails here.
"""
import contextlib
import io
import json
import pathlib
import sys
import unittest
import urllib.error
from unittest import mock

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent.parent / "eval-answer" / "scripts"))
import publisher_rest  # noqa: E402

LIVE = json.loads((HERE / "testdata" / "logs_store_live.json").read_text())
BASE = "http://publisher.test"


class Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@contextlib.contextmanager
def replay(test: unittest.TestCase):
    """The recorded server: each recorded query answers as it did, and any
    other request fails the test. Yields the queries sent."""
    answers = {(e["url"], e["query"]): e["response"] for e in LIVE["exchanges"]}
    sent = []

    def urlopen(req, timeout=None):
        body = json.loads(req.data.decode())
        key = (req.full_url, body["query"])
        test.assertIn(key, answers, f"a query that was not recorded:\n{body['query']}")
        test.assertTrue(body.get("compactJson"))
        sent.append(body["query"])
        return Response(json.dumps(answers[key]).encode())

    with mock.patch.object(publisher_rest, "LOGS_PAGE", 4), \
            mock.patch("urllib.request.urlopen", urlopen):
        yield sent


def not_found(req, timeout=None):
    raise urllib.error.HTTPError(req.full_url, 404, "Not Found", {},
                                 io.BytesIO(b'{"code":404,"message":"Environment \\"logs\\" '
                                            b'could not be resolved to a path."}'))


class Pages(unittest.TestCase):
    def test_every_page_has_an_explicit_limit_and_starts_after_the_last_id(self):
        first = publisher_rest.logs_page_query("queries", ["event_id"], "x = 1", None, 4)
        later = publisher_rest.logs_page_query("queries", ["event_id"], None, "ab'c", 4)
        self.assertEqual(first, "run: queries -> {\n  where: (x = 1)\n  select: event_id\n"
                                "  order_by: event_id\n  limit: 4\n}")
        self.assertIn("where: event_id > 'ab\\'c'\n", later)

    def test_rows_reads_until_a_short_page(self):
        with replay(self) as sent:
            rows = publisher_rest.logs_rows(BASE, "queries", ["event_id", "recorded_at", "record"],
                                   where="environment != 'logs'")
        # 16 rows: four full pages, then an empty one.
        self.assertEqual((len(rows), len(sent)), (16, 5))
        self.assertEqual(len({r["event_id"] for r in rows}), 16)

    def test_a_404_says_to_read_the_log_instead(self):
        with mock.patch("urllib.request.urlopen", not_found):
            with self.assertRaises(publisher_rest.LogsStoreMissing) as cm:
                publisher_rest.logs_rows(BASE, "queries", ["event_id"], fallback="--publisher-log")
        self.assertEqual(str(cm.exception), publisher_rest.logs_missing_said(BASE, "--publisher-log"))
        self.assertIn("older than the store. Fix: read its log instead, with --publisher-log",
                      str(cm.exception))

    def test_a_time_and_a_record(self):
        self.assertEqual(publisher_rest.utc_iso("2026-12-09T06:54:35.870Z"),
                         "2026-12-09T06:54:35.870000+00:00")
        self.assertEqual(publisher_rest.json_object('{"outcome": "ok"}'), {"outcome": "ok"})
        self.assertEqual(publisher_rest.json_object("not json"), {})


if __name__ == "__main__":
    unittest.main()
