"""The rest_api source: what it sends, what it reads from a page, and what it refuses."""
from __future__ import annotations

import gzip
import inspect
import json
import shutil
import subprocess
import tempfile
import tracemalloc
import unittest
from datetime import UTC, date, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import requests

import dlt_sync
import dlt_sync_credentials
import dlt_sync_support
from dlt_builtin_testing import Support, builtin, parametrize

rest_api = builtin("rest_api")

COLUMNS = {"id": "number", "note": "string", "updated_at": "timestamptz"}
LOW, HIGH = datetime(2000, 1, 1, 12, 30, tzinfo=UTC), datetime(2000, 2, 1, 6, 0, tzinfo=UTC)
START, END = "{incremental.start_value}", "{incremental.end_value}"
TOKEN = "sekret-0123456789"
# The option each of these paginators has no default for.
NEEDED = {"page_number": {"base_page": 0}, "cursor": {"cursor_path": "cursors.next"}, "json_link": {"next_url_path": "next"}}
PAST_EMPTY = "run again, or, only if the API sends empty pages by design, set paginator.stop_after_empty_page: false: a page that comes back empty by mistake is then skipped without an error"
CHECK_PAGES = "check that paginator.base_page is the number the API gives its first page, and that paginator.total_path counts pages, not rows; if both are right, "
# The rules a manifest pattern cannot say, as a case file a server in another language runs too.
RULES = json.loads((Path(__file__).parent / "rest_api_rules.json").read_text())


def page(items, **extra):
    return 200, {}, json.dumps({"items": items, **extra}).encode()


def rows(*ids):
    return [{"id": i} for i in ids]


def query_of(line: str) -> dict:
    return {name: values[0] if len(values) == 1 else values for name, values in parse_qs(urlsplit(line.split(" ", 1)[1]).query, keep_blank_values=True).items()}


@unittest.skipUnless(shutil.which("openssl"), "openssl makes the TLS mock's certificate")
class RestApiTests(Support):
    @classmethod
    def setUpClass(cls) -> None:
        directory = tempfile.TemporaryDirectory()
        cls.addClassCleanup(directory.cleanup)
        cls.key, cls.cert = str(Path(directory.name) / "key.pem"), str(Path(directory.name) / "cert.pem")
        subprocess.run(
            ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", cls.key, "-out", cls.cert, "-days", "1", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"],
            check=True,
            capture_output=True,
        )

    def mock(self, respond):
        """A TLS mock the source trusts; `respond(query, headers, mock)` answers, and `mock.lines` and `mock.headers` are what it was sent."""
        self.monkeypatch().setenv("REQUESTS_CA_BUNDLE", self.cert)

        def answer(path, query, headers):
            mock.headers.append(headers)
            return respond(query, headers, mock)

        mock = self.serve(answer, certfile=self.cert, keyfile=self.key)
        mock.headers = []
        return mock

    def offset_api(self, total, *, cap=None, hidden=(), first=0):
        """An offset API over ids below `total`, the first at offset `first`: at most `cap` rows a page, less the `hidden` ids it drops after paging."""

        def respond(query, headers, mock):
            offset, limit = int(query["offset"]) - first, int(query["limit"])
            kept = range(total)[offset : offset + min(limit, cap or limit)]
            return page(rows(*(i for i in kept if i not in hidden)), total=total)

        return self.mock(respond)

    def pages(self, *answers):
        """A mock that answers the n-th request with the n-th answer, then an empty page."""
        return self.mock(lambda query, headers, mock: answers[len(mock.lines) - 1] if len(mock.lines) <= len(answers) else page([]))

    def settings(self, mock, paginator="single_page", **over):
        paginator = {"type": paginator} if isinstance(paginator, str) else paginator
        return {"base_url": mock.base, "path": "data", "data_selector": "items", "paginator": {**NEEDED.get(paginator["type"], {}), **paginator}, **over}

    def pull(self, settings, *, columns=COLUMNS, window=None, send_end=True, auth=None, secrets=None, hosts=None, preview=False):
        credential = None if auth is None else {"hosts": hosts or [urlsplit(settings["base_url"]).netloc], "auth": auth}
        session = dlt_sync_credentials.CredentialSession(credential, secrets)
        dlt_sync.check_manifest(rest_api.MANIFEST, settings, secrets or {})
        rest_api.plan(settings)
        return list(rest_api.pull(dlt_sync_support.PullRequest(settings, columns, window, send_end, preview, session=session)))

    def cause_of(self, settings, **over):
        """The child's code for the failure of a pull that must fail, with its cause."""
        with self.assertRaises(Exception) as failed:
            self.pull(settings, **over)
        *_, cause = dlt_sync_support.causes(failed.exception, context=False)
        return dlt_sync.child_code(failed.exception), cause

    def code_of(self, settings, **over):
        code, cause = self.cause_of(settings, **over)
        return code, str(cause)

    def refused(self, settings) -> str:
        """The message of the refusal the manifest or the plan gives, before any request."""
        with self.assertRaises(dlt_sync.Refusal) as refused:
            dlt_sync.check_manifest(rest_api.MANIFEST, settings, {})
            rest_api.plan(settings)
        return str(refused.exception)

    def accepted(self, settings):
        dlt_sync.check_manifest(rest_api.MANIFEST, settings, {})
        return rest_api.plan(settings)

    # --- paginators

    def test_single_page_is_one_request_and_sends_no_parameter_of_its_own(self):
        mock = self.pages(page(rows(1, 2)), page(rows(3)))
        self.assertEqual(self.pull(self.settings(mock)), rows(1, 2))
        self.assertEqual(mock.lines, ["GET /data"])

    def test_page_number_counts_from_base_page_until_an_empty_page(self):
        mock = self.pages(page(rows(1), total=1), page(rows(2), total=1))
        self.assertEqual(self.pull(self.settings(mock, "page_number")), rows(1, 2))  # a `total` in the body is not read unless total_path names it
        self.assertEqual(mock.lines, ["GET /data?page=0", "GET /data?page=1", "GET /data?page=2"])

    def test_page_number_takes_each_of_dlts_options(self):
        for options, lines in (
            ({"base_page": 1}, ["?page=1", "?page=2", "?page=3"]),
            ({"base_page": 0, "page": 5, "page_param": "p"}, ["?p=5", "?p=6", "?p=7"]),
            ({"maximum_page": 2}, ["?page=0", "?page=1"]),
            ({"total_path": "pages"}, ["?page=0", "?page=1"]),
            ({"has_more_path": "more"}, ["?page=0", "?page=1"]),
        ):
            with self.subTest(options):
                mock = self.pages(page(rows(1), pages=2, more=True), page(rows(2), pages=2, more=False))
                self.assertEqual(self.pull(self.settings(mock, {"type": "page_number", **options})), rows(1, 2))
                self.assertEqual(mock.lines, [f"GET /data{line}" for line in lines])

    @parametrize("paginator", [{"type": "page_number", "total_path": "pages", "stop_after_empty_page": False}, {"type": "cursor", "has_more_path": "more"}, "json_link"])
    @parametrize("empty", [{"items": []}, {"items": None}, {"error": "no"}])
    def test_an_empty_page_before_the_last_is_read_past_with_the_stop_off_and_by_default_under_a_cursor_or_link(self, paginator, empty):
        bodies = [{"items": rows(1), "next": "/data?at=2"}, {**empty, "next": "/data?at=3"}, {"items": rows(3)}]
        mock = self.pages(*((200, {}, json.dumps({**body, "pages": 3, "more": i < 2, "cursors": {"next": str(i)}}).encode()) for i, body in enumerate(bodies)))
        self.assertEqual(self.pull(self.settings(mock, paginator, missing_is_empty=True)), rows(1, 3))
        self.assertEqual(len(mock.lines), 3)

    def test_a_base_page_that_is_not_the_apis_first_page_fails_naming_it_where_the_total_shows_it(self):
        def respond(query, headers, mock):  # 4 pages, counted from 0
            at = int(query["page"])
            return page(rows(at) if at < 4 else [], total=4)

        code, cause = self.cause_of(self.settings(self.mock(respond), {"type": "page_number", "base_page": 1, "total_path": "total"}))
        self.assertEqual(code, "source-error", cause)
        self.assertTrue(cause.fix.startswith(CHECK_PAGES), cause.fix)

    def test_a_first_offset_page_under_limit_and_then_a_full_one_passes_with_nothing_to_show_the_rows_it_lacks(self):
        answers = [page(rows(1), total=4), page(rows(3, 4), total=4), page([], total=4)]
        self.assertEqual(self.pull(self.settings(self.pages(*answers), {"type": "offset", "limit": 2})), rows(1, 3, 4))
        code, message = self.code_of(self.settings(self.pages(*answers), {"type": "offset", "limit": 2, "total_path": "total"}))
        self.assertIn("the API returned 1 rows for limit=2; set paginator.limit to 1", message)

    def test_offset_steps_by_limit(self):
        mock = self.pages(page(rows(1, 2)), page(rows(3)))
        self.assertEqual(self.pull(self.settings(mock, {"type": "offset", "limit": 2})), rows(1, 2, 3))
        self.assertEqual([query_of(line) for line in mock.lines], [{"offset": "0", "limit": "2"}, {"offset": "2", "limit": "2"}, {"offset": "4", "limit": "2"}])

    def test_offset_takes_each_of_dlts_options(self):
        for options, queries in (
            ({"offset": 6, "offset_param": "skip", "limit_param": "top"}, [{"skip": "6", "top": "2"}, {"skip": "8", "top": "2"}, {"skip": "10", "top": "2"}]),
            ({"maximum_offset": 4}, [{"offset": "0", "limit": "2"}, {"offset": "2", "limit": "2"}]),
            ({"total_path": "total"}, [{"offset": "0", "limit": "2"}, {"offset": "2", "limit": "2"}]),
            ({"has_more_path": "more"}, [{"offset": "0", "limit": "2"}, {"offset": "2", "limit": "2"}]),
        ):
            with self.subTest(options):
                mock = self.pages(page(rows(1, 2), total=4, more=True), page(rows(3, 4), total=4, more=False))
                self.assertEqual(self.pull(self.settings(mock, {"type": "offset", "limit": 2, **options})), rows(1, 2, 3, 4))
                self.assertEqual([query_of(line) for line in mock.lines], queries)

    def test_body_paging_goes_past_two_pages(self):
        for paginator, key in (({"type": "page_number", "page_body_path": "page"}, "page"), ({"type": "offset", "limit": 1, "offset_body_path": "offset"}, "offset")):
            with self.subTest(paginator["type"]):
                mock = self.pages(page(rows(1)), page(rows(2)), page(rows(3)))
                self.assertEqual(self.pull(self.settings(mock, paginator, method="POST", json={"q": 1})), rows(1, 2, 3))
                self.assertEqual([json.loads(body)[key] for body in mock.bodies], [0, 1, 2, 3])

    def test_two_empty_pages_in_a_row_are_read_past_with_the_stop_off(self):
        mock = self.pages(page([], pages=3), page([], pages=3), page(rows(3), pages=3))
        self.assertEqual(self.pull(self.settings(mock, {"type": "page_number", "total_path": "pages", "stop_after_empty_page": False})), rows(3))

    def test_an_offset_page_short_of_limit_and_then_a_fuller_one_fails_naming_the_limit_to_set(self):
        for between in ((), (page([], total=9),)):
            with self.subTest(between=len(between)):
                mock = self.pages(page(rows(1), total=9), *between, page(rows(2), total=9))
                stop = {"total_path": "total", "stop_after_empty_page": False}
                code, message = self.code_of(self.settings(mock, {"type": "offset", "limit": 2, **stop}))
                self.assertEqual(code, "source-error", message)
                self.assertIn("the API returned 1 rows for limit=2; set paginator.limit to 1", message)

    @parametrize(
        "paginator, answers, fix",
        [
            ({"type": "page_number", "total_path": "total"}, [page(rows(1), total=1, more=True)], "fix the paginator's settings"),
            ({"type": "page_number"}, [page(rows(1), more=True), page([], more=True)], PAST_EMPTY),
            ({"type": "page_number", "maximum_page": 9, "total_path": "total"}, [page(rows(1), total=1, more=True)], "fix the paginator's settings"),
            ({"type": "offset", "limit": 1, "maximum_offset": 9}, [page(rows(1), more=True), page([], more="true")], PAST_EMPTY),
            ({"type": "cursor"}, [page(rows(1), more=True)], "fix the paginator's settings"),
            ({"type": "cursor", "stop_after_empty_page": True}, [page(rows(1), more=True, cursors={"next": "b"}), page([], more=True, cursors={"next": "c"})], PAST_EMPTY),
            ({"type": "cursor"}, [page(rows(1), more=True, cursors={"next": "b"}), page([], more=True, cursors={"next": "b"})], "fix the paginator's settings"),
            ({"type": "cursor"}, [page(rows(1), more=True, cursors={"next": "b"}), (204, {}, b"")], "leave paginator.has_more_path out if the API sends true on its last page: a pull that ends early may then show nothing"),
            ({"type": "page_number"}, [page(rows(1), more=True), page([], more=None)], "leave paginator.has_more_path out if the API sends true on its last page: a pull that ends early may then show nothing"),
            ({"type": "offset", "limit": 1}, [page(rows(1), more=True), (200, {}, b'{"error": "no"}')], "leave paginator.has_more_path out if the API sends true on its last page: a pull that ends early may then show nothing"),
        ],
    )
    def test_a_stop_while_has_more_path_last_read_true_fails(self, paginator, answers, fix):
        mock = self.pages(*answers)
        code, message = self.code_of(self.settings(mock, {**paginator, "has_more_path": "more"}, missing_is_empty=True))
        self.assertEqual(code, "source-error", message)
        self.assertIn("has_more_path says there are more rows (true, after 1 rows)", message)
        self.assertTrue(message.endswith(fix), message)

    @parametrize(
        "paginator, answers",
        [
            ({"type": "page_number"}, [page(rows(1), more="false")]),
            ({"type": "offset", "limit": 5}, [page(rows(1), more="false")]),
        ],
    )
    def test_has_more_path_as_the_text_false_ends_the_pull(self, paginator, answers):
        mock = self.pages(*answers)
        self.assertEqual(self.pull(self.settings(mock, {**paginator, "has_more_path": "more"})), rows(1))

    # --- offset: what says a page was cut short

    @parametrize("limit", [3, 2])
    def test_an_api_that_hides_rows_after_paging_is_read_once_a_page_holds_limit_rows(self, limit):
        mock = self.offset_api(9, hidden={4, 6})
        self.assertEqual(self.pull(self.settings(mock, {"type": "offset", "limit": limit})), rows(0, 1, 2, 3, 5, 7, 8))

    def test_a_later_page_longer_than_the_first_short_one_does_not_prove_the_limit(self):
        """A capped API that also hides rows answers this way, and stepping by `limit` would skip rows 4 to 9."""
        mock = self.offset_api(30, cap=4, hidden={1})
        code, message = self.code_of(self.settings(mock, {"type": "offset", "limit": 10}))
        self.assertEqual(code, "source-error", message)
        self.assertIn("the API returned 4 rows for limit=10; set paginator.limit to 4", message)

    @parametrize(
        "path, said",
        [
            ({"has_more_path": "more"}, {"more": True}),
            ({"has_more_path": "more"}, {"more": "true"}),
            ({"total_path": "total"}, {"total": 4}),
            ({"total_path": "total"}, {"total": "3"}),
            ({"total_path": "total", "maximum_offset": 1}, {"total": 4}),
        ],
    )
    def test_a_short_offset_page_the_source_has_more_after_fails_at_once(self, path, said):
        mock = self.pages(page(rows(1, 2), **said))
        code, message = self.code_of(self.settings(mock, {"type": "offset", "limit": 5, **path}))
        self.assertEqual(code, "source-error", message)
        self.assertIn("the API returned 2 rows for limit=5; set paginator.limit to 2", message)
        self.assertEqual(len(mock.lines), 1)

    @parametrize(
        "answers",
        [
            [page(rows(1, 2), total=2)],
            [page(rows(1, 2), total="2")],
            [page(rows(1, 2, 3, 4, 5), total=7), page(rows(6, 7), total=7)],
        ],
    )
    def test_a_total_that_is_reached_ends_the_pull(self, answers):
        mock = self.pages(*answers)
        found = self.pull(self.settings(mock, {"type": "offset", "limit": 5, "total_path": "total"}))
        self.assertEqual(found, [row for answer in answers for row in json.loads(answer[2])["items"]])

    @parametrize(
        "paginator",
        [
            {"type": "page_number", "stop_after_empty_page": False, "has_more_path": "more"},
            {"type": "cursor", "cursor_path": "nxt"},
        ],
    )
    def test_pages_with_no_rows_end_the_pull_only_past_the_most_in_a_row(self, paginator):
        self.monkeypatch().setattr(rest_api, "EMPTY_PAGES_MAX", 2)
        gap = [page(rows(1), more=True, nxt="b"), page([], more=True, nxt="c"), page([], more=True, nxt="d")]
        two_gaps = [*gap, page(rows(2), more=True, nxt="e"), page([], more=True, nxt="f"), page([], more=True, nxt="g"), page(rows(3), more=False)]
        self.assertEqual(self.pull(self.settings(self.pages(*two_gaps), paginator)), rows(1, 2, 3))
        mock = self.pages(*gap, page([], more=True, nxt="e"), page(rows(2), more=False))
        code, message = self.code_of(self.settings(mock, paginator))
        self.assertEqual(code, "source-error", message)
        self.assertIn("paginator reads 3 pages in a row with no rows", message)
        self.assertEqual(len(mock.lines), 4)

    @parametrize("paginator", [{}, {"maximum_offset": 4}])
    def test_an_empty_offset_page_below_total_fails_naming_the_stop_to_turn_off(self, paginator):
        mock = self.offset_api(6, hidden={2, 3})
        code, message = self.code_of(self.settings(mock, {"type": "offset", "limit": 2, "total_path": "total", **paginator}))
        self.assertEqual(code, "source-error", message)
        self.assertTrue(message.endswith(f"stops here: {PAST_EMPTY}"), message)

    @parametrize(
        "paginator, found",
        [
            ({"stop_after_empty_page": False}, rows(0, 1, 4, 5)),
            ({"stop_after_empty_page": False, "maximum_offset": 4}, rows(0, 1)),
            ({"offset": 2, "maximum_offset": 2}, []),
        ],
    )
    def test_an_empty_offset_page_passes_with_the_stop_off_or_at_the_authors_maximum(self, paginator, found):
        mock = self.offset_api(6, hidden={2, 3})
        self.assertEqual(self.pull(self.settings(mock, {"type": "offset", "limit": 2, "total_path": "total", **paginator})), found)

    @parametrize("base_page", [0, 1])
    def test_page_numbers_total_counts_pages_and_an_empty_page_before_the_last_fails_naming_that_unit(self, base_page):
        paginator = {"type": "page_number", "total_path": "total", "base_page": base_page}
        for total in (3, 30):  # 30 rows, given as pages
            mock = self.pages(page(rows(1), total=total), page([], total=total), page(rows(3), total=total))
            code, message = self.code_of(self.settings(mock, paginator))
            self.assertEqual(code, "source-error", message)
            self.assertIn("total_path says there are more pages", message)
            self.assertTrue(message.endswith(f"stops here: {CHECK_PAGES}{PAST_EMPTY}"), message)
        for stop in (True, False):
            mock = self.pages(page(rows(1), total=2), page([], total=2))
            code, message = self.code_of(self.settings(mock, {**paginator, "stop_after_empty_page": stop}))
            self.assertEqual(code, "source-error", message)
            self.assertIn("total_path says there are more pages (2 in all, after 1 rows)", message)
            self.assertTrue(message.endswith(f"stops here: {CHECK_PAGES}run again, or leave paginator.total_path out if the API counts one page too many: a pull that ends early may then show nothing"), message)
            for total in (0, 1):  # an empty range
                self.assertEqual(self.pull(self.settings(self.pages(page([], total=total)), {**paginator, "stop_after_empty_page": stop})), [])

    @parametrize("paginator, unit", [({"type": "offset", "limit": 2}, "rows"), ({"type": "page_number"}, "pages")])
    def test_a_has_more_that_reads_false_below_the_total_fails_naming_both(self, paginator, unit):
        total = 10 if unit == "rows" else 5
        mock = self.pages(page(rows(1, 2), total=total, more=True), page(rows(3, 4), total=total, more=False))
        code, cause = self.cause_of(self.settings(mock, {**paginator, "total_path": "total", "has_more_path": "more"}))
        self.assertEqual(code, "source-error", cause)
        self.assertIn(f"total_path says there are more {unit} ({total} in all, after 4 rows)", str(cause))
        self.assertIn("leave out paginator.has_more_path, which reads false there, if that is wrong, or leave paginator.total_path out", cause.fix)
        self.assertEqual(cause.fix.startswith(CHECK_PAGES), unit == "pages", cause.fix)

    @parametrize("limit, total", [(5, 9), (1, 3)])
    def test_an_api_that_counts_from_1_and_reads_0_as_1_fails_naming_the_offset_to_set(self, limit, total):
        def respond(query, headers, mock):
            at = max(int(query["offset"]), 1)
            return page(rows(*range(at, min(at + limit, total + 1))), total=total)

        settings = {"type": "offset", "limit": limit, "total_path": "total"}
        code, cause = self.cause_of(self.settings(self.mock(respond), settings))
        self.assertEqual(code, "source-error", cause)
        self.assertIn("set paginator.offset: 1", cause.fix)
        self.assertEqual(self.pull(self.settings(self.mock(respond), {**settings, "offset": 1})), rows(*range(1, total + 1)))

    @parametrize("first", [0, 1])
    def test_offset_reads_the_last_row_whether_the_api_counts_from_0_or_1(self, first):
        for total, limit in ((5, 2), (8, 4), (9, 4), (11, 4), (3, 1), (1, 4), (4, 4)):
            with self.subTest(total=total, limit=limit):
                mock = self.offset_api(total, first=first)
                self.assertEqual(self.pull(self.settings(mock, {"type": "offset", "limit": limit, "offset": first, "total_path": "total"})), rows(*range(total)))
                self.assertEqual(len(mock.lines), -(-total // limit))

    def test_an_offset_past_1_skips_that_many_rows_and_reads_to_the_total(self):
        mock = self.offset_api(6)
        self.assertEqual(self.pull(self.settings(mock, {"type": "offset", "limit": 2, "offset": 2, "total_path": "total"})), rows(2, 3, 4, 5))
        self.assertEqual(len(mock.lines), 2)

    @parametrize("total", [3, 5])
    def test_an_api_that_counts_from_1_and_caps_a_page_fails_naming_the_limit_to_set(self, total):
        mock = self.offset_api(total, cap=2, first=1)
        code, message = self.code_of(self.settings(mock, {"type": "offset", "limit": 5, "offset": 1, "total_path": "total"}))
        self.assertEqual(code, "source-error", message)
        self.assertIn("the API returned 2 rows for limit=5; set paginator.limit to 2", message)

    @parametrize("paginator", [{"type": "offset", "limit": 5}, {"type": "page_number"}])
    @parametrize("last", [page([], total=None), page([]), (200, {}, b"{}"), (204, {}, b"")])
    def test_an_empty_page_with_no_total_is_held_to_the_newest_total_the_api_sent(self, paginator, last):
        for answers, total, read in (
            ([page(rows(1, 2, 3, 4, 5), total=12), last], 12, 5),
            ([page(rows(1, 2, 3, 4, 5), total=10), page(rows(6, 7, 8, 9, 10), total=12), last], 12, 10),
        ):
            with self.subTest(total=total, read=read):
                mock = self.pages(*answers)
                code, message = self.code_of(self.settings(mock, {**paginator, "total_path": "total"}, missing_is_empty=True))
                self.assertEqual(code, "source-error", message)
                self.assertIn("total_path says there are more", message)
                self.assertIn(f"({total} in all, after {read} rows)", message)
                self.assertIn("run again", message)
                self.assertNotIn("stop_after_empty_page", message)  # off, the page would fail for the total it lacks
                self.assertEqual(CHECK_PAGES in message, paginator["type"] == "page_number", message)

    @parametrize(
        "paginator, answers",
        [
            ({"type": "offset", "limit": 2}, [page(rows(1, 2), total=0)]),
            ({"type": "offset", "limit": 2}, [page(rows(1, 2), total=1)]),
            ({"type": "offset", "limit": 2, "offset": 1}, [page(rows(1, 2), total=1)]),
            ({"type": "offset", "limit": 2}, [page(rows(1, 2), total=5), page(rows(3, 4), total=5), page(rows(5, 6), total=5)]),  # 10 rows, counted as pages
            ({"type": "page_number", "base_page": 1}, [page(rows(1), total=0)]),
        ],
    )
    def test_a_total_below_what_is_already_read_fails(self, paginator, answers):
        mock = self.pages(*answers)
        code, cause = self.cause_of(self.settings(mock, {**paginator, "total_path": "total"}))
        self.assertEqual(code, "source-error", cause)
        self.assertIn("so it probably points at the wrong field", str(cause))
        self.assertIn(f"the count of all the range's {'rows' if paginator['type'] == 'offset' else 'pages'}, or run again", cause.fix)
        self.assertEqual(len(mock.lines), len(answers))

    # --- rows that move while they are paged

    @parametrize("paginator", [{"type": "offset", "limit": 1}, {"type": "page_number"}])
    def test_a_total_that_falls_during_a_pull_fails_and_one_that_rises_does_not(self, paginator):
        settings = {**paginator, "total_path": "total"}
        for last in (page(rows(3), total=2), page(rows(3), total="2"), page([], total=2)):
            mock = self.pages(page(rows(1), total=3), page(rows(2), total=3), last)
            code, message = self.code_of(self.settings(mock, settings))
            self.assertEqual(code, "source-error", message)
            self.assertIn("total_path fell from 3 to 2", message)
        mock = self.pages(page(rows(1), total=2), page(rows(2), total=3), page(rows(3), total=3))
        self.assertEqual(self.pull(self.settings(mock, settings)), rows(1, 2, 3))
        mock = self.pages(page(rows(1), total=3), page(rows(2), total=4), page(rows(3), total=3))
        self.assertIn("total_path fell from 4 to 3", self.code_of(self.settings(mock, settings))[1])
        mock = self.pages(page(rows(1), n=3), page(rows(2), n=2))  # a total it was not told of
        self.assertEqual(self.pull(self.settings(mock, paginator)), rows(1, 2))

    def test_a_page_number_total_that_falls_on_an_empty_page_may_count_rows_and_says_so(self):
        for answers, counts_rows in (([page(rows(1), total=10), page([], total=0)], True), ([page(rows(1), total=10), page(rows(2), total=9)], False)):
            mock = self.pages(*answers)
            code, cause = self.cause_of(self.settings(mock, {"type": "page_number", "total_path": "total"}))
            self.assertEqual(code, "source-error", cause)
            self.assertIn("total_path fell from 10 to ", str(cause))
            self.assertEqual("a count of pages, not of rows" in cause.fix, counts_rows, cause.fix)

    def test_totals_are_compared_within_one_range_only(self):
        mock = self.pages(page(rows(1), total=1), page([], total=0))
        settings = self.settings(mock, {"type": "offset", "limit": 1, "total_path": "total"})
        self.assertEqual((self.pull(settings), self.pull(settings)), (rows(1), []))

    @parametrize("paginator", [{"type": "offset", "limit": 2}, {"type": "page_number"}])
    def test_a_total_is_a_whole_number_or_its_digits_on_every_page(self, paginator):
        for total in ("2", "2.0", "2e0", '"2"', '"02"'):
            body = f'{{"items": [{{"id": 1}}, {{"id": 2}}], "total": {total}}}'.encode()
            stop = {"offset": [], "page_number": [(200, {}, body.replace(b'{"id": 1}, {"id": 2}', b'{"id": 3}'))]}[paginator["type"]]
            with self.subTest(total=total):
                mock = self.pages((200, {}, body), *stop)
                self.assertEqual(self.pull(self.settings(mock, {**paginator, "total_path": "total"})), rows(1, 2, 3) if stop else rows(1, 2))
        for total in ("2.5", '"2.5"', '"2.0"', "2.0000000000000000001", "-1", f"-{'9' * 400}", '"-1"', '"+2"', '" 2 "', '"1_0"', '"\u00b2"', '"\u0662"', '"abc"', '""', "true", "{}", "[2]", "1e400", f'"{"9" * 5000}"'):
            for items in ('[{"id": 1}]', "[]"):
                with self.subTest(total=total[:30], items=items):
                    mock = self.pages((200, {}, f'{{"items": {items}, "total": {total}}}'.encode()))
                    code, message = self.code_of(self.settings(mock, {**paginator, "total_path": "total"}))
                    self.assertEqual(code, "source-error", message)
                    self.assertIn("paginator.total_path finds no number in a page", message)

    @parametrize("paginator", [{"type": "offset", "limit": 1}, "page_number", {"type": "cursor", "stop_after_empty_page": True}])
    def test_has_more_is_read_alike_on_a_page_with_rows_and_an_empty_last_one(self, paginator):
        paginator = {"has_more_path": "more", **({"type": paginator} if isinstance(paginator, str) else paginator)}
        for items in (rows(1), []):
            for more in (False, "false", "No", "f", "0"):
                with self.subTest(items=items, more=more):
                    self.assertEqual(self.pull(self.settings(self.pages(page(items, more=more, cursors={"next": "b"})), paginator)), items)
            for more in (0, 1, 1.0, "", "2", "off", {}, []):
                with self.subTest(items=items, more=more):
                    code, message = self.code_of(self.settings(self.pages(page(items, more=more, cursors={"next": "b"})), paginator))
                    self.assertEqual(code, "source-error", message)
                    self.assertIn("paginator.has_more_path finds no true or false in a page", message)

    @parametrize(
        "paginator, extra, said",
        [
            ({"type": "offset", "limit": 1, "total_path": "total"}, {}, "paginator.total_path finds no number in a page"),
            ({"type": "page_number", "total_path": "total"}, {"total": {"note": "LEAK"}}, "paginator.total_path finds no number in a page"),
            ({"type": "offset", "limit": 1, "total_path": "total"}, {"total": "LEAK"}, "paginator.total_path finds no number in a page"),
            ({"type": "offset", "limit": 1, "total_path": "total", "has_more_path": "more"}, {"total": 3}, "paginator.has_more_path finds no true or false in a page"),
            ({"type": "page_number", "has_more_path": "more"}, {"more": "LEAK"}, "paginator.has_more_path finds no true or false in a page"),
            ({"type": "cursor", "has_more_path": "more"}, {"more": {"note": "LEAK"}}, "paginator.has_more_path finds no true or false in a page"),
        ],
    )
    def test_a_page_without_the_total_or_has_more_the_settings_name_fails_and_none_of_it_is_quoted(self, paginator, extra, said):
        mock = self.pages(page([{"id": 1, "note": "LEAK"}], cursors={"next": "b"}, **extra))
        with self.assertRaises(Exception) as failed:
            self.pull(self.settings(mock, paginator))
        causes = list(dlt_sync_support.causes(failed.exception, context=False))
        self.assertEqual(dlt_sync.child_code(failed.exception), "source-error")
        self.assertIn(said, str(causes[-1]))
        self.assertNotIn("LEAK", " ".join(map(str, causes)))

    def test_a_has_more_that_is_no_boolean_on_the_last_page_is_not_quoted_either(self):
        mock = self.pages(page(rows(1), more=True), page([], more="LEAK"))
        code, message = self.code_of(self.settings(mock, {"type": "page_number", "has_more_path": "more"}))
        self.assertEqual((code, message), ("source-error", "paginator.has_more_path finds no true or false in a page"))

    def test_a_cursor_from_the_last_row_reads_to_the_end(self):
        """An API that takes the last row's id as its cursor sends no next one, so `has_more_path` says where it ends."""
        ids = [1, 2, 3, 4, 5]

        def respond(query, headers, mock):
            after = [i for i in ids if i > int(query.get("starting_after", 0))]
            return 200, {}, json.dumps({"data": rows(*after[:2]), "has_more": len(after) > 2}).encode()

        paginator = {"type": "cursor", "cursor_path": "data[-1].id", "cursor_param": "starting_after", "has_more_path": "has_more"}
        self.assertEqual(self.pull(self.settings(self.mock(respond), paginator, data_selector="data")), rows(*ids))

    # --- a data_selector walks one list, one row per element

    @parametrize(
        "over, named",
        [
            ({"data_selector": "results[*].hits[*]"}, "settings.data_selector"),
            ({"columns": {"id": "a.id", "at": "tags[*]"}}, "settings.columns.at"),
            ({"paginator": {"type": "page_number", "total_path": "a b"}}, "settings.paginator.total_path"),
            ({"method": "POST", "paginator": {"type": "cursor", "cursor_body_path": "$.after"}}, "settings.paginator.cursor_body_path"),
        ],
    )
    def test_a_path_the_manifest_does_not_take_is_refused_by_its_settings_name(self, over, named):
        self.monkeypatch().setattr(dlt_sync, "load_builtin", lambda path: rest_api)
        settings = {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}, **over}
        with self.assertRaises(dlt_sync.Refusal) as refused:
            self.open_case({"settings": settings, "columns": {"id": "number", "at": "string"}})
        self.assertEqual(str(refused.exception), f"{named} is malformed")

    @parametrize("paginator", ["page_number", {"type": "offset", "limit": 2}])
    def test_a_key_after_the_list_pages_to_the_end(self, paginator):
        edges = [{"node": row} for row in rows(1, 2, 3, 4, 5)]

        def respond(query, headers, mock):
            at = int(query["offset"]) if "offset" in query else 2 * int(query["page"])
            return 200, {}, json.dumps({"data": {"edges": edges[at : at + 2]}}).encode()

        settings = self.settings(self.mock(respond), paginator, data_selector="data.edges[*].node")
        self.assertEqual(self.pull(settings), rows(1, 2, 3, 4, 5))

    @parametrize(
        "selector, body",
        [
            ("data.edges[*].node", {"data": {"edges": [{"node": {"id": 1}}, {}]}}),  # an element without the key would be dropped
            ("data.edges[*].node", {"data": {"edges": [{}]}}),
            ("orders[*].lines", {"orders": [{"lines": [{"id": 1}, {"id": 2}]}]}),  # dlt would take the lone list for the page
            ("orders[*].lines", {"orders": [{"lines": [{"id": 1}]}, {"lines": [{"id": 2}]}]}),
            ("items[*]", {"items": {"id": {"id": 1}}}),
        ],
    )
    def test_a_page_without_one_row_in_each_element_of_the_list_fails(self, selector, body):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        for missing_is_empty in (False, True):
            with self.subTest(missing_is_empty=missing_is_empty):
                mock.lines.clear()
                code, message = self.code_of(self.settings(mock, data_selector=selector, missing_is_empty=missing_is_empty))
                self.assertEqual(code, "source-error", message)
                self.assertTrue(message.startswith("data_selector does not find one row in each element of a list"), message)

    def test_the_authors_maximum_may_stop_a_pull_the_source_has_more_of(self):
        for paginator in ({"type": "page_number", "maximum_page": 2}, {"type": "offset", "limit": 1, "maximum_offset": 2}):
            with self.subTest(paginator["type"]):
                mock = self.pages(page(rows(1), more=True), page(rows(2), more=True), page(rows(3), more=False))
                self.assertEqual(self.pull(self.settings(mock, {**paginator, "has_more_path": "more"})), rows(1, 2))

    @parametrize(
        "paginator, answers",
        [
            ("cursor", [page(rows(1), cursors={"next": "b"}), page([], cursors={"next": "b"})]),
            ("header_cursor", [(200, {"next": "b"}, b'{"items": [{"id": 1}]}'), (200, {"next": "b"}, b'{"items": []}')]),
            ("json_link", [page(rows(1), next="/data?at=1"), page([], next="/data?at=1")]),
            ("json_link", [page(rows(1), next="/data?at=1"), page([], next="/data")]),
        ],
    )
    def test_an_empty_page_that_asks_for_a_request_already_sent_ends_the_pull(self, paginator, answers):
        mock = self.pages(*answers)
        self.assertEqual(self.pull(self.settings(mock, paginator)), rows(1))
        self.assertEqual(len(mock.lines), 2)

    def test_a_loop_back_to_the_first_request_fails(self):
        mock = self.pages(page(rows(1), next="/data?at=1"), page(rows(2), next="/data"))
        code, message = self.code_of(self.settings(mock, "json_link"))
        self.assertEqual(code, "source-error", message)
        self.assertIn("repeats", message)
        self.assertEqual(len(mock.lines), 2)

    @parametrize(
        "paginator",
        [
            {"type": "offset", "limit": 0},
            {"type": "offset", "limit": 1, "offset": -1},
            {"type": "offset", "limit": 1, "maximum_offset": 0},
            {"type": "page_number", "base_page": -1},
            {"type": "page_number", "base_page": 0, "page": -1},
            {"type": "page_number", "maximum_page": 0},
        ],
    )
    def test_a_count_below_its_minimum_is_refused_by_the_manifest_alone(self, paginator):
        settings = {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": paginator}
        with self.assertRaises(dlt_sync.Refusal):
            dlt_sync.check_manifest(rest_api.MANIFEST, settings, {})
        self.accepted({**settings, "paginator": {"type": "offset", "limit": 1, "offset": 0, "maximum_offset": 1}})
        self.accepted({**settings, "paginator": {"type": "page_number", "base_page": 0, "page": 0, "maximum_page": 1}})

    def test_page_and_offset_go_in_the_body_of_a_post(self):
        for paginator, bodies in (
            ({"type": "page_number", "page_body_path": "at.page"}, [{"q": 1, "at": {"page": 0}}, {"q": 1, "at": {"page": 1}}]),
            ({"type": "offset", "limit": 2, "offset_body_path": "at.offset", "limit_body_path": "at.limit"}, [{"q": 1, "at": {"offset": 0, "limit": 2}}, {"q": 1, "at": {"offset": 2, "limit": 2}}]),
        ):
            with self.subTest(paginator["type"]):
                mock = self.pages(page(rows(1)))
                self.pull(self.settings(mock, paginator, method="POST", json={"q": 1}))
                self.assertEqual([json.loads(body) for body in mock.bodies], bodies)
                self.assertEqual(mock.lines, ["POST /data", "POST /data"])

    def test_cursor_follows_the_cursor_until_there_is_none(self):
        for last in (None, "", 0, False):
            with self.subTest(last=last):
                mock = self.pages(page(rows(1), cursors={"next": "b"}), page([], cursors={"next": "c"}), page(rows(3), cursors={"next": last}))
                self.assertEqual(self.pull(self.settings(mock, "cursor")), rows(1, 3))  # an empty page does not stop it
                self.assertEqual(mock.lines, ["GET /data", "GET /data?cursor=b", "GET /data?cursor=c"])

    def test_cursor_takes_each_of_dlts_options(self):
        for options, lines in (
            ({"cursor_path": "after", "cursor_param": "at"}, ["GET /data", "GET /data?at=b", "GET /data?at=c"]),
            ({"cursor_path": "after", "has_more_path": "more"}, ["GET /data", "GET /data?cursor=b"]),
            ({"cursor_path": "after", "stop_after_empty_page": True}, ["GET /data", "GET /data?cursor=b"]),
        ):
            with self.subTest(options):
                second = rows(2) if "stop_after_empty_page" not in options else []
                mock = self.pages(page(rows(1), after="b", more=True), page(second, after="c", more=False), page([]))
                self.pull(self.settings(mock, {"type": "cursor", **options}))
                self.assertEqual(mock.lines, lines)

    def test_header_cursor_and_its_options(self):
        for options, header, lines in (
            ({}, "next", ["GET /data", "GET /data?cursor=b"]),
            ({"cursor_key": "X-After", "cursor_param": "at"}, "X-After", ["GET /data", "GET /data?at=b"]),
        ):
            for last in (None, ""):
                with self.subTest(options, last=last):
                    mock = self.pages((200, {header: "b"}, b'{"items": [{"id": 1}]}'), (200, {} if last is None else {header: last}, b'{"items": [{"id": 2}]}'))
                    self.assertEqual(self.pull(self.settings(mock, {"type": "header_cursor", **options})), rows(1, 2))
                    self.assertEqual(mock.lines, lines)

    def test_header_link_follows_the_named_relation(self):
        for options, rel in (({}, "next"), ({"links_next_key": "more"}, "more")):
            with self.subTest(options):
                def respond(query, headers, mock):
                    at = int(query.get("at", 0))
                    link = f"{mock.base}/data?at={at + 1}" if at == 0 else "data?at=2"
                    return 200, {"Link": f'<{link}>; rel="{rel}"'} if at < 2 else {}, json.dumps({"items": rows(at)}).encode()

                mock = self.mock(respond)
                self.assertEqual(self.pull(self.settings(mock, {"type": "header_link", **options}, params={"q": "1"})), rows(0, 1, 2))
                self.assertEqual(mock.lines, ["GET /data?q=1", "GET /data?at=1", "GET /data?at=2"])  # a next link is the whole request

    def test_json_link_follows_the_url_in_the_body(self):
        for options, key, last in (({}, "next", None), ({"next_url_path": "links.after"}, "links.after", ""), ({}, "next", False)):
            with self.subTest(options, last=last):
                def body(items, link):
                    return 200, {}, json.dumps({"items": items, **({"next": link} if key == "next" else {"links": {"after": link}})}).encode()

                mock = self.pages(body(rows(1), "/data?at=1"), body(rows(2), last))
                self.assertEqual(self.pull(self.settings(mock, {"type": "json_link", **options})), rows(1, 2))
                self.assertEqual(mock.lines, ["GET /data", "GET /data?at=1"])

    @parametrize(
        "paginator, answer, requests",
        [
            ("cursor", lambda n: page(rows(n), cursors={"next": "same"}), 2),
            ({"type": "cursor", "cursor_body_path": "after"}, lambda n: page(rows(n), cursors={"next": "same"}), 2),
            ("cursor", lambda n: page(rows(n), cursors={"next": "ab"[n % 2]}), 3),
            ("header_cursor", lambda n: (200, {"next": "same"}, json.dumps({"items": rows(n)}).encode()), 2),
            ("header_link", lambda n: (200, {"Link": '</data?at=1>; rel="next"'}, json.dumps({"items": rows(n)}).encode()), 2),
            ("json_link", lambda n: page(rows(n), next="/data?at=1"), 2),
            ("page_number", lambda n: page(rows(7)), 2),
            ({"type": "offset", "limit": 1}, lambda n: page(rows(7)), 2),
            ("page_number", lambda n: page(rows(n % 2)), 3),
        ],
    )
    def test_a_next_link_cursor_or_page_that_repeats_fails_instead_of_looping(self, paginator, answer, requests):
        # The mock runs out after 20 pages, so a missing guard ends the test instead of looping it.
        mock = self.mock(lambda query, headers, mock: answer(len(mock.lines)) if len(mock.lines) < 20 else page([], cursors={}))
        over = {"method": "POST"} if isinstance(paginator, dict) and "cursor_body_path" in paginator else {}
        code, message = self.code_of(self.settings(mock, paginator, **over))
        self.assertEqual(code, "source-error", message)
        self.assertIn("repeats", message)
        self.assertEqual(len(mock.lines), requests)

    def test_the_manifest_lists_each_paginators_options_as_dlt_takes_them(self):
        options = rest_api.MANIFEST["settings"]["paginator"]["properties"]
        for kind in options["type"]["enum"]:
            with self.subTest(kind):
                taken = set(inspect.signature(rest_api.PAGINATORS[kind].__init__).parameters) - {"self"}
                stated = {name for name, rule in options.items() if any(kind in case["when"]["type"] for case in rule.get("defaults", ()))}
                self.assertEqual(stated, taken)

    @parametrize("paginator", [{"type": "page_number", "page_param": "_Method"}, {"type": "auto"}, {}])
    def test_a_paginator_the_manifest_does_not_list_is_refused(self, paginator):
        self.refused({"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": paginator, "method": "POST"})

    # --- the page

    @parametrize(
        "selector, body",
        [
            ("items", {"error": "no"}),
            ("items", {"items": None}),
            ("items", [1]),
            ("data.items", {"data": None}),
            ("data.items[*]", {"data": {"items": None}}),
            ("data.items[*]", {"data": {}}),
            ("data.edges[*].node", {"data": {"edges": [{}]}}),
            ("data.edges[*].node", {"errors": ["no"]}),
            ("$", None),
            ("items[0]", {"items": []}),
        ],
    )
    def test_a_page_where_the_selector_finds_nothing_fails_the_range(self, selector, body):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        code, message = self.code_of(self.settings(mock, data_selector=selector))
        self.assertEqual(code, "source-error")
        self.assertIn("data_selector", message)
        self.assertEqual(len(mock.lines), 1, "a refusal is not retried")

    @parametrize(
        "selector, body, found",
        [
            ("items", {"items": []}, []),
            ("$", [], []),
            ("$", {"id": 1}, rows(1)),
            ("data.items[*]", {"data": {"items": []}}, []),
            ("data.edges[*].node", {"data": {"edges": []}}, []),
            ("data.edges[*].node", {"data": {"edges": [{"node": {"id": 1}}]}}, rows(1)),
            ("$[*]", [], []),
            ("[*]", [], []),
        ],
    )
    def test_an_empty_list_passes(self, selector, body, found):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        self.assertEqual(self.pull(self.settings(mock, data_selector=selector)), found)

    @parametrize(
        "selector, body",
        [
            ("items", {}),
            ("data.items", {"data": {}}),
            ("data.items[*]", {"data": {"other": 1}}),
            ("$.items", {"total": 0}),
            ("items", {"items": None}),
            ("items[*]", {"items": None}),
            ("data.edges[*].node", {"data": {"edges": None}}),
            ("results[0].hits", {"results": [{"hits": None}]}),
            ("$", None),
            ("$[*]", None),
        ],
    )
    def test_missing_is_empty_passes_a_page_that_leaves_out_the_list_or_holds_null_for_it(self, selector, body):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        settings = self.settings(mock, data_selector=selector)
        self.assertEqual(self.pull({**settings, "missing_is_empty": True}), [])
        with self.assertRaises(Exception) as failed:
            self.pull({**settings, "base_url": self.pages((200, {}, json.dumps(body).encode())).base})
        *_, cause = dlt_sync_support.causes(failed.exception, context=False)
        self.assertIn("missing_is_empty", cause.fix)

    @parametrize("paginator", ["single_page", "page_number", "cursor", "json_link", "header_link", {"type": "offset", "limit": 1, "total_path": "total"}, {"type": "cursor", "has_more_path": "more"}])
    def test_missing_is_empty_reads_a_204_as_an_empty_page(self, paginator):
        for selector in ("items", "data.items[*]", "$", "$[*]", "results[0].hits"):
            with self.subTest(selector):
                mock = self.pages((204, {}, b""))
                self.assertEqual(self.pull(self.settings(mock, paginator, data_selector=selector, missing_is_empty=True)), [])
                self.assertEqual(len(mock.lines), 1)

    def test_a_204_after_a_page_ends_a_cursor_with_no_has_more_path_and_fails_a_count_told_to_go_past_empty_pages(self):
        answers = [page(rows(1), more=True, cursors={"next": "b"}), (204, {}, b"")]
        self.assertEqual(self.pull(self.settings(self.pages(*answers), "cursor", missing_is_empty=True)), rows(1))
        code, message = self.code_of(self.settings(self.pages(*answers), {"type": "page_number", "has_more_path": "more", "stop_after_empty_page": False}, missing_is_empty=True))
        self.assertEqual(code, "source-error", message)
        self.assertIn("paginator.has_more_path finds no true or false in a page", message)

    @parametrize(
        "selector, body",
        [
            ("data.items", {}),
            ("data.items", {"data": None}),
            ("data.items", {"data": []}),
            ("data.edges[*].node", {"data": {}}),
            ("items", None),
            ("items[*]", {"items": [None]}),
            ("data.edges[*].node", {"data": {"edges": [{"node": None}]}}),
            ("data[*].items", {"data": [{}, 5]}),
        ],
    )
    def test_missing_is_empty_still_fails_a_null_row_or_a_page_without_the_parent(self, selector, body):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        with self.assertRaises(Exception) as failed:
            self.pull(self.settings(mock, data_selector=selector, missing_is_empty=True))
        *_, cause = dlt_sync_support.causes(failed.exception, context=False)
        self.assertEqual(dlt_sync.child_code(failed.exception), "source-error")
        self.assertNotIn("missing_is_empty", cause.fix)

    def test_an_answer_that_is_not_json_or_not_a_page_fails(self):
        for status, body, said in ((200, b"<html>", "not UTF-8 JSON"), (204, b"", "answered 204, which holds no page"), (300, b'{"items": [{"id": 1}]}', "not a page"), (302, b'{"items": []}', "not a page")):
            with self.subTest(status=status):
                mock = self.pages((status, {}, body))
                code, message = self.code_of(self.settings(mock))
                self.assertEqual(code, "source-error")
                self.assertIn(said, message)
                self.assertEqual(len(mock.lines), 1)

    def test_a_body_is_read_as_utf_8_json_whatever_its_content_type_says(self):
        said = {"Content-Type": "application/json; charset=latin-1"}
        for body in ('{"items": [{"note": "caf\u00e9"}]}'.encode(), b"\xef\xbb\xbf" + '{"items": [{"note": "caf\u00e9"}]}'.encode()):
            mock = self.pages((200, said, body))
            self.assertEqual(self.pull(self.settings(mock), columns={"note": "string"}), [{"note": "caf\u00e9"}])

    @parametrize("body", ['{"items": [{"id": 1, "note": "caf\u00e9"}]}'.encode("latin-1"), b'{"items": [{"id": NaN}]}', b'{"items": [{"id": Infinity}]}', b'{"items": [], "total": -Infinity}', '{"items": []}'.encode("utf-16")])
    def test_a_bad_byte_or_a_number_json_does_not_have_fails(self, body):
        mock = self.pages((200, {"Content-Type": "application/json; charset=latin-1"}, body))
        code, message = self.code_of(self.settings(mock))
        self.assertEqual(code, "source-error", message)
        self.assertIn("not UTF-8 JSON", message)

    @parametrize("encoding", [None, "gzip"])
    def test_a_page_over_the_cap_once_decoded_fails_without_being_inflated_whole(self, encoding):
        self.monkeypatch().setattr(rest_api, "PAGE_MAX_BYTES", 1 << 20, raising=False)
        body = b'{"items": [], "pad": "' + b"0" * (64 << 20) + b'"}'
        headers, sent = ({}, body) if encoding is None else ({"Content-Encoding": "gzip"}, gzip.compress(body, 1))
        del body
        mock = self.pages((200, headers, sent))
        tracemalloc.start()
        self.addCleanup(tracemalloc.stop)
        code, message = self.code_of(self.settings(mock))
        self.assertEqual(code, "stream-too-large", message)
        self.assertLess(tracemalloc.get_traced_memory()[1], 24 << 20)

    def test_a_page_of_exactly_the_cap_is_read_and_one_byte_more_is_refused_and_closed(self):
        body = b'{"items": [{"id": 1}]}'
        closed = []
        close = requests.Response.close
        self.monkeypatch().setattr(requests.Response, "close", lambda response: (closed.append(response.status_code), close(response))[1])
        self.monkeypatch().setattr(rest_api, "PAGE_MAX_BYTES", len(body))
        self.assertEqual(self.pull(self.settings(self.pages((200, {}, body)))), rows(1))
        self.monkeypatch().setattr(rest_api, "PAGE_MAX_BYTES", len(body) - 1)
        closed.clear()
        self.assertEqual(self.code_of(self.settings(self.pages((200, {}, body))))[0], "stream-too-large")
        self.assertEqual(closed, [200])

    def test_a_gzip_page_under_the_cap_is_read(self):
        mock = self.pages((200, {"Content-Encoding": "gzip"}, gzip.compress(b'{"items": [{"id": 1}]}')))
        self.assertEqual(self.pull(self.settings(mock)), rows(1))

    def test_a_gzip_page_that_ends_early_is_no_page(self):
        body = gzip.compress(b'{"items": [{"id": 1}]}')  # less its last 8 bytes, which only close the stream, it still parses
        cut, whole = ((200, {"Content-Encoding": "gzip"}, sent) for sent in (body[:-8], body))
        mock = self.pages(cut, whole)
        self.assertEqual(self.pull(self.settings(mock)), rows(1))  # asked for again, as any body cut short is
        self.assertEqual(len(mock.lines), 2)

    @parametrize("status", [301, 302, 303])
    def test_a_post_redirected_so_that_its_body_is_dropped_fails(self, status):
        mock = self.pages((status, {"Location": "/there"}, b""), page(rows(1)))
        code, message = self.code_of(self.settings(mock, method="POST", json={"q": 1}))
        self.assertEqual(code, "source-inaccessible", message)
        self.assertEqual(len(mock.lines), 1)

    @parametrize("status", [307, 308])
    def test_a_post_redirected_with_its_body_is_followed(self, status):
        mock = self.pages((status, {"Location": "/there"}, b""), page(rows(1)))
        self.assertEqual(self.pull(self.settings(mock, method="POST", json={"q": 1})), rows(1))
        self.assertEqual(mock.lines, ["POST /data", "POST /there"])
        self.assertEqual(mock.bodies[0], mock.bodies[1])

    def test_a_redirect_on_base_urls_own_host_is_followed_and_one_off_it_is_refused(self):
        mock = self.pages((302, {"Location": "/there"}, b"no"), page(rows(1)))
        self.assertEqual(self.pull(self.settings(mock)), rows(1))
        self.assertEqual(mock.lines, ["GET /data", "GET /there"])
        mock = self.pages((302, {"Location": "https://elsewhere.example.com/x"}, b""))
        self.assertEqual(self.code_of(self.settings(mock))[0], "credential-host-refused")

    @parametrize(
        "status, headers, code",
        [
            (401, {}, "credential-rejected"),
            (403, {}, "source-inaccessible"),
            (404, {}, "source-inaccessible"),
            (403, {"X-RateLimit-Remaining": "0"}, "source-error"),
            (400, {}, "source-error"),
        ],
    )
    def test_a_failed_status_has_its_code_and_is_asked_once(self, status, headers, code):
        mock = self.pages((status, headers, b'{"items": []}'))
        self.assertEqual(self.code_of(self.settings(mock))[0], code)
        self.assertEqual(len(mock.lines), 1)

    def test_a_429_is_retried_by_dlts_client_and_then_read(self):
        mock = self.pages((429, {"Retry-After": "1"}, b""), page(rows(1)))
        self.assertEqual(self.pull(self.settings(mock)), rows(1))
        self.assertEqual(len(mock.lines), 2)

    # --- the request

    def test_the_path_is_joined_to_base_url_and_method_and_params_and_headers_are_sent(self):
        for base, path, target in (("", "data", "/data"), ("/api/", "/v2/data", "/api/v2/data"), ("/api", "data/", "/api/data/"), ("", "/", "/")):
            with self.subTest(base=base, path=path):
                mock = self.pages(page([]))
                self.pull(self.settings(mock, base_url=mock.base + base, path=path))
                self.assertEqual(mock.lines, [f"GET {target}"])
        mock = self.pages(page([]))
        self.pull(self.settings(mock, method="POST", params={"status": "open now"}, headers={"X-Version": "2"}))
        self.assertEqual(mock.lines, ["POST /data?status=open+now"])
        self.assertEqual(mock.headers[0]["X-Version"], "2")
        self.assertEqual(mock.bodies, [b""])

    def test_braces_are_sent_as_written_byte_for_byte(self):
        query = 'query { a(f: {g: "{incremental.start_value}"}) { {{b}} } {c} } {'
        mock = self.pages(page([]))
        self.pull(
            self.settings(mock, method="POST", json={"query": query, "{k}": ["{{v}}", "}"], "n": 1, "f": 1.5, "t": True}, params={"q{": "{a}"}, headers={"X-Q": "{{h}}"}, cursor="updated_at"),
            window=(None, HIGH),
        )
        self.assertEqual(
            json.loads(mock.bodies[0]),
            {"query": query.replace(START, "1970-01-01T00:00:00Z"), "{k}": ["{{v}}", "}"], "n": 1, "f": 1.5, "t": True},
        )
        self.assertEqual(query_of(mock.lines[0]), {"q{": "{a}"})
        self.assertEqual(mock.headers[0]["X-Q"], "{{h}}")

    @parametrize(
        "cursor_format, column, window, start, end",
        [
            (None, "timestamptz", (LOW, HIGH), "2000-01-01T12:29:59Z", "2000-02-01T06:00:00Z"),
            (None, "timestamp", (LOW, HIGH), "1999-12-31T12:29:59", "2000-02-02T06:00:00"),
            ("unix", "timestamp", (LOW, HIGH), 946643399, 949471200),
            ("unix_ms", "timestamp", (LOW, HIGH), 946643399999, 949471200000),
            (None, "date", (date(2000, 1, 1), date(2000, 2, 2)), "1999-12-30", "2000-02-03"),
            (None, "number", (946729800, 949384800), 946729799, 949384800),
            ("date", "timestamptz", (LOW, HIGH), "1999-12-30", "2000-02-03"),
            ("date", "timestamptz", (LOW, datetime(2000, 2, 1, tzinfo=UTC)), "1999-12-30", "2000-02-02"),
            ("date", "timestamp", (LOW, HIGH), "1999-12-30", "2000-02-03"),
            ("date", "date", (date(2000, 1, 1), date(2000, 2, 2)), "1999-12-30", "2000-02-03"),
            ("date", "number", (946729800, 949384800), "1999-12-30", "2000-02-03"),
            ("rfc3339", "date", (date(2000, 1, 1), date(2000, 2, 2)), "1999-12-30T23:59:59Z", "2000-02-03T00:00:00Z"),
            ("unix", "date", (date(2000, 1, 1), date(2000, 2, 2)), 946598399, 949536000),
            ("unix_ms", "date", (date(2000, 1, 1), date(2000, 2, 2)), 946598399999, 949536000000),
            ("rfc3339", "number", (946729800, 949384800), "2000-01-01T12:29:59Z", "2000-02-01T06:00:00Z"),
            ("unix", "timestamptz", (LOW, HIGH), 946729799, 949384800),
            ("unix_ms", "timestamptz", (LOW, HIGH), 946729799999, 949384800000),
            ("unix_ms", "number", (946729800, 949384800), 946729799999, 949384800000),
        ],
    )
    def test_each_bound_is_sent_in_cursor_format_with_the_start_one_unit_early_wherever_the_request_takes_it(self, cursor_format, column, window, start, end):
        mock = self.pages(page([]))
        settings = self.settings(
            mock,
            method="POST",
            cursor="at",
            cursor_param="since",
            cursor_end_param="until",
            params={"filter": f"{START}..{END}"},
            headers={"X-Since": START},
            json={"since": START, "until": END, "text": f"at>{START}"},
            **({} if cursor_format is None else {"cursor_format": cursor_format}),
        )
        self.pull(settings, columns={"at": column}, window=window)
        self.assertEqual(query_of(mock.lines[0]), {"filter": f"{start}..{end}", "since": str(start), "until": str(end)})
        self.assertEqual(mock.headers[0]["X-Since"], str(start))
        self.assertEqual(json.loads(mock.bodies[0]), {"since": start, "until": end, "text": f"at>{start}"})

    def test_with_no_boundary_the_start_parameter_is_not_sent_and_a_placeholder_start_is_1970(self):
        for cursor_format, start in ((None, "1970-01-01T00:00:00Z"), ("date", "1970-01-01"), ("unix_ms", 0)):
            with self.subTest(cursor_format):
                mock = self.pages(page([]))
                settings = self.settings(mock, method="POST", cursor="updated_at", cursor_param="since", cursor_end_param="until", json={"since": START, "until": END})
                self.pull({**settings, **({"cursor_format": cursor_format} if cursor_format else {})}, window=(None, HIGH), send_end=False)
                self.assertEqual(query_of(mock.lines[0]), {})
                self.assertEqual(json.loads(mock.bodies[0])["since"], start)
                self.assertIn("until", json.loads(mock.bodies[0]), "a bound written inside a request is filled in")

    def test_a_z_written_after_a_placeholder_is_sent(self):
        mock = self.pages(page([]))
        settings = self.settings(mock, cursor="at", params={"filter": f"{START}Z..{END}Z"})
        self.pull(settings, columns={"at": "timestamp"}, window=(LOW, HIGH))
        self.assertEqual(query_of(mock.lines[0]), {"filter": "1999-12-31T12:29:59Z..2000-02-02T06:00:00Z"})

    # --- the plan

    def test_the_shared_cases_are_accepted_or_refused_by_the_setting_at_fault(self):
        self.monkeypatch().setattr(dlt_sync, "load_builtin", lambda path: rest_api)
        self.monkeypatch().setattr(rest_api, "rest_api_resources", lambda config: ([],))  # so a case that is valid asks no server
        for case in RULES:
            with self.subTest(case["name"]):
                if case.get("valid"):
                    self.open_case(case)
                    continue
                with self.assertRaises(dlt_sync.Refusal) as refused:
                    self.open_case(case)
                self.assertTrue(str(refused.exception).removeprefix("settings.").startswith(case["refused"]), str(refused.exception))

    def test_the_fix_for_a_start_past_the_first_page_names_the_setting_to_change(self):
        for paginator, fix in (
            ({"type": "page_number", "base_page": 0, "page": 1}, "set paginator.base_page to the API's first number, or leave cursor out"),
            ({"type": "offset", "limit": 2, "offset": 2}, "remove it, or leave cursor out"),
        ):
            with self.subTest(paginator["type"]), self.assertRaises(dlt_sync.Refusal) as refused:
                rest_api.plan({"cursor": "at", "primary_key": ["id"], "cursor_param": "since", "paginator": paginator})
            self.assertEqual(refused.exception.fix, fix)

    def open_case(self, case) -> None:
        """A case as the child runs it: the run's input, the source's plan, and the pull up to its first request."""
        auth, credential, secrets = case.get("auth"), {}, {}
        if auth:
            secrets = {name: "DLT_SECRET_0" for name in dlt_sync.AUTH_SECRETS[auth["type"]]}
            credential = {"credential": {"hosts": ["api.example.com"], "auth": auth}}
        stream = {"name": "rows", "type": [{"name": n, "type": t} for n, t in case["columns"].items()], "cursorType": None, "boundary": None}
        raw = {"protocol": dlt_sync.CHILD_PROTOCOL, "runId": "r", "asOf": "2000-03-01T00:00:00Z", "network": "any", "source": "builtin:rest_api", "settings": case["settings"], "secrets": secrets, "staging": {"dir": "/unused", "maxBytes": 1}, "streams": [stream], **credential}
        found = dlt_sync.open_source(dlt_sync.parse_run_input(raw, {"DLT_SECRET_0": TOKEN}), dlt_sync.snake_case())["rows"]
        if isinstance(found, BaseException):
            raise found
        list(found.resource((None, HIGH) if found.spec.cursor else None))

    def test_a_cursor_means_merge_and_a_primary_key_alone_keys_the_replace(self):
        base = {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}}
        for over, plan in (
            ({}, ("replace", (), None, True)),
            ({"primary_key": ["id"]}, ("replace", ("id",), None, True)),
            ({"cursor": "at", "primary_key": ["id", "n"], "cursor_param": "since"}, ("merge", ("id", "n"), "at", False)),
            ({"cursor": "at", "cursor_param": "since", "cursor_end_param": "until"}, ("merge", (), "at", True)),
            ({"cursor": "at", "params": {"f": START}}, ("merge", (), "at", False)),
            ({"cursor": "at", "params": {"f": f"{START} {END}"}}, ("merge", (), "at", True)),
            ({"cursor": "at", "cursor_param": "since", "headers": {"X-U": END}}, ("merge", (), "at", True)),
        ):
            with self.subTest(over):
                found = self.accepted({**base, **over})
                self.assertEqual((found.mode, found.key, found.cursor, found.ends), plan)

    @parametrize(
        "name",
        [
            "Authorization",
            "cookie",
            "HOST",
            "Content-Length",
            "content_length",
            "Transfer-Encoding",
            "Connection",
            "Proxy-Authorization",
            "proxy_x",
            "X-HTTP-Method-Override",
            "x-http-method",
            "X-Method-Override",
            "X_HTTP_Method_Override",
            "Host ",
            " Host",
            "X:Y",
            "",
        ],
    )
    def test_a_header_the_request_is_not_the_tags_to_set_is_refused(self, name):
        self.refused({"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}, "headers": {name: "v"}})

    def test_the_nearest_names_to_a_refused_header_or_parameter_are_sent(self):
        mock = self.pages(page([]))
        headers = {"X-Authorization": "a", "Set-Cookie": "b", "X-Host": "c", "Content-Type": "application/json", "Proxy": "d", "X-HTTP-Methods": "e"}
        params = {"method": "1", "_methods": "2", "x_method": "3"}
        self.pull(self.settings(mock, headers=headers, params=params))
        self.assertEqual({name: mock.headers[0][name] for name in headers}, headers)
        self.assertEqual(query_of(mock.lines[0]), params)
        self.refused(self.settings(mock, params={"_method": "DELETE"}))
        self.refused(self.settings(mock, params={"_MeThOd": "DELETE"}))

    @parametrize(
        "auth, secrets, sent",
        [
            ({"type": "bearer"}, {"token": TOKEN}, lambda line, headers: headers["Authorization"] == f"Bearer {TOKEN}"),
            ({"type": "api_key", "name": "X-Api-Key", "location": "header"}, {"apiKey": TOKEN}, lambda line, headers: headers["X-Api-Key"] == TOKEN),
            ({"type": "api_key", "name": "key", "location": "query"}, {"apiKey": TOKEN}, lambda line, headers: query_of(line)["key"] == TOKEN),
            ({"type": "http_basic"}, {"username": "u", "password": "p"}, lambda line, headers: headers["Authorization"] == "Basic dTpw"),
        ],
    )
    def test_each_auth_type_sends_its_secret_beside_the_tags_own(self, auth, secrets, sent):
        mock = self.pages(page([]))
        self.pull(self.settings(mock, params={"other": "1"}, headers={"X-Other": "1"}), auth=auth, secrets=secrets)
        self.assertTrue(sent(mock.lines[0], mock.headers[0]), (mock.lines, mock.headers))

    def test_client_credentials_get_a_token_from_the_access_token_url(self):
        def respond(query, headers, mock):
            if mock.lines[-1].startswith("POST /token"):
                return 200, {}, json.dumps({"access_token": "issued-0123456789", "expires_in": 3600}).encode()
            return page(rows(1))

        mock = self.mock(respond)
        auth = {"type": "oauth2_client_credentials", "accessTokenUrl": f"{mock.base}/token"}
        self.assertEqual(self.pull(self.settings(mock), auth=auth, secrets={"clientId": "c", "clientSecret": "s-0123456789"}), rows(1))
        self.assertEqual(mock.headers[-1]["Authorization"], "Bearer issued-0123456789")

    @parametrize("auth", [None, {"type": "bearer"}])
    def test_a_next_link_to_another_host_is_refused_with_and_without_a_credential(self, auth):
        other = self.pages(page(rows(2)))
        for paginator, answer in (
            ("json_link", page(rows(1), next=f"{other.base}/data")),
            ("header_link", (200, {"Link": f'<{other.base}/data>; rel="next"'}, b'{"items": []}')),
        ):
            with self.subTest(paginator):
                mock = self.pages(answer)
                hosts = [urlsplit(mock.base).netloc, urlsplit(other.base).netloc]  # listed or not, it is off base_url
                code, _ = self.code_of(self.settings(mock, paginator), auth=auth, secrets={"token": TOKEN} if auth else None, hosts=hosts)
                self.assertEqual(code, "credential-host-refused")
                self.assertEqual(other.lines, [])

    # --- the row

    def test_a_column_takes_its_json_path_or_the_field_whose_snake_case_name_matches(self):
        row = {"Id": 1, "updatedAt": "x", "user": {"login": "a"}, "note": "n", "extra": 2, "": 3, " ": 4}
        columns = {"id": "number", "updated_at": "timestamptz", "author": "string", "tags": "json", "absent": "string", "other": "string"}
        mock = self.pages(page([row, {"id": None}]))
        settings = self.settings(mock, columns={"author": "user.login", "tags": "user", "other": "user.name"})
        self.assertEqual(self.pull(settings, columns=columns), [{"id": 1, "updated_at": "x", "author": "a", "tags": {"login": "a"}}, {"id": None}])

    def test_a_columns_path_wins_over_the_field_of_the_columns_name(self):
        mock = self.pages(page([{"at": "field", "nested": {"at": "path"}}]))
        self.assertEqual(self.pull(self.settings(mock, columns={"at": "nested.at"}), columns={"at": "string"}), [{"at": "path"}])

    @parametrize(
        "selector, body, advice",
        [
            ("items", {"items": [None]}, "data_selector"),
            ("items", {"items": [None, {"id": 1}]}, "data_selector"),
            ("items", {"items": [1, 2]}, "data_selector"),
            ("items", {"items": "none"}, "data_selector"),
            ("items", {"items": [[{"id": 1}], [{"id": 2}]]}, "finds a list where a row should be"),
        ],
    )
    def test_a_selected_value_that_is_no_object_is_a_type_mismatch(self, selector, body, advice):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        code, message = self.code_of(self.settings(mock, data_selector=selector))
        self.assertEqual(code, "type-mismatch", message)
        self.assertIn(advice, message)

    def test_a_row_that_holds_no_declared_column_is_a_type_mismatch(self):
        for row in ({"other": 1}, {}):
            with self.subTest(row=row):
                mock = self.pages(page([row]))
                code, message = self.code_of(self.settings(mock))
                self.assertEqual(code, "type-mismatch", message)

    def test_a_preview_gives_every_field_by_its_name_and_each_columns_entry_by_its_path(self):
        row = {"userName": "a", "user_name": "b", "tags": ["t"], "  ": 1}
        mock = self.pages(page([row]))
        mapped = {"user_name": "userName", "first_tag": "tags[0]"}
        self.assertEqual(self.pull(self.settings(mock, columns=mapped), columns={"id": "number"}, preview=True), [{"user_name": "a", "tags": ["t"], "first_tag": "t"}])

    @parametrize("preview", [False, True])
    def test_a_null_columns_entry_is_unset(self, preview):
        mock = self.pages(page(rows(1)))
        unset = {"id": None, "nope": None, "Not A Name": None}
        self.assertEqual(self.pull(self.settings(mock, columns=unset), columns={"id": "number"}, preview=preview), rows(1))

    def test_a_preview_refuses_two_fields_of_one_name_and_a_name_that_holds_the_secret(self):
        for row, code, said in (({"userName": 1, "user_name": 2}, "type-mismatch", "columns"), ({TOKEN: 1}, "secret-in-rows", "field name")):
            with self.subTest(row=row):
                mock = self.pages(page([row]))
                with self.assertRaises(Exception) as failed:
                    self.pull(self.settings(mock), auth={"type": "bearer"}, secrets={"token": TOKEN}, preview=True)
                *_, cause = dlt_sync_support.causes(failed.exception, context=False)
                self.assertEqual(dlt_sync.child_code(failed.exception), code)
                self.assertIn(said, f"{cause} {getattr(cause, 'fix', None)}")
                self.assertNotIn(TOKEN, str(cause))

    def test_a_preview_refuses_a_columns_name_that_no_column_would_have(self):
        for name, use in (("firstTag", "first_tag"), ("a__b", "a_b"), (" ", "letter or digit")):
            with self.subTest(name):
                mock = self.pages(page([{"tags": ["t"]}]))
                with self.assertRaises(Exception) as failed:
                    self.pull(self.settings(mock, columns={name: "tags[0]"}), preview=True)
                *_, cause = dlt_sync_support.causes(failed.exception, context=False)
                self.assertEqual(dlt_sync.child_code(failed.exception), "type-mismatch")
                self.assertIn(use, cause.fix)

    def test_two_fields_for_one_column_are_a_type_mismatch(self):
        mock = self.pages(page([{"updatedAt": 1, "updated_at": 2}]))
        code, message = self.code_of(self.settings(mock), columns={"updated_at": "number"})
        self.assertEqual(code, "type-mismatch", message)

    def test_a_number_a_double_would_round_keeps_its_digits_as_text(self):
        """As `url` reads JSON: the child then refuses it under `number` and stages the digits under `string`."""
        mock = self.pages((200, {}, b'{"items": [{"note": 0.12345678901234567891, "big": 1e400, "n": 0.5, "i": 12345678901234567891}]}'))
        columns = {name: "string" for name in ("note", "big", "n", "i")}
        self.assertEqual(self.pull(self.settings(mock), columns=columns), [{"note": "0.12345678901234567891", "big": "1e400", "n": 0.5, "i": 12345678901234567891}])

    # --- the manifest's own patterns

    @parametrize(
        "base_url",
        [
            "http://api.example.com",
            "https://user:pw@api.example.com",
            "https://api.example.com?q=1",
            "https://api.example.com/x#f",
            "https://api.example.com/{id}",
            "https://api.example.com\\@evil.example.com",
            "api.example.com",
        ],
    )
    def test_a_base_url_that_is_not_a_plain_https_address_is_refused(self, base_url):
        self.refused({"base_url": base_url, "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}})

    @parametrize(
        "path",
        [
            "https://evil.example.com/x",
            "evil:x",
            "//evil.example.com/x",
            "a//b",
            "a?b=1",
            "a#b",
            "..",
            "../x",
            "a/../b",
            "a/..",
            "a/%2e%2E/b",
            "a/.%2e",
            "a/{id}",
            "a b",
            "a\nb",
            "",
        ],
    )
    def test_a_path_that_could_leave_base_url_is_refused(self, path):
        self.refused({"base_url": "https://api.example.com", "path": path, "data_selector": "items", "paginator": {"type": "single_page"}})

    @parametrize(
        "over",
        [
            {"params": {"q": "{incremental.last_value}"}},
            {"headers": {"X-A": "{resources.a.id}"}},
            {"params": {"{incremental.start_value}": "x"}},
            {"params": {"_method": "x"}},
            {"columns": {"id": ""}},
            {"cursor_param": "_method"},
            {"cursor_end_param": "_METHOD"},
            *({"headers": {"X-A": value}} for value in ("a\r\nb", "a\tb", "\x00", "\x7f", "\x85", " a", "a ", " ", "\u20ac", "\U0001f600")),
            {"paginator": {"type": "cursor", "cursor_path": ""}},
        ],
    )
    def test_what_a_pattern_can_say_the_manifest_refuses_by_itself(self, over):
        """The server reads the manifest and not `plan`."""
        settings = {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}}
        with self.assertRaises(dlt_sync.Refusal):
            dlt_sync.check_manifest(rest_api.MANIFEST, {**settings, **over}, {})
        headers = {"X-A": START, "X-B": "a b, caf\u00e9", "X-C": "", "X-D": f"since {END}"}
        dlt_sync.check_manifest(rest_api.MANIFEST, {**settings, "params": {"q": f"{START}..{END} {{x}}"}, "headers": headers}, {})

    def test_the_nearest_paths_and_addresses_are_accepted(self):
        base = {"data_selector": "items", "paginator": {"type": "single_page"}}
        for base_url, path in (
            ("https://api.example.com:8443/v1/", "users/@me"),
            ("https://[::1]", "/a..b/..c/c../.d"),
            ("https://api.example.com", "/users:lookup"),
            ("https://api.example.com", "v1/users:batchGet"),
        ):
            with self.subTest(base_url=base_url, path=path):
                self.accepted({**base, "base_url": base_url, "path": path})

    @parametrize("missing", ["base_url", "path", "data_selector", "paginator"])
    def test_a_required_setting_left_out_is_refused(self, missing):
        settings = {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}}
        del settings[missing]
        self.assertIn(missing, self.refused(settings))

    @parametrize("over", [{"method": "PUT"}, {"method": "get"}, {"cursor_format": "iso"}, {"auth": {"type": "bearer"}}, {"resources": {}}, {"missing_is_empty": "true"}, {"primary_key": "id"}])
    def test_a_value_or_key_the_source_does_not_take_is_refused(self, over):
        self.refused({"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}, "cursor": "at", "cursor_param": "s", **over})
