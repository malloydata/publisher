"""The rest_api source: what it sends, what it reads from a page, and what it refuses."""
from __future__ import annotations

import inspect
import json
import shutil
import subprocess
import tempfile
import unittest
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import dlt_sync
import dlt_sync_credentials
import dlt_sync_support
from dlt_builtin_testing import Support, builtin, parametrize

rest_api = builtin("rest_api")

COLUMNS = {"id": "number", "note": "string", "updated_at": "timestamptz"}
LOW, HIGH = datetime(2000, 1, 1, 12, 30, tzinfo=UTC), datetime(2000, 2, 1, 6, 0, tzinfo=UTC)
START, END = "{incremental.start_value}", "{incremental.end_value}"
TOKEN = "sekret-0123456789"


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

    def pages(self, *answers):
        """A mock that answers the n-th request with the n-th answer, then an empty page."""
        return self.mock(lambda query, headers, mock: answers[len(mock.lines) - 1] if len(mock.lines) <= len(answers) else page([]))

    def settings(self, mock, paginator="single_page", **over):
        paginator = {"type": paginator} if isinstance(paginator, str) else paginator
        return {"base_url": mock.base, "path": "data", "data_selector": "items", "paginator": paginator, **over}

    def pull(self, settings, *, columns=COLUMNS, window=None, send_end=True, auth=None, secrets=None, hosts=None):
        credential = None if auth is None else {"hosts": hosts or [urlsplit(settings["base_url"]).netloc], "auth": auth}
        session = dlt_sync_credentials.CredentialSession(credential, secrets)
        dlt_sync.check_manifest(rest_api.MANIFEST, settings, secrets or {})
        rest_api.plan(settings)
        return list(rest_api.pull(dlt_sync_support.PullRequest(settings, columns, window, send_end, session=session)))

    def code_of(self, settings, **over):
        """The child's code for the failure of a pull that must fail, with the message of its cause."""
        with self.assertRaises(Exception) as failed:
            self.pull(settings, **over)
        *_, cause = dlt_sync_support.causes(failed.exception, context=False)
        return dlt_sync.child_code(failed.exception), str(cause)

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
            ({"page": 5, "page_param": "p"}, ["?p=5", "?p=6", "?p=7"]),
            ({"maximum_page": 2}, ["?page=0", "?page=1"]),
            ({"total_path": "pages"}, ["?page=0", "?page=1"]),
            ({"has_more_path": "more"}, ["?page=0", "?page=1"]),
        ):
            with self.subTest(options):
                mock = self.pages(page(rows(1), pages=2, more=True), page(rows(2), pages=2, more=False))
                self.assertEqual(self.pull(self.settings(mock, {"type": "page_number", **options})), rows(1, 2))
                self.assertEqual(mock.lines, [f"GET /data{line}" for line in lines])

    def test_stop_after_empty_page_off_goes_past_an_empty_page(self):
        mock = self.pages(page(rows(1), pages=3), page([], pages=3), page(rows(3), pages=3))
        self.assertEqual(self.pull(self.settings(mock, {"type": "page_number", "total_path": "pages", "stop_after_empty_page": False})), rows(1, 3))
        self.assertEqual(len(mock.lines), 3)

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
                mock = self.pages(page(rows(1), total=4, more=True), page(rows(2), total=4, more=False))
                self.assertEqual(self.pull(self.settings(mock, {"type": "offset", "limit": 2, **options})), rows(1, 2))
                self.assertEqual([query_of(line) for line in mock.lines], queries)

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

    @parametrize(
        "paginator",
        [
            {"type": "single_page", "page_param": "p"},
            {"type": "cursor", "limit": 1},
            {"type": "offset"},
            {"type": "page_number", "page_param": "p", "page_body_path": "p"},
            {"type": "offset", "limit": 1, "offset_param": "o", "offset_body_path": "o"},
            {"type": "offset", "limit": 1, "limit_param": "l", "limit_body_path": "l"},
            {"type": "cursor", "cursor_param": "c", "cursor_body_path": "c"},
            {"type": "page_number", "stop_after_empty_page": False},
            {"type": "cursor", "cursor_path": "a["},
            {"type": "json_link", "next_url_path": "a["},
            {"type": "page_number", "page_param": "_Method"},
            {"type": "auto"},
            {},
        ],
    )
    def test_a_paginator_that_is_not_one_of_the_seven_with_its_own_options_is_refused(self, paginator):
        self.refused({"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": paginator, "method": "POST"})

    def test_an_offset_paginator_with_no_limit_is_told_so_by_its_name(self):
        self.assertIn("paginator.limit", self.refused({"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "offset"}}))

    def test_a_body_path_needs_a_post(self):
        for paginator in (
            {"type": "cursor", "cursor_body_path": "after"},
            {"type": "page_number", "page_body_path": "page"},
            {"type": "offset", "limit": 1, "offset_body_path": "o"},
            {"type": "offset", "limit": 1, "limit_body_path": "l"},
        ):
            with self.subTest(paginator):
                settings = {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": paginator}
                self.assertIn("POST", self.refused(settings))
                self.accepted({**settings, "method": "POST"})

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
            ("items[?(@.id > 5)]", {"items": rows(1)}, []),
            ("groups[*].items[*]", {"groups": [{"items": []}, {"items": []}]}, []),
        ],
    )
    def test_an_empty_list_passes(self, selector, body, found):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        self.assertEqual(self.pull(self.settings(mock, data_selector=selector)), found)

    @parametrize(
        "selector, body",
        [("items", {}), ("data.items", {"data": {}}), ("data.items[*]", {"data": {"other": 1}}), ("$.items", {"total": 0})],
    )
    def test_missing_is_empty_passes_a_page_that_leaves_out_the_list_and_holds_its_parent(self, selector, body):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        self.assertEqual(self.pull(self.settings(mock, data_selector=selector, missing_is_empty=True)), [])

    @parametrize(
        "selector, body",
        [
            ("items", {"items": None}),
            ("data.items", {}),
            ("data.items", {"data": None}),
            ("data.items", {"data": []}),
            ("data.edges[*].node", {"data": {}}),
            ("data", {"data": None}),
            ("$", None),
        ],
    )
    def test_missing_is_empty_still_fails_a_null_or_a_page_without_the_parent(self, selector, body):
        mock = self.pages((200, {}, json.dumps(body).encode()))
        self.assertEqual(self.code_of(self.settings(mock, data_selector=selector, missing_is_empty=True))[0], "source-error")

    def test_an_answer_that_is_not_json_or_not_a_page_fails(self):
        for status, body, said in ((200, b"<html>", "not JSON"), (204, b"", "not JSON"), (300, b'{"items": [{"id": 1}]}', "not a page"), (302, b'{"items": []}', "not a page")):
            with self.subTest(status=status):
                mock = self.pages((status, {}, body))
                code, message = self.code_of(self.settings(mock))
                self.assertEqual(code, "source-error")
                self.assertIn(said, message)
                self.assertEqual(len(mock.lines), 1)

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
            (None, "timestamptz", (LOW, HIGH), "2000-01-01T12:30:00Z", "2000-02-01T06:00:00Z"),
            (None, "timestamp", (LOW, HIGH), "2000-01-01T12:30:00Z", "2000-02-01T06:00:00Z"),
            (None, "date", (date(2000, 1, 1), date(2000, 2, 2)), "2000-01-01", "2000-02-02"),
            (None, "number", (946729800, 949384800), 946729800, 949384800),
            ("date", "timestamptz", (LOW, HIGH), "2000-01-01", "2000-02-02"),
            ("date", "timestamptz", (LOW, datetime(2000, 2, 1, tzinfo=UTC)), "2000-01-01", "2000-02-01"),
            ("date", "number", (946729800, 949384800), "2000-01-01", "2000-02-02"),
            ("rfc3339", "date", (date(2000, 1, 1), date(2000, 2, 2)), "2000-01-01T00:00:00Z", "2000-02-02T00:00:00Z"),
            ("rfc3339", "number", (946729800, 949384800), "2000-01-01T12:30:00Z", "2000-02-01T06:00:00Z"),
            ("unix", "timestamptz", (LOW, HIGH), 946729800, 949384800),
            ("unix_ms", "timestamptz", (LOW, HIGH), 946729800000, 949384800000),
            ("unix_ms", "number", (946729800, 949384800), 946729800000, 949384800000),
        ],
    )
    def test_each_bound_is_sent_in_cursor_format_wherever_the_request_takes_it(self, cursor_format, column, window, start, end):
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

    # --- the plan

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
            ({"cursor": "at", "method": "POST", "json": {"a": [{"b": END}]}}, ("merge", (), "at", True)),
        ):
            with self.subTest(over):
                found = self.accepted({**base, **over})
                self.assertEqual((found.mode, found.key, found.cursor, found.ends), plan)

    @parametrize(
        "over",
        [
            {"cursor": "at"},
            {"cursor": "at", "cursor_end_param": "until"},
            {"cursor": "at", "params": {"q": "{incremental}"}},
            {"cursor_param": "since"},
            {"cursor_end_param": "until"},
            {"cursor_format": "date"},
            {"params": {"q": START}},
            {"cursor": "at", "params": {"q": "{incremental.last_value}"}},
            {"cursor": "at", "params": {"q": "{incremental.start_value:%Y}"}},
            {"cursor": "at", "params": {"q": START}, "headers": {"X-A": "{resources.a.id}"}},
            {"cursor": "at", "params": {START: "x"}},
            {"method": "POST", "json": {"a": [{"b": "{resources.x}"}]}},
            {"cursor": "at", "method": "POST", "json": {"{incremental.start_value}": 1}},
            {"json": {"a": 1}},
            {"data_selector": "a["},
            {"columns": {"id": "a["}},
            {"cursor": "at", "cursor_param": "_method"},
            {"cursor": "at", "cursor_param": "s", "cursor_end_param": "_METHOD"},
        ],
    )
    def test_settings_that_dlt_could_not_send_as_written_are_refused(self, over):
        self.refused({"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}, **over})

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
        "auth, secrets, over",
        [
            ({"type": "api_key", "name": "X-Api-Key", "location": "header"}, {"apiKey": TOKEN}, {"headers": {"x-api-key": "mine"}}),
            ({"type": "api_key", "name": "key", "location": "query"}, {"apiKey": TOKEN}, {"params": {"key": "mine"}}),
            ({"type": "api_key", "name": "key", "location": "query"}, {"apiKey": TOKEN}, {"cursor": "updated_at", "cursor_param": "key"}),
            ({"type": "api_key", "name": "key", "location": "query"}, {"apiKey": TOKEN}, {"cursor": "updated_at", "cursor_param": "s", "cursor_end_param": "key"}),
            ({"type": "api_key", "name": "page", "location": "query"}, {"apiKey": TOKEN}, {"paginator": {"type": "page_number"}}),
        ],
    )
    def test_a_header_or_parameter_the_credential_sends_is_refused(self, auth, secrets, over):
        mock = self.pages(page([]))
        code, message = self.code_of(self.settings(mock, **over), auth=auth, secrets=secrets)
        self.assertEqual(code, "source-error")
        self.assertIn("the credential", message)
        self.assertEqual(mock.lines, [])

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

    def test_two_fields_for_one_column_are_a_type_mismatch(self):
        for row, mapping in (({"updatedAt": 1, "updated_at": 2}, {}), ({"a": [{"v": 1}, {"v": 2}]}, {"updated_at": "a[*].v"})):
            with self.subTest(row=row):
                mock = self.pages(page([row]))
                code, message = self.code_of(self.settings(mock, **({"columns": mapping} if mapping else {})), columns={"updated_at": "number"})
                self.assertEqual(code, "type-mismatch", message)

    def test_iso_8601_text_under_a_date_or_time_type_is_read_as_one(self):
        """JSON has neither; text that is not one, or that a datetime would cut, goes on as sent for the child to refuse."""
        offset = timezone(timedelta(hours=-2))
        for kind, sent, found in (
            ("timestamptz", "2000-01-02T03:04:05Z", datetime(2000, 1, 2, 3, 4, 5, tzinfo=UTC)),
            ("timestamptz", "2000-01-02T03:04:05.123456000-02:00", datetime(2000, 1, 2, 3, 4, 5, 123456, tzinfo=offset)),
            ("timestamptz", "2000-01-02 03:04+0000", datetime(2000, 1, 2, 3, 4, tzinfo=UTC)),
            ("timestamp", "2000-01-02T03:04:05.5", datetime(2000, 1, 2, 3, 4, 5, 500000)),
            ("date", "2000-01-02", date(2000, 1, 2)),
            ("date", "2000-01-02T00:00:00Z", datetime(2000, 1, 2, tzinfo=UTC)),
            ("timestamptz", "2000-01-02T03:04:05.1234567Z", "2000-01-02T03:04:05.1234567Z"),
            ("timestamptz", "2000-01-02", "2000-01-02"),
            ("timestamptz", "2000-13-02T00:00:00Z", "2000-13-02T00:00:00Z"),
            ("date", "20000102", "20000102"),
            ("string", "2000-01-02", "2000-01-02"),
            ("number", "2000-01-02", "2000-01-02"),
            ("timestamptz", 946782245, 946782245),
        ):
            with self.subTest(kind=kind, sent=sent):
                mock = self.pages(page([{"at": sent}]))
                (row,) = self.pull(self.settings(mock), columns={"at": kind})
                self.assertEqual((row["at"], type(row["at"])), (found, type(found)))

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
            {"paginator": {"type": "cursor", "cursor_path": ""}},
        ],
    )
    def test_what_a_pattern_can_say_the_manifest_refuses_by_itself(self, over):
        """The server reads the manifest and not `plan`."""
        settings = {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "paginator": {"type": "single_page"}}
        with self.assertRaises(dlt_sync.Refusal):
            dlt_sync.check_manifest(rest_api.MANIFEST, {**settings, **over}, {})
        dlt_sync.check_manifest(rest_api.MANIFEST, {**settings, "params": {"q": f"{START}..{END} {{x}}"}, "headers": {"X-A": START}}, {})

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
