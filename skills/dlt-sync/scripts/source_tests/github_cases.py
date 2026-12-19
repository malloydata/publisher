"""The GitHub source against a small fake GitHub: paging by Link header, the range's query, and the client-side end."""
from __future__ import annotations

import contextlib
import io
import json
import time
import urllib.request
from datetime import UTC, datetime, timedelta
from urllib.parse import urlencode

import dlt_sync
from dlt_builtin_testing import Support, builtin, parametrize
from source_mocks import mock_github
from source_mocks.served import Dripping, Stalled

github = builtin("github")
T0 = datetime(2024, 1, 1, tzinfo=UTC)


def _stamp(hours: int) -> str:
    return (T0 + timedelta(hours=hours)).strftime("%Y-%m-%dT%H:%M:%SZ")


def _issues(count: int) -> list[dict]:
    return [{"id": i, "number": i, "updated_at": _stamp(i)} for i in range(count)]


def _seen(served) -> list[dict]:
    with urllib.request.urlopen(f"{served.base}/__seen") as response:
        return json.loads(response.read())


def _collect(name: str, start: datetime | None = None, end: datetime | None = None, token: str | None = None) -> list[dict]:
    return list(github.pages(name, "octo", "cat", token, start, end))


class GithubSourceTests(Support):
    def github_at(self, rows: dict[str, list[dict]], token: str | None = None, after_request=None):
        served = mock_github.serve(rows, token, after_request)
        self.addCleanup(served.stop)
        self.monkeypatch().setenv("GITHUB_API_BASE", served.base)
        return served

    def test_issues_page_by_moving_since_to_the_last_row_and_read_every_row_once(self):
        served = self.github_at({"issues": _issues(250)})
        self.assertEqual([r["id"] for r in _collect("issues", start=T0)], list(range(250)))
        # Each re-query starts at the previous page's last row, which `since` (inclusive) serves again and the reader drops.
        self.assertEqual([(q["since"], q["page"]) for q in _seen(served)], [(_stamp(0), "1"), (_stamp(99), "1"), (_stamp(198), "1")])

    def test_issues_without_a_start_page_by_keyset_too(self):
        served = self.github_at({"issues": _issues(250)})
        self.assertEqual(len(_collect("issues")), 250)
        self.assertEqual([(q.get("since"), q["page"]) for q in _seen(served)], [(None, "1"), (_stamp(99), "1"), (_stamp(198), "1")])

    def test_an_issue_updated_after_its_page_was_read_does_not_hide_the_next_one(self):
        def move_after_first_page(endpoint: str, n: int, rows: list[dict]) -> None:
            if n == 1:
                rows[5]["updated_at"] = _stamp(1000)

        self.github_at({"issues": _issues(250)}, after_request=move_after_first_page)
        ids = [r["id"] for r in _collect("issues", start=T0)]
        self.assertEqual(set(ids), set(range(250)))
        self.assertEqual(ids.count(5), 2)
        self.assertEqual(len(ids), 251)

    def test_pages_inside_one_second_advance_by_offset_without_looping(self):
        # 230 issues at one second, then 120 later ones: page 3 crosses out of the second.
        rows = [{"id": i, "updated_at": _stamp(0 if i < 230 else i - 229)} for i in range(350)]
        served = self.github_at({"issues": rows})
        self.assertEqual(sorted(r["id"] for r in _collect("issues", start=T0)), list(range(350)))
        queries = [(q["since"], q["page"]) for q in _seen(served)]
        # Each offset page is followed by a re-read of the page before it; page 3 leaves the second, so `since` moves to its last row.
        self.assertEqual(queries, [(_stamp(0), "1"), (_stamp(0), "2"), (_stamp(0), "1"), (_stamp(0), "3"), (_stamp(0), "2"), (_stamp(70), "1")])

    def test_a_page_all_at_one_second_is_read_again_after_since_moves_to_it_and_the_listing_goes_on(self):
        # `since` is inclusive, so moving it to a page's one second re-reads exactly that page: not a loop, and the 120 later rows must still come.
        rows = [{"id": i, "updated_at": _stamp(1 if i < 230 else i - 228)} for i in range(350)]
        served = self.github_at({"issues": rows})
        self.assertEqual(sorted(r["id"] for r in _collect("issues", start=T0)), list(range(350)))
        self.assertEqual(
            [(q["since"], q["page"]) for q in _seen(served)][:5], [(_stamp(0), "1"), (_stamp(1), "1"), (_stamp(1), "2"), (_stamp(1), "1"), (_stamp(1), "3")]
        )
        self.assertEqual(sorted(r["id"] for r in _collect("issues")), list(range(350)))

    @parametrize("after", [1, 2, 3])
    def test_an_issue_leaving_a_tied_second_between_offset_reads_fails_the_listing_instead_of_skipping_one(self, after):
        # 350 issues at one second: after the nth read, issue 5 is updated out of it and the rest shift left, so the next offset page would skip one.
        def leave_after(endpoint: str, n: int, rows: list[dict]) -> None:
            if n == after:
                rows[5]["updated_at"] = _stamp(1000)

        self.github_at({"issues": [{"id": i, "updated_at": _stamp(0)} for i in range(350)]}, after_request=leave_after)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(Exception) as raised:
            _collect("issues", start=T0)
        self.assertEqual(dlt_sync.child_code(raised.exception), "source-error")

    def test_a_shift_before_the_page_that_crosses_out_of_the_second_fails_even_when_the_end_falls_inside_that_page(self):
        # The crossing page's rows are held until the page before it is re-read, so an end inside it cannot stop the listing short of that check.
        rows = [{"id": i, "updated_at": _stamp(0 if i < 230 else i - 229)} for i in range(350)]

        def leave_after_the_first_re_read(endpoint: str, n: int, live: list[dict]) -> None:
            if n == 3:
                live[5]["updated_at"] = _stamp(1000)

        self.github_at({"issues": rows}, after_request=leave_after_the_first_re_read)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(Exception) as raised:
            _collect("issues", start=T0, end=T0 + timedelta(hours=5))
        self.assertEqual(dlt_sync.child_code(raised.exception), "source-error")

    def test_a_tied_second_that_does_not_move_is_listed_once_per_issue_with_the_last_page_re_read_too(self):
        # The last offset page has no `next` link and is still verified.
        served = self.github_at({"issues": [{"id": i, "updated_at": _stamp(0)} for i in range(250)]})
        self.assertEqual([r["id"] for r in _collect("issues", start=T0)], list(range(250)))
        self.assertEqual([q["page"] for q in _seen(served)], ["1", "2", "1", "3", "2"])

    def test_a_page_ending_in_a_row_that_cannot_move_since_is_refused(self):
        # The stamp sorts between hours 98 and 100 as text, so it is the last row of a full page.
        rows = [*_issues(99), {"id": 99, "updated_at": "2024-01-05T02:30:00?"}, {"id": 100, "updated_at": _stamp(100)}]
        self.github_at({"issues": rows})
        with self.assertRaises(Exception) as raised:
            _collect("issues")
        self.assertEqual(dlt_sync.child_code(raised.exception), "type-mismatch")  # dlt wraps it; the cause chain is read

    def test_a_row_re_read_at_its_own_second_is_dropped_and_a_newer_version_is_kept(self):
        def row(i: int, hours: int) -> dict:
            return {"id": i, "updated_at": _stamp(hours)}

        rows = [row(1, 1), row(1, 1), row(2, 1), row(1, 1), row(1, 2), row(1, 2)]
        self.assertEqual(list(github._unseen(iter(rows))), [row(1, 1), row(2, 1), row(1, 2)])

    def test_issues_ask_for_ascending_updates_since_the_start(self):
        served = self.github_at({"issues": _issues(3)})
        _collect("issues", start=T0)
        first = _seen(served)[0]
        self.assertEqual((first["since"], first["sort"], first["direction"], first["state"]), ("2024-01-01T00:00:00Z", "updated", "asc", "all"))
        self.assertNotIn("until", first)

    def test_the_client_side_end_drops_rows_past_it_and_stops_asking_for_more_pages(self):
        served = self.github_at({"issues": _issues(250)})
        # Row i is updated at hour i, so an end at hour 120 keeps rows 0..119 and ends inside the second page.
        rows = _collect("issues", end=T0 + timedelta(hours=120))
        self.assertEqual([r["id"] for r in rows], list(range(120)))
        self.assertEqual([q.get("since") for q in _seen(served)], [None, _stamp(99)])

    def test_an_end_beyond_the_data_reads_every_page(self):
        self.github_at({"issues": _issues(150)})
        self.assertEqual(len(_collect("issues", end=T0 + timedelta(hours=10_000))), 150)

    def test_the_issues_listing_drops_the_pull_requests_it_carries(self):
        rows = [{"id": i, "updated_at": _stamp(i), **({"pull_request": {"url": "u"}} if i % 2 else {})} for i in range(6)]
        self.github_at({"issues": rows})
        self.assertEqual([r["id"] for r in _collect("issues")], [0, 2, 4])

    @parametrize(("name", "endpoint"), [("pull_requests", "pulls"), ("commits", "commits")])
    def test_pulls_and_commits_keep_offset_paging(self, name, endpoint):
        served = self.github_at({endpoint: [{"id": i, "sha": str(i)} for i in range(250)]})
        self.assertEqual(len(_collect(name)), 250)
        self.assertEqual([q.get("page") for q in _seen(served)], [None, "2", "3"])

    def test_commits_send_since_and_until_to_the_server(self):
        served = self.github_at({"commits": [{"sha": "a"}, {"sha": "b"}]})
        self.assertEqual(len(_collect("commits", start=T0, end=T0 + timedelta(days=31))), 2)
        query = _seen(served)[0]
        self.assertEqual((query["since"], query["until"]), ("2024-01-01T00:00:00Z", "2024-02-01T00:00:00Z"))

    def test_pull_requests_have_no_range_end_and_ask_for_every_state(self):
        served = self.github_at({"pulls": [{"id": 1}]})
        self.assertEqual(_collect("pull_requests"), [{"id": 1}])
        query = _seen(served)[0]
        self.assertEqual(query["endpoint"], "pulls")
        self.assertEqual(query["state"], "all")
        self.assertNotIn("since", query)
        self.assertNotIn("until", query)

    def test_a_token_is_sent_as_a_bearer_header_and_a_wrong_one_is_a_rejected_credential(self):
        self.github_at({"pulls": [{"id": 1}]}, token="right")
        self.assertEqual(_collect("pull_requests", token="right"), [{"id": 1}])
        with self.assertRaises(Exception) as raised:
            _collect("pull_requests", token="wrong")
        self.assertEqual(dlt_sync.child_code(raised.exception), "credential-rejected")

    @parametrize(
        "settings",
        [{}, {"owner": "octo"}, {"owner": "../x", "repo": "cat"}, {"owner": "octo", "repo": ".."}, {"owner": "octo", "repo": "a/b"}, {"owner": 1, "repo": "cat"}],
    )
    def test_owner_and_repo_that_could_change_the_url_path_are_refused(self, settings):
        with self.assertRaises(ValueError):
            github.check(settings.get("owner"), settings.get("repo"))

    def test_a_row_without_the_timestamp_cannot_be_placed_against_the_end_of_a_range(self):
        self.github_at({"issues": [{"id": 1, "updated_at": _stamp(1)}, {"id": 2, "updated_at": None}]})
        with self.assertRaises(dlt_sync.Refusal) as raised:
            _collect("issues", end=T0 + timedelta(hours=120))
        self.assertEqual(dlt_sync.child_code(raised.exception), "type-mismatch")

    @parametrize("stamp", ["yesterday", 1704067200, "2024-01-01T00:00:00"])
    def test_a_row_whose_timestamp_is_not_one_cannot_be_placed_against_the_end_of_a_range(self, stamp):
        self.github_at({"issues": [{"id": 1, "updated_at": _stamp(1)}, {"id": 2, "updated_at": stamp}]})
        with self.assertRaises(dlt_sync.Refusal) as raised:
            _collect("issues", end=T0 + timedelta(hours=120))
        self.assertEqual(dlt_sync.child_code(raised.exception), "type-mismatch")

    def test_only_the_streams_timestamp_fields_are_datetimes_and_a_title_that_looks_like_one_stays_text(self):
        row = {"created_at": "2024-01-01T00:00:00Z", "closed_at": "2024-01-01T05:30:00+05:30", "updated_at": "2024-01-01T00:00:00", "title": "2024-01-01T00:00:00Z", "n": 1, "user": {"at": "2024-01-01T00:00:00Z"}}
        got = github._datetimes("issues", row)
        self.assertEqual(got, {**row, "created_at": T0, "closed_at": T0})
        self.assertEqual(got["closed_at"].utcoffset(), timedelta(hours=5, minutes=30))
        self.assertEqual(github._datetimes("commits", row), row)

    def test_the_streams_are_declared_with_the_modes_keys_and_cursors_the_sync_ran_them_with(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("SOURCES__OWNER", "octo")
        monkeypatch.setenv("SOURCES__REPO", "cat")
        source = dlt_sync.load_source("builtin:github")
        normalize = dlt_sync.snake_case()
        specs = {}
        for name, resource in source.resources.items():
            facts = dlt_sync.introspect(resource)
            specs[name] = dlt_sync.spec_from_hints(facts.table, normalize, facts.cursor_path is not None)
        self.assertEqual({name: (spec.mode, spec.key, spec.cursor) for name, spec in specs.items()}, {
            "issues": ("merge", ("id",), "updated_at"),
            "pull_requests": ("replace", ("id",), None),
            "commits": ("merge", ("sha",), "committed_at"),
        })

    def test_commits_lift_their_committer_date_to_a_cursor_column(self):
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("SOURCES__OWNER", "octo")
        monkeypatch.setenv("SOURCES__REPO", "cat")
        self.github_at({"commits": [{"sha": "a", "commit": {"committer": {"date": _stamp(5)}}}, {"sha": "b", "commit": {"committer": {}}}]})
        commits = dlt_sync.load_source("builtin:github").resources["commits"]
        dlt_sync.apply_window(commits, "committed_at", T0, T0 + timedelta(days=1))  # as the child does: a null cursor is included
        got = list(commits)
        self.assertEqual([(row["sha"], row["committed_at"]) for row in got], [("a", T0 + timedelta(hours=5)), ("b", None)])


class GithubStallTests(Support):
    """A server that loops its pages, or stops answering, cannot hold the child: no run has a bound but cancel."""

    def looping(self, rows: list[dict], loops: int = 12):
        """A repository whose every page is `rows` with a `next` link, as a server that ignores its paging would answer; it stops after `loops`
        pages only so that a reader that does not notice is a count, not a hang."""
        seen: list[dict] = []

        def respond(path, query, headers):
            if len(path.strip("/").split("/")) == 3:
                return 200, {}, json.dumps({"id": 4242}).encode()
            seen.append(query)
            link = {"Link": f'<http://{headers["Host"]}{path}?{urlencode({**query, "page": len(seen) + 1})}>; rel="next"'} if len(seen) < loops else {}
            return 200, link, json.dumps(rows).encode()

        served = self.serve(respond)
        self.monkeypatch().setenv("GITHUB_API_BASE", served.base)
        return seen

    github_at = GithubSourceTests.github_at

    def fails(self, name: str) -> Exception:
        """The listing's failure: a retryable `source-error`, never a clean end that would commit what was read."""
        err = io.StringIO()
        with contextlib.redirect_stderr(err), self.assertRaises(Exception) as raised:
            _collect(name)
        self.assertEqual(dlt_sync.child_code(raised.exception), "source-error")
        return raised.exception

    @parametrize(
        ("name", "rows", "requests"),
        [
            ("pull_requests", [{"id": 1}, {"id": 2}], 2),
            ("commits", [{"sha": "a"}, {"sha": "b"}], 2),
            ("issues", [{"id": 1, "updated_at": _stamp(1)}, {"id": 2, "updated_at": _stamp(2)}], 3),
        ],
    )
    def test_a_listing_that_answers_the_same_page_for_ever_fails_when_it_repeats(self, name, rows, requests):
        seen = self.looping(rows)
        self.fails(name)
        # Issues: the page re-read after `since` moved is by design, the next one is the repeat.
        self.assertEqual(len(seen), requests)

    @parametrize("name", ["pull_requests", "commits", "issues"])
    def test_an_empty_page_that_has_a_next_link_fails_the_listing(self, name):
        seen = self.looping([])
        self.fails(name)
        self.assertEqual(len(seen), 1)

    def test_a_next_link_that_is_the_page_just_fetched_fails_the_listing(self):
        pages: list[str] = []

        def respond(path, query, headers):
            pages.append(path + "?" + urlencode(query))
            rows = [{"id": len(pages) * 10 + i} for i in range(2)]
            link = {"Link": f'<http://{headers["Host"]}{path}?{urlencode(query)}>; rel="next"'} if len(pages) < 12 else {}
            return 200, link, json.dumps(rows).encode()

        served = self.serve(respond)
        self.monkeypatch().setenv("GITHUB_API_BASE", served.base)
        self.fails("pull_requests")
        self.assertEqual(len(pages), 1)

    def test_a_whole_page_of_pull_requests_opened_between_two_reads_fails_the_range_and_a_retry_reads_every_one(self):
        # The offset shift is exactly one page, so page 2 is page 1 again: whether the listing is whole is unknown, so it must not end as a success.
        rows = [{"id": i} for i in range(250, 0, -1)]
        opened = [{"id": 1000 + i} for i in range(github.PER_PAGE)]

        def open_a_page_after_the_first_read(endpoint: str, n: int, live: list[dict]) -> None:
            if n == 1:
                live[0:0] = opened

        self.github_at({"pulls": rows}, after_request=open_a_page_after_the_first_read)
        self.fails("pull_requests")
        got = _collect("pull_requests")  # the retry: the listing is stable now
        self.assertEqual(sorted(r["id"] for r in got), sorted(r["id"] for r in rows))  # `rows` is the served list, opened ones included

    def test_one_pull_request_opened_between_two_reads_leaves_each_in_the_generation_once(self):
        rows = [{"id": i} for i in range(150, 0, -1)]
        before = {r["id"] for r in rows}

        def open_one_after_the_first_read(endpoint: str, n: int, live: list[dict]) -> None:
            if n == 1:
                live.insert(0, {"id": 999})

        self.github_at({"pulls": rows}, after_request=open_one_after_the_first_read)
        ids = [r["id"] for r in _collect("pull_requests")]
        self.assertEqual(len(ids), len(set(ids)))  # page 2 repeats the last row of page 1, which a replace generation has no key to absorb
        self.assertEqual(set(ids), before)  # the PR opened mid-read is the next run's

    def test_a_server_that_stops_answering_fails_the_listing_at_the_read_timeout(self):
        stalled = Stalled()
        self.addCleanup(stalled.stop)
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("GITHUB_API_BASE", stalled.base)
        monkeypatch.setattr(github, "TIMEOUT_SECONDS", 0.4)
        monkeypatch.setattr(github, "REQUEST_ATTEMPTS", 1)
        started = time.monotonic()
        with self.assertRaises(Exception) as raised:
            _collect("pull_requests")
        self.assertLess(time.monotonic() - started, 10)
        self.assertEqual(dlt_sync.child_code(raised.exception), "source-error")

    def test_a_slow_server_that_keeps_answering_is_not_cut_off(self):
        slow = Dripping(json.dumps([{"id": 1, "pad": "x" * 60}]).encode(), 0.01)
        self.addCleanup(slow.stop)
        monkeypatch = self.monkeypatch()
        monkeypatch.setenv("GITHUB_API_BASE", slow.base)
        monkeypatch.setattr(github, "TIMEOUT_SECONDS", 0.5)
        monkeypatch.setattr(github, "REQUEST_ATTEMPTS", 1)
        started = time.monotonic()
        self.assertEqual(_collect("pull_requests"), [{"id": 1, "pad": "x" * 60}])
        self.assertGreater(time.monotonic() - started, 0.5)
