#!/usr/bin/env python3
"""Every way a `rest_api` pull may end, over a small fake API: each row lands, or the pull fails.

The combinations are generated, and each loss that `EXCEPTIONS` does not name is a failure. The pulls run in this
process through dlt's own client; where the pins are not installed this file has none and says so.

    uv run --with-requirements ../requirements.lock.txt python -m unittest dlt_paging_test
"""
import functools
import itertools
import json
import os
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, NamedTuple
from urllib.parse import parse_qsl, urlsplit

from dlt_builtin_testing import AT_PINS, PIN_MODULES, Support, builtin

if AT_PINS:
    import requests
    from dlt.common import jsonpath
    from dlt.sources.helpers.rest_client import RESTClient

    import dlt_sync_support

DOCS = Path(__file__).resolve().parent.parent / "references" / "builtin-sources.md"


class Case(NamedTuple):
    """One API, and the settings that read it."""

    kind: str
    rows: int
    size: int  # the page the author asks for
    cap: str | None  # whether the API puts at most 2 rows in "each" page, in the "first", or in each "later" one
    start: int  # the author's first offset, or page
    first: int  # what the API calls the first row, or page
    total: str | None
    more: str | None
    last: str  # what comes after the last page with rows ("nothing" under a cursor or link), or with `!` in its place
    stop: bool  # stop_after_empty_page
    base: int | None = None  # the author's base_page, where it is not the API's first page
    hole: tuple[int, str] | None = None  # a page, counted from the start, that comes back empty with more after it, and as what
    unsent: bool = False  # the next link leaves out the author's `state=all`, without which the API hides each odd row

    @property
    def unit(self) -> int:
        return 1 if self.kind == "offset" else self.size

    @property
    def began(self) -> int:
        """The row the API starts at. One that counts from 1 reads 0 as 1."""
        return max(self.start - self.first, 0) * self.unit

    @property
    def skipped(self) -> int:
        """The rows before the ones the author asks for, by the author's own `base_page`."""
        return max(self.start - max(self.first, self.base or 0), 0) * self.unit

    @property
    def right_total(self) -> int:
        return -(-self.rows // self.unit)

    @property
    def total_sent(self) -> Any:
        right = self.right_total
        counts = {"right": right, "one more": right + 1, "one less": right - 1, "a page's rows": self.size, "2.0": float(right), "'2'": str(right)}
        return (counts | {"true": True, "2.5": right - 0.5, "'2.5'": str(right - 0.5), "'abc'": "abc", "none": None, "-1": -1})[self.total or "right"]

    def span(self, at: int) -> range:
        """The rows of the page at row `at`."""
        capped = self.cap == "each" or self.cap == ("later" if at > self.skipped else "first")
        return range(at, at + (min(self.size, 2) if capped else self.size))

    @property
    def gap(self) -> range:
        """The rows of the page that comes back empty."""
        return self.span(self.skipped + self.hole[0] * self.size) if self.hole else range(0)

    def answer(self, query: dict[str, Any]) -> tuple[int, dict[str, Any] | None]:
        """The status and body of one page."""
        named = query.get("offset", query.get("page"))
        at = int(query.get("at", 0)) if named is None else max(int(named) - self.first, 0) * self.unit
        ids = [i for i in self.span(at) if i < self.rows and not (self.unsent and i % 2 and query.get("state") != "all")]
        ends, replaced, form = self.span(at).stop >= self.rows, self.last.endswith("!"), self.last.rstrip("!")
        if not ids or (ends and replaced):
            ids = []
            if form == "204":
                return 204, None
            if form == "error":
                return 200, {"error": "no"}
        body: dict[str, Any] = {"items": [{"id": i} for i in ids]}
        if self.hole and at == self.gap.start:
            body = {"list": {"items": []}, "null": {"items": None}, "error": {"error": "no"}}[self.hole[1]]
        if self.total:
            body["total"] = self.total_sent
        if self.more and self.more != "none":
            right = not ends
            body["more"] = {"right": right, "true": True, "early": right and not at, "false": False, "'true'": str(right).lower(), "1": int(right), "1 at the end": right if ids else int(right)}[self.more]
        if not ends or (ids and form != "nothing"):
            body["next"] = self.span(at).stop
        return 200, body

    def settings(self) -> dict[str, Any]:
        paginator = {
            "offset": {"limit": self.size, "offset": self.start, "stop_after_empty_page": self.stop},
            "page_number": {"page": self.start, "base_page": self.first if self.base is None else self.base, "stop_after_empty_page": self.stop},
            "cursor": {"cursor_path": "next", "cursor_param": "at", "stop_after_empty_page": self.stop},
            "json_link": {"next_url_path": "next"},
            "header_link": {},
            "header_cursor": {"cursor_param": "at"},
        }[self.kind]
        named = {name: value for name, value, sent in (("total_path", "total", self.total), ("has_more_path", "more", self.more)) if sent}
        return {"base_url": "https://api.example.com", "path": "x", "data_selector": "items", "missing_is_empty": True, "params": {"state": "all"} if self.unsent else {}, "paginator": {"type": self.kind, **paginator, **named}}


# A right total and has_more, spelled in another way the source may send, and what is neither. Each is named by one value it may be; "none" is a null total, and a has_more left out.
SPELLED_TOTALS, NO_TOTALS = ["2.0", "'2'"], ["2.5", "'2.5'", "'abc'", "none", "-1"]
SPELLED_MORES, NO_MORES = ["'true'"], ["1", "1 at the end", "none"]


def cases() -> Iterator[Case]:
    lasts = ["list", "204", "error", "list!", "204!", "error!"]
    totals = [None, "right", "one more", "one less", "a page's rows", "true"]
    mores = [None, "right", "true", "early", "false"]
    signs = [*itertools.product(totals, mores), *itertools.product(SPELLED_TOTALS + NO_TOTALS, mores[:2]), *itertools.product(totals[:2], SPELLED_MORES + NO_MORES), ("none", "none")]
    honest = [*itertools.product(totals[:2], mores[:2])]
    sizes = [(rows, 1) for rows in range(3)] + [(rows, 3) for rows in (0, 1, 3, 4, 5, 6, 7)]
    starts = [(0, 0), (1, 1), (0, 1), (1, 0), (2, 0), (2, 1)]
    for (rows, size), (start, first), (total, more), last, stop in itertools.product(sizes, starts, signs, lasts, (True, False)):
        if not (stop or total or more):
            continue  # nothing would end the pull, and dlt refuses it
        for cap in (None, "each", "later") if size > 2 and total in totals and more in mores else (None,):
            yield Case("offset", rows, size, cap, start, first, total, more, last, stop)
        if size > 2 and (total, more) in honest:
            yield Case("offset", rows, size, "first", start, first, total, more, last, stop)
        if start >= first:
            yield Case("page_number", rows, size, None, start, first, total, more, last, stop)
    for (rows, size), more, last, stop in itertools.product(sizes, mores + SPELLED_MORES + NO_MORES, ["nothing", *lasts], (True, False)):
        yield Case("cursor", rows, size, None, 0, 0, None, more, last, stop)
    for kind, (rows, size), last in itertools.product(("json_link", "header_link", "header_cursor"), sizes, ["nothing", *lasts]):
        yield Case(kind, rows, size, None, 0, 0, None, None, last, False)
    for kind, (rows, size) in itertools.product(("json_link", "header_link"), sizes):
        yield Case(kind, rows, size, None, 0, 0, None, None, "nothing", False, unsent=True)
    for (rows, size), (start, base, first), (total, more), last, stop in itertools.product(sizes, [(0, 0, 1), (1, 0, 1), (2, 0, 1), (1, 1, 0), (2, 1, 0)], honest, lasts, (True, False)):
        if stop or total or more:
            yield Case("page_number", rows, size, None, start, first, total, more, last, stop, base=base)
    for (rows, size), hole, last in itertools.product([(3, 1), *sizes], itertools.product((0, 1), ("list", "null", "error")), lasts):
        ranges = [Case(kind, rows, size, None, start, first, total, more, last, stop, hole=hole) for kind, (start, first), (total, more), stop in itertools.product(("offset", "page_number"), [(0, 0), (1, 1), (2, 1)], honest, (True, False)) if stop or total or more]
        cursors = [Case("cursor", rows, size, None, 0, 0, None, more, last, stop, hole=hole) for more, stop in itertools.product(mores[:2], (True, False))]
        links = [Case(kind, rows, size, None, 0, 0, None, None, last, False, hole=hole) for kind in ("json_link", "header_link", "header_cursor")]
        yield from (case for case in (*ranges, *cursors, *links) if case.gap.stop < rows)


class Pull(NamedTuple):
    """What one pull lands, and the total and has_more the API sent last, each as the value it spells."""

    landed: list[int]
    total: Any
    more: Any


def after(pull: Pull, row: int) -> bool:
    return row > max(pull.landed, default=-1)


def only_page(case: Case, pull: Pull) -> bool:
    """Whether the API sends an empty page, or none, in place of the one page there is."""
    return not pull.landed and case.last.endswith("!") and case.rows - case.began <= case.size


def none_sent(value: str | None, pull: Pull) -> bool:
    """Whether the settings do not name the total or has_more, or the pull ends at an empty first page that does not hold it."""
    return value is None or (value == "none" and not pull.landed)


def low(case: Case, pull: Pull, row: int) -> bool:
    """Whether `row` is past a total that is too low, and yet no lower than what the pull lands; the row before it too, from a start that is off by one."""
    if type(pull.total) is not int:
        return False
    end, off = pull.total * case.unit, case.kind == "offset" and case.first == 1 != case.start
    return len(pull.landed) <= end < case.right_total * case.unit and row >= end - off


def misnumbered(case: Case, pull: Pull, row: int) -> bool:
    """Whether `row` is in the last page, which the total leaves out under a `base_page` too low, or in one the pull starts after under one too high."""
    if case.base is None:
        return False
    if case.base < case.first:
        return type(pull.total) is int and row >= (case.right_total - 1) * case.size
    return row < case.began and not (type(pull.total) is int and pull.total > 1)


def cut_first(case: Case, row: int) -> bool:
    return case.cap == "first" and case.skipped + 2 <= row < case.skipped + case.size


def cut(case: Case, row: int) -> bool:
    """Whether `row` is one the API leaves out of a page after the first."""
    offsets = range(case.start + case.size, case.start + case.size * (case.rows + 1), case.size)
    return case.cap == "later" and any(row == max(offset - case.first, 0) + 2 for offset in offsets)


# What `builtin-sources.md` says a pull can miss, row for row of its table, as whether it is why the pull lacks `row`.
EXCEPTIONS: dict[str, Callable[[Case, Pull, int], bool]] = {
    "neither `total_path` nor `has_more_path`": lambda case, pull, row: none_sent(case.total, pull) and none_sent(case.more, pull) and (after(pull, row) or cut_first(case, row)),
    "`has_more_path` alone": lambda case, pull, row: none_sent(case.total, pull) and pull.more is False and after(pull, row),
    "`total_path`": lambda case, pull, row: low(case, pull, row),
    "`total_path` of one page": lambda case, pull, row: case.kind == "page_number" and type(pull.total) is int and pull.total == 1 and only_page(case, pull),
    "`base_page`": misnumbered,
    "`offset: 0`": lambda case, pull, row: case.kind == "offset" and case.start < case.first and type(pull.total) is int and row == case.rows - 1,
    "`offset` above 1": lambda case, pull, row: case.kind == "offset" and case.start > case.first == 1 and type(pull.total) is int and row == case.rows - 1,
    "`limit`": lambda case, pull, row: cut(case, row),
    "`stop_after_empty_page: false`": lambda case, pull, row: not case.stop and row in case.gap,
    "`params` under `json_link` or `header_link`": lambda case, pull, row: case.unsent and row >= case.size and row % 2 == 1,
    "`missing_is_empty`": lambda case, pull, row: case.last in ("204!", "error!") and only_page(case, pull),
}


def healthy(case: Case) -> bool:
    """Whether the API is right in all it sends and the settings suit it, so every row must land."""
    # An API whose empty first page leaves out a value the settings name, where the stop does not end the pull before that is read.
    unsaid = case.rows <= case.skipped and (case.total or case.more) and case.last in ("204", "error") and not (case.stop or (case.kind, case.last) == ("cursor", "204"))
    honest = case.total in (None, "right", *SPELLED_TOTALS) and case.more in (None, "right", *SPELLED_MORES) and case.cap is None and case.base is None and case.hole is None and not case.unsent and not case.last.endswith("!")
    return honest and not unsaid and (case.start == case.first or case.kind == "page_number" or (case.first == 0 and case.start > 1))


class DocsTests(unittest.TestCase):
    def test_the_reference_lists_each_way_a_pull_can_miss_rows_and_no_other(self):
        table = DOCS.read_text().split("| Setting | Rows are missed, and nothing shows it, where |\n|---|---|\n")[1].split("\n\n")[0]
        self.assertEqual([line.split(" | ")[0].removeprefix("| ") for line in table.splitlines()], list(EXCEPTIONS))


@unittest.skipUnless(AT_PINS, "needs the script's pins: " + ", ".join(PIN_MODULES))
class PagingTableTests(Support):
    def setUp(self) -> None:
        """What dlt and requests do around a page is most of a pull's time, so it is made once or left out; `RestApiTests` sends real requests."""
        self.rest_api = builtin("rest_api")
        patches = self.monkeypatch()
        session = self.rest_api.dlt_requests.Client(raise_for_status=False)
        patches.setattr(self.rest_api.dlt_requests, "Client", lambda **_: session)
        self.client = RESTClient(base_url="https://api.example.com", session=session.session)
        patches.setattr(RESTClient, "_send_request", self.send)
        patches.setattr(self.rest_api, "rest_api_resources", self.resources)
        patches.setattr(self.rest_api, "EMPTY_PAGES_MAX", 3)
        compiled = functools.cache(jsonpath.compile_path)
        patches.setattr(jsonpath, "compile_path", lambda path: compiled(path) if isinstance(path, str) else path)

    def resources(self, config: dict[str, Any]) -> list[Any]:
        """The one resource, as the pages dlt's client reads for it."""
        endpoint = config["resources"][0]["endpoint"]
        pages = self.client.paginate(
            endpoint["path"], method=endpoint["method"], params=endpoint["params"], data_selector=endpoint["data_selector"], paginator=endpoint["paginator"], hooks={"response": endpoint["response_actions"]}
        )
        return [itertools.chain.from_iterable(pages)]

    def send(self, request: Any, **_: Any) -> Any:
        self.requests += 1
        self.assertLess(self.requests, 50, "the pull does not end")
        status, body = self.case.answer(dict(parse_qsl(urlsplit(request.url).query)) | (request.params or {}))
        self.said |= body or {}
        response = requests.Response()
        response.status_code, response.url, response.request = status, request.url, request
        at = body and body.pop("next", None)
        if at and self.case.kind == "header_link":
            response.headers["Link"] = f'<https://api.example.com/x?at={at}>; rel="next"'
        elif at and self.case.kind == "header_cursor":
            response.headers["next"] = str(at)
        elif at:
            body["next"] = at if self.case.kind == "cursor" else f"/x?at={at}"
        response._content = b"" if body is None else json.dumps(body).encode()
        for check in request.hooks["response"]:
            check(response)
        return response

    def pull(self, case: Case) -> Pull | str:
        """The pull, or what it fails for."""
        self.case, self.requests, self.said = case, 0, {}
        try:
            landed = [row["id"] for row in self.rest_api.pull(dlt_sync_support.PullRequest(case.settings(), {"id": "number"}, None, True, False))]
        except dlt_sync_support.Refusal as refusal:
            self.assertEqual(refusal.code, "source-error", case)
            return str(refusal)
        total, more = self.said.get("total"), self.said.get("more")
        return Pull(landed, int(total) if case.total in SPELLED_TOTALS and total is not None else total, more == "true" if isinstance(more, str) else more)

    def test_every_row_lands_or_the_pull_fails(self):
        lost, refused, misread, met = [], [], [], set()
        for case in cases():
            pull = self.pull(case)
            if isinstance(pull, str):
                if healthy(case):
                    refused.append((case, pull))
                continue
            if (case.total in (*NO_TOTALS, "true") and pull.total is not None) or type(pull.more) is int:
                misread.append((case, pull))
            missing = set(range(case.skipped, case.rows)) - set(pull.landed)
            why = [{name for name, explains in EXCEPTIONS.items() if explains(case, pull, row)} for row in missing]
            met.update(*why)
            if missing and (healthy(case) or not all(why)):
                lost.append((case, pull))
        for name, found in (("lose rows", lost), ("are healthy and fail", refused), ("take what is no total or has_more", misread)):
            with self.subTest(name):
                if found:
                    self.fail(f"{len(found)} combinations {name}, such as\n" + "\n".join(f"{case}: {result}" for case, result in found[:: len(found) // 12 + 1]))
        self.assertEqual(met, set(EXCEPTIONS), "a way to miss rows that no combination meets")


@unittest.skipUnless(os.environ.get("DLT_CONTRACT_REQUIRED") == "1", "CI sets DLT_CONTRACT_REQUIRED=1, so that skipping the rest is a failure")
class RequiredTests(unittest.TestCase):
    def test_the_table_can_run(self):
        self.assertTrue(AT_PINS, "the pins in the script's header must be importable")


if __name__ == "__main__":
    unittest.main()
