"""GitHub's REST API through dlt's `rest_api` source, paged by the `Link` header.

    settings: owner, repo   the repository, github.com/<owner>/<repo>
    secrets:  token         optional; a fine-grained read-only token

Streams: `issues` (merge by `id` on `updated_at`, pull requests dropped), `pull_requests` (replace, keyed by `id`) and
`commits` (merge by `sha` on `committed_at`, lifted from `commit.committer.date`). The API's timestamp fields are datetimes.

A limit of `commits`: a commit is found by its committer date, so one that reaches the branch after that date plus the lag (an old feature
branch merged late) is not pulled by a delta; only a full read sees it.
"""
from __future__ import annotations

import itertools
import json
import os
import re
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from typing import Any, Optional

import dlt
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import BasePaginator, HeaderLinkPaginator
from requests import Request, Response, Session

# The catalog's patterns, repeated because both go into a URL path.
OWNER = re.compile(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}")
REPO = re.compile(r"(?!\.{1,2}$)[A-Za-z0-9._-]{1,100}")
# What `dlt_sync.py manifest` publishes for this built-in, its patterns the ones above.
MANIFEST: dict[str, Any] = {
    "settings": {
        "owner": {"type": "string", "required": True, "pattern": f"^{OWNER.pattern}$"},
        "repo": {"type": "string", "required": True, "pattern": f"^{REPO.pattern}$"},
    },
    "secrets": {"token": {"required": False}},
    "streams": [
        {"name": "issues", "mode": "merge", "key": ["id"], "cursor": "updated_at"},
        {"name": "pull_requests", "mode": "replace", "key": ["id"], "cursor": None},
        {"name": "commits", "mode": "merge", "key": ["sha"], "cursor": "committed_at"},
    ],
}

# Stream name to the repository endpoint it reads.
PATHS = {"issues": "issues", "pull_requests": "pulls", "commits": "commits"}
# The API's own timestamp fields per stream, which dlt's detection used to type; `commits` has only the lifted `committed_at`.
TIMESTAMPS = {
    "issues": ("created_at", "updated_at", "closed_at"),
    "pull_requests": ("created_at", "updated_at", "closed_at", "merged_at"),
    "commits": (),
}
PER_PAGE = 100
# A read that gets no byte for this long fails (and is tried REQUEST_ATTEMPTS times in all); a slow answer that keeps arriving does not.
TIMEOUT_SECONDS = 30
REQUEST_ATTEMPTS = 3
FLOOR = datetime(2000, 1, 1, tzinfo=UTC)
ISO_STAMP = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:\d{2})")


# The child sets `mismatch` before this file runs: the refusal that fails the stream `type-mismatch`. Standalone it is a ValueError.
mismatch: Callable[[str], Exception] = globals().get("mismatch", ValueError)


def api_base() -> str:
    # Where the mock GitHub of the tests answers; nothing in the image sets it.
    return os.environ.get("GITHUB_API_BASE", "https://api.github.com")


def check(owner: Any, repo: Any) -> None:
    if not (isinstance(owner, str) and OWNER.fullmatch(owner) and isinstance(repo, str) and REPO.fullmatch(repo)):
        raise ValueError("github settings need an owner and a repo")


def _session() -> Session:
    """dlt's retrying session with this file's idle timeout; it raises nothing for a status, which its callers read."""
    return Client(request_timeout=TIMEOUT_SECONDS, request_max_attempts=REQUEST_ATTEMPTS, raise_for_status=False).session


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _endpoint(name: str, owner: str, repo: str, start: datetime | None, end: datetime | None) -> dict[str, Any]:
    params: dict[str, Any] = {"per_page": PER_PAGE}
    if name == "issues":
        # Ascending by update, so a range that ends before the present can stop at its first row past `end`.
        params.update(state="all", sort="updated", direction="asc")
    elif name == "pull_requests":
        params.update(state="all")
    if start:
        params["since"] = _iso(start)
    if end and name == "commits":
        params["until"] = _iso(end)
    return {"path": f"repos/{owner}/{repo}/{PATHS[name]}", "params": params}


def _before(row: dict[str, Any], field: str, end: datetime) -> bool:
    value = row.get(field)
    if value is None:
        # Ascending by the field, so a row without it has no place against the end of the range.
        raise mismatch("a row has no timestamp to place against the end of the range")
    try:
        return datetime.fromisoformat(value) < end
    except (TypeError, ValueError):
        raise mismatch("a row's timestamp cannot be placed against the end of the range") from None


def _identity(row: Any) -> Any:
    if isinstance(row, dict):
        found = next((row[key] for key in ("id", "sha") if key in row), None)
        return json.dumps(row, sort_keys=True, default=str) if found is None else found
    return repr(row)


class ListingContradiction(RuntimeError):
    """The server contradicted itself, so whether the listing is whole is unknown: a retryable `source-error`, never a success that commits what was read."""


class _Loop:
    """What fails a listing. GitHub ends one by leaving `rel="next"` off its last page, and a `next` page is never empty, never only the rows the page
    before it held, and never the URL just fetched: any of those is a server that contradicts itself (or, for a repeat, a whole page of items opened
    between two reads), and a retry later reads it right."""

    def __init__(self) -> None:
        self._last: set[Any] | None = None

    def check(self, response: Response, data: list[Any] | None, repeats: bool = True) -> None:
        """`repeats` is False for a page that re-reads the last one by design (`since` moved to the last page's own second)."""
        rows = {_identity(row) for row in data or ()}
        previous, self._last = self._last, rows
        if "next" not in response.links:
            return
        if not rows:
            raise ListingContradiction("github: a page with no rows still linked a next page")
        if repeats and previous is not None and rows <= previous:
            raise ListingContradiction("github: a page held only the rows of the page before it and still linked a next page")
        if response.links["next"].get("url") == response.url:
            raise ListingContradiction("github: a page linked itself as the next page")


class _LinkPaginator(HeaderLinkPaginator):
    """The `Link` header's `next`, checked by `_Loop`."""

    def __init__(self) -> None:
        super().__init__()
        self._loop = _Loop()

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        super().update_state(response, data)
        self._loop.check(response, data)


class _KeysetPaginator(BasePaginator):
    """Pages `issues` (updated, ascending) by moving `since` to the last row's stamp, so an issue that moves mid-read can't shift a page.

    A page wholly inside the anchor's second steps `page` instead, and an issue read earlier in that second that is updated out of it shifts the rest
    left, so the next offset page would skip one. Each offset page is held until the page before it is re-read and found unchanged, else the listing fails.
    """

    def __init__(self) -> None:
        super().__init__()
        self._anchor: str | None = None
        self._page = 1
        self._loop = _Loop()
        self._offset = False  # the response being read answers an offset step: its page never repeats the one before it, so `_Loop` checks it for repeats
        self._read: list[Any] = []  # the identities of the page last read at this anchor, as first read
        self._held: tuple[list[Any], list[Any], tuple[str | None, int, bool] | None] | None = None

    def init_request(self, request: Request) -> None:
        params = request.params if isinstance(request.params, dict) else {}
        self._anchor = params.get("since")
        params["page"] = self._page
        request.params = params

    def update_state(self, response: Response, data: list[Any] | None = None) -> None:
        if self._held is not None:
            self._verify(*self._held, data)
            return
        self._loop.check(response, data, repeats=self._offset)
        following = self._following(response, data)
        before, self._read = self._read, [_identity(row) for row in data or ()]
        if not self._offset:
            self._step(following)
            return
        # dlt builds the page's rows from `data` once this returns, so clearing it holds them until the re-read of the page before passes.
        self._held = (before, list(data or ()), following)
        if data is not None:
            data.clear()
        self._has_next_page = True
        self._page -= 1

    def _verify(self, before: list[Any], rows: list[Any], following: tuple[str | None, int, bool] | None, data: list[Any] | None) -> None:
        self._held = None
        if [_identity(row) for row in data or ()] != before:
            raise ListingContradiction("github: a row left the second a listing was paged through, so a page may have been skipped")
        if data is not None:
            data[:] = rows
        self._step(following)

    def _following(self, response: Response, data: list[Any] | None) -> tuple[str | None, int, bool] | None:
        """The next request's (`since`, `page`, whether it is an offset step), or None when the listing ends."""
        if "next" not in response.links or not data:
            return None
        last = data[-1].get("updated_at")
        try:
            stamp = datetime.fromisoformat(last)
            later = self._anchor is None or stamp > datetime.fromisoformat(self._anchor)
        except (TypeError, ValueError):
            raise mismatch("a row's updated_at cannot move the next page") from None
        # A page wholly inside the anchor's second can't advance `since`, so it falls back to the next offset.
        return (last, 1, False) if later else (self._anchor, self._page + 1, True)

    def _step(self, following: tuple[str | None, int, bool] | None) -> None:
        self._has_next_page = following is not None
        if following is not None:
            self._anchor, self._page, self._offset = following

    def update_request(self, request: Request) -> None:
        if self._anchor is not None:
            request.params["since"] = self._anchor
        request.params["page"] = self._page


def _unseen(rows: Iterator[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    """Drops a row re-read at the `since` second it was already yielded at (`since` is inclusive)."""
    stamp: Any = None
    ids: set[Any] = set()
    for row in rows:
        if row.get("updated_at") != stamp:
            stamp, ids = row.get("updated_at"), set()
        if row.get("id") not in ids:
            ids.add(row.get("id"))
            yield row


def _once(rows: Iterator[dict[str, Any]]) -> Iterator[dict[str, Any]]:
    """Each row by `id`, the first read kept: a replace generation has no key to absorb the row an offset shift repeats between two pages."""
    seen: set[Any] = set()
    for row in rows:
        if row.get("id") not in seen:
            seen.add(row.get("id"))
            yield row


def _dig(row: dict[str, Any], dotted: str) -> Any:
    value: Any = row
    for part in dotted.split("."):
        if not isinstance(value, dict):
            return None
        value = value.get(part)
    return value


def _datetime(value: Any) -> Any:
    if isinstance(value, str) and ISO_STAMP.fullmatch(value):
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            pass
    return value


def _datetimes(name: str, row: dict[str, Any]) -> dict[str, Any]:
    """The row with the stream's timestamp fields as datetimes, and every other field, a title that looks like a date included, as it came."""
    return {key: _datetime(value) if key in TIMESTAMPS[name] else value for key, value in row.items()}


def pages(name: str, owner: str, repo: str, token: str | None, start: datetime | None, end: datetime | None) -> Iterator[dict[str, Any]]:
    """The stream's rows in [start, end): `since` (and for commits `until`) go to the server, an issue's end is applied here."""
    from dlt.sources.rest_api import rest_api_resources

    # Pulls (created desc) and commits (date desc) take a change on a page already read, so offset paging can only repeat a row.
    client: dict[str, Any] = {"base_url": api_base(), "session": _session(), "paginator": _KeysetPaginator() if name == "issues" else _LinkPaginator()}
    if token:
        client["auth"] = {"type": "bearer", "token": token}
    config = {"client": client, "resources": [{"name": name, "endpoint": _endpoint(name, owner, repo, start, end)}]}
    rows: Iterator[dict[str, Any]] = iter(rest_api_resources(config)[0])
    if name == "issues":
        rows = _unseen(rows)
        if end:
            # Ascending by `updated_at`, so the first row at or past `end` is the end of the range.
            rows = itertools.takewhile(lambda row: _before(row, "updated_at", end), rows)
        rows = (row for row in rows if row.get("pull_request") is None)
    elif name == "pull_requests":
        rows = _once(rows)
    yield from rows


@dlt.source(name="github")
def github(owner: str = dlt.config.value, repo: str = dlt.config.value, token: Optional[str] = dlt.secrets.value) -> Any:
    check(owner, repo)

    @dlt.resource(name="issues", write_disposition="merge", primary_key="id")
    def issues(updated_at: Any = dlt.sources.incremental("updated_at", initial_value=FLOOR)) -> Iterator[dict[str, Any]]:
        for row in pages("issues", owner, repo, token, updated_at.start_value, updated_at.end_value):
            yield _datetimes("issues", row)

    @dlt.resource(name="pull_requests", write_disposition="replace", primary_key="id")
    def pull_requests() -> Iterator[dict[str, Any]]:
        for row in pages("pull_requests", owner, repo, token, None, None):
            yield _datetimes("pull_requests", row)

    @dlt.resource(name="commits", write_disposition="merge", primary_key="sha")
    def commits(committed_at: Any = dlt.sources.incremental("committed_at", initial_value=FLOOR)) -> Iterator[dict[str, Any]]:
        for row in pages("commits", owner, repo, token, committed_at.start_value, committed_at.end_value):
            stamp = _datetime(_dig(row, "commit.committer.date"))
            yield {**_datetimes("commits", row), "committed_at": stamp if isinstance(stamp, datetime) else None}

    return issues, pull_requests, commits
