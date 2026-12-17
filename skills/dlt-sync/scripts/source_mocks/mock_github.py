"""A small GitHub REST stand-in: a repository, and list endpoints that page by `Link` header and record their queries."""
from __future__ import annotations

import json
from collections.abc import Callable
from urllib.parse import urlencode

from .served import Served


def serve(
    rows: dict[str, list[dict]],
    token: str | None = None,
    after_request: Callable[[str, int, list[dict]], None] | None = None,
) -> Served:
    """`rows` maps an endpoint (`issues`, `pulls`, `commits`) to the rows it serves.

    `issues` honours `since` (inclusive, by `updated_at`) and `sort=updated&direction=asc`; the others serve their rows
    as given. `after_request(endpoint, n, rows)` runs after the nth listing response is built, and may edit the live rows
    (for instance to move an issue's `updated_at` mid-read).
    """
    seen: list[dict] = []

    def reply(status: int, body: object, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
        return status, headers or {}, json.dumps(body).encode()

    def respond(path: str, query: dict[str, str], headers: dict[str, str]) -> tuple[int, dict[str, str], bytes]:
        if path == "/__seen":
            return reply(200, seen)
        if token is not None and headers.get("Authorization") != f"Bearer {token}":
            return reply(401, {"message": "Bad credentials"})
        parts = path.strip("/").split("/")
        if len(parts) == 3 and parts[0] == "repos":
            return reply(200, {"id": 4242, "name": parts[2]})
        endpoint = parts[3]
        seen.append({"endpoint": endpoint, **query})
        page, size = int(query.get("page", 1)), int(query.get("per_page", 30))
        served = rows[endpoint]
        if endpoint == "issues":
            # Compared as text: stamps are uniform `Z` seconds, and the tests' malformed stamps must still sort.
            stamp = lambda row: str(row.get("updated_at") or "")  # noqa: E731
            if "since" in query:
                served = [row for row in served if stamp(row) >= query["since"]]
            if query.get("sort") == "updated":
                served = sorted(served, key=stamp, reverse=query.get("direction") == "desc")
        link = {}
        if page * size < len(served):
            link["Link"] = f'<http://{headers["Host"]}{path}?{urlencode({**query, "page": page + 1})}>; rel="next"'
        response = reply(200, served[(page - 1) * size : page * size], link)
        if after_request:
            after_request(endpoint, len(seen), rows[endpoint])
        return response

    return Served(respond)
