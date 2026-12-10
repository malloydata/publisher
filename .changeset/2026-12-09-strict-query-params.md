---
"@malloy-publisher/server": minor
---

BREAKING: a malformed `includeLoading`, `offset` or admin `limit` answers 400

**[breaking] Every boolean, integer and page-size query parameter is read by one strict rule, as `?reload=` already was, and a value it cannot read answers 400 quoting it.** Three parameters guessed instead:

- **`GET /status?includeLoading=`** read anything but `true` as `false`, so `?includeLoading=1` silently left loading packages out. Only `true` and `false` are accepted now.
- **`?offset=` on a materialization list** (`GET …/packages/{pkg}/materializations`, and the legacy `/projects/…` route) read `abc`, `-1` or `1.5` as no offset and answered the first page. It now takes base-10 digits only.
- **The admin listener's `?limit=`** (a table's loads, a catalog's snapshots) accepted any number JavaScript reads, so `0x10` was 16 and `1e2` was 100. It now takes base-10 digits from 1 to 1000 (400 `INVALID_REQUEST` otherwise, quoting the value), and an empty `?limit=` reads as absent (100), as on every other list.

An empty value reads as absent on every one of them, as before for `limit`.

**Who is affected:** a client or script that sends `includeLoading=1`, a non-numeric or negative `offset`, or a hexadecimal or exponent `limit`. **What to do:** send `true`/`false` and plain base-10 numbers. See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).
