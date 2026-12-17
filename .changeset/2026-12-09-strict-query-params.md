---
"@malloy-publisher/server": minor
---

BREAKING: a malformed or empty `includeLoading`, `limit` or `offset` answers 400

**[breaking] Every boolean, integer and page-size query parameter is read by one strict rule, as `?reload=` already was, and a value it cannot read answers 400 quoting it.** Three parameters guessed instead:

- **`GET /status?includeLoading=`** read anything but `true` as `false`, so `?includeLoading=1` silently left loading packages out. Only `true` and `false` are accepted now.
- **`?offset=` on a materialization list** (`GET …/packages/{pkg}/materializations`, and the legacy `/projects/…` route) read `abc` or `-1` as no offset and answered the first page, and read `1.5` or `5x` as their leading whole number (`1`, `5`). It now takes base-10 digits only.
- **The admin listener's `?limit=`** (a table's loads, a catalog's snapshots) accepted any number JavaScript reads, so `0x10` was 16 and `1e2` was 100. It now takes base-10 digits from 1 to 1000 (400 `INVALID_REQUEST` otherwise, quoting the value).

**[breaking] An empty value is a 400 for every boolean and integer query parameter alike, quoting the value back.** Such a parameter is either absent or carries a value it can read. Other parameters keep their rules: an empty `?versionId=` still names no version, so `latest`. The one that changes is a materialization list's **`?limit=`** (empty), which read as no limit and now answers 400; an empty `?offset=` now answers 400 too, as an empty admin `?limit=` and an empty boolean such as `?includeLoading=` or `?reload=` already did.

**Who is affected:** a client or script that sends `includeLoading=1`, a non-numeric or negative `offset`, a hexadecimal or exponent `limit`, or an empty `limit=` or `offset=` (a client that writes an unset value as an empty one). **What to do:** send `true`/`false` and plain base-10 numbers, and leave out a parameter you do not set. See [docs/upgrading-to-0.24.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.24.md).
