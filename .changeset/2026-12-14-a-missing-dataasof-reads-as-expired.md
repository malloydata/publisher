---
"@malloy-publisher/server": minor
---

A stored table with no `dataAsOf` reads as expired, never fresh

**[breaking] A bound stored table whose manifest entry has no `dataAsOf`, or one that does not parse, is now aged from the epoch.** Under a declared `freshness.window=` or `freshness.max=` it is past its bound at once, so its source answers live under `fallback="live"` and is refused (409 `SOURCE_REFUSED`, `load-table-expired`) under `fallback="refuse"`. Before, only a `refuse` table read so: a `live` table with a window and no anchor was served as fresh forever, never stale and never expired. A table with no window and no max is unchanged: it never expires.

**Who is affected:** a host that binds a manifest without `dataAsOf` on a table that declares a window or max. **What to do:** send `dataAsOf` on every entry you bind (a standalone run already writes it). See [docs/freshness.md](https://github.com/malloydata/publisher/blob/main/docs/freshness.md).

Upgrade-guide row (docs/upgrading-to-0.26.md, section 2, API clients and hosts; the guide does not exist yet, so the row is carried here for the guide audit): `dataAsOf` missing or unparseable on a bound stored entry with a window or max | read as fresh (`live`) or expired (`refuse`) | read as the epoch: expired, so `live` answers live and `refuse` refuses | send `dataAsOf` on every bound entry.
