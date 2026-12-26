---
"@malloy-publisher/skills": patch
---

The `dlt-sync` skill's `rest_api` source pages a list sorted by its cursor

`paginator="keyset"` reads an API that sorts by the `cursor` column and takes an inclusive start: each page starts at the last row of the one before. It needs `cursor`, `primary_key` and `paginator.limit`. A list that is not sorted, a start the API ignores or excludes, and a second (or a day, under `cursor_format: date` or for a `date` cursor) that fills a page fail the pull, because rows could be missing.

A `cursor` with a start past the first page, `paginator.page` above `base_page` or `paginator.offset` above 1, is now refused. Every pull left out the rows before it.

A `date` cursor's bounds are now sent a day wider on both sides, under every paginator. An API whose days are in another time zone could lose rows between two ranges.
