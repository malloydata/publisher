# The built-in sources and their manifest

`builtin:<name>` is `scripts/sources/<name>.py`, a source Publisher ships. Only `sync`, the child a Publisher host will run (`contract.md`), opens one, and nothing in Publisher starts that child yet. `check` and `run` take your own `<file.py>:<source>`.

## The sources

| Name | Takes | Yields |
|---|---|---|
| `url` | one file over `https`. Its address is `url` (no user, password, query or fragment), or the secret `url` when it carries a token: send one, not both. Also `format` (`csv`, `parquet`, `xlsx`, `json`), `options.header`, `options.delimiter`, `options.sheet`, `options.skip`, and `params` (the first request's query) | one stream, `file`: replace, no key |
| `rest_api` | one JSON API request and its pages. Each key is in `docs/ingest-design.md`, Appendix L | one stream, `rows`: replace, or, with `cursor` and `primary_key`, merge |

`url` takes a `url` credential; `rest_api` takes `bearer`, `api_key`, `http_basic` or `oauth2_client_credentials`. The credential holds how its secret is sent and which hosts it reaches.

An `oauth2_client_credentials` token is asked for once a pull, and again when it nears its end. The token endpoint's `400`, `401` or `403`, or an answer with no token, is `credential-rejected`; its `404` is `source-inaccessible`; a rate limit, any other failure and an answer over 1 MiB are `source-error`. A `401` from the API is `source-error` once it has answered a request with that token with a `2xx` in the same pull, since the next pull asks for a new one.

Only the declared columns are staged, each converted to its type (`contract.md`, Types); a preview stages every field. No zone is guessed: declare a time with an offset `timestamptz` and one without `timestamp`. An Excel time has none.

## `url`

The format is `format`, else the path's extension (`.csv`, `.parquet`, `.xlsx`, `.json`, `.ndjson`, `.jsonl`), else the content type. CSV and JSON are UTF-8. JSON is one array of objects, or one object per line; a wrapper object is not read. A duration is seconds as a `number`, and is refused when a double cannot hold it exactly. A name that repeats another as dlt normalises names (`a__b` and `a_b`, `Amount` and `amount`, `id` twice) takes a suffix; a pull whose type declares the column both would be fails `type-mismatch`, so rename one in the file. A key repeated inside one JSON object is its last value.

**A `string` column is the source's text.** A CSV field lands exactly as the file writes it: `1.10`, `00501`, `NA` and `true` stay as they are, and a blank field is `''`. An empty line is no row, so in a file of one column a blank value is left out unless it is written `""`. A JSON or Excel value that is not text is converted by itself, whatever the other rows hold: a nested value to JSON text, a boolean to `true` or `false`, a time to ISO 8601. A JSON number is its value, so `1.10` is `1.1`.

**Any other CSV column is typed over the whole file.** A blank field and the usual spellings of null (`NA`, `null`) are NULL. Integers past 2^53 or with a leading zero are text, so declare such a column `string`. A preview shows a column of any format as the type its values suit, and one it calls `string` as a pull would land it.

**A file that is not whole, or not the one the type describes, fails.** A file with none of the declared columns is `type-mismatch`, and so is a JSON file with a row that has none; a preview of one shows what it has. A CSV that ends inside a quoted field, and a JSON `NaN` or infinity, are `source-error`. So is a download that stops early, where its length, its chunks or its compression says so. A response with none of the three can't be checked: whatever arrives is taken for the file.

**An Excel formula lands the value saved beside it.** Excel saves one; a program that writes a workbook usually does not, and such a cell is NULL until the workbook is opened and saved in Excel. A row in which every cell is one reads as a blank row, and is left out.

The file is downloaded whole, then read in pieces. Only a `200` is the file, after at most 5 redirects, each to `https`. A `401` is `credential-rejected`; a `404`, or a `403` that is no rate limit, is `source-inaccessible`; anything else, a `429` and a `5xx` included, is `source-error`, and the next run is the retry. A connect has 10 seconds and a stalled read 60; a slow download has no total limit.

| Limit (`stream-too-large` past it) | |
|---|---|
| file | 512 MiB on the wire and decoded; 300 columns |
| `json` | 16 MiB for one value |
| `parquet` | 16 MiB footer. A row group is decoded whole |
| `xlsx` | 512 MiB unzipped, 2^20 rows, 2^25 cells; 64 MiB each for the shared strings and styles parts |
| memory | 3 GiB of address space, on Linux only |

## `rest_api`

A pull lands every row the API gives for the range, or fails, except that `maximum_page` and `maximum_offset` cut it short, and except in the cases in the table below and those under [Rows `keyset` can miss](#rows-keyset-can-miss). Neither maximum goes with a `cursor`: the next pull can start after rows it left out. A page holds at most 128 MiB decoded. A page or cursor the API repeats, and more than 1,000 empty pages in a row, fail it.

**However a pull stops, it is held to the newest `total_path` and `has_more_path` the API sent.** That covers a short or empty page, a `204`, a `has_more_path` that reads false, and no next cursor or link. The pull fails `source-error` when `has_more_path` last read true, when the total is above the row or page it reached, and when the total is below the rows read. A page that leaves a value out does not clear it, and an empty page is not one reached, whatever `stop_after_empty_page` says.

`total_path` counts rows under `offset`, and pages under `page_number`, over the whole range and not this page. It is a whole number of zero or more, or text of its digits: anything else fails the pull, `2.5` and a boolean included. Each page must hold it, except that an empty one that ends the pull may leave it out or send `null`. `has_more_path` is true or false, or text such as `"true"`, and never a number. If the API counts one page too many, or rows it does not send, leave `total_path` out. `paginator.offset: 1` means that the API counts rows from 1. A larger one skips the rows before it, as a `page` above `base_page` does. With a `cursor` either is refused (`pipeline-invalid` in a tag), since every pull would skip them.

Rows can still be missed where the API leaves out or gets wrong what would show it, or a setting does not match the API:

| Setting | Rows are missed, and nothing shows it, where |
|---|---|
| neither `total_path` nor `has_more_path` | an empty page, no next cursor or link, or a first `offset` page the API caps comes before the end. With `stop_after_empty_page` on, an empty first page that leaves out, or sends `null` for, every one of the total and has_more the settings name reads as an empty range too. Give the one the API sends, and set `limit` to its documented maximum |
| `has_more_path` alone | it reads false before the end |
| `total_path` | the total is not exact: one the API caps, one that counts this page's rows, or a `page_number` total that is the last page's number counted from 0. The pull ends where the total does |
| `total_path` of one page | the first `page_number` page is empty: that reads as an empty range |
| `base_page` | it is not the number the API gives its first page, so the total is held to the wrong page. Too low, the total ends the pull a page early. Too high, it starts a page late, and only a total of two pages or more fails it |
| `offset: 0` | the API counts from 1 and reads 0 as 1, as SCIM does, so each later page starts a row early and the last row can be left out. Set `offset: 1` |
| `offset` above 1 | the API counts from 1: the total is read as counting from 0, so the last row can be left out |
| `limit` | the API cuts a later page short, after a full one: the short page is taken as the end, or as rows the API hides. Keep `limit` low enough that it cuts none |
| `stop_after_empty_page: false` | an empty page comes before the last one: it is read past, and the rows the API left out of it are lost. `cursor` does this by default, and `header_cursor`, `header_link` and `json_link` always do, though you never set it. Under `missing_is_empty`, a `null` list, or an error body that still comes with every value the settings name and the next cursor or link, is such a page |
| `params` under `json_link` or `header_link` | the API's next link leaves one out, such as `state=all`. The link is followed as given, so each later page has the API's default for it |
| `missing_is_empty` | the first page is an error body with no list, or a `204`: that reads as an empty range, and can empty a `replace` table. The row allowance (`contract.md`, Commit) refuses that only for a table of over 100 rows |

**`offset` and `page_number` can miss a row that moves to a page already read while they page.** A `total_path` that falls during a pull fails it, and the next run is the retry; nothing else shows it. Under `page_number` the total counts pages, so it falls only when a whole page goes. A row added while they page can move another onto the next page, and that one lands twice: set `primary_key`, and one is kept. Use the API's own cursor if it has one. Else sort by what never changes, such as the created time or the id, and never by the time of the last update; for a list the API sorts by that time, use `keyset`.

**`keyset` pages by the `cursor` column.** Use it for an API that sorts its list by that column, oldest first, and takes an inclusive start: `updated_since` with a sort by `updated_at`. Each page starts at the last row of the one before, rounded down to a unit of `cursor_format`, in the same `cursor_param` or `{incremental.start_value}` that holds the range's start. It needs `cursor`, `primary_key` and `paginator.limit`, which is 2 or more and whose parameter is `limit` unless `paginator.limit_param` or `paginator.limit_body_path` says otherwise.

- Every request sends a start, since an API may answer one that has none with its newest rows only. With no boundary the first start is 1970-01-01, in either form, and an API that refuses so old a start fails the pull.
- A short page does not end the pull. A page that brings nothing new does, once one more request, from the next unit, proves that no row follows; that request is left out where it can show nothing. Under `date` and `unix_ms` it can bring back only rows already read, which proves nothing of later ones, so one more goes out, from the next day or whole second. Under `date` that start can be tomorrow.
- A row with no cursor value has no place in the list, and fails the pull `type-mismatch` if a page holds it.
- A cursor that the API shows only to the minute, or a `timestamp` it shows in its own zone, does not suit `keyset`: use another paginator.

These fail the pull `source-error`:

| The pull says | What to do |
|---|---|
| the list is not sorted by the cursor, oldest first | ask the API for that sort, in `params` or `json` |
| the API ignores the start of the range | check where the start goes, and `cursor_format`. For a `date` cursor, use `cursor_format: date`: under `rfc3339` and `unix` this also fails an API whose days start later than UTC's. A cursor shown only to the minute, or a `timestamp` shown in a zone behind UTC, fails the same way: use another paginator |
| a page holds no row of the page before | run again, since the row may have changed between the two requests. If it repeats, the API's start is exclusive, its `date` starts later than UTC's, or it shows a `timestamp` in a zone ahead of UTC, so use another paginator |
| a second, millisecond or day holds at least a full page of rows | raise `paginator.limit` to the API's maximum, or use a finer `cursor_format`, or run again if rows arrived during the pull. `date`, or a `date` cursor in any format, makes a whole day one unit, so a day must hold fewer rows than `limit` |

### Rows `keyset` can miss

**Set `paginator.limit` to the API's documented maximum**, since most of these need an API that sends fewer rows than it was asked for. Nothing shows that these rows are missing:

- Rows dated before 1970, or at its first instant under `unix` and `unix_ms`, on a pull with no boundary. Under any other paginator a start written as `{incremental.start_value}` leaves out the ones before 1970 too.
- Rows with no cursor value, which an API usually leaves out once a start is sent. To land them on a first pull, use another paginator with `cursor_param`, which sends no start then, and no end bound.
- Rows past the API's cap, where the last page falls in one unit, the API caps it below `limit`, and nothing in the range follows that unit. For an API that shows or compares whole seconds that unit is a second under `unix_ms` too. Where an API cuts pages by size, any page can be that one, not only the first.
- With such a page under `date`, or for a `date` cursor, rows of the day after it too, where the API's days are not UTC's.
- Rows of a full page that an API filters after it pages, where that page would be the last.

### The cursor

**A cursor from the last row.** For an API that takes the last row's id as its cursor and sends no next one, set `paginator.cursor_path="data[-1].id"` and `paginator.has_more_path`, since the last page has a last row too.

**`cursor` is the time a row last changed.** Under a `created` cursor, a row edited after it landed is never read again. A row that first appears more than an hour after its cursor time is never read either: for such an API leave `cursor` out, and the table is replaced whole. The start is sent one unit of `cursor_format` early, since an API may give only what comes after it. Under `date`, and for a `date` or `timestamp` cursor in any format, both bounds are also sent a day wider, since an API may read a day, or show a day or a time with no offset, in its own zone, so an end can lie up to two days past the run's time. The child drops the rows outside the range. An API that refuses an end in the future passes the first pull, which sends no `cursor_end_param` for its last range, and fails the next: leave `cursor_end_param` out. A pull with no boundary whose rows all lack a cursor value is `type-mismatch`.

Appendix L says how to choose `data_selector`, the paginator and the cursor.

## Adding a source

A file `scripts/sources/<name>.py` is `builtin:<name>` (`[a-z][a-z0-9_]*`). `url.py` and `rest_api.py` are the examples. It defines:

- `MANIFEST`: `auth`, the credential types it takes; `settings`, a rule per key (`type` and `required`, then as needed `enum`, `pattern`, `maxLength`, `minimum`, `properties`, `additionalProperties`, `propertyNames`, `valueKey`, `default` or `defaults`, `role`), whose `pattern` must match the whole value; `secrets`, each with `required`; `streams`, exactly one, with `name`, `mode`, `key` and `cursor`; and optionally `atLeastOne`. One setting has `role: "address"`.
- `plan(settings)`: a `dlt_sync_support.StreamPlan(mode, key, cursor, ends)`, refusing settings that only fail together. `plan({})` answers the manifest's stream.
- `pull(request)`: yields the rows, as dicts or Arrow batches. `request` has `settings`, `columns` (name to type), `window` (`[from, to)`, or None), `send_end`, `preview` and `session`. Make every request through `request.session.open(...)`, which adds the credential and holds it to its hosts.

The child checks a run's settings and secrets against `MANIFEST` before `plan`: a null or blank value is unset, an undeclared key is refused, and a missing required secret is `credential-rejected`. Raise `dlt_sync_support.mismatch(what)` for a value that does not fit, or `dlt_sync_support.Refusal(message, fix, code)`; call `dlt_sync_support.staging_check()` while downloading. A new dependency goes in the script's header, `dlt_sync.py.lock` and `requirements.lock.txt`.

## The manifest

`dlt_sync.py manifest` prints `{"schema": 1, "builtins": [...]}`: each source's `MANIFEST` under its `name`. `scripts/sources/manifest.json` is that output, committed, and a test holds the two equal. After a change, regenerate it:

```bash
uv run <skill>/scripts/dlt_sync.py manifest > <skill>/scripts/sources/manifest.json
```
