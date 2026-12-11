# The contract with Credible

The rules `scripts/dlt_sync.py` applies, copied from Credible's sync runner so that what loads here loads there. A rule changes only when the runner does, so check this file against the runner before you rely on it for a release.

## Pins

`dlt==1.33.0` and `pyarrow==26.0.1`, as in the script's header. Under another interpreter the script warns on a different version and refuses a pyarrow below 19, which has no JSON type.

## The rules

| Rule | Credible | This tool |
|---|---|---|
| Destination | `batch_size=0`, Parquet, `snake_case` names, `max_table_nesting=0`, `skip_dlt_columns_and_tables=True`, `max_parallel_load_jobs=2` | The same. |
| Extract | The rows go through a `dlt.resource(rows, name=stream, write_disposition="append")`, so no column type hint applies except `json` on a `pa.json_()` column (the runner wraps Arrow pages in `_json_hinted` and passes the stored schema) | The same, over your resource with its `add_map`, `add_filter` and the window applied. The window replaces the incremental's own settings except its cursor; a row whose cursor is NULL or missing loads, as in Credible. A warning names any column you gave a type hint. |
| Environment | Telemetry off, `LOAD__DELETE_COMPLETED_JOBS=true`, workers 1, 1 and 2 | The same, plus `LOAD__RAISE_ON_FAILED_JOBS=true`, which the environment pins over your `.dlt/config.toml` so a refused file can never become a partial load, and `DLT_PROJECT_DIR` set to the source's directory so its `.dlt/` applies. The log level is `CRITICAL`, where the runner uses `ERROR`, so a failure prints once with its fix. |
| Types within a run | Schema contract `{"data_type": "freeze"}`: a bigint and then `"ten"` or `1.5` is refused, `"12"` is coerced | The same. A variant column (`__v_`) is refused as well. |
| Types across runs | The stored schema freezes them, so a change is refused before upload | Publisher decides, by its own widening rule. See the first gap below. |
| `_dlt_id`, `_dlt_load_id` | Rewritten out of each file | The same. |
| JSON columns | Nested values are an Arrow JSON column. The runner's url source turns each Arrow struct, list or map column into one compact JSON text column, after decoding every dictionary to its values | The same for every source, with the runner's text: compact separators, `ensure_ascii=False`, bytes as base64, NaN and infinity as null, and a top-level map column as an object (a map inside a struct or list stays a list of `[key, value]` pairs, as the runner writes it). A `pa.json_()` column is accepted, but see gap 4 for which pages the runner hints. |
| Column cap | 300 per file (`limits.maxColumns`); a file carries every stored column, so the count includes every column the stream ever had | 300, counted as the table's columns plus this run's new ones; a nested column is one. `check` has no table, so it counts this run's. |
| Spec | A merge needs a key and a cursor. A replace takes no cursor and an optional key. The cursor type is `timestamp` or `unix_seconds`. A key has at most 16 columns. | The same. The cursor's values must be datetimes or ints; an int cursor is unix seconds. Also refused: `merge_key`, the `scd2` and `insert-only` strategies, a dynamic table name, a transformer, and an incremental whose cursor is not a top-level column. |
| Identifiers | Streams, keys, cursors and columns match `^[a-z_][a-z0-9_]{0,62}$`. A sync matches `^[a-z][a-z0-9_]{0,62}$`. | The same, after snake_case. A renamed field is reported. |
| Reserved syncs | `main`, `memory`, `system`, `temp`, `information_schema`, `pg_catalog`, `materialized`, `staging`, and the database's name | The same, with the catalog's name for the database's. |
| Range | Starts one hour (LOOKBACK) before the previous run's `covered_through`, ends at the extraction start, and begins at 2000-01-01 with no history. Half-open. | Starts at the newest load's `cursorMax` minus one hour (3600 seconds for `unix_seconds`) and ends now. `cursorMax` is always below the previous run's end, so this window contains Credible's. `--start` and `--end` override. |
| Bounds | All digits (unix seconds) or ISO 8601 with an offset | The same. `--start` and `--end` must be in the same form. |
| Load body | `mode`, `key`, `objects` (appended as each file finishes), `commitMessage`, then `cursor` (merge) or `maxDeletedRows` (replace). The `Idempotency-Key` is stable per logical load. | The same, with the objects in the order the files finished staging. `commitMessage` is `dlt-sync <run> <stream> cursor=<col>` (a replace has no `cursor=`). The key is `<run>:<stream>`, sent again once after a 5xx or a lost reply. |
| Replace guard | The allowance is `max(100, before / 5)`, integer division, where `before` is the newest load's `rowCount`. A keyed replace sends the allowance as `maxDeletedRows`. A keyless one refuses a net shrink past the allowance, and otherwise sends `maxDeletedRows = before`, because a keyless replace counts an edit as a delete plus an insert. | The same. |
| Empty replace | Never sent. Over the allowance it is refused; at or under it nothing loads. | The same: `ROW_DROP_GUARD`, or "nothing loads". |

**A repeated key keeps an arbitrary row, locally and in Credible.** A key repeated within one run keeps one of its rows, not necessarily the last: dlt stages files in no fixed order, and Credible's runner lists them in the order they finish. Give each key one row per run.

Left to Publisher, which refuses them with `LOAD_COLUMN_MISMATCH`: a missing or NULL key, and a missing cursor column.

### The cursor's type

The first that applies:

1. The form of `--start` and `--end`: all digits is `unix_seconds`, ISO 8601 with an offset is `timestamp`. The two in different forms are refused.
2. The newest stored load, when its commit message names the same cursor and it has a `cursorMax`: an integer cursor type is `unix_seconds`, a timestamp or date is `timestamp`. A bound form that contradicts it is refused, naming both. Give the bounds in the stored form, or reset the sync.
3. An int `initial_value` on your incremental.
4. Otherwise `timestamp`.

So an int cursor with a plain `dlt.sources.incremental("ts")` and a first run needs `initial_value=0`, or `--start` as digits. `initial_value=0` only picks the cursor's type: the window still starts at 2000-01-01. A naive datetime cursor is read as UTC and is always a timestamp with time zone downstream.

## Known gaps

Documented, not mirrored.

1. **Local refuses what Credible's coercion accepts.** Credible's frozen schema lets dlt convert a value into the stored type. Publisher's rule for widening a column is narrower, so a run that Credible would coerce is refused here with `LOAD_COLUMN_MISMATCH`: integers into a DOUBLE column, integers or booleans into TEXT. A lossless widening into the table's type is accepted, as dlt's coercion accepts it. When a run widens a column's type in the table, the run prints "Credible may refuse this run", because Credible's runner freezes a column's type. That line needs a Publisher whose load response carries `columnsWidened`, which this skill lands after; on a Publisher released before it the run says once that the widening report is unavailable. Plain strings into a JSON column are refused on both sides: dlt's freeze contract refuses them in Credible's runner, which classifies it `SCHEMA_CONTRACT`.
2. **Local is more lenient on a backfill.** Credible's first run, or one more than 7 days behind, pulls eight ranges and types each separately, and refuses a column that two ranges type differently. This tool pulls once, so it cannot show that refusal.
3. **Local is stricter on a table with rows but no listed load.** Credible's `rowCountOfLatestLoad` answers 0 there, so it sends the allowance of 100 for a keyed replace and 0 for a keyless one. This tool cannot guard that replace, so it refuses and asks you to `reset` the sync.
4. **Nested Arrow columns are converted here, and only for one Credible source.** A ported source that yields Arrow struct, list or map columns must convert them the way the url source does (`_dense`, then `_nested_to_json`); the runner does not convert them for other sources (its generic `_json_hinted` passes nested Arrow through), so a stream that loads here can fail there. A ported source must also yield `pa.json_()` columns on `RecordBatch` pages: the runner hints json only there, and a `pa.Table` page fails in dlt as an unsupported `extension<arrow.json>` type, where this tool accepts both. In the runner: `url.py` and `ranges.py`.
5. **Local has no memory or row-size limits.** A range runs in a 4 GiB box and a url range is capped at 3 GiB of address space; a range the kernel kills, or that runs out of memory, reports `STREAM_TOO_LARGE`, and the url source refuses one row whose nested columns pass 16 MiB. A source that buffers large pages, or yields a huge row, can load here and fail there. In the runner: `ranges.py`, `__main__.py` and `url.py`.

Not mirrored, being internal or about scale: the runner's input and manifest, its write-once pool, byte windows, several ranges per stream, the source-account pin, and the catalog YAML.

## A load copies its rows

A load reads each Parquet object with `read_parquet` and copies its rows into the table, so a staged file can be deleted once the load answers 2xx. The tool deletes them then, and keeps them after any failure that follows staging, for inspection, naming the directory: `<dataPath>/dlt-sync-staging/<sync>/<run>/`. A file that will not delete after a committed load is a warning, and the stream still succeeds. The directory's hyphen keeps it out of DuckLake's namespace: a table's files live at `<dataPath>/<schema>/<table>/`, and a schema name has no hyphen. `reset` removes `<dataPath>/dlt-sync-staging/<sync>/` when the catalog's data path is local. A catalog's `objects` must be absolute local paths under its `dataPath`.

## Refusals

A Publisher refusal prints `error: stream <name>: Publisher refused it: <status> <reason>: <message>` and a `fix:` line. Read `reason`: `code` in the body is the HTTP status.

| Reason | Status | Cause | Fix |
|---|---|---|---|
| `LOAD_COLUMN_MISMATCH` | 422 | The rows do not fit the table. `detail` names the `column` and the `violation`: `type_change` (the table's type and this run's differ), `null_key` or `missing_key`, `missing_cursor` or `cursor_type`, `reserved_name`, `case_collision` or `no_columns`, `not_null` or `missing_column` | For a type change, cast the column back in an `add_map`, or `reset` the sync to rebuild its tables; when `detail` has no table type, either two objects of one run disagree (make the column one type in an `add_map`) or the table cannot widen the column to this run's type (`reset` the sync). For a key, fix the source or the `primary_key`. For a cursor, make it an integer or a timestamp in an `add_map`. For a name, rename the field. For `not_null` (a NULL in a NOT NULL column, or no value for one), give every row a value. For `missing_column`, add the column back in an `add_map`, or reset. |
| `LOAD_DELETE_LIMIT_EXCEEDED` | 422 | A replace would delete more rows than `maxDeletedRows` allows | Check the source. Reset the sync if the shrink is right. |
| `OBJECT_UNREADABLE` | 422 | Publisher could not read a staged file | Run again, which stages fresh files; the kept ones, under `<dataPath>/dlt-sync-staging/`, are for inspection. |
| `OBJECT_OUTSIDE_DATA_PATH` | 400 | A staged file is outside the catalog's `dataPath`, or is a `file://` URL | Use a catalog whose data path is a local directory this machine writes. |
| `LOAD_TOO_LARGE` | 422 | The load outgrew the DuckDB session's memory or temp directory | Give the stream a `primary_key`, narrow the window with `--start` and `--end`, or raise `PUBLISHER_ADMIN_MEMORY_LIMIT` and `PUBLISHER_ADMIN_MAX_TEMP_DIRECTORY_SIZE`. |
| `LOAD_BUSY` | 503 | Another load into the table is running, or (`detail.cause` `slot`) no load slot on the server freed within 60 seconds | Wait for it, then run again. |
| `LOAD_IN_PROGRESS` | 409 | The resend of a load found its first send, or an earlier write to the table, still running after a 30-second wait | Wait for it, then run again. |
| `LOAD_FILES_LOST` | 424 | Files the table needs are missing from storage | The table's files are missing from storage: drop that table (`DELETE /catalogs/<c>/schemas/<s>/tables/<t>` on the admin API) or `reset` the sync, then run again. |
| `LOAD_CONFLICT` | 409 | Another request changed the table while the load ran; nothing was written | Run again. |
| `SCHEMA_IS_DESTINATION` | 409 | A storage destination of an environment on this server builds into the sync's schema | Use another sync name or catalog. |
| `TABLE_OWNED_ELSEWHERE` | 409 | The stream's table carries the ownership mark of a materialization build, so a package may serve it | Use another sync name or catalog. To drop the build's table, use the package's drop route on Publisher's serving API; the admin API's table `DELETE` does not check whether a package serves it. |
| `IDEMPOTENCY_KEY_REUSED` | 409 | The load's key was used for a different request | Run again; a new run gets new keys. |
| `CATALOG_DATABASE_NOT_CONFIGURED` | 503 | Publisher has no `PUBLISHER_ADMIN_CATALOG_DATABASE` | Start Publisher with it set to the Postgres connection string. |

A refused connection prints that the admin API is not reachable, with the fix to start Publisher with `PUBLISHER_ADMIN_PORT` and `PUBLISHER_ADMIN_CATALOG_DATABASE`, or to pass `--admin`.

The client waits 660 s for a load, above Publisher's default `admin.requestTimeoutMs` of 600 s. A server whose timeout is raised past 660 s can outlast it, and the run then reports a lost reply.

### The tool's own refusals

These print `error:` and `fix:` before any load is sent.

| Code or message | Cause | Fix |
|---|---|---|
| `ROW_DROP_GUARD` | An empty extract into a replace table over the allowance, or a keyless replace that would shrink the table past it | Check the source. Reset the sync if the table should shrink or empty. |
| A replace with no listed load | The table exists but its snapshots have expired, so the guard has no `before` | `reset <sync>` and run again. |
| Two resources with one stream name, or a repeated `--streams` entry | Two resources that snake_case to one name, or share a `table_name`, would share a table, staged files and load key | Give one a different name or `table_name` in the source. A repeated `--streams` entry runs once. |
| An empty `--start` or `--end`, or `--start` not before `--end` | Checked before any server call | Give a bound, with `--start` earlier than `--end`. |
| A rule from the table above | A name, key, cursor, type, column count or hint that Credible refuses | The `fix:` line names it. |
| `dlt cannot compare the cursor with the window` | The cursor's values and the window are different kinds, such as a text cursor | Make the cursor a datetime or an int in an `add_map`; for an int cursor, `initial_value=0` or `--start` as digits. |
| `a column changed type within this run` | The freeze contract refused a field that changed type | Make the field one type in an `add_map`. |
| `no reply from Publisher` | The load may or may not have arrived | Run again; the load is safe to resend. |
