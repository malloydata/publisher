---
section: authors
breaking: yes
situation: A DuckDB source with a column that DuckDB 2.0.1 reads as another type from the same data, in a version published before the upgrade, such as `x'00'`, `row(1, 2)` or a 42-digit integer literal in `.sql()`, or a JSON file's times with a zone (`2024-01-02T03:04:05Z`)
before: the source answers
after: The value itself is another one ([which ones](#duckdb-columns-that-change-type)), so the source, and every source that joins or extends it, answers 409 `SOURCE_REFUSED` with the finding `load-type-field-mismatch`. The package's other sources answer. A new publish loads, with the new type and value
action: write the type you want, which reads the same on both releases ([what to write](#duckdb-columns-that-change-type)), and publish a new version, before the upgrade if you can. For a JSON file's times with a zone, first check each `where:` and access rule that compares such a time ([how](#filters-over-a-json-files-times-with-a-zone)): once published again, one written for 0.29.x can let more rows through
check: Search your models' DuckDB SQL for `x'`, `row(` and integers of 39 digits or more, and your JSON files for times that end in `Z` or an offset. `--check` does not find them: it compiles the package afresh, with the new types. After the upgrade, a minute after the server is serving, run `curl -s http://localhost:4000/api/v0/status | jq .degraded` and look for `load-type-field-mismatch`.
rollback: A version first published on 0.30.0 with a DuckDB column that 2.0.1 reads as another type ([which ones](#duckdb-columns-that-change-type)), such as `x'00'`, `row(1, 2)`, a 42-digit integer literal or a JSON file's time with a zone, holds the new type, so 0.29.x refuses its source. With the type written out, it answers on both.
---

### DuckDB columns that change type

These were compared on DuckDB 1.5.5 and 2.0.1, for Parquet, CSV, JSON and Excel files, for tables in a
DuckDB file, and for literals in SQL. The list may not be complete.

| Column                                                                                                                                          | Type in 0.29.x                        | Type in 0.30.0                            | What to write                                                                                                                                                                                                                              |
| ----------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------- | ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `x'00'`                                                                                                                                         | `VARCHAR`, the text `x00`             | `BLOB`, the byte                          | `'\x00'::BLOB` for the byte, `'x00'` for the text                                                                                                                                                                                          |
| `row(1, 2)`                                                                                                                                     | `STRUCT` with unnamed fields          | `TUPLE`                                   | name the fields: `{'a': 1, 'b': 2}`                                                                                                                                                                                                        |
| An integer literal of 39 digits or more that no integer type holds                                                                              | `DOUBLE`, rounded                     | `BIGNUM`, exact                           | `'…'::DOUBLE`, or `'…'::VARCHAR` to keep every digit                                                                                                                                                                                       |
| A CSV column of integers past `BIGINT`                                                                                                          | `DOUBLE`, rounded                     | `HUGEINT`, or `BIGNUM` past that, exact   | `read_csv('data/x.csv', types = {'n': 'DOUBLE'})` in `.sql()`                                                                                                                                                                              |
| A JSON field of times with a zone that 0.29.x read as text: more than one form in the column, digits past the microsecond, no seconds, or `+02` | `VARCHAR`                             | `TIMESTAMP WITH TIME ZONE`                | `read_json('data/x.json', columns = {…})` in `.sql()`, with the type of each field                                                                                                                                                         |
| A CSV column of times with a zone and no seconds                                                                                                | `VARCHAR`                             | `TIMESTAMP WITH TIME ZONE`                | `read_csv(…, types = {'t': 'VARCHAR'})` in `.sql()`                                                                                                                                                                                        |
| A JSON file's times with a zone, such as `2024-01-02T03:04:05Z`                                                                                 | `TIMESTAMP`                           | `TIMESTAMP WITH TIME ZONE`                | [check your filters and access rules](#filters-over-a-json-files-times-with-a-zone), then publish a new version; or keep the values and type of 0.29.x on both releases with [this `.sql()`](#filters-over-a-json-files-times-with-a-zone) |
| A Parquet file's nanosecond times, read through a view or a table of a connection                                                               | `TIME`                                | `TIME_NS`                                 | publish a new version, or write `t::TIME` to hold on both releases                                                                                                                                                                         |
| A Parquet column written from a DuckDB `UNION`                                                                                                  | `STRUCT` with fields in another order | `STRUCT` with the tag under an empty name | write the file with a plain column for each member                                                                                                                                                                                         |

#### Filters over a JSON file's times with a zone

For a time such as `2024-01-02T03:04:05Z`, DuckDB 2.0.1 keeps the zone that 1.5.5 dropped. Before you
publish a new version, check every `where:`, `#(access_filter)` and dimension used in one that compares
such a time:

- **as text.** `t::string` was `2024-01-02 03:04:05` and is now `2024-01-02 03:04:05+00`. A filter
  that leaves a row out by its text, such as `t::string != '2024-01-02 03:04:05'`, now lets it through.
- **in a zone other than UTC**, on a connection whose `setupSQL` sets `TimeZone`. A comparison with
  `@2024-01-02 03:04:05`, and `t.day`, can now give another answer, so other rows can pass.

Compare the time as a time, with its zone:

```malloy
// before
source: calls is duckdb.table('data/calls.json') extend {
  where: t::string != '2024-01-02 03:04:05'
}
// after
source: calls is duckdb.table('data/calls.json') extend {
  where: t != @2024-01-02 03:04:05[UTC]
}
```

Or read the file in `.sql()` as below, which keeps the values and the type of 0.29.x, and leave the filters
as they are. Name each field with its type:

```malloy
source: calls is duckdb.sql("""
  SELECT id, t AT TIME ZONE 'UTC' AS t
  FROM read_json('data/calls.json', columns = {'id': 'BIGINT', 't': 'TIMESTAMPTZ'})
""")
```

Do not declare the time a `TIMESTAMP` in `columns`: that drops an offset such as `+02:00` and moves the
value, with no error.
