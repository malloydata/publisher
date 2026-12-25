---
section: authors
breaking: yes
situation: A DuckDB source with a column that DuckDB 2.0.1 reads as another type from the same data, in a version published before the upgrade, such as `x'00'`, `row(1, 2)` or a 42-digit integer literal in `.sql()`, or a JSON file's times with a zone (`2024-01-02T03:04:05Z`)
before: the source answers
after: The value itself is another one ([which ones](#duckdb-columns-that-change-type)), so the source, and every source that joins or extends it, answers 409 `SOURCE_REFUSED` with the finding `load-type-field-mismatch`. The package's other sources answer. For a moment after the upgrade, until a background check has read the file, a source of such a version waits for that check, up to 5 seconds, when it reads a JSON file with a text or time column, a CSV file with a text or decimal column, any DuckDB table or view by name (`setupSQL` may make it of a file), or another column in the list. If the check takes longer or cannot read the file, the query answers 409 `SOURCE_REFUSED` with `load-check-incomplete` and `retry: same_target`: send it again. A build of a stored table, view, query, rollup or extract over a refused source fails with `code: source_refused`, and its previous table keeps serving. With `refuseOnDrift` off, and in watch mode, nothing is refused and builds run, with the new value. A new publish loads, with the new type and value
action: write the type you want, which reads the same on both releases ([what to write](#duckdb-columns-that-change-type)), and publish a new version, before the upgrade if you can. For a JSON file's times with a zone, check each `where:` and access rule that compares such a time before you publish the new version ([how](#filters-over-a-json-files-times-with-a-zone)): one written for 0.29.x can let more rows through. If you run with `refuseOnDrift` off or in watch mode, check them before you upgrade: nothing is refused there
check: Search your models' DuckDB SQL for `x'`, `row(` and integers of 39 digits or more, your JSON files for times that end in `Z` or an offset, and your CSV files for such times with no seconds. `--check` does not find them: it compiles the package afresh, with the new types. After the upgrade, a minute after the server is serving, run `curl -s http://localhost:4000/api/v0/status | jq .degraded` and look for `load-type-field-mismatch`.
rollback: A version first published on 0.30.0 with a DuckDB column that 2.0.1 reads as another type ([which ones](#duckdb-columns-that-change-type)), such as `x'00'`, `row(1, 2)`, a 42-digit integer literal or a JSON file's time with a zone, holds the new type, so 0.29.x refuses its source. So does a source whose SQL adds to or subtracts from a decimal of 18 digits, such as `price + 1` with a `DECIMAL(18,3)`: 2.0.1 gives it 19 digits. With the type written out, it answers on both.
---

### DuckDB columns that change type

These were compared on DuckDB 1.5.5 and 2.0.1, for Parquet, CSV, JSON and Excel files, for tables in a
DuckDB file, and for literals in SQL. The list may not be complete.

| Column                                                                                                                                           | Type in 0.29.x                        | Type in 0.30.0                                 | What to write                                                                                                                                                                                                                              |
| ------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------- | ---------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `x'00'`                                                                                                                                          | `VARCHAR`, the text `x00`             | `BLOB`, the byte                               | `'\x00'::BLOB` for the byte, `'x00'` for the text                                                                                                                                                                                          |
| `row(1, 2)`, `(1, 2)`, `struct_values()`, and `list_zip()`, which gives a list of them                                                           | `STRUCT` with unnamed fields          | `TUPLE`                                        | name the fields: `{'a': 1, 'b': 2}`                                                                                                                                                                                                        |
| An integer literal of 39 digits or more that no integer type holds                                                                               | `DOUBLE`, rounded                     | `BIGNUM`, exact                                | `'…'::DOUBLE`, or `'…'::VARCHAR` to keep every digit                                                                                                                                                                                       |
| `avg()` of a `DATE`                                                                                                                              | `TIMESTAMP`                           | `TIMESTAMP_NS`                                 | `avg(d)::TIMESTAMP`                                                                                                                                                                                                                        |
| `date_part(p, t)` with the part in a column, not written out                                                                                     | `BIGINT`                              | `DOUBLE`                                       | `date_part(p, t)::BIGINT`                                                                                                                                                                                                                  |
| A CSV column of whole numbers, one of them past `BIGINT`, such as `12345678901234567890` and `1`                                                 | `DOUBLE`, rounded                     | `HUGEINT`, or `BIGNUM` past that, exact        | `read_csv('data/x.csv', types = {'n': 'DOUBLE'})` in `.sql()`                                                                                                                                                                              |
| A JSON field of times with a zone that 0.29.x read as text: more than one form in the column, digits past the microsecond, no seconds, or `+02`  | `VARCHAR`                             | `TIMESTAMP WITH TIME ZONE`                     | `read_json('data/x.json', columns = {…})` in `.sql()`, with the type of each field                                                                                                                                                         |
| A CSV column with a whole number past `BIGINT` beside a value 0.29.x read as text: `0x1F`, `0b101` or `"1 "`                                     | `VARCHAR`                             | `HUGEINT`, or `BIGNUM` past that; `0x1F` is 31 | `read_csv(…, types = {'n': 'VARCHAR'})` in `.sql()`                                                                                                                                                                                        |
| A CSV column of times where one has a zone and no seconds, such as `2024-01-02T03:04Z` or `2024-01-02 03:04+02`, and the rest are times or empty | `VARCHAR`                             | `TIMESTAMP WITH TIME ZONE`                     | `read_csv(…, types = {'t': 'VARCHAR'})` in `.sql()`                                                                                                                                                                                        |
| A JSON file's times with a zone, such as `2024-01-02T03:04:05Z`                                                                                  | `TIMESTAMP`                           | `TIMESTAMP WITH TIME ZONE`                     | [check your filters and access rules](#filters-over-a-json-files-times-with-a-zone), then publish a new version; or keep the values and type of 0.29.x on both releases with [this `.sql()`](#filters-over-a-json-files-times-with-a-zone) |
| A Parquet file's nanosecond times, read through a view or a table of a connection                                                                | `TIME`                                | `TIME_NS`                                      | publish a new version, or write `t::TIME` to hold on both releases                                                                                                                                                                         |
| A Parquet column written from a DuckDB `UNION`                                                                                                   | `STRUCT` with fields in another order | `STRUCT` with the tag under an empty name      | write the file with a plain column for each member                                                                                                                                                                                         |

In the files compared, every other CSV column of text or decimals reads the same on both releases: names, codes such as `007`,
amounts such as `$1.50`, decimals such as `1.5` or `1e3`, times with a zone and seconds, and a column with
one value that is no number and no time.

A decimal of 18 digits that hand-written SQL adds to or subtracts from, such as `price + 1` with a
`DECIMAL(18,3)`, now has 19 digits. The values are the same, and a version already published keeps
answering, with the warning `load-type-field-widened`.

#### SQL that filters inside itself

**Search for this before you upgrade: nothing holds or refuses it, before or after the check.** The check
compares the columns a source returns. SQL that compares a changed value inside itself, and returns only
columns that keep their type, passes it. For a file with `{"id": 1, "t": "2024-01-02T03:04:05Z"}`:

```sql
SELECT id FROM 'calls.json' WHERE t::VARCHAR <> '2024-01-02 03:04:05'
```

DuckDB 1.5.5 leaves row 1 out. DuckDB 2.0.1 reads `t` with its zone, so the text is
`2024-01-02 03:04:05+00` and row 1 is returned, for as long as the version serves. The same holds for a
view or a table `setupSQL` makes, and for a macro. SQL that makes a text of the changed value passes the
check too, because the column is a text on both releases.

A CSV file has the same case when a time has a zone and no seconds. For a file with
`1,2024-01-02 03:04+00`:

```sql
SELECT id, seen::VARCHAR AS seen_text FROM 'calls.csv'
```

DuckDB 1.5.5 reads `seen` as text, so `seen_text` is `2024-01-02 03:04+00`. DuckDB 2.0.1 reads a time, so
`seen_text` is `2024-01-02 03:04:00+00` in UTC, and other text if `setupSQL` sets another `TimeZone`. An
`#(access_filter)` that compares `seen_text` with the old text matches no row, and a filter that leaves the
old text out, such as `seen::VARCHAR NOT LIKE '2024-01-02 03:04+%'`, lets the row through. `concat()`,
`format()`, `to_json()` and `md5()` of the column change in the same way. SQL that needs the text and has no
cast, such as `seen LIKE '2024%'`, is refused instead: 409 `SOURCE_REFUSED` with `load-sql-refused`. Name the type of the column, which
reads the same on both releases, and leave the filters as they are:

```sql
SELECT id, seen::VARCHAR AS seen_text
FROM read_csv('calls.csv', types = {'seen': 'VARCHAR'})
```

Search each `.sql()`, `setupSQL` and macro that reads a file for a cast to text, `concat` or `format` of a
time, and for a `WHERE`, a `JOIN`, a `HAVING` or a `CASE` that compares a column in the list above. For a
JSON file's time, write [a filter that reads the same on both](#filters-over-a-json-files-times-with-a-zone).

#### DuckDB tables and views read by name

A view, or a table that `setupSQL` makes, can read a file, and the version's stored contract holds only
its name. So in a version published before the upgrade, **every DuckDB, MotherDuck and DuckLake table or
view read by name** waits for the first check, an ordinary table too. The first query can take up to
5 seconds longer, and answers 409 `SOURCE_REFUSED` with `retry: same_target` if the check is not done by
then.

A build waits in the same way. After the check it fails with `source_refused` only when a column has a type
DuckDB 2.0.1 itself makes of the old one, such as `TIMESTAMP` to `TIMESTAMP WITH TIME ZONE` or `DOUBLE` to
`HUGEINT`, even if someone made that change to the table by hand. Then publish a new version. Over a column
with any other new type, and over any other warehouse, a build runs as before.

Two cases do not wait at all:

- a macro that reads a file, in `.sql()` that reads nothing else by name, such as
  `SELECT latest() AS t` after `CREATE MACRO latest() AS (SELECT max(t) FROM 'x.json')`. If the type of
  a column it returns changed, the source is refused once the check ends; until then it answers.
- a version with no stored input contract, or one whose contract its host keeps and that cannot be read when
  the version loads. It compiles from the files as DuckDB 2.0.1 reads them, so it answers with the new types
  and nothing is refused. Publish a new version to give it a contract. For one that cannot be read, `/status`
  shows `load-contract-unreadable`, and a reload once it can be read again puts it right.

#### Filters over a JSON file's times with a zone

For a time such as `2024-01-02T03:04:05Z`, DuckDB 2.0.1 keeps the zone that 1.5.5 dropped. Before you
publish a new version, check every `where:`, `#(access_filter)` and dimension used in one that compares
such a time. With `refuseOnDrift` off, in watch mode, and for
[SQL that filters inside itself](#sql-that-filters-inside-itself), check them before you upgrade:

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
