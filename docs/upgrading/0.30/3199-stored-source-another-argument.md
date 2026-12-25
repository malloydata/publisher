---
section: authors
breaking: yes
situation: A `#(materialize)` source with a parameter that has a default, read with another argument (`sales(region is 'EU')` where the default is `'US'`), itself, through an extension or in a join
before: the read uses the stored table, which holds the rows of the default, so it gives those rows or none. An `#(extract)` or a stored table built on such a read holds the same wrong rows
after: the query is answered live, and a stored source, view or named query that reads one this way is built from the original data, under a new address. An extract that reads one this way is refused alone, with an `extract-upstream-refused` finding: the package loads with an `extract-refused` warning, no copy of that extract is read, and queries on it answer 409 `SOURCE_REFUSED` until the author changes it. An extract built from its copy is refused with it ([what to know](#a-stored-source-read-with-another-argument))
action: run a build after the upgrade, or let the scheduler do it. Write such an extract over what the stored source is built from, with a `where:` for the rows it needs, or read the source at its default; then publish a new version and build it
check: Run the new version with `--check --config <file>` and look for `extract-refused`.
rollback: No 0.29.x release has the fix for [a stored source read with another argument](#a-stored-source-read-with-another-argument). After a rollback such a read can get the default's rows again, with no error, and so can an extract that 0.30.0 refused. Before you roll back, write such a read over what the stored source is built from.
---

### A stored source read with another argument

This comes with 0.30.0, for everyone on 0.29.x or earlier. A stored table holds the rows of its source's default
arguments. A read at the default still uses the table.

**Some correct reads are answered live too, or refused.** Publisher compares the argument with the default as they
are written. So these count as another argument, although the rows are the same or could be:

- an expression that gives the default's value, such as `concat('US', '')`, or `50.0` for `50`;
- a source built on the stored one that declares a parameter of the same name with another default;
- an extract that passes an argument and whose query does not compile.

Such a query is answered live, so it is right but slower. Such an extract is refused, because an extract has no live
answer. Write the argument as the default is written, or leave it out.

**What is built again.** Each stored source, view or named query that reads another stored source with another
argument, and each table built on one of them, once. Until then a query on it is answered live, or 409
`SOURCE_REFUSED` (`load-table-unbuilt`) with `freshness.fallback="refuse"`. No other table is built again.
An extract over such a stored query, or such a source written as a query, can keep its old copy until its own next
build ([known problems](#5-known-problems)).

**Rollups.** A `#(rollup)` on a source that reads one this way is no longer built (`upstream_table_unusable`). Its
measures are answered from the source's own table, when it has one, or live.

**Copies outside Publisher.** An export or a later load of such an answer or table can hold wrong rows. Take it again.
