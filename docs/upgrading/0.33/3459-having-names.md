---
section: authors
breaking: yes
situation: A view or query with a `having:`, or with an aggregate inside a `calculate:`
before: a name in a `having:` read whichever of the source and the output had it, and an aggregate inside a `having:` or a `calculate:` read the output
after: Malloy 0.0.443 reads a name outside an aggregate as an output field and a name inside an aggregate as a source field, in a `having:`, and an aggregate inside a `calculate:` reads the source too. Seven forms no longer compile: a new publish of a package that holds one answers 424, and a version already published still loads but answers 409 for the model file with the form and for every file that imports it. Four forms compile and give a different result with no message
action: Rewrite each form as [the lists below](#having-names-in-malloy-00443) say. Each rewrite there gives the same rows on 0.32 as on 0.33, so make them before you upgrade. Those rows are what the old form gave on 0.32, except where 0.32's answer was wrong (form 6 and R4) and where you choose to read the source's column (R1 to R3)
check: Run the 0.33 server in check mode over your config, `npx @malloy-publisher/server@<0.33 version> --check --config <file>`. It compiles every package, prints each refused form as `file:line:col`, binds no port and leaves the server root alone. Then search your models for the four forms that change their result, which no error announces. After the upgrade, read `inputFindings` on `GET /api/v0/status`: a published version with a refused file is listed there with the code `load-model-refused`, not in `loadErrors`. [How to find the file](#having-names-in-malloy-00443) is in part 1.
rollback: 0.32.x reads the old `having:` forms as it did. A model rewritten as [the lists](#having-names-in-malloy-00443) say gives the same rows on both.
---

### `having:` names in Malloy 0.0.443

The rule: in a `having:`, a name outside an aggregate is a field of the query's output, and a name
inside an aggregate is a field of the source. An aggregate inside a `calculate:` reads the source too.
A `having:` belongs to a stage that has a `group_by:`.

The examples read a source with the columns `state`, `code` and `elevation` and the measures
`c is count()` and `total is elevation.sum()`. Each example and each rewrite was compiled and run on
Malloy 0.0.442 and 0.0.443 over DuckDB; every rewrite returned the same rows on both. For forms 1 to 5 and 7 those are also the
rows the old form returned on 0.0.442.

#### Seven forms that no longer compile

What the 0.33 server does with a package that has a view or a named query in one of these forms:

- **A new publish** is refused with 424, and nothing is published.
- **A version published before the upgrade** still loads. The model file with the form, and every file
  that imports it, answers 409 with Malloy's message; the other files answer as before. Rewrite the form
  and publish a new version, because a published version never changes.
- **When the refused file breaks the package's `index.malloy`**, which says what the package publishes,
  the whole version is refused: it answers 422, and `loadErrors` lists it.

To find the published versions with a refused file after the upgrade, read `inputFindings` on
`GET /api/v0/status`. It names the package and the version, with the code `load-model-refused` for a file
with the form and `load-import-refused` for a file that imports one, but not the file. Then
`GET /api/v0/environments/{env}/packages/{pkg}/models` gives each refused file with Malloy's message in its
`error`. `loadErrors` and `/health/readiness?strict=true` do not report a refused file.

**1. A `having:` names a source field that is not in the output**: a column, a joined field, or a
dimension that is not grouped.

```malloy
run: t -> { group_by: state; aggregate: c; having: elevation > 5000 }
```

- 0.32: ran, filtering the source's rows before grouping.
- 0.33: ``'elevation' is not in the output. Use `where:` to filter source rows``
- Write: `run: t -> { group_by: state; aggregate: c; where: elevation > 5000 }`

**2. A `having:` names an output by its name in the source.**

```malloy
run: t -> { group_by: s is state; aggregate: c; having: state = 'CA' }
```

- 0.32: ran, as a `where:`.
- 0.33: `'state' is not in the output. Use 's'`
- Write: `having: s = 'CA'`, or `where: state = 'CA'`.

**3. A `having:` in a stage with no `group_by:`**: at the top level, in a later stage, in a refinement
of a view that does not group, or in a nest.

```malloy
run: t -> { aggregate: c; having: c > 10 }
```

- 0.32: ran, and kept or dropped the one row.
- 0.33: ``This query has no `group_by:`, so it can't have a `having:`. Add a `group_by:`, or move the `having:` into the nest it should filter``
- Write: filter the one row in a stage of its own, `run: t -> { aggregate: c } -> { select: *; where: c > 10 }`.
  The same for a later stage (`-> { aggregate: m is c.max() } -> { select: *; where: m > 1 }`) and for a
  refinement (`run: t -> tot -> { select: *; where: c > 1 }` in place of `tot + { having: c > 1 }`).
- In a nest, `nest: x is { aggregate: c; having: c > 1 }` becomes
  `nest: x is { aggregate: c is pick c when c > 1 else null }`. That keeps what 0.32 answered: one record,
  whose `c` is null when the condition fails.

**4. A `having:` in an `index:` query.**

```malloy
run: t -> { index: state; having: count() > 1 }
```

- 0.32: ran, and ignored the `having:`.
- 0.33: `` `having:` is not allowed in an index query; use `where:` ``
- Write: remove the `having:`. The rows are the ones 0.32 returned.

**5. A view with a `having:` and no `group_by:` of its own**, even when every use of it adds one.

```malloy
source: t2 is t extend { view: h is { aggregate: c; having: c > 1 } }
run: t2 -> h + { group_by: state }
```

- 0.32: ran.
- 0.33: the view itself is refused, with the error of form 3, and the model file with it.
- Write: put the `having:` where the `group_by:` is. Either the view groups
  (`view: h is { group_by: state; aggregate: c; having: c > 1 }`), or the use carries the `having:`
  (`view: h is { aggregate: c }` and `run: t2 -> h + { group_by: state; having: c > 1 }`).

**6. A `calculate:` in a stage that also has a `having:` and a nest that groups or aggregates.**

```malloy
run: t -> {
  group_by: state
  aggregate: c
  calculate: r is rank()
  having: total > 400
  nest: x is { group_by: code }
  order_by: state
}
```

- 0.32: ran, and the window counted the rows the `having:` dropped: `rank()` answered 3 for the only
  row left.
- 0.33: `` `calculate:` can't be used with a `having:` beside a nest that groups or aggregates. Move the `calculate:` to the next stage: `-> { calculate: ... }` ``
- Write: move the `calculate:` to the next stage,
  `run: t -> { group_by: state; aggregate: c; having: total > 400; nest: x is { group_by: code }; order_by: state } -> { select: *; calculate: r is rank(); order_by: state }`.
  It counts only the rows that are left, on both versions (1 in the example), so the number differs
  from what 0.32 gave for the first form.

**7. An aggregate inside a `having:` or a `calculate:` that names an output-only field**, in its
`where:` or as its argument. The `calculate:` case needs no `having:`.

```malloy
run: t -> { group_by: s is state; aggregate: c; having: count() { where: s = 'CA' } > 0 }
run: t -> { group_by: s is state; aggregate: c; calculate: p is lag(count() { where: s = 'CA' }); order_by: s }
```

- 0.32: ran, reading the output field.
- 0.33: `'s' is an output field; inside an aggregate, repeat the expression that defines it`
- Write: the expression that defines the output, `count() { where: state = 'CA' }`.

#### Four forms that compile and change their result

No error or warning announces these. Each needs a name that is both an output field and a different
field of the source: `group_by: state is code`, a recode or a bucket under the column's own name. Where
the output is the source field itself (`group_by: state`), nothing changes.

**R1. An aggregate's own `where:` inside a `having:`**, written inline, on a joined aggregate, or on a measure that is
not in the stage's output under that name: `having: total { where: state = 'CA' } > 0` where the stage
outputs no `total`, or outputs it renamed (`aggregate: tt is total`).

```malloy
run: t -> { group_by: state is code; aggregate: c; having: count() { where: state = 'CA' } > 0 }
```

- 0.32: `state` inside the aggregate read the output, which is `code`.
- 0.33: `state` reads the source's column `state`, as the same aggregate in `aggregate:` always did.

**R2. The same inside a `calculate:`.**

```malloy
run: t -> { group_by: state is code; aggregate: c; calculate: p is lag(count() { where: state = 'CA' }); order_by: state }
```

- 0.32: read the output. 0.33: reads the source.

**R3. The argument of a function aggregate in a `having:` or a `calculate:`**, such as `string_agg` or
`stddev`.

```malloy
run: t -> { group_by: state is code; aggregate: c; having: string_agg(state, ',') ~ '%CA%' }
```

- 0.32: read the output. 0.33: reads the source. `sum(x)`, `max(x)`, `count(x)` and `x.sum()` read the
  source on both.

**R4. A `having:` with `all()` or `exclude()` in a stage that has a nest that groups.**

```malloy
run: t -> {
  group_by: state
  aggregate: c
  nest: x is { group_by: code }
  having: count() / all(count()) > 0.2
}
```

- 0.32: ran, and kept rows that the condition should drop.
- 0.33: drops them. With no nest, 0.32 answered a database error and 0.33 answers.

#### The rewrite that means the same on both versions

For R1, R2 and R3, choose which field you mean and write it so that the name cannot be read two ways:

- **To keep what 0.32 answered**, write the expression that defines the output inside the aggregate:
  `count() { where: code = 'CA' }`, or `string_agg(code, ',')`, for `group_by: state is code`.
- **To read the source's column**, give the output a name that no field of the source has:
  `group_by: code_state is code; having: count() { where: state = 'CA' } > 0`.

For R4, name the share in `aggregate:` and filter on the name:
`aggregate: c, share is count() / all(count()); having: share > 0.2`. That drops the rows on both
versions.

#### Finding them

- **The seven refused forms, in packages:** check mode, with the 0.33 server, before you upgrade (above).
  In a server's log or a response, the error texts are `is not in the output.`,
  ``has no `group_by:`, so it can't have a `having:` ``, `is not allowed in an index query`,
  ``can't be used with a `having:` `` and `is an output field; inside an aggregate`.
- **The four that change their result:** search the Malloy text. Each pattern finds more than what
  changes, since R1 to R3 change only where the name is also a different source field.
  - R1 and form 7: `having:[^\n]*\{\s*where:`
  - R2 and form 7: `calculate:[^\n]*\{\s*where:`
  - R3: `(having|calculate):[^\n]*\b(string_agg|stddev|[a-z_]+_agg)\(`
  - R4 and form 6: a stage that holds a `having:`, a `nest:` and one of `all(`, `exclude(` and `calculate:`
- **To be sure of one query,** compile it on both versions with `"includeSql": true`
  (`POST …/models/{path}/compile`) and compare the SQL: where the result changes, the condition inside
  the aggregate names another column.
- **Query text that is not in a package** is compiled when it is sent, and neither a package's load nor
  check mode sees it: see the entry for clients.

A `having:` on a grouped dimension or on an output aggregate is unchanged, with or without a `where:`,
a `limit:`, a nest or a later stage. So is a `having:` on a measure of the source that is not in the
output, and on a measure that the model declares with a `where:` of its own.
