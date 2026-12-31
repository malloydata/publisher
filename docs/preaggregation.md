<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Pre-aggregation

Pre-aggregation rolls a measure up to a coarse grain and stores the result, so a query that only needs that grain reads a small table instead of scanning the base. You annotate the measure; Publisher builds the rollup and routes to it.

Queries do not change. They name the source they always named, ask for the measure they always asked for, and get the same answer — from the rollup when it covers the query, from the base when it does not. Nothing in the API or the model surface exposes a rollup to query authors, which is the point: pre-aggregation is a cache, and a cache you have to ask for is a schema change. The same answer includes its metadata: each column a rollup returns carries the annotations live's does (`#(classification)`, `#(doc)`, render tags such as `# currency`), whether the rollup is the source's own or a joined source's, and the access record's field classes and the `#(carries)` ceiling are read from the query as live compiles it, so a rollup never answers a query the ceiling refuses.

This is the same machinery as [materialization](materialization.md) with a different trigger. `#(materialize)` stores a source you wrote; `#(rollup)` stores a rollup Publisher derives from a measure you annotated. Both build through the same plan, manifest, and scheduler, and are bound to their sources by the same [rule](design/bindings.md).

<a id="the-retired-spellings"></a>

> **Retired: `#@ preaggregate` and `#(preaggregate)`.** Both spellings of `#(rollup)` are retired: a note written in either fails the publish and the load as `preaggregate-retired`, the message quoting the note as written, with its file and line, and saying to write `#(rollup)` with the same keys, its grain a list (`grain="a, b"` becomes `grain=["a", "b"]`), or to remove a `#@ -preaggregate` line. The refusal is permanent; 0.27.0 removed the exact `#(rollup)` line it used to name. Carry `name` and every `freshness.*` key over as written; write a retired `namespace=` as `name="<namespace>.by_<grain>"`; leave out `storage=`, which `#(rollup)` drops; and write one `#(rollup)` line per grain. The word is read in any case and on every route form (`#@ Preaggregate`, `#(PREAGGREGATE)`, `#[preaggregate]`, `#|(preaggregate) … |#`). A rollup moved this way keeps its table name when it wrote `name=`, or no placement at all. One that wrote `namespace=` is renamed: no `name=` leaf spells the readable name `namespace=` gave the table, so it is rebuilt once under the new name ([below](#where-the-rollups-table-is-created)), and the auto-run that rebuilds it, or a later one, reclaims the old one under [the rename rule](materialization.md#the-rename-rule): a host-instructed run never does, and none does while a run still in progress or a run of another serving line names the old table, while a source the package serves may be at its name, or while another of the rule's guards holds. [materialization-migration.md](materialization-migration.md#preaggregate) has a worked example. `#(rollup)` is always read: there is no server switch.

<a id="rollup-materialization-v2"></a>
<a id="rollup-materialization-v2-behind-publisher_materialize"></a>

Write the rollup as `#(rollup)` on the measure, with its grain as a list:

```malloy
source: orders is duckdb.table('data/orders.parquet') extend {
  dimension: order_day is order_time.day
  #(rollup) grain=["category"]
  #(rollup) grain=["category", "order_day"]
  measure: revenue is amount.sum()
  #(rollup) grain=["category"]
  measure: aov is coalesce(amount.sum() / count(), 0)
}
```

The rules in brief, each explained further down where it needs more than a line:

- **Keys.** `grain=[…]` (required), `name=` (`name=` places the table; see [below](#where-the-rollups-table-is-created)), and `freshness.window=`, `freshness.max=` and `freshness.fallback=` ([Freshness](#freshness)). `namespace=`, `name=`'s older spelling, is retired: it fails the load (`rollup-retired-key`), naming the `name=` to write ([below](#where-the-rollups-table-is-created)). A `storage=` is dropped with a warning ([below](#a-rollups-storage)). Any other key, a grain that is not a list of the source's own dimensions and one-hop join paths (below), or the annotation on anything but a measure fails the publish and the load (`rollup-unknown-key`, `rollup-unknown-grain`, `rollup-not-a-measure`). A rollup builds in its base's warehouse: `storage=` on a rollup is dropped with a warning ([below](#a-rollups-storage)).
- **Which measures.** Read from the measure's own text: `count()`, `x.sum()`, `x.min()`, `x.max()` (and `sum(x)` and so on), each optionally filtered, references to other such measures, and arithmetic or scalar functions over them. Each aggregate is stored as its own partial and merged at read, so `revenue / order_count` stays a ratio of totals. A distinct count `count(x)` is stored when `x` is in the grain ([below](#a-distinct-count-needs-its-field-in-the-grain)). `avg`, a distinct count whose field is not in the grain, `stddev` and the like, `all()` and `exclude()` fail the publish and the load (`rollup-not-mergeable`). Text outside what is read (`pick`, a cast, a date literal, a truncated time such as `max(ts.day)`, which you can declare as a dimension and aggregate instead, `|` in a filter, `x.count()` on a field, a joined source's measure) is a warning, and the measure serves live. The reading is checked against the compiled measure: a measure whose aggregates the compiler records differently is a warning too, never stored.
- **Joins.** A source with a `join_many` or `join_cross` can be rolled up. An aggregate through a join (`carriers.fleet.sum()`) is stored only when the join's key (`carrier` in `join_one: carriers with carrier`) is in the grain; otherwise it is a warning and serves live. Its stored total is the joined rows' within each group, and groups that share the key hold the same joined rows, so a query reads a join-level sum or count from the rollup only when it groups by, or fixes, every other grain dimension at each level that aggregates it (a grain of the key alone has none). A join-level `min` or `max` (`carriers.fleet.max()`, key in the grain) is stored too, and merged with `min` or `max`: a repeated joined row cannot change either, so it is read from the rollup however the query groups, and a group with no joined row is `NULL`, as live. An aggregate through more than one join (`carriers.hubs.gates.sum()`) is a warning and serves live. A grain dimension read through a `join_many` is a fan-out dimension: a query reads the rollup only when it groups by it, or fixes it to one value with `where:`, at every level that aggregates.
- **Join paths in the grain.** A grain entry may name a field through one join of the source, `j.f`, where `j` is a `join_one` or a `join_many` and `f` a public dimension of the joined source: `#(rollup) grain=["account.region", "period_month"]`. The rollup stores it as `account__region` (the `inline=` naming) and declares `account` as a record of its stored path columns when it is read, so a query that groups or filters by `account.region`, or by an alias of it (`r is account.region`), is answered from the rollup. A grain dimension that is exactly a one-hop path (`dimension: region is account.region`, matched on its compiled definition, not its text) serves the path too, so `group_by: account.region` routes to a rollup at `grain=["region"]` with no edit. A joined field the author annotated (`#(doc)`, `#(classification)`, a render tag) is served too, and its column carries the same annotations live's does: the record's fields are given the joined fields' annotations before any query compiles against the rollup. Still answered live, with the codes they had: a query reading another field of the join (`account.country`, `GRAIN_TOO_COARSE`), one aggregating through it (`account.count()`, `COUNT_SEMANTICS`), and a view of the source read by name that returns an annotated joined field as its own column (`MISSING_FIELD`), since the rollup compiles its views before the record is given the annotations; the same `group_by:` written in the query, or in a `nest:` of it, is served. A path is read as the column the build stored: a query in its own `timezone:` may group by a joined column stored as the joined source has it, and a joined truncation, or a join whose condition reads a time, is answered live (`TIME_ZONE`). A path is read only from the base's own rollup, not through a join from another source. Refused, failing the publish and the load (`rollup-unknown-grain`, each with its own message): a path through more than one join (`account.owner.name`; declare a dimension on `account`'s source and name `account.<that dimension>`), a truncation through a path (`account.created_at.month`; declare the truncation on the joined source), a path through no join or a `join_cross`, a path to a field that is not a public dimension or through a hidden join, and a path whose stored column is a field the source already has (`account__region`). A gate on the joined source does not apply through a join live (the `join-bypass` advisory), so a rollup of an ungated base holds live's rows and is served to every caller; a gated base that joins a gated source is not built (above), and a joined source whose `where:` reads a given makes the build read it, so its queries are answered live, each caller with its own rows. **Through a `join_many`**, grouping by the path gives each base row one group per value it has, and each group's partial is what live computes, with Malloy's symmetric aggregates over the base's rows; groups for different values share base rows, so a rollup whose grain holds a `join_many` path serves only a query that groups by every such path at each level that aggregates, though it may drop the other grain entries. A query that drops the path, filters on it without grouping by it (`where: items.sku = 'A'`), or groups by an expression over it is answered live (`GRAIN_TOO_COARSE`). A base row with no joined rows lands in the `null` group, as live's does.
- **A grain read through a `join_one`.** A rollup whose grain reads through a `join_one` (a path grain, `account.region`, or a grain dimension defined over the join, `region is account.region` or any expression over it) serves only a query that also reads that join: a field through it (`account.region`, in a `group_by:`, a `where:` or a nest), a grain dimension defined over it, or a stored measure that reads it. The build joined it to compute every partial, so when the data repeats the join's key (two `accounts` rows with one `account_id`), each base row it meets is summed once per match; live repeats the rows the same way only when the query reads the join. A query that reads nothing through it (`group_by: period_month` beside a grain of `region` and `period_month`) would re-aggregate inflated partials, so each build of the rollup also checks the join's key in the joined source: right after the build, a separate query reads that source by name, as Malloy reads it for the join (its own `where:` included), on its own connection, and records whether any non-NULL value of the key repeats. The check reads the joined source as it is when the check runs, which can differ from what the build joined if that data changes in between; the verdict describes the check's read, not a guarantee about the build's. It is kept in the table's column contract (`contract.keys`, `grain_join:<join>.<key>`), carried with the table while it stands, and checked again by every rebuild. Unique, such a query is served from the rollup. A repeated key (logged at build, and reported as a package warning, `rollup-join-one-key-repeated`, on the rollup's source while that build's table is bound) or no check on record is answered live (`COUNT_SEMANTICS`), and the detail names the join and says which. No check is made, so such queries answer live, for a join the build joins past for the grain (a path whose joined field reads a join of the joined source, `account.owner_region` with `owner_region is owner.oregion` on `accounts`, the same through a declared dimension, or a join whose condition or source `where:` reads another join), since a check of the one key cannot prove the rows the other joins repeat; for a join whose condition is not one equality on a column of the joined source, a join to an inline `extend` (no source a query can name), a joined source that reads a table the run stores, one whose check reads a given, a join that invokes its source with arguments other than its declared defaults (`join_one: c is cust(p is 6)`: the check reads `cust` by name, at its defaults), a join whose key's two sides may not compare in one type (the rule `inline=` applies, below: a bigint against a double, a fractional key, a computed number with no recorded width, a key that is not a string, number, boolean, date, timestamp or timestamptz; the check groups the joined column in its own type, while the join compares after converting one side), a build over a stored upstream's table (`upstreamReuse: "reused"`), and a table a control plane's build did not check. On DuckDB, Malloy records a `HUGEINT` and a `UHUGEINT` alike, as a bigint, and DuckDB compares the two as `DOUBLE`, so for a key whose two sides are bigints the build also describes the native type each side compares in: when one is a `HUGEINT` and the other a `UHUGEINT`, the key is recorded repeated, and when the types cannot be read no check is on record; either way such a query answers live.
- **Where it is declared.** A declaration belongs to the source that writes it. An extension inherits its base's rollups' meaning but does not get its own; an include-list item's annotation is the including source's. Each rollup is planned once, under the model that declares its base, and its name carries that model, so two same-named sources in two models never share a table.
- **Extensions.** A query on another name for a rolled-up source (`source: b is orders`, with nothing added) is answered from that source's rollups as a query on the source is, also when the name is declared in a file that imports the source's file. A query on a source that extends it (`source: orders_plus is orders extend { … }`) is answered live, whatever the extension adds, and so is one that extends it in its own text. To read a rollup, declare the measure or view on the rolled-up source itself, or declare a `#(rollup)` measure on the extension.
- **Access filters.** A query whose entry point carries a row-level gate (`#(access_filter)`) or a lock (`#(authorize)`) is answered from a rollup when every gate of the rollup's base is the base's own, as a stored source keeps its own row-level gate. A row filter the base inherits through a `->` derivation applies to the derivation's base before the derivation runs, which the rollup's rows (the derivation's output) cannot reproduce, so such a rollup is not built (`rollup-not-built`, reason `access_filter`) and its queries are answered live, or refused where its fallback is `refuse` ([freshness, section 2.1](freshness.md#21-the-keys-and-a-tables-states); so for every rollup below that is not built). The queried source is then redeclared over the rollup with its gates, and the gate is grafted and proven on that compile as on live (route, then govern), so each caller gets live's answer over the rows its gate admits. A gate is exact on a rollup only when each field it reads is a grain dimension: a column (`#(access_filter) region = $REGION` with `region` in the grain), a dimension the source computes from its own columns, or a truncation (`order_day`). A lock that reads no field, a lock beside a filter, an inherited gate, and `#(authorize) true` re-opening a locked base beside a filter are proven as their parts. The gate's field is often `internal`; a hidden grain dimension is stored and stays hidden on the rollup (see **Hidden grain dimensions**), so no query selects it (a caller's own `extend` reads an `internal` one within the rows the gate admits, as live). A rollup whose gate reads a field the grain drops, reads through a join (`account.org_id`, or a dimension defined through one), or whose source joins a gated source, is not built (`rollup-not-built`, reason `access_filter` for a row filter, `authorize` for a lock), and its queries are answered live. A rollup over a base whose gate it inherits from a source it extends (the gate's note written on that source, not the base's own statement) is not built (the same warning), since no query would read it. The exception is a base whose every gate is a lock reading only givens (`#(authorize) 'admin' = $ROLE`, `false`, `true`), its own or inherited at any depth, through an `extend` chain or an import: such a lock admits or refuses the whole query, decided on the live source, so its rollup is built and read. A query skipped for its gate reports `ROW_LEVEL_GATE`, whose detail never names the gate. A caller's own `except:` or `rename:` of the gate's field is denied, as live is, and a caller's join into a gated source keeps the query off every rollup. Publisher does not authenticate callers: the gate holds only behind the gateway that sets the givens from a verified identity ([operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway)).
- **Through a join.** A query on another source that reads this source's measures through a join (`run: flights -> { group_by: carrier; aggregate: segments.seg_miles }`, with `join_many: segments on segments.flight_id = id`) is answered live. The path report lists the rollup as skipped, with `queryKind` `through_join`, so you can count such queries. To make one fast, store the querying source instead (`#(materialize)` on `flights`, with the join stored in its table by `inline=`; see [Materialization](materialization.md)).
- **Its own time zone.** A rollup over a source that sets its own `timezone:`, or inherits one, is not built (`rollup-not-built`, reason `time_zone`): a query on that source is never answered from a rollup (`TIME_ZONE`, above), so the table would cost a build no query reads. The exception is a rollup that another source in the same `timezone:` joins, which a query on that source reads through the join.
- **The current time.** A rollup over a source whose rows read the current time (a rolling window, `where: t > now - 7 days`, or a relative filter string, `where: t ~ f'last 7 days'`), or whose grain dimension or measure reads it, is not built (`rollup-not-built`, reason `current_time`): the rollup would keep the window its build saw, while a live query moves it at every read.
- **A stored base.** A rollup is planned over the author's rows, so a rollup over a `#(materialize)` base builds and serves. A run may build it from the base's stored table instead, with the same rows (see **A rollup builds from its base's table when it can**, below).
- **What routes.** The query's text is compiled where its source's name means the rollup. It routes when every field it groups or filters by is in the grain, every aggregate is a stored measure's merge (an aggregate written in the query or in a `having:`, or a `select:` stage, is not; this is read from the compiled query, not its text), and a `timezone:` it sets, in any stage or nest, changes nothing the build computed: the rule is the served copy's. A column the rollup stores as the base has it, a `date` or a `timestamp`, holds the same value in every zone, so the query may group by it, filter on it, or truncate it itself (`group_by: ship_date`, `where: ship_date = @2026-01-02`, `group_by: d is order_time.day` with `order_time` in the grain), and is answered in its own zone over the stored values, as live is. What the build computed in the model's zone is answered live (`TIME_ZONE`): a stored truncation (`dimension: order_day is order_time.day` in the grain, or a truncated column of a query base), any other dimension or stored measure that reads a time (`sum(hour(order_time))`) or holds `now` or a timestamp literal, the base's `where:` when it reads a time, and a field reached through one of the base's own joins. So `run: orders -> { timezone: 'America/New_York'; group_by: category; aggregate: total }` routes; grouping or filtering by `order_day` there does not, since the rollup stored its days in the model's zone. A query on a source that sets its own `timezone:` is answered live (`TIME_ZONE`): the rollup's stored times are not read in that zone, so a truncation, a filter on one, or a gate on one would not match live. Since no query on it reads such a rollup, a `#(rollup)` on a source that sets (or inherits) its own `timezone:` is not built (`rollup-not-built`, reason `time_zone`), unless a source in the same zone joins it. A `calculate:` over a measure (`lag(total)`) reads that measure at its level, so it is held to the same rules as an aggregate there. A fan-out dimension counts as fixed by `where: d = <one value>`, alone or as one conjunct of an `and`. A query that supplies a given routes. A named `view:` routes as its own query does: `run: orders -> by_category`, a refinement of it, a query starting from it, and a `nest:` of one are compiled with the view as you wrote it, and answered from the rollup when the view's query passes the same checks, its text, and the text of every view it builds on, still compiles to the view the served model holds (an edit not yet reloaded is answered live), and it reads no raw SQL (`sql_boolean(…)`, whose columns the rollup may not keep). A persisted view of that name (`#@ persist` on the view) answers its own call first. The path report names the reason for each skip, and an answer from a rollup reports its tier in `servedFrom`: `database`, the source's own database.
- **Givens.** A `where:` of the source's own that reads a given (`where: region = $REGION`) and whose every field is a grain dimension is left out of the rollup's build, so its table holds every caller's groups, and is written again on the rollup when it is read, where each caller's givens bind it, so each caller gets exactly live's rows. The routed answer is re-proven in `govern()`, as a gate is: its source must apply exactly the given-reading terms the live source does, or the query is denied. Such a rollup is not read through a join, nor by a query on another source that extends its base (both answered live). A term over a field the grain does not keep (reason `given_where_over_unstored_field`: add the field to the grain), one the source inherits (`inherited_where_with_given`: move it onto the source), or one that reads the current time too, refuses the rollup (`rollup-not-built`; its queries are then answered live, or refused under `refuse`), as does any other build that reads a given (`reads_given`): its table would hold one value's rows. These are the reasons `#(materialize)` and persisted views and queries give the same cases.
- **Hidden grain dimensions.** A `private` or `internal` dimension may be in a grain: it is stored, and stays `private` or `internal` on the rollup, so no query selects it, while a query grouping by the rest of the grain, or a view that reads it, is answered from the rollup. So is a `private` dimension the base inherits from a source it extends in the same file: the rollup's build copy lifts that source's statement, and each between it and the base, so the build can read it, and it stays `private` on the rollup. One declared in another file is never stored, so that rollup is not built (`rollup-not-built`, reason `hidden_field`). A measure the source hides is not built either (`hidden_field`), so no caller reads a hidden field through a rollup that live refuses.
- **Other compile-time refusals.** A valid rollup that a compile-time gate refuses alone is not built, and its measures are answered live (over a live source, 409 where its fallback is `refuse`), while the rest of the package loads: one on a dialect whose connection creates no table (SQL Server), one whose table name another rollup's table holds, or one over a base scoped by a given. The warning is `rollup-not-built`, with `subject` the base, and its message names the base, the grain and the reason. Every rollup refused alone carries this one code, its reason (`access_filter` or `authorize`, `time_zone`, `current_time`, `reads_given`, `inherited_where_with_given`, `given_where_over_unstored_field`, `hidden_field`, `join_not_in_grain`, `unreadable_measure`, `partial_name_collision`, or a gate's) on its record in the build plan's `refusedSources`. A line Publisher cannot read fails the publish and the load: one that does not parse is `rollup-unparseable`, and a value that is wrong, such as an empty `grain=[]`, an empty or non-text `storage=` or an `@env.` reference, is `rollup-invalid` ([fails the load, or refused alone](materialization.md#fails-the-load-or-refused-alone)).

## Declare a rollup

Annotate a **measure** with the grain to store it at:

```malloy
source: orders is duckdb.table('data/orders.parquet') extend {
  dimension: order_day is order_time.day

  #(rollup) grain=["category"]
  measure: revenue is amount.sum()
}
```

That builds one table grouped by `category`, holding `revenue`'s partial sums. A query grouping by `category` reads it; a query grouping by `order_time` does not and serves live.

No `##!` experimental flag is needed. Rollups live in a model Publisher synthesizes alongside yours, and that model declares its own flags.

Name several dimensions in the list — order does not matter, since the grain is canonicalized before it names a table:

```malloy
  #(rollup) grain=["category", "order_day"]
  measure: revenue is amount.sum()
```

A rollup also serves queries grouped by any **subset** of its grain, so this one answers by-category, by-day, and grand-total queries too.

### Several grains on one measure, and why you would

Each `#(rollup)` line is one grain, and each grain is its own table. A line that only deletes keys (`#(rollup) -storage`) declares no grain: it deletes them from the line above it.

```malloy
  #(rollup) grain=["category"]
  #(rollup) grain=["customer_id"]
  measure: revenue is amount.sum()
```

Since one rollup covers every subset of its grain, `grain=["category", "customer_id"]` would cover both queries with a single table. The reason to declare them separately is **cost, not coverage**. A combined grain has roughly the product of its dimensions' cardinalities, so `category, customer_id` can approach the base table's row count and save almost nothing, while either grain alone is tiny. Declaring both gives each query a small table to read, and costs two tables to build and refresh.

### Which rollup answers a query

Where more than one rollup covers a query, the **coarsest** one is used: rollups are offered fewest-grain-dimensions first, and the first that covers answers. With `grain=["b"]` and `grain=["a", "b"]`, a query grouping by `b` alone reads the `b` table.

Grain dimensions are counted, not measured, so this is a proxy for table size rather than a reading of it: three small dimensions can product out smaller than one large one, and where two grains have the same number of dimensions the order between them is arbitrary. Declare grains that cover **different** queries, which is what they are for, rather than several overlapping grains in the expectation that Publisher will pick the cheapest.

A rollup is offered whether or not its table has been built yet, so adding a coarse grain to a package that already has a built finer rollup costs acceleration until the new rollup builds: queries the coarse grain covers are answered from the base rather than from the finer table. Answers are unaffected — an unbuilt rollup recomputes from the base, which is what the query would have done anyway — and it lasts one build.

Rollups are grouped by grain rather than by measure, so ten measures sharing a grain are one table and one `GROUP BY`:

```malloy
  #(rollup) grain=["category"]
  measure: revenue is amount.sum()
  #(rollup) grain=["category"]
  measure: order_count is count()
```

A rollup belongs to the source that declares it: an `extend`ing source gets no rollups from its base's lines, and a query on it is answered live (**Extensions** [above](#rollup-materialization-v2-behind-publisher_materialize)).

## What can be pre-aggregated

A declaration that is wrong as written fails the publish and the load: a `400` from publish and `PATCH`, and a load failure on every other path, a reload, a restart or a package already published included (reported in `ServerStatus.loadErrors`). The codes: `rollup-not-a-measure` when it is misplaced, `rollup-not-mergeable` when the measure is not additive, `rollup-unknown-grain` for a bad grain, `rollup-unknown-key` for a key it does not read, and `rollup-invalid` or `rollup-unparseable` otherwise. The rules are worth knowing before you write the annotation, because the alternative to refusing is worse: a rollup that silently does nothing returns correct numbers, so the only signal is the bill.

### Only measures

`#(rollup)` on a source, dimension, join, or view is refused (`rollup-not-a-measure`). Dimensions appear in a measure's `grain=`; they are what the rollup groups by, not what it stores.

### Only measures whose partials can be merged

A rollup stores a partial aggregate per group, and answering a coarser query merges those partials. That works for `sum`, `count`, `min` and `max`, and not for anything else: an average of averages is not an average.

A filter on the aggregate is fine — `paid is amount.sum() { where: is_paying }` pre-aggregates, because the measure _means_ the filtered value and filtering commutes with merging per-group partials. So is a measure built from such aggregates: a reference to another stored measure, or arithmetic and scalar functions over them (`coalesce(amount.sum() / count(), 0)`). Each aggregate is stored as its own partial and merged at read, so a ratio stays a ratio of totals. `avg`, a distinct count whose field is not in the grain, `stddev` and the like, `all()` and `exclude()` fail the publish and the load (`rollup-not-mergeable`); text outside what is read (`pick`, a cast, a joined source's measure) is a warning, and the measure serves live.

For an average, store the parts and divide:

```malloy
  #(rollup) grain=["category"]
  measure: revenue is amount.sum()
  #(rollup) grain=["category"]
  measure: order_count is count()
```

```malloy
run: orders -> {
  group_by: category
  aggregate: aov is revenue / order_count
}
```

`aov` is not annotated and does not need to be: it is derived from two measures that are, so the query reads the rollup. The same holds when it is declared in the model: `measure: aov is revenue / order_count` needs no `#(rollup)` line of its own, and a query that asks for `aov` reads any rollup that stores both `revenue` and `order_count`.

A declared measure is read that way when every field its expression reads is a measure one rollup stores, or another measure read that way. It has no aggregate of its own (`revenue / count()` would count the rollup's rows, not the source's), no `all()` or `exclude()`, and no raw SQL. A filter that reads a dimension (`revenue { where: category = 'books' }`) reads more than stored measures, so that measure does not qualify. A grain dimension that fans out applies to it as to the stored measures it reads. This holds for a query on the source; one on an extension of it, or one that reaches the measure through a join (`customers -> { aggregate: orders.aov }`), is answered live.

Anything else is answered live, and the path report skips the rollup with `MISSING_FIELD`. A measure with an aggregate of its own, or a filter on a dimension, can carry its own `#(rollup)` line instead; one with `all()`, `exclude()` or raw SQL cannot be rolled up. Publisher 0.18.9 and earlier read a declared measure only with its own `#(rollup)` line; without one, every query on it was answered live with `MISSING_FIELD`.

### A distinct count needs its field in the grain

Distinct counts do not add up: a customer who ordered in two regions is one customer overall, not two. So `count(x)` is stored only when `x` itself is in the grain:

```malloy
  #(rollup) grain=["region", "customer_id"]
  measure: buyers is count(customer_id)
```

The rollup keeps one row per region and customer. A query that groups by `region`, or by nothing, or filters on `customer_id`, counts the distinct customers among those rows. The answer is exact, and it is quick when the grain has far fewer rows than the source. The field may be a one-hop join path in the grain (`grain=["region", "customers.segment"]` for `count(customers.segment)`), and the measure may carry its own filter on the source's own fields (`count(customer_id) { where: status = 'shipped' }`) or be combined with other stored aggregates (`amount.sum() / count(customer_id)`). A filter that reads a joined field (`{ where: customers.segment = 'smb' }`) is a warning, and that measure is answered live. As for every rollup, what the query groups and filters by must be in the grain.

`count(x)` with `x` not in the grain fails the publish and the load (`rollup-not-mergeable`), with a message that says to put `x` in the grain. A distinct count of an expression (`count(upper(email))`) fails the same way: declare the expression as a dimension, put it in the grain, and count the dimension. A distinct count is answered from its own source's rollup only, never through a join from another source.

### Grains name dimensions

A grain may name only dimensions the source itself declares. An inline expression is refused, including a time truncation — this fails the publish and the load:

```malloy
  #(rollup) grain=["order_time.day"]
  measure: revenue is amount.sum()
```

Declare the dimension and name it:

```malloy
  dimension: order_day is order_time.day

  #(rollup) grain=["order_day"]
  measure: revenue is amount.sum()
```

This one looks like a formality and is not. A rollup built from an inline truncation either answers untruncated queries from truncated rows — wrong numbers, quietly — or is never used at all, depending on how the stored column is named. Requiring the dimension makes the rollup addressable by the same name the query uses.

It also pays off: a **coarser** truncation of a stored time dimension routes to the same rollup, so one `order_day` rollup serves day, month, quarter and year queries.

A grain may also name a field through one join of the source, `grain=["customer.region"]` (see **Join paths in the grain**, [above](#rollup-materialization-v2-behind-publisher_materialize)); a path through more than one join fails the publish and the load, so declare a dimension on the joined source and name that.

### Fan-out joins on the base

A source with a `join_many` or `join_cross` can be rolled up. What decides whether an aggregate through a join is stored, and which queries read a grain that fans out, is in **Joins** and **Join paths in the grain** [above](#rollup-materialization-v2-behind-publisher_materialize): an aggregate through a join whose key the grain drops is a warning and serves live, and the package still loads.

## What does not route

Three limits are worth knowing before you decide pre-aggregation will help your workload. None affects correctness — an uncovered query is answered from the base, with the answer it always had — but each means no acceleration.

**A query with an aggregate the rollup does not store does not route.** A rollup holds one row per grain group and a stored partial for each annotated measure, so it answers a query only when every aggregate in it is one of those measures, or an expression over them (`revenue / order_count`, `all(revenue)`). A stored measure filtered in the query (`revenue { where: category = 'books' }`) is not one of them, even with the filtered dimension in the grain: the query is answered from the base, and the path report skips the rollup with `MISSING_FIELD`. Filter with a `where:` on the query instead, or declare the filtered measure in the model and annotate it. An aggregate written in the query itself — `count()`, `qty.sum()`, `count(category)`, `stddev(amount)`, including one in a `nest:`, a `having:`, or a measure an inline `extend` defines — would be computed over the rollup's rows rather than the base's, so the query is answered from the base. To accelerate a count, declare it as a measure and annotate it (`#(rollup) grain=["category"]` on `order_count is count()`), and ask for `order_count`. For the same reason a `select:` or `index:` stage over the source, including one in a `nest:`, is answered from the base: a rollup has one row per grain group, not one per source row.

**A rollup of text that reads different spellings as equal does not route, on Postgres and BigQuery.** The rollup holds one row for all the spellings of a value, so a query on it could not tell them apart as the source does. No query reads such a rollup (since 0.31.1), whichever of its columns the query uses: it is answered from the base's own stored table when it has one, else from the base live, and the path report of a live answer skips the rollup with `COMPARISON_SEMANTICS`. That is a rollup that stores a column of a nondeterministic Postgres collation, of a BigQuery collation (`und:ci`), or of the Postgres types `citext`, `interval` and `bpchar` with no length, and one that stores text whose collation the build did not record, such as a column of a Postgres domain over text. A `citext` or `bpchar` column can still have a rollup that is read: put a dimension that is its plain text (`region::string` for `citext`, `concat(region, '')` for `bpchar`) in the grain in place of the column, and query by that.

**A named view routes when its own query does.** The rollup is read in a copy of your source's own file, so a view it declares is carried onto it and checked for coverage like a written-out query: `run: orders -> by_category` reads the rollup when `by_category`'s query is one the rollup covers.

**A rollup over rows that read a [given](givens.md) is built only when the term can be re-applied.** A `where:` of the source's own that reads a given over grain dimensions only is left out of the build and applied again per caller when the rollup is read. Any other given the rows read (a term over a field the grain drops, an inherited one, a given inside a query-shaped base) refuses the rollup, with a `rollup-not-built` warning (reason `given_where_over_unstored_field` for a term over a field the grain drops, `inherited_where_with_given` for an inherited term, else `reads_given`), and its queries are answered from the base, or refused where it is a live source and the rollup's fallback is `refuse`: the table would hold one given value's rows. A given the rows do not read changes nothing.

**A query grouping by an expression rather than a dimension does not route.** `group_by: order_time.month` is an expression, and the rollup has no such field. Group by the declared dimension (`order_day`) or a coarser truncation of it (`order_day.month`) instead.

## See what a package will build

Rollups appear in the package's build plan before anything is built. Each has `origin: "rollup"` and a `preaggregate` object naming the base source, the grain's dimensions, and the measures served at it:

```bash
curl -s localhost:4000/api/v0/environments/examples/packages/storefront/build-plan \
  | jq '.sources[] | select(.origin == "rollup") | {name, preaggregate}'
```

An older server has no `build-plan` route; read `.buildPlan` off `GET …/packages/storefront` there.

A rollup is declared by no file, so it reports the `modelPath` of the model whose annotations produced it — where you would go to change it.

Nothing about a rollup appears in model discovery. Your model is never edited, so it exports the sources it always did.

## Where the rollup's table is created

A rollup's table is Publisher's to identify — its address and the hash ending its name
derive from the base, the grain and a digest, so the resolver and the content address can
rely on it. With the same `name=` every other table takes, you choose the schema or
dataset it is created in, which on some warehouses you must, and how its name starts.

```malloy
source: orders is bigquery.table('project.raw.orders') extend {
  #(rollup) grain=["category"] name="analytics.orders_rollup"
  measure: total is amount.sum()
}
```

That builds `analytics.orders_rollup__p<hash>`. Everything before the last dot is the
container, and the leaf takes the place of the
[readable name](materialization.md#readable-table-names)'s prefix
(`<package>__<file>__orders_by_category`), as a `name=` does under `scope: "version"`; the
`__p<hash>` that keeps the name unique is always Publisher's, so the table is never at the
`name=` itself. A `name=` with no dot (`name="orders_rollup"`) sets only the prefix, in the
connection's default schema. Without `name=`, the table takes the readable name. The leaf
is written into the name as it reads, lowercased (`OrdersRollup` names `ordersrollup__p<hash>`):
a leaf the name would otherwise rewrite (a space, punctuation, a leading digit, `__`), an
empty one, a container needing quotes, or a leaf ending as Publisher's own names do
(`__p<8 hex>`) fails the publish and the load (`rollup-invalid`), and so do measures at
one grain naming different leaves. Two rollups that compile alike but name different leaves
are two tables. Changing the leaf renames the table, which is rebuilt once under the new
name, and the auto-run that rebuilds it, or a later one, reclaims the old table under
[the rename rule](materialization.md#the-rename-rule): a host-instructed run never does, and none
does while a run still in progress or a run of another serving line names the old table, or while a
source the package serves may be at its name, or while another of the rule's guards holds.

**`namespace=` is retired.** `namespace="analytics"`, the older spelling of the container
alone, fails the publish and the load as `rollup-retired-key`, in any case and beside any other
key, `name=` included. The message names the `name=` to write: `name="analytics.by_<grain>"`
(`name="analytics.by_category"` for `grain=["category"]`). No `name=` leaf can keep the
table's name: `namespace=` built it under Publisher's readable name
(`analytics.<package>__<file>__<base>_by_<grain>__p<hash>`), whose parts are joined by `__`,
which a leaf may not hold. So switching keeps the container and renames the table: it is
rebuilt once under the new name, and the old table is reclaimed under the rename rule, as for
any changed leaf.

**BigQuery requires it.** An unqualified `CREATE` is rejected outright there
(`must be qualified with a dataset`), so a rollup with no container, its own or its
base's, is not built on BigQuery: it is refused at plan, before any warehouse work
(`rollup-not-built`, reason `needs_qualified_name`), and its measures are answered
live. Name a dataset the connection can write — typically a scratch dataset, the same one
you would give a `#(materialize)` source's `name=`. Other engines accept an unqualified name
and create the table in the connection's default schema, so the container is optional
there.

**The namespace has to exist already.** Nothing in Publisher creates a dataset or a
schema, so a name that is merely plausible fails the build. Create it once, and let the
connection's credential create tables in it.

**It belongs to the grain, not to the measure.** A `name=` is written on the same
line as the `grain=` it applies to, and applies to nothing else — two grains are two
tables and can be created in two places:

```malloy
measure:
  #(rollup) grain=["category"] name="analytics.by_category"
  #(rollup) grain=["order_date"] name="archive.by_day"
  total is amount.sum()
```

Measures that share a grain share its one table, so they must agree on where it goes.
Two naming different containers fail the publish and the load (`rollup-invalid`) rather than being resolved silently.
One grain placed in two containers by two lines of one measure is two tables, each built.

**A materialized base lends its own.** If the base carries
`#(materialize) name="analytics.orders_tbl"`, its rollups are created in `analytics`
without being told — a rollup of a table belongs beside it. A rollup's own `name=` overrides that, and is the only option when the base is
not materialized at all, which is common: the annotation goes on a measure, and the
source it belongs to need not be materialized. A rollup's table is never its base's,
whatever the two `name=`s say: the rollup's name always ends in its own `__p<hash>`.

**Changing it does not move a table that already exists.** A container is not part of
what identifies a rollup's contents, so a package whose rollups have already built keeps
them where they are: the annotation changes and the table does not. Ask for the rebuild
explicitly — `malloy-pub materialize --force-refresh`, or `forceRefresh` on the build
endpoint — which is what defeats the unchanged-content skip. Dropping the table by hand
does not, and leaves the manifest pointing at something that is no longer there.

**Its container is plain names.** Write the container as plain identifiers — letters,
digits, underscore, dollar or hyphen — dot-separated where the warehouse needs more than
one part (`name="analytics.t"`, `name="my-project.analytics.t"` on BigQuery). A container
needing quotes fails the load rather than being mangled, because the generated table name
is appended to it and the two halves would then be quoted inconsistently.

## A rollup's `storage=`

A rollup is built in its base's warehouse, beside the base. A `storage=` on a rollup line
(`#(rollup) storage=`) fails the load (`storage-retired`, since 0.28.0): remove it. An empty
`storage=""` names nothing: it fails the publish and the load (`rollup-invalid`). A `storage=` on
the base fails the load too ([Retired `storage=` declarations](extracts.md#retired-storage-declarations)).

## What a rollup stores

**A rollup may not publish what the source hides.** A rollup stores its grain and each
measure's partial. A hidden grain dimension (`private` or `internal`) is stored and
redeclared hidden on the rollup, so no query selects it, as a stored source keeps its
hidden columns. A hidden measure would be served under its name, so `#(rollup)` on
a measure the source does not publicly expose builds nothing, and neither does a grain
naming a `private` dimension the base inherits from a source it extends in another file,
which its build cannot read (one in the same file is lifted in the build copy, and stays
`private` on the rollup).

That is reported as a **warning** (`rollup-not-built`, reason `hidden_field`) that refuses the rollup
alone, rather than failing your publish and load as the mistakes in this section do. Partly because such a package published before the rule existed and
an upgrade must not break it, and partly because the refusal was unfollowable: an
annotation inherited onto a source that then hides the measure would raise it, while that
source produces no rollup at all and exposes nothing.

**A rollup over a stored base builds and serves.** A rollup over a `#(materialize)` base is
planned over the author's rows, and may build from the base's stored table instead, with the same
rows (see **A rollup over a persisted base builds from its base's table, or not at all**, below).
Each grain is one table, alongside the base in the warehouse the base reads from, under the rollup's
[readable name](materialization.md#readable-table-names)
(`<package>__<file>__<base>_by_<grain>__p<hash>`), never the base's. The base's own
`name=` lends its container (above), never its name. A query a rollup covers is answered
from the rollup; one it does not is answered from the base's own stored table, the base's
own measures included.

The refusals are the rollup leg's: a base whose
rows read a given (reason `reads_given`, or `inherited_where_with_given` for one it inherits) or the current time
(reason `current_time`) builds no rollup, and neither does a gated base whose gates
a query could not read the rollup past, by the rules above (reason `access_filter`, or
`authorize` for a lock). Each is a `rollup-not-built` warning, and the measure is served live.

**An uncovered query is answered from the base.** A query no rollup covers is answered live, with the answer it always had; the path report
names each rollup it considered and why that rollup was skipped: two rollups of one source
can be skipped for different reasons (one too coarse, one without a field that
the query reads), and each carries its own.

## Build and refresh

Rollups build with the package's other materializations — on demand, or on the package's schedule. See [materialization.md](materialization.md) for triggering builds, the `malloy-pub` CLI, and scheduling.

Two things are specific to rollups:

**A rollup that has never been built costs nothing but latency.** Queries compile against the rollup and the base together, and until a table exists the base answers everything. You will not see an error, only the performance you had before.

**A stale rollup serves until its bound.** Past its freshness window and within its bound (`freshness.max`, or twice the window) a rollup still answers the queries it covers, marked stale on the path report. Past the bound it drops out of the serving set and those queries fall to the base, which follows the same rule ([inputs §5](inputs.md#5-serving-and-refusal)); under `freshness.fallback="refuse"` they are refused, `409 SOURCE_REFUSED` with `load-table-expired`, rather than recomputed. A rollup whose store fails is retried on the warehouse only when neither it nor its base declares `refuse`.

**A rollup over a persisted base builds from its base's table, or not at all.** A database rollup over a database `#(materialize)` base that stores the base's own rows (not a pair table, and not one whose `where:` reads a given or the current time), reads the base's stored table rather than the warehouse, when the run building it holds that table: built earlier in the same run, or carried forward from an earlier one. Such a rollup builds after every other table in the run, so a base the run builds is there to read; any other rollup keeps its place. It stores the rows of the base's stored table, which equal the warehouse's while that table is current. An incremental base's deletions and restatements below its watermark carry into the rollup. Its `upstreamReuse` reads `reused`, and its `dataAsOf` is the base's when that is older. A rollup with a freshness window reads a carried base only when the base's `dataAsOf` is known and inside the rollup's window, so a rollup is never fresher than the rows it holds; otherwise a standalone run rebuilds the base first and groups the new table, and a run that does not hold a current base table (a host's that neither builds nor references it) fails the rollup as a missing upstream (`chained_upstream_missing`). A rollup over a base that is not persisted builds from the warehouse, since there is no table to read. Every build is strict ([materialization.md](materialization.md#every-build-is-strict)), so a rollup over a persisted base it cannot read is never built by recomputing that base from raw: a rollup that would read its base through a build copy (a given-reading `where:` re-applied at read, a private grain dimension) is refused at plan as `upstream_table_unusable`, and one over a base table holding a 128-bit integer (DuckLake keeps it as a DOUBLE, so its digits are rounded) fails at build. Each answers live.

### Freshness

> **Planned (freshness design v1).** A rollup over a source with a stored table follows that
> table: it is built from it in the same run, skipped when the table has not advanced, and any
> freshness key on it fails the load. Only a rollup over a live source takes its own window, max
> and fallback, else the package default, else the package schedule. The model file's layer and
> the base's declaration are no longer read. 0.26.0 builds the resolution, and a freshness key on a
> rollup over a stored table fails the load as `freshness-key-on-follower` (a warning before
> 0.28.0); see [freshness §3.5](freshness.md#35-rollups-indexes-and-extensions).

A rollup takes `freshness.window=`, `freshness.max=` and `freshness.fallback=`, with the same meaning as on `#(materialize)` ([materialization.md](materialization.md#freshness-a-window-and-a-fallback)):

```malloy
source: orders is duckdb.table('orders.parquet') extend {
  #(rollup) grain=["category"] freshness.window="1h" freshness.fallback="refuse"
  measure: total is amount.sum()

  #(rollup) grain=["order_day"] freshness.window="6h"
  measure: order_count is count()
}
```

Under `freshness.fallback="refuse"`, a query the rollup covers answers 409 `SOURCE_REFUSED` whenever no table of it serves, also when the rollup could not be planned because a table it reads could not be read ([what moves an address](materialization.md#what-moves-an-address)).

A rollup over a stored base follows that base's table: each key it does not write is the base table's resolved one, and a key it writes fails the load as `freshness-key-on-follower` (a warning before 0.28.0). A rollup over a live source takes its own keys, else `materialization.freshness` in `publisher.json`, else, under a package schedule, the schedule. The model file's `##` notes are not read (since 0.26.0, [freshness v1](freshness.md#22-where-a-window-comes-from)). Measures stored in one rollup (one grain and placement) share one table, so they share one freshness: a measure that says nothing takes the others', and two that disagree fail the load (`rollup-invalid`; windows compare as durations, so `24h` and `1d` agree). `freshness.max` is the rollup's own declaration's, else, over a stored base, that table's, never the package's. A key in the group other than `window`, `max` and `fallback` fails the load with `rollup-unknown-key`, and a window or max that is not a whole number and a unit (`s`, `m`, `h`, `d`, `w`), a max shorter than the window the rollup itself writes (one shorter than a window it takes from the package default fails as `freshness-max-below-window`), or a fallback other than `live` or `refuse` (the retired `fail` and `stale_ok` included), with `rollup-invalid`.

## What it costs

A rollup is a table Publisher builds and refreshes, so it is worth being deliberate:

- **A grain near the base's cardinality saves nothing and costs a build.** `customer_id, order_day` on a table with one row per customer per day is a copy of the base. Check the grain's cardinality before annotating.
- **Prefer several small grains to one combined grain** when the combination is large but each dimension is small, as above.
- **A package with no `#(rollup)` pays nothing.** Publisher derives rollups from the compiled model in memory and stops as soon as it finds no annotations, so an unannotated package plans, builds, and serves exactly as it did before.

The [materialization tuning guide](../skills/malloy-materialization/reference/tuning.md) helps decide what is worth storing.
