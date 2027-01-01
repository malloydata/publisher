<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Authorize (Source Access Gates)

> What this is: how authorize annotations gate _who_ may query a source and _which rows_ they
> see.
> Runnable example: [examples/governed-analytics](../examples/governed-analytics). For the base
> mechanism, see [givens.md](givens.md); for row scoping, see [row-level-access.md](row-level-access.md).

> **Operating model.** Publisher is a microservice. It runs locally with your own permissions, or
> inside your cloud behind the gateway or application that authenticates your users; it does not
> authenticate anyone itself. The controls on this page are evaluated against what each request
> carries, so they enforce your policy only when that gateway authenticates the user, sets the
> givens from the verified identity, and is the only way to reach Publisher. See
> [the operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).

**Two annotations, one question each, and the name tells you which.**

| Annotation         | The question it answers                   | A denial is              |
| ------------------ | ----------------------------------------- | ------------------------ |
| `#(authorize)`     | may this caller reach this source at all? | **403**                  |
| `#(access_filter)` | which rows may they see, once they may?   | **200**, with their rows |

Both are applications of [givens](givens.md). They share one grammar and one set of inheritance
rules, and they compose in one direction: the lock runs first, and a caller it refuses never
reaches the filter. A source with no in-scope annotation of either kind is unrestricted.

**Nothing is inferred from the body.** The annotation you write declares which question you are
answering, and the body has to conform or the model does not load — a field path inside
`#(authorize)`, or a bare literal inside `#(access_filter)`, is refused at load naming the other
annotation. There is no shape that quietly changes which question a gate answers.

**The two denial shapes are the whole point of the split.** A filter is grafted onto the query as
a `where:`, so a caller it matches nowhere gets 200 and an empty result — honest, because there
genuinely are no rows for them. A lock is _decided_, before the caller's query is compiled, and
answers 403. That matters most for an aggregate: `sum(salary)` under a grafted `where: false` is
one row of `NULL`, and `count()` is `0`, which is an answer about data the caller was refused.
A lock refuses instead. Deciding before compilation is also what keeps a denied caller's compile
errors from being a schema oracle.

A **403 also covers the case where a lock or a filter cannot be applied at all** — the entry
point renamed or dropped the field the gate reads, or a given it names was not supplied. That is
the fail-closed path rather than a verdict, and it is the one denial shape both routes share.

> ⚠️ **Read [Security model](#security-model) before deploying this as an access control.** A plain given is **caller-asserted**: anyone who can reach the query API can claim a favorable value. A given declared `#(secure)` is a marker for whoever calls Publisher: protect it from your own clients. That caller sets it from its user's verified identity and replaces whatever a client sent, so a gate keyed on secure givens is a real boundary in that deployment. A gate on a plain given is exactly as trustworthy as whatever sets it: an API customer that sets its givens from its own authenticated tier has a real control, and a caller that sets its own has a filter. Neither is, on its own, end-user authentication.

For the gate's own grammar, see [Expression Language](#expression-language) below — it is not the full Malloy expression language. For givens, see [givens.md](givens.md).

## Declaring Gates

A gate is an annotation on its own line directly above a `source:` line — **not** an arbitrary Malloy boolean expression, but one or more terms joined by `and`. Which term shape is legal is decided by which annotation you wrote:

| Written            | Legal body                                                                                                                                    | Illegal body → refusal                                                                  |
| ------------------ | --------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------- |
| `#(authorize)`     | `'<literal>' <op> $GIVEN` — a quoted literal and a given, in either order, since neither side is a column. Plus the `true`/`false` sentinels. | a field path on the left → `row_level_term_in_authorize`                                |
| `#(access_filter)` | `field_path <op> $GIVEN` — a single column or a dotted join path on the left.                                                                 | a literal on the left → `source_level_term_in_access_filter`; either sentinel → refused |

`<op>` is fixed by the given's own declared arity: `in` for a list-typed given, `=` for a scalar one. Nothing else parses — no `or`, no `not`, no `!=`/`<`/`>`/`<=`/`>=`, no function calls, no literal on the right of a row-level term, no given compared to another given. See [Row-level gates](#row-level-gates) for the full grammar and every named refusal.

**Two deliberate exceptions, both on the lock: a body that is exactly `false`, and one that is exactly `true`.** Every ordinary term references a caller-suppliable given, so without them there would be no way to lock a source outright, nor to re-open one. `#(authorize) false` is an unconditional deny and is how you write a locked base; `#(authorize) true` is an unconditional admit, and is the only way to write an extension of a locked base that is deliberately open — a source declaring no gate of its own **inherits** its ancestor's, so omitting the annotation over a `false` base inherits the lock rather than lifting it. "Extension" means `extend` (`include … extend { … }` included), where an own gate replaces the inherited one **on that route**; a query-source derivation (`source: x is locked -> { … }`) carries the base's gate **in addition to** its own, so `true` cannot re-open one — see [The entry point](#the-entry-point-and-only-the-entry-point).

Neither sentinel is legal on `#(access_filter)`. `false` there would be the silent total deny the route split exists to remove — write `#(authorize) false`, which refuses rather than serving zero rows. `true` there is a no-op; delete the annotation, or write `#(authorize) true` if what you mean is re-opening a locked base. A `false` may not share a source with another note at all (`deny_all_with_sibling`); a `true` may not share the lock route with one (`admit_all_with_sibling`), but is live beside an `#(access_filter)` — `#(authorize) true` with `#(access_filter) org_id in $GROUPS` re-opens a locked base while still scoping the rows. See [Recommended pattern](#recommended-pattern-locked-base-and-curated-extensions) below for both in one model.

`true` is the one body in the grammar that turns a gate off, so treat it as a declaration rather than a shrug: on a source with no ancestor gate it changes nothing and reads as "open by decision, not by omission", but on an extension it re-opens whatever the base locked. Publisher counts every one at package load (`publisher_authorize_admit_all_total`) so a deployment can answer "which sources are gated open" without reading every model.

```malloy
##! experimental.givens

#(secure)
given:
  ROLE :: string

#(authorize) 'analyst' = $ROLE
source: orders is duckdb.table('orders.parquet') extend {
  measure: order_count is count()
}
```

- **A source may declare more than one annotation on a route; repeats AND together.** `#(access_filter) region = $REGION` and a second `#(access_filter) org_id in $GROUPS` on the same source both apply, and a caller must satisfy every one of them. `or` is still refused by the grammar, so there is still no way to admit-if-either inside a single gate — see [OR semantics](#or-semantics) for the two-sources alternative.
- **Both only gate from the `source:` line.** The same annotation on a `dimension:`/`measure:`/`join_*:`/`view:` line inside the source, or on a top-level `query:`, is never enforced from there — it fails the load naming the position instead of silently protecting nothing. So does one written inside a view's or query's stages (before `group_by:`, `nest:` and the like) or before a `run:` statement, as `authorize-invalid` or `access-filter-invalid` with its line. See [Enforcement](#enforcement).
- A source with no annotation of its own or inherited is **unrestricted**.

> **`##(access_filter)` (file-level) is deprecated and refused at load.** An earlier version of this
> feature let an annotation written above the file, rather than a source, apply to every source in
> it as a model-wide override. That capability was withdrawn — the raw-warehouse path it existed to
> close is already closed unconditionally by restricted mode (any caller-submitted `duckdb.sql(...)`/
> `duckdb.table(...)` is rejected before any gate runs), so the model-wide reach bought no additional
> protection and was easy to reason about incorrectly. A `##(access_filter)` annotation anywhere in the
> model — including one folded in from an imported file — now fails the load with a message naming
> the remedy: declare `#(access_filter)` on each source it was meant to protect.

> **The string form — `#(access_filter) "<expr>"` on the `source:` line itself — is retired and refused
> at load.** Either quote is refused: `#(access_filter) 'org_id = 999'` takes the same path as the
> double-quoted spelling, since Malloy accepts either for a string literal. If you are looking at an
> older example that annotates the `source:` line with a quoted expression, it is the form this page
> used to describe; it no longer loads. The refusal is:
>
> > The string form of `#(access_filter)` (a Malloy-quoted expression on the `source:` line) is no
> > longer accepted. Replace it with the unquoted expression, carried by a `#(access_filter)`
> > annotation on its own line directly above the `source:` line
>
> and names the exact rewrite per finding — drop the quotes, keep the annotation on its own line.
>
> **The refusal reads only the model's OWN top-level sources, but every `.malloy` in the package is
> its own model load.** The check reads the annotations a source declares in the model currently
> loading, so a string-form gate reached through an `import` is invisible to the importing model's
> load. That is not a corpus blind spot in practice: package load compiles **every** `.malloy` file
> in the package tree, and any per-model compile failure aborts the whole package load, so the file
> that declares the gate is itself refused with the paste-ready rewrite. A string-form gate anywhere
> in a package therefore fails that package's load, whatever imports it.
>
> **The residual case is a declaring file outside the package tree.** Nothing compiles it on its own,
> so no load error names it, and the importing model's own load does not see it. It still denies: a
> quoted string compiles to a string literal rather than a boolean, so it fails to lift as a filter
> condition and the request is refused, with no author-facing detail. **It is counted, but only
> coarsely.** The refusal books `publisher_authorize_row_level_total{decision="denied_by_gate"}` like
> any other fail-closed rejection, so a package denying every caller _is_ visible as a rate. What it
> does not book is the finer label: the request-time classifier returns `rejected` with no `cause`,
> and that recorder only fires when there is one, so do not go looking for it under
> `publisher_authorize_row_level_rejected_total{cause="legacy_string_gate"}` — that label covers only
> the in-tree string form the load-time check can see. See
> [Gate metrics](#gate-metrics). Fail-closed, but confusing — the package loads,
> appears to work, and denies every caller with no compile-time hint of why. Alert on the
> `denied_by_gate` rate; a debug log naming the graft target is what tells you a string form is the
> cause.
>
> **An annotation anywhere other than directly above a `source:` line is also refused at load** —
> the earlier `internal dimension: authorized is <expr>` form (the annotation on a `dimension:`
> line inside the source) included. The refusal is:
>
> > A `#(access_filter)` annotation is never enforced at:
> >
> > - on field "authorized" of source "orders"
> >   A gate only applies where model load looks for one — a `source:`'s own annotation, or one it
> >   inherits from an `extend`/query-source base.
>
> naming every misplaced annotation the load finds. The remedy is the same: move the expression to
> a `#(access_filter)` annotation directly on the `source:` line.

### Expression Language

The body is **not** an arbitrary Malloy boolean expression. It is one or more terms joined only by `and`, each one of two shapes, spelled out by `authorize_grammar.ts` — and which shape is legal follows from which annotation carries it:

- **Source-level**, for `#(authorize)`: `'<literal>' <op> $GIVEN` — a quoted string literal and a given. Either order reads the same and both parse.
- **Row-level**, for `#(access_filter)`: `field_path <op> $GIVEN` — a single column, or a dotted join path, on the left. Not reversible: its column is what the graft filters on.

`<op>` is `in` when `$GIVEN` is declared as a list (array) type, and `=` when it is declared scalar — the operator is not a free choice, it is fixed by the given's own declaration. Everything else is refused at load, each with its own named cause (`AuthorizeGrammarRejectionCause`):

```malloy
// A lock: a rule about the caller. `=`, because `ROLE` is declared scalar.
#(authorize) 'analyst' = $ROLE
source: a is duckdb.table('orders.parquet') extend {}

// A row filter. `in`, because `GROUPS` is declared list-typed.
#(access_filter) org_id in $GROUPS
source: b is duckdb.table('orders.parquet') extend {}

// Two row-level terms on one line. The operator follows each given's arity.
#(access_filter) region = $REGION and org_id in $GROUPS
source: c is duckdb.table('orders.parquet') extend {}

// The same filter written as repeated notes: a route's own notes AND together.
#(access_filter) region = $REGION
#(access_filter) org_id in $GROUPS
source: d is duckdb.table('orders.parquet') extend {}

// A path through a `join_one` is a field path like any other. Through a join
// that fans out it is refused (`fanout_path`), because the gate would multiply rows.
#(access_filter) account.org_id = $ORG_ID
source: e is duckdb.table('orders.parquet') extend {
  join_one: account is duckdb.table('accounts.parquet') on account_id = account.id
}

// Both routes on one source. The lock decides first; a caller it refuses gets
// a 403 and never reaches the filter.
#(authorize) 'admin' in $GROUPS
#(access_filter) org_id in $GROUPS
source: f is duckdb.table('orders.parquet') extend {}

// Admit nobody. Only on the lock — `#(access_filter) false` is refused,
// because a total deny that answers 200 with zero rows is the shape this
// route split exists to remove.
#(authorize) false
source: g is duckdb.table('orders.parquet') extend {}

// Admit everybody, explicitly. The only way to re-open an extension of a
// locked base, since a source declaring no gate inherits the base's.
#(authorize) true
source: h is g extend {}
```

`false` and `true` are the only bodies naming no given, and the only ones that are not terms — neither may appear inside an `and`, so `true and org_id in $GROUPS` is read as an ordinary two-term body whose first term is malformed, not as an admit-all.

is legal; none of the following are:

| Body                                                              | Cause                                                                | Why                                                                                                                                                                                                                                                                                                               |
| ----------------------------------------------------------------- | -------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| (nothing / whitespace)                                            | `empty_body`                                                         | a gate must say something                                                                                                                                                                                                                                                                                         |
| `$ROLE = 'analyst' or org_id in $GROUPS`                          | `compound_boolean`                                                   | `or`/`not` are not joins the grammar accepts — see [OR semantics](#or-semantics)                                                                                                                                                                                                                                  |
| `org_id != $GROUPS`                                               | `negated_operator`                                                   | no `!=`                                                                                                                                                                                                                                                                                                           |
| `org_id > $MIN`                                                   | `comparison_operator`                                                | no ordering comparisons                                                                                                                                                                                                                                                                                           |
| `$ROLE = 'analyst'`                                               | `left_not_field_path`                                                | the given must be on the right; a source-level term's left side must be a quoted literal                                                                                                                                                                                                                          |
| `region = 'us-west'`                                              | `missing_given_reference`                                            | every term must reference exactly one given                                                                                                                                                                                                                                                                       |
| `authorized` (a bare field reference)                             | `malformed_body`                                                     | no function calls, no bare booleans other than the whole-body `false`/`true` sentinels, only the two term shapes above                                                                                                                                                                                            |
| `region = $REGION and org_id = $REGION`                           | `duplicate_given`                                                    | one given per term                                                                                                                                                                                                                                                                                                |
| `region = $A and region = $B`                                     | `duplicate_field_path`                                               | one field path per term                                                                                                                                                                                                                                                                                           |
| `'x' = $ROLE and org_id in $GROUPS`                               | `row_level_term_in_authorize` / `source_level_term_in_access_filter` | each annotation admits exactly one term shape, so a mixed body fails on whichever term does not belong                                                                                                                                                                                                            |
| `$GROUPS in 'finance'`                                            | `reversed_in_operands`                                               | `in` is not reversible the way `=` is; Malloy rejects array-in-string membership, so write the literal first (`'finance' in $GROUPS`)                                                                                                                                                                             |
| `org_id = $GROUPS` where `GROUPS` is list-typed                   | `operator_arity_mismatch`                                            | a list-typed given takes `in`, not `=`                                                                                                                                                                                                                                                                            |
| `kids.name in $GROUPS` where `kids` is a `join_many`/`join_cross` | `fanout_path`                                                        | a row-level term cannot read through a fan-out join — see [Row-level gates](#row-level-gates)                                                                                                                                                                                                                     |
| `org_id in $GROUPS` inside `#(authorize)`                         | `row_level_term_in_authorize`                                        | the lock decides about the caller, not the row; move the term to `#(access_filter)`                                                                                                                                                                                                                               |
| `'finance' in $GROUPS` inside `#(access_filter)`                  | `source_level_term_in_access_filter`                                 | a constant predicate is not a row filter — it would serve a refused caller 200 with zero rows. Move it to `#(authorize)`, which refuses them                                                                                                                                                                      |
| `false` or `true` inside `#(access_filter)`                       | `sentinel_in_access_filter`                                          | both sentinels live on the lock; `#(authorize) false` to deny, `#(authorize) true` to re-open, and delete the annotation if you meant nothing                                                                                                                                                                     |
| `#(authorize) false` alongside any other note on the same source  | `deny_all_with_sibling`                                              | a deny-all admits nobody, so a sibling note can never change what is served; delete whichever is wrong                                                                                                                                                                                                            |
| `#(authorize) true` alongside another `#(authorize)` note         | `admit_all_with_sibling`                                             | a route's notes AND together, so `true and x` reduces to `x` and the admit-all is dead text; delete whichever is wrong. Beside an `#(access_filter)` it is legal, since `true` sheds only the lock's inherited gate. Carrying **both** sentinels is reported as `deny_all_with_sibling` — the fail-closed reading |

Embedded string literals follow ordinary Malloy syntax: single-quote them as usual (`'analyst' = $ROLE`).

## Row-level gates

A row-level term references a row field — its own source's, or one reached through a join — instead of a literal, and it is the only shape `#(access_filter)` accepts. It is enforced as a row filter on the entry-point source: the condition is grafted onto the source the query enters through and evaluated by the same query, so a caller it matches nowhere gets a 200 with an empty result. See [Row-level access](row-level-access.md#row-level-access-control) for what that means for the caller, and [security-posture.md](security-posture.md#row-level-access-rows-are-protected-the-schema-is-not) for the trade it makes.

```malloy
#(access_filter) org_id in $GROUPS
source: a is duckdb.table('orders.parquet') extend {}

#(access_filter) childtable.name = $BOB
source: b is duckdb.table('orders.parquet') extend { join_one: childtable on id = childtable.id }

#(access_filter) region = $REGION and org_id in $GROUPS
source: c is duckdb.table('orders.parquet') extend {}
```

**The grammar is the accepted-shape allowlist now, checked at load, before anything touches the compiled IR.** A gate that is not one of the two term shapes above, joined only by `and`, is refused with a named `AuthorizeGrammarRejectionCause` before Publisher ever tries to graft it — there is no request-time surprise from an accepted-but-oddly-shaped expression, because nothing outside the grammar is accepted at all.

**The operator is fixed by the given's arity, so a scalar/array mismatch is a load-time refusal, not a request-time warehouse error.** `org_id in $GROUPS` requires `GROUPS` to be declared as an array type; `region = $REGION` requires `REGION` to be declared scalar. Either mismatch is `operator_arity_mismatch` at load, naming the source — there is no `upper(region) = $REGION`, `region like $PAT`, or `amount + 1 > $AMOUNTMIN` shape to reach the warehouse with the wrong comparison, because none of those parse as a term in the first place.

**Negation is banned outright, not merely warned about.** `not (org_id in $GROUPS)` is `compound_boolean` at load, on both routes, and so are `org_id not in $GROUPS` and `!(…)`. The empty-given inversion — "in nothing" negated matches every row — cannot be written. The load still scans each compiled gate for a negated membership as a second check (`row-level-gate-negated-membership`), which no gate the grammar accepts triggers; a gate nested too deeply for that scan to finish warns `row-level-gate-unchecked` instead, since it was not checked.

**A given with a declared default is refused outright, unconditionally.** **G4** (`validateSourceLineGateGivenUsage` in `gate_dimension.ts`) checks that _any_ given a gate references carries no default. An unsupplied given would otherwise silently resolve to its default and admit or exclude rows the gate meant not to, so this is refused at load rather than reasoned about case by case — declare every given a gate references with no default.

**A given the gate references that is not on the model's own given surface fails at load too, with no separate check needed for it.** The gate's expression is validated by compiling it as a probe query against the model's own given namespace, so an undeclared or out-of-reach given fails that compile with Malloy's own error before anything `#(access_filter)`-specific runs. The reach is the same one hop [givens.md](givens.md) describes for the ambient namespace: import the given (`import { GROUPS } from "…"`) if it lives further away.

> **A gate on a joined field turns a `join_one` LEFT JOIN into an INNER JOIN.** The filter is applied inside the entry source's own build, before any aggregation, so a parent row with no matching child — and so no value to satisfy the gate — drops out of the result entirely rather than surviving with nulls. That is fail-closed (a row the gate cannot evaluate is a row it does not admit), but it changes cardinality invisibly if you expected the join's usual left-join behavior.

**The pre-compile check never grants, and rarely denies now either.** Every gate is now enforced the same `row_level` way, so the request-time graft is what decides admission — there is no more shape-based pre-compile classification that can refuse a gate before compiling. What is still checked before there is a compiled query is whether the gate's expression can be resolved against the entry point at all (an entry point that renamed or dropped a field it reads); that failure denies with a 403 rather than serving unfiltered. See [Enforcement](#enforcement).

**A derivation that drops the column a gate reads fails CLOSED, the opposite of the retired form's behavior.** `source: derived is locked extend { except: org_id }` (or an `accept:` that just doesn't re-list `org_id`) no longer compiles the graft at all — the probe that validates the gate can't resolve the field, so the derivation either fails the load (if `derived` is the one that authored the gate) or, when `derived` merely _inherits_ `locked`'s gate, loads with a warning and denies every request against `derived` specifically at 403 while `locked` itself keeps serving normally. This is the reverse of the retired form's known gap, where the same derivation dropped the boolean gate _field_ and served every row silently — see [Known limitations](#known-limitations).

> **`except:`-ing the gate's column and then `rename:`-ing a _different_ column onto that exact name
> is denied, not misbound.** `source: w is locked extend { except: org_id } extend { rename: org_id
is owner } ` compiles — there is once again a field named `org_id` for the gate's probe to resolve
> — but Publisher checks, at request time, that every filter the executed struct inherits (a graft
> like this one, a plain author `where:`, or a join's own filter) still binds to the same field the
> declaring source named, not merely to a field with the same name. A rename that swaps in a
> different column under the gated name fails that check and is refused with the same 403 the gate
> itself uses, rather than served filtered on the wrong values. The check holds whatever
> `#(authorize)` lock the source declares or inherits.

> **Know this: a time-based gate is evaluated in the query's time zone.** In
> `#(access_filter) dday = $ON_DAY`, where `dday is ts.day`, Malloy computes `ts.day` and the grafted
> `where:` in the query's `timezone:`, so a query that chooses its zone shifts which rows the gate
> admits, by up to 14 hours either side of midnight. For this live behaviour, served answers match a
> live run; this is how the gate is evaluated. When the gate is an access boundary, gate on a column
> that already holds the date or key (a `date`-typed column or a `tenant_id`), not a timestamp
> truncated in a query stage or an `extend` dimension, or make sure the rows either side of the
> boundary belong to the same tenant. See
> [row-level-access.md](row-level-access.md#a-time-based-gate-is-evaluated-in-the-querys-time-zone).

> **Know this: an inherited gate filters a `->` derivation's input.** Over a source `sales` gated
> `region = $REGION`, a derivation
> `source: shares is sales -> { group_by: region, category; aggregate: total, share is total / all(total) }`
> runs over only the rows the gate admits for the caller: `all()`, `exclude()`, window functions,
> `calculate:`, a top-N `limit` and a rename (`group_by: region is category`) all see the caller's
> rows and no others, and the derivation need not keep the gate's column. A chain of derivations
> applies the gate at its innermost base. A gate declared on the derived source itself filters that
> source's own output instead, after its query has run over every base row. Until 0.17.0 an inherited
> gate also filtered the output; see the release notes. See
> [row-level-access.md](row-level-access.md#an-inherited-gate-filters-a-derivations-input).

### Row-level gates and database persistence

A row-level gate proven attributed to its entry point (see
[materialization.md](materialization.md#access_filter-gated-sources-and-materialization)) is the ONE
`#(access_filter)` shape eligible for a database `#(materialize)`, and its table answers only when the gate, and each other condition of the query, compares [unchanged columns of real tables](materialization.md#what-an-access-rule-may-compare). Persisting the source changes only where
its rows are read FROM; the gate itself keeps running live, on every query, exactly as described
above — a materialized entry point is not served frozen with respect to who may see what. What can go
stale between rebuilds is the row DATA the gate filters on: a row whose access decision changed (say,
it changed owner) keeps serving to its former owner until the source rebuilds. See
[materialization.md](materialization.md#the-freshness-contract-for-a-gated-database-table)
for the full contract and how to bound that staleness. The same bar admits
a `#(materialize)` source whose own gate is a row filter, an
`#(authorize)` lock (its own or one it inherits from a source it derives from or extends), or both.
Its table, in the author's warehouse, holds every caller's rows, and the gate is grafted and proven
on each read through Publisher, exactly as on live. A row filter the source inherits, a gate reached
only through a join, and a gate over a source whose build would substitute a given stay refused. A
rollup over a gated source follows the rule below.

**`#(rollup)` rollups.** A materialization v2 `#(rollup)` rollup over a source whose every
gate is its own (or a lock that reads no row field) is built in the source's own warehouse and read
past the gate, the same way: the queried source
is redeclared over the rollup with its own gates and keeps its identity, so this section's rules hold
on it unchanged — the gate is grafted onto it per request, proven bound to the source's own field, and
a gate that cannot be grafted denies. It is built only when every field the gate reads is one of the
rollup's grain dimensions (so filtering the rollup's groups admits exactly the rows live admits), and
read only when the gates on the rollup equal the live entry point's; otherwise the rollup is not built,
or the query is answered live. One table holds every caller's groups, filtered per caller at read, so the
staleness contract above applies to it as to any database table. See [preaggregation.md](preaggregation.md#rollup-materialization-v2).

Declare the gate the same way as on any other source — directly above the `source:` line, whether or
not the source is also tagged `#(materialize)`:

```malloy
#(access_filter) org_id in $GROUPS
#(materialize) name="orders_summary"
source: orders_summary is orders_raw -> {
  group_by: org_id, category
  aggregate: total is amount.sum()
} extend {}
```

### Warehouse-side policies and stored tables

A gate here is evaluated per request against a stored table as against the warehouse. A policy the warehouse enforces by principal is not. The principal a connection runs as is not part of a stored table's identity, so one stored table serves every principal on the connection, built with what its first builder could see. A connection whose principals see different rows (warehouse row-level security, masking policies, authorized views) must not use stored tables, or must be split into one connection per visibility class. See [materialization.md](materialization.md#one-stored-table-serves-every-principal-on-a-connection).

## The `#(authorize)` lock

`#(authorize)` answers one question: **may this caller reach this source at all?** Its body is a
rule about the CALLER (a source-level term, `'literal' <op> $GIVEN`) rather than about the row. It
shares the grammar, declaration position, and load-time validation described above — see
[Declaring Gates](#declaring-gates) and [Expression Language](#expression-language) — with four
things specific to it.

**Author joins are not gated, and that is the first thing to know about the word.** A lock is a
statement about who may query the source it is declared on, not about everything reachable beneath
it. An author joining a locked source into an ungated model source does **not** carry the lock
along, so the ungated source serves its rows. The author-facing rule: joining sensitive data into an
ungated source publishes it — put the lock on the source callers enter through. A join the _caller_
writes is different: it is the caller entering the joined source, so its lock is decided. See
[The entry point](#the-entry-point-and-only-the-entry-point).

- **Every term must be source-level.** A row-level term (a field path on the left) inside a
  `#(authorize)` body is refused at load as `row_level_term_in_authorize`, naming the rewrite: move
  the term to `#(access_filter)`. Both sentinels live on this route and only this route.
- **It is DECIDED, and a caller it does not admit gets a 403.** The condition is evaluated from the
  compiled expression against the caller's givens, before their query is compiled. Nothing is
  grafted, so there is no shape in which a refused caller receives a row count, a `NULL` aggregate,
  or a compile error that reveals whether a field exists.
- **It inherits through `extend` the same way `#(access_filter)` does, evaluated per route.** An
  extension that declares its own `#(authorize)` replaces the base's on that route only; it still
  carries whatever `#(access_filter)` it inherited (or declared) unchanged, and vice versa. A source
  that inherits a filter from its base but declares its own lock is correctly "own" for one route
  and "inherited" for the other.
- **It runs BEFORE the row filter — it never bypasses it, and the filter never softens it.** There
  is deliberately no spelling anywhere in this grammar for "admit and skip the row filter". A source
  gated by both `#(access_filter) org_id in $GROUPS` and `#(authorize) 'finance' in $GROUPS` refuses
  a non-member outright; a member then sees only their own orgs' rows.

```malloy
#(secure)
given:
  ORG_ID :: string
  GROUPS :: string[]

#(access_filter) org_id = $ORG_ID
#(authorize) 'finance' in $GROUPS
source: orders is duckdb.table('orders.parquet') extend {}
```

The API reports the two routes separately, each under the field named for its own annotation:
`Source.authorize` carries the lock's effective texts, `Source.accessFilter` the filter's. See
`api-doc.yaml`.

**Comparison is exact, and does not use the warehouse's collation.** The lock is decided in
publisher rather than by the database, so `'Finance'` does not match `['finance']`. On a MySQL
tenant, whose default collation is case-insensitive, a gate of this shape used to admit that
caller. It fails closed, but it is a real behavior change — normalize case where you resolve
identity into givens.

**`/compile` evaluates the lock.** If reaching a source is what the word means, then reading its
SQL is reaching it, so a caller the lock refuses cannot compile against a locked source and
`includeSql` returns nothing. The cost is deliberate and worth stating plainly: an author outside
the group can no longer compile-check a source they are not admitted to. `#(access_filter)` keeps
the presence-not-truth rule described under [Enforcement](#enforcement) — it has no whole-source
answer to evaluate, and `/compile` returns a schema rather than rows.

## Semantics

### OR semantics

**`or` is not accepted anywhere in a gate body — `compound_boolean` at load, unconditionally.** Repeats on the same route AND rather than OR (see [Declaring Gates](#declaring-gates)), so there is still no way to express disjunction on a single source: not by writing `or` in the expression, and not by declaring more than one note — that combines conditions, it does not offer a choice between them.

The replacement pattern is two sources instead of one disjunction: give each admitted population its own extension source, each with its own conjunctive gate, over the same base. Every ordinary term must reference a given — see [Declaring Gates](#declaring-gates) — but `#(authorize) false` is a deliberate exception, so a base can still be locked outright:

```malloy
#(secure)
given:
  TENANTS :: string[]

// Locked: a direct query is refused with a 403.
#(authorize) false
source: orders_base is duckdb.table('orders.parquet') extend {}

// Each admitted population is its own extension. `true` sheds the base's
// lock; the filter then scopes the rows.
#(authorize) true
#(access_filter) tenant in $TENANTS
source: orders_for_tenants is orders_base extend {}
```

A caller who would have satisfied one arm of an old `or` now queries the extension whose gate their given satisfies, instead of a single source whose gate tries to satisfy everyone at once.

The same shape is also the admin escape hatch: add a further extension over the same locked base whose rule is a lock on the caller rather than another arm of the row-level rule.

```malloy
#(secure)
given:
  ORG_ID :: string[]
  GROUPS :: string[]

#(authorize) false
source: orders_base is duckdb.table('orders.parquet') extend {}

#(authorize) true
#(access_filter) org_id in $ORG_ID
source: orders is orders_base extend {}

#(authorize) 'admin' in $GROUPS
source: orders_admin is orders_base extend {}
```

Each extension replaces the base's `false` on the lock route with its own rule. `orders_admin` is locked to the admin group and, admitting no filter, serves every row to whoever passes; `orders` is open to everyone and scoped per row. The disjunction between an ordinary caller and an admin one is expressed the only way this grammar allows a disjunction: as two entry points, never as `or` inside one gate.

### The entry point, and only the entry point

Authorize is checked on the source the query **enters through** — the run target. A gate answers "who may query this source", not "who may read everything reachable beneath it".

- **Author joins are not gated — on either route.** A gate on a source reached only via a `join_*` the _model_ declares **does not fire** — at any depth (A→B→C), aliased, across files, or as a member of a joined composite. `run: joiner -> { … }` where `joiner` joins a gated base returns rows regardless of the base's own gate. **This is the rule authors have to design around:** joining sensitive data into an ungated source publishes it. Search follows the same rule: when the package does not serve the joined source itself, an `#(index)` dimension of it is indexed on the joining source, under the joining source's gate. With dimension value search on and an embedding provider configured, its values go to that provider unless `fcj.valueEmbeddings` is off. A field reached through a source whose gate denies every caller is not indexed, whether or not the package exports that source ([configuration.md](configuration.md#dimension-value-search)). Put the gate on the source callers enter through, and use [access modifiers](https://docs.malloydata.dev/documentation/experiments/include) (`include { public: …, private: * }`) to control what an extension re-exposes.
- **Naming the join in the query does not gate it either.** Before compiling, Publisher scans the query's code for the name of every locked source and decides each lock it finds, so a refused caller gets the lock's 403 (or the boundary's 404) instead of a compile error that describes the locked source's columns. A join the run target declares is the exception: when the run target is admitted and declares `join_one: salaries on …`, the text `salaries.salary` (or `salaries.*`) reads through that join, its columns are already published through the run target, and the lock is not decided for it. So `run: headcount_by_dept -> { aggregate: total is salaries.salary.sum() }` returns rows to a caller `salaries`'s lock refuses, exactly as it does with the join declared as `join_one: pay is salaries` and read as `pay.salary`. Every other use of the name in code is still decided: `salaries` as the run target, in a join the caller writes, or alone. Two reads through model joins are still refused too, though they would return only what the model publishes: a path through another join (`a.salaries.salary`), and a run target the request declares over the model source (`source: mine is headcount_by_dept` then `run: mine -> { … salaries.salary … }`). Write the first from the source that declares the join, and run the second against the model source by name. A comment or a string literal is not code, so `// salaries` or `where: note = 'salaries'` decides nothing.
- **Caller joins are gated like a run target.** A join written in the request's own text — an `extend { join_* }` on the run target, a query-local `join_one` inside `-> { … }`, a join inside a caller `source:`, `query:`, view or nest, a query-expression or named-query join, an inline `extend` over a model source — is the caller entering that source, so its gate applies to it:
  - an `#(authorize)` lock is decided and a caller it does not admit gets a 403 naming the caller's own alias;
  - an `#(access_filter)` is grafted into the caller join's `ON`, so rows the caller may not see come back as nulls on the join side rather than dropping the row;
  - a composite join is refused at 403 when any member carries a row-level gate, and its locks are ANDed across the composite and every member;
  - a join whose chain to model sources cannot be established is refused: 404 when the [query boundary](discovery-and-access.md) is active, 403 in a model that declares a gate, and admitted in a model with neither. A join to a query source the _model_ declares is anchored on that source, whatever its base is — a named source or an inline `table(...) extend { … }` — because the derivation already carries the base's gate; only a query source the caller writes has its base walked;
  - a join to a source the request itself declares is gated from that source's compiled definition, as a request-declared run target is.

  A join counts as the author's only when its location is in one of the model's own files, so a join the caller adds to a model `query:` it runs is still the caller's. On `/compile` this applies at `append` scope; a `file` or `package` submission is the author's own file, so its joins are author joins. Author joins inside a source the caller joins are still not walked, and a query that carries a caller-join row gate is never served from storage or a pre-aggregation. One author join is filtered alongside a caller join, in the safe direction: a join through a named query over an _imported_ source, once a caller join grafts that source's filter.

- **A gate MAY reference a field on a joined source — that is not the same as the joined source's own gate firing.** `#(access_filter) childtable.name = $BOB` declared on the entry point itself is enforced: the join it needs is emitted as part of the entry point's own build. The rule above is unchanged — a gate declared ON `childtable` still does not fire when `childtable` is only reached via a join from an ungated entry point. Referencing a joined field from the entry point's _own_ gate, and a joined source's _own_ gate firing, are two different things; only the first is supported.
- **Extend: own gate replaces, otherwise the base's carries.** `source: b is a extend { … }` is governed by `b`'s own `#(access_filter)` annotation when it declares one — that replacement is the [curated-extension idiom](#recommended-pattern-locked-base-and-curated-extensions). When `b` declares none, Malloy copies `a`'s annotation onto `b` by reference, so `a`'s gate still applies to `b` too. That holds however `b` is decorated: a render tag or doc comment on `b` does not remove it.
- **A derivation that drops the column a gate reads fails CLOSED** — see [Row-level gates](#row-level-gates) above, and the request-time binding check that closes the rename-collision case there.
- **Caller-submitted text may not declare a gate at all.** Either annotation anywhere in the `query` text of a query request, or in the `source` text submitted to `/compile` — the file-level `##(…)` and retired string-form spellings included — is rejected with a 400: a gate is the model author's to declare. The one place either may be named is prose: the body of a `#|(markdown)` or `#|(text)` block note, or the rest of a `#(markdown)` or `#(text)` line note (`##` too), which Malloy reads as one prose note. A note routed anywhere else (`#(Markdown)`, `##(markdown)#(authorize)`), a comment, or a string still counts, and text with a lexer or parser error or an unclosed block is matched as a whole, as are `sourceName` and `queryName`. Notebook cells are package content, so an author's gate there works normally. The Console's notebook and dashboard editors save through `/compile`'s `file` scope, so a save whose text declares a real gate outside prose is refused with this 400: the editor opens such a file but cannot save it, and gates belong in the model file.
- **Query-source derivation is ADDITIVE, not a replacement** — and this is where it parts company with `extend`. `source: laundered is locked_src -> { … }` always carries `locked_src`'s gate, whether or not `laundered` declares one of its own: the collection recurses into the base unconditionally, and the two gates apply as separate entries. So an own gate can only narrow a query-source derivation, never replace one — `#(authorize) true` on a `->` derivation of a `false` base is still refused, because the base's `false` is still there. To re-open a locked base, derive with `extend` (or `include … extend { … }`), where an own gate does replace. Reaching the same derived source via an _author_ join is still not gated at all. An inherited row filter scopes the derivation's _input_: it filters the base's rows before the derivation runs, so `all()`, `exclude()`, window functions, `calculate:` and `limit` see only the caller's rows — see [Row-level gates](#row-level-gates).
- **A `sql()` that embeds a gated source does not load.** `source: s is duckdb.sql("""select * from (%{ locked -> { … } })""")` (any connection's `sql()`, and `%{ locked }` too) compiles the embedded read into SQL text, where no gate can be checked or grafted, so it used to serve `locked`'s rows to every caller. Model load now refuses any `sql()` whose `%{ … }` reads a source carrying `#(authorize)` or `#(access_filter)`, own or inherited, at any nesting depth and across imports, in a source, a named query, a model-level `run:` statement or a notebook cell, with a 424 (`ModelCompilationError`) naming the embedding source and the gated one. An embed Publisher cannot resolve is refused too. Query the gated source through Malloy instead (derive from it with `->` or `extend` it, so its gate applies), or remove the gate if the source is meant to be open.
- **A derivation the caller declares is decided by the gate it inherits, on `/query` and `/compile` alike.** `source: mine is orders extend {}`, `source: mine is orders -> { … }`, a caller `query:` extended into a source, and the same through a model _named query_ (`source: mine is q_model extend {}`) or a model query source all carry the base's gate: a lock admits the caller it admits and refuses the rest, and a row filter returns the rows `run: orders -> …` returns. One shape is refused instead: a `->` source the text declares whose output drops the field the row filter reads (`source: mine is orders -> { aggregate: n }`) is a 403, because the binding check reads that output. Write its steps in the `run:` itself (`run: orders -> { … } -> { … }`), which answers; the 403's message says so once the caller has sent every given the filter reads. A caller join to such a source carries the base's gate too, and there a `->` source that drops the field answers: the join reads only the rows the filter admits, and a caller missing a given the filter reads is denied. A caller join to a source declared over an exported named query whose own base is hidden is the query boundary's 404. A named query is followed to the source it runs against; one the scan cannot follow stays refused. `/compile` does not run the request-time binding check, so a derivation that rebinds or drops the gate field is admitted there and still refused by `/query`; `/compile` executes nothing, so no rows are served.
- **A composite run target resolves precisely.** When the run target is `compose(a, b)`, Malloy resolves it to exactly one member branch per query and that branch's gate applies. A gate or `#(filter)` that reads a field through a _joined_ composite is refused at 403, because the member Malloy resolves depends on the caller's query.

### Gates are edge controls

A gate governs one door: the source a query enters through. It is not a property of the rows behind that door. A source an author joins in has its own gate, but that gate governs a different door, so it is not consulted when a query arrives through the joining source. Two entry points onto the same base can therefore admit different callers, and that is the design: a [curated extension](#recommended-pattern-locked-base-and-curated-extensions) opens a locked base to one role, and a second extension can open it to another.

Under that design, an author join from a broader entry to a stricter source is the author's choice of what that door exposes. Publisher cannot tell a deliberate door from a mistake. So a join-bypass finding is a warning in every package, one that asks "did you mean this door to expose that?"; the server refuses a join bypass nowhere, whether or not the package declares `#(carries)` or `#(classification)`. Those two annotations add checks of their own and change nothing about how gates load (see [classification.md](classification.md#carries-the-classes-an-entry-point-may-expose)). The hard stop for a bypass is a [compliance review](compliance-review.md) run in CI, whose `loads:join` check fails on each warning.

### Author joins are checked at load

A join the **caller** writes is gated, as the caller entering that source (see [Enforcement](#enforcement)). A join the **author** writes is not: it is part of the entry source's own build, so a published source that declares `join_one: person is people` hands `people`'s rows to every caller it admits, with `people`'s gate never consulted. The two fixes are the author's: scope the entry source on the same given the joined source is scoped on (`#(access_filter) person.org_id in $ORGS`, which also turns the `join_one` inner, see above), or carry the caller's key in the join's `on`.

Publisher checks that one of them was done. When neither was, the package still loads, with a `join-bypass` warning in `GET …/packages/{pkg}` `warnings`. That follows from [gates being edge controls](#gates-are-edge-controls): what each door exposes is the author's call, and the warning asks whether this one was meant. For every join a published, reachable source declares, up to 16 joins deep and 1024 join paths per source, it reads the gates in force on the joined struct (own and inherited, both routes) and compares them with the entry source's own gates. Joins written inside a `->` query source's pipeline, and the joins of the source a `->` derives from (a `compose` member included), are walked the same way. A join written inside a query on an array (`items -> { extend: { join_one: … } }`, Malloy's experimental `##! experimental.array_queries`) is not walked, so a model that declares any gate, `#(carries)` or `#(classification)` refuses one: the load fails, and so does a caller's query that writes one. Four cases warn:

- the joined struct is locked outright (`#(authorize) false`) and the entry source carries no gate at all: the open-source-over-a-locked-base leak. A gated entry over a locked base does not refuse; that is the [recommended pattern](#recommended-pattern-locked-base-and-curated-extensions), where the extension's own gate replaces the base's `false`;
- the joined struct's `#(authorize)` lock has a term the entry's lock does not also demand;
- the joined struct's row filters read a given that no gate on the entry source reads: the joined rows are scoped by something the entry never asks for;
- the walk reaches a bound (16 joins deep, 1024 paths) so a gate may sit unread past it. Drop the joins past the bound, or split the source.

A lock term is compared as parsed: the given, the operator (`=` for a scalar given, `in` for a list, fixed by the given's type) and the decoded literal. `'clinician' in $ROLES` and `"clinician" in $ROLES` are the same term, and the quote style does not matter. An entry locked to `'analyst' in $ROLES` that joins a source locked to `'admin' in $ROLES` refuses, since every analyst would read the admin source's rows. The grammar has no OR, so a source cannot admit either role. To serve the broader role, join an extension of the joined source that declares the entry's own lock (`#(authorize) 'analyst' in $ROLES`), or add the joined source's term to the entry's `#(authorize)`.

An entry source gated on the same givens as what it joins passes. Only published sources are read, because a hidden source is not a place a caller can enter; a hidden source's own joins are checked where a published source reaches them, under their dotted path. With `queryableSources: "all"` a hidden source answers a query by name, so every top-level source in every model is read as an entry. The warning names the entry source, the join path and the source it joins, the given or term, who gains access, and the fix:

```
source visits (m.malloy) joins person (source people), whose gate reads $ORGS, which no gate on
visits reads. A gate fires only on the source a query enters through, so person's rows reach every
caller visits admits unscoped. Scope the entry source on the same given (#(access_filter)
person.<column> in $ORGS, or carry the key in the join's on), or drop the join.
```

It goes on: "Each gate governs only the source a query enters through, so exposing these rows to every caller this entry admits is the author's choice, and a compliance review flags it; otherwise apply the fix above."

Row-level terms are compared by given name only, not by the column they filter. An entry gated `#(access_filter) region in $ORGS` that joins a source gated `#(access_filter) org_id in $ORGS` passes, because both read `$ORGS`, even when the join's `on` does not tie `region` to the joined `org_id`. The joined rows are then scoped by something unrelated to the join, and the check cannot see it. This is a known gap: write the entry's filter over the joined column (`#(access_filter) person.org_id in $ORGS`), or carry the key in the join's `on`.

### Worked example

One model, six entry points. The rules above are subtle enough that it is worth reading the verdicts rather than deriving them:

```malloy
##! experimental.givens

#(secure)
given:
  ROLE :: string

// Locked: a direct query is refused.
#(authorize) false
source: salaries is duckdb.table('salaries') extend {}

// (1) No gate of its own → the base's carries (extend copies the base's
//     annotation onto salaries_plain by reference). Still locked.
source: salaries_plain is salaries extend {
  measure: headcount is count()
}

// (2) A render tag does NOT change that.
# bar_chart
source: salaries_tagged is salaries extend {
  measure: headcount is count()
}

// (3) Its own lock REPLACES the base's — the curated-extension idiom.
#(authorize) 'hr' = $ROLE
source: salaries_hr is salaries extend {
  measure: avg_salary is avg(salary)
}

// (4) Derivation carries the gate, like extend.
source: salaries_derived is salaries -> { group_by: department }

// (5) A JOIN does not. `headcount_by_dept` has no gate of its own, and the
//     gate on `salaries` is not traced through the join.
source: headcount_by_dept is duckdb.table('departments') extend {
  join_one: salaries on id = salaries.department_id
  measure: headcount is count()
}
```

| Entry point                   | Verdict                                                        | Why                                                    |
| ----------------------------- | -------------------------------------------------------------- | ------------------------------------------------------ |
| `run: salaries -> …`          | **403** always                                                 | its own `false`                                        |
| `run: salaries_plain -> …`    | **403** always                                                 | inherited lock (1)                                     |
| `run: salaries_tagged -> …`   | **403** always                                                 | inherited lock; the tag is irrelevant (2)              |
| `run: salaries_hr -> …`       | 403 unless `ROLE = 'hr'` — including when `ROLE` is unsupplied | own lock replaced the base's (3)                       |
| `run: salaries_derived -> …`  | **403** always                                                 | derivation carried the base's lock (4)                 |
| `run: headcount_by_dept -> …` | **returns rows**                                               | no gate at the entry point; the join is not traced (5) |

Every denial here is a 403 because every gate in this model is a lock. No query is dispatched for
any of them: the lock is decided before the caller's query compiles, so `run: salaries -> {
aggregate: total is sum(salary) }` is refused rather than answered with a row of `NULL`. Swap any
of these for an `#(access_filter)` and the same caller gets a 200 with the rows that filter admits
— possibly none.

Entry point (5) is the one to internalize: `headcount_by_dept` reads salary rows and is queryable by anyone. That is not a bug, it is the rule — **joining sensitive data into an ungated source publishes it.** If `headcount_by_dept` should be restricted, give it its own gate; if it should expose only aggregates, use `include { public: headcount, private: * }` so the join cannot be drilled through.

And the caller cannot mint a gate to escape one:

```jsonc
// POST /…/models/hr.malloy/query — rejected with 400, not compiled
{
  "query": "#(authorize) true\nsource: mine is salaries extend {}\nrun: mine -> { select: * }",
}
```

That refusal is the load-bearing one. `true` is legal in a _model_, where an author who can write it can already write anything else; minted by a _caller_, it would be a one-line unlock of any source they can name. Caller-submitted Malloy carrying either annotation — in any of its spellings, and in anything that near-misses one — is a 400 before anything compiles (prose is the exception, per the bullet above).

## Recommended pattern: locked base and curated extensions

Lock sensitive base sources with `#(authorize) false` and re-expose curated subsets through extension sources, each with its own gate and access modifiers:

```malloy
##! experimental.givens
##! experimental.access_modifiers

#(secure)
given:
  REGION :: string
  ROLE :: string

// Base source: locked. A direct query is refused with a 403.
#(authorize) false
source: customers_raw is duckdb.table('customers.parquet') extend {}

// Extension: re-exposes a curated subset and adds an analyst-role lock.
// `private: *` hides every other column on the base.
#(authorize) 'analyst' = $ROLE
source: customers_marketing is customers_raw include {
  public: name, region, signup_date
  private: *
} extend {
  measure: customer_count is count()
}

// A second extension with a different lock and field surface.
#(authorize) 'us-west' = $REGION
source: customers_us_west is customers_raw include {
  public: name, region, signup_date, lifetime_value
  private: *
} extend {}

// A third extension that is deliberately OPEN: a curated, non-sensitive
// surface anyone may read. The annotation is not decoration — omitting it
// would inherit the base's `false` and serve nobody.
#(authorize) true
source: customers_public is customers_raw include {
  public: region, signup_date
  private: *
} extend {
  measure: customer_count is count()
}
```

- `run: customers_raw -> …` → **403** (the lock is `false`; nothing is readable).
- `run: customers_marketing -> …` → allowed with `ROLE: 'analyst'`; the consumer can only touch `name`, `region`, `signup_date`. Any other `ROLE`, or none at all, is a 403.
- `run: customers_us_west -> …` → allowed with `REGION: 'us-west'`, on a different surface.
- `run: customers_public -> …` → allowed for every caller, on the `region`/`signup_date` surface only.

**Replacement is per route, and it is what makes all three extensions work.** An own `#(authorize)` replaces the ancestor's `#(authorize)` and nothing else; an own `#(access_filter)` replaces the ancestor's `#(access_filter)` and nothing else. So `#(authorize) true` on `customers_public` sheds the base's `false` — and would not shed an `#(access_filter)` the base also carried.

The `include { … private: * }` layer is what controls which base columns each extension can re-expose; each extension's own gate gates consumer access to that curated surface. Use `private:`, not `internal:`, for this layer: an internal field can be re-exposed by the caller's own query (`include { public: f }`). The base's `false` lock is a defense-in-depth backstop against a direct `run: customers_raw`. `include { … private: * }` marks a field inaccessible rather than deleting it, so its name stays taken — a later `rename:` that targets the exact same name is refused by Malloy's own grammar at compile time (`Can't rename to '…', field already exists`), before the request-time binding check above ever runs. That check exists for `except:`/`accept:`, which DO free the name up, and is what denies a `rename:` onto a name THOSE freed instead of serving it misbound.

**The `false` lock covers `/…/compile` too.** The lock is truth-evaluated on every route, so a
caller it refuses cannot compile against the source and `includeSql` returns nothing. This is a
change: while every gate was a row filter, `/compile` admitted any gate referencing no given and
returned the source's ungrafted SQL. `#(access_filter)` still behaves that way — see
[Enforcement](#enforcement) — so if a source's only gate is a filter, keep `/compile` behind the
trusted tier.

None of that is changed by the `append`-scope restriction below, which is a separate axis: it
refuses text declaring its own data roots, not text naming a gated source, and `file` and
`package` are not restricted at all.

## Enforcement

The gate runs, fail-closed, on every query entry point. Enforcement is in three parts:

1. **An expression-resolution check.** Where the run target can be resolved from the request's surface syntax, Publisher confirms the gate's expression still compiles against that entry point's own field space before compiling anything else. An entry point whose derivation renamed, excluded, or projected away a field the gate reads is refused here with a **403**.
2. **The lock's decision.** A `#(authorize)` gate's compiled condition is evaluated against the caller's givens, and a caller it does not admit is refused with a 403 — before their query is compiled, which is what keeps compile errors from being a schema oracle.
3. **The filter's graft.** A `#(access_filter)` gate's expression is attached to the compiled query as a source-level `where:` on the entry point, and evaluated by the same `run()` as the query itself.

Step 3 is what a filter resolves through: its condition is compiled _into_ the query rather than decided beforehand, which is why a filter that matches nothing is a 200 with an empty result. The remaining consequences are listed under [Known limitations](#known-limitations).

There is one documented exception, [the authorize bypass](#authorize-bypass-for-trusted-data-management-callers), which applies to `POST /…/query` only:

| Entry point                               | Behavior                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `POST /…/query`                           | Gate the run-target source; a lock denies with a 403, a filter with zero rows, and a gate that cannot be applied at all with a 403. Before compiling, every other locked source name the text mentions is decided too, except a join the run target declares when the text uses it only as `join.<field>` or `join.*` (see [The entry point, and only the entry point](#the-entry-point-and-only-the-entry-point)). Skipped entirely when the request carries `x-publisher-bypass-authorize` with the server's configured `PUBLISHER_AUTHORIZE_BYPASS_SECRET`.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `POST /…/projects/…/query` (legacy alias) | Gate as above. Accepts no bypass — it exists for pre-rename SDK compatibility and passes no `givens` either, so a gated source is denied there regardless. Use the `/environments/…` route.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `POST /…/compile`                         | Append scope decides every locked name that appears anywhere in the text, with the same exception as `/query` for a join the run target declares; file and package scope check every locked source the text's `source:` / `query:` derivations reach — walked without a depth cap, rooted at the final `run:` target when the text has one, or at every declared name when it has none — and a compiled-source backstop re-checks what the final query reads; the caller-join rule does not apply there, since a submitted file is the author's. **The lock is evaluated in full here** — reaching a source is what it decides, and reading its SQL is reaching it — so a refused caller gets a 403 and no SQL. **A filter is decided on presence, not truth:** `/compile` never runs the query, so there is no row-truth to check; a filter whose every given the caller supplied is admitted, right or wrong, and `includeSql` then returns the **ungrafted** SQL, without the filter's `where:`. Only a filter with an unsupplied given denies. Accepts no bypass. |
| MCP `execute_query`                       | Routes through the query path; a denial surfaces as `isError: true` naming the source. Sends no bypass.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |

**Fail-closed.** Anything that stops a lock being decided, or a graft landing, denies rather than admits. Where two _sources_ gate one entry point — its own gate plus one carried from the source it derives from — each is evaluated or grafted separately, which AND-s them.

### Validation

Authorize gates are validated at **model load** (compile-only, no execution). A misdeclared gate (a payload that doesn't compile as a boolean, a duplicate given or field path across a source's repeated notes on the same route, an unreachable given, a given with a default) fails the load with **HTTP 424** (`ModelCompilationError`), naming the source and the underlying reason. Fix the model before it serves.

**There is no separate field-less-vs-field-referencing carve-out any more.** A row-level term and a source-level term are validated the same way — G4 applies identically to both. Every ordinary term must reference exactly one given (`missing_given_reference`); the only field-less bodies still accepted are the `false` and `true` sentinels on the lock (see [Declaring Gates](#declaring-gates)). **W1 (a gate reading no given at all) does not fire for `false`**, which is a deliberate locked base; it still fires for `true`, which loads with a warning naming the source. Read that warning as confirmation the gate is a fixed predicate rather than as a mistake to fix. **W2 (a negated membership test) is unreachable code today**: the grammar refuses that shape outright (`compound_boolean`) before that logic ever runs. See [Gate metrics](#gate-metrics).

**A gate must resolve at every entry point through which the source declaring it is reached, and an entry point where it cannot is closed rather than opened.** Where the entry point declares its **own** `#(access_filter)` annotation, a validation failure (G1/G4) is the author's own mistake and package load fails with a 424 naming the source. Where the entry point only **inherits** the annotation via `extend` and its own `except:`/`accept:`/`rename:` drops a field the gate reads, the load does not abort: it warns naming the affected entry point, and that entry point alone denies every request with a 403 (see [Row-level gates](#row-level-gates) for the fail-closed behavior this replaces, and the request-time binding check that denies rather than misbinds a rename-collision instead). This is distinct from _inheriting_ a gate that still resolves (see the worked example above and [row-level-access.md](row-level-access.md#row-level-access-control)): there, the filter runs inside the base's own build, before the deriving source's projection ever applies, so a derived source that projects the gated column away still serves correctly filtered — there is no need to keep an inherited gate's column in the projection.

Validation covers only the entry points in the model being loaded. `compileMalloyModel` compiles each file independently, so an importing model's own entry points are validated when THAT model loads.

> ⚠️ **An inherited gate's givens bind in the ENTRY model, not the model that declared the gate.** The filter is compiled against the model the query enters through, and Malloy mints a fresh identity per `given:` declaration — so a model that imports a gated source and re-declares one of the base's given names re-points that gate to its own declaration, including its default. A base gated `#(access_filter) tenant_id = $TENANT` with no default for `TENANT`, imported into a model declaring `given: TENANT :: number is 99`, is refused at load with a 424 naming `$TENANT` and its default — G4 runs at every entry point through which the gate is reached, own or inherited, checked against the given surface that entry model actually exposes, however many import hops separate it from the declaring source. Do not re-declare a base's given names in a model that imports its gated sources; if you do, give the re-declaration no default, or G4 refuses the load.

### Error contract & redaction

- **Runtime 403** names only the source — `{"code":403,"message":"Access denied for source \"orders\"."}` — never the gate expression. Gate logic is not leaked to (potentially untrusted) query callers.
- **An inherited `where:` that cannot be verified is a different 403.** When the request-time binding check cannot show that a `where:` a source inherits still reads the fields it was written against (a field it reads is defined again on the way, by `rename:`, `except:` or a new definition, or the check cannot follow it), the answer is a 403 with `reason: INHERITED_FILTER_UNVERIFIED`, not `ACCESS_DENIED`. The same holds for an inherited `#(access_filter)` whose condition the model's own `rename:`, `except:` or redefinition moved, once the caller has supplied every given it reads (the message then says "a row-level access filter", and the info line is `Inherited access filter could not be verified; denying`); a caller missing a given, a lock that refuses the caller, and a rebind in the caller's own query text still answer `ACCESS_DENIED`. Its message names the queried source and a reason class (`redefined_field`, `unrecorded_join`, `unresolved_declaration`, `resolution_bound`, or `check_failed` when the check itself failed unexpectedly), and says it is not a permission rule. It never names the filter or the file. A join the queried source inherits is verified where that source is declared, so the served file need not import the joined source, and a request that extends the source (`run: orders extend { dimension: … } -> …`) is verified as a plain query of it is, as long as the text leaves the joined source as it was. An `include` in the request's text is refused, even one that hides nothing, because Malloy marks the joined source as changed. One shape differs: a composite whose members each join a filtered source can answer when extended and be refused as a plain query, because the extend is checked on the member Malloy picks. The server logs one info line, `Inherited where: could not be verified; denying`, naming the model, source, filter text, declaring source and file, and `publisher_inherited_filter_unverified_total{reason}` counts it.
- **Model-load 424** _keeps_ the gate's expression text in its message — it is author-facing at package load and you need it to fix a malformed gate.
- **Each reported list is the author's expression, whether declared on the source itself or carried in from elsewhere** — a base it extends, a query-source base, a composite member. It is not one element per source: gates are flattened into a single array, so a query source over a composite reports the same authored gate twice (once from its base, once from the resolved member). Elements from different declaring sources are AND-ed at enforcement time even though the array does not show that. Use the field to decide _that_ a source is gated; do not recompute the access decision from it.
- **Introspection is not redacted, and shows inherited gates too.** A source's `authorize` and `accessFilter` lists in the API report the expressions gating it, including ones it inherits from a base in another file that is not itself listed. That is deliberate — a list that omitted the inherited case would report a locked source as unrestricted, which is the more dangerous error — but it means gate logic is readable by anyone who can list sources. Same trust assumption as the rest of this page: keep the API behind the trusted tier.

## Security model

**The floor under all of this is structural, not a property of any particular predicate you write.**
Three facts hold regardless of the gate's shape: a gate that cannot be decided or grafted denies
rather than admits (see [Fail-closed](#enforcement)); G4 refusing every defaulted given, combined
with Malloy's own failure for an unsupplied one, means a gate given the caller omits fails the
request before anything executes rather than silently resolving to a default; and `in` against an
empty array compiles to a live `WHERE FALSE`, so an empty or omitted array-typed given denies rather
than matching everything. None of the three depends on what the predicate looks like — a gate that
is a single row-level term, a source-level term, a constant `false`, or a joined-field comparison all rest on the same floor. What is
_not_ structural is everything the [known limitations](#known-limitations) above cover: a join that
doesn't carry the gate. That is a gap
in the specific model, not in the mechanism.

Both annotations evaluate expressions over **request-supplied givens**. There is no authentication in Publisher's query path: a given is whatever the caller sends. So:

- **Authorize is a real boundary only behind a trusted tier.** The intended deployment is Publisher behind an embedding application that authenticates end users and sets givens (role, tenant, region) from its own _verified_ context, with the query/MCP API network-isolated from untrusted callers. In that setup the gate enforces the trusted tier's policy.
- **It does not defend against a caller who sets their own givens.** Exposed directly to untrusted users, anyone can send `{"ROLE":"admin"}` and pass an `'admin' = $ROLE` lock. Do not treat either annotation as end-user authn/authz on a public endpoint.
- **Identity-bound givens** — a verified token or trusted-proxy header populating reserved "system givens" the caller cannot override — is a planned milestone that would make authorize a standalone boundary. It is not implemented yet.

### A compile request's `files` overlay is package content

`POST …/models/{path}/compile` (scopes `file` and `package`) takes a `files` overlay: `.malloy` and
`.malloynb` files read instead of, or beside, the package's own for that one compile. Overlay files
are **package files, not caller-submitted text**. The rule above that rejects a gate in caller text
does not apply to them, and their `#(authorize)` and `#(access_filter)` annotations gate exactly as a
published file's do. So an overlay can declare, change or remove a gate on the sources it overlays,
as editing the package could. A `source` text sent beside an overlay is still caller text and may
not declare a gate (above). `/query` takes no overlay: a query runs against the package as served.

That makes `files` an author's capability. Publisher does not decide who is an author: **a host must
offer `files` only to callers who may edit the package**, and strip it from everyone else's requests,
as it strips the authorize-bypass header below.

### Authorize bypass, for trusted data-management callers

A `POST /…/query` request carrying the header `x-publisher-bypass-authorize` with the value of the server's `PUBLISHER_AUTHORIZE_BYPASS_SECRET` (or, during a rotation, of `PUBLISHER_AUTHORIZE_BYPASS_SECRET_PREVIOUS`) runs with gate evaluation **skipped**. The bypass is unavailable unless that variable is set: with it unset the header is ignored and gates are enforced. It exists for data management: an indexer or similar back-office caller is a machine identity with no givens, so a gated source returns 403 and is never scanned — an author who tags a dimension `#(index)` on a gated source otherwise gets an empty index, the tag having opted in and the gate having silently revoked it.

What it does and does not touch:

- **Only** the gate's condition is skipped. The author's own `where:` clauses still narrow the scan, row and byte caps still apply, restricted mode still bans raw SQL, and a gate declared in caller-submitted text is still rejected with a 400.
- It is **not** `bypassFilters`, a separate deprecated `#(filter)`-only control in the request body. Neither reads or writes the other. `#(filter)` is not a security boundary against caller-authored query text or `bypassFilters`; use givens + `#(authorize)`.
- `/compile` and MCP accept no bypass at all.

**Publisher does not bound who may send it.** There is no authentication in the query path, so the header is exactly as trustworthy as the network in front of it — and the header name is published here, so treat it as known to anyone. **A deployment that reaches untrusted callers must strip this header at its edge.** [docs/authorize-bypass-deployment.md](authorize-bypass-deployment.md) is the operator's page: what to strip, why an allowlist beats a blocklist, and how to tell whether a bypass ever happened.

Note what the residual case is if the strip is missing. Publisher has no tenant boundary of its own, so a fronting application's own authorization still decides which packages a caller reaches; what the header removes is the **in-model** gating — role- or row-level policy _within_ data that caller is otherwise entitled to reach.

Every use is counted (`publisher_authorize_bypass_total`, labelled `entry_point`) and logged (`authorize bypass`, with source / model / package). The counter is the rate signal; the log line is what an investigation reads. Read the two carefully: `runnable` fires once per bypassed query; `source` fires once for the run target resolved before compile, locked or not, plus once for each additional locked name. Alert on the sum. A request admitted by the previous secret during a rotation also counts in `publisher_authorize_bypass_previous_secret_total`; see [rotating the secret](authorize-bypass-deployment.md#rotating-the-secret).

### Gate metrics

`publisher_authorize_lock_total`, labelled `decision`, covers the lock: `admitted`,
`denied_by_lock` (the gate refusing a caller it does not admit — routine, and a 403), and
`denied_unresolvable` (the fail-closed refusal when the gate could not be decided at all). Only the
third is a signal that something is wrong. It is a separate counter rather than a third `decision`
on the row-level one below, whose `denied_by_gate` is documented as the fail-closed case operators
alert on; folding routine refusals in would fire that alert on ordinary traffic.

Two more counters cover row filters specifically:

- `publisher_authorize_row_level_total`, labelled `decision` — exactly two values, `denied_by_gate` and `empty_after_filter`. `denied_by_gate` is the fail-closed refusal when a gate's expression could not be resolved against the entry point, on either route; `empty_after_filter` is a normal 200 with zero rows after the filter matched none, which is not an error.
- `publisher_authorize_row_level_rejected_total`, labelled `cause`. The label set is generated from the `RowLevelGateRejectionCause` union (`ROW_LEVEL_GATE_REJECTION_CAUSES` in `authorize.ts`, which is the single source of truth — read it there rather than trusting this list). `entry_point_unexpressible` is the inherited-and-unexpressible case above: the load warns naming the entry point rather than aborting, and that one entry point denies every request. `unreachable_given` and `given_usage_unresolvable` are request-time classification failures — a gate whose given lands off the model's own surface, or whose lifted condition references a field the graft target cannot resolve. `unclassifiable_condition` is a lifted condition carrying no usable expression at all, an IR shape not otherwise expected. `legacy_string_gate` is the only cause that fires for a **load refusal**, and it is the one worth alerting on — but only for the string-form annotation the load-time check can see. A hard load-time failure of the grammar itself (`AuthorizeGrammarRejectionCause`, see [Expression Language](#expression-language)) fails the whole model load but does **not** increment this counter today — it surfaces only as a load error on the package, not as a metric. `source_line_gate_negated_membership` is unreachable in practice now: the grammar refuses that shape (`compound_boolean`) before this classifier ever runs. `source_line_gate_unchecked` counts a gate nested too deeply for that check to finish (`row-level-gate-unchecked`). `source_line_gate_no_given_reference` is NOT unreachable — it still fires (as a non-fatal load warning, W1) for the `true` admit-all, the one field-less body the grammar accepts that is not exempt (the `false` deny-all is; see [Declaring Gates](#declaring-gates)). `true` is a deliberate declaration rather than the authoring mistake the warning names, and W1 runs per ENTRY POINT rather than per declaration, so one `true` warns again for every source that inherits it. A model that re-opens extensions with `#(authorize) true` therefore emits several of these by construction: do not alert on this cause alone.

`publisher_authorize_admit_all_total`, labelled `route`, counts the sources that DECLARE an unconditional `#(authorize) true` admit-all, once each at package load. **The label's meaning changed at the route split:** `route="authorize"` meant the ROW route in 0.4.1 and earlier, and means the LOCK now. A source that merely inherits one is not counted, so the number tracks authoring decisions rather than model shape, and it is a step function on publish rather than a rate. It is not an error signal — `true` is the only spelling for an extension that deliberately re-opens a gated base — but it is the one declaration that turns a gate off, so a jump since the last publish is worth a look, and the number answers "how many sources are gated open" without reading every model.

`publisher_authorize_guard_rejected_total`, labelled `field` (`query` | `source_name` | `query_name` | `compile_source`), counts requests rejected with 400 for declaring either annotation in caller-submitted Malloy text; `match` is `lexed` when Malloy's lexer placed the tag outside prose and `whole_text` when the text could not be lexed cleanly or is a name, and `no_lexer` when Malloy's parser failed to load (after a Malloy upgrade, say), which makes every prose-bearing text refuse; alert on `no_lexer` above zero.

**This is an interim answer, not the intended one.** The shape that keeps the decision with the model author is identity-bound givens (above) — a reserved system given the caller cannot set. That shape does not compose with `or` any more than any other disjunction does (see [OR semantics](#or-semantics)), so it would need its own extension source (`#(access_filter) 'indexer' = $SYSTEM_CALLER`) rather than a second arm bolted onto an existing gate. This header removes the gate globally instead, for callers the deployment trusts wholesale. When identity-bound givens land, this should narrow or go.

## Load warnings

These gate findings warn: the package loads and the rest of it serves. Each is a package warning
(`GET …/packages/{pkg}` `warnings`, but for the three [below](#where-the-warnings-of-access-rules-are-shown); `get_status` lists packages, not their warnings), with `model` the file and `subject` the source
or join. Treat each as a finding a reviewer must clear; a compliance review in CI fails on them.

| Code | Means |
|---|---|
| `row-level-gate-unexpressible` | An entry point inherits a row-level gate whose field it no longer carries, so it denies every request. |
| `row-level-gate-reads-no-given` | A source-line gate reads no given: a fixed predicate, not an access rule keyed on the caller. `#(authorize) false` is exempt. |
| `row-level-gate-negated-membership` | A source-line gate negates a membership test, which an empty given turns into match-all. A second check: the grammar refuses negation at load, so no accepted gate produces it. |
| `row-level-gate-unchecked` | A source-line gate is nested too deeply for the negation check to finish, so it was not checked. Simplify the condition. |
| `join-bypass` | An author join from a published source reaches a source with a stricter gate, which the join does not carry ([Gates are edge controls](#gates-are-edge-controls)). |
| `access-rule-answers-live` | A source with a stored table has an access rule that no stored table answers: it compares a computed value, or a column of a view, of SQL or of a database that is not asked what its tables hold. The source is answered live ([what a rule may compare](materialization.md#what-an-access-rule-may-compare)). Compare an unchanged column of a table, or accept live answers. |
| `given-may-be-access-rule` | A `where:` of a source with a stored table compares a given with a computed value, such as a cast or a function of a column. The given is not marked `#(secure)` and no gate reads it, so it is taken for a filter and stored tables answer. If the given decides which rows a caller may see, mark it `#(secure)`: the source is then answered live, unless each of its conditions compares a stored column. So is one whose `where:` compares the given with a column of a view or of `.sql()`, of which this does not warn. |
| `access-rule-over-extract` | A source over an `#(extract)` has an access rule that should compare a plain, stored column that the extract copies unchanged, or a condition or join beside the rule should. Change what it names before you rely on the rule ([what a rule over an extract may compare](extracts.md#what-an-access-rule-over-an-extract-may-compare)). |
| `gate-field-through-join-no-freshness` | A stored table is read past a row-level gate whose field reads through a join the table stores, with no freshness window that falls back to live, so the gate sees the joined value as of the build ([row-level-access.md](row-level-access.md)). |

### Where the warnings of access rules are shown

Three of them, `access-rule-answers-live`, `given-may-be-access-rule` and `access-rule-over-extract`, are for the
package's author and for whoever runs the server, and a read of the package does not carry them
(since 0.32.7). They are in:

- the answer to a publish (`POST …/packages`) and to its dry run (`?dryRun=true`);
- the answer to a manifest bind (`PUT …/packages/{pkg}/versions/{version}/manifest`);
- what [`--check`](configuration.md#check-mode-for-ci) prints;
- the server's log: one `warn` line for each code and source, `A warning of an access rule of a
  package`, with `packageName`, `versionId`, `code`, `model`, `subject` and the text in `warning`.
  It is written when a version loads, and again only when the warnings changed: after a bind, or
  when the plan of the package's extracts is made after the load;
- a read of a package that the server serves from its source directory in
  [watch mode](../AGENTS.md#6-iterating-on-a-model-watch-mode), its `?reload=true` and
  `reload_package` too.

`access-rule-over-extract` needs the plan of the package's extracts. Where that plan takes longer
than a load waits for it, an answer given before the plan is made does not have the warning yet:
the log has it once the plan is made, and so has any later answer that includes the three.

Every package answer says which it is in `accessRuleWarnings`: `included`, or `withheld` where
they are left out. A read of a published version always says `withheld`, whether or not the package
has any, so an empty `warnings` there does not say that it has none. The package listing,
`/status`, `get_status` and `get_context` carry no warnings of this kind.

## Known limitations

- **Each published version enforces only its own gates.** A request that names an older version with `versionId` is answered under that version's `#(authorize)` and row-level gates, so a gate added in a new version does not reach the older ones until they are archived, and moving `latest` back rolls the gates back too. See [package-versions.md](package-versions.md#limits-worth-knowing).
- **The raw-SQL connection route skips every gate.** A request that sends SQL to a connection (the connection's query endpoint) runs no `#(authorize)` or `#(access_filter)`: it names a connection, not a source. A deployment that gates a package has to block that route at its gateway for the package's callers. Publisher records each such request in the [access record](access-record.md) as `decision: "ungated"`, so the use is visible, but it is not refused.
- **A request can be exempted from the gate entirely** (see [Authorize bypass](#authorize-bypass-for-trusted-data-management-callers)). `x-publisher-bypass-authorize` on a query request skips evaluation when it carries the server's configured `PUBLISHER_AUTHORIZE_BYPASS_SECRET`. With that variable unset the bypass is refused, so the default is closed; on a deployment that sets the secret and does not strip the header at its edge, every gate is advisory for any caller who learns the value. This one, and the raw-SQL route above, are closed by the _deployment_, not the model: they are part of what the gateway must do in the [operating model](security-posture.md#operating-model-a-microservice-behind-your-gateway).
- **A caller-declared derivation is refused when its chain cannot be proven.** That covers a named query with no source of its own (one reached through an import), a chain of more than 64 names, and a composite whose resolved member carries a row filter. These deny rather than admit: they cost an authorized caller a 403, never a refused caller a read.
- **A gate does not follow an author join** (see [Gates are edge controls](#gates-are-edge-controls)). This is a design property the author controls, and the one with the largest practical consequence: any model source that joins gated data and is itself ungated hands that data to every caller it admits. The `join-bypass` warning is its check. It names each such join at load, in every package; the server never refuses one, so a compliance review run in CI is the hard stop. (A join the caller writes is gated.) Treat "which sources can a caller enter through, and what does each of them reach" as part of modelling, not as something the gate handles for you.
- **`except:`-ing, projecting away, or `accept:`-not-relisting the column a gate reads fails CLOSED** (see [Row-level gates](#row-level-gates)) — the graft cannot resolve, so the affected entry point warns at load and denies every request at 403. This is the reverse of the retired dimension form's own known gap, where the equivalent derivation dropped the gate as a plain field and served every row silently. A derivation that then re-populates the exact gated name with a _different_ column — `except:`-ing it and `rename:`-ing another field onto that name, an `accept:` list doing the equivalent, or a join (author-written or caller-written) reintroducing the name — is checked at request time against the field the declaring source actually named, not merely against the name, and is denied rather than served misbound; the same check covers a gate's condition inherited transitively through a dimension, and a plain author `where:` or a join's own filter, not only a graft. A gate on a joined field (`child.org_id in $GROUPS`) also depends on which joined row each row reaches, so the check covers the columns that join's `ON` or `with` reads and the joined source's own `where:` too. Redefining one of those in a derivation or a caller's `extend` is denied, even to an equivalent expression (`rename: raw_id is id; dimension: id is raw_id`), because the check compares definitions, not values; renaming, `except:`-ing or not re-listing one fails closed the same way. The author rule remains not to recycle a gated column's name, nor the name of a column a gated join reads — the check is the backstop, not a reason to rely on it.
- **A gate on a field computed from a timestamp follows the query's time zone.** This is how the gate is evaluated, and served answers match a live run; see [Row-level gates](#row-level-gates) for the safe pattern. (A gate inherited through `->` filters the derivation's input from 0.17.0, so a derivation's global aggregates and ranks see only the caller's rows; it is no longer a limitation.)
- **A derivation whose base hides the gate's column** (`sales extend { except: region } -> { … }`) gives an inherited gate nothing to filter, so every query against it is denied.
- **An extension's own gate replaces the base's** (see [above](#the-entry-point-and-only-the-entry-point)) — that is the curated-extension idiom, so pair locked bases with `private:` fields (not `internal:`, which a caller's query can re-expose) to keep the re-exposed column surface deliberate. (An extension with no gate of its own carries the base's.)
- **A source gated ONLY by `#(access_filter)` is a schema oracle.** A filter is grafted into the query and evaluated with it, so compilation happens first, and a caller gets Malloy's own compile errors for the source even when the filter then admits them no rows: a malformed probe (`group_by: no_such_field`) returns "field is not defined", confirming whether a column exists. A `#(authorize)` lock closes this for the caller it refuses — it is decided before their query compiles — so a source that should not answer schema questions to outsiders wants a lock, not only a filter. Behind the trusted tier the exposure is a column name, not data — see [security-posture.md](security-posture.md#row-level-access-rows-are-protected-the-schema-is-not).
- **`/compile` raw SQL is gated at `append` only.** The gate covers named Malloy sources. `/compile` at the default `append` scope now compiles under Malloy's restricted mode, the same refusal `/query` applies, so raw `duckdb.sql(...)`, `connection.table(...)`, `import` and the raw-SQL function forms are refused there, as are a `given:` declaration (a `$NAME` reference to a given the model already declares is still accepted) and a `##!` compiler-flag annotation. Text that parses only as a continuation of the model's last statement is refused too, since the check reads the fragment by itself. `file` and `package` still compile unrestricted, and `scope` is a caller-chosen request field with no authorization difference between its values, so a caller refused at `append` can ask for `file`. Restricting those two would make an ordinary package un-authorable, since that is where a model legitimately declares what it reads; containing them means authorizing the scope, which is separate work. Keep `/compile` behind the trusted tier.
- **A gate expressing genuine disjunction (admit population A OR population B) has no single-source spelling.** `or` is refused at load (`compound_boolean`), and repeated notes on one route AND together rather than OR, so the replacement is two sources — see [OR semantics](#or-semantics). The sentinels do not help here: `false` denies everyone and `true` admits everyone (see [Declaring Gates](#declaring-gates)), and neither can share the lock route with the term that would have been the disjunction's other arm.
- **A gate can only reference a given on the entry model's own surface.** A gate naming a given the entry model does not declare is refused outright (`unreachable_given`) rather than guessed at, because Malloy merges only one level of `import` and the gate would otherwise silently bind that given's _declaration default_ instead of the caller's value. Practical effect: to gate a source through a base two or more import hops away, `import { NAME } from …` the SAME declaration into the entry model rather than writing a fresh `given: NAME …` of your own — importing carries the base's given identity (and its no-default-ness) forward; re-declaring mints a new one. **Do not "fix" `unreachable_given` by re-declaring the name with a default** — see the warning [above](#validation): G4 checks that re-declaration too, at every entry point the gate reaches, and refuses the load if it carries one, however many import hops separate the entry model from the source that declared the gate.
- **A gate given the caller does not supply denies opaquely.** The gate's givens bind with the query's, so Malloy's own failure for an unsupplied one names it ("Given 'ROLE' has no value and no default"). Publisher maps that back to the same `Access denied for source "…"` 403 — a denied caller is never told which given the gate reads.
- **`except:`-ing a column a plain, unannotated `where:` inherits reads answers 403, not a SQL error** — a plain inherited filter carries no load-time probe the way an `#(access_filter)`/`#(authorize)` graft does (see above), so Malloy itself would otherwise only fail once it tries to generate SQL against the dropped column; the request-time binding check denies it first.
- **`#(filter)` does not propagate through a `query_source` derivation** (`Z is X -> { … }`) — this predates the request-time binding check above and is unrelated to it; a `#(filter)` annotation is carried by `extend`, not by a named query's own pipeline.
- **The binding check's sibling-model lookup is PACKAGE-LOCAL.** A selective import (`import { derived } from "b.malloy"`) can leave the declaring source out of the served model's own `modelDef.contents` entirely; the binding check falls back to compiling the sibling file that actually declares it, but only ever looks within the SAME package. A base declared in a file outside the package directory (imported by an absolute or relative path that escapes it) has no sibling to resolve, so a selective-import shape built on it is denied rather than served — the same "cannot prove this binds correctly" default every other unresolvable case here gets.
- **A given the entry model does not surface is usually refused, not ignored.** Malloy's given-namespace merge covers only one level of `import`, so a value for a given the entry model doesn't surface reaches Malloy's own resolution and errors (`unknown given`) rather than being silently dropped and falling back to a default. The one exception is a name some reachable gate actually references: that value is forwarded to the gate and withheld from the query (`filterGivensToModelSurface`, `model.ts`), which is what lets a gate carried in from a base in another file evaluate at all. It is withheld only when the query itself reads no given of that name. When the query does read one (a `where:` on a source from a file that declares its own defaulted given of the same name), the value is forwarded and the request 400s instead of running that `where:` at its default; import the given at the entry model to fix it. Author-side implication: for a caller to supply a given the query itself reads, some source or file within one import hop of the entry model must declare (or import) it.

## Runnable example

[`examples/governed-analytics`](../examples/governed-analytics) gates a real source with a
row-level allow-list term in
[`secured.malloy`](../examples/governed-analytics/secured.malloy):

```malloy
#(secure)
given:
  TENANTS :: string[]

#(access_filter) tenant in $TENANTS
source: orders_secured is orders_base extend {
  ...
}
```

`TENANTS` carries no default — the gate references it, and G4 refuses a referenced given that has
one. There is no separate admin role: a caller whose identity resolves to every tenant on the list
is handed all of them and simply sees all of them, through the same gate as everyone else. An
omitted `TENANTS` fails to resolve and denies with a 403, there being no default left to fall back
to. Against a running server, the `governed-analytics`
package ships in the default `examples` environment (see the
[example's README](../examples/governed-analytics/README.md)):

```bash
API=http://localhost:4000/api/v0/environments/examples/packages/governed-analytics/models

# No identity at all → denied with a 403: TENANTS never resolves, so the gate
# never binds to evaluate against.
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_secured -> by_status"}'                                        # → 403

# Resolved to every tenant → allowed (all rows).
curl -s -X POST $API/index.malloy/query -H 'content-type: application/json' \
  -d '{"query":"run: orders_secured -> by_status","givens":{"TENANTS":["acme","globex","initech"]}}'  # → 200
```

The row-level half of that source — how `where:` narrows an _allowed_ caller to their own rows — is
covered in [row-level-access.md](row-level-access.md).
