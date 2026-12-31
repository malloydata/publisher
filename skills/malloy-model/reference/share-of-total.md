<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A share of a total

A share is a ratio against a total, and `all()` computes the total. Group by the thing being measured, so each row is one subject's share. "The share of checklists in each season that reported each bird":

```malloy
#(doc) Share of each season's checklists that reported each species. To show one species, filter after this view runs, not with where: (see below).
view: reporting_rate_by_season is {
  group_by: season, species_name
  aggregate:
    checklist_count
    reporting_rate is checklist_count / all(checklist_count, season)
}
```

For a share within each state, write `all(checklist_count, state_province)` and group by `state_province`.

- **Write `all()` or `exclude()` with field names in a view or a query, not in a source-level `measure:`.** In a source-level measure, Malloy drops the field names and divides by the grand total. Tested on Malloy 0.0.442: the view above gives Pine Siskin 18.4% in 2020-21, while the same expression as a source measure gives 4.8%, and the SQL divides by `OVER ()`. `exclude(checklist_count, species_name)` fails the same way. A bare `all(x)` is the grand total either way.
- **An ordinary `where:` on the subject shrinks the total.** `where: species_name = 'Pine Siskin'` removes rows before `all()` runs, so every season answers 100%. Filter in a later stage instead: `run: observations -> reporting_rate_by_season -> { where: species_name = 'Pine Siskin'; select: * }`. A view or measure whose answer changes when someone adds an ordinary `where:` must say so in its `#(doc)`.
- **Never choose the subject with a given.** `given: BIRD :: string` with `checklist_count { where: species.common_name = $BIRD } / nullif(checklist_count, 0)` answers only when the caller sets `BIRD`. A caller who filters to the bird with `where:` gets 100%, with no error. A given is for who is asking and for a report's filter widgets.

