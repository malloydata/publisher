<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrade guide entries

From 0.30, `docs/upgrading-to-<minor>.md` is generated. Each pull request adds its own file to
`docs/upgrading/<minor>/`, so two pull requests never touch the same one, and nobody edits the page.
Guides up to 0.29 are ordinary pages and stay as they are.

## Adding an entry

Add `<pr>.md`, or `<pr>-<slug>.md` when a pull request has several entries: one file is one row.
Before the pull request has a number, use its issue's; the two share one sequence. Each field is one
`key: value` line, however long:

```markdown
---
section: operators
breaking: yes
situation: A store on Postgres whose connection is aborted (`ECONNABORTED`)
before: readiness stays ready
after: readiness answers 503 until the store answers again
action: alert on `/health/readiness` as for any store outage
check: Find alerts that ignore a 503 from `/health/readiness`.
---
```

| Field       | What it is                                                                        |
| ----------- | --------------------------------------------------------------------------------- |
| `section`   | who has to act: `authors`, `clients` (API clients and hosts) or `operators`       |
| `breaking`  | `yes` or `no`; a `no` row is marked "(additive)"                                   |
| `situation` | the row's first cell; no two entries of a minor share one                         |
| `before`    | what the previous minor does                                                      |
| `after`     | what this minor does                                                              |
| `action`    | what the reader does about it                                                     |
| `check`     | optional: one bullet under "Check before you upgrade"                             |
| `rollback`  | optional: one bullet under "Rolling back"                                         |

Longer text, such as a table of renamed fields, goes after the front matter as Markdown starting with
its own `###` heading, and prints under the section's table. Write links relative to the entry's own
file (`../../configuration.md`).

## The page

```bash
node scripts/release/upgrade-guide.mjs 0.30           # print it
node scripts/release/upgrade-guide.mjs 0.30 --write   # write docs/upgrading-to-0.30.md
node scripts/release/upgrade-guide.mjs --check        # validate every entry, and the page if it exists
```

Rows are ordered by section, then number, then file name. `GUIDE.md` in the minor's directory holds the
page's fixed text; only the kickoff and the release coordinator edit it.

Do not commit the page with an entry while the release branch is open: that would bring the conflicts
back. It is written once, just before the release branch lands
([release process, section 3](../release-process.md#3-release)). Once it exists, `--check` fails when it
differs from its entries, so a later patch adds its entry and runs `--write` in the same pull request.
