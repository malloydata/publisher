<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Process decisions

The record of changes to [the release process](release-process.md): each one accepted or declined,
why, and the evidence that would reopen it, so a decision is not argued again without new evidence.
The [process review](release-process.md#process-review) adds to it after every significant release.
Beside them is the log of exceptions the process allows only on the record.

## Where the logs are

Each entry is its own file under [`process-decisions/`](process-decisions/), so two pull requests
that each add one never touch the same file and never conflict. (One shared table made every merge
conflict with every other open PR that added a row; GitHub's merge ignores `merge=union`.)

| Log                                                                    | One file per                                                       | Name               | Fields                                                 |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------ | ------------------ | ------------------------------------------------------ |
| [Decision log](process-decisions/decisions/)                           | decision, one bullet of text                                       | `<date>-<slug>.md` | `date`; the text, starting with the date               |
| [Accepted](process-decisions/accepted/)                                | larger accepted change, with its reasons                           | `<date>-<slug>.md` | `date`, `decision`, `why`, `reopen`                    |
| [Declined](process-decisions/declined/)                                | declined proposal                                                  | `<date>-<slug>.md` | `date`, `proposal`, `why`, `reopen`                    |
| [Exceptions log](process-decisions/exceptions/)                        | exception, logged before it is used                                | `<pr>.md`          | `date`, `pr`, `exception`, `why`, `evidence`           |
| [Releases from an older line](process-decisions/older-lines/README.md) | one release of one commit from an older line, allowed by its entry | `<version>.md`     | `date`, `line`, `version`, `commit`, `why`, `evidence` |

No table of entries is generated or committed; the files are the record. To print every log as
one page, newest date first and, within one date, by file name (the slug, not the order the entries
were written):

```bash
node scripts/release/process-decisions.mjs
```

## Adding an entry

Add a new file; never edit another PR's entry. The fields are front matter, one
`key: value` line each; a decision's text follows the front matter as Markdown. An entry for a decision
of the maintainer's quotes their own words and says what would reopen it. Links are relative
to the entry's own file (`../../release-process.md`). The slug is lowercase words joined by `-`.

```markdown
---
date: 2026-12-21
pr: 3002
exception: Maintainer approves the 0.28.6 landing
why: Agents push as the maintainer, so no engineer who wrote no commit on release/0.28.6 can approve
evidence: Landing report and independent review on #3002
---
```

`node scripts/release/process-decisions.mjs --check` validates every entry; the docs checks run it on
every pull request, documentation-only ones included.

**The exceptions log** is read by `merge-when-green.mjs`: it lands a minor's release branch on the
maintainer's own approval only when `process-decisions/exceptions/<pr>.md` names that PR on `main`,
with the independent review's marker at the head. It is code-owned, and each use is a file a person
can audit.
