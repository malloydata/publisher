# 0.32.1 patch ledger

Previous release: 0.32.0. Plan: this ledger (patch plan; plan review needed: a named exception adds an optional field to the admin API). Cut from main at d649005c81a09c4d25d53ad41e762188a75914bd, the commit 0.32.0 was released from plus one docs commit. Five slots. Three fixes: #3203, a package created with its environment or reloaded is flushed to disk before it is put in place (wrong data after a power loss, a serious problem under the patch rules); #3209, a table a run takes from the bound manifest keeps its contract; #3104, a model's other rollups are built when one measure aggregates a truncated time. One named exception: the admin API's table reads (get-table, list-tables, list-catalog-tables) answer a table's ownership mark as the optional field ownedBy; the maintainer's decision of 2026-12-29, in their words: "a 0.32.x patch returns each table's owner mark on get-table/list-tables, then the refusal in 0.33.0". It is recorded in namedExceptions when its PR passes review; that record still needs an issue number, the consumer row, and the two exact rewordings of SQL text that the patch gate reads as message texts, which the gate can allow only once the tool change of PR #3415 is on main. One slot is open: one more fix, to be added. People do: the maintainer answers the open question on fix-3203 (the patch gate fails it on one removed text); the maintainer says yes or no to merging PR #3415 into main, which fix-owned-by waits on; the maintainer's main session posts each PR's review marker; the maintainer approves the landing PR's head and says yes to publish; a repository admin lifts hold-release and dispatches the release. The agents wait on: the independent review of each fix PR, then those answers.

Patch gates: patch-gate.mjs v0.32.0 against each fix's head and the branch, with no finding beyond the named exception; API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff clean; plan level patch, no breaking title and no changeset above patch. Caps: at most 5 user-visible fixes.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | — | done | release/0.32.1 is on origin at the main commit named here |
| fix-3203 | cut | blocked | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1 |
| fix-3209 | cut | pending | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1 |
| fix-3104 | cut | pending | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1 |
| fix-owned-by | cut | pending | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1; the named exception recorded with its adds, its consumer row and its rewordings |
| fix-5 | cut | pending | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1 |
| branch-green | fix-3209, fix-3203, fix-3104, fix-owned-by, fix-5 | pending | Linux CI, Windows, the security scans and the release gates pass on the branch's tip; no Mac holds it |
| landing | branch-green | pending | patch-gate.mjs v0.32.0 passes on the branch's tip with the ledger as its allow file; landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.32.1 on npm and Docker; hold-release set again |
| confirm | release | pending | each fix's rollout check passed downstream; the Mac tests of the release passed or have their fix open; each issue is handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
