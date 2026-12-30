# 0.32.1 patch ledger

Previous release: 0.32.0. Plan: this ledger (patch plan; no plan review needed: no fix is on the asked list and there is no named exception). Cut from main at d649005c81a09c4d25d53ad41e762188a75914bd, the commit 0.32.0 was released from plus one docs commit. Three fixes: #3203, a package created with its environment or reloaded is flushed to disk before it is put in place (wrong data after a power loss, a serious problem under the patch rules); #3209, a table a run takes from the bound manifest keeps its contract; #3104, a model's other rollups are built when one measure aggregates a truncated time. Scope, decided by the maintainer on 2026-12-30, asked "wait for all five, or ship with the first three as soon as their checks pass", in their words: "ship with the first three as soon as their checks pass". So two things are out of this patch and their steps are not in this ledger: the admin API's ownership mark (draft PR #3435, with the gate tool change of PR #3415 that it waits on) goes to the patch after 0.32.2, and one more fix goes to 0.32.2. Neither has an issue number, so neither is listed under routedOut, which takes one. People do: the maintainer's main session posts each PR's review marker; the maintainer approves the landing PR's head (#3442), the patch's one approval, and says yes to publish; a repository admin lifts hold-release and dispatches the release. The agents wait on: the release gates and the checks on the tip, the hosted service's plan-diff against the tip, then the landing approval.

Patch gates: patch-gate.mjs v0.32.0 against each fix's head and the branch, with no finding; API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff: asked, not yet run (the hosted service was asked on 2026-12-30 to run it against the tip and to read #3432); plan level patch, no breaking title and no changeset above patch. Caps: at most 5 user-visible fixes.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | — | done | release/0.32.1 is on origin at the main commit named here |
| fix-3203 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1 |
| fix-3209 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1 |
| fix-3104 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.1 |
| branch-green | fix-3209, fix-3203, fix-3104 | pending | Linux CI, Windows, the security scans and the release gates pass on the branch's tip; no Mac holds it |
| landing | branch-green | pending | patch-gate.mjs v0.32.0 passes on the branch's tip with the ledger as its allow file; landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.32.1 on npm and Docker; hold-release set again |
| confirm | release | pending | each fix's rollout check passed downstream; the Mac tests of the release passed or have their fix open; each issue is handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
