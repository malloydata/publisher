# 0.32.4 patch ledger

Previous release: 0.32.3. Plan: this ledger (patch plan). Built on release/0.32.4, cut from main at 87914fc42fbfb136453f78a715952cc4599bda5f, which is the landing of 0.32.3 (v0.32.3, 4b0c85b1c3) plus five files under docs/ (the 0.32.0 and 0.33.0 briefs and plans, and docs/publisher-v1.md); no product file changed on main since v0.32.3. Scope, decided by the maintainer on 2026-12-30: the load fix and nothing else, as two pull requests. (1) #3447, a version is listed on a load worker: the listing of a published version's sources, fields, reports and reads leaves the main thread, where queries are answered. One behaviour change at a publish, accepted by the maintainer on 2026-12-30 after a security review confirmed that no more data becomes reachable: a report tile whose own query names a connection directly is not compiled at a publish, as it never was when a start listed a kept version. (2) #3448, stacked on it: two package loads run at once after ready, a constant with no setting, by the maintainer's decision of 2026-12-30. Neither has an issue number. Removing a parameter of Package.listVersion that nothing passes now is left to 0.33.0. Plan review: #3448 touches boot/main_server.ts, a security path, so it has a security review beside its independent review. People do: the maintainer approves the landing PR's head (the patch's one approval) and says yes to publish; the maintainer's main session posts each PR's review marker; a repository admin lifts hold-release and dispatches the release. The agents wait on: the reviews, the release gates and the checks on the tip, then the landing approval. Landing is not approved.

Patch gates: patch-gate.mjs v0.32.3 against each fix's head and the branch's tip, with no finding (at ded6ac273e and d9e9081cbd: pass, notices only: message texts added, one moved); API spec unchanged; no error code, reason value or default changes; message texts: additions only; the meaning of packageLoad.workers after ready changes from one job to two where it is 2 or more, said in the changeset; consumer plan-diff: not run yet; plan level patch, no breaking title and no changeset above patch. Caps: at most 5 user-visible fixes.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | 0.32.3/release | done | release/0.32.4 is on origin at the main commit named here |
| fix-3447 | cut | pending | one full independent review passed at the final head; security review where its paths need one; patch gates pass; patch changeset; merged into release/0.32.4 |
| fix-3448 | fix-3447 | pending | one full independent review passed at the final head; security review where its paths need one; patch gates pass; patch changeset; merged into release/0.32.4 |
| branch-green | fix-3447, fix-3448 | pending | Linux CI, Windows, the security scans and the release gates pass on the branch's tip; no Mac holds it |
| landing | branch-green | pending | patch-gate.mjs v0.32.3 passes on the branch's tip with the ledger as its allow file; landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.32.4 on npm and Docker; hold-release set again |
| confirm | release | pending | each fix's rollout check passed downstream; the Mac tests of the release passed or have their fix open |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
