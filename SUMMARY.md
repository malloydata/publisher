# 0.32.3 patch ledger

Previous release: 0.32.2. Plan: this ledger (patch plan). Built on release/0.32.3, cut from main at de98253f8c1d3bf660beb2e613ccb9ccc375256f, the landing of 0.32.2. Scope, decided by the maintainer on 2026-12-30: two fixes and nothing else, both reported by a hosted consumer. (1) #3450, a connection added to an environment after a version loaded leaves its stored tables unread: the key of a model file's saved compile no longer holds a list of connection names; every key moves once, so the first start after the upgrade compiles every published version again before the server is ready. (2) #3451, a build run cannot be planned over a BigQuery table written as dataset.table: the contract's table is found under the project the connection's own configuration names; a connection that names none is not covered, and its failure says so and what to do. Out: the load fix (a version listed on a load worker, and how many load jobs run after ready) follows as 0.32.4; it has no issue number, so it is not under routedOut, which takes one. Plan review: #3451 touches where a contract's table is taken to be read, a security path, so it has a security review beside its independent review. People do: the maintainer approves the landing PR's head (the patch's one approval) and says yes to publish; the maintainer's main session posts each PR's review marker; a repository admin lifts hold-release and dispatches the release. The agents wait on: the reviews, the release gates and the checks on the tip, then the landing approval. Landing is not approved.

Patch gates: patch-gate.mjs v0.32.2 against each fix's head and the branch's tip, with no finding; API spec unchanged; no error code, reason value or default changes; message texts: additions only; consumer plan-diff: run by the consumer against a merge of the two heads, no change against v0.32.2; plan level patch, no breaking title and no changeset above patch. Caps: at most 5 user-visible fixes.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | 0.32.2/release | done | release/0.32.3 is on origin at the main commit named here |
| fix-3450 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.3 |
| fix-3451 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.3 |
| branch-green | fix-3450, fix-3451 | pending | Linux CI, Windows, the security scans and the release gates pass on the branch's tip; no Mac holds it |
| landing | branch-green | pending | patch-gate.mjs v0.32.2 passes on the branch's tip with the ledger as its allow file; landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.32.3 on npm and Docker; hold-release set again |
| confirm | release | pending | each fix's rollout check passed downstream; the Mac tests of the release passed or have their fix open; each issue is handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
