# 0.32.2 patch ledger

Previous release: 0.32.1. Plan: this ledger (patch plan). Built on release/0.32.2, cut from main at 2c9ad3f4d7bedd6ff85e3a1cf2df3e6b9c30f3c5, the landing of 0.32.1. Scope, decided by the maintainer: two pieces, four fix steps. (1) #3222, a server that lost the Postgres store leaves the new owner's session alone (its first part only; the readiness answer and the retry stay open on the issue), PR #3437. (2) refuse and extracts, three issues in PR #3441: #3233, a failed stored read is held only to the refuse sources its live rows come from; #3206, an extract is built over a stored source that is built on another; #3210, a resumed run keeps only the table its own build wrote, and the renamed-table cleanup updates run records as they are now. Out, none with an issue number, so none is under routedOut, which takes one: the load fix (a version listed on a load worker, and how many load jobs run after ready) moves to 0.32.3; the empty build plan fix (draft PR #3439) moves to 0.33.0 in a new form; the admin API's ownership mark (draft PR #3435, with the gate tool change of PR #3415) moves to a later patch; the main-thread fix moves to 0.33.0. The limit of five: four issues, five changesets, each a change a user can see; both counts are within caps.fixes. One PR per issue: piece (2) is one PR, #3441, with one commit per item, by the maintainer's standing rule that a batch of related fixes ships as one pull request; it merged as one squash, 89a493489c, as every pull request into a release branch does, so three issues ship as one commit and "one PR per issue" was not met for them; taking one back alone would be a revert made by hand. Plan review: none needed; no fix touches an ask category, and there is no named exception. People do: the maintainer approves the landing PR's head (the patch's one approval) and says yes to publish; the maintainer's main session posts each PR's review marker; a repository admin lifts hold-release and dispatches the release. The agents wait on: the release gates and the checks on the tip, then the landing approval.

Patch gates: patch-gate.mjs v0.32.0 against each fix's head and v0.32.1 and v0.32.0 against the branch's tip, with no finding; API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff: The consumer's plan-diff against this tip shows no change, against v0.32.1 and against v0.32.0; its fixtures do not cover extracts or refused sources, so it says nothing about the subject of #3441. The consumer read both changes and raised no objection.; plan level patch, no breaking title and no changeset above patch. Caps: at most 5 user-visible fixes.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | 0.32.1/release | done | release/0.32.2 is on origin at the main commit named here |
| fix-3222 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.2 |
| fix-3233 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.2 |
| fix-3206 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.2 |
| fix-3210 | cut | done | test-first evidence; one full independent review passed at the final head; patch gates pass; patch changeset; merged into release/0.32.2 |
| branch-green | fix-3222, fix-3233, fix-3206, fix-3210 | pending | Linux CI, Windows, the security scans and the release gates pass on the branch's tip; no Mac holds it |
| landing | branch-green | pending | patch-gate.mjs v0.32.1 passes on the branch's tip with the ledger as its allow file; landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.32.2 on npm and Docker; hold-release set again |
| confirm | release | pending | each fix's rollout check passed downstream; the Mac tests of the release passed or have their fix open; each issue is handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
