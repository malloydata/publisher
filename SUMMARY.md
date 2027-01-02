# 0.33.1 patch ledger

Previous release: 0.33.0. Plan: This ledger is the patch plan. Built on release/0.33.1, cut from main at b64e4dd56c after 0.33.0. Why a patch: an answer can be wrong without a sign (#3576), and the 0.33 upgrade guide says that the next release corrects #3629. The maintainer (kjnesbit) approved the scope on 2027-01-02, two fixes by name: #3576, a narrow breaking fix, since a query that answered 200 then answers 502; and the bind of an unchanged manifest, which is about speed. The same day the maintainer added one fix by name: a start that waited without end for a silent database (#3642). The maintainer approved landing on main and publishing on 2027-01-02, on condition that every fix is reviewed and the full tests pass on the final code. People do: the maintainer (1) approves the landing PR's head, the patch's one approval; (2) says yes to publish. The maintainer's main session posts each PR's markers. A repository admin lifts hold-release and dispatches the release. Security review: fix-3629, fix-3576, fix-same-manifest, fix-silent-start and perf-status touch security paths. The first start of 0.33.1 makes the file of each published version again (its listing and the plan of its stored tables), because fix-3629 changes a file whose hash is in that key. The upgrade guide says what that start needs.

Patch gates: patch-gate.mjs against b64e4dd56c, the code of v0.33.0: pass on the fixes together, notices only (message texts added). API spec unchanged; no error code, reason value, default or existing message text changes. To run again on the branch's tip against v0.33.0. By name, not seen by the gate: #3576 turns a 200 into a 502. Caps: at most 5 user-visible fixes.

## Waivers

- A patch carries no breaking change unless the maintainer approves it by name (RELEASING.md, Landing a breaking change): waived, fix-3576: a live query that reads text in a number column answers 502 instead of 200 with null or 0. Its changeset is marked [breaking] and it has a (0.33.1) row in the upgrade guide. Approved by kjnesbit on 2027-01-02.
- A patch is for a serious problem (docs/release-process.md, Patch releases): waived, fix-same-manifest: it is about speed. Since 0.31.0 naming an unchanged manifest again reads every stored table's columns. Approved by kjnesbit on 2027-01-02.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | 0.33.0/release | done | release/0.33.1 is on origin at the main commit named here |
| fix-3629 | cut | done | test-first evidence; one full independent review passed at the final head; security review where its paths need one; patch gates pass; patch changeset; merged into release/0.33.1 |
| fix-3576 | cut | done | test-first evidence; one full independent review passed at the final head; security review where its paths need one; patch gates pass; patch changeset; merged into release/0.33.1; its changeset is marked [breaking], and it has a (0.33.1) row in the 0.33 upgrade guide |
| fix-same-manifest | cut | pending | test-first evidence; one full independent review passed at the final head; security review where its paths need one; patch gates pass; patch changeset; merged into release/0.33.1 |
| fix-silent-start | cut | done | test-first evidence; one full independent review passed at the final head; security review where its paths need one; patch gates pass; patch changeset; merged into release/0.33.1 |
| perf-status | cut | done | test-first evidence; one full independent review passed at the final head; security review where its paths need one; patch gates pass; patch changeset; merged into release/0.33.1 |
| branch-green | fix-3629, fix-3576, fix-same-manifest, fix-silent-start, perf-status | pending | Linux CI, Windows, the security scans and the release gates pass on the branch's tip; no Mac holds it |
| landing | branch-green | pending | patch-gate.mjs v0.33.0 passes on the branch's tip; both landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.33.1 on npm and Docker; hold-release set again |
| confirm | release | pending | each fix's rollout check passed downstream; the Mac tests of the release passed or have their fix open |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
