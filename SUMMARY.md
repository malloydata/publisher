# 0.32.9 patch ledger

Previous release: 0.32.8. Plan: This ledger (patch plan). Two fixes, each from its own branch straight into main: there was no release/0.32.9 branch and no separate landing PR. No comment on #3623 or #3624 records the maintainer's yes to the landing and the release, which was given on 2027-01-01. The announcement says that the maintainer's approval lifted the hold. Written after the release, from the pull requests, the runs, the GitHub release and the announcement: no ledger was kept while the patch was made, so no step here was claimed. The spent counts were not kept and read 0.

Patch gates: patch-gate.mjs v0.32.8 v0.32.9: PASS, run again on the two tags on 2027-01-02. Caps: at most 5 user-visible fixes.

## Waivers

- the two-hour hold window after the announcement: waived, The maintainer's approval lifted the two-hour hold of #2227 early; the announcement says so. Approved by kylenesbit on 2027-01-01.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | 0.32.8/release | done | the main commit that the fixes are based on is named here |
| fix-3623 | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| fix-3624 | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| branch-green | fix-3623, fix-3624 | done | the GitHub build, the integration tests, Windows, the upgrade and the main-thread checks pass on the head that lands; no Mac holds it |
| landing | branch-green | done | the review marker is at the head; the maintainer approved; on main |
| gates-on-main | landing | done | the Windows, upgrade and main-thread gates pass on the landing commit, or on the head with the same tree where the release started without the marks |
| announce | gates-on-main | done | a comment on #2227 names the commit |
| release | announce | done | the maintainer's yes to publish; 0.32.9 on npm and Docker; hold-release set again |
| confirm | release | done | 0.32.9 is on npm and Docker, the hold is back on, and the Mac results are written here |
| rollout-checks | confirm | pending | each fix's rollout check passed downstream |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
