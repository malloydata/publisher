# 0.32.6 patch ledger

Previous release: 0.32.5. Plan: This ledger (patch plan). Six fixes on release/0.32.6, landed by #3564; #3462, tests only, went into main before it and is in the tag too. Four of the changes are breaking, each narrow and approved by name on #3564. #3573 and #3574 were known and went to 0.32.7. Written after the release, from the pull requests, the runs, the GitHub release and the announcement: no ledger was kept while the patch was made, so no step here was claimed. The spent counts were not kept and read 0.

Patch gates: patch-gate.mjs v0.32.5 v0.32.6: PASS with notices, run again on the two tags on 2027-01-02. Caps: at most 6 user-visible fixes.

## Waivers

- the two-hour hold window after the announcement: waived, The maintainer's approval lifted the two-hour hold of #2227 early; the announcement says so. Approved by kylenesbit on 2026-12-31.
- at most five user-visible fixes in a patch: waived, The sixth fix was approved by name (comment 8267075261 on #3564). Approved by kylenesbit on 2026-12-31.
- the gate marks on the landing commit before a release: waived, Approved without the Mac tests and without running the tests again after the merge (comment 8267075261 on #3564). Approved by kylenesbit on 2026-12-31.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | 0.32.5/release | done | release/0.32.6 is cut from main at the landing of 0.32.5 |
| fix-access-terms | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| fix-duckdb-collate | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| fix-databricks-ca | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| fix-loopback-host | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| fix-committed-run | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| fix-changed-dialect | cut | done | a regression test; an independent review passed at the final head; patch changeset; on main |
| branch-green | fix-access-terms, fix-duckdb-collate, fix-databricks-ca, fix-loopback-host, fix-committed-run, fix-changed-dialect | done | the GitHub build, the integration tests, Windows, the upgrade and the main-thread checks pass on the head that lands; no Mac holds it |
| landing | branch-green | done | the review marker is at the head; the maintainer approved; on main |
| gates-on-main | landing | done | the Windows, upgrade and main-thread gates pass on the landing commit, or on the head with the same tree where the release started without the marks |
| announce | gates-on-main | done | a comment on #2227 names the commit |
| release | announce | done | the maintainer's yes to publish; 0.32.6 on npm and Docker; hold-release set again |
| confirm | release | done | 0.32.6 is on npm and Docker, the hold is back on, and the Mac results are written here |
| rollout-checks | confirm | pending | each fix's rollout check passed downstream |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
