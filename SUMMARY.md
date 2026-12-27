# 0.30.1 patch ledger

Previous release: 0.30.0. Plan: this ledger (patch plan). Cut from main at 4b48bf97318ecde4e6d3f3e7b586c535f878c13a, which holds the fixes merged since v0.30.0; #3241, #3317 and #3325 are added on release/0.30.1. People do: the maintainer approves the landing PR's head, and says yes to publish; a repository admin lifts hold-release and dispatches the release.

Patch gates: patch-gate.mjs v0.30.0 against the branch, with the waiver below for its findings; plan level patch, no breaking title and no changeset above patch. Caps: at most 5 user-visible fixes, one patch a day.

## Waivers

- A patch changes no API spec, error code, reason value, message text or default (patch gate): waived, These changes are wanted in the patch: CONTRACT_UNREADABLE and CONTRACT_LOCATION_NOT_ALLOWED answer 424, not 400, with the same reason (#3247); contractHash is accepted on a publish, a bind and a reload (#3247); API texts for the 424 and for source_refused (#3247); x-audience: host on the contract read (#3270); agent-hidden, description and markdown name 0.32.0 as the release that refuses (#3266); the message texts that go with it (#3266); API texts of PackageWarning, Given and NotebookCell (#3257, #3266); the deprecation entry access-word-near-miss (#3257); the reason literals missing, damaged and unreadable, in code nothing calls yet (#3250); the warning load-extract-unchecked and its API text (#3241); COLUMN_CODES lists load-type-field-missing and load-type-field-mismatch (#3241); the log codes postgres_build_session_in_utc and postgres_build_time_zone_unread (#3317); extract-invalid is added to ExtractFindingCode in both API specs (#3325); the hint of BUILD_PLAN_REFRESHING names a second cause (#3325); the message for an instruction that names a refused extract (#3325). Fixes that are breaking by behavior are marked [breaking] in their changesets: a build stops where an input has changed or could not be read (#3247, #3241), and a build from a Postgres fails where its sessions are not in UTC and cannot be opened in UTC (#3317); some stored tables are built once more, and an extract that differs from its live query is refused alone (#3325). Approved by maintainer (kylenesbit), given to the release's main session on 2026-12-26.
- At most five user-visible fixes in a patch: waived, The fixes on main since 0.30.0 ship together with #3241, #3317 and #3325. Approved by maintainer (kylenesbit), given to the release's main session on 2026-12-26.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| merge-3250 | — | done | squash-merged on main |
| merge-3257 | — | done | squash-merged on main |
| merge-3247 | — | done | squash-merged on main |
| merge-3266 | — | done | squash-merged on main |
| merge-3270 | — | done | squash-merged on main |
| merge-3274 | — | done | squash-merged on main |
| merge-3319 | — | done | squash-merged on main |
| cut | merge-3250, merge-3257, merge-3247, merge-3266, merge-3270, merge-3274, merge-3319 | done | release/0.30.1 is on origin at the main commit named here |
| fix-3241 | cut | done | test-first evidence; one full independent review and its security review passed at the final head; merged into release/0.30.1 |
| fix-3317 | fix-3241 | done | test-first evidence; one full independent review and its security review passed at the final head; merged into release/0.30.1 |
| fix-3325 | fix-3317 | done | test-first evidence; one full independent review and its security review passed at the final head; merged into release/0.30.1 |
| branch-green | fix-3241, fix-3317, fix-3325 | pending | Linux CI, macOS, Windows, the security scans and the release gates pass on the branch's tip |
| landing | branch-green | pending | landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.30.1 on npm and Docker; hold-release set again |
| confirm | release | pending | each fix's rollout check passed downstream; issues closed with a link to the release |
| sync-release-branch | confirm | pending | main merged into release/0.31 through a sync PR |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
