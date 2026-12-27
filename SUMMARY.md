# 0.30.2 patch ledger

Previous release: 0.30.1. Plan: this ledger (patch plan). One fix, #3329: a stored source can be built from the wrong table (wrong data). Cut from main at cc769f0c068ff2aba8a38ffd62d51946822882f0, the commit 0.30.1 was released from. People do: the maintainer approves the landing PR's head and says yes to publish; a repository admin lifts hold-release and dispatches the release.

Patch gates: patch-gate.mjs v0.30.1 against the branch, with no finding; plan level patch, no breaking title and no changeset above patch. Caps: at most 5 user-visible fixes.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| cut | — | done | release/0.30.2 is on origin at the main commit named here |
| fix-3329 | cut | pending | test-first evidence; one full independent review and its security review passed at the final head; merged into release/0.30.2 |
| branch-green | fix-3329 | pending | Linux CI, macOS, Windows, the security scans and the release gates pass on the branch's tip |
| landing | branch-green | pending | landing reports have no gap; the maintainer approved the landing PR's head; landed on main as a merge commit |
| gates-on-main | landing | pending | the three release gate marks pass on the landing commit |
| announce | gates-on-main | pending | comment on #2227 names the commit |
| release | announce | pending | the maintainer's yes to publish; 0.30.2 on npm and Docker; hold-release set again |
| confirm | release | pending | the fix's rollout check passed downstream; #3329 is updated with a link to the release |
| sync-release-branch | confirm | pending | main merged into release/0.31 through a sync PR |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
