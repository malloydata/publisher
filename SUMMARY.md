# 0.28.4 patch ledger

Previous release: 0.28.3. Plan: this ledger (patch plan). 0.28.4 = main at 915dbeb8b1: #2872, #2874, #2855 and #2883 (maintainer-approved at 37f97b9b85). Split 0.28.3/0.28.4/0.28.5 (maintainer, 2026-12-20).

Patch gates: API spec unchanged; no error code, reason value, message text or default changes, except the named exceptions; consumer plan-diff clean. Caps: at most 5 user-visible fixes, one patch a day.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| fix-2872 | 0.28.3/release | done | merged on main with required checks green; patch gates pass on main's head |
| merge-2872 | fix-2872 | done | squash-merged at the reviewed head; main moved |
| fix-2874 | 0.28.3/release | done | merged on main with required checks green; patch gates pass on main's head |
| merge-2874 | fix-2874 | done | squash-merged at the reviewed head; main moved |
| fix-2855 | 0.28.3/release | done | merged on main with required checks green; patch gates pass on main's head |
| merge-2855 | fix-2855 | done | squash-merged at the reviewed head; main moved |
| fix-2883 | 0.28.3/release | done | merged on main with required checks green; patch gates pass on main's head; maintainer approval at head (annotation surface) |
| merge-2883 | fix-2883 | done | squash-merged at the reviewed head; main moved |
| gates-on-main | merge-2872, merge-2874, merge-2855, merge-2883 | pending | release gate marks on main's head 915dbeb8b1 (run 50700575476), or a maintainer waiver recorded |
| announce | gates-on-main | pending | hold-release set; comment on #2227 that 0.28.4 releases in two hours unless held |
| release | announce | pending | window passed with no objection; hold lifted; 0.28.4 on npm and Docker; hold set again if another patch is queued |
| confirm | release | pending | each fix's rollout check passed downstream; issues handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
