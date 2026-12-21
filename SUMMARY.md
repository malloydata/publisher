# 0.28.5 patch ledger

Previous release: 0.28.4. Plan: this ledger (patch plan). 0.28.5 = main at c417955a91: #2927, #2928, #2921, #2908, #2929, #2933, #2932, #2935, #2879, #2895, #2896. Internal refactors, release scripts and docs; no annotation or API surface. Split 0.28.3/0.28.4/0.28.5 (maintainer, 2026-12-20).

Patch gates: API spec unchanged; no error code, reason value, message text or default changes, except the named exceptions; consumer plan-diff clean. Caps: at most 5 user-visible fixes, one patch a day.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| merge-2927 | 0.28.4/release | done | squash-merged on main |
| merge-2928 | 0.28.4/release | done | squash-merged on main |
| merge-2921 | 0.28.4/release | done | squash-merged on main |
| merge-2908 | 0.28.4/release | done | squash-merged on main |
| merge-2929 | 0.28.4/release | done | squash-merged on main |
| merge-2933 | 0.28.4/release | done | squash-merged on main |
| merge-2932 | 0.28.4/release | done | squash-merged on main |
| merge-2935 | 0.28.4/release | done | squash-merged on main |
| merge-2879 | 0.28.4/release | done | squash-merged on main |
| merge-2895 | 0.28.4/release | done | squash-merged on main |
| merge-2896 | 0.28.4/release | done | squash-merged on main |
| gates-on-main | merge-2927, merge-2928, merge-2921, merge-2908, merge-2929, merge-2933, merge-2932, merge-2935, merge-2879, merge-2895, merge-2896 | pending | release gate marks on main's head c417955a91, or a maintainer waiver recorded |
| announce | gates-on-main | pending | hold-release set; comment on #2227 that 0.28.5 releases in two hours unless held |
| release | announce | pending | window passed with no objection; hold lifted; 0.28.5 on npm and Docker; hold set again if another patch is queued |
| confirm | release | pending | each fix's rollout check passed downstream; issues handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
