# 0.28.2 patch ledger

Previous release: 0.28.1. Plan: this ledger (patch plan; no named exceptions, no plan review). Maintainer, 2026-12-20: #2807 and #2817 moved to 0.29.0; 0.28.2 = #2820 (#2784), #2795, #2789 last; the distillation pass follows as 0.28.3.

Patch gates: API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff clean. Caps: at most 5 fixes, one patch a day.

## Routed out

- #2783 to 0.29.0: the host fence: no consumer before 0.29.0, and in a minor it needs no named exception (maintainer, 2026-12-20).
- #2814 to 0.29.0: listener authentication: the consumer wires it after its NetworkPolicy, against 0.29.0 (maintainer, 2026-12-20).

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| fix-2784 | 0.28.1/release | done | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| fix-2795 | 0.28.1/release | pending | BigQuery leg runs against the scratch dataset; rows and expectations pass; review passed; CI green |
| fix-2789 | 0.28.1/release | pending | reorg script applied; full suite and layer rules green; review passed; no API, message or default change |
| merge-2784 | fix-2784 | pending | squash-merged at the reviewed head; main moved; issue In release |
| merge-2795 | fix-2795 | pending | squash-merged at the reviewed head; main moved |
| merge-2789 | fix-2789, merge-2784, merge-2795 | pending | squash-merged at the reviewed head, last; main moved |
| gates-on-main | merge-2784, merge-2795, merge-2789 | pending | release gate marks on main's head (upgrade, main-thread; cross-platform where a fix is platform-sensitive) |
| announce | gates-on-main | pending | hold-release set; comment on #2227 that 0.28.2 releases in two hours unless held |
| release | announce | pending | window passed with no objection; hold lifted; 0.28.2 on npm and Docker; hold set again if another patch is queued |
| confirm | release | pending | each fix's rollout check passed downstream; issues handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
