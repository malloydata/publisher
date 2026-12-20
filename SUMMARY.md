# 0.28.1 patch ledger

Previous release: 0.28.0. Plan: this ledger (patch plan; no plan review: no fix touches an ask category).

Patch gates: API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff clean. Caps: at most 5 fixes, one patch a day.

## Routed out

- #2815 to 0.29.0: changes message text, which fails the patch gates.

## Steps

| Step | Depends on | Status | Outputs | Done when |
|---|---|---|---|---|
| fix-2787 | — | pending | — | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| fix-2785 | — | pending | — | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| fix-2788 | — | pending | — | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| fix-2786 | — | claimed | pr=2806, head=91f4cf4155 | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| fix-2808 | — | claimed | pr=2812, head=9593f67abd | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| merge-2787 | fix-2787 | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| merge-2785 | fix-2785, merge-2787 | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| merge-2788 | fix-2788, merge-2785 | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| merge-2786 | fix-2786, merge-2788 | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| merge-2808 | fix-2808, merge-2786 | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| gates-on-main | merge-2808 | pending | — | release gate marks on main's head (upgrade, main-thread; cross-platform where a fix is platform-sensitive) |
| announce | gates-on-main | pending | — | hold-release set; comment on #2227 that 0.28.1 releases in two hours unless held |
| release | announce | pending | — | window passed with no objection; hold lifted; 0.28.1 on npm and Docker; hold set again if another patch is queued |
| confirm | release | pending | — | each fix's rollout check passed downstream; issues handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
