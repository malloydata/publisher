# 0.28.2 patch ledger

Previous release: 0.28.1. Plan: this ledger (patch plan; plan review needed: two named exceptions touch public API shape and a security property).

Patch gates: API spec unchanged; no error code, reason value, message text or default changes; consumer plan-diff clean. Caps: at most 5 fixes, one patch a day.

## Named exceptions

- #2783 (PR 2807): the fence: additive and off unless the host opts in. Approved by maintainer, 2026-12-19. Adds: request field buildInstructions.fence; 422 reason FENCE_STALE; SourceFailure.code fence_stale; metadata.fence echo; DuckLake commit tag key fence; publisher_fences table in the written table's schema (Postgres, DuckDB); nullable host_fence column, migration 0033 (rollback-safe, stays NULL unless fenced); warn log: unfenced run over an address a fenced run wrote; no new settings or defaults. Consumer row: pending: the consumer confirms it tolerates the addition.
- #2814 (PR pending): listener authentication: additive and off unless auth.bearerTokens is set; amends v1 decision A43. Approved by maintainer, 2026-12-19. Adds: pending: the fix agent lists every setting, header, code and spec change. Consumer row: pending: the consumer confirms it tolerates the addition.

## Steps

| Step | Depends on | Status | Outputs | Done when |
|---|---|---|---|---|
| plan-review | — | pending | — | maintainer approves the two named exceptions with their adds lists and consumer rows |
| fix-2783 | 0.28.1/release | claimed | pr=2807, head=36c4169795 | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| fix-2814 | 0.28.1/release | pending | — | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| fix-2784 | 0.28.1/release | pending | — | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| merge-2783 | fix-2783, plan-review | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| merge-2814 | fix-2814, merge-2783 | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| merge-2784 | fix-2784, merge-2814 | pending | — | squash-merged at the reviewed head; main moved; issue In release |
| gates-on-main | merge-2784 | pending | — | release gate marks on main's head (upgrade, main-thread; cross-platform where a fix is platform-sensitive) |
| announce | gates-on-main | pending | — | hold-release set; comment on #2227 that 0.28.2 releases in two hours unless held |
| release | announce | pending | — | window passed with no objection; hold lifted; 0.28.2 on npm and Docker; hold set again if another patch is queued |
| confirm | release | pending | — | each fix's rollout check passed downstream; issues handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
