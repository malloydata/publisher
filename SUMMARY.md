# 0.28.3 patch ledger

Previous release: 0.28.2. Plan: this ledger (patch plan). Maintainer, 2026-12-20: 0.28.3 = #2830 (#2856), #2844 dead tables first half (#2857), annotation audit H1+H5 (#2865) and H2 (#2866); split 0.28.3/0.28.4/0.28.5. Named exceptions approved by the maintainer: #2857 store migration 0033 (conditional on store-migrations downgrade/upgrade/hammer green), #2866 a gate in a query stage or before run: now fails the load (consumer row: tolerated; GCP scan clean, AWS cells unscanned).

Patch gates: API spec unchanged; no error code, reason value, message text or default changes, except the named exceptions; consumer plan-diff clean. Caps: at most 5 fixes, one patch a day.

## Named exceptions

- #2844: empty the three dead catalog tables in a patch (store migration 0033) — approved 2026-12-20. Approved by maintainer. Adds: migrations:0033_empty_retired_tables.ts; migrations:checksums.ts (lines added); migrations:index.ts (lines added); migrations:migrations.spec.ts (lines added). Consumer row: tolerated (service session, 2026-12-20; private record).

## Routed out

- #2795 to 0.29.0: blocked on BigQuery access (#2887); milestone Backlog; the conformance suite runs Snowflake only until then; 0.29.0 is the earliest it could land (maintainer, 2026-12-20).

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| fix-2830 | 0.28.2/release | done | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset |
| merge-2830 | fix-2830 | done | squash-merged at the reviewed head; main moved |
| fix-2844 | 0.28.2/release | done | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset + named exception: store migration 0033 (downgrade/upgrade/hammer green) |
| merge-2844 | fix-2844 | done | squash-merged at the reviewed head; main moved |
| fix-h1-h5 | 0.28.2/release | done | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset + maintainer approval at head (annotation surface) |
| merge-h1-h5 | fix-h1-h5 | done | squash-merged at the reviewed head; main moved |
| fix-h2 | 0.28.2/release | done | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset + named exception: gate in a stage refused + maintainer approval at head |
| merge-h2 | fix-h2 | done | squash-merged at the reviewed head; main moved |
| fix-2904 | 0.28.2/release | done | test-first evidence; one full independent review passed; PR CI green on final head; patch gates pass; patch changeset + named exception: gate in a stage refused + maintainer approval at head |
| merge-2904 | fix-2904 | pending | squash-merged at the reviewed head; main moved |
| gates-on-main | merge-2830, merge-2844, merge-h1-h5, merge-h2 | pending | release gate marks on main's head (upgrade, main-thread; cross-platform where a fix is platform-sensitive) |
| announce | gates-on-main | pending | hold-release set; comment on #2227 that 0.28.3 releases in two hours unless held |
| release | announce | pending | window passed with no objection; hold lifted; 0.28.3 on npm and Docker; hold set again if another patch is queued |
| confirm | release | pending | each fix's rollout check passed downstream; issues handed to the rollout agent |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
