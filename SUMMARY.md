# 0.33.0 release ledger

Previous release: 0.32.9. Plan: docs/plans/0.33.0-plan.md. The steps follow the plan as it was changed after this ledger was made: ingest and the new build records left the release, and rows R22, R32, R33a, R33b, R33c and R34 came in. The rows' results were written in one go on 2027-01-02, from the merged pull requests. security-review is open, since the maintainer's reading of the review is not recorded, and load-test-halfway is open, since not all of it was within the spread of the baseline. So checkpoint-final, landing, release and close-out stay pending in this ledger, whatever their evidence says: a step is done only when the steps before it are.

## Routed out

- #3499 to 0.34.0: R5d: not merged on 2027-01-02, the day the scope closed.
- #3495 to 0.34.0: R10: not merged on 2027-01-02, the day the scope closed.
- #3498 to 0.34.0: R13c: not merged on 2027-01-02, the day the scope closed.
- #3491 to 0.34.0: R14a: not merged on 2027-01-02, the day the scope closed.
- #3492 to 0.34.0: R15: not merged on 2027-01-02, the day the scope closed.
- #3516 to 0.34.0: R28: not built by 2027-01-02, the day the scope closed.
- #3523 to 0.34.0: R30: not merged on 2027-01-02, the day the scope closed.
- #3524 to 0.34.0: R31: not built by 2027-01-02, the day the scope closed.
- #3522 to 0.34.0: R29, its second part: the safe cleaning of a store that cannot be used.

## Waivers

- a plan sets its target date at the start: waived, The plan went without one, and the maintainer set 2027-01-02 on the day the scope closed (part 12 of the plan). Approved by kylenesbit on 2026-12-30.
- a usual restart within twice the baseline: waived, The server makes every package's search index before it is ready. Accepted on 2027-01-02, as #3636 says. Approved by kylenesbit on 2027-01-02.

## Steps

| Step | Depends on | Status | Done when |
|---|---|---|---|
| pr-m0 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i0 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i1 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i2 | pr-i1 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i3 | pr-i2 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i4 | pr-i2 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i5 | pr-i4 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i6 | pr-i3, pr-i5 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i7 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i8 | pr-i7 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i9 | pr-i8 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i10 | pr-i5, pr-i8 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i11 | pr-i7, pr-i8, pr-i10 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i12 | pr-i8, pr-i9, pr-i10, pr-i11 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i13 | pr-i10, pr-i11 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i14 | pr-i13 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i15 | pr-i14 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i16 | pr-r14a | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i17 | pr-i11, pr-i15, pr-i16 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i18 | pr-i3, pr-i10, pr-i17, pr-r6b | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i19 | pr-i12, pr-i15, pr-i18 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i20 | pr-i19 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i21 | pr-i17, pr-i19 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i22 | pr-i19, pr-r14a | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i23 | pr-i3, pr-i5, pr-i10 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-i24 | pr-i6, pr-i20, pr-i21, pr-i22, pr-i23 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r14a | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r15 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r16a | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r16b | pr-r16a | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r10 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r9a | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r9b | pr-r9a | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r13c | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r5d | pr-m0 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r6t | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r11a | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r11b | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r12 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-n0 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-n1 | pr-i9, pr-n0 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-n2 | pr-n1 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-n3 | pr-i19, pr-n1, pr-r6b | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-n4 | pr-n2, pr-n3 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-n5 | pr-n4 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-n6 | pr-n5 | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r6c | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r21 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r25 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r26 | pr-r12, pr-r6c | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r27 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r28 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r6b | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r20 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r16c | pr-r16a | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r23 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r24 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r29 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r30 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r31 | — | deferred | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r22 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r32 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r33a | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r33b | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r33c | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| pr-r34 | — | done | The row's PR is squash-merged into release/0.33 with its review marker at the head (merge-when-green.mjs) |
| kickoff | — | done | the plan PR merged; the branch cut; `docs/upgrading/0.33/GUIDE.md` added |
| baseline-032 | — | done | the report in the ledger, with the time limits |
| early-speed-check | pr-m0 | done | the main-thread check and a short load test pass. R5d and the closing of the scope wait for it |
| classification-count | kickoff | done | the count is in the ledger, and each owner is told, before R9a merges |
| load-test-halfway | baseline-032, pr-r26 | pending | within the spread of the baseline |
| sync-release-branch | pr-r26 | done | the late sync merged, checks green |
| security-review | kickoff | pending | the review is in the ledger and the maintainer has read it |
| real-sources | security-review, pr-i24 | deferred | every case of part 13's first line passes |
| checkpoint-final | sync-release-branch, load-test-halfway, early-speed-check, security-review, pr-m0, pr-r26 | pending | the final load test and the upgrade and downgrade tests green |
| landing | checkpoint-final | pending | the release branch is on `main` |
| release | landing | pending | tag `v0.33.0` |
| close-out | release | pending | the milestone closed, the retrospective filed |
| records-at-scale | pr-n5 | deferred | within its limit, with no difference counted. It leaves if N0 to N6 leave |
| sync-after-0324 | kickoff | done | an early sync merged, checks green. R21 and R27 merge after it |
| records-design-doc | kickoff | deferred | the docs change names each table of migration 0050 with its columns, key, owner and states, and an architecture and a domain-model review of it pass. N1 starts after it; N0 does not wait |

Public repository: no deployment cell names, customer names or metric values; consumer evidence is linked by reference.
