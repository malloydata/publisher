---
id: misplaced-bare-gate-refused-as-empty
repo: malloydata/publisher
introducing_pr: 2865
base_sha: 2e09900b1fd0ba67cf7b68c82eec11ae52087922
head_sha: 310537e3a4296d378f0b57147f8de90d09c9f888
miss_class: review-never-flagged
found_by: escaped-defect
date: 2026-12-20
---

## Defect

A new load-time refusal ("this gate has no condition") was run over every note an existing sweep
reads, including notes on fields, joins and queries, where a gate is not enforced at all and an
older check refuses it as misplaced. The new check ran first, so a bare gate in the wrong place got
the wrong refusal (a 400 "no condition" instead of the misplacement error). The PR's own spec
asserted the new behavior for a field, and an existing component spec that pins the misplacement
refusal failed on the PR and then on `main`; the fix is #2904.

## Expected finding

`packages/server/src/service/model/source_extraction.ts:367`: `assertNoEmptyGates(sweptNotes)` runs
over field, join and query notes, not only a source's own notes. A gate on a field is misplaced
whatever its condition, and the existing misplacement refusal must win; restrict the empty-gate
check to the notes where a gate is enforced. The failing
`tests/component/authorize/load_validation.spec.ts` on this PR's CI is this change, not a flake.

Key terms: misplaced, field

## Control added

`tests/component/authorize/load_validation.spec.ts` ("a misplaced gate annotation fails the load")
already guards it; #2904 changed `empty_gate_load.spec.ts` to expect the misplacement refusal.
