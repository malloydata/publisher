# The v1 planner's corpus goldens, kept as a baseline

The hammer corpus's `*.plan.json` and `*.build.sql` goldens exactly as Malloy
core's `#@ persist` walk (the v1 planner) recorded them, copied from
`tests/goldens/materialization/corpus/hammer` before the persist leg replaced
that walk and the goldens were regenerated. The address-parity and
chained-build parity specs (`src/service/materialization/plan/persist_*_parity.spec.ts`)
compare the persist leg against these, so the flip stays proven against v1
after the live goldens move on. Never regenerate them; delete them with those
specs. Scenarios 128 to 135 were added to the corpus with the flip; their
goldens here were recorded by `origin/main` at 17a8ed486, the last v1 planner.
