---
"@malloy-publisher/server": patch
---

The retired `namespace=` message says what happens to the old table

**[fix] The `rollup-retired-key` message for `namespace=`, and the `preaggregate-retired` rewrite note for it, no longer say the old table "is dropped once the new one serves".** The table is renamed and rebuilt once under the new name, and the auto-run that rebuilds it, or a later one, reclaims the old one under [the rename rule](docs/materialization.md#the-rename-rule): a host-instructed run never does, and none does while a run still in progress or a run of another serving line names the old table, while a source the package serves may be at its name, or while another of the rule's guards holds. The messages now say so, as the `#(rollup)` retired-key text already did. Nothing about what is built or dropped changes. **What to do:** nothing.
