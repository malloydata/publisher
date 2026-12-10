---
"@malloy-publisher/server": patch
---

The retired `namespace=` message says what happens to the old table

**[fix] The `rollup-retired-key` message for `namespace=`, and the `preaggregate-retired` rewrite note for it, no longer say the old table "is dropped once the new one serves".** The table is renamed and rebuilt once under the new name, and an auto-run reclaims the old one under [the rename rule](docs/materialization.md#the-rename-rule): never after a host-instructed run, nor while another run names it. The messages now say so, as the `#(rollup)` retired-key text already did. Nothing about what is built or dropped changes. **What to do:** nothing.
