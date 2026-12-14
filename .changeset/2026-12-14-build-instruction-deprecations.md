---
"@malloy-publisher/server": minor
---

Two deprecated build-instruction inputs are warned once and recorded on the run; their refusal is planned for 0.27.0

Both still work in 0.26.0, as before. Each is now logged once per source (not on every run), counted on every use in `publisher_deprecated_usage_total`, and recorded on the run in `metadata.deprecations` (`code`, `sourceEntityId`, `message`), so a host can find them before they are refused with 400 `BUILD_INSTRUCTIONS_INVALID`, which is planned for 0.27.0:

- **`BuildInstruction.destination` on a managed DuckLake connection's stored (non-extract) table** (code `deprecated-build-instruction-destination`, feature `build_instruction_destination`): ignored, and the table is built in the connection. **What to do:** omit `destination` for a stored table; only an extract's instruction names one.
- **An extract's instruction from a host that sends only `extract.generation`** (code `deprecated-extract-generation-alias`, feature `extract_generation`): read as `BuildInstruction.generation`. **What to do:** send `generation` on the instruction.

See [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).
