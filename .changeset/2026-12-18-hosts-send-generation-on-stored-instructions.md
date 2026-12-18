---
"@malloy-publisher/server": patch
---

Hosts: send `generation` on stored table build instructions from 0.27.2; it is required in 0.28.0

A stored table's build instruction now accepts a top-level `generation` (an integer of 1 or more), the host's number for that build, instead of refusing it with a 400. The manifest entry the build produces carries it back as its top-level `generation`. An entry's generation is the build that last wrote its table: an incremental refresh that applied nothing (`refresh: "none"`) carries none in 0.27.x, and keeps the previous one from 0.28.0. It is optional in 0.27.x: an instruction without it builds exactly as before, and its entry carries none. 0.28.0 will require it. A value that is not an integer of 1 or more is refused (400 `BUILD_INSTRUCTIONS_INVALID`).

Publisher also accepts `generation` where a host echoes which build of a stored table it means: on a `referenceManifest` entry, which carries it onto the run's manifest; on a manifest entry's `builtFrom` entries; and beside `builtAt` on an extract's stored upstream (`ExtractUpstreamStoredTable`). In 0.27.x none of these changes what is built or served, and Publisher does not check that a generation is newer than an earlier one. Extract instructions are unchanged. See `BuildInstruction.generation` in api-doc.yaml.
