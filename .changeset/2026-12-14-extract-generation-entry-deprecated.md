---
"@malloy-publisher/server": minor
---

A manifest entry whose host sends only `extract.generation` is counted and logged; its refusal is planned for 0.27.0

A host that sends an extract's manifest entry with its generation only as `extract.generation`, and no top-level `generation`, still binds in 0.26.0, as before. Each bind of such an entry now counts in `publisher_deprecated_usage_total{feature="extract_generation_entry"}`, and the server logs a warning once per extract (code `deprecated-extract-generation-entry`), not again on a reload. Refusing such an entry is planned for 0.27.0, once hosts have switched: its extract would then wait for a build, and its readers answer 409.

**Who is affected:** a host that sends only `extract.generation` on manifest entries. **What to do:** send the entry's generation as top-level `generation` (`ManifestEntry.generation`). See [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).
