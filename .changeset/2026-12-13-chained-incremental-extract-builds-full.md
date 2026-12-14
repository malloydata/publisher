---
"@malloy-publisher/server": patch
---

A chained incremental extract builds in full, so it no longer misses its upstream's changes

**A chained extract, or an extract over a stored source, declared `refresh="incremental"` now builds a new full generation every time.** Before, each build after the first committed a delta from the extract's own watermark mark. A row its upstream restated, deleted or received late below that mark, or an upstream reseed, never reached it, so it served wrong answers until it was rebuilt.

This holds in `auto` mode and when a host's build instruction asks for `incremental`: that instruction is built as a full generation of the same number (`<address>__g<generation>`, its entry with no `base`) rather than refused. The run logs `Extract reads an upstream, so it builds a full generation`, reason `chained`.

**Who is affected:** packages with an incremental extract over another extract or over a stored table. **What to notice:** each build reads its upstream's whole copy, which costs more, and its next build corrects any rows an earlier delta got wrong. **What to do:** a host always binds the returned entry, not the instruction's `physicalTableName`: this is the first case where a host gets back a table other than the one it instructed. In `auto` mode each build writes a new full table, and every generation of a loaded version is kept until the version is archived, as for any full extract, so a scheduled chained extract keeps one full copy per run: archive old versions to reclaim them. Otherwise nothing. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md) and [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md#extracts-2494).
