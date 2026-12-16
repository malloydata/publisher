---
"@malloy-publisher/server": patch
---

An incremental refresh of a stored table now reads the rows whose watermark is NULL

**[fix] Every delta of a `refresh="incremental"` stored table (`#(materialize)`, `#@ persist`) now re-reads the source's rows whose watermark is NULL, beside its range.** A NULL watermark falls in no range, so before this release a stored table differed from live until its next full rebuild in three ways: a new NULL-watermark row never arrived; without `merge_key=`, a NULL-watermark row the source dropped was never deleted; and with `merge_key=`, a row whose watermark became NULL kept its old values. The range replace's delete and the Snowflake merge's repeated-key probe cover the same rows. Extracts already read NULL-watermark rows on every refresh.

**Who is affected:** incremental stored tables whose watermark column can be NULL. **What to do:** nothing. The next refresh brings the table level with live; a source with many NULL-watermark rows re-reads them on every refresh. See "Incremental refresh" in docs/materialization.md.
