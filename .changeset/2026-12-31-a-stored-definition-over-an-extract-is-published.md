---
"@malloy-publisher/server": patch
---

A package with a stored view or query over an extract can be published strictly again

**[fix] A strict publish no longer asks the database for the target of the package's own `#(extract)`.** Since 0.31.0 a strict publish, or its dry run, of a package with a `#(materialize)` view, query or source that reads an extract answered 424 `INPUTS_REFUSED`, with `load-check-incomplete` for a table named `"extract target".<table>`, and publishing again gave the same answer. Now the package is published, as before 0.31.0: the stored definition alone is refused, with the reason `extract_reader_stored` and its warning, and it is answered from the extract.

A version that was published with `strict=false` to get past this loses its warnings `load-contract-absent` and `upstream-types-unread` at its first start on this release, or at a reload if its database did not answer then.

**What to do:** publish the package again. Covers #3573.
