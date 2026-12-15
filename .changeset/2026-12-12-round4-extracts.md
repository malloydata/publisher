---
"@malloy-publisher/server": minor
---

One undescribable extract no longer fails its file; extract refusals warn; extracts in the materialization summary

**[fix] An extract whose origin cannot describe what its query reads no longer fails its whole file.** A missing table or column left the extract with no predicted columns, so its declaring file failed to compile and the load or publish failed (424), taking every other extract in the package with it. Its readers now compile against one stand-in column, `extract_refused` (listed among the reading source's fields in model info and `get_context` while the extract is refused; ignore it), and answer 409 `EXTRACT_REFUSED` with `<origin> could not describe <q>: <the warehouse's error>`; the file's other extracts publish and serve. A definition that names one of that extract's own columns still fails its file's compile; isolating it is the inputs design's I7/I9 ([docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md)).

**[fix] An extract refused at load is a package warning.** Each extract whose plan entry carries a `refusal` (a `GEOGRAPHY` column, `extract-type-unmapped`; an origin that cannot describe what its query reads, when the query cannot compile against it, which is now planned refused rather than left out of the plan; an upstream the plan refused) is listed in the package's `warnings`, which a publish, its dry run and a reload answer with: code `extract-refused`, severity `warn`, `model` its file, `subject` its query, `reason` the refusal's code in snake_case, and a message naming the code and the refusal's message, with the column and its type.

**[breaking] A malformed `#(column)` note on an extract query's output fails the load**, as the same note on a dimension always did, with the `#(column)` check's code (`column-invalid`, `column-unknown-key`, `column-unparseable`) and wording. Before, `#(column) compare="bogus"` there was silently ignored, so a package carrying one loaded on 0.24.x and fails on 0.25.0: write `compare="exact"`, or remove the note.

**[fix] Extracts are in the materialization summary.** A dry run, a reload and `GET …/packages/{packageName}/status` list each `#(extract)` as a `MaterializationItem` of `kind` `extract` and `tier` `extract` (new enum values), and a package whose only stored sources are extracts no longer answers a null summary and no build plan on its dry run. The dry run's `serveVerdicts` judge each extract its load did not refuse (`tier` and `origin` `extract`).

See [docs/upgrading-to-0.25.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.25.md).
