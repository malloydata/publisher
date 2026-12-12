---
"@malloy-publisher/server": minor
---

A misspelled `#(extract)` fails the load

**[breaking] A note that reaches for `#(extract)` but misspells it (`#(extrct)`, `#(Extract)`, `# (extract)`, `#(extracts)`, or a malformed `#(extract into=…)`) now fails the publish and the load with `materialization-near-miss`, naming `#(extract)`.** It used to be an `annotation-near-miss` warning, so the extract silently did not exist. This matches every other materialization route. Only spellings within one edit of `extract` are caught. Ordinary words two edits away that another app may route on (`#(exact)`, `#(extra)`, `#(retract)`) are not.

**Who is affected:** a package with such a misspelling. **What to do:** correct the spelling the error names. See [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#targets-and-running-them).
