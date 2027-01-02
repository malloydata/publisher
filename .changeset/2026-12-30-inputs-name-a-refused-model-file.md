---
"@malloy-publisher/server": patch
---

A version's inputs no longer say `bound` for an input that only a refused model file reads

When a model file of a published version does not compile at a load, its queries answer 409 `MODEL_REFUSED`, but
`GET …/versions/{v}/inputs` listed each input that only that file reads as `bound`, or with no `verdict` when
`refuseOnDrift` is off, and named no refused file. It now answers `refused`, with one `load-model-refused` finding that
says how many files were refused and names the first three. The version's own `inputFindings` lists each. An input that
another file still reads, itself or in an extract's query, is unchanged, and so is every input while Publisher does not
know what each file reads.
