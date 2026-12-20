---
"@malloy-publisher/server": minor
---

Annotation finding codes are now `<route>-<problem>`

Every code that says an annotation as written is wrong is the route's code word and one of nine
problems: `misplaced`, `multi-declaration`, `unparseable`, `unknown-key`, `bad-value`, `retired`,
`retired-key`, `deprecated` and `near-miss`. `materialize-invalid` splits by cause into
`materialize-misplaced`, `materialize-multi-declaration`, `materialize-bad-value` and
`materialize-near-miss`; the view and query variants collapse into the route's code;
`materialization-near-miss`, `annotation-near-miss` and `annotation-gate-near-miss` become the
`-near-miss` code of the route the note reached for; `storage-retired` becomes the route's
`-retired-key`; `deprecated-<route>` becomes `<route>-deprecated`. What each finding does is
unchanged. Until 0.30.0, `codes` carries each old code after the new one, on a load failure
(`loadErrors[].codes`), a package warning and a compile problem (`codes` is new on the last two), so
a client matching an old code in `codes` still matches. `code` and the message carry the new code
alone, and the `publisher_annotation_findings_total` `code` label changes with them. docs/upgrading-to-0.29.md maps
every old code to its new one.
