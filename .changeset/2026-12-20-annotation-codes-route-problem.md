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
unchanged. 0.29.0 adds the new code to `codes[]`; 0.30.0 makes it the primary code. Through 0.29.x
a renamed finding still answers its 0.28 code as `code`, `codes[0]`, its message's `[code]` and the
`publisher_annotation_findings_total` `code` label, with the new code right after it in `codes`, on
a load failure (`loadErrors[]`), a package warning, a compile problem and an error body (`codes` is
new on a package warning and a compile problem). 0.30.0 swaps them and drops the 0.28 code. docs/upgrading-to-0.29.md maps
every old code to its new one.
