---
date: 2026-12-21
---

2026-12-21: `plan-check.mjs --generate --apply` never overwrites an issue body. In every issue,
the ones it created included, apply owns only the row's brief section between
`<!-- plan-brief: <release> <order> begin/end -->` markers: a new issue starts as that section,
an existing one gets it appended once and replaced in place on later applies, and text outside
the markers is kept byte for byte. Any other arrangement of markers is refused, not guessed. A
marked section rather than a marked comment, because every reader already takes the brief from
the issue body (Kyle).
