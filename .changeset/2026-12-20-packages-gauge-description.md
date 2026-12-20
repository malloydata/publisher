---
"@malloy-publisher/server": minor
---

The `publisher_packages` description says what each state counts

**[change] The gauge's description names its units.** `serving` counts compiled copies in memory: each
unversioned package copy plus each loaded published version, so two loaded versions of one package count 2.
`failed` counts packages whose load failed, and `stale` packages serving the model from before a reload or
recompile that did not take. The metric's name, labels and values are unchanged; only the description text
your metrics backend shows changes, and [docs/configuration.md](docs/configuration.md) quotes it (#2752).
