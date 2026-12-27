---
"@malloy-publisher/server": patch
---

`compile_model` at `append` scope no longer asks the database for schemas when the package is a published version

It checks the text against the model the version already serves, so it answers from the columns of the version and not from a table changed since. A package edited in place (watch mode) is still read from its files.
