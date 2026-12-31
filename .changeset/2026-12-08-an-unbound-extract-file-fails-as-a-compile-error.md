---
"@malloy-publisher/server": patch
---

A file holding an extract the load could not bind fails the publish with its compile errors, never as an internal error

When a model file declaring an `#(extract)` had a syntax error, a publish or its dry run could answer 500, and a host in front of it reported the package check as unavailable, with the author's compile errors nowhere. A file whose text does not parse is now left to its own compile, so the publish answers 424 with its syntax errors; any other file holding an extract the load did not bind is refused as a compile error (`[extract-invalid]`, 424), whether a model imports it or it is a model itself.
