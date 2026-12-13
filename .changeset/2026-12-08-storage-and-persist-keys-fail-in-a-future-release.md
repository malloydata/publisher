---
"@malloy-publisher/server": patch
---

The `storage-rewritten` and `deprecated-persist-keys` warnings no longer promise a failure in the next release

`storage=` on a source, and `#@ persist` with a Publisher key on a source, keep loading with their warnings in the next release too. Each warning now ends `This will fail the load in a future release.` in place of naming the next release; the codes are unchanged. Moving to the `#(extract)` or `#(materialize)` line the warning prints is still the fix.
