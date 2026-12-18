---
"@malloy-publisher/server": patch
---

The build plan lists a stored source under a dot-directory in `refusedSources`

**[fix] A `#(materialize)` source declared in a file under a dot-directory of the package (`.shared/`) is now in the build plan's `refusedSources`, with reason `dot_directory`.** Such a file is in no model list, so its source is never built and answers live, and the package already said so with a `materialize-not-built` warning. The plan left it out of `refusedSources`, the record every other refusal has, so a reader of `GET …/build-plan` alone, such as a build-role process's host, did not see it. The warning and its message are unchanged.
