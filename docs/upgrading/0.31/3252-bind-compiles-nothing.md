---
section: operators
breaking: yes
situation: A model file that did not change stops compiling when the package binds new tables, most often because a table that it reads was dropped
before: the warning `model-recompile-failed`, and `stale: true` on the package in `loadErrors` of `GET /status`; the file goes on answering from its last compile
after: a bind compiles no model from its text, so `model-recompile-failed` is no longer sent, nor `stale: true` for this. The check of the table finds the change, and the sources that read it are refused with 409 `SOURCE_REFUSED`
action: alert on refused inputs, which `degraded` in `GET /status` lists, in place of the warning
check: Find alerts and code that look for `model-recompile-failed`.
---
