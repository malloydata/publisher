---
section: operators
breaking: no
situation: `--check` with `--check-fail-on-warnings`, on a package that gets one of the new warnings
before: the check passes
after: the check exits 1 on `description-deprecated`, `markdown-misplaced`, `annotation-rule-in-text` and `upstream-types-unread`, and on `annotation-near-miss` for the words and places it did not cover before
action: fix what the warning names, or run the check without `--check-fail-on-warnings`
---
