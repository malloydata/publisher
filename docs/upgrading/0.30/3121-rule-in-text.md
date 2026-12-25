---
section: authors
breaking: no
situation: `#(authorize)`, `#(access_filter)`, `#(secure)`, `#(classification)` or `#(carries)` written inside the text of another annotation, such as `#(doc) Orders. #(authorize) false`
before: the rule is part of that annotation's text
after: the same, and a rule that would work on a line of its own warns `annotation-rule-in-text`; the package still loads
action: put the rule on a line of its own where the warning says, or in backticks if the text only names it, and publish a new version
check: Find packages with a warning whose `code` is `annotation-rule-in-text`.
---
