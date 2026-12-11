---
"@malloy-publisher/sdk": patch
---

Malloy code is highlighted with Malloy's own published grammar

The SDK highlighted Malloy with a copy of Malloy's grammar taken in 2024, which had no rule for a block annotation. In a multi-line `#|(doc)` description, words like `by` and `year` showed as keywords. The SDK now uses the grammar Malloy publishes with the language (`@malloydata/syntax-highlight`), so it stays current. In the Console's Code view, a view's Malloy in the model page, and a report's code, a reader sees:

- A description (`#(doc)`, or a `#|(doc)` … `|#` block) in one grey, the whole block from opener to closer. It was blue. In dark mode the grey is lighter than the theme's comment grey, so it stays readable.
- A tag (`# bar_chart`, `# number="0"`, `##! experimental`) with its name in green and its value as a string. The name was blue.
- `given:` and a type such as `number` as keywords, and a `$given` reference in orange.

**What to do:** nothing.
