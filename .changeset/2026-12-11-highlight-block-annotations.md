---
"@malloy-publisher/sdk": patch
---

Malloy code no longer colors words inside a block annotation as keywords

In the Console's Code view and anywhere else the SDK highlights Malloy, a block annotation (`#| … |#` or `##| … |##`, such as a multi-line `#|(doc)`) was colored as an annotation only on its first line. The lines after it were read as Malloy, so a word like `by` or `year` in a description showed as a keyword. The whole block, opener to closer, is now colored as one annotation. **What to do:** nothing.
