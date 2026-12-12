---
"@malloy-publisher/sdk": patch
---

The model viewer reads a block note through its closer, as Malloy does

**[fix] A block doc note whose closer carries trailing text, such as `|# // end`, no longer hides the definition below it.** The model viewer's code block showed nothing for such a field. A model's own block doc (`##|(doc) … |##`) is also shown as the model's description when the compiled model does not carry it.
