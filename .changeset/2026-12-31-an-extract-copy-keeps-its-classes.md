---
"@malloy-publisher/server": patch
---

An `#(extract)` copy carries the classes, labels and docs of its query's outputs

**[fix]** Before, a copy could lack the classes of its outputs, so a `#(carries)` check could pass that should not, and the access record could leave classes out. A version whose notes do not agree stops answering at the first start.

This holds also in a file that joins the extract to another connection. Labels and docs are kept wherever they fit ([docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md)). `#(classification)` and `#(carries)` are checked on an extract as on the same source without it, so a package whose notes do not agree is refused with the same message and fix. The first start checks each stored version too. **What to do:** run the new release with `--check` over your packages before you upgrade, and correct the notes that it names.
