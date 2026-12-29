---
section: clients
breaking: yes
situation: A client that reads `markdown` on a cell of `CompileResult.document` (`POST …/compile`, MCP `compile_model`)
before: the cell's `#(markdown)` prose, which its `text` also holds
after: the key is gone; `text` and `proseLines` are unchanged
action: Read the prose from the cell's `text`, on the lines that `proseLines` names. A report's text tile keeps its `markdown`
---
