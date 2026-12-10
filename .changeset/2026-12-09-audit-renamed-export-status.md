---
"@malloy-publisher/server": patch
---

`/status` names a renamed export by the source it declares

**[fix] The materialization digest on `/status` matches a package's exports by the source each one declares.** When `index.malloy` exported a source renamed on import (`import { orders is internal_orders } …`), the digest named the wrong source in the declaring file. It now names the exported one and counts the rest.
