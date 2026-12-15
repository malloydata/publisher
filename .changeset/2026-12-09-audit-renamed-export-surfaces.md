---
"@malloy-publisher/server": patch
---

The model read keys a renamed export by the source it declares

**[fix] An export renamed on import (`import { orders is internal_orders } from "m.malloy"`) is shown as the source it declares.** The model read (`GET …/models/{path}`) compared the compiled model's source identities, which carry the declared name, against the file's local export names, so it could keep another source of the local name and drop the exported one. It now compares whole identities.
