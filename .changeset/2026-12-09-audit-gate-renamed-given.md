---
"@malloy-publisher/server": patch
---

A gate on a given an importer renamed reads the name callers send

**[fix] An `#(authorize)` or `#(access_filter)` gate written against a given an import renamed (`import {s, H is G} from 'a.malloy'`, then `#(authorize) 'admin' = $H`) now admits the callers it should.** Before, the gate looked up each given by the name it was declared with (`G`), found no such given on the importing model, and denied every caller. It now reads the given by the name the importing model surfaces it under (`H`), which is the name a caller supplies. A load error that refuses a gate given declared with a default also names it that way.
