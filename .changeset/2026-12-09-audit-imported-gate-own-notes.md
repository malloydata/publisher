---
"@malloy-publisher/server": patch
---

An imported gate the importer cannot compile denies that source instead of failing the package

**[fix] A package whose model imports a gated source, and renames a given the gate reads (`import {s, H is G} from 'a.malloy'` where `s` carries `#(authorize) 'admin' = $G`), used to fail to load as a whole.** It now loads. The file that declares the gate still checks it, and still enforces it on its own queries. In the importing model the gate cannot be compiled, so that one source is denied to every caller, including a caller who sends the renamed given. The model's other sources serve as usual. The load reports a `row-level-gate-unexpressible` warning naming the source and the model. A gate written in the model's own file is checked exactly as before, and a mistake in it still fails the load.
