---
"@malloy-publisher/server": patch
---

A generated extract refused because a notebook imports a model says so

**[fix] When a notebook in the package imports a model, each generated extract that a finding about its origin would otherwise hold on its bound generation is refused, and the refusal now says why.** The message used to say the extract's "text, its notes included, changed since its bound generation was decided", even when nothing had changed. It now says that a notebook in the package imports a model whose cells are not read, so no generated extract in the package keeps its bound generation. This applies to every generated extract in the package, whichever model the notebook imports. A notebook's cells are also no longer folded into a generated extract's decision digest. The notebook check already refuses the hold, so the fold added nothing.

**Who is affected:** packages with a `storage=` declaration rewritten into an extract and a notebook that imports a model. **What to do:** nothing. [docs/extracts.md](https://github.com/malloydata/publisher/blob/main/docs/extracts.md#rewritten-storage-declarations) describes the hold.
