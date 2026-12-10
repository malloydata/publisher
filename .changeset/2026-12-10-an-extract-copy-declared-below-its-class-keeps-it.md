---
"@malloy-publisher/server": minor
---

An extract's plain copy declared below the class it copies keeps that class

**[breaking] A `#(carries)` over an extract's copy now refuses a field the extract declares below the class it copies, as it refuses it live.** When an extract output is a plain copy of a field (`group_by: st`, with or without a cast) and declares a lower class than the field's, its copy's column now carries both classes in one note: `st` declared `"public"` over a field classified `"phi.quasi_identifier"` is read back as `#(classification) ["phi.quasi_identifier", "public"]`. A copy cannot de-identify anything, and live already counted the copied class. Before, the copy carried only the declared class, so a `#(carries) ["public"]` source over the extract loaded and served values that live refuses. A computed output, such as `country is substr(st, 1, 2)`, still carries only the class it declares.

**Who is affected:** a package whose `#(carries)` source reads an extract output that is a plain copy declared below its input's class. That package loaded before and now fails the load, naming the field as a leak.

**What to do:** declare the class honestly, by removing the lower `#(classification)` so the output keeps its input's class (and adding that class to `#(carries)` if the policy allows it), or leave the field out of the source that carries `#(carries)`. To publish a de-identified value, derive a new field with a function that does the de-identifying. See [docs/extracts.md](docs/extracts.md) and [docs/classification.md](docs/classification.md#a-declared-class-below-its-inputs).
