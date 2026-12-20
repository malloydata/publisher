---
"@malloy-publisher/server": minor
---

get_context indexes each field by one keyphrase, and its engine is named per-source

**[change] A field is embedded by one keyphrase.** If its doc is at most 8 words (12 for a view), the doc is the keyphrase. Otherwise the chat model writes one, with a fixed prompt, from the field's name, kind, type, doc and code, the file that defines its source and the names of its source's other fields. A written keyphrase is stored by the hash of what the model was shown about the field itself, in the new `field_keyphrases` table, so it is reused until those inputs change, putting an edit back finds the earlier one, and adding or renaming a field sends nothing for the others. Without a model keyphrase (no LLM, `perSource.keyphrases: false`, no embedding provider, a local Ollama model, a failed call, a spent call budget), a field is searched by its doc's first sentence, or its name in words. Keyphrase calls count against `retrieval.llm.maxCallsPerSync`, one per field that needs one; a build that runs out serves the rest by their doc, and a `get_context` call an hour or more later starts the build that writes more.

**[change] What goes to the chat provider at index time.** A field's code and the file that defines its source now go to the chat provider, beside its doc and its source's field names; the source summaries step sends no code. `retrieval.perSource.keyphrases: false` keeps all of it off the provider, and a package that set `questions` and `docParts` both `false` reads as that.

**[change] A source is not embedded.** A `source` target ranks a source by the best keyphrase among its fields, and by keyword over the source's name, one-line summary and doc.

**[change] Keywords are scored by part.** A field scores by its name (weight 1.4) and its doc (0.2). A source scores by its name (1.0), one-line summary (0.4) and doc (0.2). The source summary is no longer added to every field's search text, so editing one field's doc no longer changes how its neighbours are found.

**[change] Generated questions, the doc split and doc value lists are gone.** The index no longer writes three questions per field, no longer splits a long doc into parts, and no longer reads a value list from a doc ("one of DTC, B2B, Amazon") into the value index. A value target can still find such a field by a word of its doc, by keyword only: no value is matched or confirmed, and a word the keyword index splits differently (`B2B`) is not found. Tag the dimension `#(index)` to have its values stored. The index build's report has `keyphrases` in place of `questions` and `docParts`, its value report has no `valuesFromDocs`, and the index status's `totalEntities` counts fields only.

**[change] The engine is named per-source.** `retrieval.fcj` in `publisher.json` is now `retrieval.perSource`, and the trace's and index status's `engine` is `"per-source"`.

**[change] A judge reply may name a field.** A pick call's reply may give a field by the name its line shows as well as by its number. A field picked for a target it was not offered under is dropped and the rest of the reply is kept, so a model that answers one target with another target's fields no longer fails the call and leaves its source unranked with a warning. A field the call was not shown still fails the reply, which is asked again once.

**What to do.** See [docs/upgrading-to-0.29.md](../docs/upgrading-to-0.29.md), sections 1 and 2:

- Rename `retrieval.fcj` to `retrieval.perSource` in `publisher.json`. The old name still loads, read as `perSource`, with a warning.
- Remove `retrieval.perSource.questions`, `retrieval.perSource.docParts`, `retrieval.prompts.questions` and `retrieval.prompts.docParts`. Each still loads, with a warning. To keep a package's content off the chat provider at index time, set `retrieval.perSource.keyphrases: false`.
- A client that reads `engine: "fcj"`, or the `fcj` object of the index status or the full trace, reads `"per-source"` and `perSource`.
- To have a value found as a stored value, tag its dimension `#(index)` rather than listing it in the doc.
