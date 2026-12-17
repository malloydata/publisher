---
"@malloy-publisher/server": minor
---

get_context indexes each field by one keyphrase, matching the hosted index, and its engine is named per-source

**[change] A field is embedded by one keyphrase.** If its doc is at most 8 words (12 for a view), the doc is the keyphrase. Otherwise the chat model writes one, with the hosted index's prompt, from the field's name, kind, type, doc and code and the names of its source's other fields. A field reached through a join takes the keyphrase of the field it reaches. A written keyphrase is stored by the hash of what the model was shown, in the new `field_keyphrases` table, so it is reused until those inputs change, and putting an edit back finds the earlier one. With no LLM, or when its calls fail, a field's keyphrase is its doc, or its name in words. Keyphrase calls count against `retrieval.llm.maxCallsPerSync`, one per field that needs one, so a large package may take more than one build to get all of them.

**[change] A source is not embedded.** A `source` target ranks a source by the best keyphrase among its fields, and by keyword over the source's name, one-line summary and doc.

**[change] Keywords are scored by part.** A field scores by its name (weight 1.0, and again at 0.4) and its doc (0.2). A source scores by its name (1.0), one-line summary (0.4) and doc (0.2). The source summary is no longer added to every field's search text, so editing one field's doc no longer changes how its neighbours are found.

**[change] Generated questions, the doc split and doc value lists are gone.** The index no longer writes three questions per field, no longer splits a long doc into parts, and no longer reads a value list from a doc ("one of DTC, B2B, Amazon") into the value index. A doc's words are still searched by keyword, so a value a doc lists is still found that way. The index build's report has `keyphrases` in place of `questions` and `docParts`, and its value report has no `valuesFromDocs`.

**[change] The engine is named per-source.** `retrieval.fcj` in `publisher.json` is now `retrieval.perSource`, and the trace's and index status's `engine` is `"per-source"`.

**[change] A judge reply may name a field.** A pick call's reply may give a field by the name its line shows as well as by its number. A field picked for a target it was not offered under is dropped and the rest of the reply is kept, so a model that answers one target with another target's fields no longer fails the call and leaves its source unranked with a warning. A field the call was not shown still fails the reply, which is asked again once.

**What to do.**

- Rename `retrieval.fcj` to `retrieval.perSource` in `publisher.json`. The old name still loads, read as `perSource`, with a warning.
- Remove `retrieval.perSource.questions`, `retrieval.perSource.docParts`, `retrieval.prompts.questions` and `retrieval.prompts.docParts`. Each still loads, with a warning that it does nothing.
- A client that reads `engine: "fcj"` from a trace or the index status reads `"per-source"`.
- To have a value found as a stored value, tag its dimension `#(index)` rather than listing it in the doc.
