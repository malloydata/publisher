---
"@malloy-publisher/server": patch
---

get_context says what it left out, and keeps the sentence that defines a field

With no chat model configured, a measure target now returns its top three search matches, up from
two. A warning names each target whose matches were cut, with how many. When the field limits drop
a field the model picked, a warning counts the dropped fields and names their source and target. The
source that keeps every field it picked is now the one with fields for the most targets (then the
most fields picked), not whichever card is served first, and its fields count first against each
target's limit. Without a chat model, a doc's first sentence is always searched,
even when it says "only" or "must". The full retrieval trace gains `indexed`: the text each offered
field was searched by, and the doc sentences filed as rules. The model GET leaves out `modelDef`
when the server cannot write it as JSON, instead of answering 500. See docs/configuration.md, "Rerank", "Format" and "Trace".
