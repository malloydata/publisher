---
"@malloy-publisher/server": patch
---

get_context serves every field it picked, and keeps the sentence that defines a field

With no chat model configured, a measure target now returns its top three search matches, up from
two. A warning names each target whose matches were cut, with how many. With a chat model, every source now
carries every field its call picked: the limits of two fields a target on every source but the
first, and eight fields a target in all, are gone, so the fields served no longer depend on which
order the model put the sources in. Without a chat model, a doc's first sentence is always searched,
even when it says "only" or "must". The full retrieval trace gains `indexed`: the text each offered
field was searched by, and the doc sentences filed as rules. The model GET leaves out `modelDef`
when the server cannot write it as JSON, instead of answering 500. See docs/configuration.md, "Rerank", "Format" and "Trace".
