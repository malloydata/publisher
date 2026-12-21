---
"@malloy-publisher/sdk": patch
"@malloy-publisher/app": patch
---

A given's helper text is its `#(doc)` note

A given is now described the way every other object is: a `#(doc)` note above the declaration is the helper text the Console's given control, the report builder's preview and the model viewer show.

```malloy
#(doc) Region to focus on. Leave empty for all regions
given: REGION :: filter<string> is f''
```

The two older spellings are still read, in this order after `#(doc)`: the `# description="…"` tag, which the API returns as `Given.description`, and the deprecated `#(description="…")`, which warns `malformed-route` on every compile. Before this release the Console showed `# description="…"` ahead of a `#(doc)` note, and also showed the inner text of any other `#(…)` note on a given, such as `secure` for `#(secure)`; it now shows only the description. See [docs/givens.md](docs/givens.md#annotations).
