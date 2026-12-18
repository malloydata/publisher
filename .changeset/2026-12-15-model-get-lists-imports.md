---
"@malloy-publisher/server": patch
---

The model GET fills in `imports`, the files a model imports

`GET …/models/{path}` now returns `imports`: the package-relative paths of the files the model
imports directly, in import order, each once. The spec already declared the field and the SDK already
reads it, falling back to `modelDef`, but the server did not send it. A package that curates discovery
still lists a hidden file here, by its path; reading that file is still refused. A later release
removes `modelDef` from this response.
