---
"@malloy-publisher/server": patch
---

Two source paths the 0.28.x patch rules kept after the server's reorganisation now name the files where they are

The generated block in [docs/annotation-reference.md](docs/annotation-reference.md) now names its registry at
`packages/server/src/service/core/annotations/annotation_reader.ts`, and the error-mapping golden names
`AuthorizeGrammarError` by `service/governance/authorize_grammar.ts`. No response, message or annotation changes;
a tool that matched the old marker text in the doc matches the new one (#2849).
