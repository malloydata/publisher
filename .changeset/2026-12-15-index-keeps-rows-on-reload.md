---
"@malloy-publisher/server": patch
---

A reload no longer throws away a package's stored search index

When a package was replaced while its `get_context` index was building (a watch-mode recompile, or
`?reload=true`, during a build), the replaced build deleted every stored row for the package name:
the doc parts, the generated questions and the embeddings. The replacement shares that name, so its
build made them all again, paying for every chat and embedding call, and the regenerated questions
moved search results for fields nobody edited. Now the rows are deleted only when no package of that
name is served any more (a versioned package counts while it has a latest version, loaded or not),
and a build that stops early deletes nothing it stored: no embedding, no generated question or doc
part, and no stored warehouse value.
