---
"@malloy-publisher/sdk": patch
"@malloy-publisher/app": patch
---

A private file's Model view works in a package you are editing

In a package you are editing (one with no published versions, in the environment the server watches with `--watch-env`), the Model view of a file that `index.malloy` does not export now lists its sources and runs their views and queries, as it does for a published file. A line above it says the file is private to the package and links to the published sources that people and agents outside it query through `index.malloy`. Before, the page showed only that line, although the Code view showed the file's text.

A published version, and a package the server does not watch, are unchanged: the file stays off the Console's Model view there. `get_context` and the other MCP tools still see only what `index.malloy` publishes. See [docs/console.md](docs/console.md).

`ExplorerPage` (the SDK's `Model` on a server whose model page is the Explorer) now honors `includeHiddenFilesAndSources`, which the model viewer already did.
