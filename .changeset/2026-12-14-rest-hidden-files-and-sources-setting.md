---
"@malloy-publisher/server": minor
---

The REST API accepts `includeHiddenFilesAndSources=true` only with `rest.includeHiddenFilesAndSources` on

**[breaking] `includeHiddenFilesAndSources=true` on the REST API answers `400` unless the server runs with the new `rest.includeHiddenFilesAndSources` setting** (`PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true`, `--rest-include-hidden-files-and-sources`, default off). Until now any caller could add the flag to `GET …/models`, `GET …/models/{path}`, `GET …/entities` or `POST …/models/{path}/query` and list, read and query what a package's `index.malloy` hides, while MCP's `execute_query` already kept the same argument behind `mcp.includeHiddenFilesAndSources`. Off, a request that sends `true` is refused with a message naming the setting, rather than being answered from the surface as if the flag were not there; `false` or no value is answered as before. `/status` reports the setting as `includeHiddenFilesAndSources`, and the Console offers a hidden file's Code view, in the environment the server watches, only when it is on.

**Who is affected:** a host or tool that reads a package's hidden files over REST, such as an editor's Code view or an indexer reading `…/entities`. **What to do:** run its servers with `PUBLISHER_REST_INCLUDE_HIDDEN_FILES_AND_SOURCES=true`, and keep the gateway in front passing the flag only for the callers allowed to send it. See [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md) and [docs/discovery-and-access.md](https://github.com/malloydata/publisher/blob/main/docs/discovery-and-access.md).
