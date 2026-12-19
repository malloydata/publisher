---
"@malloy-publisher/server": patch
---

Retrieval keys from a file that is read again when it changes


**[new] `retrieval.embedding.credentialFile` and `retrieval.llm.credentialFile`** (`PUBLISHER_RETRIEVAL_EMBEDDING_CREDENTIAL_FILE`, `PUBLISHER_RETRIEVAL_LLM_CREDENTIAL_FILE`, and the matching `--retrieval-…-credential-file` flags) name a JSON file that holds the embedding or chat model's key: `{ "baseUrl": "…", "apiKey": "…", "headers": { … } }`. Before, a key was read from a variable once, at startup, so a server that started before its key existed, or whose key rotated, could not be given one without a restart. Now:

- At each embedding or chat call, Publisher checks the file's modification time, size and inode, and reads it again when one changed. A new key reaches the next call. It never embeds anything again: stored vectors are keyed by their text and model, not the key.
- The file's `apiKey` and `baseUrl` win over the configured ones. Its `headers` (printable ASCII values) are sent on every request, for a gateway that needs them; one the client already sends, such as `Authorization`, is never replaced. The key, and every header value of 8 characters or more, is masked in errors and logs.
- `"apiKey": null` with a `reason` means no key for now: a `get_context` search answers `retrieval: "lexical"` with `retrieval_reason: "credential-withheld"`, and the file's `reason` in `warnings`. A file that is missing or unreadable, or holds no key and no `reason`, answers `retrieval: "error"` with `retrieval_reason: "no-credential"`. With the LLM file holding no key, including when the key leaves it during the search, the search is answered without the judge.
- A key the provider refuses (401 or 403) is a provider error, as with a key from a variable: `retrieval: "error"`, `retrieval_reason: "provider-error"`, and the error names the credential file rather than the key variable. To take a key away, write `"apiKey": null` with a `reason` before the key stops working.
- A package whose index was built with no key is built again once the file holds one, at the package's next `get_context` search or `embedding-index` read. That includes a key that arrives while a build is running. It keeps answering lexically, with `retrieval_reason: "vectors-rebuilding"` and `retrieval_progress`, until the vectors are built. If that build fails, the old index keeps answering (`retrieval_reason: "vectors-rebuild-failed"`) and the build is tried again after a cool-down.
- A key that leaves the file is never a provider failure: no cool-down starts, and its return starts the rebuild. An index that has vectors is never rebuilt while the embedding file holds no key, so its vectors answer as soon as the key is back. A rebuild while the LLM file holds no key keeps the stored questions and doc parts.
- `GET …/packages/{pkg}/embedding-index` says what a search would do: `lexical` with `reason: "credential-withheld"` while the file withholds the key, `error` while it is missing, `indexing` while the vectors are built, and `lexical` with `reason: "cooldown"` and `lastError.retryAt` while a failed build waits to be tried again.

Unset, nothing changes. See "Credentials from a file" in [configuration.md](docs/configuration.md).

**[new] Every ranked `get_context` answer says which models made it.** `retrieval_model` is the embedding model and its width (`text-embedding-3-small@512`). `judge_model` is the judge's `provider/model` when a judge is on for the search, `off` when none is, or `failed` when every ranking call failed and the answer is in search's order; it is decided when the search runs, so every page of one search says the same. An answer while the index builds carries `retrieval_progress: { embedded, total }` again, counting vector rows, so a caller can wait while it rises.

**Who is affected:** operators who run Publisher where the retrieval key arrives after startup or rotates, and eval harnesses that compare runs. **What to do:** nothing, unless you want the file; existing variables keep working.
