---
"@malloy-publisher/server": minor
---

BREAKING: a manifest bind loads the version and fetches the manifest before it takes the version's lock

**[breaking] `PUT …/versions/{v}/manifest` no longer holds the version's lock across a load, a compile or a manifest fetch.** It used to take the lock first and then, for a version not loaded, load and compile it and fetch the manifest under it, so every other change to that version (a delete, an archive, a run's commit, a `GET …/contract`) waited for all of that. Now the bind fetches the manifest it names and loads a cold version under that manifest first, holding no lock, and takes the lock only to re-check and install: it writes the row and serves the copy it loaded if the version is still the one it loaded. A bind beside a read that is already loading the version waits for that load, without the lock, and binds its copy. What changes for a caller: a version deleted and published again under its id while a bind loaded it is loaded again, under the lock, so that bind can compile once more than before; a bind and a load that needs the version's lock no longer wait on each other. Status codes and bodies are unchanged. A bind that names a `contractLocation` records it and loads under the lock, as before. **Who is affected:** hosts that bind manifests to versions not loaded on a worker. **What to do:** nothing.
