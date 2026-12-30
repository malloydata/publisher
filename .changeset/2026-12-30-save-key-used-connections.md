---
"@malloy-publisher/server": patch
---

A connection added to an environment after a version loaded no longer leaves the version's stored tables unread

The key of a model file's saved compile held the name of every connection of its environment. Adding or removing a connection, even one that no file of the package names, moved every key, and a version loaded before the change could never again save the models over its stored tables: its queries were answered live, or refused where the source refuses, through later builds and restarts. The key now holds no list of connection names: a connection that a file uses is named in its text, and its dialect and the schemas read on it are in the key already.

Upgrade cost: every key changes once, so the first start after the upgrade compiles every published version again before the server is ready, and the first bind of each version writes the models over its stored tables again. Nothing is rebuilt in a database.

When a model file's key still does not match the one its save was made under, the warning now says that a later bind does not repair it, and names the model file (`modelPath`).
