---
section: clients
breaking: yes
situation: A published version that a start, a reload or a later load refuses for what its `publisher.json` says, such as an unknown key under `materialization`
before: every request for the version answers 503 `UNAVAILABLE` with "The server's log says why", and `loadErrors` in `GET /api/v0/status` says the same
after: it answers 400 with what is wrong in `publisher.json`, and `loadErrors` gives that text, with its code where it has one. A publish of the same package answers as before: 400 for a mistake in `materialization` or a `freshness` at the root, else 424. A file that cannot be read, `publisher.json` or a prompt file that it names, still answers 503 and says to reload the package
action: a client that waited on the 503 and tried again stops at the 400. Trying again does not cure it: correct `publisher.json`, and publish that as a new version. Where the message says that the setting needs an LLM, configuring one on the server and restarting it is the other way
---
