---
section: operators
breaking: no
situation: When a package's search index is made
before: after a restart, and after a new version, every search answered `indexing` until a build had run, also when nothing had changed. A search or a read of `GET …/packages/{pkg}/embedding-index` started a build that was due
after: a load makes the index from stored rows before the package serves, so the first search has the full answer when nothing is missing. An `#(index)` dimension whose last read failed does not hold that up: the index serves without its values and the read is tried again. A search answers `indexing`, and the status read too, from the moment that a credential file moves the embedding address until the vectors are made there; before, it ranked with vectors of both. A search or a status read starts nothing. The server looks once a minute for a build that is due
action: none. A host that sends searches to a server only once its index is complete waits for `ready` (or `lexical`) on `GET …/packages/{pkg}/embedding-index`, and no longer has to send a search first
---
