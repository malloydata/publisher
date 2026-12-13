---
"@malloy-publisher/server": patch
---

Binding a manifest to a package whose stored sources are queries over queries no longer takes minutes of the main thread

After a build, and whenever a manifest is bound, Publisher records what each source's row scope and gates read. That walk looked up a source's query at every column it resolved, and wrote the query's whole definition as JSON for each lookup. A query-shaped source over another carries its upstream's definition, so for a package of such sources one bind wrote hundreds of megabytes of text millions of times: `malloy-pub materialize --wait` ended "built but not served: the manifest load did not finish within 600s", and a server restarted with that manifest stored did not become ready.

A query's key is now taken once per query object, as a digest of its JSON. Measured on a package of 15 models and 32 `#(materialize)` sources: the manifest load takes 25 s where it took 436 s under Node; under Bun, 31 s where it did not finish in 600 s, with the process peaking at 4.9 GiB where it peaked at 7.4 GiB.
