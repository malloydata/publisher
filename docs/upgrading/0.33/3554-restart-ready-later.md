---
section: operators
breaking: no
situation: A restart of a server whose compiled models are all saved
before: the server was ready first and made each package's search index afterwards. Until an index was made, a search of that package answered `indexing`
after: the server makes the search index of every package, one after the other, before it is ready, so it is ready later: by about 0.2 seconds for each medium-sized package. In a test with 60 of them it was ready after 18.6 seconds, where 0.32.9 took 7.7, and every package had answered a first query after 21.7 seconds, where it was 19.3. From ready on, a search has the full answer if nothing is missing from the index. The first start on 0.33.0 and a start on an empty disk are ready later in the same way, but with an embedding provider a search then answers `indexing` until the texts are embedded. On an empty disk, with the same 60 packages and 4 workers, the server was ready after 112 seconds, where 0.32.9 took 98, and its memory peaked at about 3.4 GiB, where it was about 3.2
action: if a server holds many packages, raise the time your platform allows for a start (on Kubernetes, `failureThreshold` times `periodSeconds` of the `startupProbe`) before you upgrade, or it can be restarted again and again
check: Count the packages that each server holds, and compare 0.2 seconds for each medium-sized one, and more for large ones, with the time your platform allows for a start (on Kubernetes, `failureThreshold` times `periodSeconds` of the `startupProbe`).
---
