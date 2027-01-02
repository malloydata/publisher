---
section: operators
breaking: no
situation: A restart of a server whose compiled models are all saved
before: the server was ready first and made each package's search index afterwards. Until an index was made, a search of that package answered `indexing`
after: the server makes the search index of every package, one after the other, before it is ready, so it is ready later: by about 0.2 seconds for each package. In a test with 60 medium-sized packages it was ready after 18.6 seconds, where 0.32.9 took 7.7. Every package had answered a first query after 21.7 seconds, where it was 19.3. From ready on a search has the full answer, where nothing is missing from the index. The same holds for the first start on 0.33.0 and for a start on an empty disk, where the indexes are made after the last compile. In a test on an empty disk with the same 60 packages and 4 workers, the server was ready after 112 seconds, where 0.32.9 took 98, and its memory peaked at about 3.4 GiB, where it was about 3.2
action: if a server holds many packages and a start-up or readiness probe has a tight limit, raise the limit before you upgrade
check: Count the packages that each server holds, and compare 0.2 seconds for each with the limits of your start-up and readiness probes.
---
