---
section: operators
breaking: yes
situation: The first start on 0.33.0 of a server that holds package versions
before: a start on the same disk reads the compiled models it saved before, and compiles none
after: Malloy 0.0.443 cannot use what an earlier release saved, so the first start compiles every version that is not archived again, `packageLoad.workers` at a time (1 by default), before the server is ready. Until then `GET /health/readiness` answers 503 and `GET /health/liveness` answers 200. It compiles from each version's input contract, so a database that refuses connections does not stop it. In a test with 60 versions of made-up, medium-sized packages on 4 cores, the server was ready after about 225 seconds with 1 worker and about 100 with 4, where a usual start of 0.32 took about 8, and its memory peaked at about 2.5 GiB with 1 worker and 3.2 GiB with 4, where a usual start peaked at about 2.4. Once every version is compiled and saved, the earlier release's compiled models are deleted. Later starts compile nothing. They too are ready later than on 0.32: the row on a restart says by how much. On a store with very many versions this start also moves each contract to its new place, about half a minute for 20,000
action: raise the time your platform allows for a start before you upgrade, or it restarts the server again and again: on Kubernetes, `failureThreshold` times `periodSeconds` of the `startupProbe`. To shorten the first start, raise `packageLoad.workers` for it, up to the number of cores; with large packages, allow about 1,050 MiB of memory for each further worker
check: Count the versions that each server holds, and look at the start limit of your platform (`startupProbe` on Kubernetes).
rollback: The first start on 0.32.x compiles every version again too, before the server is ready, because 0.33.0 deleted what 0.32.x had saved. Keep the higher start limit until you are sure that you will not roll back.
---
