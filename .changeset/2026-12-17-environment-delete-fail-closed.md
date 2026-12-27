---
"@malloy-publisher/server": minor
---

BREAKING: an environment delete reclaims every package's tables first, answers 404 from its start, and fails closed

**[breaking] `DELETE /api/v0/environments/{env}` leaves nothing the environment owns (SD-F7).** In 0.26.x it removed the environment's rows and directory and nothing else: its packages' warehouse tables stayed with no record naming them, and a build running in it was not stopped. Now every package is deleted as `DELETE …/packages/{pkg}` deletes it since this release: its builds stopped and settled, and the tables its auto-runs built dropped before anything of it is removed (a host's tables are left). Then the environment's rows and directory go.

**Lookups answer 404 from the delete's start**, so no request, build or write reaches an environment while its packages are reclaimed. Before, it was found until the delete finished. A package write (a publish, an add or an update) that found the environment just before the delete started either finishes before the delete lists the packages to remove, which then removes its package too, or is refused with 404 under its package's or version's lock; none lands after.

**The delete fails closed.** A package that cannot be reclaimed (a build still running, a table that cannot be dropped or whose ownership cannot be read) answers 503 `DELETE_INCOMPLETE`. The packages deleted before it stay deleted; the environment is served again with the rest, and deleting it again finishes it.

**Who is affected:** clients and orchestrators that delete environments, which now wait for the drops and can answer 503 `DELETE_INCOMPLETE` (retryable). See [docs/upgrading-to-0.27.md](../docs/upgrading-to-0.27.md#2-api-clients-and-hosts).
