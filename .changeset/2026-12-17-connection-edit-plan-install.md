---
"@malloy-publisher/server": minor
---

BREAKING: a build plan re-derived after a connection edit is installed under its package's lock, and only if no later edit landed

**[fix] A connection edit's plan refresh no longer lands mid-load or out of date.** A connection edit marks every loaded package's build plan that builds on a changed connection stale and re-derives it in the background. The re-derived plan used to be installed the moment it was derived, even while a load, publish or bind of the package was reading the plan under the package's lock, and a plan derived before a second quick edit was installed and stayed in force until the next refresh replaced it. The plan is still derived with no lock held, but it is now installed under the package's lock, after any load, publish or bind in progress, and only if no later connection edit landed while it was derived; the later edit's refresh installs instead. Until then the plan stays stale, so `GET …/build-plan` and run creation wait for it as they already did, answering 503 with `Retry-After` past the wait's cap. **Who is affected:** deployments that edit connections while packages load or publish. **What to do:** nothing; a plan read right after a connection edit may wait out a package load in progress. See [docs/upgrading-to-0.27.md](docs/upgrading-to-0.27.md#3-operators).
