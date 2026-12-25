---
date: 2026-12-25
decision: A fault found during a release and not fixed in it gets a GitHub issue the same day, with the versions affected, what a user sees, a workaround if there is one, and the milestone of the release that will fix it. One that can give wrong data is also listed under "Known problems" in the upgrade guide. A security fault goes only into a private draft security advisory, and nothing public describes it until the maintainer publishes the advisory. The request for the landing approval lists them all, and a release is not published while one has no record. The rule is in [Build](../../release-process.md#2-build-the-release-branch). Kyle asked "how will we record existing issues that we run into during a release but will not fix immediately?", and answered "yes" when asked whether to use these rules from now on.
why: Older faults no longer hold a release, so without a record made the same day they would be forgotten, and users would not hear about them.
reopen: A release ships with a known fault that has no record, or the issues pile up and no release takes them.
---
