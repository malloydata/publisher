---
date: 2026-12-24
decision: From 0.31.0, three changes to testing. A major engine upgrade merges only after a few thousand generated queries are compared on the old and the new version. Load tests run on the release image, or its exact runtime version, and the first full one is halfway through the minor. Every heavy test job has an owner, a time limit and a priority. The rules are in [release-process.md](../../release-process.md#2-build-the-release-branch), section 2 and [Heavy test jobs](../../release-process.md#heavy-test-jobs). Kyle, asked whether to write these three changes into the release process, to apply from 0.31.0: "yes".
why: In 0.30.0, differences between engine versions and load results came late, when each one held the release, and heavy jobs competed for the same machines.
reopen: The comparison and the halfway load test find nothing in two minors in a row, or time limits keep stopping jobs that were about to finish.
---
