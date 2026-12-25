---
date: 2026-12-25
decision: A public pull request for a security fix says what changes, but not that it is a security fix or how the problem could be used. The failing test and its results go in the private advisory, where the reviewers can see them. If the maintainer decides to publish the advisory after the release, they become public with it. Because the code itself is public, such a fix merges shortly before its release. The rule is in [Build](../../release-process.md#2-build-the-release-branch). Kyle answered "yes" to "shall I add the rule to #3202 that public pull requests for security fixes stay neutral, with the failing test kept in the private advisory?". That it also covers the pull request's commits, changeset and comments is the agents' reading. This is an exception to [red first](../decisions/2026-12-20-red-first-for-fix-prs-the.md) in where the evidence is kept, not in whether it is needed.
why: A failing test in a public pull request shows how to use the problem before users can install the fix.
reopen: A security fix merges without its test having been seen to fail, or the time between its merge and its release grows to more than a few days.
---
