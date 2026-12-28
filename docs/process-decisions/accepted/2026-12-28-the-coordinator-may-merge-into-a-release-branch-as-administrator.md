---
date: 2026-12-28
decision: The coordinating agent may merge a pull request into a release branch with administrator rights, past `merge-when-green.mjs`, without asking each time, when it judges that this is right and speeds up development. It covers `release/**` only, never `main`, a landing, publishing, `skip_gates`, repository settings or a colleague's pull request. It skips waiting, not the reviews or the checks, and each use is recorded. `merge-when-green.mjs` stays the normal way. The conditions are in [release-process.md](../../release-process.md#merging-into-a-release-branch-with-administrator-rights). The maintainer, asked about three reviewed pull requests that waited only for Mac jobs, said "you can merge in [the] branch with administrator rights when you think you should and it will speed up development".
why: Asking for each such merge held up reviewed work, and a merge into a release branch reaches nobody until its landing, which keeps its own approval.
reopen: A merge made this way turns the branch red, hides a failure, or lands a head that was not reviewed.
---
