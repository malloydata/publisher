---
date: 2026-12-22
decision: A patch gets a single approval, when it lands on `main`, with the flagged changes, security fixes included, listed at the top of the request. The separate maintainer read before publishing is dropped, which replaces the recorded read in [One batch rule](../decisions/2026-12-20-one-batch-rule-a-human-reads.md). Security fixes still need their code review and separate security review before they merge. If any code changes after the approval, it is asked again. Publishing goes ahead once the release gates pass on the landing commit. The rule is in [The patch flow](../../release-process.md#the-patch-flow). Asked whether to make it one approval at the landing, Kyle: "yes".
why: The read before publishing covered the same commits as the landing approval, so it held a finished patch without a new check.
reopen: A patch ships a flagged change that its approval request did not list, or a commit that changed after the approval.
---
