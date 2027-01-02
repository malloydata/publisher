---
date: 2027-01-01
decision: When a piece of work finishes, the agent starts the work it unblocks without being asked, in the current release and in the next one whose brief is approved. Code that passed its independent review, and its security review where one is needed, is enough to build on. Merging, publishing and everything on the asked list keep their rules. The maintainer on 2027-01-01: "I'd expect you understand the dependencies between work and when a piece of work unblocks other work -- the other work is started automatically -- without prompting."
why: Ready work sat idle until the maintainer asked whether anything could start. The dependencies are written in the plans, so the agent can see for itself what has become ready.
reopen: Work started early is often thrown away or rebuilt because what it was built on changed, or it slows the release that is closest to shipping.
---
