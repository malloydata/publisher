---
date: 2026-12-23
decision: When the design of a breaking change is finished, its exact old and new form goes to the known consumer before the code is written. The consumer searches its code and answers within one working day. With no answer the release can still ship, and the consumer does not move to that version until it has answered. The rule is in [consumer-contract.md](../../consumer-contract.md#a-breaking-change-goes-to-the-consumer-before-the-code). Agreed by the maintainer on 2026-12-23 and relayed by the consumer's agent.
why: A reader of the old form that is found after the code is written costs a change to the design, or holds the consumer's upgrade.
reopen: Answers often take longer than a working day, or a break reaches the consumer that its search had not found.
---
