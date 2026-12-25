---
date: 2026-12-24
decision: Before an agent writes a patch plan for an issue, it answers four questions with evidence. Does it really happen, who does it hurt, what is the case against fixing it, and is the fix safe on the versions we still support. An issue the agent judges not worth fixing is recommended for closing or holding, and a person decides. The questions are in step 5 of the [`patch-triage` skill](../../../.claude/skills/patch-triage/SKILL.md). Kyle, asked "Shall I add these four questions to Publisher's triage instructions?": "yes". The author chose the details of how the answers are recorded and routed, such as one comment on the issue and what counts as evidence.
why: An issue that reproduces is not always worth fixing, and a fix can cost its users more than the fault does.
reopen: The answers hold up fixes that turn out to be needed, or are filled in without changing where any issue goes.
---
