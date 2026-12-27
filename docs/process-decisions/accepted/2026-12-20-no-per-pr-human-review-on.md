---
date: 2026-12-20
decision: No per-PR human review on a release branch, security paths included. Instead: CodeQL and Trivy on every push to `release/**`, green at the tip before landing; a required agent security review, by marker, on any PR touching `SECURITY_PATHS`; and the surface report's security-path section, first and PR by PR, read at the release review.
why: A per-PR human gate on security paths would keep the bottleneck for the PRs that touch the most-reviewed code anyway; the release review still reads every such change.
reopen: A security-relevant defect merges to a release branch past the agent security review and is found only at the release review or later.
---
