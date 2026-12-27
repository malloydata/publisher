---
date: 2026-12-22
decision: Merges into a release branch do not wait for GitHub's Mac machines. A Mac job that never got a machine does not hold the branch. A Mac test that ran and failed still does, and so does a Windows failure. The release gates and what a landing needs are unchanged.
why: GitHub was short of Mac machines for hours on 2026-12-22, and release/0.30 held every merge. Kyle, 2026-12-22, "bypass mac tests if there are slowing us down at all".
reopen: A macOS-only break is found at the release gates or later after merging without a Mac, or GitHub's Mac machines are no longer short.
---
