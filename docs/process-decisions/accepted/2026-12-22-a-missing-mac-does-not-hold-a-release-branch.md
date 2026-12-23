---
date: 2026-12-22
decision: A Mac job that GitHub never gave a machine no longer makes a release branch red. The branch watcher ignores a failed macOS and Windows roll-up when every job that did not pass is such a Mac job. Each job is judged by the last run in which it ran to a result, so a Mac test that ran and failed stays red until that same job runs and passes. Windows failures count as before. Merges are held while an answer is out of reach. This changes the branch watcher only, not the release gates or what a landing needs.
why: GitHub was short of Mac machines for hours on 2026-12-22, and release/0.30 held every merge with no Mac test having failed. Kyle, 2026-12-22, "bypass mac tests if there are slowing us down at all".
reopen: A macOS-only break is found at the release gates or later after merges the watcher let through without a Mac, or GitHub's Mac machines are no longer short.
---
