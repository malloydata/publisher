---
date: 2026-12-21
decision: A release goes past its gates (`skip_gates`) only on the maintainer's explicit yes for that one release, and the failing tests are fixed right after it. The aim is that each release passes more of its tests than the last. Kyle, when allowing it for 0.28.6: "Lets just try to get more of the releases tests pass each deployment we ship".
why: A bypass that becomes routine makes a failing gate normal.
reopen: The gates pass on every candidate for several releases, or a release needs a bypass while the maintainer cannot be reached.
---
