---
"@malloy-publisher/server": minor
---

A standalone run a crash or a shutdown interrupted resumes when its package next loads

**Standalone servers:** a run interrupted by a crash, a `SIGKILL` or a shutdown (`RUN_INTERRUPTED`) is resumed once, when its package next loads, after its repair. The resume is a new run (`metadata.resumeOf`; the interrupted run gets `metadata.resumedBy`). It keeps each table the interrupted run had already swapped into place, marked `reused: "resumed"`, builds the rest, and commits, so the package's tables come back as one build without rebuilding what was done. A run resumes at most once: a resume interrupted in turn records `RUN_INTERRUPTED_REPEATEDLY`, not retryable. A host-instructed run is never resumed; the host re-sends it. A run the scheduler fired resumes as a scheduled run, and a fire that meets it is held behind it. Until a resume settles it holds the package's run slot, so a build requested meanwhile answers 409 naming it, as for any run. Set `materialization.resumeOnBoot` to `false` to keep the earlier behaviour.
