---
"@malloy-publisher/server": patch
---

The standalone materialization scheduler stops as soon as any shutdown begins

With `PUBLISHER_LOCAL_MATERIALIZATION_SCHEDULER` on, a stuck memory governor's exit stopped the scheduler before shutting down, but SIGTERM and a programmatic `shutdown()` did not: a schedule that came due during the drain could still start a build that the shutdown would then cut, which the recovery sweep settled at the next boot. Now every shutdown stops the scheduler before the drain begins, so no scheduled fire starts once the process is going away. A fire already running is unchanged.
