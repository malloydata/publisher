---
section: operators
breaking: yes
situation: A published version on a server with `refuseOnDrift` off, whose upstream table changed
before: the version compiles against the live table on each load, so it adopts the change
after: the version compiles from its input contract; the setting only stops refusals, and the drift is still reported
action: publish a new version to use a new or retyped column
check: Look for `PUBLISHER_REFUSE_ON_DRIFT=false`, `--no-refuse-on-drift` or `refuseOnDrift: false`.
---
