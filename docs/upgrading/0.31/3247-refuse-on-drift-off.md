---
section: operators
breaking: yes
situation: A server with `refuseOnDrift` off, and a source with an access rule (`#(authorize)` or `#(access_filter)`) whose input no longer matches its contract
before: the source answers, and the change is only reported
after: the source answers 409 `SOURCE_REFUSED`, under every `inputs.policy`. Other sources go on as before
action: restore the table, or publish a new version, before the upgrade
check: Look for `PUBLISHER_REFUSE_ON_DRIFT=false`, `--no-refuse-on-drift` or `refuseOnDrift: false`. On such a server, look at `inputFindings` in `/status` for inputs that a source with an access rule reads.
---
