---
section: clients
breaking: yes
situation: A host or client that reads `buildPlan.refusedSources` of a published version for the reason `container_not_found` or `cross_connection_location`
before: the version's build plan lists the source under `refusedSources` with that reason
after: the source is in the build plan's `sources`; the publish answers a `*-not-built` warning with that `reason`, and a run that builds the source fails
action: read the publish's warnings, or the run's failure, for these two reasons
---
