---
section: clients
breaking: yes
situation: A host or client that reads `buildPlan.refusedSources` of a published version for the reason `container_not_found` or `cross_connection_location`, or the 409 `SOURCE_REFUSED` of an extract that reads such a source
before: the version's build plan lists the source under `refusedSources` with that reason, and the extract's 409 has the finding `extract-upstream-refused` with `retry` `none`
after: the source is in the build plan's `sources`; the publish answers a `*-not-built` warning with that `reason`, and a run that builds the source fails; the extract's 409 has the finding `load-table-unbuilt` with `retry` `same_target`
action: read the publish's warnings, or the run's failure, for these two reasons; a retry of the extract's query answers only once the schema or dataset is fixed and a run has built the extract
---
