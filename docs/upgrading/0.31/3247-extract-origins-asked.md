---
section: operators
breaking: no
situation: You run published versions that declare extracts, and rely on a start to find that an extract's origin has changed
before: each load of a version described its extracts at their origins in the background, once it served
after: a start asks no origin. A query of the version starts the check beside itself, once after a load or an edit of a connection and then once each `inputs.checkIntervalSeconds`. On Snowflake and Databricks, where that can start a warehouse, only a reload, `POST …/checks` or a build asks
action: nothing. To know it at once, reload the version or send `POST …/checks`
---
