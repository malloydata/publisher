---
section: clients
breaking: yes
situation: A publish, an unarchive or `PUT …/latest` of a version whose `materialization.scope` differs from that of the package's `latest` version (with no `latest`, from that of an unarchived version)
before: 409 `PACKAGE_SCOPE_CONFLICT`, with `packageScope` and `requestedScope`
after: it succeeds, and each version keeps the scope it was published with. The reason and both fields are not sent any more
action: remove what handles this reason, and any delete and republish of the package that was there only to change `scope`. If a pipeline relied on the refusal, compare the scopes before the publish
---
