---
section: clients
breaking: yes
situation: A client that reads a package's `warnings` by `severity`, when the package's build plan could not be derived
before: the warning has `severity` `warn` and no `code`
after: it has `severity` `error` and the `code` `build-plan-unavailable`; the package still loads
action: do not treat this `error` as a package that failed to load; fix the file it names, or the one the server log names
---
