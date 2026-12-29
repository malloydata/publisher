---
section: clients
breaking: no
situation: (0.30.1) A manifest bind that sends `contractHash`
before: 400 `INVALID_REQUEST`, an unknown field
after: accepted and not checked, as on a publish and a reload. With a `contractLocation` that is an `https://` link this release does not read, the request names no contract, and a warning is logged
action: none; do not rely on the hash being checked
---
