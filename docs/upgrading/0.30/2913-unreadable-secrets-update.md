---
section: clients
breaking: no
situation: An update of a connection or storage destination whose stored secrets the server cannot decrypt
before: 0.29.x cannot read encrypted secrets
after: the update answers 400 and names the secrets it left out, unless it sends each one, or `null` for one no longer needed; it can happen only with encrypted secrets, which 0.30.0 never writes
action: send every secret the answer names, or have the operator set the key they were encrypted with
---
