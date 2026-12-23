---
"@malloy-publisher/server": minor
---

publisher.db: connections and storage destinations are read from their settings and secrets

A stored connection or storage destination is now read from its `settings` column and the
`secrets` row its `secret_ref` names, the split that migration `0028_settings_and_secrets` started
(step 2 of 3). Its `config` column is still written whole and no longer read, so a server rolled
back to 0.29.x, which reads `config`, loses nothing.

What to do:

- **Clients and hosts:** a connection's `resource` is `readOnly`. Stop sending one that you expect
  to read back: the server derives it from the connection's name, and no longer stores a
  `resource` or `withheldFields` a request sent.
- **Operators:** nothing for a healthy store. At the first open, a row stored before 0.26.2, which
  has no settings yet, has them written from its `config`, and the server logs how many it split.
  A row whose secret is missing, or whose `config` is not a JSON object, is refused when read: its
  environment does not load, with a `loadErrors` entry naming the row and no value. Send the
  environment again with that connection's secret to repair it.
- **Secrets no key opens** are kept until each is replaced: an update to such a connection or storage
  destination must send every one (`null` for one no longer needed), and answers 400 naming the
  fields it left out otherwise.

The next minor, 0.31.0, stops writing secret values into `config` (step 3). See #2842.
