---
"@malloy-publisher/server": patch
---

A configured package whose first publish failed is published on the next start, once it is fixed

A local package in `publisher.config.json` whose first publish failed at startup, because its model did not compile, say, stayed missing after the model was fixed and the server restarted. The next start now publishes it, on a server an earlier release left in that state too. If the package is still broken, `/status` says why.

After an upgrade, a package can come back once: one still in `publisher.config.json` whose first publish failed on an earlier release, and that was then deleted, is published once more, because an earlier release did not record that delete. So is one that was deleted and then refused in a later publish. Delete it again and it stays deleted, or remove it from the config before you upgrade.
