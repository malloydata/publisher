---
"@malloy-publisher/server": minor
---

A publisher.db from 0.0.195 or earlier is refused instead of reset

**[breaking] A `publisher.db` written before projects became environments (0.0.195 or earlier) is refused at boot with `PUBLISHER_STORE_TOO_OLD`, and left as it was.** Until now a boot without `--initialize-storage` dropped its tables, logging one warning: the projects, packages and connections created through the API were gone, readiness reached `200`, and no backup was made. Such a store now stops startup with `PUBLISHER_INIT_FAILED`, as a store from a newer release does. **What to do:** to keep running on that store, stay on 0.0.195. To move to this release, start once with `--initialize-storage`: the store is rebuilt from the config, and what was created through the API in the old store is not carried over. A store from 0.0.196 or later is not affected. See [docs/migrations.md](docs/migrations.md#what-a-boot-does).
