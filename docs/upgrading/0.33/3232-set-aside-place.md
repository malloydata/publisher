---
section: operators
breaking: no
situation: A deployment with `store.onUnusable: recreate` whose store is set aside
before: `publisher.db`, its `.wal` and the entries of `publisher_data/` all go to `<root>/.unusable/<time>/`, copied when `publisher_data/` is on another disk
after: `publisher.db` and its `.wal` go to `.unusable/<time>/` in the store's directory, and the entries of `publisher_data/` to `publisher_data/.unusable/<time>/`; nothing is copied from one disk to another, and `--initialize-storage` leaves both folders alone. `--initialize-storage` now empties `publisher_data/` entry by entry: when `publisher_data/` is a link, it empties the link's target, where it removed the link and left the target
action: look for the package copies of a store set aside under `publisher_data/.unusable/`, and include that path in whatever deletes or collects a set-aside
---
