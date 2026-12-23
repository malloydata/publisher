---
section: operators
breaking: no
situation: The first refresh of an incremental table over `.sql()` or a raw SQL expression, or of one whose bound entry is not the build its boundary names
before: a delta
after: rebuilt in full once, which records the column types it read; after that, a delta unless an upstream column is retyped
action: none; the first refresh after the upgrade can take as long as a full build
---
