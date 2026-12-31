---
section: operators
breaking: yes
situation: A scheduled package whose only file with a stored table cannot be used
before: each scheduled run could end `MANIFEST_FILE_READY` with an empty manifest, and the tables built before were dropped
after: each ends `FAILED` and names the file, the tables built before stay in use, and the schedule's failure streak rises until the file is repaired. Where a table or a connection was away, each occurrence is tried once more
action: repair the file that the run's error names
---
