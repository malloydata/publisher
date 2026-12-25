---
section: clients
breaking: yes
situation: (0.30.1) A publish, manifest bind or reload that names a `contractLocation` this server cannot use
before: 400, with `reason` `CONTRACT_UNREADABLE` or `CONTRACT_LOCATION_NOT_ALLOWED`; an `https://` link other than a plain Azure blob URL is a 400 `INVALID_REQUEST` on a bind
after: 424, with the same two reasons; the link is `CONTRACT_LOCATION_NOT_ALLOWED`. A malformed location is still a 400, and a read that failed for another cause still a 500
action: branch on `reason`, not on the status
check: Find clients that expect a 400 for `CONTRACT_UNREADABLE` or `CONTRACT_LOCATION_NOT_ALLOWED`.
---
