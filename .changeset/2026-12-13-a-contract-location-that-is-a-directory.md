---
"@malloy-publisher/server": patch
---

A `contractLocation` that is a directory answers 400 `CONTRACT_UNREADABLE`, not 500

**Who is affected:** a host that names a `contractLocation` on a placement (publish), a manifest bind or a reload. A location that is a directory, or anything else that is not a regular file (a FIFO, a device), holds no contract: it now answers 400 with `reason: "CONTRACT_UNREADABLE"` and a message that says it is a directory, as nothing at the location does, where before it answered 500. A recorded location that has become a directory since is read as any unreadable recorded location is: the version compiles live, and the capture load captures.
