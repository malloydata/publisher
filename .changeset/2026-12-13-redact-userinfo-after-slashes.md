---
"@malloy-publisher/server": patch
---

Log and error redaction hides the password in a URL with extra slashes or none

`redactSecrets` hid the password of `https://user:pw@host/` but kept it in `https:///user:pw@host/`, `https:\\user:pw@host/` and `https:user:pw@host/`. The URL parser reads the authority of an http, https, ws, wss or ftp URL after the scheme and any run of `/` and `\` (an empty run too), so those forms carry the same userinfo. The password is now replaced with `***` in all of them. Any other scheme still needs `//`, and a scheme name that merely ends in one of these (`sftp:`, `news:`) is not one.

A connection whose URL spells its password this way, and starts a value or follows whitespace, a quote or one of `=([<,;`, for example a Trino `server` of `https:///user:pw@host`, gets a new connection digest, so its stored tables move address once. Run a full build after upgrading.
