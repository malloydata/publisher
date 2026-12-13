---
"@malloy-publisher/server": patch
---

Log and error redaction hides the password in a URL with extra slashes or none

`redactSecrets` hid the password of `https://user:pw@host/` but kept it in `https:///user:pw@host/`, `https:\\user:pw@host/` and `https:user:pw@host/`. The URL parser reads the authority of an http, https, ws, wss, ftp or file URL after the scheme and any run of `/` and `\` (an empty run too), so those forms carry the same userinfo. The password is now replaced with `***` in all of them. Any other scheme still needs `//`.
