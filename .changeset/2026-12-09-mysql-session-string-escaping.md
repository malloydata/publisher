---
"@malloy-publisher/server": patch
---

MySQL connections always use standard string escaping

**[fix] MySQL connections now always use standard backslash escaping for their session, whatever the server's default sql_mode.** Each MySQL session Publisher opens clears `NO_BACKSLASH_ESCAPES` from its `sql_mode`. No statement runs on a session before that setup has finished,, a session whose setup fails is closed and the request fails with an error naming the connection, and a session the server has closed is replaced by a new one that runs the setup again. A server whose default mode does not set it sees no change. A MySQL connection's digest, and so the addresses of its stored tables, are unchanged.
