---
section: operators
breaking: yes
situation: A `.sql()` source reads MySQL or Snowflake through a `publisher` connection
before: a check runs the whole text on the remote server, after a load, a reload or an edit of the connection
after: a check still runs the whole text there, now also before a build that reads it. The check stops waiting after 15 seconds, but the remote server may go on running the text
action: keep such a text cheap, or set a statement timeout for its login on the remote database
---
