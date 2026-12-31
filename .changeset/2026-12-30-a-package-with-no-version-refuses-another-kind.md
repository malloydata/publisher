---
"@malloy-publisher/server": patch
---

A package with no version, whose connection became another kind of database, is refused until it is loaded again

**[breaking] A package that is served with no version is refused, too, where a connection that it reads became another kind of database since the package was loaded.** That is a package of a watched environment, or one that was added from a folder and has no `version`. A query or a report tile over a source that reads that connection answers 409 `SOURCE_REFUSED`, under every setting. A build compiles the models again, for the database as it is now, as before. Sources on other connections answer as before, and so does a connection whose new type is the same kind of database. A `publisher` connection is held to this while it is open, by the kind of its remote.

**What to do.** Reload the package, once its models fit the new database, or set the connection back to the kind of database that the package was loaded on; it then answers again with no reload.
