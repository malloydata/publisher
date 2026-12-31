---
section: operators
breaking: yes
situation: (0.32.6) A package that is served with no version (one of a watched environment, or one added from a folder that has no `version`), where a connection that it reads became another kind of database since the package was loaded
before: it is not refused
after: a query or a report tile over a source that reads that connection answers 409 `SOURCE_REFUSED`, under every setting. Sources on other connections answer as before, and so does a connection whose new type is the same kind of database. A `publisher` connection is held to this while it is open, by the kind of its remote ([contracts](../../inputs.md#2-contracts))
action: reload the package, once its models fit the new database, or set the connection back to the kind of database that the package was loaded on
check: After you change the type of a connection, reload each package with no version that reads it.
---
