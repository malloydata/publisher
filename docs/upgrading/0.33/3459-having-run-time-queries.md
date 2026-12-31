---
section: clients
breaking: yes
situation: A caller that sends Malloy query text with a `having:`, or with an aggregate inside a `calculate:` (an ad-hoc `query` to `POST …/models/{path}/query` or MCP `execute_query`, a data app's `Publisher.query`, a report tile)
before: the text compiled under the old reading of names
after: the text is compiled under [the new rule](#having-names-in-malloy-00443) when it is sent. One of the seven refused forms answers 400 with Malloy's message. One of the four that change their result answers 200 with different rows and no message
action: Search the query text that your applications, data apps and agents send, with the patterns in the authors' entry, and rewrite each form as it says. Each rewrite gives the same rows on 0.32 as on 0.33, though not always the rows the old form gave on 0.32: the entry says where
check: Search your own code for query text with a `having:` or a `calculate:`. Check mode compiles packages only, and no load compiles text that a caller sends later.
---
