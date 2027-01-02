---
section: clients
breaking: yes
situation: (0.32.7) A client or script that reads the warnings `access-rule-answers-live`, `given-may-be-access-rule` and `access-rule-over-extract` from a read of a published version (`GET …/packages/{pkg}`, with `?reload=true` or not), from MCP `reload_package` or from `malloy-pub get package`
before: in 0.32.6 the read carries them in `warnings`; releases before it do not have them
after: the read leaves them out and says `accessRuleWarnings: "withheld"`, whether or not the package has any. They are in the answer to a publish, to its dry run and to a manifest bind (`accessRuleWarnings: "included"`), in what `--check` prints, in the server's log, and in a read of a package served from its source directory in watch mode ([where they are shown](../../authorize.md#where-the-warnings-of-access-rules-are-shown)). Every other warning is where it was
action: read them from the answer to the publish or the bind, from `--check` in CI, or from the server's log. Do not take an empty `warnings` on a read to mean that a package has none of the three
check: Find scripts and dashboards that look for `access-rule-answers-live`, `given-may-be-access-rule` or `access-rule-over-extract` in a package read.
rollback: On 0.32.6, a read of a published version carries the three warnings of access rules in `warnings`. Releases before 0.32.6 do not have them, and none before 0.32.7 has `accessRuleWarnings`.
---
