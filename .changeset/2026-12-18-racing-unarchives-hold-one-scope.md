---
"@malloy-publisher/server": patch
---

Two versions of different scopes put back in service at once no longer both succeed

Under `versionPromotion: explicit`, before a package's first promotion, putting an archived version back in service is refused 409 `PACKAGE_SCOPE_CONFLICT` when another version in service declares another materialization scope. Two such unarchives at once, or one beside a publish of the other scope, could each pass that check before the other landed, leaving the package with versions of both scopes in service. They now run one after the other, so the second is refused.
