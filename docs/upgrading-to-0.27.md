<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.27

0.27.0 is a breaking minor. This guide lists every change by who has to act. Its sections follow
the session-pool guide (#2595), which adds a first section, "Session totals change first", when it
lands:

3. [API clients and hosts](#3-api-clients-and-hosts): routes, response fields, Console addresses and
   refusal messages.
4. [Check before you upgrade](#4-check-before-you-upgrade).

Every removal below was listed in [deprecations.md](deprecations.md), with the release that
removes it, before it shipped.

## 3. API clients and hosts

### Removed in 0.27.0

| Removed                                                                            | 0.26.x                                                                                                                | 0.27.0                                                                                                                                                                                                       | What to do                                                                                                                                                                        |
| ---------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v0/environments/{environmentName}?reload=true` (deprecated since 0.12.6) | Re-read the environment's block of `publisher.config.json`, with `Deprecation: true`, counted as `environment_reload` | 400, before the environment is looked up, for any `reload` value but `false`; `reload=false` is accepted and does nothing. The `/api/v0/projects/{name}` alias is unchanged until the v0 aliases are retired | Reload the package instead: `GET …/environments/{env}/packages/{pkg}?reload=true`, or `reload_package` over MCP. A changed `publisher.config.json` is read when the server starts |

## 4. Check before you upgrade

- Read the `publisher_deprecated_usage_total` series for each label 0.27.0 removes: `environment_reload`. A label that is not zero names a caller that 0.27.0 breaks.
