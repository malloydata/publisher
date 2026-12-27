<!-- Where the answerer's tools come from (a local Publisher, an extension's bridge, or a hosted endpoint), which target suits which job, and the checks before a platform run. -->

# Targets and tools

## Three ways to reach the tools

Where the answerer's MCP tools come from is set by `--target` and `--mcp-url`:

| | `--target` | `--mcp-url` | Auth |
|---|---|---|---|
| **1. Local Publisher** | `local` | `http://localhost:4040/mcp` (default) | none |
| **2. Hosted, through an editor extension's local bridge** | `platform` | the localhost URL the extension prints | none: the extension holds the credential |
| **3. Hosted, directly** | `platform` | the host's `https` endpoint, scoped if it offers one | a cached OAuth login, once, interactively |

```bash
# 1. local
--target local            # --mcp-url defaults to the local Publisher

# 2. hosted via the extension's bridge: check what it exposes, the same proxy may front a local Publisher
--target platform --mcp-url http://localhost:<port-the-extension-prints>/mcp \
  --hosted-mcp-server <name> --target-version <v> --scope <env>/<pkg>@<v>

# 3. hosted directly: authenticate first, under the SAME server name
claude mcp add --transport http <name> <scoped-url>
claude   # /mcp -> <name> -> Authenticate
--target platform --mcp-url <scoped-url> \
  --hosted-mcp-server <name> --target-version <v> --scope <env>/<pkg>@<v>
```

All three give the answerer the same tools (`get_context`, `execute_query`,
the docs search). Modes 2 and 3 take the names from `--hosted-tools`, which
defaults to those bare names; pass it only if the host names them differently.
A platform run left on the local default `--mcp-url` is refused.

Which target for which job:

- **Baseline what customers experience:** hosted. The judge sees no
  re-executed rows on a hosted run, so its verdicts rest on the answer text and
  the golden; say so.
- **Improve and accept:** local, because acceptance needs compile, reload and a
  fresh re-answer between edits. A host's draft execution counts as local.
- **Measure real data without touching production:** local, proxied.

## Before a platform run

None of these errors; each makes the run measure something other than it
names.

- **The answerer's skills must be written for this host.** `run_baseline.py`
  warns when the loaded manifest names Publisher-only tools on a platform
  target; point `--answerer-manifest` or `--skills-root` at the checkout that
  ships this host's manifest.
- **The tool names are configuration.** `--hosted-mcp-server` is both the
  `mcp__<server>__<tool>` prefix and the OAuth cache key, so it must match the
  name the answerer authenticated under.
- **The hosted tools must be reachable before the run.** A headless answerer
  cannot complete an OAuth flow, and an answerer with no tools reads as a
  terrible model. `run_baseline.py` probes once and refuses otherwise. Either
  authenticate once, interactively, under the same server name (a hand-off to
  a person; plan for it), or point `--mcp-url` at an editor extension's local
  proxy that holds the credential, after checking it exposes the hosted tools.
- **Prefer a scoped endpoint URL.** `--scope` and the prompt only ask the
  answerer to stay in one package; a scoped URL enforces it.
- **Pin the version in the scope:** `--scope <env>/<package>@<version>`. An
  omitted version means whatever the workspace serves at the moment of the
  call, so a publish mid-run measures two builds under one label.
  `--target-version` fills the version in when the scope omits it; a scope
  naming a different version is refused.
