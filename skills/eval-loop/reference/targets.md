<!-- Where the answerer's tools come from (a local Publisher, an extension's bridge, or a hosted endpoint), which target suits which job, and the checks before a platform run. -->

# Targets and tools

## Three ways to reach the tools

That table is about which MODEL answers. A second, independent choice is where
the answerer's MCP tools come from, and `--mcp-url` is the whole of it:

| | `--target` | `--mcp-url` | Auth |
|---|---|---|---|
| **1. Local Publisher** | `local` | `http://localhost:4040/mcp` (default) | none |
| **2. Hosted, through an editor extension's local bridge** | `platform` | the localhost URL the extension prints | none: the extension holds the credential |
| **3. Hosted, directly** | `platform` | the host's `https` endpoint, scoped if it offers one | a cached OAuth login, once, interactively |

```bash
# 1. local
--target local            # --mcp-url defaults to the local Publisher

# 2. hosted via the extension's bridge -- no OAuth, but check what it exposes:
#    the same proxy may front a local Publisher instead
--target platform --mcp-url http://localhost:<port-the-extension-prints>/mcp \
  --hosted-mcp-server <name> --target-version <v> --scope <env>/<pkg>@<v>

# 3. hosted directly -- authenticate first, under the SAME server name
claude mcp add --transport http <name> <scoped-url>
claude   # /mcp -> <name> -> Authenticate
--target platform --mcp-url <scoped-url> \
  --hosted-mcp-server <name> --target-version <v> --scope <env>/<pkg>@<v>
```

All three hand the answerer the same three capabilities (`get_context`,
`execute_query`, and the docs search), so a comparison between them is between
agents that could do the same things; `test_the_two_arms_hold_the_same_capabilities`
pins it. Modes 2 and 3 take those names from `--hosted-tools`, which defaults to
the bare trio; pass it only if this host names them differently.

A platform run left on the local default `--mcp-url` is refused rather than
probed, because pointing every answerer at a local Publisher measures a
different model over different data than the run claims.

Which target for which job:

- **Baseline what customers experience:** Remote. It is the deployed model
  through the deployed engine, which is the thing they actually hit. By
  default the judge sees no re-executed rows on a Remote run (there is no local
  copy of the bytes), so its verdicts rest on the answer text and the golden;
  say so. Where the host's data plane serves the same REST query API, pass its
  https base as `--publisher` and a token in `EVAL_PUBLISHER_TOKEN`: the
  answerer's queries are then re-executed against the published model, and the
  judge grades the rows a user would see. Measured 2026-11-03 on a 97-case
  set: without it, a correct 95-row answer failed on a miscount in its prose,
  and a 1,212-row answer went to `needs_human` because only a sample was shown.
- **Improve and accept:** local, because the acceptance check needs compile,
  reload, and a fresh re-answer between edits. Publishing to a customer
  environment to score an edit is not something this loop does. Where the host
  offers draft execution, that counts as local for this purpose.
- **Measure real data without touching production:** local proxied.

So a measure-only run can use any target; a run that includes **improve** needs
a local one.

Two things to check before a platform run, because neither errors and both make
the run measure something other than what it names:

- **The answerer's skills must be written for THIS host.** A shared skill names
  an MCP tool by its bare name (`get_context`) so it reads correctly anywhere,
  but a host/router skill names its own host's tools directly. Install the
  latter for the wrong host and the answerer is told to call tools it does not
  have. `run_baseline.py` warns when the manifest it loaded names Publisher-only
  tools on a platform target; point `--answerer-manifest`, or `--skills-root`,
  at the checkout that ships this host's manifest.
- **The tool names are configuration.** `--hosted-mcp-server` is both the
  `mcp__<server>__<tool>` prefix and the OAuth cache key, so it has to match the
  name the answerer authenticated under, and `--hosted-tools` lists the bare
  tools that host exposes.
- **Get the hosted tools in front of a headless answerer, one of two ways.**
  A spawned answerer cannot complete an OAuth flow, so the tools have to be
  reachable before the run starts. `run_baseline.py` proves it with one cheap
  probe and refuses to spend an arm otherwise -- a run whose answerers have no
  tools does not error, it reads as a terrible model.

  1. **Authenticate once, interactively.** Works anywhere, including a plain
     CLI install, and is the route to assume unless you know otherwise. The
     token is cached per server NAME, so authenticate under the same name the
     run passes to `--hosted-mcp-server`:

     ```bash
     claude mcp add --transport http <name> <scoped-url>
     claude          # then /mcp -> <name> -> Authenticate
     ```

     Then come back and run. This is a hand-off to a person; there is no
     headless equivalent, so plan for it rather than discovering it mid-run.

  2. **A local proxy that already holds the credential.** Some hosts ship an
     editor extension whose local MCP proxy can expose the hosted
     `get_context` / `execute_query` -- often behind a setting that is off by
     default. Where that exists, point `--mcp-url` at the proxy on localhost
     and no OAuth step is needed, because the extension holds it. Check what
     the proxy actually exposes before relying on it: the same proxy may serve
     a local Publisher's tools instead, and then `--hosted-tools` is
     naming tools that are not there. This route is not available to someone
     running the CLI alone.

- **Prefer a SCOPED endpoint URL over asking for scope.** A hosted MCP is
  usually reachable two ways: a global endpoint where every call carries an
  organization and workspace, and a scoped one where the URL itself is the
  scope. `--scope` and the prompt can only ASK an answerer to stay in one
  package; a scoped URL enforces it. For an agent being measured that is the
  difference between a case answered against the package it names and one
  answered against whatever else the account can see. Authenticate once
  interactively (`claude`, `/mcp`) under the same server name the run will use;
  the token is cached per name, and a spawned headless answerer cannot complete
  an OAuth flow.

- **Pin the VERSION in the scope, not just the package.** Write
  `--scope <env>/<package>@<version>`. Both hosted tools take a version and both
  document the same default for an omitted one: the PINNED version, which is
  whatever the workspace serves at the moment of the call. So an unversioned run
  records `targetVersion` in `run.json` and then answers from whatever is
  current, and the two part company the moment anyone publishes -- including
  mid-run, which measures two builds under one label. `--target-version` fills
  the version in when the scope omits it, so a platform run is pinned without
  opting in; a scope naming a different version is refused rather than taken as
  an override.
