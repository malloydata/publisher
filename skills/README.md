<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Publisher skills

**To use these skills without cloning this repo:**

1. **Learn.** Read the getting-started skill. Nothing to install, no server: <https://unpkg.com/@malloy-publisher/skills@latest/skills/malloy-getting-started/SKILL.md>. Every skill reads the same way; put its name in place of `malloy-getting-started`.
2. **Install.** With a shell, run `npx -y @malloy-publisher/skills@latest install` to copy every skill into this project, or add `--global` for your home directory. `npx -y @malloy-publisher/skills@latest list` shows what ships. [`packages/skills/README.md`](../packages/skills/README.md) says how `install` picks the agent.

Task-specific guides for working with Malloy through this Publisher deployment. Claude Code auto-discovers them via the `.claude/skills/` symlinks; other hosts pull the same content as MCP prompts from the Publisher endpoint. Start with [`malloy-getting-started`](malloy-getting-started/SKILL.md); use `malloy-modeling` to build a model, `malloy-analysis` to answer questions, and `malloy-review` to check Malloy for correctness.

[`packages/skills`](../packages/skills) publishes this directory to npm, for consumers that need the files themselves without cloning. The MCP prompts carry the same tree: each `SKILL.md` body as one prompt, and `get_skill(skill_name, path)` reads any Markdown file of a skill, `reference/*.md` included. A server older than `path` ignores it and answers with `SKILL.md`, so check that the reply's `skill.relative_filepath` is the path you passed; if it is not, the file was not read and the server needs upgrading. It copies this tree in when it is packed, so adding a skill here needs no packaging step and no version bump: [`packages/skills/package.json`](../packages/skills/package.json) carries a fixed placeholder version, and what actually publishes is decided at release time from npm's own published content, not from anything committed here. **Two packages ship it, not one:** `packages/create-malloy-package` copies this tree into a scaffolded package, so a skills edit is published content there too, and its release publishes independently of skills' own decision (see `.github/workflows/CONTEXT.md`).

## What ships: `manifests/publisher-local.json`

[`manifests/publisher-local.json`](../manifests/publisher-local.json) decides which skills a deployment ships, and **every channel resolves it: none globs this directory.** The npm pack, the MCP prompt bundle, the `.claude/skills` symlinks, and the scaffolder all read the same list. The pack and the bundle agree with it by construction, because filtering on it is how they choose what to copy, and the scaffolder inherits that through the packed directory; `packages/skills/src/manifest.spec.ts` asserts the two that could still drift -- the manifest against this directory, and against the `.claude/skills` symlinks.

That matters because the four channels used to take "everything under `skills/` minus `credible-*`" independently, so a skill added here shipped everywhere by default and there was nowhere to say otherwise. Registering a skill is now one line in the manifest, and forgetting to is a red build rather than a silent non-ship.

`groups` names the install sets a consumer can take on its own. Two are agent roles: `analysis` (8 skills) is what an agent answering questions over a published model loads, `modeling` (23) what an agent building or editing a model loads. The other two are `eval` (below) and `governance` (`malloy-classify` and `malloy-compliance-review`). An eval that measures one of those agents installs the matching group rather than the whole set, because an answerer holding the whole library is a different system from the one a customer's analysis agent is. Groups may overlap, and a skill in neither ships anyway; a group is a curated install set, not a partition.

**A group is installable on its own**, which is a property `manifest.spec.ts` holds it to: a member never `skill:`-references a skill outside its group, so nothing tells the agent to read what it does not have. That is why `malloy-getting-started` and `malloy-analysis-report` name `malloy-gotchas-modeling` and `malloy-model` in prose rather than as `skill:` references. Both are modeling doctrine, and an answerer that followed the reference would hold exactly what the `analysis` group exists to withhold.

The catalogue in `malloy-getting-started` is the case that forces the distinction, and it follows the same rule. It lists every Malloy skill, so it necessarily names skills outside the group it ships in. Those entries are plain names rather than `skill:` references. A catalogue entry is not an instruction to go read something, and stating it as a bare name is how the file says so, which is why the catalogue needs no exemption from the closure test.

`supporting` stays empty on purpose: agents discover a second skills directory poorly, and an SDK `Skill` tool cannot invoke from one at all.

`not_served` lists skills that npm, the scaffolder and the `.claude/skills` links ship but the server's MCP bundle leaves out: a skill that works on a deployment's own files, which an agent talking to the server cannot see. `malloy-migrate` is the one today. A name there must also be in `auto_discovered`, and `skills_bundle.spec.ts` checks the bundle holds none of them.

## Where these come from

Most of these skills are **shared, open-source Malloy skills**, and **this repository is their only copy.** Credible serves them from the published `@malloy-publisher/skills` package: its Code Assist API pins a version of that package and routes every `malloy-*` name to it. `ms2data/agent-skills` holds only Credible's own `credible-*` skills and the manifests that combine the two.

So a change here reaches Credible in two steps: publish a new version of `@malloy-publisher/skills`, then bump `skills_version` in `ms2data/service`'s `infrastructure/malloy-versions.json`. **Do not open a mirror PR against `ms2data/agent-skills`.** Nothing reads a `malloy-*` skill from that repo, and its tests fail on one.

Two rules make it work:

- **`credible-*` skills never land here.** Anything named `credible-*` is specific to Credible's hosted engine and lives only in `ms2data/agent-skills`. If you ever see a `credible-*` file under this tree, it is a stray: it should be git-ignored, not committed (`git ls-files | grep credible-` must stay empty).
- **Shared skills carry no answers specific to Credible's hosted engine.** They describe generic Malloy and the open-source Publisher only, with no hosted draft/publish flow, retrieval-engine annotations (`#(index)`/`#(agent-hidden)`), or hosted-engine tools like `execute_query_draft`. Open-source Publisher features (`publisher.json` `explores`/`queryableSources`, `export {}`) are fair game. The Publisher-only authoring tools `compile_model` / `reload_package` stay in the host/router skills, not the shared set (see the tool-names section below).

## Shared vs Publisher-specific

- **Shared engine skills** (Credible serves these from the npm package): `malloy-model`, `malloy-model-as-you-go`, `malloy-materialization`, `malloy-analysis`, `malloy-charts`, `malloy-queries`, `malloy-define`, `malloy-define-workflow`, `malloy-discover`, `malloy-reports`, `malloy-review`, `malloy-gotchas-modeling`, `malloy-analysis-report`, `malloy-phrase-detection`, `malloy-html-data-apps`, `malloy-lookml-review`, `malloy-powerbi-review`, `malloy-excel-review`.
- **Publisher-specific skills** (not shared): `malloy-modeling`, `malloy-publish`, `malloy-document`, `malloy-getting-started`, `malloy-run-workflow` (Publisher's own host/router entry points; `malloy-getting-started` also holds the catalogue of every skill), and `malloy-migrate`, which migrates a self-hosted deployment's configuration and packages to a newer release, has no Credible counterpart, and ships through npm and the scaffolder only (`not_served`). These name Publisher's own tools directly. Credible uses its own `credible-*` skills for the same roles (`credible-index`, `credible-modeling`, `credible-publish`, `credible-document`, `credible-dashboards`). The one exception is `malloy-getting-started`, which Credible's `modeling-ide` manifest also serves.

## Evaluation skills

`eval-loop`, `eval-answer`, `eval-diagnose`, `eval-improve` and `eval-report` are the model-evaluation loop: a set
of questions with goldens computed from raw tables, a blind answerer over the model, a judge, a
diagnosis of each failure, and one smallest model edit gated by a re-run. `eval-import` comes
before all of it: it turns a question list, in whatever shape it arrived, into a set, and decides
what each arriving key is actually worth. They ship in the `eval` group. Their Python scripts import each
other by path from `skills/eval-answer/scripts`, so they run in place from a checkout, not from the
pack. `manifests/publisher-local.json`'s groups are what the loop installs for the
agents it spawns: the blind answerer, the agent under measurement, loads `analysis`, and the
improver loads `eval-improve` plus `modeling`. Neither loads the `eval` group, which is what keeps
the judge's rubric and the acceptance check away from the agents they score. The engine-side evaluation of `get_context` itself (fixed-term replay,
contract probes) is deliberately **not** here: it is Credible's question about its hosted engine and
lives in Credible's own repo. `credibledata/malloy-samples#23` is a set anyone can run the
loop on.

These seven are Publisher's own and ship nowhere else: no Credible manifest lists
one, and none is mirrored. `ms2data/agent-skills` does carry nine skills named
`credible-eval-*`, which are a different set with no name in common -- Credible's
engine-side evaluation, not this loop.

## Tool names in shared skills

Shared skills refer to MCP tools by **bare name** (`get_context`, `execute_query`, `search_malloy_docs`), plus a note that the exact prefixed name depends on the host. `search_database_schema` maps the same way if a shared skill starts using it.

**`get_context` is now literally correct here.** This server exposes a tool by that exact name, taking the same typed `search_targets` and `scopes` the shared skills describe and answering in the same shape. Until it landed, this repo shipped skills describing a request its own server rejected, and this section existed to paper over that. What remains of the mapping is smaller:

| Shared skills say        | This server exposes      |
| ------------------------ | ------------------------ |
| `get_context`            | `get_context`            |
| `execute_query`          | `execute_query`          |
| `search_malloy_docs`     | `search_malloy_docs`     |
| `search_database_schema` | `search_database_schema` |

`list_packages` supplies the environment and package names `get_context`'s `scopes` requires, and `compile_model` / `reload_package` / `get_status` are Publisher-only and appear only in the host/router skills. Publisher registers these tools under exactly the bare names above, so on a Publisher host the mapping is the identity and the host/router skills name them as written.

## Adding or updating a skill

- **Edit a shared skill here, and only here.** Credible picks it up when it bumps its pin on `@malloy-publisher/skills` (see "Where these come from"). There is no copy in `ms2data/agent-skills` to update.
- **Register it in [`manifests/publisher-local.json`](../manifests/publisher-local.json).** An unregistered skill ships through no channel, and `manifest.spec.ts` fails rather than letting that pass quietly.
- **`malloy-reports` replaced two skills.** Dashboards and notebooks became one document type, the report (`docs/reports-design.md`), so `malloy-dashboards` and `malloy-notebooks` merged into `malloy-reports`, which is shared as `malloy-notebooks` was. Both old names still ship as stubs that point to it and sit in no group: `malloy-notebooks` because Credible's manifests in `ms2data/agent-skills` list it by name, and `malloy-dashboards` because `install` never prunes a skill, so an existing install would otherwise keep the old folder rules. Credible's own dashboard skill, `credible-dashboards`, is separate and not a copy. Remove the stubs once Credible's manifests name `malloy-reports` instead.
- **A `description` has two budgets, and `packages/skills/src/manifest.spec.ts` holds both.** Every shipped skill stays under 1024 characters, the frontmatter budget a host loader reads. The four shared skills that a downstream plugin packages -- `malloy-analysis`, `malloy-charts`, `malloy-phrase-detection`, `malloy-queries` -- stay under 200, because that build rewrites the `description:` line in place at 200 and appends an ellipsis. It does that silently, so a description written past 200 loses its tail on the surface where a description matters most: `malloy-analysis` shipped for several releases with its own trigger clause cut off. Lead with the trigger condition and the budget is rarely tight.
- **Any edit under `skills/` means regenerating the MCP bundle** (`cd packages/server && bun run src/service/skills/build_skills_bundle.ts ../../skills`) and committing the resulting `src/service/skills/skills_bundle.json`. It is a committed generated asset, and `skills_bundle.spec.ts` fails the build when it drifts from this tree. The bundle is committed indented so that two PRs touching different skills merge cleanly; if you do hit a conflict in it, resolve it by regenerating from the merged `skills/` tree, never by editing the JSON by hand. Regenerate from a clean tree: an untracked file in a skill directory enters the bundle's manifest.
- **A skill is its whole directory, minus its `.skillignore`.** The npm pack and the bundle's per-skill file manifest hold every file in a skill except dotfiles, `node_modules/`, `__pycache__/`, `*.pyc` and what `.skillignore` at the skill's root matches (gitignore syntax, case-insensitive; `!` cannot bring back a dotfile). The tests and fixtures of the skills that carry them are ignored this way, so they reach neither an npm consumer nor a box turn. The bundle embeds the text of Markdown files outside `assets/` only; scripts, data and anything under `assets/` appear in its manifest by path, size and digest.
- A new skill directory needs a `.claude/skills/<name>` symlink (`ln -s ../../skills/<name> .claude/skills/<name>`) so Claude Code discovers it.
- **A new skill is a new MCP prompt** (unless it is `not_served`), so it changes `prompts/list`: regenerate its golden (`cd packages/server && UPDATE_GOLDEN=1 bun test src/mcp/server.tools_list.spec.ts`) and commit `src/mcp/testdata/tools_list.golden.json`, or `server.tools_list.spec.ts` fails.
- A shared skill may only `skill:`-reference other shared skills; refer to a host wrapper in neutral prose so a verbatim copy never leaves a dangling reference.
