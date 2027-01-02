<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

See @AGENTS.md for how to run Publisher, connect an agent to the MCP endpoint, and use the bundled skills.

Publisher is a microservice: it runs locally with your own permissions, or inside your cloud behind the gateway that authenticates your users. It does not authenticate anyone, so its access controls hold only behind that gateway. See [docs/security-posture.md](docs/security-posture.md#operating-model-a-microservice-behind-your-gateway).

## How a PR releases

A PR's title sets how it releases. Write a conventional title (`fix(server): …`, `feat(sdk): …`), and add `!` (`feat!: …`) only for a change [RELEASING.md](RELEASING.md#what-counts-as-breaking) calls breaking. Features and fixes both ship as a patch; a `!` change ships as a minor. A changeset's level is `patch`, even for a feature, unless the title has `!`; then it is `minor` and its note is the migration step. `npx changeset` offers `minor` for a feature: do not take it, and the `Release` check refuses it. See RELEASING.md, [Titles, levels and changesets](RELEASING.md#titles-levels-and-changesets).

## Agent models

Every agent runs on the model its kind of work names: Sonnet for mechanical work, Opus for code and code review, Fable for design review. The one table, and the rule that a review on a lower tier is rerun, is [Models in docs/release-process.md](docs/release-process.md#models).

## Start the next work yourself

When a piece of work finishes, the agent that coordinates the maintainer's work starts what it unblocks, without waiting to be asked. Read the dependencies (the "Depends on" cells of the release plans, the release ledger, the open follow-up issues), start everything in an agreed scope that is now ready, and report what you started and what the rest waits for. Do it also when a release's final commit is set, and when a long wait begins: "after the release" holds only the step that needs the release and what depends on it. The work before that step starts now, if it needs no further approval. An agent working on one task for another agent does not start more work: it names what its task unblocks in its report. Merging, publishing and everything on [the asked list](docs/release-process.md#what-the-agent-decides-and-what-it-asks) still need what they needed before. The rule and its limits are in [Throughput](docs/release-process.md#throughput-keep-work-moving).

## CodeRabbit

CodeRabbit comments on a PR into `main` when it has capacity, and what it says is advisory. It is not a review this repository waits for and not a merge condition: the independent review, and the maintainer's approval where one is required, are the gates ([decision of 2026-12-22](docs/process-decisions/decisions/2026-12-22-coderabbit-is-advisory-nobody-waits.md)).

- **Never wait for its review or its check.** Do not request reviews (`@coderabbitai review`, `@coderabbitai full review`). Answering its threads is not a step.
- **A real defect it reports is fixed like any other finding.** When it is cheap, reply on the thread, `Fixed in <sha>: …` or `Not taking this: <why>`, because that is what it learns from. Never let a reply hold a merge.
- **An agent** never posts the commands that push commits (`fix comments`, `autofix`, `fix-ci`, `local commit`), and never posts to CodeRabbit on someone else's PR.

## Reading a stored table

A model depends on contracts, not tables, and materialization alone decides whether a stored table or an extract still serves a source. Before writing code that stores, loads, compiles, caches or queries over a stored table, an extract or an input, read [docs/design/bindings.md](docs/design/bindings.md).

## Adding or changing a setting

Every server setting is one entry in the settings registry, `packages/server/src/settings/registry/`. That covers each environment variable, command-line flag and `publisher.config.json` key. Read a setting with `settings.get("<key>")`. Never read `process.env`, `process.argv` or the config file for one: ESLint fails a `process.env` read anywhere in `packages/server/src` outside `src/settings`, the specs and the test helpers.

- **The key gives every name.** The variable is `PUBLISHER_` plus the key in upper snake case. The flag is `--` plus the key in kebab case, and a boolean also gets `--no-` to turn it off. The file key is the key. Don't choose a name by hand. `aliases` is only for a name that has already shipped in a release: it keeps working, deprecated, with a warning.
- **Launch settings** (`kind: "launch"`: `root`, `config`, `useBundledDefault`, `initializeStorage`, `check`, `checkFailOnWarnings`, `watchEnvironments`) decide which file is read, so they are a variable and a flag only. One found in the file fails startup.
- **A secret** (`secret: true`) has no flag and is never logged. In the file it must be a whole `${VAR}` reference.
- **A structured setting** (`kind: "structured"`, the `retrieval` block) is validated as a whole, and each of its leaves is also a setting with its own variable and flag.
- **A variable Publisher reads but does not own** (`NODE_ENV`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `GOOGLE_APPLICATION_CREDENTIALS`, the `PG*` ones) stays outside the registry. It goes in `ExternalVariable` in `src/settings/external.ts` and is read with `externalEnv()`. A `${VAR}` the config file names is content, not a setting, and is read with `referencedVariable()`.

After adding or changing one:

- Run `bun run generate-settings-reference` in `packages/server`. It rewrites the table in `docs/configuration.md` and `publisher.config.json.example`, and `reference.spec.ts` fails while either is stale.
- Add a flag that takes a value to `SERVER_VALUE_FLAGS` in `packages/create-malloy-package/src/scaffold.ts`. A drift test fails otherwise.
- Add a changeset (`.changeset/`) when users will see the change and it needs more than the PR title says; [RELEASING.md](RELEASING.md) says how.
- A test harness or script that starts this tree's server sets the derived names. One that also starts an older build, such as an A/B baseline, keeps the old names, which every release still reads.

The design, and which old name maps to which key, is Appendix C of [docs/publisher-v1.md](docs/publisher-v1.md#appendix-c-the-configuration-registry-and-mapping).
