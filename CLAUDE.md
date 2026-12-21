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

## CodeRabbit

CodeRabbit reviews a PR into `main` once, when it opens ready or is marked ready, and raises everything it finds in that review, nits included; then it pauses, and later pushes are not reviewed on their own ([.coderabbit.yaml](.coderabbit.yaml), [REVIEW.md](REVIEW.md#one-complete-review-then-checks-of-the-fixes)).

- **Answer every comment on its thread**, like any other reviewer's: fix it and say where (`Fixed in <sha>: …`), and CodeRabbit marks it with a reaction and resolves the thread.
- **When you do not take a finding, always say so on its thread, with the reason**: `Not taking this: <why>`. The reason is what CodeRabbit learns from, so make it specific and true: the state no supported run mode reaches, the repository convention it would break, the decided behavior it mistakes for a bug. CodeRabbit reads replies under its own comments without a mention; if it pushes back, settle it there. A finding left without a reply teaches it nothing, and the same kind comes back on the next pull request.
- **A learning that is wrong or out of date** (a rule this repository has since changed) is fixed by chat: comment `@coderabbitai` on the pull request asking it to show the learnings it used, or to delete one, naming it.
- **Ask for another review only when it is worth one**, after the last fix is pushed, never on every commit: `@coderabbitai review` checks the commits since its last review, on the changed lines only. Asked with no new commit, it answers "Already reviewed the last commit". `@coderabbitai full review` reads the whole PR again and raises new findings on lines it already read, so keep it for a PR whose diff has mostly changed since the first review. `@coderabbitai resume` turns automatic reviews back on until the next pause; it is rarely what you want.
- **An agent** may post these commands, and chat with CodeRabbit on its threads, only on a PR it opened for the person it works for. Never on someone else's PR, and never the commands that push commits (`fix comments`, `autofix`, `fix-ci`, `local commit`).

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
