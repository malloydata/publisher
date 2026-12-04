<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

See @AGENTS.md for how to run Publisher, connect an agent to the MCP endpoint, and use the bundled skills.

Publisher is a microservice: it runs locally with your own permissions, or inside your cloud behind the gateway that authenticates your users. It does not authenticate anyone, so its access controls hold only behind that gateway. See [docs/security-posture.md](docs/security-posture.md#operating-model-a-microservice-behind-your-gateway).

## How a PR releases

A PR's title sets how it releases. Write a conventional title (`fix(server): …`, `feat(sdk): …`), and add `!` (`feat!: …`) only for a change [RELEASING.md](RELEASING.md#what-counts-as-breaking) calls breaking. Features and fixes both ship as a patch; a `!` change ships as a minor. A changeset's level is `patch`, even for a feature, unless the title has `!`; then it is `minor` and its note is the migration step. `npx changeset` offers `minor` for a feature: do not take it, and the `Release` check refuses it. See RELEASING.md, [Titles, levels and changesets](RELEASING.md#titles-levels-and-changesets).

## Adding or changing a setting

Every server setting is one entry in the settings registry, `packages/server/src/settings/registry/`. That covers each environment variable, command-line flag and `publisher.config.json` key. Read a setting with `settings.get("<key>")`. Never read `process.env`, `process.argv` or the config file for one: ESLint fails a `process.env` read anywhere in `packages/server/src` outside `src/settings`, the specs and the test helpers.

- **The key gives every name.** The variable is `PUBLISHER_` plus the key in upper snake case. The flag is `--` plus the key in kebab case, and a boolean also gets `--no-` to turn it off. The file key is the key. Don't choose a name by hand. `aliases` is only for a name that has already shipped in a release: it keeps working, deprecated, with a warning.
- **Launch settings** (`kind: "launch"`: `root`, `config`, `useBundledDefault`, `initializeStorage`, `watchEnvironments`) decide which file is read, so they are a variable and a flag only. Startup ignores one found in the file, and says so.
- **A secret** (`secret: true`) has no flag and is never logged. In the file it must be a whole `${VAR}` reference.
- **A structured setting** (`kind: "structured"`, the `retrieval` block) is validated as a whole, and each of its leaves is also a setting with its own variable and flag.
- **A variable Publisher reads but does not own** (`NODE_ENV`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `GOOGLE_APPLICATION_CREDENTIALS`, the `PG*` ones) stays outside the registry. It goes in `ExternalVariable` in `src/settings/external.ts` and is read with `externalEnv()`. A `${VAR}` the config file names is content, not a setting, and is read with `referencedVariable()`.

After adding or changing one:

- Run `bun run generate-settings-reference` in `packages/server`. It rewrites the table in `docs/configuration.md`, `publisher.config.json.example`, the settings tables of the `malloy-migrate` skill's checks (renamed, retired and environment-only settings), and its `SKILL.md`'s Checks table and list of settings it never reads a value of. It also rebuilds the MCP skills bundle when a skill file changed. `reference.spec.ts` and `migrate_skill.spec.ts` fail while any is stale. Retiring a setting is a breaking change: see below.
- Add a flag that takes a value to `SERVER_VALUE_FLAGS` in `packages/create-malloy-package/src/scaffold.ts`. A drift test fails otherwise.
- Add a changeset (`.changeset/`) when users will see the change and it needs more than the PR title says; [RELEASING.md](RELEASING.md) says how.
- A test harness or script that starts this tree's server sets the derived names. One that also starts an older build, such as an A/B baseline, keeps the old names, which every release still reads.

The design, and which old name maps to which key, is Appendix C of [docs/publisher-v1.md](docs/publisher-v1.md#appendix-c-the-configuration-registry-and-mapping).

## A breaking change users must migrate

A breaking change is a `!` PR with a changeset whose note is the migration step ([RELEASING.md](RELEASING.md#landing-a-breaking-change)). When that step has users edit their files (settings, `publisher.config.json`, `publisher.json`, models, scripts that call the API), also give it a check in the `malloy-migrate` skill (`skills/malloy-migrate/`), so `/malloy-migrate <version>` finds and fixes it in their directory. The changeset describes the change for a user migrating by hand and does not tell them to run the skill: whether to use it is the user's choice.

- **One file per check:** `skills/malloy-migrate/migrations/<id>.md`, named by topic, not release (`package-versioning`, not `0-18-8`). Copy an existing one: the opening table (`id`, `covers`, `kind`, `applies to`), then **Detect** (exactly what to search for, and where), **Fix** (the exact rewrite, before and after; mark a step that needs the user's decision **needs you**), **Verify**, and **More** (links to the docs on GitHub, since an installed skill has no `docs/`).
- **`covers` is the title of the change's changeset**, the first line after its frontmatter, which becomes the change's `####` heading under *Breaking changes* on its GitHub Release. The skill finds which release carries the change from there, so no version is written down. Keep that changeset in `.changeset/` while the check covers it, even after it ships: it is the exception to pruning old changesets. Checks for releases in `changelog/RELEASE_NOTES.md`, from before tag releases, give `since` instead: the archived release.
- **Its row in `SKILL.md`'s Checks table is generated** from its title (`# <id>: <what it is about>`) and opening table by `generate-settings-reference`, which fails on a check missing one of them or a **Detect**, **Fix** or **Verify** section.
- **Write for the user running it.** Precise and short: what to search for, what to write, what it changes. No PR or issue numbers, no history, no design rationale. A check never calls a running server and reports a setting by name, never by value; keep both rules.
- **A table built from code is generated, not typed.** Settings tables come from the registry through `generate-settings-reference`. If a new check needs one, add it to `MIGRATION_TABLES` in `packages/server/src/settings/migrate_skill.ts`. `SKILL.md`'s list of settings whose value the skill never reads comes from the registry's `secret` and `masked` entries the same way.
- **After any edit under `skills/`**, regenerate the MCP bundle as `skills/README.md` says. `malloy-migrate` is in the manifest's `not_served`: npm and the scaffolder ship it, and the server does not serve it, since it works on a deployment's own files.

`packages/server/src/settings/migrate_skill.spec.ts` fails when a check's `since` names a release with no breaking section in `changelog/RELEASE_NOTES.md` (it reads every heading spelling the archive uses), when a check's `covers` matches no `minor` changeset in `.changeset/`, or when a generated block (the Checks table included) is stale.
