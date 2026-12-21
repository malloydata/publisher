# skills

## Purpose

The agent guidance a package serves. There are two sources. The **bundled
skills** are the repo's top-level `skills/`, frozen into
[`skills_bundle.json`](./skills_bundle.json) at build time. A **package's own
skill sets and workflows** are declared in its `publisher.json`. Publisher
reads and serves both and runs none of them.

The contract is
[`docs/packages.md`, "Skill sets and workflows"](../../../../../docs/packages.md#skill-sets-and-workflows)
and ["Skills"](../../../../../docs/packages.md#skills). How to edit the
bundled skills is in [`skills/README.md`](../../../../../skills/README.md).

It does not register the MCP tools or REST routes that serve skills
(`mcp/` and `controller/skill.controller.ts` do), and it does not decide when
a package loads (`service/package/`).

## Interface

Declared public file (`MODULE_PUBLIC` in `packages/server/module_public.mjs`):
[`package_skills.ts`](./package_skills.ts). The other files are reached
today through allowlisted imports.

- [`package_skills.ts`](./package_skills.ts): `BUNDLED_CATALOG`,
  `BUNDLED_SKILL_NAMES`, `resolveSkills`, and the API views of sets and skill
  files. Used by `service/package/package.ts`, `controller/skill.controller.ts`,
  `mcp/server.ts`, `mcp/skills_extension.ts`,
  `mcp/tools/get_skill_tool.ts`, `mcp/tools/get_skill_set_tool.ts` and
  `retrieval/search/response.ts`.
- [`package_workflows.ts`](./package_workflows.ts): `readPackageWorkflows`,
  `workflowsToWire`, `adoptWorkflows`, `servedContentShas`, and the
  `ServedWorkflows` type. Used by `service/package/package.ts`,
  `service/package/load/package_load_worker.ts`, `protocol.ts` and
  `served_content_sha.ts`, and `controller/watch-mode.controller.ts` (the
  `watched` paths).
- [`skill_files.ts`](./skill_files.ts): one skill directory's file list and
  bounded reads. Used by `controller/skill.controller.ts`, `mcp/server.ts`,
  `mcp/skills_extension.ts` and `mcp/tools/get_skill_tool.ts`.
- [`build_skills_bundle.ts`](./build_skills_bundle.ts): the `BundledSkill`
  type (used by `mcp/server.ts` and `mcp/tools/get_skill_tool.ts`), and a
  script run by hand to regenerate the bundle.

## Domain model

A **skill** is a directory with a `SKILL.md` (frontmatter `name` and
`description`, then Markdown) and the files it lists. A **skill set** is a
named folder of skills. A **workflow** is a named brief (an instructions
`.md`) plus the skill sets it lists. Each is a property of one loaded package
version (a Copy, in
[server-domain.md §1.1](../../../../../docs/design/server-domain.md#11-the-tree-sd-k-d1)),
read in the package-load worker and held for that Copy's life.

- **`BundledSkill`** ([`build_skills_bundle.ts`](./build_skills_bundle.ts))
  is a catalog entry: the name, the frontmatter as JSON, a manifest of every
  file (path to digest and size) and the Markdown bodies outside `assets/`.
  `BUNDLED_CATALOG` and `BUNDLED_SKILL_NAMES` are read once from the committed
  bundle. The worker receives only the names, so it never imports the bundle.
- **`SkillSet`** ([`package_workflows.ts`](./package_workflows.ts)) is
  identified by its manifest key. It holds a normalized package-relative
  `path`, its `overrides` (read on `default` only), its skills (`SetSkill`)
  and its findings. Its `digest` is a sha256 over each served file's path and
  sha plus the `overrides`, in the preimage `docs/packages.md` gives, so a
  client can recompute it.
- **`PackageWorkflow`** holds its instructions (path and text, up to 16 KiB),
  its listed sets in manifest order, its shadowing findings and its
  `definitionSha`.
- **`ServedWorkflows`** is everything the main thread holds for one package:
  the sets and workflows by name, the warnings, the `watched` paths (each
  set's folder and each instructions file), `skillsDirNotRead`, and either a
  `declarationRefusal` or `unavailable`. The worker's form,
  `PackageWorkflows`, adds `contentShas`, the sha of every file the serving
  identity covers. `servedContentShas` throws if a served path has no sha, so
  the hash cannot silently miss a file.
- **`ServedSkill`** is one skill as readers see it: its catalog entry plus a
  `read(path)` that never joins a caller's path onto the filesystem. Inline
  Markdown is answered from the text read at load. A listed file is re-read
  from disk and checked against its listed sha, and answers `changed` if it
  moved.

**Lifecycle.** At load, `readPackageWorkflows` walks the declaration in the
worker. It never throws. A wrong set or workflow is left out with a warning
and the rest still serve, because skills must not take a model offline. A
walk that cannot finish is `unavailable`, which no reader may take as "no
skill sets". Every set is read against its own caps (64 skills, 256 KiB of
inline Markdown, 200 listed files and 4 MiB of them). The listed files are
charged to one 8 MiB package budget, `default` first and then in name order;
a set that would cross it is refused whole. `workflowsToWire` carries the
result across the worker boundary, and `adoptWorkflows` rebuilds each
skill's reader over the package path on the main thread. The result is
immutable for the Copy's life; a reload produces a new one.

**Resolution** (`resolveSkills`). The skills in force for a package are the
bundled list, in bundled order, plus the `default` set's new names. A
`default` skill named like a bundled one replaces it only when `overrides`
lists the name. Nothing is merged, and each entry carries `origin`
(`bundled` or `package`). The set and workflow routes serve every set whole,
whatever `overrides` says.

## Architecture

| File                                                 | Holds                                                                                                                         |
| ---------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| [`package_workflows.ts`](./package_workflows.ts)     | The declared skill sets and workflows: walk, caps, budget, findings, digests, content shas, wire form, `packageSkill` readers |
| [`package_skills.ts`](./package_skills.ts)           | The bundled catalog, `resolveSkills` (bundled vs `default`), and the API views of sets and skill files                        |
| [`skill_files.ts`](./skill_files.ts)                 | One skill directory's file list: `.skillignore`, never-shipped and reference rules, bounded reads                             |
| [`frontmatter.ts`](./frontmatter.ts)                 | `SKILL.md` frontmatter: a bounded YAML parse with a line-read fallback and the name rule                                      |
| [`build_skills_bundle.ts`](./build_skills_bundle.ts) | The script that writes `skills_bundle.json` from the repo's `skills/`                                                         |
| [`skills_bundle.json`](./skills_bundle.json)         | The committed bundle (generated; `skills_bundle.spec.ts` fails when it drifts from `skills/`)                                 |

`data_app_kit_*.spec.ts` test the data-app kit under
`skills/malloy-html-data-apps/assets/`, not this directory's code.

**Bounds.** Frontmatter YAML is capped at 4 KiB and 256 nodes. The
skill-directory walk is capped at depth 8 and 1000 entries, `.skillignore` is
capped in size and pattern complexity, and files are opened without
following links. Replies step down to fit the host's tool-result limit
(`fitsReply`).

**Concurrency and persistence.** No locks: the values are immutable once
adopted, and a reload replaces them with its Copy. Nothing is written; the
directory reads package files and the committed bundle.

**Dependencies in:** `compare_text.ts`, `constants.ts`,
`package_relative_text.ts`, `utils.ts`, the API types,
`service/core/package_revision.ts` and `service/address/digest.ts`.

**Dependencies out:** see Interface.

**Rule:** [`skill_files.ts`](./skill_files.ts) imports only Node built-ins,
`ignore` and `compare_text`, so `build_skills_bundle.ts` can run outside the
server.

## Where to start reading

1. [`docs/packages.md`, "Skill sets and workflows"](../../../../../docs/packages.md#skill-sets-and-workflows): the contract.
2. [`package_skills.ts`](./package_skills.ts): the bundled catalog and `resolveSkills`.
3. [`package_workflows.ts`](./package_workflows.ts): start at `readPackageWorkflows`.
4. [`skill_files.ts`](./skill_files.ts): what a skill's file list holds.
