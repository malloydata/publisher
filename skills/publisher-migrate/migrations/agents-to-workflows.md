<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# agents-to-workflows: skill sets and workflows replace package agents

| | |
| --- | --- |
| id | `agents-to-workflows` |
| since | 0.18.9 |
| kind | breaking: `agents` and a root `skills/` folder are no longer read; the package loads with a warning and serves no package skills |
| applies to | each package's `publisher.json`, `agents/` and `skills/` folders |

From 0.18.9 a package declares `skillSets` and `workflows` in its `publisher.json`. The `default` skill set is the package's own skills. A manifest that declares `agents` loads with the warning `package-agents-not-read`; a root `skills/` folder that no declared set is at or under loads with `package-skills-dir-not-read`. A published version is immutable: one with a root `skills/` serves no package skills until it is republished with the declaration below.

## Detect

For each package in scope:

1. **A root `skills/` folder** holding `<skill>/SKILL.md`, with no `skillSets` entry whose `path` is `skills` or a folder above it.
2. **A skill named like a bundled skill:** a folder under that `skills/` (or under the `default` set's path) named like a skill this release bundles (`malloy-*`, `eval-*`, `publisher-*`).
3. **`agents`** in `publisher.json`, and the `agents/` folder it uses: each agent's task files, its standing `instructions`, and its own `skills/<x>/` folders.

Report each with its file.

## Fix

1. **Root `skills/` (one line).** Add to `publisher.json`:

   ```json
   "skillSets": { "default": { "path": "skills" } }
   ```

   No file moves. Every file of a skill is now served, so check with the user that nothing private sits in a skill folder; a `.skillignore` at the skill's root leaves files out.
2. **A skill named like a bundled skill (needs you).** It replaces the bundled skill only when `default` lists it in `overrides`: `"default": { "path": "skills", "overrides": ["<name>"] }`. Ask whether it should replace the bundled one; otherwise rename its folder and the `name` in its `SKILL.md` frontmatter, which must match.
3. **`agents` (needs you).** For each agent:
   - Each task file becomes a workflow named after it, with the file as its instructions: `weekly-report.md` becomes `"workflows": { "weekly-report": { "instructions": "workflows/weekly-report/instructions.md" } }`, and the file moves there.
   - Its standing `instructions` become a skill: a `SKILL.md` with frontmatter `name` (the folder's name) and a one-sentence `description` of when to read it, then the old text. Ask the user for the description. Put it in a skill set the agent's workflows list (`"skillSets": ["<set>"]` on each workflow), or in `default` if it must reach every session.
   - Its own `skills/<x>/` folders move into that set.
   - Drop `schedules`, `budget` and `model`: nothing reads them. A recurring job needs a scheduler of its own that fetches the workflow.
   - Delete the `agents` key and the `agents/` folder.

   Names are 1 to 64 lowercase letters, digits and single hyphens. A package declares at most 32 sets and 64 workflows; a workflow lists at most 8 sets, and its instructions are one `.md` file of at most 16 KiB.

## Verify

Every package in scope declares `skillSets` (and `workflows` where it had agents), and has no `agents` key. With the user's agreement, run the target release's `--check`: no `package-agents-not-read` or `package-skills-dir-not-read` warning.

## More

[Migrating from agents and a root `skills/`](https://github.com/malloydata/publisher/blob/main/docs/packages.md#migrating-from-agents-and-a-root-skills)
