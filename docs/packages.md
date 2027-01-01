<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The package format

> What this is: what a Malloy Publisher package is on disk. The files, the `publisher.json`
> manifest fields, where a package's data comes from, and how a package gets served. For the
> server's own config file, see [configuration.md](configuration.md); for running a server, see
> [deployment.md](deployment.md).

## A package is a directory with two files

A package is a directory holding a `publisher.json` manifest and at least one `.malloy` model.
That is the whole format. Data files sit alongside the models:

```
sales/
  publisher.json        # the manifest ({} is valid)
  sales.malloy          # a Malloy model
  data/
    sales.csv           # data the model reads through the built-in duckdb connection
```

A working minimal pair:

```json
{ "name": "sales", "description": "Sales by region" }
```

```malloy
source: sales is duckdb.table('data/sales.csv') extend {
  measure: total_rows is count()

  view: by_region is {
    group_by: region
    aggregate: total_rows
  }
}
```

The manifest must exist and parse as JSON: a directory without a `publisher.json` is not a
package, and a manifest that fails to parse fails the package load. Beyond that, every field is
optional; `{}` is a valid manifest.

One filename is special. If the package root holds an `index.malloy`, that file is the package's
published surface: listings return it and whatever it `export`s, the other models become building
blocks, and a direct query against a source it does not export is refused. It is the
no-configuration way to curate a package, and it stays entirely optional. See
[discovery-and-access.md](discovery-and-access.md).

## The manifest: publisher.json

The fields the server reads:

| Field              | Purpose                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `name`             | Conventionally the package's name, but the server never surfaces it: the registered name (config entry or API call) wins in API URLs and responses.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           |
| `description`      | Shown in the Publisher UI and in API responses.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| `explores`         | **Deprecated, still honored.** Names the files whose exports are the surface; those files are listed and queryable. A tagged report listed here reads the surface and adds nothing to it. Every use gets a load warning: an `index.malloy` that imports those files replaces it. Reports never need to be listed. See [discovery-and-access.md](discovery-and-access.md).                                                                                                                                                                                                                                                                                                                                     |
| `queryableSources` | `"declared"` (the default) or `"all"`. Deprecated. `"declared"` does nothing, and writing it gets a warning. `"all"` still works with no warning, because nothing replaces it: the surface then decides listings only, and every source stays queryable by name. Use it to hide an `#(authorize)`-gated source from listings while authorized callers still query it. See [discovery-and-access.md](discovery-and-access.md).                                                                                                                                                                                                                                                                                 |
| `materialization`  | Persisted-source build policy (`schedule`, `freshness`, `scope`). Package root only. Its `queryMetadata` is deprecated; declare `queryMetadata` at the root. See [materialization.md](materialization.md).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `scope`            | Deprecated at the root: declare it as `materialization.scope`. `"package"` (the default) or `"version"`. Any other value fails the package load.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `skillSets`        | Named skill sets the package declares, keyed by set name: `{ path, description?, overrides? }`. Its `default` set holds the package's own skills. See [Skill sets and workflows](#skill-sets-and-workflows). |
| `workflows`        | Named workflows the package declares, keyed by workflow name: `{ description?, instructions, skillSets? }`, where `skillSets` lists set names. See [Skill sets and workflows](#skill-sets-and-workflows). |
| `retrieval`        | How `get_context` searches and indexes this package: `fcj` (the engine's settings, such as `judge` and `values`), `sourceSummary` (`{ "enabled": "auto" \| true \| false }`), and `prompts` (a file path inside the package for each of `judge`, `docParts`, `questions`, `sourceSummary`). Any other key under `retrieval`, or an invalid value, fails the package load (`engine` among them), except `representation`, `keyphrases`, `refine`, `rerank`, `sourceMatch` and the prompts `keyphrase`, `refine`, `rerank` and `sourceMatch`: those no longer do anything, are ignored, and are named in the package's `warnings`. See [configuration.md](configuration.md#package-settings-retrieval-in-publisherjson). |

Unknown top-level keys are ignored and preserved, except `freshness`, which fails the package load
(`freshness-key-unknown`, from 0.33.0): the package's default is `materialization.freshness`
([freshness.md](freshness.md)). Inside `retrieval` they are not ignored: an unknown key fails the
package load with a message naming the valid ones. `version` is read when the package is published
from a location (`POST …/packages` with a `location`): it numbers the immutable version that publish
creates, and a publish without one is refused. A package in `publisher.config.json` is published
the same way, unless its environment is watched (`--watch-env`), which serves it from its source
directory and ignores it. See [package-versions.md](package-versions.md). (One more field, `manifestLocation`, exists for orchestrated
control-plane deployments; a locally authored package never needs it. It is deprecated and goes
away with the package `PATCH` that writes it: bind a version's build manifest with
`PUT …/versions/{v}/manifest` instead. See [#1540](https://github.com/malloydata/publisher/issues/1540).)

<a id="agents"></a>

## Skill sets and workflows

A package can declare **skill sets** (folders of skills, each read once and served by name) and **workflows** (named jobs its author wrote: a Markdown brief plus the skill sets to use). Publisher parses and serves both. It does not run a workflow. A client adopts one by fetching it (`get_workflow`, or `GET …/packages/{pkg}/workflows/{name}`) and following it in its own session, with its own tools and permissions; the bundled `malloy-run-workflow` skill is the recipe, and `malloy-define-workflow` covers writing a definition. Adopt a workflow only when the user names it: nothing advertises one in discovery. The skill set named `default` is the exception: its skills are the package's own skills ([below](#the-default-skill-set)).

The shortest package declares one set, `default`, at a folder of skills:

```
publisher.json
skills/
  margin-rules/
    SKILL.md
```

```json
{
  "name": "storefront",
  "skillSets": { "default": { "path": "skills" } }
}
```

`skills/margin-rules/SKILL.md` is a complete skill. `name` equals the directory's name, `description` is one sentence saying when to read it, and the body is what the agent reads:

```markdown
---
name: margin-rules
description: Use when a question involves margin, so net revenue is not mistaken for gross.
---

Margin is net revenue less cost, never gross revenue less cost. `margin_pct` in `orders.malloy` already does this; use it.
```

A package adds a named set and a workflow that lists it. A set's name is its key in `skillSets`, whatever its folder is called:

```json
{
  "name": "storefront",
  "skillSets": {
    "default": { "path": "skill_sets/default", "description": "House conventions" },
    "analyst": { "path": "skill_sets/analyst" }
  },
  "workflows": {
    "weekly-report": {
      "description": "Writes the weekly storefront report as the analyst",
      "instructions": "workflows/weekly-report/instructions.md",
      "skillSets": ["analyst", "default"]
    }
  }
}
```

The [storefront example](../examples/storefront) is laid out this way, with its `default` set overriding one bundled skill.

| Key under `skillSets.<name>` | Meaning                                                                                                                                                                                                                              |
| ---------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `path`                       | Required. A package-relative folder whose subfolders are skills (`<path>/<skill>/SKILL.md`). `skills` reads the root `skills/` folder.                                                                                                |
| `description`                | Optional. A non-empty line saying what the set holds.                                                                                                                                                                                |
| `overrides`                  | Optional. Up to 64 distinct skill names, read only on `default`, where it lets a skill of that name replace the bundled skill of the same name ([below](#the-default-skill-set)). A bad value reads as empty and adds one `skill-finding`; on any other set a non-empty `overrides` is ignored, with one `skill-finding`.        |

| Key under `workflows.<name>` | Meaning                                                                                                                                                  |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `description`                | Optional. A non-empty line saying what the workflow is for.                                                                                              |
| `instructions`               | Required. Package-relative path of a `.md` file: the brief the workflow works from. At most 16 KiB.                                                      |
| `skillSets`                  | Optional. At most 8 distinct names of declared sets, in the order an installer reads them.                                                               |

A set's and a workflow's name is its key: 1 to 64 characters of lowercase letters, digits and single hyphens. A workflow named `default` is an ordinary workflow. A set that two entries declare at one folder is refused, both of them, and a set declared twice under one name keeps its last entry, because JSON collapses duplicate keys.

**Strict allowlist.** A set or workflow with a key this server does not know is refused, because a key it does not understand might limit it, and an unknown key never runs. `tools`, `mcp-servers`, `hooks`, `permission-mode`, `model`, `budget` and `schedules` are not part of either schema, so they are refused too: a declaration never names a tool or a permission. A skill file in a set can still carry such keys in its frontmatter, which is what the install rule below is for. A key starting `x-` is ignored, for notes and tool metadata.

**Bundled names.** The `malloy-` and `eval-` prefixes belong to the skills this server bundles, and a future bundled skill may take any name under them, so pick names outside both. A package skill that takes a bundled name needs `overrides` on `default`, or a rename.

A client reads both kinds two ways, with the same bytes and the same `source` shas:

- `get_skill_set` with `scopes` alone lists the sets (`name`, `description` and `digest`). With `skill_set` it returns that set whole: each skill file as `{relative_filepath, file_contents}` (a `SKILL.md` entry also carries its `name` and `description`), its listed files in `assets`, its own `warnings` and `source`. `skills: "summary"` lists each inline file's `relative_filepath`, `bytes` and, for a `SKILL.md`, its `name` and `description`, and `skill_path` reads one file by its `<skill>/<file>` path.
- `get_workflow` with `scopes` alone lists the workflows (`name`, `description`, `skillSetNames`). With `workflow` it returns the definition: `instructions`, every listed set exactly as `get_skill_set` returns it, the workflow's `warnings` and `source`. A reply over the host's 35,000-character tool-result limit comes back as the summary view, which leaves out file text and the listed files and says where to get them; when even that is too large, as the instructions and each set's `name` and `digest`; and when that is too large, as the workflow's `name` and `source` with a message and no content. `get_skill_set` steps down the same way without instructions. REST has no such limit.
- `GET …/packages/{pkg}/skill-sets` lists, `…/skill-sets/{name}` reads one (`?skills=full|summary`), and `…/skill-sets/{name}/skills/{path}` reads one file by its `<skill>/<file>` path (`<skill>/` reads that skill's `SKILL.md`). `GET …/packages/{pkg}/workflows` lists and `…/workflows/{name}` reads one (`?skills=full|summary`). Pass the `source.versionId` of a read as `?versionId=` on the next, so each read answers from the version the definition did.

**Installing a skill set.** A `SKILL.md` arrives exactly as written, frontmatter included, and no route strips a key from it. An installer writes only `name` and `description` into the installed file's frontmatter, taken from the entry's fields (the description JSON-quoted, left out when the entry has none), then the text after the file's own frontmatter (the `---` block that opens line 1, after one byte-order mark, with CRLF read as LF), and names any other frontmatter key the file carried (`allowed-tools`, `hooks`) to the user. The bundled `malloy-run-workflow` skill does exactly this and never overwrites a skill the user already has. See [Security posture](security-posture.md) for why the rule matters.

### The default skill set

The set named `default` holds the package's own skills. Its skills, beside the bundled ones, are what `get_skill`, `get_context` and the `…/skills` routes advertise to every session on the package, with no one naming a workflow. A package that declares no `default` set has no package skills. Put guidance in `default` only when it applies to every use of the package (what a measure counts, vocabulary, house rules); guidance for one job belongs in a workflow's `instructions` and the set it lists.

**`overrides` decides one thing.** A `default` skill named like a bundled skill is served in the bundled skill's place only when `default`'s `overrides` lists the name; otherwise the bundled skill is served and the package's copy stays out of `get_skill`, `…/skills` and `get_context`. That is the only place `overrides` changes what Publisher serves. A set read (`get_skill_set`, `…/skill-sets/{name}`) and a workflow read serve the set whole, the overriding skill included, whatever `overrides` says. An unlisted bundled name gets a `skill-finding` on its set naming the fix. Only `default` can replace a bundled skill, so in any other set a skill named like one gets a finding that says to rename it, and its `overrides` is ignored. Every entry carries an `origin` (`package` or `bundled`) saying which one you are reading. Credible's agent keeps its platform copy of a bundled skill and skips a package skill of that name, so a package that must behave the same in both gives its skill a name no bundled skill has.

### Skill sets

A set is a folder whose subfolders are skills (`<set path>/<skill>/SKILL.md`). Any folder inside the package works, so `"analyst": { "path": "analyst" }` with `analyst/<skill>/SKILL.md` is the shortest layout, and `"path": "skills"` reads a root `skills/` folder. By convention a package with several sets keeps them at `skill_sets/<set>/`.

- Every declared set is read once per load, watched, and served at its own route, whether or not a workflow lists it. A set is served whole or refused whole, and its served content depends only on its own files and declaration.
- Several workflows can list the same set; each serves the same bytes.
- A skill name that two sets of one workflow both hold is in both sets, each served whole, and the workflow's `warnings` carry a `skill-shadowed` finding. An installer keeps the first-listed set's copy.
- A folder that holds a `SKILL.md` itself is a skill, not a set. Declaring it loads nothing and gets the finding "this is a skill, not a skill set"; declare its parent folder instead (a skill at the package root's top level has no parent to declare: move it into a folder and declare that folder), or, if its subfolders are the skills, remove its `SKILL.md`.
- A `publisher.json` at or above a set's root (the package's own at its root does not count) refuses the set, because it would make the folder a second package root. One inside a skill (at the skill's root, in `reference/` or `references/`, or below `assets/`) sets that skill aside with a finding; one elsewhere in a skill only skips that file. One inside a dot-named directory is not read, and neither is one under `assets/node_modules/` or `assets/__pycache__/` or at a path over 200 characters, since nothing serves those.

Skills are read with the rules in [Skills](#skills). Each set is measured on its own, and every limit is in the [Budgets](agent-skills/authoring-skills.md#budgets) table. The package-wide cap on listed files is charged set by set, `default` first and then in name order; a set that would cross it is refused whole, and so is every workflow that lists it.

### A broken set or workflow never fails the package

Publisher never takes a package offline for a skill set or workflow mistake. What breaks decides how much is lost. Each finding is in the package's load warnings, with a `code` and a `subject`, and a set's own findings also travel on that set (`SkillSet.warnings`) and a workflow's shadowing findings on the workflow. Most end with a `Fix:` line saying what to change. These do not: a skipped file (it names the file and says why), a skill set aside by an `assets/` rule or by a `publisher.json` inside it (the reason says what to remove), a problem with a skill's own `.skillignore` or a walk bound it reached, or a directory it could not list (each says what was left out), a Markdown file listed instead of inlined, and the lines counting the findings or skipped files a set leaves unnamed.

| `code`                   | `subject`        | What it says                                                                                                                                                                                                                                                   |
| ------------------------ | ---------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `workflow-not-served`    | the workflow's name | The workflow's own declaration is refused, or it lists an undeclared or refused set; `message` is the refusal.                                                                                                                                              |
| `skill-set-not-served`   | the set's name   | The set's declaration is refused (a key, a path, a description, a duplicate path), or it would cross the 8 MiB package cap; `message` is the refusal.                                                                                                          |
| `skill-shadowed`         | the workflow's name | Two of its sets hold a skill of one name. Both are served whole; an installer keeps the first-listed set's copy. At most 20 are named per workflow, then one line counts the rest. Also on `Workflow.warnings`.                                                                                                              |
| `skill-file-skipped`     | the set's name   | A served skill has a file of its directory left out: a reserved name, a link, a file over a limit, a file `get_skill` may not return whole. Also on `SkillSet.warnings`.                                                                                    |
| `skill-finding`          | the set's name   | One of these, a closed list: a skill that is not served, a skill served with a gap (no `description`, frontmatter read line by line), a folder that is a skill and not a set, a set with no skills or past its 64-skill cap, a bundled name not in `overrides`, a bad `overrides` value, an `overrides` name that matches no skill the set serves, an `overrides` on a set that is not `default`, a Markdown file listed instead of inlined. Also on `SkillSet.warnings`. |
| `skill-sets-not-served`  | none             | The walk could not finish, or the declaration could not be read at all or names more than 100 sets or workflows (below): no set or workflow is served until the package reloads.                                                                                                                                                                     |

A set's findings are published once however many workflows list it. Each refused workflow and each refused set is also logged once per load at `warn`, with the package name, the workflow or set name and the code.

- **A workflow is refused** (not served; `Workflow '<name>' is not served: <why>`): a bad name, a key Publisher does not know, an entry that is not an object, an empty `description`, an `instructions` file that is missing or not `.md`, over 16 KiB, outside the package, a link loop or a name too long, or under a nested `publisher.json`, a bad `skillSets` list (not a list, more than 8, a name listed twice, a name no set declares, or a set that is refused). Other workflows, the sets and the models keep serving.
- **A set is refused** (not served; `Skill set '<name>' is not served: <why>`): a bad name, a key Publisher does not know, a `path` that is missing, a link loop or a name too long, a file, outside the package, or holding or sitting under a nested `publisher.json`, an empty `description`, a path another set also declares, or a set that would take the package past 8 MiB of listed files. Every workflow that lists it is refused too.
- **The whole declaration is refused**: `skillSets` or `workflows` is present and not an object, there are more than 32 sets or 64 workflows, or the two together are over 1 MiB or too deeply nested. Then every set name and every workflow name answers `*_NOT_SERVED`, with the message that says why. When a count refused it, each declared name (the first 100 of each kind) has its own `skill-set-not-served` or `workflow-not-served` warning, and past 100 of a kind one `skill-sets-not-served` follows them; when the declaration could not be read at all (not an object, too large or too deeply nested) the one warning is a `skill-sets-not-served`, with no subject.
- **The walk cannot finish** (nothing is refused, and nothing is served until the package reloads): a skill set folder or an `instructions` file that exists but cannot be read (`EACCES`, `EIO`), a package path that no longer resolves, or a walk that throws. The models still load, one `skill-sets-not-served` warning names the cause, every workflow route and every set route answers 409 `SKILL_SETS_UNAVAILABLE` with the reason, and so do `get_workflow` and `get_skill_set`. The skills routes and scoped `get_skill` answer 409 too when the package declares a `default` set, even for a bundled skill's name, because a `default` skill can replace a bundled one and the walk that would say so did not finish (without a `default` set the bundled skills serve as usual). `get_context` does not answer 409: it lists no package skills, and its skill note says the package's guidance could not be read. A name the manifest never declares, or declares and Publisher refuses for what the author wrote, is still a 404, with its `reason`. Fixing the cause and reloading serves everything again.
- **One skill is skipped** (the set still serves, with a finding on it): a `SKILL.md` that cannot be read or is not UTF-8, a frontmatter `name` that is not its directory name, a `SKILL.md` that would take the set's inline Markdown past 256 KiB, a `publisher.json` inside the skill, a skill directory whose name has a control character, `..` or a character outside `[A-Za-z0-9_][A-Za-z0-9._-]*`, a directory that differs from another skill's only by case (the second is skipped), a skill whose `assets/` the search for a `publisher.json` cannot finish within the set's 10,000-entry budget (it counts every entry it lists, and sets aside the skill that runs it out and each later skill of the set with anything under `assets/`), or a strict finding under `assets/` (a link, a link out of the skill, `..` or two names that differ only by case, a `SKILL.md`). A file that `.skillignore` or a walk budget hides is never looked at, so a `SKILL.md` below `assets/` that either one hides sets nothing aside; a `publisher.json` is the exception, found whether or not `.skillignore` matches it.

A 404 from a set or workflow route says why. `GET …/skill-sets/{name}` and `GET …/skill-sets/{name}/skills/{path}` carry a `reason`, and so does `get_skill_set`'s reply (with `skillSet: null`), when the set is not found: `SKILL_SET_NOT_SERVED` when the manifest declares it and Publisher refuses it (the message is the refusal, the text of its `skill-set-not-served` warning), and `SKILL_SET_NOT_DECLARED` when the manifest declares no set of that name. The workflow routes and `get_workflow` do the same with `WORKFLOW_NOT_SERVED` and `WORKFLOW_NOT_DECLARED`. A served set with no file of the path asked for is a 404 with no `reason`.

A skill with no `description` is served but flagged, since nothing tells a caller when to read it.

### Migrating from agents and a root `skills/`

Package agents are gone: the `agents` key, its schedules, budget and model, tasks, `get_agent` and the `…/agents` routes. A manifest that declares `agents` loads with a warning that points at this section. A root `skills/` directory is no longer read on its own either. A package with one that no declared skill set is at or under loads with a warning that names the one-line fix below. A published version is immutable, so a version with a root `skills/` serves no package skills on this release until it is republished with that declaration. Both warnings carry a code (`package-agents-not-read`, `package-skills-dir-not-read`), and each load that hits one is counted in `publisher_deprecated_usage_total` (features `agents` and `skills_dir`). The count is of loads, not packages. Before you upgrade, find the affected packages by scanning stored packages for an `agents` key in `publisher.json` or a root `skills/` folder; after it, the two codes on a package's `warnings` name each one.

The quickest migration of a root `skills/` moves no file: add `"skillSets": { "default": { "path": "skills" } }` to `publisher.json`. The folder must hold `<skill>/SKILL.md`. Two things differ from the old root read. A skill named like a bundled skill replaces it only if `default`'s `overrides` lists the name, so list each one that should. And every file of a skill is served now, so keep anything private out of a skill folder, and use a [`.skillignore`](#which-files-a-skill-holds) at its root to tidy what is served. The steps below also move files into the `skill_sets/<set>/` layout.

**Always-on guidance becomes on-demand.** An agent's `instructions` reached every session on the package. A skill is read when its `description` matches the job, and a workflow's `instructions` only when a user names the workflow, so guidance moved into a skill is no longer always on. Guidance that must still reach every session goes in a skill of the `default` set, which every session on the package sees listed, with a `description` that says it always applies; guidance for one named job goes in that workflow's `instructions`.

To migrate a package:

1. Each old agent task becomes its own workflow, with the task file as `instructions`. A task's name is the workflow's name (`weekly-report.md` becomes `workflows.weekly-report`); move the file to `workflows/<name>/instructions.md`. An agent that had no tasks has no workflow to declare; see the walk-through below.
2. An old agent's standing guidance (its `instructions`) moves into a skill, in a set of its own (`skill_sets/<set>/<skill>/SKILL.md`, declared under `skillSets`), with a one-sentence `description` saying when to read it. The agent's own `skills/<x>/` folders move into that set too. List the set in each workflow that needs it.
3. Root `skills/<x>/` move to `skill_sets/default/<x>/`, and `default` is declared at that folder. Declaring `"default": { "path": "skills" }` instead keeps the folder where it is.
4. Drop `schedules`, `budget` and `model`. Nothing runs a workflow on a schedule, and nothing sets a model or a budget. A recurring job needs a scheduler of your own that fetches the workflow.
5. Delete `agents/` and the old root `skills/` in the same change, unless `default` declares `skills`.

An agent that had no tasks, only standing `instructions` and perhaps `skills/<x>/` folders of its own, migrates to the `default` set:

1. Its `instructions` file becomes `skills/analyst-guide/SKILL.md`: frontmatter with `name: analyst-guide` and a one-sentence `description` saying when to read it, then the old text as the body.
2. Its own `skills/<x>/` folders move beside it, under `skills/`.
3. Declare `"skillSets": { "default": { "path": "skills" } }`, and delete the `agents` key and `agents/`.

What the agent used to get on every session it now gets when `analyst-guide`'s `description` matches the job.

### What a digest covers

Three hashes pin what a client read. `sourceContentSha`, in the package's serving state (`GET …/packages/{pkg}/status`), covers the models, the `skillSets` and `workflows` declaration, every file a served set or workflow reads, as written, and each applied `.skillignore`; a `version` bump or another manifest key does not move it. A set's `digest` (`sha256:<hex>`) covers each served file's path and as-written SHA-256 (inline and listed alike) and the set's sorted `overrides`, which `SkillSet.overrides` serves, so a client can recompute it from the reply ([the preimage](#the-digests-preimage) is below); an applied `.skillignore` moves it only through the files it leaves out. It does not cover the set's name, path or description, so two sets with the same content have the same digest, which makes it safe as a cache key. A set read returns exactly what its `digest` covers. A workflow's `definitionSha` (`sha256:<hex>`) covers its name, its description, the SHA-256 of its instructions and each listed set's name and `digest`, in order. That `default` is always selected is each consumer's rule and not Publisher's, so `default` is in a workflow's `definitionSha` only when the workflow lists it. Editing one set leaves every other set's `digest` alone, and a workflow's `definitionSha` moves only when the workflow or a set it lists changes. A change the served text does not carry cannot exist now that a `SKILL.md` is served as written: every byte of it moves the `digest`. `GET …/skill-sets/{name}` returns the `source` shas, and `GET …/workflows/{name}` returns them with `definitionSha` as well. A set's or workflow's content address carries the `sha256:` prefix, so a pin is one spelling; `sourceContentSha` and a listed file's `sha256` stay bare hex, the latter as `sha256sum` prints it.

#### The digest's preimage

A set's `digest` is `sha256:` and the lowercase hex SHA-256 of the UTF-8 bytes of this JSON text, which a client builds from a full set read (not `skills=summary`, which carries no file text):

```json
{"overrides":["analyst-guide"],"skills":[{"files":{"SKILL.md":"sha256:<hex>","references/glossary.md":"sha256:<hex>","scripts/check.py":"sha256:<hex>"},"name":"analyst-guide"}]}
```

- **Shape.** Two keys, `overrides` and `skills`, and in each skill `files` and `name`, with every object's keys in ascending UTF-16 code-unit order (`files` keyed by path in that order too). It is compact: no space after a comma or colon. Strings are escaped as JavaScript's `JSON.stringify` does: `"` and `\` with a backslash, a control character below U+0020 as `\b`, `\t`, `\n`, `\f`, `\r` or `\u00xx` in lowercase hex, and every other character, non-ASCII included, as itself. A Python client gets this from `json.dumps(value, separators=(",", ":"), ensure_ascii=False, sort_keys=True)`, which orders keys by code point and so differs only for a path with a character outside the Basic Multilingual Plane.
- **`skills`.** One entry per served skill, in ascending order of `name`, which is its directory name. A skill's files are the set read's inline files (`skills`) and listed files (`assets`) whose `relative_filepath` starts with `<name>/`.
- **`files`.** Each of those files, keyed by its `relative_filepath` without the leading `<name>/`. The value is `sha256:` and the file's as-written SHA-256: for an inline file, the SHA-256 of the UTF-8 bytes of its `file_contents`; for a listed file, its `sha256`, which is bare hex on the wire and takes the prefix here.
- **`overrides`.** The set's `overrides` as served, sorted; `[]` when the read carries none.

## Skills

A skill is a directory with a `SKILL.md` in the [agentskills.io](https://agentskills.io) format (a `name` and `description` in the frontmatter, then the body). A skill is its whole directory: the spec's `scripts/`, `references/` and `assets/` folders, and any other file under it, are part of the skill, and the body names them by paths relative to the skill root. A package's skills live in its skill sets, and the `default` set's are served next to the bundled skills, scoped to that package, so an agent learns how to work with this package's data from the package itself:

- `get_skill(skill_name, path)` reads any file of a skill by its path, for example `references/joins.md` or `scripts/check.py`. `path` defaults to `SKILL.md`. Reading `SKILL.md` also returns the parsed `frontmatter` and `files`, every file of the skill as `{relative_filepath, bytes}`, which is the skill's served set unless the reply says some entries were cut to keep it under the 35,000-character tool-result limit. A binary file answers with its `bytes` count and a message, never its content. The reply's `skill` names its file `relative_filepath`, as `files` does.
- `GET …/packages/{pkg}/skills` lists the skills and `…/skills/{skill}` reads `SKILL.md`. `content` is the file as written, frontmatter included, with nothing appended. A package skill's other files have one REST read, the set route `GET …/skill-sets/{set}/skills/{skill}/{file}`, and the `default` set's skills are read at `…/skill-sets/default/skills/…`; a bundled skill's other files are read only through `get_skill`. A listed file (not Markdown, or Markdown that was listed) that changed on disk since the package loaded answers 404 until the package reloads; inline Markdown is served from the text read at load.
- The set and workflow reads (`get_skill_set`, `get_workflow`, `…/skill-sets/{set}`, `…/workflows/{name}`) carry the same skills per set, and a `SKILL.md` is served as written there too, byte for byte, with its `name` and `description` also on the entry. A `SKILL.md` therefore has one form everywhere. What a set read adds is whole sets, listed files and a `digest`, and it serves a skill whatever `overrides` says.

Rules for what is served:

- A `default` skill whose `name` matches a bundled skill replaces it for this package only when the `default` set's `overrides` lists the name; otherwise the bundled skill is served. Nothing is merged. Every entry carries an `origin` (`package` or `bundled`) saying which one you are reading. Credible's agent does not replace: it skips such a package skill and keeps the bundled one, so a package that must behave the same in both gives its skill a name no bundled skill has.
- Every file is read through its real path, and one that resolves outside the package is not served, so a link cannot pull in a file from elsewhere on the machine. A link to a Markdown file inside the package is followed, and so is a skill directory or `reference/` folder that is itself a link into the package; any other link is skipped with a warning. A skill set folder that is itself a link out of the package refuses the set, and so every workflow that lists it.
- A skill whose `SKILL.md` cannot be read or is not UTF-8 text, or whose frontmatter `name` differs from its directory name, is skipped with a finding on its set. One with no `description` is served but flagged. A file that breaks a limit is skipped alone, without dropping its skill. Each case is a load warning, and the package still loads.
- The frontmatter is read as YAML 1.2. One that does not parse, repeats a key, is over 4 KiB, expands past 5 times its source plus 10,000 characters, or holds more than 256 values is served as an empty `frontmatter`, with `name` and `description` read line by line and a warning.

### Which files a skill holds

A skill is every file under its directory except these, which never reach an agent:

- Dotfiles and dot-folders (`.skillignore` itself, `.env`, `.DS_Store`, `.git/`, `.claude/`), `node_modules/`, `__pycache__/` and `*.pyc`. No `.skillignore` pattern brings one back. Rename the file (`env.example`) to ship it.
- Whatever `.skillignore` at the skill's root matches. It takes gitignore syntax, matched without regard to case, and only the root file is read. `SKILL.md` stays whatever it says, with a warning.
- A `SKILL.md` below the root, and `CLAUDE.md`, `CLAUDE.local.md`, `AGENTS.md` and `publisher.json` anywhere in the skill, in any case. An agent computer reads those files with authority, so each is skipped with a warning. A `publisher.json` at the skill's root, in `reference/` or `references/`, or below `assets/`, and a `SKILL.md` below `assets/`, set the whole skill aside instead.
- A `.malloy` or `.malloynb` file, which is a model and not skill content.
- A file that breaks a limit (see [the budgets](agent-skills/authoring-skills.md#budgets)), each named in a warning.

`.skillignore` and `.credignore` decide different things:

| | `.skillignore` | `.credignore` |
| --- | --- | --- |
| Decides | What an agent is given: the files a skill lists, hashes, serves and installs | What `cred publish` uploads |
| Sits | At the skill's root, `<set>/<skill>/.skillignore` | At the package root, beside `publisher.json` |
| Dialect | Full gitignore, including `!` to bring a file back | A path or glob per line; refuses `!` |
| Case | Matches without regard to case | Matches without regard to case |

Editing `.skillignore` always moves the package's `sourceContentSha`, and moves the set's `digest` (and the `definitionSha` of every workflow that lists it) only through the served files the edit adds or removes. The file is bounded: at most 16 KiB, 50 patterns of at most 200 characters each and 1,024 together (comments and blank lines are free), and two `*` or `**` segments in a pattern (a run of `**` counts once). Every pattern runs against every path the walk examines, so these, with the walk's entry limits and a limit of 200 characters on a path from the skill's root (an entry past it is skipped with a warning, and a directory past it is not descended), bound the time a skill's walk can take. Ignored entries still count toward the 1,000-entry walk limit, and a Markdown file in `reference/` or `references/` counts toward its 1,000 whether or not `.skillignore` matches it. A pattern past a bound is skipped with a warning, and one that starts with `./` warns because it matches nothing.

**An ignored file is still in the package.** `.skillignore` curates what an agent is given; it is not a way to hide a secret. The file stays in the package copy that Publisher holds and that an agent computer can read, and `.credignore` alone decides what is uploaded. Keep a secret out with `.credignore`, or do not commit it. A skill that another client reads from disk (Claude Code from `.claude/skills`, `npx skills`) is read whole, because those clients do not read `.skillignore`.

To see what a skill holds before an agent does:

- A package skill: `GET …/packages/{pkg}/skills/{skill}`, whose `files` is the served set, or `get_skill` on its `SKILL.md`, which trims `files` past 35,000 characters and says so.
- A set's skills: `get_skill_set` (or `GET …/skill-sets/{set}`) with `skills: "summary"` lists each inline file and, in the full view, each listed file with its size and sha256; `get_workflow` carries the same per listed set.
- The upload: `cred publish --dry-run` lists the files that would be uploaded. That is the upload set, not the skill set.

### Listed files

A skill carries its Markdown inline: `SKILL.md` and every `*.md` file outside `assets/`, at any depth, while they fit the set's 256 KiB inline budget. Every other file of the skill is listed: scripts, templates, data, images, and any Markdown under `assets/`, that does not fit the budget, or that is not UTF-8. Publisher lists each one without its contents, in the set's `assets` (`{relative_filepath, bytes, sha256}`, with the path relative to the set's folder; the summary view leaves `assets` out). It serves a text file on request through the skill-file route (`GET …/skill-sets/{set}/skills/<skill>/<path>`, MCP `get_skill_set` with `skill_path`, or `get_skill` with `path`). A binary file answers with its size and a `message`, never its bytes, so a caller copies it from the package. Listed files never count against the 256 KiB Markdown budget.

Every limit is in one table, [Budgets](agent-skills/authoring-skills.md#budgets). Problems fall in two classes. **Security** problems set the whole skill aside, with a finding on its set naming the file and the fix: a link anywhere under `assets/`, an `assets/` that is itself a link or resolves outside the skill, a nested `publisher.json` or `SKILL.md` under `assets/`, `..` in a name under `assets/`, or two paths under `assets/` that differ only by case. **Everything else** skips that one file, leaves it out of the listing and warns naming the file and the limit: a link elsewhere in the skill, 1 MiB or more, over a file or byte budget, a bad segment name or a path over 200 characters, a Malloy extension, a reserved name, or a walk past the depth or entry limit. A set with a very large skill directory is still served. The caps bound what is listed, not every byte examined: a file under the size cap is read to check it, and each file is read and hashed at most once per load however many workflows share its set; a skipped file is never charged to a budget.

**Trust.** A listed file is copied unread. A script runs as a command in the agent's session, and an asset copied into an app runs with the viewing user's data authority wherever that app opens, previews while it is being built included. Review listed files as code before adopting a workflow that ships them.

## Where the data comes from

Every loaded package automatically gets a DuckDB connection named `duckdb`, rooted at the package
directory. `duckdb.table('data/sales.csv')` works with zero configuration, and so do
`.parquet`, `.json`, `.ndjson`, and `.xlsx` files read the same way. Relative paths resolve
against the package root. It is also the default connection, so a model that names no connection
gets it.

There is no preprocessing step for any of these: DuckDB reads them in place, so a file never needs
converting to CSV, and inspecting one with a script instead of querying it is always the slower
path. JSON carries no schema, so a value written as `"90"` arrives as a string where CSV would
infer a number; cast it in the source with `::number`. Anything needing read options (an Excel
sheet name, a JSON format hint) goes through `duckdb.sql("""SELECT * FROM read_json_auto(...)""")`
instead of `table()`.

A package cannot declare its own warehouse connection. Connections to BigQuery, Snowflake,
Postgres, and the rest are defined per environment, in the server's config; the name `duckdb` is
reserved for the per-package sandbox. See [connections.md](connections.md).

**Keep secrets out of a model's text.** A model is content: its text is copied with the package, and
the API returns it as written. Put a password or a token into the settings of a connection, which
holds credentials as [write-only fields](connections.md#credentials-in-api-responses), and let the
model name that connection. This holds for a path in `table()`, for the SQL in `.sql()` and for
comments. For files in a private bucket, use an environment-level DuckDB connection with the bucket's
credentials in its [`attachedDatabases`](connections.md#environment-level-duckdb-connections), not a
signed link in the model.

### DuckDB SQL that a later release reads otherwise

DuckDB 2, which Publisher runs since 0.30.0, reads three forms of SQL otherwise than DuckDB 1.5.
Publisher keeps the old reading with DuckDB's own settings, which DuckDB marks as deprecated. A later
release of Publisher drops them. Until then each use gets a package warning that says what to write:

| In your SQL                                    | Now                               | In a later release                   | Write                                  | Warning                      |
| ---------------------------------------------- | --------------------------------- | ------------------------------------ | -------------------------------------- | ---------------------------- |
| `text ~ pattern`                               | true when the whole text matches  | true when any part matches, no error | `regexp_full_match(text, pattern)`     | `duckdb-regex-partial-match` |
| `text !~ pattern`                              | true when the whole text does not | true when no part matches, no error  | `NOT regexp_full_match(text, pattern)` | `duckdb-regex-partial-match` |
| `list_transform(l, x -> x + 1)`                | a lambda                          | the SQL is refused                   | `list_transform(l, lambda x: x + 1)`   | `duckdb-arrow-lambda`        |
| `a // d`, `a % d`, `mod(a, d)`, `divide(a, d)` | null when `d` is zero             | the query fails when `d` is zero     | `a // nullif(d, 0)`, and so on         | `duckdb-division-by-zero`    |

For a match of any part of the text, write `regexp_matches(text, pattern)`. `~*` and `!~*`, new in
DuckDB 2, follow `~` and `!~`: write the functions with `'i'` as a third argument. A divisor that is a
number other than zero, `nullif(…)`, or anything inside `TRY(…)` gets no warning. `/` does not change, and
neither do `SIMILAR TO` of a text, the `LIKE` operators (`~~`, `!~~`), the bitwise `~5` and JSON's `->`.

The load, a publish, a `package`-scope compile and `--check` report them (each a `warn` in the
package's `warnings`) for the package's own SQL that DuckDB runs, with the file, line and column:
`.sql()` on a DuckDB-backed connection, and the `sql_*` functions (`sql_boolean("…")`) on its sources.
A use in a `.malloynb` cell has no line. A warning refuses nothing. At most 20 uses of
each warning are listed for a package; one more counts the rest and names their files.

Search these yourself, because no warning covers them:

- a connection's `setupSQL`, which belongs to the server's config
- SQL inside a string, as in `query('SELECT …')`, and the views and macros stored in a database
- Malloy's own `%` on a DuckDB source. In a later release it fails when the right side is zero: write
  `x % nullif(d, 0)`. Malloy's own `~` and `/` do not change.

#### Columns picked by a pattern

`SELECT * ~ 'x'`, `t.* ~ 'x'` and `* SIMILAR TO 'x'` take the columns whose name matches. **This one
changed in 0.30.0:** 0.29.x took a name with a match in any part, and 0.30.0 takes only a name that
matches as a whole, so columns can be missing with no error from the query. Each use gets a
`duckdb-star-regex-match` warning that names the source. A model that uses a missing column does not load,
and the error says what to write. A version published on 0.29.x answers 409 `SOURCE_REFUSED` for that source,
which says only that a column is missing. Write:

| In your SQL                                        | Write, for a match in any part as in 0.29.x                                |
| -------------------------------------------------- | -------------------------------------------------------------------------- |
| `* ~ 'x'`, `* SIMILAR TO 'x'`                      | `COLUMNS('x')`                                                             |
| `t.* ~ 'x'`, when the query reads other tables too | `COLUMNS('x')` in a subquery of `t` alone, since it picks from every table |

`* !~ 'x'` and `* EXCLUDE (a) ~ 'x'` still match the whole name, as in 0.29.x, and a later release will
match any part of it. They get the same warning. Write `COLUMNS(lambda c: NOT regexp_full_match(c, 'x'))`
and `COLUMNS(lambda c: c <> 'a' AND regexp_full_match(c, 'x'))`.

#### Operators read in another order

**This changed in 0.30.0.** DuckDB 2 reads some operators in another order than DuckDB 1.5 when no brackets
say which part belongs together, and no setting brings the old order back. The answer, and the rows a filter
keeps, can change with no error. Each such expression gets a `duckdb-operator-order` warning:

| In your SQL                                                                                                          | Read in 0.29.x      | Read since 0.30.0   | Write                                         |
| -------------------------------------------------------------------------------------------------------------------- | ------------------- | ------------------- | --------------------------------------------- |
| `a = j ->> 'k'`, and `->` or `->>` after any comparison, `AND`, `OR`, `NOT`, `LIKE`, `~`, `IN` or `BETWEEN` | `(a = j) ->> 'k'`   | `a = (j ->> 'k')`   | `a = (j ->> 'k')`                             |
| `a == b IN (c)`, and `==` before `BETWEEN`, `LIKE`, `~`, `\|\|` and most other operators                         | `(a == b) IN (c)`   | `a == (b IN (c))`   | the one you mean, or `=`, read alike on both  |
| `a LIKE b == c`                                                                                                      | `a LIKE (b == c)`   | `(a LIKE b) == c`   | the one you mean                              |
| `a ~ b \|\| c`                                                                                                       | `(a ~ b) \|\| c`    | `a ~ (b \|\| c)`    | the one you mean                              |
| `a IN l \|\| m`, `a IN l::INT[]`                                                                                    | `(a IN l) \|\| m`   | `a IN` all of it    | `list_contains(l, a)`                         |

Brackets are read alike on both.

#### Expressions without a name

DuckDB makes up a name for an expression that the SQL does not name, and since 0.30.0 it makes up some
others: `SELECT trim(name)` gave a column `main."trim"("name")`, and now gives `"trim"("name")`. A model
that uses the old name does not load, and a version published on 0.29.x answers 409 `SOURCE_REFUSED` for
that source. Give the expression a name, `SELECT trim(name) AS name`, and use that name in the model.

### Symbolic links in a package

A published version holds only regular files and directories. When a version is published (or
its files are fetched again after they went missing), Publisher makes its tree plain before it
places it:

- a link that leads to a file or a directory inside the package becomes a copy of what it points
  at, so the version serves the file itself;
- a link that leads out of the package, a link to nothing, a link that leads back into itself,
  and any special file (a socket, a FIFO) are removed. Each one is reported as a
  `package-link-dropped` package warning naming its path, never where it pointed. Every link
  removed is reported the same way, whatever it led to, so a publish never says whether a path
  outside the package exists.

To serve such a file, put the file itself in the package. A link is judged where the package
was fetched to, so an absolute link to a path in the package's source directory leads out of the
package and is removed; write it relative.

The copies the links make are held to the fixed limits an archive is: 100,000 entries and 8 GiB.
A package whose links copy past them (links to directories that hold links to directories, say)
answers `413` and nothing is placed.

The version's content hash is taken before the tree is made plain, so publishing the same source
again is the same version. A version placed before 0.28.0 keeps its folder as it was, links
included, until its files are fetched again. A package served from a directory in place (not a
published version) is read as it is on disk, links included.

## Serving a package

There is no directory scan: a package on disk serves only once it is registered. Two main ways:

- A `{ "name": "...", "location": "..." }` entry under an environment in `publisher.config.json`.
  The `location` can be a local path (absolute, `~/`, or relative to the config file, written
  `./sales`) or a `https://github.com/...`, `gs://`, or `s3://` URL, or an `https://` URL of a `.zip`
  (a short-lived signed URL, for a caller with no cloud identity; it is fetched once and an
  https redirect is followed). Publisher answers and records a location without its userinfo, query
  and fragment, since a signed URL's query is a credential, so a package installed from one cannot be
  fetched again: publish it again. A `manifestLocation` may be an `https://` URL the same way: the
  request that names it reads it once.
  The server keeps the manifest that request read in memory only: [after a restart a signed link must be
  bound again](#a-signed-link-after-a-restart).
  An Azure Blob URL (`https://<account>.blob.core.windows.net/<container>/<blob>.zip`) with a SAS query is
  such a signed link, and installs and binds the same way, with the same recording without the query. One in its plain
  form, with no query (`https://<account>.blob.core.windows.net/<container>/<blob>`), is read as the server's own Azure
  identity (see [configuration.md](configuration.md#bring-your-own-config)).
  An `https://` manifest (any but an Azure identity URL in that plain form, which is read as the server's own identity; a `:443` or trailing-dot spelling of the host is not that plain form, so a package with no versions does not bind it, though a version's bind reads it through the server's Azure identity) binds to a published
  version only, and only a request to this server names it: a publish, `PUT …/manifest` or the versioned
  `PATCH`. A package's own `publisher.json` never causes a fetch of one (a load, a reload, a drop's check and an orchestrated build's upstream reuse included): a version binds the manifest its
  request named and does not read the field, and a package with no versions does not bind it (its `PATCH` naming
  one answers `400`, "an https manifestLocation binds only to a published version: publish a version and bind it there, or leave manifestLocation out of this request to change the other fields (a read of the package returns the one its publisher.json names, so a whole-object echo carries it)", before the package is loaded; one in its `publisher.json` is
  logged, the package serves live, reports `bind_failed` after a load (`unbound` where no bind ran), and carries a `content-manifest-not-bound` warning, which a package added by `POST` with no bind shows too).
  The download connects to the host directly and does not use `HTTPS_PROXY`, so a server whose only
  egress is a proxy cannot fetch an https location. It must finish within an hour whatever it sends: a
  download that trickles bytes past that, redirects included, is cut off and answers `502 PACKAGE_FETCH_FAILED`, as an idle
  connection (five minutes) does. An archive download, over https or from a `gs://` or `s3://` `.zip`, is also capped at 2 GiB (`413`); the extract limits (8 GiB and 100,000
  entries) apply to every zip. See
  [configuration.md](configuration.md#bring-your-own-config) for the full recipe.
- On a running server, `POST /api/v0/environments/{env}/packages` with
  `{"name": "...", "location": "/absolute/path"}`. See [api-overview.md](api-overview.md). Like
  the rest of the API this endpoint is unauthenticated, so keep the server on localhost or behind
  a gateway.

### A signed link after a restart

Publisher keeps no signature. It records a signed link's location without its userinfo, query and
fragment, and keeps the manifest a signed request read in memory only, and may drop it: a reload or an unload
under memory pressure binds from that copy while it is kept, and deleting the package or version drops it. A restart, an
archive, an eviction or a first signed bind that failed transiently leaves none, and a signed read that failed is never
retried by reading the bare URL: the binding stays `bind_failed` until the host binds again. A `PUT` of the bare URL that the host refuses (`400`) leaves the version bound from the kept copy, loaded or not.

**After a restart, a version bound from a signed link must be bound again by the host with a
fresh link, and so must one whose binding reports `bind_failed`.** What the server does meanwhile is a fallback, not
part of the contract, and a later release may refuse it instead (for example, once installs record that they were
signed). Today a lazy load reads the bare recorded URL: a host that needs the signature refuses it and the version
serves live, reporting `bind_failed`, and one that does not binds what the URL serves. A version installed from a signed `.zip` is not fetched
again to restore its files: the restore answers the files-missing `424` (no `reason`), "installed from an https URL:
publish it again", as an Azure SAS link's does (its recorded location is the bare blob URL, which a restore reads through
the server's Azure identity when it has one with access, and answers that `424` when the fetch fails). A manifest read with
no identity answers `500`, as a `gs://` or `s3://` one does with no credentials.

`PUT …/versions/{version}/manifest` reads the location it is sent, every time. Naming a recorded location again that the
server can no longer read unsigned (after a restart, say) answers as any read the host refuses (`400` or `503`), and a
fresh signed link reads and binds the new bytes. The copy the server keeps of a signed read serves a version's loads, never a request's own read, by whichever path the PUT loads the version (a contract location or a binding record that loads it again, a lazy load already running). To change only the contract of a version bound from a signed link, send a fresh link: the bare URL reads bare. The versioned `PATCH` treats `manifestLocation` as it treats every other field it is
sent back unchanged: an `https://` location equal to the recorded one, with no query, fragment or userinfo and not an Azure
identity URL in its plain form, is no change. Nothing is read, its other fields apply, and the binding stays as it
is. Any other location, a fresh signed link, and a `gs://`, `s3://`, `file://`, path or Azure identity one even when equal, is
read as before. To re-read an equal `https://` location, `PUT` it; to bind a rebuilt signed manifest, send a fresh signed link, or a different location.

### Annotations that do nothing

Malloy decides which reader sees an annotation by its prefix, so a small slip makes one silently do
nothing: `#(clasification) "phi"`, `# (doc) …` with a space before the bracket, `#@persist` with no
space, `# persist` or `#(persist)` for `#@ persist`, or `#@ persits`. Each loaded model reports these
with the line and the spelling it meant:

- `annotation-near-miss` (a `warn` in the package's `warnings`): an annotation that reads as an
  attempt at a route Publisher reads (`#(doc)`, `#(markdown)`, `#(classification)`, `#(carries)`,
  `#(secure)`, `#(dbmeta)`) but does not reach it. 0.33.0 refuses a new publish with it, and a version
  already published keeps loading.
- `annotation-access-near-miss` (a load failure, for versions already published too): a near miss of a
  route that governs access (`#(authorize)`, `#(access_filter)`, `#(secure)`), or a word that sounds
  like one: `private`, `restricted`, `row_filter`, `mask` or another of the words listed in
  [annotation-rules.md](annotation-rules.md). The error names the line and the annotation to use. An
  annotation another tool reads keeps its word with the tool's name in it, as `#(acme/private)`. This
  holds on what a model declares, on a query's output, and on a `run:` statement, a notebook cell's
  included. One of those three routes spelled right fails too when it is written inside a query, where
  annotations of its kind do not go (`#(secure)` in a view's stage): the error names the place to put it.
  The same mistakes with `#(classification)` or `#(carries)`, and a word that only says what class a
  field is (`pii`), warn: `annotation-near-miss`, with this code after it in the warning's `codes`.
  0.33.0 fails the load on those too, versions already published included.
- `annotation-rule-in-text` (a `warn`): one of the five routes that govern access or classification, with a payload that would work, inside
  the text of another annotation (`#(doc) Orders. #(authorize) false`). Put it on a line of its own. Text that only names a rule keeps it in backticks and does not warn.
- `materialization-near-miss` (a load failure): a near miss of a materialization route or directive,
  `#@ persist`, `#(materialize)`, `#(rollup)`, `#(extract)` and `#(column)`, so `#(materialise)`, `#(Materialize)`, `#(rollups)` and `#(colum)` are caught, and so is one of these routes with its payload glued on (`#(extract)into="…"`), which Malloy routes nowhere: put a space after the route. A
  declaration that silently builds nothing is a mistake in the model, so it fails the publish and
  the load ([materialization.md](materialization.md#fails-the-load-or-refused-alone)).
- `<route>-invalid` (a load failure): a bare `#` or `##` tag whose first word is a route Publisher
  owns, such as `# doc Revenue`, `# materialize name="t"`, `## markdown …` or `# test unique`. It is a
  render tag nothing reads; write `#(doc) Revenue`, `#(materialize) name="t"`. The code is the
  route's own, as `doc-invalid` or `materialize-invalid`. The reserved route words (`test`, `pipeline`,
  `contract`) are included: nothing reads those routes yet, so the message offers `#(test)` or a
  rename. `# dbt` and `# ingest` fail as `dbt-retired` and `ingest-retired`: those routes are
  retired for `#(pipeline)`, so the rewrite is `#(pipeline) dbt=…` or `#(pipeline) dlt=…`.
  `# column`, a tag the renderer reads, is exempt; `# persist` and `# preaggregate` stay `materialization-near-miss`, pointing at `#@`.
- `column-unparseable`, `column-unknown-key` and `column-invalid` (load failures): a `#(column)`
  note on any field, a query's or view's output included, that does not parse, sets a key other than
  `compare=`, or sets a `compare=` other than `"exact"` ([extracts.md](extracts.md#declaring-how-a-column-compares)).
  On a query's or view's output, `#(column)` is the only route this check reads.
- `dbmeta-unknown-key` (a load failure): a `#(dbmeta)` note with a key other than `description=`,
  such as `owner=` or `descripton=` (the message suggests `description=` when it is close), or a
  path under it, such as `description.lang=`. Nothing reads any other key.
- `index-invalid`, `index-unparseable`, `index-unknown-key` and `index-retired-key` (load
  failures): the index rule. The only spelling the dimension index reads is `#(index)`, on a line of
  its own, and its keys are `refresh=`, `freshness.window=` and `freshness.fallback=`. Each of these
  fails the load, with the file, the line, the text and the fix: `#(index_values)` in any form
  (`index-values-retired`; write `#(index)`), `#(index)` spelled another way (`#( index )`, `#(index)n=1`, `#[index]`), a
  near miss of either (`#(Index)`, `#(indexed)`, `#(idnex)`, `#(index_value)`), text after it on its
  line (`#(index) #(doc) "…"`: move `#(doc)` to its own line; `#(index) # …`, `-- …` or `// …`:
  remove the text after `#(index)` and write a comment as `// …` on the line above), a bare word or a value list (`#(index) primary_key`: remove it; a
  primary key is declared with `primary_key:` on the source), a payload that does not parse, an
  unknown key (`n=`), and `sharing=` or `schedule=`. `#(index)` on a measure, a view or a join,
  public or not, is `index-invalid` too: it attaches to dimensions only.
- `annotation-malformed-route`: a prefix Malloy cannot route at all, such as `#percent` (write
  `# percent` for a tag, or `#(name)` for an app route). Malloy warns about these when it compiles,
  and the package now carries the warning.
- `entities-…` (warnings): an `#(index)` or a required `#(filter)` an index cannot honor. The
  field is left out of `GET …/entities`, and a host that indexes may refuse the publish.

  | Code | Means |
  |---|---|
  | `entities-parameterized-source` | An `#(index)` dimension on a source with a required parameter, whose values an indexer cannot enumerate. |
  | `entities-multiple-required-filters` | An `#(index)` dimension partitioned by more than one required `#(filter)`; an index supports one. |
  | `entities-required-filter-missing-dimension` | A required `#(filter)` names a dimension the source does not have. |
  | `entities-required-filter-non-public-dimension` | A required `#(filter)` names a dimension that is not public. |
  | `entities-unknown` | An index finding of a kind this server does not classify. |

Near misses of other routes are warnings, not refusals: a route that only looks like one of these
may belong to another application, and a publish still succeeds. Materialization routes and the routes
that govern access are the exceptions, because a declaration loaded inert builds nothing, and an access
rule loaded inert leaves the source open. The spellings Publisher already refused (`#(AUTHORIZE)`, `# (authorize)`,
`#(access-filter)` and the like, see [authorize.md](authorize.md)) still fail the load, and so now
does a misspelled gate: `#(authorise)`, `#(autorize)`, `#(acess_filter)`, any route word within two
edits of `authorize` or `access_filter`, on a source, a field or a named query. On a field a view
or a named query outputs, where no gate goes, and for a longer word (`#(authorized)`,
`#(reauthorize)`), it fails as `annotation-access-near-miss`. Each model reports only the annotations in its own file, so a file several models import
is reported once. `compile_model` at `file` scope returns the near misses as `warn` diagnostics at
their line, and a misspelled access or materialization route as an `error` (code
`annotation-gate-near-miss`, `annotation-access-near-miss` or `materialization-near-miss`), so an editor sees the refusal before a
save. A capitalized directive (`#@ Persist`, `# Persist`) is a materialization
near miss too: Malloy reads only the lower-case `persist`. They are
counted in `publisher_annotation_findings_total` with the other annotation findings.

A note on a route Publisher reads also fails the load when it sits where its route does not
attach (`#(secure)` on a source, `#(rollup)` on a named query, `#(index)` on a measure), with the
route's `-invalid` code, and when a tag route's payload does not parse (`#(dbmeta)`), with its
`-unparseable` code. [annotation-reference.md](annotation-reference.md)
lists where each route attaches, generated from the route registry.

<a id="old-key-forms"></a>

### Old key forms

Some older spellings of Publisher's annotation keys and values fail the publish and the load with
`annotation-old-key-form`, naming the file, the line, what was written and what to write instead:

| Old form | Write instead |
| --- | --- |
| `merge_key="a,b"` | `merge_key=["a","b"]` |
| `#@ persist { name="t" }`, or any key inside `persist` | `#(materialize) name="t"` |
| `queryMetadata.<name>=`, `## materialization.queryMetadata.<name>=` | `query_metadata.<name>=` |
| a number written as a string: an `#(extract)` `lookback="100"`, `columns="12"`, `colspan="6"`, a tile entry's `rowspan="2"`, `row="1"` or `col="1"`, a given's `range_min="0"` or `range_max="100"` | the number unquoted: `lookback=100`, `columns=12`, `colspan=6`, `rowspan=2`, `range_min=0` |
| `lookback="2 days"` | `lookback="2d"` |

A positive `#@ persist` is retired and fails the load (`persist-retired`); write `#(materialize)`, where Publisher's keys go. Names the
author chooses keep any spelling: a given's name under `givens { }`, and the `<name>` of a
`query_metadata.<name>`. JSON is not annotation text: `publisher.json` and connection
`queryMetadata` keep their camelCase. `compile_model` at `file` scope reports each old form as an
error at its line.

Report, given and drill tags read their values quoted or bare alike (`layout="grid"` and
`layout=grid`, `control="select"` and `control=select`), and the quoted form is preferred: it is
what the Console's builder writes and what these docs show. For a boolean, `@false` is the
preferred spelling of off (`autorun=@false`).

## Lifecycle: what is served

When an environment is first created, Publisher publishes each configured package as the version
its `publisher.json` declares, into its own storage at `publisher_data/<env>/<pkg>/<version>/` (in
the server root: the directory the server was launched from, unless `--root` set another),
compiles it, and serves it. A package that declares no `version` fails to load. Consequences:

- A published version is immutable. Editing your original source directory afterwards changes
  nothing, and neither does a reload: `GET …/packages/{pkg}?reload=true` or `reload_package`
  answers the version unchanged. To ship an edit, bump `version` in `publisher.json` and publish
  again. See [package-versions.md](package-versions.md).
- In watch mode (`--watch-env <env>`), the environment's local packages are served from their
  source directories instead, where they are, with no versions, and an edit is read: reload the package to recompile it,
  `GET /api/v0/environments/{env}/packages/{pkg}?reload=true` over REST or the `reload_package`
  MCP tool. A reload that fails to compile leaves the files alone and keeps serving the previous
  model.
- An unversioned (for example watch-mode) package's reload, and a publish, read the columns of
  each table the package reads from the warehouse again, so a column added, dropped or retyped
  there shows up. The recompile watch mode runs on a save, and a boot, reuse the columns already
  fetched: reload the package to see a warehouse change. A version's reload changes nothing, so a column change is picked up by publishing a new version.
- `--init` deletes `publisher_data/` and publishes everything again from the configured
  locations. Keep your source of truth outside `publisher_data/`.

### Installed packages (from an earlier release)

An earlier release with package versioning turned off installed a package from a `location` in
place instead of publishing a version. Such a package keeps serving, and a reload re-fetches it
from that location: the server downloads it, compiles the new copy beside the one that is
serving, and swaps it in; the previous copy answers queries until the swap. A `PATCH` no longer
installs a different `location` over it, or over a package registered from a directory: it
answers 409 with `reason` `PACKAGE_NOT_VERSIONED`, and the package keeps serving as it was. To
serve new content from a location, publish it as a version (`POST …/packages` with that
`location`, and a semantic `version` in its `publisher.json`); the first publish replaces the
unversioned package ([package-versions.md](package-versions.md#publish-a-version)). These things
follow from how an install is recorded:

- The server writes where it fetched the package from into its own file outside the package
  directory, `publisher_data/<env>/.install-records/<pkg>.json`. It never writes that into
  `publisher.json`, and nothing inside the package is read as one, neither a `location` an author
  puts in `publisher.json` nor a record file shipped with the content: a reload re-fetches from
  the recorded location, so only the server may set it.
- A `PATCH` whose `location` equals the recorded one is a metadata update. Nothing is fetched or
  recompiled beyond what a new `manifestLocation` requires. A `PATCH` with a different `location`
  is refused (409 `PACKAGE_NOT_VERSIONED`), so a `PATCH` never changes the recorded location. To
  fetch the same location again, reload the package.
- A `PATCH` naming a `manifestLocation` that cannot be fetched or bound is refused with `reason`
  `MANIFEST_UNAVAILABLE`: 400 when nothing is at it or the location refused the read (an
  expired signed URL, say), 422 when what is there is not a build manifest, 503 when the location
  could not be reached or the bind failed on a transient database error (send it again shortly), and
  otherwise 500; nothing of that `PATCH` is applied: `publisher.json` and the
  package's metadata stay as they were, and it serves what it served before. A manifest that binds
  with a table declined (one the warehouse does not hold) answers 200, with that source live.
- A `PATCH` that arrives while a load of the package is in progress waits for it, and is applied
  to (or, naming a location that copy was not installed from, refused for) whichever copy that
  load leaves resident. So it lands on the copy being installed, or, if the install failed, on the
  copy that is still serving.
- A reload of an installed package re-fetches from the recorded location and re-applies the
  manifest binding it had. Everything else, the description, `explores`, policy, is what the
  re-fetched `publisher.json` declares.

While a package is loading, reinstalling or recompiling, the `status` on its entry in
`GET /api/v0/status` reports `loading: true`
alongside `serving`, which stays true for as long as a previous copy answers queries. A package
loading for the first time is listed only by `GET /api/v0/status?includeLoading=true`; every other
listing shows packages that can serve. See [api-overview.md](api-overview.md).

The agent workflow built on this lifecycle is in [AGENTS.md](../AGENTS.md); load failures and how
to read them are in [deployment.md](deployment.md#serving-does-not-mean-everything-loaded).

## See also

- A `public/` directory of HTML pages makes the package a data app, no build step:
  [html-data-apps.md](html-data-apps.md).
- Runtime parameters and access control, declared in the models:
  [givens.md](givens.md), [authorize.md](authorize.md), [row-level-access.md](row-level-access.md).
