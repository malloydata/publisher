<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Module README template

Every code directory under `packages/server/src/service/`, `usecases/`, and each other module
`packages/server/module_public.mjs` declares, has a `README.md` in this shape: the five
`##` sections below, in this order, and no other `##` headings (use `###` inside a section).
`packages/server/src/module_readme.spec.ts`, in `test:drift`, checks the sections, the Interface's
`**Public files:**` paragraph, and that every relative link resolves. The modules and their layers are
in [server-structure.md](server-structure.md).

Copy everything below the line into the directory's `README.md` and replace each paragraph.

---

```markdown
# <directory name>

## Purpose

One paragraph: the concept this module owns, in the domain's words
(docs/design/server-domain.md), and the user-facing doc that is its contract.
Then what it does not do, and which module does.

## Interface

**Public files:** `a.ts` and `b.ts`.

Then one bullet per file outside code imports: what it exports, and who
calls it. Name any other outside import and the allowlist that admits it.

## Domain model

The entities and values this module holds, their keys, and the rules that
keep them valid. Bold each name where it is defined.

## Architecture

The files and what each holds (a table is fine), persistence, concurrency
(locks, module state), dependencies in and out, and the specs that guard it.

## Where to start reading

1. The doc or file a newcomer reads first.
2. Then the next, in order.
```

## The `**Public files:**` paragraph

One paragraph in Interface starts with `**Public files:**` and names exactly the files code outside the
module may import, each in backticks, relative to the directory, in any order. The spec compares it
with what the lint enforces and prints the paragraph to write when they differ.

| The directory is | The lint that declares it | Write |
| --- | --- | --- |
| a module with a list in `packages/server/module_public.mjs` (R21) | `MODULE_PUBLIC` | `` **Public files:** `x.ts`, `y.ts` and `load/z.ts`. `` An entry that is a directory's index is `types/index.ts`; one ending in `/` stays a directory (`mappers/`). |
| `service/environment/` | R18, `SD_ENVIRONMENT_PUBLIC` in `eslint.config.mjs` | its three files |
| `service/materialization/` | R10 | `` `index.ts` `` and `` `domain/` `` |
| an open library (`"open"`), or a subdirectory of one, or `materialization/domain/` | the same | `**Public files:** every file (an open library).` |
| a subdirectory with no public file of its own | its parent's | `**Public files:** none; outside code enters through the parent module's public files.` |
| a subdirectory holding one of its parent's public files | its parent's | those files, relative to the subdirectory (`package/load/`: `` `package_load_pool.ts` ``) |
| a module no rule declares | none | `**Public files:** every file; no rule declares this module's surface.` |

When `module_public.mjs` changes, the README changes in the same pull request.
