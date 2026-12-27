#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Give the store migrations one number each, in order, after a merge.
//
//   node scripts/release/renumber-migrations.mjs [--base <ref>]   # renumber
//   node scripts/release/renumber-migrations.mjs --check          # report only
//
// Authors write the next number they see, so two PRs can both add 0034. A
// migration's number is settled when its PR merges into the release branch:
// the merging agent runs this after each merge into `release/<minor>` and
// after `main` is merged in (docs/release-process.md).
//
// `--check` reports a number two migrations share, a number skipped, a file
// whose `id` disagrees with its name, and an `index.ts` or `checksums.ts` that
// names a migration with no file or misses one (or a `.renumber-*.tmp` left
// behind: a renumber that stopped part way), and exits 1 if there is one. It
// reads only the working tree, so it runs in `bun run test:drift`.
//
// Without `--check` it renumbers the migrations that are not on the base to
// follow the highest number the base has, in their current order, and updates
// each file's `id`, its name, `index.ts` and its checksum in `checksums.ts`
// (computed as packages/server/src/storage/migrations/file_checksums.ts does).
// The base is `--base`, else the commit before the merge: `HEAD` while a merge
// is in progress, otherwise `HEAD^1`. After merging `main` in, pass
// `--base origin/main`, so the release branch's migrations follow main's. It
// never moves a migration that any `v*` tag holds: it fetches the tags from
// `origin` first, and refuses (exit 2) when one would move or when no tag
// holds a migration. A `--base` git cannot resolve is refused, never read as
// a base with no migrations. It refuses (exit 2) to start on a directory a
// stopped renumber left, and says how to restore it from git.
// It does not stage or commit.

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const MIGRATIONS_PATH = "packages/server/src/storage/migrations";
const MIGRATION_FILE = /^((\d{4})_([a-z0-9_]+))\.ts$/;
const ID_FIELD = /(\bid:\s*)(\d+)/;

function git(args, cwd) {
  return execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    stdio: ["pipe", "pipe", "pipe"],
  });
}

function pad(n) {
  return String(n).padStart(4, "0");
}

/** The migration files in `dir`: `{ file, label, number, name, id }`, in name order. */
export function scanMigrations(dir) {
  const out = [];
  for (const file of fs.readdirSync(dir).sort()) {
    const match = MIGRATION_FILE.exec(file);
    if (!match) continue;
    const idMatch = ID_FIELD.exec(
      fs.readFileSync(path.join(dir, file), "utf8"),
    );
    out.push({
      file,
      label: match[1],
      number: Number(match[2]),
      name: match[3],
      id: idMatch ? Number(idMatch[2]) : undefined,
    });
  }
  return out;
}

/** Shared numbers, skipped numbers and `id`s that disagree with the name. */
export function findProblems(entries) {
  const problems = [];
  const byNumber = new Map();
  for (const e of entries) {
    byNumber.set(e.number, [...(byNumber.get(e.number) ?? []), e.label]);
    if (e.id !== e.number) {
      problems.push(
        `${e.file}: its id is ${e.id ?? "missing"}, its name says ${e.number}`,
      );
    }
  }
  for (const [number, labels] of [...byNumber].sort((a, b) => a[0] - b[0])) {
    if (labels.length > 1) {
      problems.push(`${pad(number)} is shared by ${labels.join(", ")}`);
    }
  }
  const max = Math.max(0, ...byNumber.keys());
  for (let n = 1; n <= max; n++) {
    if (!byNumber.has(n)) problems.push(`${pad(n)} is skipped`);
  }
  return problems;
}

const TMP_FILE = /^\.renumber-.*\.tmp$/;

/**
 * Where `index.ts` and `checksums.ts` disagree with the migration files, and
 * any temporary file a renumber left: the marks of a renumber that stopped
 * part way (or of a hand edit). Numbering alone can look right in that state.
 */
export function findListingProblems(dir, entries) {
  const problems = [];
  const files = new Set(entries.map((e) => e.label));
  for (const file of fs.readdirSync(dir)) {
    if (TMP_FILE.test(file)) problems.push(`${file} is left from a renumber`);
  }
  const compare = (what, named) => {
    for (const label of named) {
      if (!files.has(label))
        problems.push(`${what} names ${label}, which has no file`);
    }
    for (const label of files) {
      if (!named.has(label)) problems.push(`${what} does not name ${label}`);
    }
  };
  const read = (file) => {
    try {
      return text(dir, file);
    } catch {
      problems.push(`${file} is missing`);
      return null;
    }
  };
  const index = read("index.ts");
  if (index !== null) {
    compare(
      "index.ts",
      new Set(
        index
          .split("\n")
          .map((l) => IMPORT_LINE.exec(l.trim())?.[2])
          .filter(Boolean),
      ),
    );
  }
  const checksums = read("checksums.ts");
  if (checksums !== null) {
    const start = checksums.indexOf(CHECKSUMS_OPEN);
    const end = start === -1 ? -1 : checksums.indexOf("\n};", start);
    const body = start === -1 || end === -1 ? "" : checksums.slice(start, end);
    compare(
      "checksums.ts",
      new Set([...body.matchAll(/"(\d{4}_[a-z0-9_]+)":/g)].map((m) => m[1])),
    );
  }
  return problems;
}

/**
 * How to undo a renumber that stopped part way: `git restore` brings back the
 * old names and lists, but leaves the files the run created, which git does
 * not track, so those are named to delete.
 */
function restoreAdvice(created) {
  return `Restore the directory to what git holds (git restore -- ${MIGRATIONS_PATH}), delete ${created.length > 0 ? `the files the renumber created (${created.join(", ")})` : "any .renumber-*.tmp file there"}, and run again.`;
}

/**
 * What to do when the lists and the files disagree on a fresh run. A renumber
 * that stopped part way leaves that state, and so does a migration being added
 * by hand, which a restore would discard, so both ways out are named.
 */
function listingAdvice(root) {
  let untracked = [];
  try {
    untracked = git(
      ["ls-files", "--others", "--exclude-standard", "--", MIGRATIONS_PATH],
      root,
    )
      .split("\n")
      .filter(Boolean)
      .map((f) => path.basename(f));
  } catch {
    // Not a git checkout: the advice below still holds.
  }
  return [
    `If a renumber stopped part way: ${restoreAdvice(untracked)}`,
    "If you are adding or renaming a migration by hand, make index.ts and checksums.ts name exactly the migration files instead; a restore would discard that work.",
  ].join("\n");
}

/**
 * The renames that give every migration not in `baseFiles` the numbers after
 * the base's highest, in (number, name) order: `[{ from, to, toNumber }]`,
 * omitting the ones already right. Throws when a base migration itself is
 * out of order, since those are never moved.
 */
export function planRenumber(entries, baseFiles) {
  const fixed = entries.filter((e) => baseFiles.has(e.file));
  const baseProblems = findProblems(fixed);
  if (baseProblems.length > 0) {
    throw new Error(
      `the base's own migrations are out of order, and they are never moved:\n  ${baseProblems.join("\n  ")}`,
    );
  }
  const movable = entries
    .filter((e) => !baseFiles.has(e.file))
    .sort((a, b) => a.number - b.number || a.name.localeCompare(b.name));
  let next = Math.max(0, ...fixed.map((e) => e.number)) + 1;
  const moves = [];
  for (const e of movable) {
    const toNumber = next++;
    if (toNumber !== e.number || e.id !== toNumber) {
      moves.push({
        from: e.label,
        to: `${pad(toNumber)}_${e.name}`,
        toNumber,
      });
    }
  }
  return moves;
}

/** The migration files `ref` (a resolved commit) holds, or none when it has no such directory. */
function filesAt(root, ref) {
  try {
    return git(["ls-tree", "--name-only", `${ref}:${MIGRATIONS_PATH}`], root)
      .split("\n")
      .filter((f) => MIGRATION_FILE.test(f));
  } catch {
    return [];
  }
}

/** Every migration file any `v*` tag holds, mapped to one tag that holds it. */
export function releasedMigrations(root) {
  const tags = git(["tag", "-l", "v*"], root).split("\n").filter(Boolean);
  const out = new Map();
  if (tags.length === 0) return out;
  const lines = execFileSync("git", ["cat-file", "--batch-check"], {
    cwd: root,
    encoding: "utf8",
    input: tags.map((t) => `${t}:${MIGRATIONS_PATH}`).join("\n") + "\n",
    maxBuffer: 64 * 1024 * 1024,
  }).split("\n");
  const trees = new Map();
  tags.forEach((tag, i) => {
    const [sha, type] = (lines[i] ?? "").split(" ");
    if (type === "tree" && !trees.has(sha)) trees.set(sha, tag);
  });
  for (const [sha, tag] of trees) {
    for (const file of git(["ls-tree", "--name-only", sha], root).split("\n")) {
      if (MIGRATION_FILE.test(file) && !out.has(file)) out.set(file, tag);
    }
  }
  return out;
}

/** A file's text with LF endings, as a Windows checkout's core.autocrlf may give it CRLF. */
function text(dir, file) {
  return fs.readFileSync(path.join(dir, file), "utf8").replace(/\r\n/g, "\n");
}

/** The checksum file_checksums.ts gives `file`: its text, then each sibling module it imports. */
export function fileChecksum(dir, file) {
  const own = text(dir, file);
  const hash = createHash("sha256").update(own);
  const siblings = [...own.matchAll(/from "\.\/([a-z0-9_]+)"/g)]
    .map((m) => m[1])
    .filter((name) => name !== "migration")
    .sort();
  for (const sibling of new Set(siblings)) {
    hash.update(`\0${sibling}.ts\0`);
    hash.update(text(dir, `${sibling}.ts`));
  }
  return hash.digest("hex");
}

const IMPORT_LINE = /^import \{ (\w+) \} from "\.\/(\d{4}_[a-z0-9_]+)";$/;

/** index.ts with each move applied, its imports in name order and MIGRATIONS in id order. */
export function rewriteIndex(source, moves) {
  const rename = new Map(moves.map((m) => [m.from, m.to]));
  const lines = source.split("\n");
  const labelOf = new Map();
  const importAt = [];
  lines.forEach((line, i) => {
    const m = IMPORT_LINE.exec(line);
    if (!m) return;
    const label = rename.get(m[2]) ?? m[2];
    labelOf.set(m[1], label);
    importAt.push(i);
    lines[i] = `import { ${m[1]} } from "./${label}";`;
  });
  const sortedImports = importAt
    .map((i) => lines[i])
    .sort((a, b) =>
      IMPORT_LINE.exec(a)[2].localeCompare(IMPORT_LINE.exec(b)[2]),
    );
  importAt.forEach((i, k) => {
    lines[i] = sortedImports[k];
  });
  const start = lines.findIndex((l) =>
    /^export const MIGRATIONS\b.*= \[$/.test(l),
  );
  const end = start === -1 ? -1 : lines.indexOf("];", start);
  if (start === -1 || end === -1) {
    throw new Error("index.ts: no `export const MIGRATIONS … = [ … ];` list");
  }
  const entries = lines.slice(start + 1, end).map((l) => {
    const ident = l.trim().replace(/,$/, "");
    if (!labelOf.has(ident)) {
      throw new Error(
        `index.ts: MIGRATIONS lists ${ident}, which no migration import names`,
      );
    }
    return ident;
  });
  entries.sort((a, b) => labelOf.get(a).localeCompare(labelOf.get(b)));
  lines.splice(start + 1, end - start - 1, ...entries.map((e) => `   ${e},`));
  return lines.join("\n");
}

const CHECKSUMS_OPEN =
  "export const MIGRATION_CHECKSUMS: Readonly<Record<string, string>> = {\n";

/** checksums.ts with each moved migration's entry under its new label and new checksum. */
export function rewriteChecksums(source, moves, checksumOf) {
  const start = source.indexOf(CHECKSUMS_OPEN);
  const end = start === -1 ? -1 : source.indexOf("\n};", start);
  if (start === -1 || end === -1) {
    throw new Error("checksums.ts: no MIGRATION_CHECKSUMS object");
  }
  const body = source.slice(start + CHECKSUMS_OPEN.length, end);
  const entries = new Map(
    [...body.matchAll(/"(\d{4}_[a-z0-9_]+)":\s*"([0-9a-f]{64})",/g)].map(
      (m) => [m[1], m[2]],
    ),
  );
  for (const move of moves) entries.delete(move.from);
  for (const move of moves) entries.set(move.to, checksumOf(move.to));
  const lines = [...entries]
    .sort((a, b) => a[0].localeCompare(b[0]))
    .map(([label, hash]) => `   "${label}":\n      "${hash}",`);
  return (
    source.slice(0, start + CHECKSUMS_OPEN.length) +
    lines.join("\n") +
    source.slice(end)
  );
}

function defaultBase(root) {
  const mergeHead = git(["rev-parse", "--git-path", "MERGE_HEAD"], root).trim();
  return fs.existsSync(path.resolve(root, mergeHead)) ? "HEAD" : "HEAD^1";
}

/** Run the command; returns `{ code, out, err }` rather than exiting. */
export function run(argv, cwd = process.cwd()) {
  const out = [];
  const err = [];
  const check = argv.includes("--check");
  const baseIndex = argv.indexOf("--base");
  const known = new Set(["--check", "--base"]);
  const unknown = argv.filter(
    (a, i) => !known.has(a) && (baseIndex === -1 || i !== baseIndex + 1),
  );
  if (unknown.length > 0 || (baseIndex !== -1 && !argv[baseIndex + 1])) {
    err.push("Usage: renumber-migrations.mjs [--check] [--base <ref>]");
    return { code: 2, out, err };
  }
  const root = git(["rev-parse", "--show-toplevel"], cwd).trim();
  const dir = path.join(root, MIGRATIONS_PATH);
  const entries = scanMigrations(dir);
  const listing = findListingProblems(dir, entries);
  const problems = [...findProblems(entries), ...listing];

  if (check) {
    if (problems.length === 0) {
      out.push(
        `migrations are numbered 0001 to ${pad(entries.length)}, one each`,
      );
      return { code: 0, out, err };
    }
    err.push(
      "store migrations are misnumbered:",
      ...problems.map((p) => `  ${p}`),
      listing.length > 0
        ? listingAdvice(root)
        : "The agent merging into the release branch runs `node scripts/release/renumber-migrations.mjs` to fix it (docs/release-process.md).",
    );
    return { code: 1, out, err };
  }

  if (listing.length > 0) {
    err.push(
      "refused: index.ts, checksums.ts and the migration files disagree, as a renumber that stopped part way leaves them:",
      ...listing.map((p) => `  ${p}`),
      listingAdvice(root),
    );
    return { code: 2, out, err };
  }
  if (problems.length === 0) {
    out.push("nothing to renumber");
    return { code: 0, out, err };
  }
  const base = baseIndex === -1 ? defaultBase(root) : argv[baseIndex + 1];
  // A ref git cannot resolve is refused, never read as a base with no migrations.
  try {
    git(["rev-parse", "--verify", "--quiet", `${base}^{commit}`], root);
  } catch {
    err.push(`refused: --base ${base} is not a commit here`);
    return { code: 2, out, err };
  }
  let moves;
  try {
    moves = planRenumber(entries, new Set(filesAt(root, base)));
  } catch (e) {
    err.push(`refused: ${e.message}`);
    return { code: 2, out, err };
  }
  // Which migrations shipped is read from the tags, so they must be current.
  const remotes = git(["remote"], root).split("\n");
  if (remotes.includes("origin")) {
    try {
      git(["fetch", "--quiet", "--tags", "origin"], root);
    } catch (e) {
      err.push(
        `refused: could not fetch the tags from origin, so the released migrations are unknown: ${e.message}`,
      );
      return { code: 2, out, err };
    }
  }
  const released = releasedMigrations(root);
  if (released.size === 0) {
    err.push(
      "refused: no v* tag holds a migration here, so the released migrations are unknown. Fetch the tags (git fetch --tags origin) and run again.",
    );
    return { code: 2, out, err };
  }
  const shipped = moves.filter((m) => released.has(`${m.from}.ts`));
  if (shipped.length > 0) {
    err.push(
      "refused: renumbering would move a migration a release already holds:",
      ...shipped.map(
        (m) => `  ${m.from} (in ${released.get(`${m.from}.ts`)}) -> ${m.to}`,
      ),
      `Base was ${base}. After merging main in, pass --base origin/main so the release branch's own migrations move instead.`,
    );
    return { code: 2, out, err };
  }
  const leaving = new Set(moves.map((m) => m.from));
  const clash = moves.filter(
    (m) => entries.some((e) => e.label === m.to) && !leaving.has(m.to),
  );
  if (clash.length > 0) {
    err.push(`refused: ${clash.map((m) => m.to).join(", ")} already exists`);
    return { code: 2, out, err };
  }

  // index.ts is rewritten in memory first, so a list it cannot parse stops
  // the run before any file moves.
  const indexPath = path.join(dir, "index.ts");
  const index = rewriteIndex(text(dir, "index.ts"), moves);
  // Every file this run creates, so a stop names exactly what to delete.
  const created = new Set();
  try {
    // Two passes, so one move never lands on a name another is leaving.
    const staged = moves.map((m) => {
      const tmp = path.join(dir, `.renumber-${m.from}.tmp`);
      const source = fs.readFileSync(path.join(dir, `${m.from}.ts`), "utf8");
      created.add(path.basename(tmp));
      fs.writeFileSync(tmp, source.replace(ID_FIELD, `$1${m.toNumber}`));
      fs.rmSync(path.join(dir, `${m.from}.ts`));
      return { ...m, tmp };
    });
    for (const m of staged) {
      created.add(`${m.to}.ts`);
      fs.renameSync(m.tmp, path.join(dir, `${m.to}.ts`));
      created.delete(path.basename(m.tmp));
    }
    fs.writeFileSync(indexPath, index);
    const checksumsPath = path.join(dir, "checksums.ts");
    fs.writeFileSync(
      checksumsPath,
      rewriteChecksums(text(dir, "checksums.ts"), moves, (label) =>
        fileChecksum(dir, `${label}.ts`),
      ),
    );
  } catch (e) {
    err.push(
      `renumbering stopped part way: ${e.message}`,
      restoreAdvice(
        [...created].filter((f) => fs.existsSync(path.join(dir, f))),
      ),
    );
    return { code: 1, out, err };
  }

  for (const m of moves) out.push(`renumbered ${m.from} -> ${m.to}`);
  for (const m of moves) {
    let mentions = [];
    try {
      mentions = git(["grep", "-l", "--untracked", "-e", m.from], root)
        .split("\n")
        .filter((f) => f && !f.startsWith(`${MIGRATIONS_PATH}/`));
    } catch {
      // git grep exits 1 when nothing matches.
    }
    if (mentions.length > 0) {
      out.push(`  ${m.from} is still named in: ${mentions.join(", ")}`);
    }
  }
  const after = scanMigrations(dir);
  const left = [...findProblems(after), ...findListingProblems(dir, after)];
  if (left.length > 0) {
    err.push(
      "still misnumbered after renumbering:",
      ...left.map((p) => `  ${p}`),
    );
    return { code: 1, out, err };
  }
  return { code: 0, out, err };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { code, out, err } = run(process.argv.slice(2));
  if (out.length) console.log(out.join("\n"));
  if (err.length) console.error(err.join("\n"));
  process.exit(code);
}
