// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The specs that read a changed file from disk instead of importing it
// (review-tier.mjs, deriveChecks): a contract spec that parses api-doc.yaml, a
// golden, a page of docs, a fixture. Only for files that are not modules.
//
// A snapshot is read by the spec beside its folder. For the rest, it reads the
// strings of each spec and test helper, never its comments:
//
// - `named`: one names the file, by its path or its last part. A name that
//   other files share (`README.md`) counts only beside the file's folder, or
//   beside a path up to the root (`../../..`) when the file is there;
// - `undecided`: it reads the disk and builds the path, and one names a folder
//   the file is in, or is a template the path fits; or it lists folders and
//   one is the file's shared name. These run too, and the output lists them.
//
// A helper counts for every spec that imports it, through other helpers too.
//
// What it misses: a path no string hints at, such as every `.malloy` file of
// `git ls-files`, or a folder handed to code that is no test helper. The full
// suites run on the branch.
//
// As with golden-specs.mjs, this applies only to a head whose tree has this
// file, so a head reviewed before it landed still derives the list its marker
// carries.

import path from "node:path";
import { imports, isPlaywright, isSpec, MODULE, stripExt } from "./review-tier.mjs";

export const RULES_FILE = "scripts/release/read-specs.mjs";
const SPECS = ["*.spec.*", "*.test.*"];
const HELPERS = ["*/tests/*", "*/__fixtures__/*", "*/test_helpers/*", "*/testing/*", "tests/*", "e2e/*"];
/** What a file that lists a folder holds, and one that reads the disk. */
const LISTS = ["readdir", "opendir", "Glob", "ls-files"];
const READS = [...LISTS, "readFile", "Bun.file", "cpSync", "fs.cp("];
/** Folders that hold most of the repository: a string of these alone says nothing about which file is read. */
const LAYOUT = new Set(["packages", "server", "src", "tests"]);

const withoutComments = (text) =>
  text.replace(/(^|\s)\/\*[\s\S]*?\*\//g, "$1").replace(/(^|\s)\/\/.*$/gm, "$1");
const escape = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");

/** Whether `at` is directly in an array, not in a call's arguments. */
function inArray(code, at) {
  let closed = 0;
  for (let i = at - 1; i >= 0; i--) {
    if (")]}".includes(code[i])) closed++;
    else if ("([{".includes(code[i]) && closed-- === 0) return code[i] === "[";
  }
  return false;
}

/**
 * The strings of a file with no white space, without a leading `./` or `../`:
 * `up` is whether one is only a path up (`../../..`) or one to a file there
 * (`../../a.md`), `then` whether another string follows it as an argument, as
 * in `join(root, "docs", "a.md")`.
 */
export function stringsOf(text) {
  const code = withoutComments(text);
  const out = [];
  for (const m of code.matchAll(/(["'`])((?:\\.|(?!\1)[^\\\s])+)\1(?=(\s*,\s*["'`])?)/g)) {
    out.push({
      value: m[2].replace(/^(?:\.{1,2}\/)+/, "").replace(/^\/|\/$/g, ""),
      up: /^(?:\.\.\/)*\.\.(?:\/[^/]+\.\w+)?\/?$/.test(m[2]),
      then: Boolean(m[3]) && !inArray(code, m.index),
    });
  }
  return out;
}

const endsWith = (whole, part) => whole === part || whole.endsWith(`/${part}`);

/** Whether the strings name `file`: `shared` says other files have its name. */
function names(strings, file, shared) {
  const base = path.posix.basename(file);
  const folder = path.posix.basename(path.posix.dirname(file));
  return strings.some(({ value }) =>
    value === base
      ? !shared || strings.some((s) => (folder === "." ? s.up : endsWith(s.value, folder)))
      : value !== "" && endsWith(file, value));
}

/** Whether a string names a folder `file` is in, or is a template or glob its path fits. */
function mayRead(strings, file) {
  const folders = [];
  for (let d = path.posix.dirname(file); d !== "."; d = path.posix.dirname(d)) folders.push(d);
  return strings.some(({ value, then }) => {
    if (/\$\{|\*/.test(value)) {
      const parts = value.replace(/^\$\{[^}]*\}\//, "").split(/\$\{[^}]*\}|\*+/);
      const fixed = parts.join("");
      return /[\w-]{2}/.test(fixed.replace(/\.\w+$/, "")) &&
        (fixed.includes("/") || fixed.endsWith(path.posix.extname(file) || " ")) &&
        new RegExp(`(?:^|/)${parts.map(escape).join(".*")}$`).test(file);
    }
    return !then && !value.split("/").every((x) => x === "" || LAYOUT.has(x)) && folders.some((d) => endsWith(d, value));
  });
}

/** `{ named, undecided }`, the specs that read `files` or may, each sorted. `repo` is deriveChecks's. */
export function readSpecs(files, repo) {
  const changed = [...new Set(files.flatMap((f) => [f.file, f.previous]).filter((f) => f && !MODULE.test(f)))];
  if (!changed.length || !repo.exists(RULES_FILE)) return { named: [], undecided: [] };
  const count = new Map();
  for (const f of repo.files()) {
    const base = path.posix.basename(f);
    count.set(base, (count.get(base) ?? 0) + 1);
  }
  const strings = new Map();
  const of = (f) => {
    if (!strings.has(f)) strings.set(f, stringsOf(repo.read(f)));
    return strings.get(f);
  };
  const load = (found) => {
    repo.load?.(found);
    return found;
  };
  const find = (word) => repo.grep(word, [...SPECS, ...HELPERS]).filter((f) => MODULE.test(f) && !isPlaywright(f));

  // A snapshot's spec: `a/__snapshots__/b.spec.ts.snap` is a/b.spec.ts's.
  const named = new Set(
    changed.filter((f) => f.endsWith(".snap")).map((f) => path.posix.join(f, "../..", path.posix.basename(f, ".snap"))).filter(repo.exists),
  );
  for (const file of changed) {
    const base = path.posix.basename(file);
    for (const f of load(find(base))) if (names(of(f), file, count.get(base) > 1)) named.add(f);
  }
  const undecided = new Set();
  // One that makes a folder of its own lists that one, not the repository's.
  const own = new Set(find("mkdtemp"));
  const lists = new Set(LISTS.flatMap(find).filter((f) => !own.has(f)));
  const readers = load([...new Set(READS.flatMap(find))].filter((f) => !named.has(f)));
  for (const f of readers) {
    const strings = of(f);
    const listed = (file) => lists.has(f) && strings.some((s) => s.value === path.posix.basename(file));
    if (changed.some((file) => mayRead(strings, file) || listed(file))) undecided.add(f);
  }

  // From each helper to the files that import it.
  const specsOf = (found) => {
    const seen = new Set(found);
    for (const f of seen) {
      if (isSpec(f)) continue;
      for (const by of load(find(path.posix.basename(stripExt(f)))))
        if (imports(by, repo.read(by), stripExt(f))) seen.add(by);
    }
    return [...seen].filter(isSpec);
  };
  const sure = new Set(specsOf(named));
  return { named: [...sure].sort(), undecided: specsOf(undecided).filter((f) => !sure.has(f)).sort() };
}
