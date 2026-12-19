#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The server reorganisation (#2789) as a re-runnable script.
//
// moves.json is the move map of record (the 2026-12-18 decisions; every row
// is src-relative to packages/server/src). This script applies it to whatever
// tree it runs in, so the real reorg is regenerated on the `main` of the day
// instead of rebased by hand:
//
//   node scripts/reorg/reorg.mjs plan                 what would move; drift
//   node scripts/reorg/reorg.mjs apply [--commit] [--phase M1,M2]
//   node scripts/reorg/reorg.mjs check                stale references left
//
// `apply`, per phase (M1 to M4): `git mv` each file, then re-resolve every
// reference to a moved file — relative specifiers (imports, re-exports,
// `import()`, `require`, `mock.module`, `path.join(__dirname, …)`), markdown
// links, `src/…` paths in any tracked text file (workflows, docs, configs,
// build.ts), and src-relative module ids in the lint configs and allowlists
// ("service/model_runtime", "a.ts -> b"). After the last phase it installs
// the declared public files (module_public.mjs) and the lint rule over them
// (R21), and seeds R21's ratchet from the tree as it then stands.
//
// It is dependency-free Node (>= 20). It refuses to run on a dirty tree.
// The edge cuts and file splits of the plan (§3.2, §4.2) are not moves and
// are not here: they are hand-written PRs.

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));
// The tree to reorganise: `--root <dir>`, else the repository the command
// runs in (so a script from one checkout can be run against another).
const rootArg = process.argv.indexOf("--root");
const ROOT = execFileSync("git", ["rev-parse", "--show-toplevel"], {
  cwd: rootArg > 0 ? process.argv[rootArg + 1] : process.cwd(),
  encoding: "utf8",
}).trim();
const SERVER = "packages/server";
const SRC = `${SERVER}/src`;
// `--map <file>` replaces the map of record (the script's own spec uses it).
const mapArg = process.argv.indexOf("--map");
const MAP = JSON.parse(
  fs.readFileSync(
    mapArg > 0
      ? path.resolve(process.argv[mapArg + 1])
      : path.join(HERE, "moves.json"),
    "utf8",
  ),
);
const PHASES = ["M1", "M2", "M3", "M4"];

// Text files never rewritten: history is not re-pointed.
const HISTORY = [
  /(^|\/)CHANGELOG\.md$/,
  /(^|\/)RELEASE_NOTES\.md$/,
  /^docs\/releases\//,
  /^docs\/upgrading-to-[\d.]+\.md$/,
  /^scripts\/reorg\//,
  // The design record of these moves names both sides of each one.
  /^docs\/design\/server-structure\.md$/,
];
// Files whose string literals are src-relative module ids (no `src/`).
const ID_FILES = [
  `${SERVER}/eslint.config.mjs`,
  `${SERVER}/materialization_allowlists.mjs`,
  `${SERVER}/module_state_allowlist.mjs`,
  `${SERVER}/driveless_file_url_baseline.mjs`,
];
// Files the build generates (gitignored) that the source imports.
// A path as it reads inside a regular expression literal: backslash first.
const escapeRe = (t) =>
  t.replace(/\\/g, "\\\\").replace(/\//g, "\\/").replace(/\./g, "\\.");
const GENERATED = [`${SRC}/api.ts`];
// Specs whose relative specifiers are lint or lexer fixtures, not imports
// (`check` skips both; the rewrite skips the import-direction fixtures,
// whose paths are synthetic, and keeps the lexer ratchet's real path keys).
const FIXTURE_SPECS = new Set([
  `${SRC}/import_direction.spec.ts`,
  `${SRC}/malloy_lexer_ratchet.spec.ts`,
]);
// Ids that name something other than the moved file in a given ID_FILE.
// `service/environment` in eslint.config.mjs is the directory's index
// (SD_ENVIRONMENT_DIR_INDEX), not today's environment.ts.
// Everywhere else ("*"), the same: a literal naming that directory.
const KEEP_IDS = {
  [`${SERVER}/eslint.config.mjs`]: new Set(["service/environment"]),
  "*": new Set(["service/environment"]),
};
const CODE_EXT = /\.(ts|tsx|mts|cts|js|mjs|cjs)$/;
const TEXT_EXT =
  /\.(ts|tsx|mts|cts|js|mjs|cjs|json|md|ya?ml|sh|toml|txt|malloy)$|(^|\/)Dockerfile[^/]*$/;

// A regular file (a symlink is rewritten through its target, once).
const isFile = (p) => {
  try {
    return fs.lstatSync(path.join(ROOT, p)).isFile();
  } catch {
    return false;
  }
};

// ---------------------------------------------------------------------------
// git
const git = (...args) =>
  execFileSync("git", args, {
    cwd: ROOT,
    encoding: "utf8",
    maxBuffer: 1 << 28,
  });
const tracked = () => [
  ...git("ls-files", "-z").split("\0").filter(Boolean),
  ...GENERATED,
];

// ---------------------------------------------------------------------------
// The move list for one phase, against the tree as it stands.
// Returns { moves: Map<oldRepoPath, newRepoPath>, missing, collisions, auto }.
function planPhase(phase, files, realOf = (p) => p) {
  const inSrc = files
    .filter((f) => f.startsWith(`${SRC}/`))
    .map((f) => f.slice(SRC.length + 1));
  const have = new Set(inSrc);
  const moves = new Map();
  const missing = [];
  // Directory rules, longest prefix first; explicit file rows override.
  const dirs = MAP.dirMoves
    .filter((d) => d.phase === phase)
    .sort((a, b) => b.from.length - a.from.length);
  const explicit = new Map(
    MAP.files.map((f) => [f.from, f]), // any phase: an explicit row wins
  );
  for (const f of inSrc) {
    if (explicit.has(f)) continue;
    const d = dirs.find((d) => f.startsWith(d.from));
    if (d) moves.set(f, d.to + f.slice(d.from.length));
  }
  for (const f of MAP.files.filter((r) => r.phase === phase)) {
    if (f.from === f.to) continue;
    if (have.has(f.from)) moves.set(f.from, f.to);
    else missing.push(f);
  }
  // A spec the map does not know (added since the map was measured) that is
  // named after a file this phase moves goes with it; a loose spec at the
  // top of service/ that imports moved files goes to the directory most of
  // them land in. Both are reported as auto-placed for a person to confirm.
  const auto = [];
  const movedBase = new Map();
  for (const [from, to] of moves)
    if (!/\.spec\.ts$/.test(from) && /\.ts$/.test(from))
      movedBase.set(from.replace(/\.ts$/, ""), to.replace(/\.ts$/, ""));
  const knownSpecs = new Set(MAP.files.map((f) => f.from));
  for (const f of inSrc) {
    if (!/\.spec\.ts$/.test(f) || moves.has(f) || knownSpecs.has(f)) continue;
    const stem = f.replace(/(\.[\w-]+)?\.spec\.ts$/, "");
    const exact = f.replace(/\.spec\.ts$/, "");
    const named = movedBase.get(exact) ?? movedBase.get(stem);
    if (named) {
      const to = path.posix.join(
        path.posix.dirname(named),
        path.posix.basename(f),
      );
      moves.set(f, to);
      auto.push({ from: f, to, why: "named after a moved file" });
      continue;
    }
    // Only a loose spec at the top of service/, which the plan empties,
    // and not one named after a file that stays.
    if (!/^service\/[^/]+$/.test(f)) continue;
    if (have.has(`${exact}.ts`) || have.has(`${stem}.ts`)) continue;
    const text = fs.readFileSync(
      path.join(ROOT, realOf(`${SRC}/${f}`)),
      "utf8",
    );
    const votes = new Map();
    for (const spec of relativeSpecifiers(text)) {
      const target = resolveRel(path.posix.dirname(f), spec, have);
      const to = target && moves.get(target);
      if (to && !/\.spec\.ts$/.test(target)) {
        const d = path.posix.dirname(to);
        votes.set(d, (votes.get(d) ?? 0) + 1);
      }
    }
    // When at least two of the moved files it imports land in one
    // directory: the most common one wins, and the report names it.
    const best = [...votes].sort((a, b) => b[1] - a[1])[0];
    if (best && best[1] >= 2) {
      const to = `${best[0]}/${path.posix.basename(f)}`;
      moves.set(f, to);
      auto.push({ from: f, to, why: `imports ${best[1]} files moving there` });
    }
  }
  // A data file named after a moved module or spec (`x.golden.json` beside
  // `x.spec.ts`), or its bun snapshot, goes with it.
  const byDir = new Map();
  for (const f of inSrc) {
    const d = path.posix.dirname(f);
    if (!byDir.has(d)) byDir.set(d, []);
    byDir.get(d).push(f);
  }
  for (const [from, to] of [...moves]) {
    if (!/\.ts$/.test(from)) continue;
    const dir = path.posix.dirname(from);
    const newDir = path.posix.dirname(to);
    const stem = path.posix.basename(from).replace(/(\.spec)?\.ts$/, "");
    const base = path.posix.basename(from);
    for (const f of byDir.get(dir) ?? []) {
      const name = path.posix.basename(f);
      if (moves.has(f) || explicit.has(f) || /\.ts$/.test(name)) continue;
      if (name.startsWith(`${stem}.`)) moves.set(f, `${newDir}/${name}`);
    }
    const snap = `${dir}/__snapshots__/${base}.snap`;
    if (have.has(snap) && !moves.has(snap))
      moves.set(snap, `${newDir}/__snapshots__/${base}.snap`);
  }
  const collisions = [];
  const dest = new Set();
  for (const [from, to] of moves) {
    if ((have.has(to) && !moves.has(to)) || dest.has(to))
      collisions.push({ from, to });
    dest.add(to);
  }
  for (const c of collisions) moves.delete(c.from);
  return { moves, missing, collisions, auto };
}

// ---------------------------------------------------------------------------
// Resolution of a relative specifier against the OLD tree.
const RESOLVE_TRIES = ["", ".ts", ".tsx", ".d.ts", ".js", ".mjs", "/index.ts"];
function resolveRel(dir, spec, have) {
  const base = path.posix.normalize(path.posix.join(dir, spec));
  const bare = base.replace(/\/+$/, "");
  for (const t of RESOLVE_TRIES) {
    const c = t === "/index.ts" ? bare + t : base + t;
    if (have.has(c)) return c;
  }
  // A `.js` specifier naming a `.ts` file.
  const js = base.replace(/\.js$/, ".ts");
  if (js !== base && have.has(js)) return js;
  return undefined;
}
function* relativeSpecifiers(text) {
  const re = /(['"`])(\.{1,2}\/[^'"`\n$]*)\1/g;
  for (const m of text.matchAll(re)) yield m[2];
}

// Rewrite one specifier from (oldDir -> newDir), the target moving
// oldTarget -> newTarget, keeping the specifier's own suffix style.
function respecify(spec, oldResolvedBase, oldTarget, newTarget, newDir) {
  // What the specifier wrote after the resolved base (extension, /index…).
  const suffixWritten = oldTarget.startsWith(oldResolvedBase)
    ? "" // the spec omitted the tail; keep omitting it
    : null;
  let tail = newTarget;
  if (suffixWritten === "") {
    const omitted = oldTarget.slice(oldResolvedBase.length);
    if (omitted && newTarget.endsWith(omitted))
      tail = newTarget.slice(0, -omitted.length);
  } else if (/\.js$/.test(spec) && /\.ts$/.test(newTarget)) {
    tail = newTarget.replace(/\.ts$/, ".js");
  }
  let rel = path.posix.relative(newDir, tail);
  if (!rel.startsWith(".")) rel = `./${rel}`;
  if (spec.endsWith("/") && !rel.endsWith("/")) rel += "/";
  return rel;
}

// ---------------------------------------------------------------------------
// The rewrites, given the full old->new repo-path map of one phase.
function rewriteAll(phase, repoMoves, oldFiles) {
  const have = new Set(oldFiles);
  // "." is the repository root, which `resolve(import.meta.dir, "../../..")`
  // may name.
  const haveDirs = new Set(["."]);
  for (const f of oldFiles) {
    let d = path.posix.dirname(f);
    while (d !== "." && !haveDirs.has(d)) {
      haveDirs.add(d);
      d = path.posix.dirname(d);
    }
  }
  const newOf = (p) => repoMoves.get(p) ?? p;
  // A directory moves when every tracked file under it moves to one place.
  const dirMoves = new Map();
  for (const d of MAP.dirMoves.filter((d) => d.phase === phase)) {
    const from = `${SRC}/${d.from.replace(/\/$/, "")}`;
    const to = `${SRC}/${d.to.replace(/\/$/, "")}`;
    if ([...repoMoves.keys()].some((k) => k.startsWith(`${from}/`)))
      dirMoves.set(from, to);
  }
  const newOfDir = (d) => {
    for (const [from, to] of [...dirMoves].sort(
      (a, b) => b[0].length - a[0].length,
    ))
      if (d === from || d.startsWith(`${from}/`))
        return to + d.slice(from.length);
    return d;
  };
  // src-relative ids: old -> new, with and without `.ts`.
  const idMap = new Map();
  for (const [o, n] of repoMoves) {
    if (!o.startsWith(`${SRC}/`)) continue;
    const os = o.slice(SRC.length + 1);
    const ns = n.slice(SRC.length + 1);
    idMap.set(os, ns);
    if (/\.ts$/.test(os) && !/\.spec\.ts$/.test(os))
      idMap.set(os.replace(/\.ts$/, ""), ns.replace(/\.ts$/, ""));
  }
  // `service\/model_serving\.ts`, as a regular expression names a file.
  const escapedIds = [];
  for (const [o, n] of idMap)
    if (/\.ts$/.test(o) && o.includes("/"))
      escapedIds.push([
        escapeRe(o),
        escapeRe(n),
      ]);
  const escapedIdMap = new Map(escapedIds);
  const escapedIdRe = escapedIds.length
    ? new RegExp(
        `(?<![\\w/\\\\])(?:${escapedIds
          .map(([o]) => o.replace(/[\\^$.*+?()[\]{}|]/g, "\\$&"))
          .sort((a, b) => b.length - a.length)
          .join("|")})(?![\\w])`,
        "g",
      )
    : undefined;
  const dirIdMap = [...dirMoves]
    .map(([o, n]) => [o.slice(SRC.length + 1), n.slice(SRC.length + 1)])
    .sort((a, b) => b[0].length - a[0].length);
  const idMapHas = (id) => idMap.has(id);
  const mapId = (id) => {
    if (idMap.has(id)) return idMap.get(id);
    for (const [o, n] of dirIdMap)
      if (id === o || id.startsWith(`${o}/`)) return n + id.slice(o.length);
    return undefined;
  };

  const changedFiles = [];
  for (const oldPath of oldFiles) {
    if (!TEXT_EXT.test(oldPath)) continue;
    if (HISTORY.some((r) => r.test(oldPath))) continue;
    // Lint and lexer fixtures are synthetic paths, edited by hand.
    if (oldPath === `${SRC}/import_direction.spec.ts`) continue;
    const newPath = newOf(oldPath);
    const abs = path.join(ROOT, newPath);
    if (!isFile(newPath)) continue;
    const before = fs.readFileSync(abs, "utf8");
    let text = before;
    const oldDir = path.posix.dirname(oldPath);
    const newDir = path.posix.dirname(newPath);

    // 1. Relative specifiers in code, and relative links in markdown.
    const relRewrite = (spec) => {
      const base = path.posix.normalize(path.posix.join(oldDir, spec));
      const target = resolveRel(oldDir, spec, have);
      if (target) {
        const nt = newOf(target);
        if (nt === target && newDir === oldDir) return spec;
        return respecify(spec, base, target, nt, newDir);
      }
      const bare = base.replace(/\/$/, "");
      if (haveDirs.has(bare)) {
        const nd = newOfDir(bare);
        if (nd === bare && newDir === oldDir) return spec;
        let rel = path.posix.relative(newDir, nd) || ".";
        if (!rel.startsWith(".")) rel = `./${rel}`;
        if (spec.endsWith("/")) rel += "/";
        return rel;
      }
      return spec;
    };
    if (CODE_EXT.test(oldPath)) {
      // One pass, so a literal is re-resolved once: a here-relative join
      // (`path.join(__dirname | import.meta.dir |
      // dirname(fileURLToPath(import.meta.url)), "..", "x", …)`), else any
      // relative literal.
      text = text.replace(
        /((?:__dirname|import\.meta\.dirname|import\.meta\.dir|(?:path\.)?dirname\(\s*fileURLToPath\(\s*import\.meta\.url\s*\)\s*\))\s*,\s*)((?:(['"])[^'"\n]*\3\s*,\s*)*(['"])[^'"\n]*\4)|(['"`])(\.{1,2}\/[^'"`\n$]*)\5/g,
        (all, head, args, _q1, _q2, q, lit) => {
          if (lit !== undefined) return `${q}${relRewrite(lit)}${q}`;
          const parts = [...args.matchAll(/(['"])([^'"\n]*)\1/g)].map(
            (m) => m[2],
          );
          const joined = path.posix.join(...parts);
          const spec = joined.startsWith(".") ? joined : `./${joined}`;
          const out = relRewrite(spec);
          if (out === spec) return all;
          return `${head}"${out.replace(/^\.\/(?=\.\.)/, "")}"`;
        },
      );
      // `file.ts:name` and `file.ts#name` keys, and a moved file's id in a
      // regular expression (`/^service\/model_serving\.ts$/`), in server code.
      if (oldPath.startsWith(`${SERVER}/`)) {
        text = text.replace(
          /(['"`])([\w./-]+\.ts)([:#][A-Za-z_$][\w$]*)\1/g,
          (all, q, id, name) => {
            const n = mapId(id);
            return n === undefined ? all : `${q}${n}${name}${q}`;
          },
        );
        // Anchored, and in one pass, so `old_service\/x\.ts` is not touched
        // and A -> B, B -> C never chains.
        if (escapedIdRe)
          text = text.replace(escapedIdRe, (m) => escapedIdMap.get(m) ?? m);
        // A path built from segments: `path.join(SERVER_DIR, "src",
        // "server.ts")`, `path.join(SRC, "service", "model_serving.ts")`.
        text = text.replace(
          /((?:(['"])[\w.-]+\2\s*,\s*)+(['"])[\w.-]+\3)(?=\s*,?\s*\))/g,
          (all, _r, _q1, _q2, offset, whole) => {
            // Only after a server directory: `SRC, "service", …`, or a run
            // that names `src` itself; never after a here-relative head.
            const before = whole.slice(Math.max(0, offset - 60), offset);
            const afterSrcVar = /\b\w*SRC\w*\s*,\s*$/i.test(before);
            const afterServerVar = /\b\w*SERVER\w*\s*,\s*$/i.test(before);
            const segs = [...all.matchAll(/(['"])([\w.-]+)\1/g)].map(
              (m) => m[2],
            );
            if (segs.length < 2) return all;
            const at = segs[0] === "src" && afterServerVar ? 0 : -1;
            // Or segments that spell a src-relative file themselves:
            // `path.join("service", "motly.ts")`.
            const spelled =
              /\.ts$/.test(segs.at(-1)) && idMapHas(segs.join("/"));
            if (at < 0 && !afterSrcVar && !spelled) return all;
            const lead = at >= 0 ? segs.slice(0, 1) : [];
            const tail = (at >= 0 ? segs.slice(1) : segs).join("/");
            const n = mapId(tail);
            if (n === undefined) return all;
            return [...lead, ...n.split("/")].map((x) => `"${x}"`).join(", ");
          },
        );
      }
    }
    if (/\.md$/.test(oldPath)) {
      text = text.replace(
        /\]\((\.{1,2}\/[^)#\s]+)/g,
        (all, spec) => `](${relRewrite(spec)}`,
      );
    }

    // 2. `src/…` paths: from packages/server (`src/x`, `./src/x`), from
    // packages/ (`server/src/x`), or from the repo root or a URL
    // (`packages/server/src/x`). A bare `src/…` in another package that has
    // that path itself is that package's own.
    text = text.replace(
      /((?:\.\.\/)*(?:\.\/)?(?:packages\/server\/|server\/)?)src\/([\w./*-]*[\w*])/g,
      (all, prefix, rest, offset, whole) => {
        const prev = whole[offset - 1] ?? "";
        const fromServer = /(^|\/)server\/$/.test(prefix);
        if (prefix.startsWith("server/") && /[\w.-]/.test(prev)) return all;
        if (!fromServer && /[\w/.-]/.test(prev)) return all;
        const pkg = /^packages\/([^/]+)\//.exec(oldPath)?.[1];
        if (
          !fromServer &&
          pkg &&
          pkg !== "server" &&
          have.has(`packages/${pkg}/src/${rest}`)
        )
          return all;
        const m = mapPathTail(rest, mapId);
        return m === undefined ? all : `${prefix}src/${m}`;
      },
    );

    // 3. src-relative module ids. In the lint configs and allowlists every
    // id (`"health"`, `"service/model_runtime"`, `"a.ts -> b"`); in other
    // server code only a multi-segment one (`"service/dialects/sql/port.ts"`,
    // the path-keyed specs), since a one-word literal is rarely a path.
    const idFile = ID_FILES.includes(oldPath);
    if (
      idFile ||
      (CODE_EXT.test(oldPath) && oldPath.startsWith(`${SERVER}/`))
    ) {
      const keep = KEEP_IDS[oldPath] ?? KEEP_IDS["*"];
      const ok = (id) => idFile || /^[\w-]+(\/[\w.-]+)+$/.test(id);
      text = text.replace(/(['"`])([\w./ >#$-]+)\1/g, (all, q, body) => {
        if (body.includes(" -> ")) {
          const [a, b] = body.split(" -> ");
          // A pair's halves are always files, never a directory.
          const na = (ok(a) && mapId(a)) || a;
          const nb = (ok(b) && mapId(b)) || b;
          return `${q}${na} -> ${nb}${q}`;
        }
        if (keep.has(body) || /\s/.test(body)) return all;
        // `file.ts#exportName` (the test-seam and export lists).
        const hash = /^([\w./-]+\.ts)#([\w$]+)$/.exec(body);
        if (hash) {
          const n = mapId(hash[1]);
          return n === undefined ? all : `${q}${n}#${hash[2]}${q}`;
        }
        if (!ok(body)) return all;
        const n = mapId(body);
        return n === undefined ? all : `${q}${n}${q}`;
      });
    }
    if (idFile) {
      // Paths inside regular expressions: service\/governance\/ir
      for (const [o, n] of dirIdMap) {
        const eo = escapeRe(o);
        const en = escapeRe(n);
        text = text.split(`^${eo}`).join(`^${en}`);
      }
    }
    if (text !== before && oldPath.startsWith(`${SERVER}/`))
      text = keepSortedRuns(before, text);
    if (text !== before) {
      fs.writeFileSync(abs, text);
      changedFiles.push(newPath);
    }
  }
  return changedFiles;
}

// A run of one-line list entries (`"a",` or `"a": value,`) that was sorted
// before the rewrite is sorted again after it: the ratchet lists and their
// specs require their order, and a moved path changes it.
const ENTRY = /^(\s*)(['"])([^'"\n]+)\2(\s*:[^\n]*)?,\s*$/;
function keepSortedRuns(before, after) {
  const a = before.split("\n");
  const b = after.split("\n");
  if (a.length !== b.length) return after;
  const cmps = [
    (x, y) => (x < y ? -1 : x > y ? 1 : 0),
    (x, y) => x.localeCompare(y),
  ];
  let i = 0;
  while (i < b.length) {
    if (!ENTRY.test(a[i])) {
      i++;
      continue;
    }
    let j = i;
    while (j < a.length && ENTRY.test(a[j]) && ENTRY.test(b[j])) j++;
    if (j - i >= 2) {
      const keyOf = (l) => ENTRY.exec(l)[3];
      const old = a.slice(i, j).map(keyOf);
      const cmp = cmps.find((c) =>
        old.every((k, n) => n === 0 || c(old[n - 1], k) <= 0),
      );
      if (cmp && a.slice(i, j).join() !== b.slice(i, j).join()) {
        const run = b.slice(i, j).sort((x, y) => cmp(keyOf(x), keyOf(y)));
        b.splice(i, j - i, ...run);
      }
    }
    i = Math.max(j, i + 1);
  }
  return b.join("\n");
}

// Every glob over server paths a phase met, old -> as rewritten. After the
// phase each is expanded on the old tree: a file it matched that the
// rewritten glob no longer matches is reported, since a path filter or
// review rule silently stopped covering it.
const GLOBS_SEEN = new Map();
function reportNarrowedGlobs(repoMoves, oldFiles) {
  const src = oldFiles
    .filter((f) => f.startsWith(`${SRC}/`))
    .map((f) => f.slice(SRC.length + 1));
  for (const [from, to] of GLOBS_SEEN) {
    const was = globRe(from);
    const now = globRe(to);
    const lost = src
      .filter((f) => was.test(f))
      .map((f) => repoMoves.get(`${SRC}/${f}`)?.slice(SRC.length + 1) ?? f)
      .filter((f) => !now.test(f));
    if (lost.length)
      console.log(
        `glob narrowed: src/${from}${to === from ? "" : ` (now src/${to})`} no longer covers ${lost.length}: ${lost.slice(0, 6).join(", ")}${lost.length > 6 ? ", …" : ""}`,
      );
  }
  GLOBS_SEEN.clear();
}

// A path after `src/`: a moved file (with or without its extension), a file
// under a moved directory, or a glob over one. Returns the new tail, or
// undefined when nothing it names moves.
function mapPathTail(rest, mapId) {
  // Strip a trailing sentence dot.
  const trail = rest.match(/\.+$/)?.[0] ?? "";
  const body = trail ? rest.slice(0, -trail.length) : rest;
  const direct = mapId(body);
  if (direct !== undefined) {
    if (body.includes("*")) GLOBS_SEEN.set(body, direct);
    return direct + trail;
  }
  // `dir/**`, `dir/*.ts`: map the directory part.
  const glob = body.indexOf("*");
  if (glob > 0) {
    const dir = body.slice(0, glob).replace(/\/$/, "");
    const n = mapId(dir);
    const to = n === undefined ? body : n + body.slice(dir.length);
    GLOBS_SEEN.set(body, to);
    if (n !== undefined) return to + trail;
  }
  return undefined;
}

// ---------------------------------------------------------------------------
// The guard edits a move needs that are not a path (plan §5.2, A1; decided for
// this push 2026-12-19): R15 admits the leaves core/ reads (service/locks/,
// deprecations/, the hash primitives), and its fixtures say so. Applied with
// M1; each edit is anchored, idempotent, and refuses a tree it does not
// recognise.
const GUARD_EDITS = [
  {
    // R21's own ratchet is the only excuse for R21: a pair the shared
    // allowlist excuses for another rule is still judged by R21.
    file: `${SERVER}/eslint.config.mjs`,
    anchor: "            if (Object.hasOwn(allow, key)) continue;\n            context.report({",
    replace:
      '            if (r.id !== "R21" && Object.hasOwn(allow, key)) continue;\n            context.report({',
  },
  {
    // The bundle's outputs follow their entry points' places under src/, so
    // they move with them; find each where the build wrote it.
    file: `${SERVER}/build.ts`,
    anchor: [
      'fs.renameSync("./dist/server.js", "./dist/server.mjs");',
      'fs.renameSync("./dist/instrumentation.js", "./dist/instrumentation.mjs");',
    ].join("\n"),
    replace: [
      "const emitted = (candidates: string[]): string => {",
      "   const found = candidates.find((c) => fs.existsSync(c));",
      '   if (!found) throw new Error(`build output not found: ${candidates.join(" | ")}`);',
      "   return found;",
      "};",
      'fs.renameSync(emitted(["./dist/server.js", "./dist/boot/server.js"]), "./dist/server.mjs");',
      "fs.renameSync(",
      '   emitted(["./dist/instrumentation.js", "./dist/boot/instrumentation.js"]),',
      '   "./dist/instrumentation.mjs",',
      ");",
    ].join("\n"),
  },
  {
    file: `${SERVER}/build.ts`,
    anchor: '} else if (fs.existsSync("./dist/package_load_worker.js")) {',
    replace: [
      '} else if (fs.existsSync("./dist/service/package/load/package_load_worker.js")) {',
      "   fs.renameSync(",
      '      "./dist/service/package/load/package_load_worker.js",',
      '      "./dist/package_load_worker.mjs",',
      "   );",
      '   for (const d of ["package/load", "package", ""]) {',
      "      try {",
      '         fs.rmdirSync(`./dist/service/${d}`.replace(/\\/$/, ""));',
      "      } catch {",
      "         /* non-empty: leave it */",
      "      }",
      "   }",
      '} else if (fs.existsSync("./dist/package_load_worker.js")) {',
    ].join("\n"),
  },
  {
    file: `${SERVER}/eslint.config.mjs`,
    anchor: [
      "         !/^settings(\\/|$)/.test(m) &&",
      "         !isRootLeaf(m),",
      "      allowTypeImports: false,",
      "      message:",
      '         "service/core/ imports only itself, materialization/domain/, settings/ and the root leaves; it reads storage/ through an interface",',
    ].join("\n"),
    replace: [
      "         !/^settings(\\/|$)/.test(m) &&",
      "         !/^service\\/locks(\\/|$)/.test(m) &&",
      "         !/^deprecations(\\/|$)/.test(m) &&",
      '         m !== "service/address/digest" &&',
      "         !isRootLeaf(m),",
      "      allowTypeImports: false,",
      "      message:",
      '         "service/core/ imports only itself, materialization/domain/, settings/, service/locks/, deprecations/, the hash primitives and the root leaves; it reads storage/ through an interface",',
    ].join("\n"),
  },
  {
    file: `${SERVER}/eslint.config.mjs`,
    anchor: [
      "//   R15 (SD-R13) service/core/** imports only service/core,",
      "//       materialization/domain, settings/** and the root leaves (a root file",
      "//       that is not an entry point); storage/** only through an interface.",
    ].join("\n"),
    replace: [
      "//   R15 (SD-R13) service/core/** imports only service/core,",
      "//       materialization/domain, settings/**, service/locks/**,",
      "//       deprecations/**, the hash primitives and the root leaves (a root",
      "//       file that is not an entry point); storage/** only through an",
      "//       interface.",
    ].join("\n"),
  },
  {
    file: `${SRC}/import_direction.spec.ts`,
    anchor:
      '   it("R15 (SD-R13): service/core imports only core, materialization/domain, settings and root leaves", () => {',
    replace:
      '   it("R15 (SD-R13): service/core imports only core, materialization/domain, settings, locks, deprecations, the hash primitives and root leaves", () => {',
  },
  {
    file: `${SRC}/import_direction.spec.ts`,
    anchor: [
      '         `import { r } from "../materialization/run/table_claims";`,',
      "      ]) {",
    ].join("\n"),
    replace: [
      '         `import { r } from "../materialization/run/table_claims";`,',
      '         `import { a } from "../address/stored_address";`,',
      "      ]) {",
    ].join("\n"),
  },
  {
    file: `${SRC}/import_direction.spec.ts`,
    anchor: [
      '               `import type { components } from "../../api";`,',
      '            ].join("\\n"),',
    ].join("\n"),
    replace: [
      '               `import type { components } from "../../api";`,',
      '               `import { Lock } from "../locks";`,',
      '               `import { noteDeprecated } from "../../deprecations/registry";`,',
      '               `import { sha256 } from "../address/digest";`,',
      '            ].join("\\n"),',
    ].join("\n"),
  },
];
function applyGuardEdits() {
  const texts = new Map();
  for (const e of GUARD_EDITS) {
    const text =
      texts.get(e.file) ?? fs.readFileSync(path.join(ROOT, e.file), "utf8");
    if (text.includes(e.replace)) {
      texts.set(e.file, text);
      continue;
    }
    if (!text.includes(e.anchor))
      throw new Error(
        `${e.file}: guard edit anchor not found; apply it by hand:\n${e.replace}`,
      );
    texts.set(
      e.file,
      text.replace(e.anchor, () => e.replace),
    );
  }
  for (const [f, t] of texts) fs.writeFileSync(path.join(ROOT, f), t);
  return [...texts.keys()];
}

// ---------------------------------------------------------------------------
// The declared public files (R21): installed after the last phase.
function installModulePublic() {
  const target = path.join(ROOT, SERVER, "module_public.mjs");
  const cfgPath = path.join(ROOT, SERVER, "eslint.config.mjs");
  let cfg = fs.readFileSync(cfgPath, "utf8");
  // Installed already: a re-run never re-seeds the ratchet, which would
  // absorb new violations into it.
  if (cfg.includes("./module_public.mjs")) return false;
  const edits = [
    [
      'import { MODULE_STATE_ALLOWLIST } from "./module_state_allowlist.mjs";\n',
      'import { MODULE_STATE_ALLOWLIST } from "./module_state_allowlist.mjs";\nimport { MODULE_PUBLIC_RULE } from "./module_public.mjs";\n',
    ],
    [
      "const IMPORT_DIRECTION_RULES = [\n",
      "const IMPORT_DIRECTION_RULES = [\n   // R21: a module's internals are its own (module_public.mjs).\n   MODULE_PUBLIC_RULE,\n",
    ],
  ];
  // Every anchor first, so a missing one leaves nothing half-installed.
  for (const [anchor] of edits)
    if (!cfg.includes(anchor))
      throw new Error(
        `eslint.config.mjs: anchor not found, install R21 by hand: ${JSON.stringify(anchor.slice(0, 60))}`,
      );
  for (const [anchor, repl] of edits) cfg = cfg.replace(anchor, repl);
  fs.copyFileSync(path.join(HERE, "module_public.mjs"), target);
  fs.copyFileSync(
    path.join(HERE, "module_public.d.mts"),
    path.join(ROOT, SERVER, "module_public.d.mts"),
  );
  fs.copyFileSync(
    path.join(HERE, "module_public.spec.ts.txt"),
    path.join(ROOT, SRC, "module_public.spec.ts"),
  );
  fs.writeFileSync(cfgPath, cfg);
  return true;
}

// R21's ratchet: today's outside imports of a module's internals, read by
// ESLint itself so the list is exactly what the rule reports.
async function seedModulePublicAllowlist() {
  const serverDir = path.join(ROOT, SERVER);
  const { createRequire } = await import("node:module");
  const req = createRequire(path.join(serverDir, "package.json"));
  const { loadESLint } = req("eslint");
  const ESLint = await loadESLint({ useFlatConfig: true });
  // R21 as ESLint reports it; the pairs the shared allowlist excuses are
  // judged directly below.
  const eslint = new ESLint({ cwd: serverDir });
  const results = await eslint.lintFiles(["src/**/*.ts"]);
  const keys = new Set();
  for (const r of results)
    for (const m of r.messages) {
      const hit = /^Import direction R21: .*\((.+ -> .+)\)$/.exec(m.message);
      if (hit) keys.add(hit[1]);
    }
  // A pair the shared allowlist excuses never reports, so R21 judges those
  // pairs directly: its ratchet is its own and excuses nothing else.
  const { pathToFileURL } = await import("node:url");
  const cfg = await import(
    pathToFileURL(path.join(serverDir, "eslint.config.mjs")).href
  );
  const mp = await import(
    pathToFileURL(path.join(serverDir, "module_public.mjs")).href
  );
  for (const key of Object.keys(cfg.IMPORT_DIRECTION_ALLOWLIST ?? {})) {
    const [f, m] = key.split(" -> ");
    if (mp.MODULE_PUBLIC_RULE.from(f) && mp.MODULE_PUBLIC_RULE.to(m, f))
      keys.add(key);
  }
  const sorted = [...keys].sort();
  const file = path.join(serverDir, "module_public.mjs");
  const text = fs.readFileSync(file, "utf8");
  const body = sorted
    .map((k) => `   ${JSON.stringify(k)}: "reorg",`)
    .join("\n");
  const out = text.replace(
    /export const MODULE_PUBLIC_ALLOWLIST = \{(?:\}|\n[\s\S]*?\n\});/,
    `export const MODULE_PUBLIC_ALLOWLIST = {\n${body}\n};`,
  );
  if (!out.includes("export const MODULE_PUBLIC_RULE"))
    throw new Error("module_public.mjs: seeding lost MODULE_PUBLIC_RULE");
  fs.writeFileSync(file, out);
  return sorted.length;
}

// ---------------------------------------------------------------------------
// check: what still points at an old path, and what the map no longer finds.
function check({ quiet } = {}) {
  // What is on disk, as the checkout has it: an unstaged deletion is gone.
  // The generated api.ts is the one file allowed to be absent.
  const files = tracked().filter((f) => fs.existsSync(path.join(ROOT, f)));
  const have = new Set([...files, ...GENERATED]);
  const problems = [];
  const warnings = [];
  const allOld = new Map();
  for (const r of MAP.files) allOld.set(r.from, r.to);
  const oldDirs = MAP.dirMoves.map((d) => d.from.replace(/\/$/, ""));
  // 1. Sources still in place.
  for (const [from, to] of allOld)
    if (have.has(`${SRC}/${from}`))
      problems.push(`unmoved: src/${from} (-> src/${to})`);
  for (const d of oldDirs)
    if (files.some((f) => f.startsWith(`${SRC}/${d}/`)))
      problems.push(`unmoved directory: src/${d}/`);
  // 2. Relative specifiers that resolve to nothing.
  const importRe =
    /(?:\bfrom\s*|\bimport\s*\(\s*|\brequire\s*\(\s*|\bmock\.module\s*\(\s*|\bimport\s+)(['"])(\.{1,2}\/[^'"\n]+)\1/g;
  for (const f of files) {
    if (!f.startsWith(`${SERVER}/`) || !CODE_EXT.test(f)) continue;
    if (/\/(node_modules|dist)\//.test(f) || FIXTURE_SPECS.has(f)) continue;
    if (GENERATED.includes(f)) continue;
    const text = fs.readFileSync(path.join(ROOT, f), "utf8");
    for (const m of text.matchAll(importRe)) {
      const spec = m[2];
      // A fixture: the import sits inside a string on its line.
      const line = text.slice(text.lastIndexOf("\n", m.index) + 1, m.index);
      if ((line.match(/['"`]/g) ?? []).length % 2 === 1) continue;
      // A Malloy `import "../x.malloy"` in a model text, an asset.
      if (/\.\w+$/.test(spec) && !/\.(ts|tsx|js|mjs|cjs)$/.test(spec)) continue;
      if (!resolveRel(path.posix.dirname(f), spec, have))
        problems.push(`unresolved import: ${f}: ${spec}`);
    }
  }
  // 3. `src/<old path>` anywhere in tracked text, and old ids in ID_FILES.
  const oldIds = new Set();
  for (const from of allOld.keys()) {
    oldIds.add(from);
    if (/\.ts$/.test(from)) oldIds.add(from.replace(/\.ts$/, ""));
  }
  for (const f of files) {
    if (!TEXT_EXT.test(f) || HISTORY.some((r) => r.test(f))) continue;
    if (/\/(node_modules|dist)\//.test(f)) continue;
    const text = fs.readFileSync(path.join(ROOT, f), "utf8");
    for (const m of text.matchAll(
      /(?:packages\/server\/|\.\/|(?<![\w/.-]))src\/([\w./-]*\w)/g,
    )) {
      const tail = m[1];
      if (have.has(`${SRC}/${tail}`)) continue;
      if (oldIds.has(tail) || oldDirs.some((d) => tail.startsWith(`${d}/`)))
        problems.push(`stale path: ${f}: src/${tail}`);
    }
    // A glob over server paths that no longer matches anything: a path
    // filter or a review rule that went silent.
    for (const m of text.matchAll(
      /(?:packages\/server\/|\.\/|(?<![\w/.-]))src\/([\w./-]*\*[\w./*-]*)/g,
    )) {
      if (
        !m[0].startsWith("packages/server/") &&
        !f.startsWith(`${SERVER}/`) &&
        !/^\.github\//.test(f)
      )
        continue;
      const re = globRe(m[1]);
      if (
        ![...have].some(
          (h) => h.startsWith(`${SRC}/`) && re.test(h.slice(SRC.length + 1)),
        )
      )
        warnings.push(`warning: glob matches nothing: ${f}: src/${m[1]}`);
    }
    if (ID_FILES.includes(f)) {
      const keep = KEEP_IDS[f] ?? KEEP_IDS["*"];
      for (const m of text.matchAll(/(['"`])([\w./ >-]+)\1/g))
        for (const id of m[2].split(" -> "))
          if (
            oldIds.has(id) &&
            !keep.has(id) &&
            !have.has(`${SRC}/${id}`) &&
            !have.has(`${SRC}/${id}.ts`)
          )
            problems.push(`stale id: ${f}: ${id}`);
    }
  }
  // 4. Declared public files that do not exist.
  const mp = path.join(ROOT, SERVER, "module_public.mjs");
  if (fs.existsSync(mp)) problems.push(...declaredButMissing(have));
  if (!quiet) for (const p of [...warnings, ...problems]) console.log(p);
  return problems;
}

function globRe(glob) {
  let re = "";
  for (let i = 0; i < glob.length; i++) {
    const c = glob[i];
    if (c === "*" && glob[i + 1] === "*") {
      re += ".*";
      i++;
      if (glob[i + 1] === "/") i++;
    } else if (c === "*") re += "[^/]*";
    else re += c.replace(/[.+?^${}()|[\]\\]/g, "\\$&");
  }
  return new RegExp(`^${re}$`);
}

function declaredButMissing(have) {
  const out = [];
  const text = fs.readFileSync(
    path.join(ROOT, SERVER, "module_public.mjs"),
    "utf8",
  );
  const block =
    /export const MODULE_PUBLIC = \{([\s\S]*?)\n\};/.exec(text)?.[1] ?? "";
  for (const m of block.matchAll(/"([\w/]+)":\s*\[([^\]]*)\]/g)) {
    const mod = m[1];
    for (const e of m[2].matchAll(/"([\w/]+)"/g)) {
      const id = e[1] === "index" ? `${mod}/index` : `${mod}/${e[1]}`;
      if (!have.has(`${SRC}/${id}.ts`) && !have.has(`${SRC}/${id}/index.ts`))
        out.push(`declared public but missing: src/${id}.ts`);
    }
    if (![...have].some((f) => f.startsWith(`${SRC}/${mod}/`)))
      out.push(`declared module missing: src/${mod}/`);
  }
  return out;
}

// ---------------------------------------------------------------------------
function plan(phases) {
  let files = tracked();
  let total = 0;
  const report = { missing: [], collisions: [], auto: [] };
  const real = new Map(); // simulated path -> path on disk
  const realOf = (p) => real.get(p) ?? p;
  for (const phase of phases) {
    const p = planPhase(phase, files, realOf);
    total += p.moves.size;
    console.log(`${phase}: ${p.moves.size} files move`);
    report.missing.push(...p.missing.map((m) => ({ phase, ...m })));
    report.collisions.push(...p.collisions.map((m) => ({ phase, ...m })));
    report.auto.push(...p.auto.map((m) => ({ phase, ...m })));
    // Simulate the phase so the next one plans against the moved tree.
    const moved = new Map(
      [...p.moves].map(([o, n]) => [`${SRC}/${o}`, `${SRC}/${n}`]),
    );
    files = files.map((f) => {
      const n = moved.get(f);
      if (n) real.set(n, realOf(f));
      return n ?? f;
    });
  }
  console.log(`total: ${total}`);
  for (const m of report.missing)
    console.log(
      `drift: ${m.phase} src/${m.from} is gone (map row -> src/${m.to})`,
    );
  for (const m of report.collisions)
    console.log(
      `collision: ${m.phase} src/${m.from} -> src/${m.to} (destination exists)`,
    );
  for (const m of report.auto)
    console.log(
      `auto-placed: ${m.phase} src/${m.from} -> src/${m.to} (${m.why})`,
    );
  // Loose files left where the plan empties a place.
  const after = new Set(files);
  const loose = [...after].filter((f) =>
    /^packages\/server\/src\/service\/[^/]+\.ts$/.test(f),
  );
  for (const f of loose) console.log(`unmapped: ${f} stays loose in service/`);
  return report;
}

// A longer specifier can push a line past the print width: format what the
// phase touched with the repository's own prettier, when it is installed.
function formatChanged(files) {
  const bin = path.join(ROOT, "node_modules", ".bin", "prettier");
  // Only the server package, whose prettier config the repo root lacks.
  const code = [...new Set(files)].filter(
    (f) => f.startsWith(`${SERVER}/`) && CODE_EXT.test(f) && isFile(f),
  );
  if (!code.length) return;
  if (!fs.existsSync(bin)) {
    console.log("prettier is not installed: run it over the changed files");
    return;
  }
  for (let i = 0; i < code.length; i += 200)
    execFileSync(
      bin,
      ["--write", "--log-level", "warn", ...code.slice(i, i + 200)],
      {
        cwd: ROOT,
        stdio: "inherit",
      },
    );
}

// Commits carry a DCO sign-off by the configured identity, and any
// `--trailer "<Key: value>"` given, after it.
function commitAll(subject, trailers) {
  const name = git("config", "user.name").trim();
  const email = git("config", "user.email").trim();
  const lines = [`Signed-off-by: ${name} <${email}>`, ...trailers];
  git("add", "-A");
  // A phase that had nothing left to move: no empty commit.
  if (!git("diff", "--cached", "--name-only").trim()) return;
  git("commit", "-q", "-m", `${subject}\n\n${lines.join("\n")}`);
}

async function apply(phases, { commit, trailers }) {
  if (git("status", "--porcelain").trim())
    throw new Error("the working tree is not clean; commit or discard first");
  for (const phase of phases) {
    const files = tracked();
    const p = planPhase(phase, files);
    for (const m of p.missing)
      console.log(`drift: ${phase} src/${m.from} is gone; skipped`);
    for (const c of p.collisions)
      console.log(`collision: ${phase} src/${c.from} -> src/${c.to}; skipped`);
    for (const a of p.auto)
      console.log(
        `auto-placed: ${phase} src/${a.from} -> src/${a.to} (${a.why})`,
      );
    const repoMoves = new Map(
      [...p.moves].map(([o, n]) => [`${SRC}/${o}`, `${SRC}/${n}`]),
    );
    const tracked0 = new Set(files);
    for (const n of repoMoves.values())
      if (fs.existsSync(path.join(ROOT, n)) && !tracked0.has(n))
        throw new Error(
          `${n} exists on disk but is not tracked; remove it before ${phase} (nothing moved)`,
        );
    for (const [o, n] of repoMoves) {
      fs.mkdirSync(path.join(ROOT, path.dirname(n)), { recursive: true });
      git("mv", o, n);
    }
    const changed = rewriteAll(phase, repoMoves, files);
    reportNarrowedGlobs(repoMoves, files);
    const guarded = phase === "M1" ? applyGuardEdits() : [];
    formatChanged([...changed, ...repoMoves.values(), ...guarded]);
    console.log(
      `${phase}: moved ${repoMoves.size}, rewrote ${changed.length} files`,
    );
    if (commit) {
      commitAll(
        `refactor(server): reorg ${phase}, generated by scripts/reorg/reorg.mjs (#2789)`,
        trailers,
      );
    }
  }
  if (phases.includes("M4")) {
    if (!installModulePublic()) {
      console.log("R21 is already installed; its ratchet is left as it is");
      return;
    }
    const n = await seedModulePublicAllowlist();
    formatChanged([
      `${SERVER}/module_public.mjs`,
      `${SERVER}/module_public.d.mts`,
      `${SRC}/module_public.spec.ts`,
      `${SERVER}/eslint.config.mjs`,
    ]);
    console.log(
      `R21 installed; ${n} outside imports of internals seeded as its ratchet`,
    );
    if (commit) {
      commitAll(
        "chore(server): declared public files per module and their lint (R21), ratchet seeded (#2789)",
        trailers,
      );
    }
  }
}

// ---------------------------------------------------------------------------
const [cmd, ...rest] = process.argv.slice(2);
const opt = (name) => rest.includes(name);
const phaseArg = rest[rest.indexOf("--phase") + 1];
const phases = rest.includes("--phase")
  ? (phaseArg ?? "").split(",")
  : PHASES;

try {
  const unknown = phases.filter((p) => !PHASES.includes(p));
  if (unknown.length)
    throw new Error(
      `--phase takes a list of ${PHASES.join(", ")}; got ${JSON.stringify(unknown.join(",") || phaseArg)}`,
    );
  if (cmd === "plan") plan(phases);
  else if (cmd === "apply") {
    const trailers = rest
      .map((a, i) => (a === "--trailer" ? rest[i + 1] : undefined))
      .filter(Boolean);
    await apply(phases, { commit: opt("--commit"), trailers });
  } else if (cmd === "check") {
    const problems = check();
    console.log(`${problems.length} problem(s)`);
    process.exitCode = problems.length ? 1 : 0;
  } else {
    console.log(
      "usage: node scripts/reorg/reorg.mjs plan|apply|check [--root <dir>] [--phase M1,M2] [--commit] [--trailer <line>]",
    );
    process.exitCode = 2;
  }
} catch (e) {
  console.error(String(e?.message ?? e));
  process.exitCode = 1;
}
