// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Markdown scenario interpreter (FitNesse-style). A scenario is a folder with a
// `scenario.md` that reads like a story — starting data as tables, Malloy in code
// blocks, a publish step, and query/expect pairs — plus an optional `hooks.ts`
// escape hatch for exotic steps (e.g. orchestrated/operator builds).
//
// A parsed scenario implements the same `Scenario` interface the TS scenarios did
// (`packages` + `sourceTables` for the orchestrator's up-front setup, `run()` as a
// step executor), so the lib/ + orchestrator layer is unchanged.
//
// Section grammar (ASCII-friendly, human-authored):
//   ## Publisher [<name>]               [body: `- SOME_ENV: value` bullets passed as extra
//                                       env]  -> (re)start the publisher; following steps run
//                                       against it
//   ## Data <conn>.<table>              + a GFM table (headers `name:type`)  -> seed
//   ## Mutate <conn>.<table>            + a GFM table (append) OR a ```sql block
//   ## Model [<pkg>/]<path.malloy>      + a ```malloy block                  -> write model
//   ## Publish [<pkg>] [(forceRefresh, sources=a[+b])]  [body: `expect binding: src -> conn`]
//   ## Delete [<pkg>]                    -> unload + DELETE the package from serving
//   ## Forget [<pkg>]                    -> DELETE the latest successful materialization's
//                                        record (record-only: its tables stay)
//   ## Destination tables|files|drop <table>|cleanup [(dest=lake, schema=main, snapshots=7d, files=1d)]
//                                        -> the storage-destination table routes; `tables` and
//                                        `files` take an Expect: table (`name` / `table`),
//                                        `cleanup` an optional `deleted: <n>` body key
//   ## Build refused [<pkg>]             [body: `cites: <substring>`, `excludes: <substring>`;
//                                        `${pg.password}` / `${pg.user}` / `${pg.host}` are
//                                        substituted with the throwaway container's values, so a
//                                        redaction check can name a secret only the harness knows]
//   ## Compile <label> (pkg=P[, refused]) + ```malloy (appended source) + `cites:` -> /compile
//   ## Warns [<pkg>]                     [body: `cites: <substring>`]  -> package warning
//   ## Preview [<pkg>]                   + `- <source>[.<view>]: serves|live|awaiting_build` lines ->
//                                        POST /packages?dryRun=true on the package's own tree,
//                                        asserting each source's serve verdict, or one view's
//   ## Republish [refused] [<pkg>]       [body: `cites: <substring>`]  -> POST /packages with the
//                                        package's own tree as its location (the author-in-the-loop
//                                        publish gate); `refused` asserts a 4xx
//   ## Bind [<pkg>] [(empty|clear|bad|lost|from=<publisher>)]  -> orchestrator manifestLocation PATCH;
//                                        `bad` asserts the PATCH is refused (400 MANIFEST_NOT_FOUND)
//                                        and applied nothing; `lost` deletes the bound manifest file
//   ## Binding [<pkg>]                   + `status: <manifestBindingStatus>` -> the package's /status entry
//   ## Query <label> [(again|refused)]   + ```malloy (or reuse last) + Expect: GFM table
//                                        [body: `givens: NAME=v; OTHER=v` to supply runtime
//                                        givens; `columns: exact` to assert the Expect table's
//                                        columns are the COMPLETE result column set]
//   ## Build [refused] (orchestrated, …) + `- <src> -> <name> @ <dest> [(failed)]` lines;
//                                        `(failed)` = instructed but expected to FAIL, asserted
//                                        against the manifest's `failures`. An unmarked source is
//                                        asserted built AND absent from `failures`.
//   ## Build refusals [(pkg=P)]          + GFM table `source [| tier | reason | origin]` -> assert the
//                                        compiled build plan's REFUSED sources (examined and
//                                        refused, as opposed to never present). An EMPTY table
//                                        asserts nothing was refused. Runs nothing.
//   ## Build targets [(pkg=P)]           + GFM table `source | writes [| entity]` -> assert the
//                                        compiled build plan's persist sources and the physical
//                                        name each writes. An `entity` column groups by content
//                                        address: same label = same sourceEntityId, different
//                                        labels must differ (the label is arbitrary).
//   ## Note | ## Attention              -> a prose callout (`> …` blockquote),
//                                          surfaced in the report's attention block
//   ## Connection <name> (type=postgres|ducklake)  -> DECLARE a connection wired into the
//                                        config (pre-pass; a postgres points at the source
//                                        warehouse, a ducklake gets its own catalog+storage).
//                                        WITHOUT type= (and with a ```sql block) it RUNS SQL —
//                                        add an Expect: table to compare its rows, or `(rows=<n>)`
//                                        to assert only the count (an order-independent claim).
//   ## Hook <exportName>                -> call hooks.ts export(api, assert)
//   ## Restart [(init, refused)]        -> reboot the active publisher (store kept unless `init`);
//                                        `(refused)` + `cites: <substring>` asserts the boot refuses
//                                        its store: up, readiness 503, liveness 200, the reason in
//                                        /api/v0/status initError
//   ## Stop                             -> stop the active publisher, keeping its server root, so
//                                        its store can be read (`## Ledger`) or edited (`## Store`)
//   ## Store <label>                    + ```sql -> run the SQL on the stopped publisher's
//                                        publisher.db, as an operator does with the duckdb CLI
//   ## Ledger                           + `count: <n>|all` and/or an Expect: table `version [| name |
//                                        checksum | compatible]`, rows matched by version ->
//                                        assert the stopped store's schema_migrations; a checksum of
//                                        `this release` is this build's; the ledger is printed
//   ## Move store                       -> move the active publisher's server root to another
//                                        directory (a volume at a new mount point); its next boot
//                                        takes different ports
// Server-facing steps (Publish/Query/Build/Compile/Warns/Bind/Connection/Rejected)
// accept `(pub=<name>)` to target a specific started publisher instead of the
// active one — e.g. query p1 and p2 side by side without switching active — and
// `(env=<name>)` to target a specific environment (default: the primary env; a
// publisher serves all configured environments). `## Model <pkg>/<path> (env=…)`
// registers the package under that environment.
// Front matter: `id`, `package`, `title`, `tags: a, b`, `requires: dialect:x`.

import { existsSync, mkdtempSync, rmSync, unlinkSync, writeFileSync } from "fs";
import os from "os";
import path from "path";
import { Rest } from "./rest";
import { log, sleep } from "./util";

/** The default environment every scenario runs in unless a step says `(env=…)`. */
const PRIMARY_ENV = "default";
import {
   Assert,
   type ConnectionDecl,
   type PackageSpec,
   type Scenario,
   type ScenarioContext,
   type SourceTable,
} from "../scenarios/framework";

interface Col {
   name: string;
   type: string;
}
interface Table {
   cols: Col[];
   rows: string[][];
}

/** One `## Manifest` line: an entry a host would send, with its per-entry stamps. */
interface ManifestEntrySpec {
   src: string;
   table: string;
   dest: string;
   /** The build plan has no id for this source; use the name as the handle. */
   unplanned: boolean;
   fallback?: string;
   asof?: string;
   fresh?: number;
}

/**
 * How a source that reads a persisted upstream computed its rows, as a scenario
 * states it and as the entry's `upstreamReuse` reports it: `reused` = read from
 * the upstream's stored table, `recomputed` = the upstream was recomputed from
 * its definition and inlined into this build.
 */
type UpstreamReuse = "reused" | "recomputed";

// Server-facing steps carry an optional `env` (from `(env=…)`), selecting which
// environment the step runs against; it defaults to PRIMARY_ENV. A publisher
// process serves every configured environment, so env is orthogonal to `pub`.
type Step =
   | { kind: "model"; env: string; pkg: string; path: string; malloy: string }
   | {
        kind: "publish";
        pub?: string;
        env: string;
        pkg: string;
        bindings: { source: string; conn: string }[];
        /** `expect upstreams: src -> reused|recomputed`, against the build's manifest. */
        upstreams: { source: string; mode: UpstreamReuse }[];
        forceRefresh: boolean;
        reseed: boolean;
        sourceNames?: string[];
        async: boolean;
        label?: string;
        /** `(version=…)`: the published version to build; omitted, latest. */
        versionId?: string;
     }
   | { kind: "await"; label?: string }
   | {
        kind: "orchestratedBuild";
        pub?: string;
        env: string;
        pkg: string;
        refused: boolean;
        sources: {
           src: string;
           name: string;
           dest: string;
           failed: boolean;
           /**
            * `(reused)` / `(recomputed)`: how a source that reads a persisted
            * upstream computed its rows, asserted against its entry's
            * `upstreamReuse`.
            */
           upstreams?: UpstreamReuse;
        }[];
        references: { src: string; from?: string }[];
        cites?: string;
        excludes?: string;
     }
   | {
        kind: "delete";
        pub?: string;
        env: string;
        pkg: string;
     }
   | {
        kind: "forget";
        pub?: string;
        env: string;
        pkg: string;
     }
   | {
        kind: "destination";
        pub?: string;
        env: string;
        action: "tables" | "files" | "drop" | "cleanup";
        dest: string;
        schema: string;
        table?: string;
        snapshotsAgeMs?: number;
        filesAgeMs?: number;
        deleted?: number;
        /** `tables` only: an expected non-200 status, in place of an `Expect:` table. */
        status?: number;
        /**
         * `tables` only: how long the listing may take to settle. Re-read until
         * it matches `expect` or the time is up; the last listing is compared.
         */
        withinMs?: number;
        expect?: Table;
     }
   | {
        kind: "buildRefused";
        pub?: string;
        env: string;
        pkg: string;
        cites: string;
        excludes?: string;
        /** `(version=…)`: the published version whose build must be refused. */
        versionId?: string;
     }
   | {
        kind: "query";
        pub?: string;
        env: string;
        pkg: string;
        label: string;
        malloy?: string;
        again: boolean;
        refused: boolean;
        cites?: string;
        expect?: Table;
        givens?: Record<string, string>;
        exactColumns: boolean;
        /** `servedFrom: storage` — assert which tier produced the answer. */
        servedFrom?: string;
        /** `(version=…)`: the published version to query; omitted, latest. */
        versionId?: string;
     }
   | {
        kind: "buildRefusals";
        pub?: string;
        env: string;
        pkg: string;
        expect: Table;
     }
   | {
        kind: "buildTargets";
        pub?: string;
        env: string;
        pkg: string;
        expect: Table;
     }
   | { kind: "mutate"; conn: string; table: string; rows?: Table; sql?: string }
   | { kind: "sql"; label: string; sql: string; expect: Table }
   | {
        kind: "operator";
        conn: string;
        sql: string;
        expect?: Table;
     }
   | {
        kind: "connection";
        pub?: string;
        env: string;
        conn: string;
        sql: string;
        refused: boolean;
        cites?: string;
        expect?: Table;
        expectRows?: number;
     }
   | {
        kind: "rejected";
        pub?: string;
        env: string;
        pkg: string;
        cites?: string;
     }
   | {
        kind: "warns";
        pub?: string;
        env: string;
        pkg: string;
        cites: string;
     }
   | {
        kind: "compile";
        pub?: string;
        env: string;
        pkg: string;
        label: string;
        source: string;
        refused: boolean;
        cites?: string;
     }
   | {
        kind: "manifest";
        pub?: string;
        env: string;
        pkg: string;
        entries: ManifestEntrySpec[];
     }
   | {
        kind: "bind";
        pub?: string;
        env: string;
        pkg: string;
        variant: "full" | "empty" | "clear" | "bad" | "lost";
        from?: string;
        fresh?: number;
        asof?: string;
        fallback?: string;
     }
   | {
        /** `## Binding [<pkg>]`: the manifestBindingStatus its /status entry reports. */
        kind: "binding";
        pub?: string;
        env: string;
        pkg: string;
        status: string;
     }
   | {
        kind: "publisher";
        name?: string;
        extraEnv?: Record<string, string>;
     }
   | {
        /** `## Preview <pkg>`: a dry-run publish and the verdicts it predicts. */
        kind: "preview";
        pub?: string;
        env: string;
        pkg: string;
        expects: { source: string; view?: string; verdict: string }[];
     }
   | {
        kind: "republish";
        pub?: string;
        env: string;
        pkg: string;
        refused: boolean;
        cites?: string;
     }
   | {
        kind: "restart";
        init: boolean;
        /** `(refused)`: the boot must refuse its store, citing `cites`. */
        refused: boolean;
        cites?: string;
     }
   | { kind: "stop" }
   | { kind: "store"; label: string; sql: string }
   | { kind: "ledger"; expect?: Table; count?: number | "all" }
   | { kind: "move" }
   | {
        /** `## Version <pkg>@<x.y.z>`: publish an immutable version. */
        kind: "version";
        pub?: string;
        env: string;
        pkg: string;
        version: string;
        malloy: string;
        /** `(scope=version|package)`: the package's materialization scope. */
        scope?: string;
        refused: boolean;
        /** `reason:` the refusal's `Error.reason`, asserted exactly. */
        reason?: string;
        cites?: string;
     }
   | {
        /** `## Latest` (PUT …/latest) or `## Archive` / `## Unarchive` (PATCH …/versions/{v}). */
        kind: "versionLifecycle";
        action: "latest" | "archive" | "unarchive";
        pub?: string;
        env: string;
        pkg: string;
        version: string;
        refused: boolean;
        reason?: string;
     }
   | {
        /** `## Versions [<pkg>]`: assert the published versions, highest first. */
        kind: "versions";
        pub?: string;
        env: string;
        pkg: string;
        expect: Table;
     }
   | { kind: "hook"; name: string };

interface ParsedMd {
   id: string;
   title: string;
   tags: string[];
   requires: string[];
   note?: { since?: string; text: string };
   defaultPackage: string;
   steps: Step[];
   dataSeeds: { conn: string; table: string; data: Table }[];
   connectionDecls: ConnectionDecl[];
}

/**
 * Per-section grammar: the header attributes `(k=v, flag)` and the body keys
 * `key: value` each section kind actually READS. Anything else is a parse error.
 *
 * This exists because the failure it prevents is invisible: a misspelled
 * `excldues:` or `(row=1)` is simply not read, the assertion it was supposed to
 * carry never runs, and the scenario passes — reporting success for a check that
 * does not exist. The same goes for a key that is valid on a DIFFERENT kind (an
 * `excludes:` on a step whose branch never consumed it, which is precisely how a
 * silently-passing redaction check reached this suite). Strictness here converts
 * every one of those into a loud failure at load, before anything runs.
 *
 * Adding a handler means adding its keys here — the parse error names the section
 * and lists what is legal, so the next author is told rather than left guessing.
 */
const UNIVERSAL_ATTRS = ["pub", "env"] as const;
const SECTION_SPEC: Record<string, { attrs?: string[]; keys?: string[] }> = {
   note: { attrs: ["since"] },
   attention: { attrs: ["since"] },
   publisher: {},
   data: {},
   mutate: {},
   model: {},
   publish: {
      attrs: ["sources", "forcerefresh", "reseed", "async", "label", "version"],
   },
   await: { attrs: ["label"] },
   delete: {},
   forget: {},
   destination: {
      attrs: ["dest", "schema", "snapshots", "files", "within"],
      keys: ["deleted", "status"],
   },
   build: {
      attrs: ["orchestrated", "pkg", "version"],
      // `reference:` is an orchestrated-build body line, not an assertion key.
      keys: ["cites", "excludes", "reference"],
   },
   query: {
      attrs: ["again", "refused", "pkg", "version"],
      keys: ["cites", "givens", "columns", "servedfrom"],
   },
   sql: {},
   operator: {},
   connection: {
      attrs: ["type", "refused", "rows", "metadataschema", "datapath"],
      keys: ["cites"],
   },
   rejected: { keys: ["cites"] },
   warns: { keys: ["cites"] },
   republish: { attrs: ["refused"], keys: ["cites"] },
   compile: { attrs: ["pkg", "refused"], keys: ["cites"] },
   bind: {
      attrs: [
         "bad",
         "lost",
         "empty",
         "clear",
         "from",
         "fresh",
         "asof",
         "fallback",
      ],
   },
   binding: { keys: ["status"] },
   manifest: { attrs: ["pkg"] },
   restart: { attrs: ["init", "refused"], keys: ["cites"] },
   stop: {},
   store: {},
   ledger: { keys: ["count"] },
   move: {},
   // Package versions: publish one, move latest, archive, and assert the list.
   version: { attrs: ["scope", "refused"], keys: ["reason", "cites"] },
   latest: { attrs: ["refused"], keys: ["reason"] },
   archive: { attrs: ["refused"], keys: ["reason"] },
   unarchive: { attrs: ["refused"], keys: ["reason"] },
   versions: {},
   hook: {},
};

/**
 * Step kinds that legitimately assert NOTHING — they exist for their side effect
 * (write a model, seed rows, boot a publisher, run operator DDL, PATCH a manifest).
 * Every other kind must contribute at least one check, or the step ran and verified
 * nothing: a `## Connection` with neither an `Expect:` table nor `(rows=N)` executes
 * its SQL and passes silently, which reads in the report exactly like a real check.
 *
 * Measured at RUN time as a delta on the check count, not statically: several steps
 * assert only through helpers (`compareRows`), so counting `assert.` calls in the
 * source would undercount and exempt the wrong kinds.
 *
 * `publish` is exempt for now because `expect binding:` lines are optional and most
 * scenarios publish purely to trigger a build. That leaves the analogous hole a
 * misspelled `expect bindng:` would fall into — see the note in the commit; it wants
 * a line-shape check on the publish body rather than an accounting rule.
 *
 * `hook` is exempt deliberately: a hook is sometimes pure setup (dropping a catalog),
 * and requiring a check there only teaches authors to write a tautological
 * `assert.ok(..., true)` to satisfy the rule, which is worse than nothing.
 */
export function stepMustAssert(kind: string): boolean {
   return !SIDE_EFFECT_ONLY_STEPS.has(kind);
}

const SIDE_EFFECT_ONLY_STEPS = new Set([
   "model",
   "mutate",
   "operator",
   "publisher",
   "restart",
   "stop",
   "store",
   "move",
   "bind",
   "manifest",
   "hook",
   "publish",
]);

/**
 * Candidate body keys in a section: a lowercase `word:` at the start of a line.
 * Fenced code blocks are skipped (Malloy's `group_by:` is not a body key), as are
 * blockquotes, table rows, and bullets (`- SOME_ENV: value` is publisher env,
 * and `expect binding: …` has a space before the colon so it never matches).
 * Prose is excluded in practice by the lowercase-first-word rule.
 */
function bodyKeys(body: string[]): string[] {
   const keys = new Set<string>();
   let inFence = false;
   for (const raw of body) {
      if (/^\s*```/.test(raw)) {
         inFence = !inFence;
         continue;
      }
      if (inFence) continue;
      if (/^\s*[>|\-*]/.test(raw)) continue;
      const m = raw.match(/^ {0,3}([a-z][a-z0-9_]*)\s*:/);
      if (m) keys.add(m[1].toLowerCase());
   }
   return [...keys];
}

/** Reject unknown attributes / body keys on a section (see {@link SECTION_SPEC}). */
function validateSection(
   kind: string,
   header: string,
   attrs: Record<string, string | boolean>,
   body: string[],
): void {
   const spec = SECTION_SPEC[kind];
   if (!spec) return; // unknown kind is reported by the switch's default
   const legalAttrs = new Set<string>([
      ...(spec.attrs ?? []),
      ...UNIVERSAL_ATTRS,
   ]);
   for (const a of Object.keys(attrs)) {
      if (!legalAttrs.has(a)) {
         throw new Error(
            `## ${header}: unknown attribute "${a}". Valid for "${kind}": ` +
               `${[...legalAttrs].sort().join(", ")}`,
         );
      }
   }
   const legalKeys = new Set(spec.keys ?? []);
   for (const k of bodyKeys(body)) {
      if (!legalKeys.has(k)) {
         throw new Error(
            `## ${header}: unknown body key "${k}:". ` +
               (legalKeys.size
                  ? `Valid for "${kind}": ${[...legalKeys].sort().join(", ")}`
                  : `"${kind}" takes no body keys`),
         );
      }
   }
}

/** Split a `key: a, b, c` front-matter value into a trimmed, non-empty list. */
function csv(value: string | undefined): string[] {
   return (value ?? "")
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
}

// ─────────────────────────── parsing ───────────────────────────

function parseMarkdown(text: string, fallbackId: string): ParsedMd {
   const lines = text.split("\n");
   let i = 0;

   // Optional YAML-ish front matter: a leading `---` … `---` block of key: value.
   const fm: Record<string, string> = {};
   if (lines[0]?.trim() === "---") {
      i = 1;
      for (; i < lines.length && lines[i].trim() !== "---"; i++) {
         const m = lines[i].match(/^([a-zA-Z_][\w-]*)\s*:\s*(.+)$/);
         if (m) fm[m[1].toLowerCase()] = m[2].trim();
      }
      i++; // skip the closing ---
   }

   const id = fm.id ?? fallbackId;
   const tags = csv(fm.tags);
   const requires = csv(fm.requires);
   const defaultPackage = fm.package ?? id.toLowerCase();
   let title = fm.title ?? id;

   // Title (H1) — everything else before the first `## ` is prose.
   for (; i < lines.length && !lines[i].startsWith("## "); i++) {
      const h1 = lines[i].trim().match(/^#\s+(.*)$/);
      if (h1) title = h1[1].trim();
   }

   // Split the remainder into sections.
   const sections: { header: string; body: string[] }[] = [];
   let cur: { header: string; body: string[] } | null = null;
   for (; i < lines.length; i++) {
      const line = lines[i];
      if (line.startsWith("## ")) {
         if (cur) sections.push(cur);
         cur = { header: line.slice(3).trim(), body: [] };
      } else if (cur) {
         cur.body.push(line);
      }
   }
   if (cur) sections.push(cur);

   const steps: Step[] = [];
   const dataSeeds: { conn: string; table: string; data: Table }[] = [];
   const connectionDecls: ConnectionDecl[] = [];

   let note: { since?: string; text: string } | undefined;

   for (const sec of sections) {
      const { kind, arg, attrs } = parseHeader(sec.header);
      validateSection(kind, sec.header, attrs, sec.body);
      validateSubstitutions(sec.header, sec.body);
      if (kind === "note" || kind === "attention") {
         // A prose callout, not a step. Strip leading `> ` blockquote markers so
         // the stored note is clean; the .md keeps them for nicer rendering.
         // `## Note (since=YYYY-MM-DD)` records when the concern was raised, so
         // the report can age it (surface follow-ups ignored for too long).
         const text = sec.body
            .map((l) => l.replace(/^\s*>\s?/, "").trimEnd())
            .join("\n")
            .trim();
         const since = attrs.since as string | undefined;
         if (text) {
            note = note
               ? { since: note.since ?? since, text: `${note.text}\n\n${text}` }
               : { since, text };
         }
         continue;
      }
      if (kind === "publisher") {
         const extraEnv = extractPublisherEnv(sec.body, sec.header);
         steps.push({
            kind: "publisher",
            name: arg.trim() || undefined,
            extraEnv: Object.keys(extraEnv).length ? extraEnv : undefined,
         });
         continue;
      }
      // `(pub=<name>)` targets a specific (already-started) publisher for this
      // step, instead of the active one — so a scenario can query p1 and p2
      // side by side without switching the active publisher between them.
      const pub = attrs.pub as string | undefined;
      // `(env=<name>)` targets a specific environment (a publisher serves all of
      // them); defaults to the primary environment. Model declarations use it to
      // register the package under that environment.
      const env = (attrs.env as string) || PRIMARY_ENV;
      switch (kind) {
         case "data": {
            const [conn, table] = splitConnTable(arg);
            dataSeeds.push({
               conn,
               table,
               data: requireDataTable(sec.body, sec.header),
            });
            break;
         }
         case "mutate": {
            const [conn, table] = splitConnTable(arg);
            const sql = extractCode(sec.body, "sql");
            if (sql) steps.push({ kind: "mutate", conn, table, sql });
            else
               steps.push({
                  kind: "mutate",
                  conn,
                  table,
                  rows: requireDataTable(sec.body, sec.header),
               });
            break;
         }
         case "model": {
            const { pkg, rel } = splitPkgPath(arg, defaultPackage);
            const malloy = extractCode(sec.body, "malloy");
            if (!malloy)
               throw new Error(`## Model ${arg}: missing a \`\`\`malloy block`);
            steps.push({ kind: "model", env, pkg, path: rel, malloy });
            break;
         }
         case "publish": {
            const pkg = arg.trim() || defaultPackage;
            const bindings = parseBindings(sec.body);
            const upstreams = parseUpstreams(sec.body);
            // `(sources=a)` builds ONLY the named persist source(s) — the
            // `sourceNames` build filter. Multiple names are `+`-separated
            // (comma is the attribute delimiter). Omitted = build them all.
            const sourceNames = attrs.sources
               ? String(attrs.sources)
                    .split("+")
                    .map((s) => s.trim())
                    .filter(Boolean)
               : undefined;
            // `(async[, label=x])` fires the build WITHOUT awaiting completion, so a
            // following step can observe it in flight (e.g. a conflicting build);
            // `## Await x` (or scenario teardown) drains it. Bindings can't be
            // asserted on an async publish — it hasn't finished.
            steps.push({
               kind: "publish",
               pub,
               env,
               pkg,
               bindings,
               upstreams,
               forceRefresh: !!attrs.forcerefresh,
               reseed: !!attrs.reseed,
               sourceNames,
               async: !!attrs.async,
               label: attrs.label as string | undefined,
               versionId: (attrs.version as string | undefined) || undefined,
            });
            break;
         }
         case "await": {
            steps.push({
               kind: "await",
               label: arg.trim() || (attrs.label as string) || undefined,
            });
            break;
         }
         case "delete": {
            steps.push({
               kind: "delete",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
            });
            break;
         }
         case "forget": {
            steps.push({
               kind: "forget",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
            });
            break;
         }
         case "destination": {
            const [verb, ...rest] = arg.split(/\s+/).filter(Boolean);
            const action = (verb ?? "").toLowerCase();
            const base = {
               kind: "destination" as const,
               pub,
               env,
               dest: (attrs.dest as string) || "lake",
               schema: (attrs.schema as string) || "main",
            };
            const status = firstKey(sec.body, "status");
            if (attrs.within !== undefined && action !== "tables")
               throw new Error(
                  `## Destination ${action}: (within=) applies only to ## Destination tables`,
               );
            if (attrs.within !== undefined && status !== undefined)
               throw new Error(
                  `## Destination tables: (within=) waits for an Expect: table, not a status:`,
               );
            if (status !== undefined && action !== "tables")
               throw new Error(
                  `## Destination ${action}: status: applies only to ## Destination tables`,
               );
            if (action === "tables" && status !== undefined) {
               // A refused listing: the status is the whole assertion, so an
               // Expect: table beside it would never be compared.
               if (!/^\d{3}$/.test(status))
                  throw new Error(
                     `## Destination tables: status must be an HTTP status code, got ${status}`,
                  );
               if (parseExpectTable(sec.body))
                  throw new Error(
                     `## Destination tables: give status: or an Expect: table, not both`,
                  );
               steps.push({ ...base, action, status: Number(status) });
            } else if (action === "tables" || action === "files") {
               steps.push({
                  ...base,
                  action,
                  ...(attrs.within !== undefined
                     ? { withinMs: parseWithin(attrs.within) }
                     : {}),
                  expect: requireExpectTable(sec.body, sec.header),
               });
            } else if (action === "drop") {
               if (rest.length !== 1)
                  throw new Error(
                     `## Destination drop: expected one table name`,
                  );
               steps.push({ ...base, action, table: rest[0] });
            } else if (action === "cleanup") {
               const deleted = firstKey(sec.body, "deleted");
               steps.push({
                  ...base,
                  action,
                  snapshotsAgeMs: parseAge(attrs.snapshots, "snapshots"),
                  filesAgeMs: parseAge(attrs.files, "files"),
                  deleted: deleted === undefined ? undefined : Number(deleted),
               });
            } else {
               throw new Error(
                  `## Destination ${arg}: expected tables, files, drop <table> or cleanup`,
               );
            }
            break;
         }
         case "build": {
            // "## Build targets" asserts what the compiled build plan CONTAINS
            // (a source -> written-name table); it runs nothing.
            // "## Build refused …" (arg begins with "refused") asserts a build
            // fails/refuses. "## Build (orchestrated, …)" runs a caller-instructed
            // build; combine as "## Build refused (orchestrated, …)".
            if (/^targets\b/i.test(arg)) {
               steps.push({
                  kind: "buildTargets",
                  pub,
                  env,
                  pkg: (attrs.pkg as string) ?? defaultPackage,
                  expect: requireExpectTable(sec.body, sec.header),
               });
               break;
            }
            // Tested before the `refused` prefix below: this asserts the plan's
            // OTHER collection and runs nothing, where "## Build refused" runs a
            // build and asserts it fails.
            if (/^refusals\b/i.test(arg)) {
               const expect = requireExpectTable(sec.body, sec.header);
               if (!expect.cols.some((c) => c.name === "source")) {
                  throw new Error(
                     `section "## ${sec.header}" requires a "source" column ` +
                        `(optionally "tier" and "reason"); got: ${expect.cols.map((c) => c.name).join(", ")}`,
                  );
               }
               steps.push({
                  kind: "buildRefusals",
                  pub,
                  env,
                  pkg: (attrs.pkg as string) ?? defaultPackage,
                  expect,
               });
               break;
            }
            const refused = /^refused\b/i.test(arg);
            const pkg =
               (attrs.pkg as string) ??
               (arg.replace(/^refused/i, "").trim() || defaultPackage);
            if (attrs.orchestrated) {
               // An orchestrated build sends the caller's instructions as they
               // are; nothing here would carry a version, so one given would
               // be dropped and the step would build latest without saying so.
               if (attrs.version !== undefined) {
                  throw new Error(
                     `${sec.header}: (version=) is not supported with (orchestrated); ` +
                        `drop one of them.`,
                  );
               }
               const { sources, references } = parseOrchestratedBody(sec.body);
               // `refused` asserts the RUN failed, so it records no per-source
               // outcome to check `(failed)` against. Marking one there asks for
               // an assertion the step cannot make; say which shape is meant.
               if (refused && sources.some((src) => src.failed)) {
                  throw new Error(
                     `${sec.header}: \`(failed)\` is meaningless on a refused build — ` +
                        `a refused run commits no manifest. Drop \`refused\` to assert ` +
                        `a part-way failure, or drop \`(failed)\` to assert the whole run fails.`,
                  );
               }
               steps.push({
                  kind: "orchestratedBuild",
                  pub,
                  env,
                  pkg,
                  refused,
                  sources,
                  references,
                  cites: firstKey(sec.body, "cites"),
                  excludes: firstKey(sec.body, "excludes"),
               });
            } else {
               const cites = firstKey(sec.body, "cites") ?? "";
               steps.push({
                  kind: "buildRefused",
                  pub,
                  env,
                  pkg,
                  cites,
                  excludes: firstKey(sec.body, "excludes"),
                  versionId: (attrs.version as string | undefined) || undefined,
               });
            }
            break;
         }
         case "query": {
            const again = !!attrs.again;
            const refused = !!attrs.refused;
            const pkg = (attrs.pkg as string) ?? defaultPackage;
            const malloy = extractCode(sec.body, "malloy");
            // `givens: NAME=value; OTHER=value` — runtime givens supplied with the
            // query, so a scenario can exercise a given-carrying request in
            // markdown instead of a hook.
            const givens = parseKeyValues(firstKey(sec.body, "givens"));
            // `columns: exact` — the Expect table's columns are the COMPLETE result
            // column set. Needed because compareRows only checks the columns it was
            // given, so an unexpected EXTRA column is otherwise invisible.
            const exactColumns = /^exact$/i.test(
               firstKey(sec.body, "columns") ?? "",
            );
            // `servedFrom: storage` — the only direct evidence a materialized
            // table was read. Rows cannot supply it: a correct tier and a live
            // fallback return the same answer by design, so a scenario that
            // asserts only rows passes whether or not the tier was used.
            const servedFrom = firstKey(sec.body, "servedfrom")?.trim();
            if (servedFrom && refused) {
               throw new Error(
                  `## Query ${arg.trim()}: "servedFrom:" with "refused" — a ` +
                     `query that fails produced no answer, so there is no tier ` +
                     `for it to have come from.`,
               );
            }
            if (refused) {
               steps.push({
                  kind: "query",
                  pub,
                  env,
                  pkg,
                  label: arg.trim(),
                  malloy,
                  again,
                  refused: true,
                  cites: firstKey(sec.body, "cites"),
                  givens,
                  exactColumns,
                  servedFrom,
                  versionId: (attrs.version as string | undefined) || undefined,
               });
            } else {
               steps.push({
                  kind: "query",
                  pub,
                  env,
                  pkg,
                  label: arg.trim(),
                  malloy,
                  again,
                  refused: false,
                  expect: requireExpectTable(sec.body, sec.header),
                  givens,
                  exactColumns,
                  servedFrom,
                  versionId: (attrs.version as string | undefined) || undefined,
               });
            }
            break;
         }
         case "sql": {
            const sql = extractCode(sec.body, "sql");
            if (!sql)
               throw new Error(`## SQL ${arg}: missing a \`\`\`sql block`);
            steps.push({
               kind: "sql",
               label: arg.trim() || "sql",
               sql,
               expect: requireExpectTable(sec.body, sec.header),
            });
            break;
         }
         case "operator": {
            const sql = extractCode(sec.body, "sql");
            if (!sql)
               throw new Error(`## Operator ${arg}: missing a \`\`\`sql block`);
            steps.push({
               kind: "operator",
               conn: arg.trim(),
               sql,
               // Optional: provisioning DDL asserts nothing, a read asserts rows.
               expect: parseExpectTable(sec.body),
            });
            break;
         }
         case "connection": {
            // Two forms share this header. With a `(type=…)` attribute it DECLARES
            // a connection to wire into the config (a pre-pass artifact, like a
            // package — not a runtime step); otherwise it RUNS SQL against an
            // existing connection (the original behavior).
            if (attrs.type) {
               const kind = String(attrs.type).toLowerCase();
               if (
                  kind !== "postgres" &&
                  kind !== "ducklake" &&
                  kind !== "duckdb"
               ) {
                  throw new Error(
                     `## Connection ${arg}: unsupported type="${attrs.type}" (expected postgres | ducklake | duckdb)`,
                  );
               }
               const metadataSchema =
                  typeof attrs.metadataschema === "string"
                     ? attrs.metadataschema
                     : undefined;
               if (metadataSchema !== undefined && kind !== "ducklake")
                  throw new Error(
                     `## Connection ${arg}: metadataSchema applies only to type=ducklake`,
                  );
               if (
                  metadataSchema !== undefined &&
                  !/^[A-Za-z_][A-Za-z0-9_]*$/.test(metadataSchema)
               )
                  throw new Error(
                     `## Connection ${arg}: metadataSchema must be a plain identifier, got ${metadataSchema}`,
                  );
               const dataPathRaw = attrs.datapath;
               if (dataPathRaw !== undefined) {
                  if (kind !== "ducklake")
                     throw new Error(
                        `## Connection ${arg}: dataPath applies only to type=ducklake`,
                     );
                  if (dataPathRaw !== "recorded")
                     throw new Error(
                        `## Connection ${arg}: dataPath must be "recorded" (omit bucketUrl), got ${String(dataPathRaw)}`,
                     );
               }
               connectionDecls.push({
                  env,
                  name: arg.trim(),
                  kind,
                  ...(metadataSchema ? { metadataSchema } : {}),
                  ...(dataPathRaw !== undefined
                     ? { recordedDataPath: true }
                     : {}),
               });
               break;
            }
            const sql = extractCode(sec.body, "sql");
            if (!sql)
               throw new Error(
                  `## Connection ${arg}: missing a \`\`\`sql block`,
               );
            // A non-refused `## Connection` can assert its result: a GFM table
            // compares rows, or `rows=<n>` asserts only the count (for an
            // order-independent claim like "exactly one of these tables exists").
            steps.push({
               kind: "connection",
               pub,
               env,
               conn: arg.trim(),
               sql,
               refused: !!attrs.refused,
               cites: firstKey(sec.body, "cites"),
               expect: attrs.refused ? undefined : parseExpectTable(sec.body),
               expectRows:
                  attrs.rows !== undefined ? Number(attrs.rows) : undefined,
            });
            break;
         }
         case "rejected": {
            steps.push({
               kind: "rejected",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
               cites: firstKey(sec.body, "cites"),
            });
            break;
         }
         case "warns": {
            steps.push({
               kind: "warns",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
               cites: firstKey(sec.body, "cites") ?? "",
            });
            break;
         }
         case "preview": {
            // A dry-run publish of the package's own tree, asserting the serve
            // verdict it predicts for each source, or for one source's view.
            const expects: {
               source: string;
               view?: string;
               verdict: string;
            }[] = [];
            for (const line of sec.body) {
               const m =
                  /^\s*-\s*([A-Za-z_][\w]*)(?:\.([A-Za-z_][\w]*))?\s*:\s*(serves|live|awaiting_build)\s*$/.exec(
                     line,
                  );
               if (m) {
                  expects.push({
                     source: m[1],
                     ...(m[2] ? { view: m[2] } : {}),
                     verdict: m[3],
                  });
               }
            }
            if (expects.length === 0) {
               throw new Error(
                  `## Preview ${arg}: expected at least one \`- <source>[.<view>]: serves|live|awaiting_build\` line`,
               );
            }
            steps.push({
               kind: "preview",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
               expects,
            });
            break;
         }
         case "republish": {
            // Re-publish a package through the POST /packages endpoint (the
            // author-in-the-loop gate), distinct from `## Publish` (a build). With
            // `(refused)` it asserts the publish is rejected (e.g. a collision)
            // and cites the reason.
            steps.push({
               kind: "republish",
               pub,
               env,
               pkg: arg.replace(/^refused/i, "").trim() || defaultPackage,
               refused: /^refused\b/i.test(arg) || !!attrs.refused,
               cites: firstKey(sec.body, "cites"),
            });
            break;
         }
         case "compile": {
            // Compile-check a model on demand (POST /compile), without loading the
            // package into the serving set — the deterministic way to assert a
            // model does/doesn't compile. `source` is appended to the target model
            // for namespace context; omit it to compile the model as-is.
            const pkg = (attrs.pkg as string) ?? defaultPackage;
            const source = extractCode(sec.body, "malloy") ?? "";
            steps.push({
               kind: "compile",
               pub,
               env,
               pkg,
               label: arg.trim() || "compile",
               source,
               refused: !!attrs.refused,
               cites: firstKey(sec.body, "cites"),
            });
            break;
         }
         case "manifest": {
            // A host authoring a manifest BY HAND, rather than `## Bind` replaying
            // one the publisher produced. That is a real consumer's flow — the
            // orchestrator writes these — and the interesting cases are the ones
            // the publisher would never generate itself: an entry for a source it
            // refused to build, a stale generation, a table it does not own.
            const entries = parseManifestBody(sec.body);
            if (entries.length === 0) {
               throw new Error(
                  `${sec.header}: no entries — expected \`- <source> -> <table> @ <destination>\` lines`,
               );
            }
            steps.push({
               kind: "manifest",
               pub,
               env,
               pkg: (attrs.pkg as string) ?? (arg.trim() || defaultPackage),
               entries,
            });
            break;
         }
         case "bind": {
            // Simulate the orchestrator binding a manifest: full = re-serve the
            // last build's manifest via manifestLocation; empty = a present-but-
            // empty manifest (host says "nothing to serve" → live); clear =
            // manifestLocation:null (revert to the publisher's local-store rebind);
            // bad = a refused PATCH naming a manifest that is not there; lost =
            // the bound manifest's file disappears from the store, no PATCH.
            const variants = ["bad", "lost", "empty", "clear"].filter(
               (v) => attrs[v],
            );
            if (variants.length > 1) {
               throw new Error(
                  `${sec.header}: (${variants.join(", ")}) are alternatives — pick one`,
               );
            }
            // `bad` and `lost` write no manifest, so a manifest-shaping attribute
            // would be silently ignored.
            const shaping = ["from", "fresh", "asof", "fallback"].filter(
               (a) => attrs[a] !== undefined,
            );
            if ((attrs.bad || attrs.lost) && shaping.length) {
               throw new Error(
                  `${sec.header}: (${shaping.join(", ")}) shapes a manifest that ` +
                     `(${attrs.bad ? "bad" : "lost"}) never writes`,
               );
            }
            const variant = attrs.bad
               ? "bad"
               : attrs.lost
                 ? "lost"
                 : attrs.empty
                   ? "empty"
                   : attrs.clear
                     ? "clear"
                     : "full";
            // `fresh=<seconds>` / `asof=<iso>` / `fallback=<live|stale_ok|fail>`
            // stamp freshness fields onto each bound entry — for exercising the
            // freshness gate (age = now - asof vs the window).
            steps.push({
               kind: "bind",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
               variant,
               from: attrs.from as string | undefined,
               fresh:
                  attrs.fresh !== undefined ? Number(attrs.fresh) : undefined,
               asof: attrs.asof as string | undefined,
               fallback: attrs.fallback as string | undefined,
            });
            break;
         }
         case "binding": {
            const status = firstKey(sec.body, "status");
            if (!status) {
               throw new Error(
                  `${sec.header}: needs \`status: <unbound|bound|bind_failed>\``,
               );
            }
            steps.push({
               kind: "binding",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
               status,
            });
            break;
         }
         case "restart": {
            // `(init)` reboots with --init: re-copies packages (picks up a mid-run
            // `## Model` edit) and resets the store. Bare `## Restart` preserves the
            // materialization store (no --init).
            const cites = firstKey(sec.body, "cites");
            if (!!attrs.refused !== (cites !== undefined)) {
               throw new Error(
                  `## ${sec.header}: (refused) and \`cites:\` go together: a refused restart names what it cites`,
               );
            }
            steps.push({
               kind: "restart",
               init: !!attrs.init,
               refused: !!attrs.refused,
               cites,
            });
            break;
         }
         case "stop": {
            steps.push({ kind: "stop" });
            break;
         }
         case "store": {
            const sql = extractCode(sec.body, "sql");
            if (!sql) {
               throw new Error(`## ${sec.header}: needs a \`\`\`sql block`);
            }
            steps.push({ kind: "store", label: arg.trim(), sql });
            break;
         }
         case "ledger": {
            const expect = parseExpectTable(sec.body);
            const countKey = firstKey(sec.body, "count");
            if (!expect && countKey === undefined) {
               throw new Error(
                  `## ${sec.header}: needs \`count: <n>\`, an Expect: table, or both`,
               );
            }
            if (expect) {
               const known = new Set([
                  "version",
                  "name",
                  "checksum",
                  "compatible",
               ]);
               const unknown = expect.cols.filter((c) => !known.has(c.name));
               if (
                  !expect.cols.some((c) => c.name === "version") ||
                  unknown.length
               ) {
                  throw new Error(
                     `## ${sec.header}: the Expect table needs a "version" column, and may add ` +
                        `"name", "checksum" and "compatible"` +
                        (unknown.length
                           ? `; unknown: ${unknown.map((c) => c.name).join(", ")}`
                           : ""),
                  );
               }
            }
            // `all`: as many rows as this build has migrations, so a scenario
            // does not need editing each time a migration is added.
            const count: number | "all" | undefined =
               countKey === undefined
                  ? undefined
                  : countKey.trim() === "all"
                    ? "all"
                    : Number(countKey);
            if (
               count !== undefined &&
               count !== "all" &&
               !Number.isInteger(count)
            ) {
               throw new Error(
                  `## ${sec.header}: count: must be a whole number or \`all\``,
               );
            }
            steps.push({ kind: "ledger", expect, count });
            break;
         }
         case "move": {
            if (arg.trim() !== "store") {
               throw new Error(
                  `## ${sec.header}: the step is \`## Move store\``,
               );
            }
            steps.push({ kind: "move" });
            break;
         }
         case "hook": {
            steps.push({ kind: "hook", name: arg.trim() });
            break;
         }
         case "version": {
            // `## Version <pkg>@<x.y.z> (scope=…, refused)` + the package's model.
            const { pkg, version } = splitPkgVersion(arg, sec.header);
            const malloy = extractCode(sec.body, "malloy");
            if (!malloy)
               throw new Error(
                  `## ${sec.header}: missing a \`\`\`malloy block — the version's model`,
               );
            const refused = !!attrs.refused;
            const reason = firstKey(sec.body, "reason")?.trim();
            const cites = firstKey(sec.body, "cites");
            if ((reason || cites) && !refused) {
               throw new Error(
                  `## ${sec.header}: "reason:" / "cites:" describe a refusal; add \`refused\`, or drop them`,
               );
            }
            steps.push({
               kind: "version",
               pub,
               env,
               pkg,
               version,
               malloy,
               scope: attrs.scope as string | undefined,
               refused,
               reason,
               cites,
            });
            break;
         }
         case "latest":
         case "archive":
         case "unarchive": {
            const { pkg, version } = splitPkgVersion(arg, sec.header);
            const refused = !!attrs.refused;
            const reason = firstKey(sec.body, "reason")?.trim();
            if (reason && !refused) {
               throw new Error(
                  `## ${sec.header}: "reason:" describes a refusal; add \`refused\`, or drop it`,
               );
            }
            steps.push({
               kind: "versionLifecycle",
               action: kind,
               pub,
               env,
               pkg,
               version,
               refused,
               reason,
            });
            break;
         }
         case "versions": {
            const expect = requireExpectTable(sec.body, sec.header);
            const known = new Set(["version", "latest", "archived", "loaded"]);
            const unknown = expect.cols.filter((c) => !known.has(c.name));
            if (
               !expect.cols.some((c) => c.name === "version") ||
               unknown.length
            ) {
               throw new Error(
                  `## ${sec.header}: the Expect table needs a "version" column, and ` +
                     `may add "latest", "archived" and "loaded"` +
                     (unknown.length
                        ? `; unknown: ${unknown.map((c) => c.name).join(", ")}`
                        : ""),
               );
            }
            steps.push({
               kind: "versions",
               pub,
               env,
               pkg: arg.trim() || defaultPackage,
               expect,
            });
            break;
         }
         default:
            throw new Error(
               `Unknown section kind "${kind}" in header: ## ${sec.header}`,
            );
      }
   }

   // A package is either configured (`## Model`) or published (`## Version`),
   // never both: their files would compete for which model a query reads.
   const configured = new Set<string>();
   for (const step of steps) {
      if (step.kind === "model") configured.add(`${step.env}:${step.pkg}`);
   }
   for (const step of steps) {
      if (
         step.kind === "version" &&
         configured.has(`${step.env}:${step.pkg}`)
      ) {
         throw new Error(
            `## Version ${step.pkg}@${step.version}: package "${step.pkg}" also has ` +
               `a ## Model, and one package is either configured or published, ` +
               `not both. Publish it under another name.`,
         );
      }
   }

   return {
      id,
      title,
      tags,
      requires,
      note,
      defaultPackage,
      steps,
      dataSeeds,
      connectionDecls,
   };
}

/**
 * Settings Publisher removed. Naming one in a `## Publisher` body is a parse
 * error, so a scenario cannot appear to configure what the server ignores:
 * storage serving and collision enforcement are always on, and gated sources
 * are off.
 */
const RETIRED_PUBLISHER_ENV = new Set([
   "PERSIST_STORAGE_MODE",
   "PUBLISHER_PERSIST_STORAGE_MODE",
   "PERSIST_COLLISION_ENFORCE",
   "PUBLISHER_PERSIST_COLLISION_ENFORCEMENT_ENABLED",
   "PUBLISHER_MATERIALIZE_GATED_SOURCES",
]);

/**
 * Extra environment variables from a `## Publisher` body — every
 * `- KEY: value` (or `KEY: value`) bullet whose key is a SCREAMING_SNAKE env name.
 * Lets a scenario boot a publisher with a deployment flag fixed at process
 * start, e.g. `- PUBLISHER_VERSION_PROMOTION: explicit`.
 */
function extractPublisherEnv(
   body: string[],
   header: string,
): Record<string, string> {
   const env: Record<string, string> = {};
   for (const raw of body) {
      const m = raw.match(/^\s*-?\s*([A-Z][A-Z0-9_]*)\s*[:=]\s*(.+?)\s*$/);
      if (!m) continue;
      if (RETIRED_PUBLISHER_ENV.has(m[1]))
         throw new Error(
            `## ${header}: ${m[1]} names a removed setting, which the server ignores; drop it`,
         );
      env[m[1]] = m[2].trim();
   }
   return env;
}

function parseHeader(header: string): {
   kind: string;
   arg: string;
   attrs: Record<string, string | boolean>;
} {
   // Trailing "(k=v, flag, ...)" is attributes.
   const attrs: Record<string, string | boolean> = {};
   let h = header;
   const paren = h.match(/\(([^)]*)\)\s*$/);
   if (paren) {
      h = h.slice(0, paren.index).trim();
      for (const part of paren[1].split(",")) {
         const kv = part.trim();
         if (!kv) continue;
         const eq = kv.indexOf("=");
         if (eq >= 0)
            attrs[kv.slice(0, eq).trim().toLowerCase()] = kv
               .slice(eq + 1)
               .trim();
         else attrs[kv.toLowerCase()] = true;
      }
   }
   const sp = h.indexOf(" ");
   const kind = (sp < 0 ? h : h.slice(0, sp)).toLowerCase();
   const arg = sp < 0 ? "" : h.slice(sp + 1).trim();
   return { kind, arg, attrs };
}

/** `7d`, `12h`, `30m`, `0s` -> milliseconds. Required: a cleanup with no
 * stated window would be one that silently picked a default. */
function parseAge(raw: string | boolean | undefined, what: string): number {
   const m = typeof raw === "string" ? raw.match(/^(\d+)([smhd])$/) : null;
   if (!m)
      throw new Error(
         `## Destination cleanup: (${what}=<n>s|m|h|d) is required, got ${String(raw)}`,
      );
   const unit = { s: 1e3, m: 6e4, h: 36e5, d: 864e5 }[
      m[2] as "s" | "m" | "h" | "d"
   ];
   return Number(m[1]) * unit;
}

/** `(within=<n>s)` -> milliseconds: a bound of a minute at most, so a listing
 * that never settles fails in seconds rather than hanging the run. */
function parseWithin(raw: string | boolean | undefined): number {
   const m = typeof raw === "string" ? raw.match(/^(\d+)s$/) : null;
   const ms = m ? Number(m[1]) * 1e3 : NaN;
   if (!(ms > 0 && ms <= 60_000))
      throw new Error(
         `## Destination tables: (within=<n>s) takes 1s to 60s, got ${String(raw)}`,
      );
   return ms;
}

function splitConnTable(arg: string): [string, string] {
   const dot = arg.indexOf(".");
   if (dot < 0) throw new Error(`expected <conn>.<table>, got "${arg}"`);
   return [arg.slice(0, dot).trim(), arg.slice(dot + 1).trim()];
}

/** `<pkg>@<x.y.z>` — a package and one of its published versions. */
function splitPkgVersion(
   arg: string,
   header: string,
): { pkg: string; version: string } {
   const at = arg.indexOf("@");
   const pkg = at < 0 ? "" : arg.slice(0, at).trim();
   const version = at < 0 ? "" : arg.slice(at + 1).trim();
   if (!pkg || !version) {
      throw new Error(
         `## ${header}: expected <package>@<version>, got "${arg}"`,
      );
   }
   return { pkg, version };
}

function splitPkgPath(arg: string, def: string): { pkg: string; rel: string } {
   const slash = arg.indexOf("/");
   if (slash < 0) return { pkg: def, rel: arg.trim() };
   return { pkg: arg.slice(0, slash).trim(), rel: arg.slice(slash + 1).trim() };
}

function extractCode(body: string[], lang: string): string | undefined {
   const open = body.findIndex(
      (l) => l.trim() === "```" + lang || l.trim().startsWith("```" + lang),
   );
   if (open < 0) return undefined;
   const close = body.findIndex((l, idx) => idx > open && l.trim() === "```");
   if (close < 0) return undefined;
   return body
      .slice(open + 1, close)
      .join("\n")
      .trim();
}

/**
 * Parse the first CONTIGUOUS run of GFM table rows in `lines`.
 *
 * Contiguity matters: the previous implementation filtered EVERY table-ish line out
 * of a section body and treated them as one table, so a second table in the same
 * body was merged into the first — its header and separator arriving as data rows.
 * A story is allowed to include an illustrative table, so a table block ends at the
 * first line that is not a table row.
 */
function parseTableBlock(lines: string[]): Table | undefined {
   const isRow = (l: string): boolean =>
      l.trim().startsWith("|") && l.trim().endsWith("|");
   const start = lines.findIndex(isRow);
   if (start < 0) return undefined;
   let end = start;
   while (end < lines.length && isRow(lines[end])) end++;
   const rowsRaw = lines.slice(start, end).map((l) => l.trim());
   if (rowsRaw.length < 2) return undefined;
   const cells = (l: string): string[] =>
      l
         .slice(1, -1)
         .split("|")
         .map((c) => c.trim());
   const cols: Col[] = cells(rowsRaw[0]).map((h) => {
      const c = h.indexOf(":");
      return c < 0
         ? { name: h.toLowerCase(), type: "text" }
         : {
              name: h.slice(0, c).trim().toLowerCase(),
              type: h
                 .slice(c + 1)
                 .trim()
                 .toLowerCase(),
           };
   });
   // rowsRaw[1] is the |---|---| separator.
   const rows = rowsRaw.slice(2).map((l) => cells(l));
   return { cols, rows };
}

/** Body lines with fenced code blocks removed (a ```sql body can contain pipes). */
function outsideFences(body: string[]): string[] {
   const out: string[] = [];
   let inFence = false;
   for (const raw of body) {
      if (/^\s*```/.test(raw)) {
         inFence = !inFence;
         continue;
      }
      if (!inFence) out.push(raw);
   }
   return out;
}

/**
 * An INPUT table (`## Data`, `## Mutate`) — the section's payload, so it needs no
 * label. The first table block wins.
 */
function parseDataTable(body: string[]): Table | undefined {
   return parseTableBlock(outsideFences(body));
}

/**
 * An ASSERTION table: the one a result must match. It must follow an `Expect:` line,
 * which is what lets a section also carry an illustrative table in its prose — only
 * the labelled one is compared. Every assertion table in the suite already carried
 * the label; this makes it load-bearing instead of decorative.
 */
function parseExpectTable(body: string[]): Table | undefined {
   const lines = outsideFences(body);
   const at = lines.findIndex((l) => /^\s*expect\s*:?\s*$/i.test(l));
   if (at < 0) return undefined;
   return parseTableBlock(lines.slice(at + 1));
}

function requireDataTable(body: string[], header: string): Table {
   const t = parseDataTable(body);
   if (!t) throw new Error(`section "## ${header}" requires a GFM table`);
   return t;
}

function requireExpectTable(body: string[], header: string): Table {
   const t = parseExpectTable(body);
   if (!t) {
      throw new Error(
         `section "## ${header}" requires an "Expect:" line followed by a GFM ` +
            `table. A table NOT preceded by "Expect:" is treated as prose and is ` +
            `not compared.`,
      );
   }
   return t;
}

/**
 * Parse an orchestrated-build body: `- <src> -> <physicalName> @ <dest> [(failed)]`
 * lines (the sources this build produces, with caller-assigned/generational names)
 * and `reference: <upstreamSrc> [(from=<pub>)]` lines (upstreams to reuse, resolved
 * by source name at run time). References are collected package-wide (they map to
 * the build's `referenceManifest`), not nested under a source.
 *
 * Per-source `failed` — this source is instructed and EXPECTED to fail. The run
 * still commits a manifest (a part-way failure records what built and why the rest
 * did not), so the step asserts a recorded `failures` entry for it instead of a
 * built table. Say it out loud in the markdown: an unmarked source is asserted
 * BUILT and absent from `failures`, because a failed source is mirrored into
 * `entries` carrying the physical name it was headed for, and a check reading only
 * that name cannot tell the two apart.
 *
 * Per-source `reused` / `recomputed` — how a source that reads a persisted
 * upstream computed its rows, asserted against its entry's `upstreamReuse`.
 * Opt-in, because most sources read no persisted upstream and carry no such
 * field; a chained scenario states which path it expects, since both paths leave
 * a correct table and the rows alone cannot tell them apart.
 */
function parseOrchestratedBody(body: string[]): {
   sources: {
      src: string;
      name: string;
      dest: string;
      failed: boolean;
      upstreams?: UpstreamReuse;
   }[];
   references: { src: string; from?: string }[];
} {
   const sources: {
      src: string;
      name: string;
      dest?: string;
      failed: boolean;
      upstreams?: UpstreamReuse;
   }[] = [];
   const references: { src: string; from?: string }[] = [];
   for (const raw of body) {
      // Split a trailing (…) off first so the destination match stays simple.
      const line = raw.trim();
      const withAttrs = line.match(/^(.*?)\s*\(([^)]*)\)\s*$/);
      const head = withAttrs ? withAttrs[1] : line;
      // `@ <destination>` is OPTIONAL. A host may issue an instruction carrying no
      // destination — because it could not resolve one, or chose not to — and what
      // the publisher does with such an instruction for a source that DECLARES
      // `storage=` is a rule worth being able to state in a scenario rather than
      // only in a unit test.
      const s = head.match(/^-\s*(\S+)\s*->\s*(\S+)\s*(?:@\s*(\S+)\s*)?$/);
      if (s) {
         const attrs = withAttrs
            ? withAttrs[2]
                 .split(",")
                 .map((a) => a.trim())
                 .filter(Boolean)
            : [];
         let failed = false;
         let upstreams: UpstreamReuse | undefined;
         for (const a of attrs) {
            if (a === "failed") failed = true;
            else if (a === "reused" || a === "recomputed") {
               if (upstreams)
                  throw new Error(
                     `## Build (orchestrated): "${a}" and "${upstreams}" on one source on "${line}"`,
                  );
               upstreams = a;
            } else
               throw new Error(
                  `## Build (orchestrated): unknown attribute "${a}" on "${line}"`,
               );
         }
         // A failed source built nothing, so it has no build path to assert.
         if (failed && upstreams)
            throw new Error(
               `## Build (orchestrated): "(${upstreams})" on a (failed) source on "${line}"`,
            );
         sources.push({ src: s[1], name: s[2], dest: s[3], failed, upstreams });
         continue;
      }
      const r = line.match(
         /^reference:\s*([^\s(]+)\s*(?:\(from=([^)]+)\))?\s*$/i,
      );
      if (r) references.push({ src: r[1], from: r[2]?.trim() || undefined });
   }
   return { sources, references };
}

/**
 * `- <source> -> <table> @ <destination> [(attr, …)]` lines for a hand-authored
 * manifest. Per-entry attributes, because a host stamps a manifest entry by
 * entry and the interesting forgeries are per entry:
 *
 * - `unplanned` — the package build plan does not know this source, so the step
 *   cannot look up its `sourceEntityId` and uses the source name as the handle.
 *   Say it out loud in the markdown: without the attribute an unknown source is
 *   a typo and still throws.
 * - `fallback=<live|stale_ok|fail>`, `asof=<iso>`, `fresh=<seconds>` — stamp the
 *   freshness fields on THIS entry. `## Bind` stamps every entry with one value,
 *   so a MIXED set is only expressible here — and mixed is the normal case for a
 *   host, since it stamps per generation.
 */
function parseManifestBody(body: string[]): ManifestEntrySpec[] {
   const out: ManifestEntrySpec[] = [];
   for (const raw of body) {
      // Split a trailing (…) off first so the destination match stays simple.
      const line = raw.trim();
      const withAttrs = line.match(/^(.*?)\s*\(([^)]*)\)\s*$/);
      const head = withAttrs ? withAttrs[1] : line;
      const attrs = withAttrs
         ? withAttrs[2]
              .split(",")
              .map((a) => a.trim())
              .filter(Boolean)
         : [];
      const m = head.match(/^-\s*(\S+)\s*->\s*(\S+)\s*@\s*(\S+)\s*$/);
      if (!m) continue;
      const entry: ManifestEntrySpec = {
         src: m[1],
         table: m[2],
         dest: m[3],
         unplanned: false,
      };
      for (const a of attrs) {
         const [key, value] = a.includes("=")
            ? [a.slice(0, a.indexOf("=")), a.slice(a.indexOf("=") + 1)]
            : [a, undefined];
         if (key === "unplanned" && value === undefined) entry.unplanned = true;
         else if (key === "fallback" && value) entry.fallback = value;
         else if (key === "asof" && value) entry.asof = value;
         else if (key === "fresh" && value) entry.fresh = Number(value);
         else
            throw new Error(
               `## Manifest: unknown attribute "${a}" on "${line}"`,
            );
      }
      if (entry.fresh !== undefined && Number.isNaN(entry.fresh)) {
         throw new Error(`## Manifest: fresh= must be a number on "${line}"`);
      }
      out.push(entry);
   }
   return out;
}

function parseBindings(body: string[]): { source: string; conn: string }[] {
   const out: { source: string; conn: string }[] = [];
   for (const raw of body) {
      const m = raw.match(/expect\s+binding\s*:\s*(\S+)\s*->\s*(\S+)/i);
      if (m) out.push({ source: m[1], conn: m[2] });
   }
   return out;
}

/**
 * `expect upstreams: <source> -> reused|recomputed` lines: how a source that
 * reads a persisted upstream computed its rows, asserted against the build's
 * manifest entry for it.
 */
function parseUpstreams(
   body: string[],
): { source: string; mode: UpstreamReuse }[] {
   const out: { source: string; mode: UpstreamReuse }[] = [];
   for (const raw of body) {
      const m = raw.match(/expect\s+upstreams\s*:\s*(\S+)\s*->\s*(\S+)\s*$/i);
      if (!m) continue;
      const mode = m[2].toLowerCase();
      if (mode !== "reused" && mode !== "recomputed")
         throw new Error(
            `expect upstreams: unknown mode "${m[2]}" (reused | recomputed) on "${raw.trim()}"`,
         );
      out.push({ source: m[1], mode });
   }
   return out;
}

/**
 * Parse a `NAME=value; OTHER=value` body value into a map. Semicolon-separated so
 * a value may contain commas (the header attribute syntax splits on those).
 * Returns undefined for an absent/empty value, so callers can omit the field.
 */
function parseKeyValues(
   raw: string | undefined,
): Record<string, string> | undefined {
   if (!raw?.trim()) return undefined;
   const out: Record<string, string> = {};
   for (const part of raw.split(";")) {
      const eq = part.indexOf("=");
      if (eq < 0) continue;
      const name = part.slice(0, eq).trim();
      if (name) out[name] = part.slice(eq + 1).trim();
   }
   return Object.keys(out).length > 0 ? out : undefined;
}

/** Body keys whose value is substituted at run time (see {@link HARNESS_TOKENS}). */
const SUBSTITUTED_KEYS = ["excludes"];

/** The `${…}` tokens a scenario may use, and where each value comes from. */
const HARNESS_TOKENS: Record<string, (ctx: ScenarioContext) => string> = {
   "pg.password": (ctx) => ctx.pg.password,
   "pg.user": (ctx) => ctx.pg.user,
   "pg.host": (ctx) => ctx.pg.host,
};

/**
 * Substitute harness-runtime tokens into an expected/needle string, so a scenario
 * can assert against a value only the harness knows (e.g. the throwaway container's
 * password, for a secret-redaction check).
 *
 * A leftover `${…}` throws rather than being compared literally: an unsubstituted
 * token can never match, so an `excludes:` carrying one would pass unconditionally —
 * a redaction check that always says "no leak" regardless of the truth. Token names
 * are validated at parse time ({@link validateSubstitutions}); this is the backstop.
 */
function substituteHarnessTokens(raw: string, ctx: ScenarioContext): string {
   let out = raw;
   for (const [token, read] of Object.entries(HARNESS_TOKENS)) {
      out = out.split(`\${${token}}`).join(read(ctx));
   }
   if (out.includes("${")) {
      throw new Error(
         `unsubstituted token in "${raw}" — known tokens: ` +
            `${Object.keys(HARNESS_TOKENS)
               .map((k) => `\${${k}}`)
               .join(", ")}`,
      );
   }
   return out;
}

/**
 * Reject a `${…}` token that is unknown, or one used in a body key whose value is
 * never substituted. Both cases produce a needle that cannot match, so the
 * assertion carrying it would pass no matter what the server did.
 */
function validateSubstitutions(header: string, body: string[]): void {
   let inFence = false;
   for (const raw of body) {
      if (/^\s*```/.test(raw)) {
         inFence = !inFence;
         continue;
      }
      if (inFence) continue;
      const m = raw.match(/^ {0,3}([a-z][a-z0-9_]*)\s*:\s*(.+)$/);
      if (!m) continue;
      const [, key, value] = m;
      for (const token of value.match(/\$\{([^}]*)\}/g) ?? []) {
         const name = token.slice(2, -1);
         if (!(name in HARNESS_TOKENS)) {
            throw new Error(
               `## ${header}: unknown substitution "${token}" in "${key}:". Known: ` +
                  `${Object.keys(HARNESS_TOKENS)
                     .map((k) => `\${${k}}`)
                     .join(", ")}`,
            );
         }
         if (!SUBSTITUTED_KEYS.includes(key)) {
            throw new Error(
               `## ${header}: "${key}:" is not substituted, so "${token}" would be ` +
                  `compared literally and could never match. Substitution is ` +
                  `supported in: ${SUBSTITUTED_KEYS.join(", ")}`,
            );
         }
      }
   }
}

/**
 * What a package says it is bound to: its configured `manifestLocation` (the
 * package resource) and the `manifestBindingStatus` its /status entry reports
 * (the latest version's entry when it has several).
 */
async function bindingState(
   rest: Rest,
   pkg: string,
): Promise<{ manifestLocation: unknown; manifestBindingStatus: unknown }> {
   const resource = await rest.getPackage(pkg);
   const entries = await rest.statusEntries(pkg);
   const entry =
      entries.find((e) => !e.versionId || e.versionId === resource.versionId) ??
      entries[0];
   return {
      manifestLocation: resource.manifestLocation ?? null,
      manifestBindingStatus: entry?.manifestBindingStatus ?? null,
   };
}

function firstKey(body: string[], key: string): string | undefined {
   for (const raw of body) {
      const m = raw.match(new RegExp(`^\\s*${key}\\s*:\\s*(.+)$`, "i"));
      if (m) return m[1].trim();
   }
   return undefined;
}

// ─────────────────────────── SQL generation ───────────────────────────

const PG_TYPE: Record<string, string> = {
   int: "int",
   integer: "int",
   bigint: "bigint",
   num: "numeric",
   number: "numeric",
   numeric: "numeric",
   decimal: "numeric",
   float: "double precision",
   double: "double precision",
   date: "date",
   timestamp: "timestamp",
   text: "text",
   string: "text",
   varchar: "text",
   bool: "boolean",
   boolean: "boolean",
};

function sqlLiteral(value: string, type: string): string {
   const v = value.trim();
   if (v === "" || v.toLowerCase() === "null") return "NULL";
   switch (type) {
      case "date":
         return `DATE '${v}'`;
      case "timestamp":
         return `TIMESTAMP '${v}'`;
      case "int":
      case "integer":
      case "bigint":
      case "num":
      case "number":
      case "numeric":
      case "decimal":
      case "float":
      case "double":
         return v;
      case "bool":
      case "boolean":
         return v.toLowerCase();
      default:
         return `'${v.replace(/'/g, "''")}'`;
   }
}

function createAndInsert(table: string, data: Table): string {
   const colDefs = data.cols
      .map((c) => `${c.name} ${PG_TYPE[c.type] ?? "text"}`)
      .join(", ");
   const values = data.rows
      .map(
         (r) =>
            `(${r.map((cell, i) => sqlLiteral(cell, data.cols[i].type)).join(", ")})`,
      )
      .join(",\n  ");
   return (
      `DROP TABLE IF EXISTS ${table};\n` +
      `CREATE TABLE ${table} (${colDefs});\n` +
      (data.rows.length ? `INSERT INTO ${table} VALUES\n  ${values};\n` : "")
   );
}

function insertRows(table: string, data: Table): string {
   const values = data.rows
      .map(
         (r) =>
            `(${r.map((cell, i) => sqlLiteral(cell, data.cols[i].type)).join(", ")})`,
      )
      .join(",\n  ");
   return `INSERT INTO ${table} VALUES\n  ${values};\n`;
}

// ─────────────────────────── value comparison ───────────────────────────

function normalizeCell(v: unknown): string | number | null {
   if (v == null || v === "") return null;
   const s = String(v).trim();
   if (/^-?\d+(\.\d+)?$/.test(s)) return Number(s);
   const dm = s.match(/^(\d{4}-\d{2}-\d{2})/);
   if (dm) return dm[1];
   return s;
}

/**
 * Assert the result's column set is EXACTLY the expected table's columns.
 * {@link compareRows} only inspects the columns it was given, so an unexpected
 * extra column (a physical column leaking into a served shape, say) passes it
 * silently; this closes that gap for a scenario that says `columns: exact`.
 */
function assertExactColumns(
   assert: Assert,
   label: string,
   expect: Table,
   actual: Record<string, unknown>[],
): void {
   if (actual.length === 0) return;
   const got = Object.keys(actual[0]).sort();
   const want = expect.cols.map((c) => c.name).sort();
   assert.eq(`${label}: exact column set`, got, want);
}

/** Compare actual query rows against an expected GFM table (ordered, on the expected columns). */
function compareRows(
   assert: Assert,
   label: string,
   expect: Table,
   actual: Record<string, unknown>[],
): void {
   const mismatch = rowsMismatch(expect, actual);
   if (mismatch) {
      assert.fail(`${label}: ${mismatch.check}`, mismatch.detail);
      return;
   }
   assert.ok(`${label}: ${expect.rows.length} row(s) match`, true);
}

/** The first way `actual` differs from `expect`, or undefined when it matches. */
function rowsMismatch(
   expect: Table,
   actual: Record<string, unknown>[],
): { check: string; detail: string } | undefined {
   const cols = expect.cols.map((c) => c.name);
   if (expect.rows.length !== actual.length) {
      return {
         check: "row count",
         detail: `expected ${expect.rows.length} rows, got ${actual.length}: ${JSON.stringify(actual).slice(0, 200)}`,
      };
   }
   for (let r = 0; r < expect.rows.length; r++) {
      for (let c = 0; c < cols.length; c++) {
         const exp = normalizeCell(expect.rows[r][c]);
         const act = normalizeCell(actual[r]?.[cols[c]]);
         if (JSON.stringify(exp) !== JSON.stringify(act)) {
            return {
               check: `row ${r + 1} col ${cols[c]}`,
               detail: `expected ${JSON.stringify(exp)}, got ${JSON.stringify(act)}`,
            };
         }
      }
   }
   return undefined;
}

// ─────────────────────────── build helpers ───────────────────────────

/** A caller-instructed build body derived from an orchestrated `## Build`. */
interface OrchestratedBody {
   buildInstructions: {
      sources: {
         sourceEntityId: string;
         materializedTableId: string;
         physicalTableName: string;
         realization: string;
         destination: string;
      }[];
      referenceManifest?: {
         sourceEntityId: string;
         physicalTableName: string;
      }[];
   };
}

/**
 * Turn an orchestrated `## Build` step into a build body, resolving names to ids
 * at run time: each built source's `sourceEntityId` from the target's build plan,
 * and each `reference:`d upstream's id + physical table from a publisher's latest
 * manifest (the target, or `(from=<pub>)`). Authors name sources, never ids.
 */
async function buildOrchestratedBody(
   ctx: ScenarioContext,
   rest: Rest,
   step: {
      pkg: string;
      sources: {
         src: string;
         name: string;
         dest?: string;
         failed: boolean;
         upstreams?: UpstreamReuse;
      }[];
      references: { src: string; from?: string }[];
   },
): Promise<{
   body: OrchestratedBody;
   failedEids: Set<string>;
   /** sourceEntityId -> the `upstreamReuse` the scenario expects on its entry. */
   reuseEids: Map<string, UpstreamReuse>;
}> {
   const eids = await rest.sourceEntityIds(step.pkg);
   const failedEids = new Set<string>();
   const reuseEids = new Map<string, UpstreamReuse>();
   const sources = step.sources.map((s) => {
      const eid = eids[s.src];
      if (!eid) {
         throw new Error(
            `## Build (orchestrated): source '${s.src}' not in ${step.pkg} build plan (have: ${Object.keys(eids).join(", ")})`,
         );
      }
      if (s.failed) failedEids.add(eid);
      if (s.upstreams) reuseEids.set(eid, s.upstreams);
      return {
         sourceEntityId: eid,
         materializedTableId: `mt-${s.name}`,
         physicalTableName: s.name,
         realization: "COPY",
         // Omitted entirely when the line named none, so the wire instruction is
         // shaped the way a host that resolved no destination would send it.
         ...(s.dest ? { destination: s.dest } : {}),
      };
   });
   const referenceManifest: {
      sourceEntityId: string;
      physicalTableName: string;
   }[] = [];
   for (const ref of step.references) {
      const refRest = ref.from ? ctx.restOf(ref.from) : rest;
      const refEid = (await refRest.sourceEntityIds(step.pkg))[ref.src];
      if (!refEid) {
         throw new Error(
            `## Build (orchestrated): reference '${ref.src}' not in ${step.pkg} build plan`,
         );
      }
      const entry = (await refRest.latestManifestEntries(step.pkg))[refEid] as
         | { physicalTableName?: string }
         | undefined;
      referenceManifest.push({
         sourceEntityId: refEid,
         physicalTableName: entry?.physicalTableName ?? "",
      });
   }
   return {
      body: {
         buildInstructions: {
            sources,
            ...(referenceManifest.length ? { referenceManifest } : {}),
         },
      },
      failedEids,
      reuseEids,
   };
}

/**
 * Run a build expected to be refused, tolerating BOTH failure modes: a build that
 * reaches FAILED, and a `createMaterialization` that itself throws (the package
 * won't load / 4xx). Returns whether it refused and a detail string for `cites`.
 */
async function refusedOutcome(
   rest: Rest,
   pkg: string,
   body?: Record<string, unknown>,
): Promise<{ refused: boolean; detail: string }> {
   try {
      const { id } = await rest.createMaterialization(pkg, body ?? {});
      const rec = await rest.pollMaterialization(pkg, id);
      return { refused: rec.status === "FAILED", detail: JSON.stringify(rec) };
   } catch (e) {
      return { refused: true, detail: (e as Error).message };
   }
}

/**
 * Assert a package is NOT served: `getPackage` must fail (the package never
 * entered the serving set). This is the divergence backstop behind an invalid
 * model — even when `/compile` reports errors, the publisher must not ALSO report
 * the package as served ("compile errors, yet it thinks it's serving fine"). Uses
 * `getPackage` (a durable per-package probe) rather than `/status` loadErrors
 * (which is pruned after the first call, so it's unreliable mid-session).
 */
async function assertNotServed(
   rest: Rest,
   pkg: string,
   assert: Assert,
   label: string,
): Promise<void> {
   let served = false;
   try {
      await rest.getPackage(pkg);
      served = true;
   } catch {
      // getPackage failed ⇒ not served — the expected outcome for an invalid model.
   }
   assert.ok(
      `${label}: not served`,
      !served,
      served
         ? `'${pkg}' does not compile, yet the publisher reports it as served — the compile and load paths diverged`
         : undefined,
   );
}

// ─────────────────────────── the Scenario ───────────────────────────

type Hooks = Record<string, (api: HookApi, assert: Assert) => Promise<void>>;

/** What a hooks.ts export receives — the full runtime, so it can do exotic things. */
export interface HookApi extends ScenarioContext {
   modelPath(pkg?: string, env?: string): string;
   /**
    * Mutable state shared across all `## Hook` steps in one scenario, so a tiny
    * hook can stash a value (e.g. a captured sourceEntityId) that a later hook
    * reads/asserts — keeping the flow in markdown and hooks small + interleaved.
    */
   state: Record<string, unknown>;
}

/**
 * Test-only door onto {@link parseMarkdown}, so the grammar's strict parse can be
 * exercised without a scenario directory on disk. See scenario_md.spec.ts.
 */
export function parseMarkdownForTest(
   text: string,
   fallbackId: string,
): ParsedMd {
   return parseMarkdown(text, fallbackId);
}

export async function parseScenarioFile(dir: string): Promise<Scenario> {
   const fallbackId = path.basename(dir);
   const md = await Bun.file(path.join(dir, "scenario.md")).text();
   const parsed = parseMarkdown(md, fallbackId);

   let hooks: Hooks = {};
   const hooksPath = path.join(dir, "hooks.ts");
   if (await Bun.file(hooksPath).exists()) {
      hooks = (await import(hooksPath)) as Hooks;
      // An exported hook no `## Hook` step names is dead code — most often a
      // renamed step or a deleted one, leaving its assertions in the file and never
      // running them. That reads like coverage and is not, so it fails at load.
      // (The reverse — a `## Hook` naming a missing export — already throws.)
      const referenced = new Set(
         parsed.steps.filter((s) => s.kind === "hook").map((s) => s.name),
      );
      const orphans = Object.entries(hooks)
         .filter(
            ([name, fn]) => typeof fn === "function" && !referenced.has(name),
         )
         .map(([name]) => name);
      if (orphans.length) {
         throw new Error(
            `hooks.ts exports ${orphans.map((o) => `"${o}"`).join(", ")} that no ` +
               `"## Hook" step references — reference them or delete them`,
         );
      }
   }

   // Pre-pass: packages (first Model per env+pkg) + source seeds for up-front
   // setup. A package name can appear in more than one environment, each with its
   // own model, so packages are grouped by (env, pkg).
   const pkgKey = (env: string, pkg: string): string => `${env}:${pkg}`;
   const pkgModels = new Map<
      string,
      { env: string; name: string; models: Map<string, string> }
   >();
   const primaryModel = new Map<string, string>(); // (env,pkg) -> first model path
   for (const step of parsed.steps) {
      if (step.kind === "model") {
         const k = pkgKey(step.env, step.pkg);
         if (!pkgModels.has(k)) {
            pkgModels.set(k, {
               env: step.env,
               name: step.pkg,
               models: new Map(),
            });
         }
         const entry = pkgModels.get(k)!;
         if (!entry.models.has(step.path))
            entry.models.set(step.path, step.malloy);
         if (!primaryModel.has(k)) primaryModel.set(k, step.path);
      }
      // A published version is not in the config: its `## Version` step writes
      // the model as `<pkg>.malloy` and publishes it at runtime, so queries of
      // the package name that file.
      if (step.kind === "version") {
         const k = pkgKey(step.env, step.pkg);
         if (!primaryModel.has(k)) primaryModel.set(k, `${step.pkg}.malloy`);
      }
   }
   const packages: PackageSpec[] = [...pkgModels.values()].map((e) => ({
      name: e.name,
      env: e.env,
      models: [...e.models.entries()].map(([p, text]) => ({ path: p, text })),
   }));
   const sourceTables: SourceTable[] = parsed.dataSeeds.map((d) => ({
      sql: createAndInsert(d.table, d.data),
   }));

   const run = async (ctx: ScenarioContext, assert: Assert): Promise<void> => {
      // `(again)` re-runs the most recent query WITH THE SAME LABEL — so
      // intervening queries of other labels don't hijack the reuse.
      const malloyByLabel = new Map<string, string>();
      // Async publishes fire without awaiting; `## Await <label>` (or teardown)
      // drains them. Keyed by label (or an auto key when unlabeled).
      const pendingBuilds = new Map<
         string,
         { rest: Rest; pkg: string; id: string }
      >();
      // Shared mutable state for hooks — lets a tiny `## Hook` stash a value (e.g.
      // a captured sourceEntityId) that a later `## Hook` reads/asserts, so the
      // markdown carries the flow and hooks stay small and interleaved.
      const hookState: Record<string, unknown> = {};
      // The ACTIVE publisher — set by each `## Publisher` step and used by every
      // subsequent step. Steps run against whichever publisher is active, so a
      // multi-publisher scenario just switches focus with `## Publisher <name>`.
      let activeName = "default";
      let activeRest: Rest | null = null;
      const active = async (): Promise<Rest> => {
         if (!activeRest) activeRest = await ctx.usePublisher(activeName);
         return activeRest;
      };
      // The server a step runs against: an explicit `(pub=<name>)` target (it must
      // already be started via `## Publisher <name>`), else the active publisher —
      // bound to the step's environment. One server process serves every
      // configured environment, so an env-targeted step just rebinds the REST
      // client to that env against the same base URL.
      // `env` here is the scenario-authored (logical) name; ctx maps it to the
      // physical environment this scenario owns.
      const serverFor = async (pub?: string, env?: string): Promise<Rest> => {
         const base = pub ? ctx.restOf(pub) : await active();
         const target = ctx.envFor(env ?? PRIMARY_ENV);
         return target === base.env ? base : new Rest(base.baseUrl, target);
      };
      const modelPath = (pkg?: string, env?: string): string =>
         primaryModel.get(
            pkgKey(env ?? PRIMARY_ENV, pkg ?? parsed.defaultPackage),
         ) ?? `${parsed.defaultPackage}.malloy`;

      // HAMMER_STEP_TIMING=1 reports every step slower than 500ms, so a scenario
      // that is slow only inside a full run localizes itself without bisecting.
      const stepTiming = process.env.HAMMER_STEP_TIMING === "1";
      for (const step of parsed.steps) {
         const checksBefore = assert.checks.length;
         const stepStart = stepTiming ? performance.now() : 0;
         switch (step.kind) {
            case "model":
               await ctx.editPackageModel(
                  step.pkg,
                  step.path,
                  step.malloy,
                  step.env,
               );
               break;
            case "publish": {
               const rest = await serverFor(step.pub, step.env);
               const buildBody = {
                  ...(step.forceRefresh ? { forceRefresh: true } : {}),
                  // Distinct from forceRefresh, which never re-seeds: this is the
                  // only way to send an incremental source back to a full rebuild.
                  ...(step.reseed ? { reseed: true } : {}),
                  ...(step.sourceNames
                     ? { sourceNames: step.sourceNames }
                     : {}),
                  ...(step.versionId ? { versionId: step.versionId } : {}),
               };
               if (step.async) {
                  // Fire and DON'T await — a following step observes it in flight.
                  const { id } = await rest.createMaterialization(
                     step.pkg,
                     buildBody,
                  );
                  const key = step.label ?? `${step.pkg}#${pendingBuilds.size}`;
                  pendingBuilds.set(key, { rest, pkg: step.pkg, id });
                  break;
               }
               const built = await rest.build(step.pkg, buildBody);
               if (step.upstreams.length) {
                  const entries = Object.values(
                     (
                        built.manifest as {
                           entries?: Record<
                              string,
                              { sourceName?: string; upstreamReuse?: string }
                           >;
                        } | null
                     )?.entries ?? {},
                  );
                  for (const u of step.upstreams) {
                     const entry = entries.find(
                        (e) => e.sourceName === u.source,
                     );
                     assert.eq(
                        `built ${u.source}: upstreams ${u.mode}`,
                        entry?.upstreamReuse ?? "(absent)",
                        u.mode,
                     );
                  }
               }
               if (step.bindings.length) {
                  // The build returns at MANIFEST_FILE_READY, but the serve
                  // binding is re-established by an async package reload that
                  // reads the latest successful materialization — it is eventually
                  // consistent, not synchronous with the build response. Poll so
                  // the assertion is deterministic rather than racing the rebind.
                  type Binding = {
                     sourceName: string;
                     storageDestinationName: string;
                  };
                  const has = (
                     bindings: Binding[],
                     b: { source: string; conn: string },
                  ): boolean =>
                     bindings.some(
                        (x) =>
                           x.sourceName === b.source &&
                           x.storageDestinationName === b.conn,
                     );
                  let bindings: Binding[] = [];
                  for (let attempt = 0; attempt < 40; attempt++) {
                     const pkg = (await rest.getPackage(step.pkg, {
                        versionId: step.versionId,
                     })) as {
                        storageServeBindings?: Binding[];
                     };
                     bindings = pkg.storageServeBindings ?? [];
                     if (step.bindings.every((b) => has(bindings, b))) break;
                     await sleep(250);
                  }
                  for (const b of step.bindings) {
                     assert.ok(
                        `binding ${b.source} -> ${b.conn}`,
                        has(bindings, b),
                        JSON.stringify(bindings),
                     );
                  }
               }
               break;
            }
            case "await": {
               // Drain a specific async build (or, if unlabeled, the oldest
               // pending one) and assert it completed successfully.
               const key = step.label ?? [...pendingBuilds.keys()][0];
               const pending = key ? pendingBuilds.get(key) : undefined;
               if (!pending) {
                  assert.fail(
                     `await ${step.label ?? ""}`,
                     `no pending build to await`,
                  );
                  break;
               }
               pendingBuilds.delete(key!);
               const rec = await pending.rest.pollMaterialization(
                  pending.pkg,
                  pending.id,
               );
               assert.eq(
                  `await ${key}: completes`,
                  rec.status,
                  "MANIFEST_FILE_READY",
               );
               break;
            }
            case "buildRefused": {
               const rest = await serverFor(step.pub, step.env);
               const outcome = await refusedOutcome(
                  rest,
                  step.pkg,
                  step.versionId ? { versionId: step.versionId } : undefined,
               );
               assert.ok(
                  `build refused (${step.pkg})`,
                  outcome.refused,
                  outcome.detail.slice(0, 200),
               );
               if (step.cites && outcome.refused)
                  assert.includes(
                     `refusal cites "${step.cites}"`,
                     outcome.detail.toLowerCase(),
                     step.cites.toLowerCase(),
                  );
               if (step.excludes) {
                  const needle = substituteHarnessTokens(step.excludes, ctx);
                  assert.excludes(
                     `refusal must not leak "${step.excludes}"`,
                     outcome.detail,
                     needle,
                  );
               }
               break;
            }
            case "orchestratedBuild": {
               const rest = await serverFor(step.pub, step.env);
               const { body, failedEids, reuseEids } =
                  await buildOrchestratedBody(ctx, rest, step);
               const wire = body as unknown as Record<string, unknown>;
               if (step.refused) {
                  const outcome = await refusedOutcome(rest, step.pkg, wire);
                  assert.ok(
                     `orchestrated build refused (${step.pkg})`,
                     outcome.refused,
                     outcome.detail.slice(0, 200),
                  );
                  if (step.cites && outcome.refused)
                     assert.includes(
                        `refusal cites "${step.cites}"`,
                        outcome.detail.toLowerCase(),
                        step.cites.toLowerCase(),
                     );
                  if (step.excludes) {
                     const needle = substituteHarnessTokens(step.excludes, ctx);
                     assert.excludes(
                        `refusal must not leak "${step.excludes}"`,
                        outcome.detail,
                        needle,
                     );
                  }
               } else {
                  const rec = await rest.build(step.pkg, wire);
                  const manifest = rec.manifest as {
                     entries?: Record<
                        string,
                        {
                           physicalTableName?: string;
                           upstreamReuse?: string;
                           upstreamRecomputeReason?: string;
                        }
                     >;
                     failures?: Record<string, { reason?: string }>;
                  } | null;
                  const entries = manifest?.entries ?? {};
                  // On a build that succeeded, `cites:` reads the reasons the
                  // build recorded for recomputing a persisted upstream rather
                  // than reading its table — the one prose a successful run
                  // carries.
                  if (step.cites) {
                     // The sources the scenario marked `(recomputed)`, when it
                     // marked any; otherwise every entry.
                     const marked = [...reuseEids.entries()]
                        .filter(([, mode]) => mode === "recomputed")
                        .map(([eid]) => eid);
                     const reasons = (
                        marked.length
                           ? marked.map((eid) => entries[eid])
                           : Object.values(entries)
                     )
                        .map((e) => e?.upstreamRecomputeReason ?? "")
                        .join("\n");
                     assert.includes(
                        `recompute reason cites "${step.cites}"`,
                        reasons.toLowerCase(),
                        step.cites.toLowerCase(),
                     );
                  }
                  // A part-way failure still commits a manifest, and a failed
                  // source is MIRRORED into `entries` carrying the physical name
                  // it was headed for — a table that does not exist. The
                  // physical-name check alone therefore cannot tell built from
                  // failed, so `failures` is the authority in both directions.
                  const failures = manifest?.failures ?? {};
                  for (const s of body.buildInstructions.sources) {
                     if (failedEids.has(s.sourceEntityId)) {
                        assert.ok(
                           `failed ${s.physicalTableName}`,
                           !!failures[s.sourceEntityId],
                           `expected a recorded failure, got failures=${Object.keys(failures).join(", ") || "none"}`,
                        );
                        continue;
                     }
                     assert.eq(
                        `built ${s.physicalTableName}`,
                        entries[s.sourceEntityId]?.physicalTableName,
                        s.physicalTableName,
                     );
                     assert.ok(
                        `built ${s.physicalTableName}: not recorded as a failure`,
                        !failures[s.sourceEntityId],
                        failures[s.sourceEntityId]?.reason,
                     );
                     const reuse = reuseEids.get(s.sourceEntityId);
                     if (reuse) {
                        // Asserted positively against the declared value, never
                        // by absence: an entry with no `upstreamReuse` is a
                        // source that read no persisted upstream, and "nothing"
                        // must not read as "recomputed".
                        assert.eq(
                           `built ${s.physicalTableName}: upstreams ${reuse}`,
                           entries[s.sourceEntityId]?.upstreamReuse ??
                              "(absent)",
                           reuse,
                        );
                     }
                  }
               }
               break;
            }
            case "query": {
               const rest = await serverFor(step.pub, step.env);
               const malloy =
                  step.malloy ??
                  (step.again ? malloyByLabel.get(step.label) : undefined);
               if (!malloy)
                  throw new Error(
                     `## Query ${step.label}: no malloy block and no prior query labeled "${step.label}" to reuse`,
                  );
               malloyByLabel.set(step.label, malloy);
               if (step.refused) {
                  const res = await rest.tryQuery(
                     step.pkg,
                     modelPath(step.pkg, step.env),
                     {
                        query: malloy,
                        givens: step.givens,
                        versionId: step.versionId,
                     },
                  );
                  assert.ok(
                     `${step.label}: refused`,
                     !res.ok,
                     res.ok
                        ? `expected failure, but query succeeded: ${JSON.stringify(res.outcome.rows).slice(0, 150)}`
                        : undefined,
                  );
                  if (step.cites && !res.ok)
                     assert.includes(
                        `${step.label}: cites`,
                        res.error.toLowerCase(),
                        step.cites.toLowerCase(),
                     );
               } else {
                  const out = await rest.query(
                     step.pkg,
                     modelPath(step.pkg, step.env),
                     {
                        query: malloy,
                        givens: step.givens,
                        versionId: step.versionId,
                     },
                  );
                  compareRows(assert, step.label, step.expect!, out.rows);
                  if (step.servedFrom) {
                     // Asserted positively against the declared value, never by
                     // absence: an answer that never reached the routing
                     // decision reports nothing, and "nothing" must not read as
                     // "not the storage tier" — it is the same shape a
                     // serialization that drops the field would leave behind.
                     assert.eq(
                        `${step.label}: servedFrom`,
                        out.servedFrom ?? "(absent)",
                        step.servedFrom,
                     );
                  }
                  if (step.exactColumns)
                     assertExactColumns(
                        assert,
                        step.label,
                        step.expect!,
                        out.rows,
                     );
               }
               break;
            }
            case "buildRefusals": {
               const rest = await serverFor(step.pub, step.env);
               const pkg = (await rest.getPackage(step.pkg)) as {
                  buildPlan?: {
                     refusedSources?: Record<
                        string,
                        {
                           name?: string;
                           tier?: string;
                           reason?: string;
                           origin?: string;
                        }
                     >;
                  };
               };
               // The plan's second collection: sources compiled, EXAMINED and
               // refused, distinct from a source the plan never contained at all
               // (which is an absence, and reads as "never examined" — see
               // host-binding-of-unplanned-source). An empty Expect table asserts
               // exactly that nothing was refused, which is the only way to pin
               // the absence side positively.
               const refused = Object.values(
                  pkg.buildPlan?.refusedSources ?? {},
               );
               // One row per DISTINCT source name, sorted both sides so the
               // comparison is order-independent — plan iteration order is not a
               // contract. `tier`, `reason` and `origin` are opt-in columns, the
               // same way `## Build targets` treats `entity`.
               const actual = [
                  ...new Map(
                     refused
                        .filter((r) => r.name)
                        .map((r) => [
                           r.name!,
                           {
                              source: r.name!,
                              tier: r.tier ?? "",
                              reason: r.reason ?? "",
                              origin: r.origin ?? "",
                           },
                        ]),
                  ).values(),
               ].sort((a, b) => a.source.localeCompare(b.source));
               const srcCol = step.expect.cols.findIndex(
                  (c) => c.name === "source",
               );
               const expectSorted: Table = {
                  cols: step.expect.cols,
                  rows: [...step.expect.rows].sort((a, b) =>
                     String(a[srcCol]).localeCompare(String(b[srcCol])),
                  ),
               };
               compareRows(
                  assert,
                  `build refusals (${step.pkg})`,
                  expectSorted,
                  actual as unknown as Record<string, unknown>[],
               );
               break;
            }
            case "buildTargets": {
               const rest = await serverFor(step.pub, step.env);
               const pkg = (await rest.getPackage(step.pkg)) as {
                  buildPlan?: {
                     sources?: Record<
                        string,
                        {
                           name?: string;
                           sourceEntityId?: string;
                           annotationFields?: { name?: string };
                        }
                     >;
                  };
               };
               const sources = Object.values(pkg.buildPlan?.sources ?? {});
               // One row per DISTINCT source name: `source | writes` (the resolved
               // `#@ persist name=`, else the source name). Sorted both sides so the
               // comparison is order-independent — build iteration order is not a
               // contract.
               const actual = [
                  ...new Map(
                     sources
                        .filter((s) => s.name)
                        .map((s) => [
                           s.name!,
                           {
                              source: s.name!,
                              writes: s.annotationFields?.name ?? s.name!,
                           },
                        ]),
                  ).values(),
               ].sort((a, b) => a.source.localeCompare(b.source));
               // `entity` is a grouping DIRECTIVE, not a value to compare (the real
               // ids are hashes) — drop it before the row comparison and handle it
               // separately below.
               const entityCol = step.expect.cols.findIndex(
                  (c) => c.name === "entity",
               );
               const keep = step.expect.cols
                  .map((_, idx) => idx)
                  .filter((idx) => idx !== entityCol);
               const expectSorted: Table = {
                  cols: keep.map((idx) => step.expect.cols[idx]),
                  rows: [...step.expect.rows]
                     .sort((a, b) => String(a[0]).localeCompare(String(b[0])))
                     .map((row) => keep.map((idx) => row[idx])),
               };
               compareRows(
                  assert,
                  `build targets (${step.pkg})`,
                  expectSorted,
                  actual as unknown as Record<string, unknown>[],
               );
               // An `entity` column groups sources by content address: rows sharing
               // a label must share one sourceEntityId, and different labels must
               // differ. The label itself is arbitrary — the ids are hashes.
               if (entityCol >= 0) {
                  const idByName = new Map(
                     sources
                        .filter((s) => s.name)
                        .map((s) => [s.name!, s.sourceEntityId]),
                  );
                  const groups = new Map<string, string[]>();
                  for (const row of step.expect.rows) {
                     const label = String(row[entityCol]).trim();
                     if (!groups.has(label)) groups.set(label, []);
                     groups.get(label)!.push(String(row[0]).trim());
                  }
                  const repr = new Map<string, string | undefined>();
                  for (const [label, names] of groups) {
                     const ids = names.map((n) => idByName.get(n));
                     assert.ok(
                        `entity ${label}: ${names.join(" + ")} share one content address`,
                        ids.every((id) => id && id === ids[0]),
                        `ids: ${JSON.stringify(ids)}`,
                     );
                     repr.set(label, ids[0]);
                  }
                  const labels = [...repr.keys()];
                  for (let a = 0; a < labels.length; a++)
                     for (let b = a + 1; b < labels.length; b++)
                        assert.ne(
                           `entity ${labels[a]} differs from ${labels[b]}`,
                           repr.get(labels[a]),
                           repr.get(labels[b]),
                        );
               }
               break;
            }
            case "mutate": {
               const table = step.table;
               if (step.sql) await ctx.pg.sql(ctx.sourceDb, step.sql);
               else if (step.rows)
                  await ctx.pg.sql(ctx.sourceDb, insertRows(table, step.rows));
               break;
            }
            case "sql": {
               const rows = await ctx.pg.query(ctx.sourceDb, step.sql);
               compareRows(assert, step.label, step.expect, rows);
               break;
            }
            case "operator": {
               // Ensure a server is up (some flows expect one running), then run the operator's read-write DDL out-of-band
               // (via the operator's OWN DuckLake client, not the publisher).
               await active();
               const operatorRows = await ctx.operatorSql(step.conn, step.sql);
               if (step.expect) {
                  compareRows(
                     assert,
                     `operator ${step.conn}`,
                     step.expect,
                     operatorRows,
                  );
               }
               break;
            }
            case "connection": {
               // Runs THROUGH the publisher's connection sqlQuery endpoint (what a
               // caller can reach). A storage destination is not in that
               // namespace at all, and a user connection onto a lake is attached
               // read-only, so `refused` covers both: unreachable, or reachable
               // but not writable.
               const rest = await serverFor(step.pub, step.env);
               if (step.refused) {
                  let threw = false;
                  let err = "";
                  try {
                     await rest.connectionSql(step.conn, step.sql);
                  } catch (e) {
                     threw = true;
                     err = (e as Error).message;
                  }
                  assert.ok(
                     `connection ${step.conn}: refused`,
                     threw,
                     threw
                        ? undefined
                        : "expected the connection SQL to be refused, but it succeeded",
                  );
                  if (step.cites && threw)
                     assert.includes(
                        `connection ${step.conn}: cites`,
                        err.toLowerCase(),
                        step.cites.toLowerCase(),
                     );
               } else {
                  const raw = (await rest.connectionSql(
                     step.conn,
                     step.sql,
                  )) as { data?: string };
                  const rows =
                     (
                        JSON.parse(raw.data ?? '{"rows":[]}') as {
                           rows?: Record<string, unknown>[];
                        }
                     ).rows ?? [];
                  if (step.expect)
                     compareRows(
                        assert,
                        `connection ${step.conn}`,
                        step.expect,
                        rows,
                     );
                  if (step.expectRows !== undefined)
                     assert.eq(
                        `connection ${step.conn}: row count`,
                        rows.length,
                        step.expectRows,
                     );
               }
               break;
            }
            case "rejected": {
               // The package's model is invalid: assert it is NOT served (durable
               // probe), and — if a `cites:` is given — confirm the diagnostic via
               // /compile (the durable source of the error text; /status loadErrors
               // is pruned after the first call, so it isn't used here).
               const rest = await serverFor(step.pub, step.env);
               await assertNotServed(
                  rest,
                  step.pkg,
                  assert,
                  `package ${step.pkg}`,
               );
               if (step.cites) {
                  const res = await rest.compile(
                     step.pkg,
                     modelPath(step.pkg, step.env),
                     "",
                  );
                  const problems = JSON.stringify(
                     res.problems ?? [],
                  ).toLowerCase();
                  assert.includes(
                     `${step.pkg} compile error cites`,
                     problems,
                     step.cites.toLowerCase(),
                  );
               }
               break;
            }
            case "warns": {
               // Assert the package surfaces an operator warning citing a
               // substring (getPackageMetadata().warnings). Forces the package to
               // load via getPackage, so the warning is present deterministically.
               const rest = await serverFor(step.pub, step.env);
               const pkg = (await rest.getPackage(step.pkg)) as {
                  warnings?: {
                     model?: string;
                     subject?: string;
                     message?: string;
                  }[];
               };
               const blob = JSON.stringify(pkg.warnings ?? []).toLowerCase();
               assert.includes(
                  `package ${step.pkg} warns: "${step.cites}"`,
                  blob,
                  step.cites.toLowerCase(),
               );
               break;
            }
            case "compile": {
               const rest = await serverFor(step.pub, step.env);
               const res = await rest.compile(
                  step.pkg,
                  modelPath(step.pkg, step.env),
                  step.source,
               );
               const problems = JSON.stringify(
                  res.problems ?? [],
               ).toLowerCase();
               if (step.refused) {
                  // Framework does the dance: an invalid model must ALSO not be
                  // served (backstop against the compile/load paths diverging) …
                  await assertNotServed(rest, step.pkg, assert, step.label);
                  // … and /compile reports the diagnostic text.
                  assert.ok(
                     `${step.label}: compile refused`,
                     res.status === "error",
                     res.status === "error"
                        ? undefined
                        : `expected a compile error, got status=${res.status} problems=${problems.slice(0, 200)}`,
                  );
                  if (step.cites && res.status === "error")
                     assert.includes(
                        `${step.label}: cites`,
                        problems,
                        step.cites.toLowerCase(),
                     );
               } else {
                  assert.ok(
                     `${step.label}: compiles`,
                     res.status === "success",
                     res.status === "success"
                        ? undefined
                        : `expected success, got problems=${problems.slice(0, 200)}`,
                  );
               }
               break;
            }
            case "manifest": {
               // Author the manifest a host would send, and bind it. The schema and
               // column contract are copied from whichever CAPTURED entry already
               // describes that physical table — a real build has to have produced
               // them, which is what keeps the forged entry honest about the table's
               // shape while being dishonest about which source may be served from
               // it. (A bound entry without a contract is never served from.)
               const rest = await serverFor(step.pub, step.env);
               const captured = await rest.latestManifestEntries(step.pkg);
               const ids = await rest.sourceEntityIds(step.pkg);
               const entries: Record<string, unknown> = {};
               for (const e of step.entries) {
                  // `unplanned`: the plan has no id for this source, which is the
                  // point — a host naming a source the publisher's plan dropped.
                  // The handle only has to be stable, so the source name serves.
                  const eid = e.unplanned ? e.src : ids[e.src];
                  if (!eid) {
                     throw new Error(
                        `## Manifest: source "${e.src}" is not in ${step.pkg}'s build plan ` +
                           `(planned: ${Object.keys(ids).join(", ") || "none"}). ` +
                           `Add \`(unplanned)\` if that is the point of the scenario.`,
                     );
                  }
                  if (e.unplanned && ids[e.src]) {
                     throw new Error(
                        `## Manifest: source "${e.src}" is marked \`(unplanned)\` but IS in ` +
                           `${step.pkg}'s build plan — the scenario's premise no longer holds`,
                     );
                  }
                  const schemaOf = Object.values(captured).find(
                     (c) =>
                        (c as { physicalTableName?: string })
                           .physicalTableName === e.table,
                  ) as { schema?: unknown; contract?: unknown } | undefined;
                  if (!schemaOf?.schema) {
                     throw new Error(
                        `## Manifest: no captured schema for table "${e.table}" — ` +
                           `a real build must have produced it before a manifest can name it`,
                     );
                  }
                  entries[eid] = {
                     sourceEntityId: eid,
                     sourceName: e.src,
                     physicalTableName: e.table,
                     storageDestinationName: e.dest,
                     schema: schemaOf.schema,
                     ...(schemaOf.contract
                        ? { contract: schemaOf.contract }
                        : {}),
                     ...(e.fallback ? { freshnessFallback: e.fallback } : {}),
                     ...(e.asof ? { dataAsOf: e.asof } : {}),
                     ...(e.fresh !== undefined
                        ? { freshnessWindowSeconds: e.fresh }
                        : {}),
                  };
               }
               const uri = await ctx.writeManifest(
                  `${step.pkg}-authored`,
                  entries,
               );
               await rest.patchPackage(step.pkg, { manifestLocation: uri });
               break;
            }
            case "bind": {
               const rest = await serverFor(step.pub, step.env);
               if (step.variant === "clear") {
                  // manifestLocation:null → drop the orchestrator binding; the publisher
                  // reverts to its own local-store rebind (from the latest build).
                  // A versioned package clears through its version's manifest
                  // route (see RestClient.clearManifest).
                  await rest.clearManifest(step.pkg);
               } else if (step.variant === "bad") {
                  // PATCH an unreachable manifestLocation (a file:// URI that does
                  // not exist). The PATCH is refused with 400 MANIFEST_NOT_FOUND
                  // and applies nothing: the package keeps its manifestLocation and
                  // binding, and serves what it served. (A publish naming such a
                  // manifest still answers 200 with bind_failed, and a load degrades
                  // to live — see `lost` + `## Restart` for that path.)
                  const label = `bind ${step.pkg} (bad)`;
                  const before = await bindingState(rest, step.pkg);
                  const res = await rest.tryPatchPackage(step.pkg, {
                     manifestLocation: `file:///hammer/nonexistent/${step.pkg}-missing.json`,
                  });
                  assert.eq(`${label}: refused status`, res.status, 400);
                  assert.eq(
                     `${label}: refusal reason`,
                     res.body.reason,
                     "MANIFEST_NOT_FOUND",
                  );
                  const after = await bindingState(rest, step.pkg);
                  assert.eq(
                     `${label}: manifestLocation unchanged`,
                     after.manifestLocation,
                     before.manifestLocation,
                  );
                  assert.eq(
                     `${label}: manifestBindingStatus unchanged`,
                     after.manifestBindingStatus,
                     before.manifestBindingStatus,
                  );
               } else if (step.variant === "lost") {
                  // The host's manifest store loses the bound manifest: delete the
                  // file the package's manifestLocation names, and PATCH nothing.
                  // What serves now is unchanged until the next load, which has to
                  // fetch it again (`## Restart`).
                  const location = (await rest.getPackage(step.pkg))
                     .manifestLocation;
                  if (
                     typeof location !== "string" ||
                     !location.startsWith("file://")
                  ) {
                     throw new Error(
                        `## Bind ${step.pkg} (lost): the package has no file:// ` +
                           `manifestLocation to lose (got ${JSON.stringify(location)}); ` +
                           `bind a manifest first`,
                     );
                  }
                  const file = new URL(location).pathname;
                  if (!existsSync(file)) {
                     throw new Error(
                        `## Bind ${step.pkg} (lost): ${file} is already gone`,
                     );
                  }
                  unlinkSync(file);
               } else {
                  // `from=<publisher>` sources the manifest from ANOTHER publisher's
                  // build — the cluster pattern: one worker builds the table, the
                  // orchestrator distributes that manifest to the others. Default is
                  // self (the active publisher's own latest build).
                  const source = step.from ? ctx.restOf(step.from) : rest;
                  const entries =
                     step.variant === "empty"
                        ? {}
                        : await source.latestManifestEntries(step.pkg);
                  // Stamp freshness fields onto each entry when requested, so the
                  // scenario can drive the age-vs-window gate (dataAsOf is the age
                  // anchor; the window + fallback decide stale handling).
                  if (step.asof || step.fresh !== undefined || step.fallback) {
                     for (const e of Object.values(entries)) {
                        const entry = e as Record<string, unknown>;
                        if (step.asof) entry.dataAsOf = step.asof;
                        if (step.fresh !== undefined)
                           entry.freshnessWindowSeconds = step.fresh;
                        if (step.fallback)
                           entry.freshnessFallback = step.fallback;
                     }
                  }
                  const uri = await ctx.writeManifest(
                     `${step.pkg}-${activeName}-${step.variant}`,
                     entries,
                  );
                  await rest.patchPackage(step.pkg, { manifestLocation: uri });
               }
               break;
            }
            case "destination": {
               // The storage-destination routes, as an orchestrator that owns
               // table lifecycle calls them. `files` alone bypasses the
               // publisher: it reads the destination's storage directory, which
               // is the only way to tell whether bytes are really gone.
               const label = `destination ${step.dest} ${step.action}`;
               if (step.action === "files") {
                  await active();
                  compareRows(
                     assert,
                     label,
                     step.expect!,
                     ctx
                        .storedTables(step.dest, step.schema)
                        .map((table) => ({ table })),
                  );
                  break;
               }
               const rest = await serverFor(step.pub, step.env);
               if (step.action === "tables" && step.status !== undefined) {
                  const { status, body } =
                     await rest.listDestinationTablesStatus(
                        step.dest,
                        step.schema,
                     );
                  assert.eq(`${label} status`, status, step.status);
                  // A refusal names what is missing in the server's own words;
                  // it must never echo the catalog's connection string.
                  assert.ok(
                     `${label} body names no credential`,
                     !/password=|:\/\/[^/\s]*:[^@\s]*@/i.test(body),
                     body,
                  );
               } else if (step.action === "tables") {
                  const list = async () =>
                     (
                        await rest.listDestinationTables(step.dest, step.schema)
                     ).map((name) => ({ name }));
                  let names = await list();
                  // A bounded wait for work the server finishes just after it
                  // reports a run terminal: re-read until the listing matches
                  // or the time is up, then compare the last one, so a listing
                  // that never settles still fails with what it held.
                  if (step.withinMs !== undefined) {
                     const deadline = Date.now() + step.withinMs;
                     while (
                        rowsMismatch(step.expect!, names) &&
                        Date.now() < deadline
                     ) {
                        await sleep(100);
                        names = await list();
                     }
                  }
                  compareRows(assert, label, step.expect!, names);
               } else if (step.action === "drop") {
                  const status = await rest.dropDestinationTable(
                     step.dest,
                     step.schema,
                     step.table!,
                  );
                  assert.eq(`${label} ${step.table}`, status, 204);
               } else {
                  const now = Date.now();
                  const result = await rest.createFileCleanup(step.dest, {
                     snapshotsOlderThan: new Date(
                        now - step.snapshotsAgeMs!,
                     ).toISOString(),
                     filesOlderThan: new Date(
                        now - step.filesAgeMs!,
                     ).toISOString(),
                  });
                  if (step.deleted !== undefined)
                     assert.eq(
                        `${label} deletedFiles`,
                        result.deletedFiles,
                        step.deleted,
                     );
                  else
                     assert.ok(
                        label,
                        typeof result.deletedFiles === "number",
                        `deleted ${result.deletedFiles} file(s)`,
                     );
               }
               break;
            }
            case "forget": {
               // Delete the latest successful materialization's record
               // (record-only: its tables stay). The post-delete rebind, or a
               // following `## Restart`, re-establishes serving from the store,
               // now empty for this source, so it reverts to live.
               const rest = await serverFor(step.pub, step.env);
               const id = await rest.forgetLatest(step.pkg);
               assert.ok(`forget ${step.pkg}`, !!id, `deleted ${id}`);
               break;
            }
            case "delete": {
               // Unload + delete the package from the serving set. A following
               // `## Query (refused)` proves serving stopped; here we assert the
               // package no longer resolves.
               const rest = await serverFor(step.pub, step.env);
               await rest.deletePackage(step.pkg);
               let gone = false;
               try {
                  await rest.getPackage(step.pkg);
               } catch {
                  gone = true;
               }
               assert.ok(
                  `package ${step.pkg} unloaded after delete`,
                  gone,
                  "getPackage still resolves after DELETE",
               );
               break;
            }
            case "publisher": {
               // Make <name> the active publisher, starting it if it is not up
               // (or restarting it with the step's extra env), so a named
               // publisher is addressable for a multi-publisher scenario.
               activeName = step.name ?? "default";
               activeRest = await ctx.usePublisher(activeName, {
                  extraEnv: step.extraEnv,
               });
               break;
            }
            case "preview": {
               // POST /packages?dryRun=true on the package's own tree: what a
               // publish would build and serve, with nothing installed.
               const rest = await serverFor(step.pub, step.env);
               const location = ctx.packageDir(step.pkg, step.env);
               const res = await rest.dryRunFrom(step.pkg, location);
               assert.ok(
                  `preview ${step.pkg}: answered`,
                  res.ok,
                  res.ok
                     ? undefined
                     : `expected the dry run to answer 200, got ${res.status}: ${JSON.stringify(res.body).slice(0, 200)}`,
               );
               const verdicts = (res.body.serveVerdicts ?? []) as {
                  sourceName?: string;
                  verdict?: string;
                  reason?: string;
                  views?: { view: string; verdict: string; detail?: string }[];
               }[];
               for (const want of step.expects) {
                  const source = verdicts.find(
                     (v) => v.sourceName === want.source,
                  );
                  if (want.view === undefined) {
                     assert.ok(
                        `preview ${want.source}: ${want.verdict}`,
                        source?.verdict === want.verdict,
                        source?.verdict === want.verdict
                           ? undefined
                           : `got ${source ? `${source.verdict}${source.reason ? ` (${source.reason})` : ""}` : "no verdict"}`,
                     );
                     continue;
                  }
                  const view = source?.views?.find((v) => v.view === want.view);
                  assert.ok(
                     `preview ${want.source}.${want.view}: ${want.verdict}`,
                     view?.verdict === want.verdict,
                     view?.verdict === want.verdict
                        ? undefined
                        : `got ${view ? `${view.verdict}${view.detail ? `: ${view.detail}` : ""}` : "no view verdict"}`,
                  );
               }
               break;
            }
            case "republish": {
               // POST /packages with the package's own tree as its location, to
               // publish through the author-in-the-loop gate (addPackage),
               // which, unlike startup/reload, is strict: a colliding package
               // is rejected here. The same tree again is a placement.
               const rest = await serverFor(step.pub, step.env);
               const published = await rest.publishFrom(
                  step.pkg,
                  ctx.packageDir(step.pkg, step.env),
               );
               const res = published.ok
                  ? { ok: true as const }
                  : {
                       ok: false as const,
                       error: JSON.stringify(published.body),
                    };
               if (step.refused) {
                  assert.ok(
                     `republish ${step.pkg}: refused`,
                     !res.ok,
                     res.ok
                        ? "expected the publish to be rejected, but it succeeded"
                        : undefined,
                  );
                  if (step.cites && !res.ok)
                     assert.includes(
                        `republish ${step.pkg}: cites`,
                        res.error.toLowerCase(),
                        step.cites.toLowerCase(),
                     );
               } else {
                  assert.ok(
                     `republish ${step.pkg}: accepted`,
                     res.ok,
                     res.ok
                        ? undefined
                        : `expected the publish to succeed, got: ${res.error.slice(0, 200)}`,
                  );
               }
               break;
            }
            case "restart": {
               // Reboot the active publisher. Bare `## Restart` preserves the
               // materialization store (no --init), so serving is re-established
               // from the persisted store on load; `## Restart (init)` re-copies
               // packages (picking up a mid-run `## Model` edit) and resets it.
               if (!step.refused) {
                  activeRest = await ctx.reboot({
                     name: activeName,
                     init: step.init,
                  });
                  break;
               }
               // `(refused)`: the server must come up refusing its store.
               activeRest = await ctx.reboot({
                  name: activeName,
                  init: step.init,
                  allowRefusal: true,
               });
               const refusal = ctx.refusalOf(activeName);
               assert.ok(
                  "restart: the boot refuses its store",
                  refusal !== undefined,
                  "it reached ready",
               );
               if (refusal === undefined) break;
               const base = activeRest.baseUrl;
               const readiness = (await fetch(`${base}/health/readiness`))
                  .status;
               const liveness = (await fetch(`${base}/health/liveness`)).status;
               const status = (await (
                  await fetch(`${base}/api/v0/status`)
               ).json()) as { initError?: string };
               assert.eq("restart refused: readiness", readiness, 503);
               assert.eq("restart refused: liveness", liveness, 200);
               assert.ok(
                  `restart refused: initError cites "${step.cites}"`,
                  (status.initError ?? "").includes(step.cites ?? ""),
                  `initError: ${status.initError ?? "(none)"}`,
               );
               break;
            }
            case "stop": {
               await ctx.stopPublisher(activeName);
               break;
            }
            case "store": {
               if (ctx.isRunning(activeName)) {
                  throw new Error(
                     `## Store ${step.label}: the publisher is running and holds publisher.db; add ## Stop before it`,
                  );
               }
               await withStore(ctx.storePathOf(activeName), (c) =>
                  c.run(step.sql),
               );
               break;
            }
            case "ledger": {
               if (ctx.isRunning(activeName)) {
                  throw new Error(
                     "## Ledger: the publisher is running and holds publisher.db; add ## Stop before it",
                  );
               }
               const rows = await withStore(
                  ctx.storePathOf(activeName),
                  async (c) =>
                     (
                        await c.runAndReadAll(
                           "SELECT version, name, checksum, compatible_with_prior FROM schema_migrations ORDER BY version",
                        )
                     ).getRowObjectsJS() as Array<{
                        version: number;
                        name: string;
                        checksum: string;
                        compatible_with_prior: boolean;
                     }>,
               );
               log.info(
                  `ledger:\n${rows
                     .map(
                        (r) =>
                           `  ${String(r.version).padStart(4, "0")} ${r.name.padEnd(34)} ${r.checksum.slice(0, 12).padEnd(12)} ${r.compatible_with_prior}`,
                     )
                     .join("\n")}`,
               );
               if (step.count !== undefined) {
                  const want =
                     step.count === "all"
                        ? Object.keys(await releaseChecksums()).length
                        : step.count;
                  assert.eq("ledger: rows", rows.length, want);
               }
               if (step.expect) {
                  const cols = step.expect.cols.map((c) => c.name);
                  const thisRelease = await releaseChecksums();
                  for (const row of step.expect.rows) {
                     const want = Object.fromEntries(
                        cols.map((c, i) => [c, row[i]]),
                     );
                     const got = rows.find(
                        (r) => r.version === Number(want.version),
                     );
                     if (!got) {
                        assert.fail(
                           `ledger: row ${want.version}`,
                           "absent from schema_migrations",
                        );
                        continue;
                     }
                     const actual: Record<string, string> = {
                        version: String(got.version),
                        name: got.name,
                        checksum:
                           got.checksum ===
                           thisRelease[
                              `${String(got.version).padStart(4, "0")}_${got.name}`
                           ]
                              ? "this release"
                              : got.checksum,
                        compatible: String(got.compatible_with_prior),
                     };
                     for (const c of cols) {
                        assert.eq(
                           `ledger: row ${want.version} ${c}`,
                           actual[c],
                           want[c],
                        );
                     }
                  }
               }
               break;
            }
            case "move": {
               const { from, to } = await ctx.moveStore(activeName);
               log.info(
                  `moved the server root ${from} -> ${to}; next boot on different ports`,
               );
               break;
            }
            case "version": {
               // The version's package, written to a directory of its own and
               // published from it: publisher.json names the version, the way
               // an author releases one. The publisher copies the tree in, so
               // the directory goes once the publish has answered.
               const rest = await serverFor(step.pub, step.env);
               const dir = mkdtempSync(
                  path.join(os.tmpdir(), `hammer-${step.pkg}-`),
               );
               try {
                  writeFileSync(
                     path.join(dir, "publisher.json"),
                     JSON.stringify({
                        name: step.pkg,
                        version: step.version,
                        ...(step.scope
                           ? { materialization: { scope: step.scope } }
                           : {}),
                     }),
                  );
                  writeFileSync(
                     path.join(dir, `${step.pkg}.malloy`),
                     step.malloy,
                  );
                  const res = await rest.publishFrom(step.pkg, dir);
                  const label = `version ${step.pkg}@${step.version}`;
                  if (step.refused) {
                     assert.ok(
                        `${label}: refused`,
                        !res.ok,
                        res.ok
                           ? "expected a refusal, but it published"
                           : undefined,
                     );
                     if (step.reason)
                        assert.eq(
                           `${label}: reason`,
                           (res.body.reason as string | undefined) ??
                              "(absent)",
                           step.reason,
                        );
                     if (step.cites)
                        assert.includes(
                           `${label}: cites`,
                           String(res.body.message ?? "").toLowerCase(),
                           step.cites.toLowerCase(),
                        );
                  } else {
                     assert.ok(
                        `${label}: published`,
                        res.ok,
                        res.ok
                           ? undefined
                           : JSON.stringify(res.body).slice(0, 300),
                     );
                  }
               } finally {
                  rmSync(dir, { recursive: true, force: true });
               }
               break;
            }
            case "versionLifecycle": {
               const rest = await serverFor(step.pub, step.env);
               const res =
                  step.action === "latest"
                     ? await rest.setLatestVersion(step.pkg, step.version)
                     : await rest.setArchiveStatus(
                          step.pkg,
                          step.version,
                          step.action,
                       );
               const label = `${step.action} ${step.pkg}@${step.version}`;
               if (step.refused) {
                  assert.ok(
                     `${label}: refused`,
                     !res.ok,
                     res.ok
                        ? "expected a refusal, but it was applied"
                        : undefined,
                  );
                  if (step.reason)
                     assert.eq(
                        `${label}: reason`,
                        (res.body.reason as string | undefined) ?? "(absent)",
                        step.reason,
                     );
               } else {
                  assert.ok(
                     `${label}: applied`,
                     res.ok,
                     res.ok
                        ? undefined
                        : JSON.stringify(res.body).slice(0, 300),
                  );
               }
               break;
            }
            case "binding": {
               const rest = await serverFor(step.pub, step.env);
               const { manifestBindingStatus } = await bindingState(
                  rest,
                  step.pkg,
               );
               assert.eq(
                  `binding ${step.pkg}: manifestBindingStatus`,
                  manifestBindingStatus,
                  step.status,
               );
               break;
            }
            case "versions": {
               // The published versions (highest first), with what /status says
               // is loaded. Only the columns the Expect table names are compared.
               const rest = await serverFor(step.pub, step.env);
               const versions = await rest.listVersions(step.pkg);
               const loaded = new Set(
                  (await rest.statusEntries(step.pkg))
                     .filter((e) => e.versionId && e.loaded !== false)
                     .map((e) => e.versionId as string),
               );
               compareRows(
                  assert,
                  `versions ${step.pkg}`,
                  step.expect,
                  versions.map((v) => ({
                     version: v.id,
                     latest: v.latest,
                     archived: v.archiveStatus === "archive",
                     loaded: loaded.has(v.id),
                  })),
               );
               break;
            }
            case "hook": {
               const fn = hooks[step.name];
               if (!fn)
                  throw new Error(
                     `## Hook ${step.name}: no export named "${step.name}" in hooks.ts`,
                  );
               // Hooks run in document order (interleaved with markdown steps) and
               // share `state`, so a small hook can stash a value another reads.
               await fn({ ...ctx, modelPath, state: hookState }, assert);
               break;
            }
         }
         // A step that verified nothing is a false green in the making: it looks
         // like coverage in the report and is not. See SIDE_EFFECT_ONLY_STEPS.
         if (
            stepMustAssert(step.kind) &&
            assert.checks.length === checksBefore
         ) {
            assert.fail(
               `step "${step.kind}" asserted nothing`,
               `this step ran but contributed no check — it needs an Expect: table, ` +
                  `a cites:/excludes: key, or (rows=N), or it is not verifying anything`,
            );
         }
         if (stepTiming) {
            const took = performance.now() - stepStart;
            if (took >= 500) {
               log.info(
                  `[${parsed.id}] step "${step.kind}" took ${(took / 1000).toFixed(1)}s`,
               );
            }
         }
      }

      // Drain any async publishes the scenario didn't explicitly `## Await`, so a
      // background build doesn't outlive the scenario (best-effort; not asserted).
      for (const { rest, pkg, id } of pendingBuilds.values()) {
         await rest.pollMaterialization(pkg, id).catch(() => undefined);
      }
   };

   return {
      id: parsed.id,
      tags: parsed.tags,
      requires: parsed.requires,
      note: parsed.note,
      title: parsed.title,
      packages,
      sourceTables,
      connections: parsed.connectionDecls,
      run,
   };
}

/** Open a stopped publisher's publisher.db, run `fn`, and close it. */
async function withStore<T>(
   dbPath: string,
   fn: (c: import("@duckdb/node-api").DuckDBConnection) => Promise<T>,
): Promise<T> {
   const { DuckDBInstance } = await import("@duckdb/node-api");
   const instance = await DuckDBInstance.create(dbPath);
   const connection = await instance.connect();
   try {
      return await fn(connection);
   } finally {
      connection.closeSync();
      instance.closeSync();
   }
}

/** This build's migration checksums, keyed by label (`0005_themes`). */
async function releaseChecksums(): Promise<Readonly<Record<string, string>>> {
   const mod = (await import(
      "../../packages/server/src/storage/migrations/checksums"
   )) as { MIGRATION_CHECKSUMS: Readonly<Record<string, string>> };
   return mod.MIGRATION_CHECKSUMS;
}
