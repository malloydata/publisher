// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The hash ratchet. Every derived hash, digest and identity in the server is
 * computed with the primitives in `service/address/digest.ts`
 * (docs/design/hashing.md): `sha256Hex`, `sha256Bytes`, `sha256Stream`,
 * `canonicalJson`, `digest` and `short`. Four shapes are counted here, per
 * file, in the server's non-test sources outside that module:
 *
 * - a hash call of its own: a call of a hash function `crypto` exports
 *   (`createHash`, `createHmac`, the one-shot `hash`, `subtle.digest`),
 *   however it was imported, required, renamed, destructured or held in a
 *   `const`, or of the global `crypto`'s (`globalThis.crypto` too); and
 *   any Bun hasher (`Bun.hash`, `Bun.CryptoHasher`, `Bun.SHA256` and the
 *   other `Bun.SHA*` and `Bun.MD*` classes), called or constructed;
 * - a hand-rolled canonical-JSON encoder: a `JSON.stringify` whose replacer,
 *   inline or named, sorts an object's keys (`sort` or `toSorted`), or a
 *   function that sorts an object's keys and recurses into the values;
 * - a hash input framed by hand: a primitive hashing a `JSON.stringify`, a
 *   template, a string literal, a `+` or a `.join(...)`, directly or
 *   through a `const` in the same function;
 * - a type speller other than the frozen `addressSpelling` (`spelledType`,
 *   `spelledNative`, `spelledNativeType`, `releaseSpelling`) called in a
 *   function that also hashes with a primitive.
 *
 * Each listed file names why it keeps its shape. A new site, or one more in
 * a listed file, fails: compose the hash from the primitives, or list the
 * file with its reason. A count that drops is lowered here in the same
 * change, so it cannot grow back. It reads the code with the TypeScript
 * parser, so comments and prose do not count.
 */

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";

const SRC = __dirname;
const OWNER = "service/address/digest.ts";

interface Allowed {
   count: number;
   reason: string;
}

/** Files that call a hash function themselves. */
const HASH_CALLS: Record<string, Allowed> = {
   "service/versions/package_content_hash.ts": {
      count: 2,
      reason:
         "contentHash's framed stream (publisher.db, the wire) and the file manifest's per-file sha256, read in one pass",
   },
   "storage/migrations/file_checksums.ts": {
      count: 1,
      reason:
         "migration checksums, kept in publisher.db forever: the module depends on nothing a refactor could move",
   },
};

/** Files with a canonical-JSON encoder of their own. */
const CANONICAL_ENCODERS: Record<string, Allowed> = {
   "service/governance/filter_binding_guard.ts": {
      count: 1,
      reason:
         "scrubs a filter's IR for comparison, sorting only a record literal's argument names; not hashed",
   },
   "service/materialization/plan/materialize_plan.ts": {
      count: 2,
      reason:
         "scrubs locations from a field's IR and names what it reads, for comparison; not hashed",
   },
};

/** Files whose hashes spell a type with a live speller, not `addressSpelling`. */
const LIVE_SPELLINGS: Record<string, Allowed> = {};

/** Files whose hashes keep a preimage framed by hand. */
const OWN_FRAMING: Record<string, Allowed> = {
   "service/package/load/package_load_worker.ts": {
      count: 1,
      reason:
         "render-tag results as Malloy returns them, compared within one load",
   },
   "retrieval/index/schema_index.ts": {
      count: 1,
      reason: "the stored embedding cache's key",
   },
   "retrieval/index/source_summaries.ts": {
      count: 1,
      reason: "a digest of a package's summary inputs, line-framed",
   },
   "retrieval/index/values_index.ts": {
      count: 1,
      reason:
         "a stored value read's key, in the order the environment lists its connections",
   },
   "retrieval/llm/prompts/source_summary.ts": {
      count: 1,
      reason: "a stored summary's cache key, NUL-framed",
   },
   "retrieval/model/catalog.ts": {
      count: 1,
      reason:
         "a stored value read's key: its replacer scrubs what moves on every compile",
   },
   "service/admin/catalog_admin.ts": {
      count: 1,
      reason: "a Postgres advisory-lock tag (arrive:<key>:<digest>)",
   },
   "service/package/configured_publish_retry.ts": {
      count: 1,
      reason: "a stat fingerprint, not an identity",
   },
   "service/duckdb/duckdb_lockdown.ts": {
      count: 1,
      reason: "it names directories on disk, NUL-framed",
   },
   "service/materialization/plan/rollup_plan.ts": {
      count: 1,
      reason: "it names a rollup table, NUL-framed",
   },
   "service/materialization/reads/stored_upstream.ts": {
      count: 1,
      reason: "a per-process memo key over the IR as Malloy built it",
   },
   "service/materialization/run/inline_uniqueness.ts": {
      count: 1,
      reason: "a run's metadata stores it, NUL-framed",
   },
   "service/materialization/serve/served_copy_serve.ts": {
      count: 4,
      reason: "a per-process failure memo key",
   },
   "service/model/model_annotation_findings.ts": {
      count: 1,
      reason: "a per-process memo key",
   },
   "service/core/package_revision.ts": {
      count: 4,
      reason: "sourceContentSha, the reload receipt clients compare",
   },
   "service/connections/postgres_conninfo.ts": {
      count: 1,
      reason: "the CA bundle's own text, naming its temp file",
   },
   "service/governance/workload_shape.ts": {
      count: 1,
      reason:
         "the workload log groups by it, its JSON in the order it is built",
   },
};

function sources(dir: string): string[] {
   return fs.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
         return entry.name === "node_modules" ||
            entry.name === "test_helpers" ||
            entry.name === "__tests__"
            ? []
            : sources(full);
      }
      return /\.tsx?$/.test(entry.name) &&
         !/\.(spec|test)\.tsx?$/.test(entry.name) &&
         !entry.name.endsWith(".d.ts")
         ? [full]
         : [];
   });
}

/** What `crypto` exports that hashes. */
const CRYPTO_HASHERS = new Set(["createHash", "createHmac", "hash", "subtle"]);
const CRYPTO_MODULES = new Set(["crypto", "node:crypto"]);
/** Bun's hashers, under `Bun.` */
const BUN_HASHER = /^Bun\.(hash|CryptoHasher|SHA\d+|MD\d+)(\.|$)/;
const PRIMITIVE_INPUTS = new Set(["sha256Hex", "sha256Bytes"]);

/** `a.b.c` as text, for a chain of identifiers; undefined otherwise. */
function dotted(node: ts.Node): string | undefined {
   if (ts.isIdentifier(node)) return node.text;
   if (ts.isPropertyAccessExpression(node)) {
      const left = dotted(node.expression);
      return left === undefined ? undefined : `${left}.${node.name.text}`;
   }
   return undefined;
}

function calleeName(call: ts.CallExpression): string | undefined {
   const callee = call.expression;
   if (ts.isIdentifier(callee)) return callee.text;
   if (ts.isPropertyAccessExpression(callee)) return callee.name.text;
   return undefined;
}

function contains(node: ts.Node, test: (n: ts.Node) => boolean): boolean {
   let found = false;
   const visit = (n: ts.Node): void => {
      if (found) return;
      if (test(n)) {
         found = true;
         return;
      }
      ts.forEachChild(n, visit);
   };
   visit(node);
   return found;
}

const isCallTo = (n: ts.Node, name: string) =>
   ts.isCallExpression(n) && dotted(n.expression) === name;

const SORTS = new Set(["sort", "toSorted"]);

/** A `.sort(...)` or `.toSorted(...)` over `Object.keys(...)` or `Object.entries(...)`. */
const isKeySort = (n: ts.Node) =>
   ts.isCallExpression(n) &&
   SORTS.has(calleeName(n) ?? "") &&
   contains(
      n.expression,
      (m) => isCallTo(m, "Object.keys") || isCallTo(m, "Object.entries"),
   );

function isFunctionLike(n: ts.Node): n is ts.FunctionLikeDeclaration {
   return (
      ts.isFunctionDeclaration(n) ||
      ts.isFunctionExpression(n) ||
      ts.isArrowFunction(n) ||
      ts.isMethodDeclaration(n)
   );
}

/** Whether `node` frames a hash input by hand. */
function isFramedText(node: ts.Expression): boolean {
   while (ts.isParenthesizedExpression(node) || ts.isAsExpression(node)) {
      node = node.expression;
   }
   if (
      ts.isTemplateExpression(node) ||
      ts.isNoSubstitutionTemplateLiteral(node) ||
      ts.isStringLiteral(node)
   ) {
      return true;
   }
   if (
      ts.isBinaryExpression(node) &&
      node.operatorToken.kind === ts.SyntaxKind.PlusToken
   ) {
      return true;
   }
   if (ts.isBinaryExpression(node)) {
      // `JSON.stringify(x) ?? ""`
      return isFramedText(node.left);
   }
   if (ts.isCallExpression(node)) {
      const name = calleeName(node);
      if (dotted(node.expression) === "JSON.stringify" || name === "join") {
         return true;
      }
      if (
         name === "replace" &&
         ts.isPropertyAccessExpression(node.expression)
      ) {
         return isFramedText(node.expression.expression);
      }
   }
   return false;
}

/** The initializer of the `const` named `name` in the function around `at`. */
function constInitializer(
   at: ts.Node,
   name: string,
): ts.Expression | undefined {
   let scope: ts.Node | undefined = at.parent;
   while (scope && !isFunctionLike(scope) && !ts.isSourceFile(scope)) {
      scope = scope.parent;
   }
   if (!scope) return undefined;
   let found: ts.Expression | undefined;
   const visit = (n: ts.Node): void => {
      if (
         ts.isVariableDeclaration(n) &&
         ts.isIdentifier(n.name) &&
         n.name.text === name &&
         n.initializer
      ) {
         found = n.initializer;
      }
      ts.forEachChild(n, visit);
   };
   visit(scope);
   return found;
}

function framedInput(arg: ts.Expression): boolean {
   if (isFramedText(arg)) return true;
   if (ts.isParenthesizedExpression(arg)) return framedInput(arg.expression);
   if (ts.isConditionalExpression(arg)) {
      return framedInput(arg.whenTrue) || framedInput(arg.whenFalse);
   }
   if (ts.isIdentifier(arg)) {
      const init = constInitializer(arg, arg.text);
      return init !== undefined && isFramedText(init);
   }
   return false;
}

/** The name `fn` is called by: its own, or the `const` it is assigned to. */
function nameOf(fn: ts.FunctionLikeDeclaration): string | undefined {
   if (fn.name && ts.isIdentifier(fn.name)) return fn.name.text;
   const parent = fn.parent;
   return parent &&
      ts.isVariableDeclaration(parent) &&
      ts.isIdentifier(parent.name)
      ? parent.name.text
      : undefined;
}

/**
 * Whether `fn` encodes canonical JSON itself: it sorts an object's keys and
 * recurses into the values, in its own body (not only in a function inside
 * it). A one-level object or a list of `[key, value]` pairs built in sorted
 * order is a key of its own, not an encoder.
 */
function isEncoder(fn: ts.FunctionLikeDeclaration): boolean {
   const body = fn.body;
   const name = nameOf(fn);
   if (!body || name === undefined) return false;
   return (
      contains(body, isKeySort) &&
      contains(body, (n) => ts.isIdentifier(n) && n.text === name) &&
      !contains(
         body,
         (n) =>
            isFunctionLike(n) &&
            n.body !== undefined &&
            contains(n.body, isKeySort),
      )
   );
}

interface Sites {
   hashCalls: number;
   encoders: number;
   framed: number;
   spellers: number;
}

/** Live type spellers: a hash that spells a type with one moves when a release extends it. */
const LIVE_SPELLERS = new Set([
   "spelledType",
   "spelledNative",
   "spelledNativeType",
   "releaseSpelling",
]);
const HASHING_PRIMITIVES = new Set([
   "sha256Hex",
   "sha256Bytes",
   "sha256Stream",
   "digest",
]);

const isCallNamed = (n: ts.Node, names: ReadonlySet<string>) =>
   ts.isCallExpression(n) &&
   ts.isIdentifier(n.expression) &&
   names.has(n.expression.text);

/**
 * The local names `sf` imports `crypto`'s hashers under (a rename
 * included), and the names it imports the module itself under.
 */
function cryptoImports(sf: ts.SourceFile): {
   hashers: Set<string>;
   namespaces: Set<string>;
} {
   const hashers = new Set<string>();
   const namespaces = new Set<string>(["crypto"]);
   for (const statement of sf.statements) {
      if (
         !ts.isImportDeclaration(statement) ||
         !ts.isStringLiteral(statement.moduleSpecifier) ||
         !CRYPTO_MODULES.has(statement.moduleSpecifier.text)
      ) {
         continue;
      }
      const clause = statement.importClause;
      if (clause?.name) namespaces.add(clause.name.text);
      const bindings = clause?.namedBindings;
      if (bindings && ts.isNamespaceImport(bindings)) {
         namespaces.add(bindings.name.text);
      } else if (bindings) {
         for (const element of bindings.elements) {
            bind(
               (element.propertyName ?? element.name).text,
               element.name.text,
            );
         }
      }
   }
   // A `const` that holds the module or one of its hashers:
   // `require("node:crypto")`, `globalThis.crypto`, `crypto.subtle`, or a
   // destructuring of one. Declarations are read in order, so an alias of
   // an alias is followed.
   const visit = (node: ts.Node): void => {
      if (ts.isVariableDeclaration(node) && node.initializer) {
         const held = heldBy(node.initializer);
         if (held !== undefined && ts.isIdentifier(node.name)) {
            if (held === "module") namespaces.add(node.name.text);
            else hashers.add(node.name.text);
         } else if (held === "module" && ts.isObjectBindingPattern(node.name)) {
            for (const element of node.name.elements) {
               const property = element.propertyName ?? element.name;
               if (ts.isIdentifier(property) && ts.isIdentifier(element.name)) {
                  bind(property.text, element.name.text);
               }
            }
         }
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return { hashers, namespaces };

   function bind(imported: string, local: string): void {
      if (CRYPTO_HASHERS.has(imported)) hashers.add(local);
      if (imported === "webcrypto") namespaces.add(local);
   }

   /** What `init` holds: the crypto module, one of its hashers, or neither. */
   function heldBy(init: ts.Expression): "module" | "hasher" | undefined {
      if (
         ts.isCallExpression(init) &&
         ts.isIdentifier(init.expression) &&
         init.expression.text === "require" &&
         init.arguments[0] !== undefined &&
         ts.isStringLiteral(init.arguments[0]) &&
         CRYPTO_MODULES.has(init.arguments[0].text)
      ) {
         return "module";
      }
      const full = withoutGlobal(dotted(init));
      if (full === undefined) return undefined;
      const [head, ...rest] = full.split(".");
      if (rest.length === 0) {
         if (namespaces.has(head)) return "module";
         return hashers.has(head) ? "hasher" : undefined;
      }
      if (!namespaces.has(head)) return undefined;
      if (rest.length === 1 && rest[0] === "webcrypto") return "module";
      return CRYPTO_HASHERS.has(rest[rest.length - 1]) ? "hasher" : undefined;
   }
}

/** `full` without a leading `globalThis.`, `window.` or `self.`. */
function withoutGlobal(full: string | undefined): string | undefined {
   return full?.replace(/^(globalThis|window|self)\./, "");
}

/** Whether calling or constructing `callee` hashes. */
function isHashCall(
   callee: ts.Expression,
   hashers: ReadonlySet<string>,
   namespaces: ReadonlySet<string>,
): boolean {
   // `createHash` by any route: imported, required, or off any object.
   const last = ts.isPropertyAccessExpression(callee)
      ? callee.name.text
      : ts.isIdentifier(callee)
        ? callee.text
        : undefined;
   if (last === "createHash" || last === "createHmac") return true;
   const full = withoutGlobal(dotted(callee));
   if (full === undefined) return false;
   if (BUN_HASHER.test(full)) return true;
   const [head, ...rest] = full.split(".");
   if (rest.length === 0) return hashers.has(head);
   // `subtle.digest` on an imported `subtle`, `crypto.subtle.digest`, `crypto.createHash`.
   if (hashers.has(head)) return true;
   return namespaces.has(head) && CRYPTO_HASHERS.has(rest[0]);
}

/** Whether `replacer`, inline or a function named in `sf`, sorts an object's keys. */
function sortingReplacer(sf: ts.SourceFile, replacer: ts.Expression): boolean {
   if (ts.isArrowFunction(replacer) || ts.isFunctionExpression(replacer)) {
      return contains(replacer, isKeySort);
   }
   if (!ts.isIdentifier(replacer)) return false;
   let sorts = false;
   const visit = (n: ts.Node): void => {
      if (
         (ts.isFunctionDeclaration(n) && n.name?.text === replacer.text) ||
         (ts.isVariableDeclaration(n) &&
            ts.isIdentifier(n.name) &&
            n.name.text === replacer.text &&
            n.initializer !== undefined)
      ) {
         const fn = ts.isFunctionDeclaration(n) ? n : n.initializer;
         if (
            fn &&
            (!isFunctionLike(fn) || !isEncoder(fn)) &&
            contains(fn, isKeySort)
         ) {
            sorts = true;
         }
      }
      ts.forEachChild(n, visit);
   };
   visit(sf);
   return sorts;
}

function sitesIn(sf: ts.SourceFile): Sites {
   const sites: Sites = { hashCalls: 0, encoders: 0, framed: 0, spellers: 0 };
   const streams = /\bsha256Stream\b/.test(sf.text);
   const { hashers, namespaces } = cryptoImports(sf);
   const visit = (node: ts.Node): void => {
      if (ts.isCallExpression(node) || ts.isNewExpression(node)) {
         if (isHashCall(node.expression, hashers, namespaces)) {
            sites.hashCalls++;
         }
      }
      if (ts.isCallExpression(node)) {
         const name = calleeName(node);
         const full = dotted(node.expression);
         const replacer = node.arguments[1];
         if (
            full === "JSON.stringify" &&
            replacer !== undefined &&
            sortingReplacer(sf, replacer)
         ) {
            sites.encoders++;
         }
         const hashes =
            (name !== undefined &&
               PRIMITIVE_INPUTS.has(name) &&
               ts.isIdentifier(node.expression)) ||
            (streams && name === "update");
         if (hashes && node.arguments[0] && framedInput(node.arguments[0])) {
            sites.framed++;
         }
      }
      if (isFunctionLike(node) && isEncoder(node)) sites.encoders++;
      if (isCallNamed(node, LIVE_SPELLERS) && hashingFunctionAround(node)) {
         sites.spellers++;
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return sites;
}

/** Whether a function around `node` (the nearest, or one it sits in) hashes with a primitive. */
function hashingFunctionAround(node: ts.Node): boolean {
   for (let fn = node.parent; fn; fn = fn.parent) {
      if (
         isFunctionLike(fn) &&
         fn.body !== undefined &&
         contains(fn.body, (n) => isCallNamed(n, HASHING_PRIMITIVES))
      ) {
         return true;
      }
   }
   return false;
}

function scan(): Record<keyof Sites, Record<string, number>> {
   const counts: Record<keyof Sites, Record<string, number>> = {
      hashCalls: {},
      encoders: {},
      framed: {},
      spellers: {},
   };
   for (const file of sources(SRC)) {
      const rel = path.relative(SRC, file).split(path.sep).join("/");
      if (rel === OWNER) continue;
      const sf = ts.createSourceFile(
         file,
         fs.readFileSync(file, "utf8"),
         ts.ScriptTarget.Latest,
         true,
         file.endsWith(".tsx") ? ts.ScriptKind.TSX : ts.ScriptKind.TS,
      );
      const sites = sitesIn(sf);
      for (const kind of Object.keys(counts) as (keyof Sites)[]) {
         if (sites[kind] > 0) counts[kind][rel] = sites[kind];
      }
   }
   return counts;
}

/**
 * How many files the lists name, and how many sites they allow, together.
 * Both only fall: a file listed anew lowers another.
 */
const LISTED_FILES = 21;
const LISTED_SITES = 29;

const RATCHETS: [keyof Sites, string, Record<string, Allowed>, string][] = [
   [
      "hashCalls",
      "HASH_CALLS",
      HASH_CALLS,
      "Hash with sha256Hex, sha256Bytes or sha256Stream (service/address/digest.ts).",
   ],
   [
      "encoders",
      "CANONICAL_ENCODERS",
      CANONICAL_ENCODERS,
      "Encode with canonicalJson (service/address/digest.ts).",
   ],
   [
      "framed",
      "OWN_FRAMING",
      OWN_FRAMING,
      "Hash a structured value as digest([scheme, ...parts]), or sha256Hex(canonicalJson(...)) for a preimage documented without a tag (service/address/digest.ts).",
   ],
   [
      "spellers",
      "LIVE_SPELLINGS",
      LIVE_SPELLINGS,
      "Spell a type a hash folds with addressSpelling (service/address/address_spelling.ts).",
   ],
];

describe("hash ratchet", () => {
   const counts = scan();

   for (const [kind, listName, allowed, fix] of RATCHETS) {
      it(`adds no ${kind} site outside digest.ts`, () => {
         const grew = Object.entries(counts[kind])
            .filter(([file, n]) => n > (allowed[file]?.count ?? 0))
            .map(
               ([file, n]) =>
                  `${file}: ${n} (allowed ${allowed[file]?.count ?? 0}). ${fix} ` +
                  `A deliberate exception is listed in ${listName} ` +
                  `(hash_ratchet.spec.ts) with its reason, and in docs/design/hashing.md.`,
            );
         expect(grew).toEqual([]);
      });

      it(`lowers a ${kind} count that dropped, so it cannot grow back`, () => {
         const shrank = Object.entries(allowed)
            .filter(([file, { count }]) => (counts[kind][file] ?? 0) < count)
            .map(
               ([file]) =>
                  `Lower its entry in ${listName} (hash_ratchet.spec.ts) ` +
                  `to ${counts[kind][file] ?? 0}, or delete it at 0: ${file}`,
            );
         expect(shrank).toEqual([]);
      });
   }

   it("lists no more files and sites than it did, and lowers the totals as they fall", () => {
      const lists = RATCHETS.map(([, , allowed]) => Object.values(allowed));
      expect({
         files: lists.flat().length,
         sites: lists.flat().reduce((sum, { count }) => sum + count, 0),
      }).toEqual({ files: LISTED_FILES, sites: LISTED_SITES });
   });

   it("names a reason for every exception", () => {
      for (const [, , allowed] of RATCHETS) {
         for (const { reason } of Object.values(allowed)) {
            expect(reason.length).toBeGreaterThan(10);
         }
      }
   });

   it("counts the shapes it names", () => {
      const sf = ts.createSourceFile(
         "x.ts",
         [
            // Hash calls: 14.
            'createHash("sha256");',
            'crypto.createHash("sha256");',
            'createHmac("sha256", k);',
            'crypto.subtle.digest("SHA-256", b);',
            "Bun.hash(x);",
            "new Bun.CryptoHasher('sha256');",
            "Bun.CryptoHasher.hash('sha256', x);",
            "new Bun.SHA256();",
            "crypto.hash('sha256', x);",
            'import { createHash as h, hash, randomUUID } from "node:crypto";',
            'h("sha256");',
            'hash("sha256", x);',
            "randomUUID();",
            'globalThis.crypto.subtle.digest("SHA-256", b);',
            'const { hash: oneShot } = require("node:crypto");',
            'oneShot("sha256", x);',
            "const s = crypto.subtle;",
            's.digest("SHA-256", b);',
            "globalThis.crypto.randomUUID();",
            '// createHash("sha256") in a comment',
            // Encoders: 4.
            "JSON.stringify(v, (k, x) => Object.fromEntries(Object.entries(x).sort()));",
            "function c(v) { return Object.keys(v).sort().map((k) => c(v[k])).join(); }",
            "function d(v) { return Object.keys(v).sort(); }",
            "function e(v) { return JSON.stringify(Object.keys(v).sort().map((k) => [k, v[k]])); }",
            "function sortKeys(k, x) { return Object.fromEntries(Object.entries(x).sort()); }",
            "JSON.stringify(v, sortKeys);",
            "function t(v) { return Object.keys(v).toSorted().map((k) => t(v[k])).join(); }",
            // Framed: 6 (sha256Stream is named, so .update counts).
            "sha256Hex(JSON.stringify(x));",
            "sha256Hex(`${a}\\0${b}`);",
            'sha256Hex(parts.join("\\0"));',
            'function f() { const t = a + "\\0" + b; return sha256Hex(t); }',
            "function u(p) { const t = JSON.stringify(p); return sha256Hex(p ? own(t) : t); }",
            'sha256Stream().update("\\0");',
            "sha256Hex(canonicalJson(x));",
            "sha256Hex(bytes);",
            // Spellers: 1.
            "function g(t) { return sha256Hex(canonicalJson(t.map((c) => spelledType(c)))); }",
            "function h(t) { return spelledType(t); }",
         ].join("\n"),
         ts.ScriptTarget.Latest,
         true,
      );
      expect(sitesIn(sf)).toEqual({
         hashCalls: 14,
         encoders: 4,
         framed: 6,
         spellers: 1,
      });
   });
});
