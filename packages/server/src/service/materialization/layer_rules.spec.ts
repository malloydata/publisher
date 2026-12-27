// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Materialization's mechanical checks beside the import-direction rows
 * (src/import_direction.spec.ts pins R5 to R11 and H5):
 *
 *  - H1 and H2, the documentation lint rules (eslint.config.mjs): they allow
 *    no exceptions.
 *  - H3: each layer's README lists exactly the modules in its directory.
 *  - H4: every export has a production use: a production module imports it,
 *    or production code in its own module uses it (a spec may then test it
 *    through the export), or it is a listed test seam.
 *  - The five ratchets: annotation payload reads (a tag parse, or a regular
 *    expression asking whether a note is on a materialization route) outside
 *    the declaration reader, in materialization and service/extracts, reads
 *    of the compiler's IR outside model/ir (in both again), clock reads in
 *    serve/ and domain/, a registered dialect spelled as a string literal
 *    or an object key (or a dialect compared to any literal), a connection
 *    type spelled the same way (in materialization and the connection
 *    modules the registry in service/connections/types/ absorbs), and a function over
 *    200 lines.
 *
 * Every list lives in materialization_allowlists.mjs, each entry tagged with
 * the step that removes it, and only shrinks: an entry whose violation is gone
 * fails here (delete it), and so does a violation no entry names (fix it).
 */

import { beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import * as ts from "typescript";
import * as lists from "../../../materialization_allowlists.mjs";
import { CONNECTION_DIALECTS } from "../connections/types";
import { CAPABILITIES } from "./domain/dialect";
import { LEGS, TABLE_KINDS, TIERS } from "./domain/vocabulary";

const SERVER_DIR = path.resolve(__dirname, "../../..");
const SRC_DIR = path.join(SERVER_DIR, "src");
const MZ_DIR = __dirname;
const LAYERS = ["domain", "text", "reads", "plan", "run", "serve"] as const;

/**
 * A step of the plan, as an entry's tag names it (`D2` to `D4`: the dialect
 * abstraction's collation readers, connection registry, and passthrough
 * builds), or `table`: a count frozen as part of the dialect table, which no
 * step removes and only a reviewed change grows.
 */
const STEP = /^(L|R|2[a-r]|2g\.[1-4]|5|D[2-4]|table)$/;

function walk(dir: string): string[] {
   return fs
      .readdirSync(dir, { recursive: true, encoding: "utf8" })
      .filter((f) => /\.tsx?$/.test(f) && !f.includes("node_modules"))
      .map((f) => path.join(dir, f));
}

const isSpec = (f: string) => /\.spec\.tsx?$/.test(f);
const srcRel = (f: string) =>
   path.relative(SRC_DIR, f).split(path.sep).join("/");
const mzFiles = () => walk(MZ_DIR).filter((f) => !isSpec(f));
/** The extracts' production modules, which share the annotation ratchet. */
const extractsFiles = () =>
   walk(path.join(SRC_DIR, "service/extracts")).filter((f) => !isSpec(f));

/** Compare a computed list with its seed, both ways. */
function expectExact(
   name: string,
   actual: Record<string, unknown>,
   listed: Record<string, unknown>,
): void {
   const unlisted = Object.keys(actual).filter((k) => !(k in listed));
   const stale = Object.keys(listed).filter((k) => !(k in actual));
   // Unlisted: a new violation. Fix it; do not extend the list.
   expect({ list: name, unlisted }).toEqual({ list: name, unlisted: [] });
   // Stale: the violation is gone. Delete the entry.
   expect({ list: name, stale }).toEqual({ list: name, stale: [] });
}

function stepOf(entry: unknown): string {
   return typeof entry === "string" ? entry : (entry as { step: string }).step;
}

// ---------------------------------------------------------------------------
// H1, H2: the lint rules' seed lists are exact.
// ---------------------------------------------------------------------------

type LintMessage = { ruleId: string | null; message: string };
type ESLintInstance = {
   lintFiles(
      patterns: string[],
   ): Promise<{ filePath: string; messages: LintMessage[] }[]>;
   lintText(
      code: string,
      options: { filePath: string },
   ): Promise<{ messages: LintMessage[] }[]>;
};
// eslint is CommonJS; require keeps tsc from asking for its declarations.
// eslint-disable-next-line @typescript-eslint/no-require-imports
const eslintApi = require("eslint") as {
   loadESLint(opts: {
      useFlatConfig: boolean;
      cwd: string;
   }): Promise<
      new (opts: { cwd: string; overrideConfig?: unknown }) => ESLintInstance
   >;
};

describe("H1 and H2: the documentation lint rules", () => {
   let found: { headers: Set<string>; history: Map<string, number> };
   let eslint: ESLintInstance;
   beforeAll(async () => {
      const ESLint = await eslintApi.loadESLint({
         useFlatConfig: true,
         cwd: SERVER_DIR,
      });
      // Lint with empty allowlists, so every offender reports.
      eslint = new ESLint({
         cwd: SERVER_DIR,
         overrideConfig: {
            files: ["src/service/materialization/**/*.ts"],
            ignores: ["src/**/*.spec.ts"],
            rules: {
               "publisher/module-header": ["error", { allow: {} }],
               "publisher/no-history-comments": ["error", { allow: {} }],
            },
         },
      });
      const results = await eslint.lintFiles([
         "src/service/materialization/**/*.ts",
      ]);
      // A glob that matched nothing, or matched only specs, would pass both
      // checks vacuously.
      expect(
         results.some(
            (r) =>
               !isSpec(r.filePath) &&
               srcRel(r.filePath).startsWith("service/materialization/"),
         ),
      ).toBe(true);
      found = { headers: new Set(), history: new Map() };
      for (const r of results) {
         for (const m of r.messages) {
            if (m.ruleId === "publisher/module-header") {
               found.headers.add(srcRel(r.filePath));
            }
            if (m.ruleId === "publisher/no-history-comments") {
               found.history.set(
                  srcRel(r.filePath),
                  Number(/has (\d+)/.exec(m.message)![1]),
               );
            }
         }
      }
   }, 120_000);

   it("H1 and H2 fire on a planted module", async () => {
      // A module with no header and a ticket, a step label and a date in a
      // line comment, linted as if it lived in the layer.
      const [planted] = await eslint.lintText(
         'import * as fs from "fs";\n// Fixed in #1234, step 2c, 2026-01-02.\nexport const x = fs;\n',
         {
            filePath: path.join(MZ_DIR, "plan", "__planted__.ts"),
         },
      );
      const rules = planted.messages.map((m) => m.ruleId);
      expect(rules).toContain("publisher/module-header");
      const history = planted.messages.find(
         (m) => m.ruleId === "publisher/no-history-comments",
      );
      expect(history?.message).toContain("has 3");
   });

   it("H2 fires on a plan or review label standing for a concept", async () => {
      // Each label counts once; a duration and the r4 directory do not.
      const [planted] = await eslint.lintText(
         "/** Header. */\n// As G3 keeps it (P10, known limitation 29, question 14, g-mixed, F-08, malloydata/malloy#3208); every `2d`, r4.\nexport const x = 1;\n",
         { filePath: path.join(MZ_DIR, "plan", "__planted__.ts") },
      );
      const history = planted.messages.find(
         (m) => m.ruleId === "publisher/no-history-comments",
      );
      expect(history?.message).toContain("has 7");
   });

   it("H2 fires on a numbered entry of a plan's list", async () => {
      // Each counts once: an option letter in both spellings, an evidence
      // number, a row pair, a plan rule, a case and a decision.
      const [planted] = await eslint.lintText(
         "/** Header. */\n// Per option A and option (b) (Evidence 8, rows 1 and 21, rule R12, cases 3 and 4, decision 2).\nexport const x = 1;\n",
         { filePath: path.join(MZ_DIR, "plan", "__planted__.ts") },
      );
      const history = planted.messages.find(
         (m) => m.ruleId === "publisher/no-history-comments",
      );
      expect(history?.message).toContain("has 7");
   });

   it("H2 fires on a design doc's numbered decision, divergence, fact, table or limitation", async () => {
      // Each counts once, a limitation split across a line break included.
      const [planted] = await eslint.lintText(
         "/** Header. */\n// Per docs/freshness.md, Decision 12 (divergence 5, contract fact 3, table 1, known\n// limitation 29).\nexport const x = 1;\n",
         { filePath: path.join(MZ_DIR, "plan", "__planted__.ts") },
      );
      const history = planted.messages.find(
         (m) => m.ruleId === "publisher/no-history-comments",
      );
      expect(history?.message).toContain("has 5");
   });

   it("H2 does not read a list's words without a number as a label", async () => {
      // The same words in ordinary prose, and a module's own numbered rule.
      const [clean] = await eslint.lintText(
         "/** Header. */\n// An option, the rows it reads, a rule of thumb, in any case a decision; Rule 6 of this module; a table, in fact; an optional A, 10 rows.\nexport const x = 1;\n",
         { filePath: path.join(MZ_DIR, "plan", "__planted__.ts") },
      );
      expect(
         clean.messages.filter(
            (m) => m.ruleId === "publisher/no-history-comments",
         ),
      ).toEqual([]);
   });

   it("H2 does not read an ordinary word as a plan label", async () => {
      // A percentile, a quarter, a cache level and a bare R2 bucket; the
      // ambiguous series count only cited in parentheses, as the plan does.
      const [clean] = await eslint.lintText(
         "/** Header. */\n// The P95 latency in Q1, an L2 cache, an R2 bucket.\nexport const x = 1;\n",
         { filePath: path.join(MZ_DIR, "plan", "__planted__.ts") },
      );
      expect(
         clean.messages.filter(
            (m) => m.ruleId === "publisher/no-history-comments",
         ),
      ).toEqual([]);
      const [cited] = await eslint.lintText(
         "/** Header. */\n// Refinement (R2), leak (L2), question (Q14).\nexport const x = 1;\n",
         { filePath: path.join(MZ_DIR, "plan", "__planted__.ts") },
      );
      expect(
         cited.messages.find(
            (m) => m.ruleId === "publisher/no-history-comments",
         )?.message,
      ).toContain("has 3");
   });

   it("H1: the modules with no header are exactly the seeded ones", () => {
      expectExact(
         "H1",
         Object.fromEntries([...found.headers].map((f) => [f, true])),
         lists.MATERIALIZATION_HEADER_ALLOWLIST,
      );
      for (const step of Object.values(lists.MATERIALIZATION_HEADER_ALLOWLIST))
         expect(step).toMatch(STEP);
   });

   it("H2: history in comments is exactly the seeded counts", () => {
      const allowed = lists.MATERIALIZATION_HISTORY_ALLOWLIST as Record<
         string,
         { count: number; step: string }
      >;
      expectExact("H2", Object.fromEntries(found.history), allowed);
      for (const [file, entry] of Object.entries(allowed)) {
         expect({ file, count: found.history.get(file) }).toEqual({
            file,
            count: entry.count,
         });
         expect(entry.step).toMatch(STEP);
      }
   });
});

// ---------------------------------------------------------------------------
// H3: each README's module table names exactly the modules in its directory.
// ---------------------------------------------------------------------------

/** The `.ts` files a README's tables name in their first column. */
function readmeModules(readme: string): Set<string> {
   const names = new Set<string>();
   for (const line of fs.readFileSync(readme, "utf8").split(/\r?\n/)) {
      const cell = /^\|\s*`([\w.]+\.ts)`\s*\|/.exec(line);
      if (cell) names.add(cell[1]);
   }
   return names;
}

describe("H3: the READMEs list every module", () => {
   for (const dir of ["", ...LAYERS]) {
      it(`${dir || "materialization"}/README.md names exactly the modules beside it`, () => {
         const at = path.join(MZ_DIR, dir);
         const modules = fs
            .readdirSync(at)
            .filter((f) => f.endsWith(".ts") && !isSpec(f))
            .sort();
         expect([...readmeModules(path.join(at, "README.md"))].sort()).toEqual(
            modules,
         );
      });
   }
});

// ---------------------------------------------------------------------------
// H4: every export has an importer outside its own file.
// ---------------------------------------------------------------------------

function parse(file: string): ts.SourceFile {
   return ts.createSourceFile(
      file,
      fs.readFileSync(file, "utf8"),
      ts.ScriptTarget.Latest,
      true,
   );
}

function resolveModule(from: string, spec: string): string | undefined {
   if (!spec.startsWith(".")) return undefined;
   const p = path.resolve(path.dirname(from), spec).replace(/\.(js|mjs)$/, "");
   for (const c of [`${p}.ts`, `${p}.tsx`, path.join(p, "index.ts"), p]) {
      if (fs.existsSync(c) && fs.statSync(c).isFile()) return c;
   }
   return undefined;
}

const hasExport = (n: ts.Node) =>
   ts.canHaveModifiers(n) &&
   (ts.getModifiers(n) ?? []).some(
      (m) => m.kind === ts.SyntaxKind.ExportKeyword,
   );

/** The names a file exports, by its own declarations and export lists. */
function exportedNames(sf: ts.SourceFile): string[] {
   const out: string[] = [];
   for (const st of sf.statements) {
      if (ts.isExportDeclaration(st)) {
         if (st.exportClause && ts.isNamedExports(st.exportClause)) {
            for (const e of st.exportClause.elements) out.push(e.name.text);
         }
         continue;
      }
      if (!hasExport(st)) continue;
      if (ts.isVariableStatement(st)) {
         for (const d of st.declarationList.declarations) {
            if (ts.isIdentifier(d.name)) out.push(d.name.text);
         }
      } else if (
         (ts.isFunctionDeclaration(st) ||
            ts.isClassDeclaration(st) ||
            ts.isInterfaceDeclaration(st) ||
            ts.isTypeAliasDeclaration(st) ||
            ts.isEnumDeclaration(st)) &&
         st.name
      ) {
         out.push(st.name.text);
      }
   }
   return out;
}

/** file → the names other files import from it ("*" for all of them). */
function importedNames(files: string[]): Map<string, Set<string>> {
   const used = new Map<string, Set<string>>();
   const mark = (target: string | undefined, name: string) => {
      if (!target) return;
      let s = used.get(target);
      if (!s) used.set(target, (s = new Set()));
      s.add(name);
   };
   for (const file of files) {
      const sf = parse(file);
      // A namespace import marks what the file reads off it (`ns.member`),
      // or everything when the namespace is used whole.
      const namespaces = new Map<string, string | undefined>();
      const visit = (n: ts.Node): void => {
         if (
            (ts.isImportDeclaration(n) || ts.isExportDeclaration(n)) &&
            n.moduleSpecifier &&
            ts.isStringLiteral(n.moduleSpecifier)
         ) {
            const target = resolveModule(file, n.moduleSpecifier.text);
            if (ts.isImportDeclaration(n)) {
               const clause = n.importClause;
               if (clause?.name) mark(target, "default");
               const b = clause?.namedBindings;
               if (b && ts.isNamespaceImport(b)) {
                  namespaces.set(b.name.text, target);
               }
               if (b && ts.isNamedImports(b)) {
                  for (const e of b.elements)
                     mark(target, (e.propertyName ?? e.name).text);
               }
            } else if (n.exportClause && ts.isNamedExports(n.exportClause)) {
               for (const e of n.exportClause.elements)
                  mark(target, (e.propertyName ?? e.name).text);
            } else {
               mark(target, "*");
            }
         }
         if (
            ts.isCallExpression(n) &&
            n.expression.kind === ts.SyntaxKind.ImportKeyword &&
            n.arguments[0] &&
            ts.isStringLiteral(n.arguments[0])
         ) {
            mark(resolveModule(file, n.arguments[0].text), "*");
         }
         if (
            ts.isImportTypeNode(n) &&
            ts.isLiteralTypeNode(n.argument) &&
            ts.isStringLiteral(n.argument.literal)
         ) {
            const target = resolveModule(file, n.argument.literal.text);
            mark(
               target,
               n.qualifier && ts.isIdentifier(n.qualifier)
                  ? n.qualifier.text
                  : "*",
            );
         }
         ts.forEachChild(n, visit);
      };
      visit(sf);
      if (namespaces.size === 0) continue;
      const readNamespace = (n: ts.Node): void => {
         if (
            ts.isIdentifier(n) &&
            namespaces.has(n.text) &&
            !ts.isNamespaceImport(n.parent)
         ) {
            const target = namespaces.get(n.text);
            if (
               ts.isPropertyAccessExpression(n.parent) &&
               n.parent.expression === n
            ) {
               mark(target, n.parent.name.text);
            } else if (ts.isQualifiedName(n.parent) && n.parent.left === n) {
               mark(target, n.parent.right.text);
            } else {
               mark(target, "*");
            }
         }
         ts.forEachChild(n, readNamespace);
      };
      readNamespace(sf);
   }
   return used;
}

/**
 * Whether code in `sf` outside the declaration of `name` refers to it. Not a
 * reference: a declaration's own name, an export clause, a property name
 * (`x.name`, `{ name: … }`), or a use inside the declaration itself (a
 * recursive call, an overload). A local that shadows the name still counts:
 * the check reads names, not symbols.
 */
function usedInOwnFile(sf: ts.SourceFile, name: string): boolean {
   const declarations = sf.statements.filter(
      (st) =>
         hasExport(st) &&
         (ts.isVariableStatement(st)
            ? st.declarationList.declarations.some(
                 (d) => ts.isIdentifier(d.name) && d.name.text === name,
              )
            : (ts.isFunctionDeclaration(st) ||
                 ts.isClassDeclaration(st) ||
                 ts.isInterfaceDeclaration(st) ||
                 ts.isTypeAliasDeclaration(st) ||
                 ts.isEnumDeclaration(st)) &&
              st.name?.text === name),
   );
   const notAReference = (n: ts.Identifier): boolean => {
      const p = n.parent;
      return (
         ts.isExportSpecifier(p) ||
         (ts.isPropertyAccessExpression(p) && p.name === n) ||
         (ts.isQualifiedName(p) && p.right === n) ||
         ((ts.isPropertyAssignment(p) ||
            ts.isPropertySignature(p) ||
            ts.isPropertyDeclaration(p) ||
            ts.isMethodDeclaration(p) ||
            ts.isMethodSignature(p)) &&
            p.name === n)
      );
   };
   let found = false;
   const visit = (n: ts.Node): void => {
      if (found || declarations.includes(n as ts.Statement)) return;
      if (ts.isIdentifier(n) && n.text === name && !notAReference(n)) {
         found = true;
         return;
      }
      ts.forEachChild(n, visit);
   };
   visit(sf);
   return found;
}

// H4 counts PRODUCTION uses only: a spec, a test helper and a script are not
// importers. An export only specs import passes when production code in its
// own module uses it (a real function, unit-tested through its export) or
// when it is a listed test seam (MATERIALIZATION_TEST_SEAMS: a hook that
// exists only for specs). What fails is production code kept alive only by
// its specs. When the rule moved to production importers, 246 exports had no
// production importer (not the ~45 the architecture audit estimated): 223
// were used in their own module and stayed, as unit seams, and 23 had no
// production use at all; those were deleted, moved to test_helpers/ as spec
// data, or listed as seams.
describe("H4: every export has a production use", () => {
   const production = () =>
      walk(SRC_DIR).filter(
         (f) => !isSpec(f) && !srcRel(f).startsWith("test_helpers/"),
      );

   it("names exactly the seeded exports with no production use", () => {
      const used = importedNames(production());
      const seams = lists.MATERIALIZATION_TEST_SEAMS as Record<string, string>;
      const actual: Record<string, true> = {};
      for (const file of mzFiles()) {
         // The module's door re-exports for callers outside it.
         if (srcRel(file) === "service/materialization/index.ts") continue;
         const names = used.get(file) ?? new Set<string>();
         if (names.has("*")) continue;
         const sf = parse(file);
         for (const name of exportedNames(sf)) {
            const key = `${srcRel(file)}#${name}`;
            if (names.has(name) || key in seams) continue;
            if (!usedInOwnFile(sf, name)) actual[key] = true;
         }
      }
      const listed = lists.MATERIALIZATION_UNIMPORTED_EXPORTS as Record<
         string,
         string
      >;
      expectExact("H4", actual, listed);
      for (const step of Object.values(listed)) expect(step).toMatch(STEP);
   });

   it("lists as test seams only exports that test code imports and production does not", () => {
      const prod = importedNames(production());
      // Test code: specs, test helpers and the component suites.
      const tests = importedNames([
         ...walk(SRC_DIR).filter(
            (f) => isSpec(f) || srcRel(f).startsWith("test_helpers/"),
         ),
         ...walk(path.join(SERVER_DIR, "tests")),
      ]);
      const stale: string[] = [];
      for (const key of Object.keys(
         lists.MATERIALIZATION_TEST_SEAMS as Record<string, string>,
      )) {
         const [rel, name] = key.split("#");
         const file = path.join(SRC_DIR, rel);
         const exported =
            fs.existsSync(file) && exportedNames(parse(file)).includes(name);
         if (
            !exported ||
            prod.get(file)?.has(name) ||
            // A dynamic `import()` reads the whole module ("*").
            !(tests.get(file)?.has(name) || tests.get(file)?.has("*"))
         ) {
            stale.push(key);
         }
      }
      expect(stale).toEqual([]);
   });
});

// ---------------------------------------------------------------------------
// The five ratchets.
// ---------------------------------------------------------------------------

/**
 * Non-comment code of a file, line by line, with string contents kept. The
 * comments are read off the parsed file, each token's leading and trailing
 * trivia, so a template literal or a regular expression cannot put a lone
 * scanner out of step and leave a comment in, or blank code.
 */
function codeLines(file: string): string[] {
   const text = fs.readFileSync(file, "utf8");
   const sf = ts.createSourceFile(file, text, ts.ScriptTarget.Latest, true);
   // Blank every comment, keeping line breaks so line numbers hold.
   const chars = text.split("");
   const blank = (ranges: ts.CommentRange[] | undefined) => {
      for (const r of ranges ?? []) {
         for (let i = r.pos; i < r.end; i++) {
            if (chars[i] !== "\n") chars[i] = " ";
         }
      }
   };
   const visit = (n: ts.Node): void => {
      blank(ts.getLeadingCommentRanges(text, n.getFullStart()));
      blank(ts.getTrailingCommentRanges(text, n.getEnd()));
      for (const c of n.getChildren(sf)) visit(c);
   };
   visit(sf);
   return chars.join("").split("\n");
}

/**
 * The annotation reads in one file's `code`: each tag parse, and each
 * regular expression that asks whether a note is on a materialization route,
 * any spelling of `#@` (`/^#@\s*persist\b/`, `/#@ persist/`, `/#@[ \t]/`)
 * or a bracketed route (`/#\(extract\)/`), whether a literal or built by
 * `new RegExp(...)` or `RegExp(...)` from a string, rather than asking
 * declaresRoute or sigilLineOpens.
 */
function annotationReads(code: string, file: string): number {
   const sf = ts.createSourceFile(file, code, ts.ScriptTarget.Latest, true);
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (
         node.kind === ts.SyntaxKind.RegularExpressionLiteral &&
         /#@|\\\((?:extract|materialize|rollup|preaggregate)\\\)/.test(
            node.getText(sf),
         )
      ) {
         n++;
      }
      const built =
         (ts.isNewExpression(node) || ts.isCallExpression(node)) &&
         ts.isIdentifier(node.expression) &&
         node.expression.text === "RegExp"
            ? node.arguments?.[0]
            : undefined;
      if (
         built &&
         (ts.isStringLiteral(built) ||
            ts.isNoSubstitutionTemplateLiteral(built) ||
            ts.isTemplateExpression(built)) &&
         /#@|#\\*\(/.test(built.getText(sf))
      ) {
         n++;
      }
      const callee = ts.isCallExpression(node) ? node.expression : undefined;
      const name =
         callee && ts.isIdentifier(callee)
            ? callee.text
            : callee && ts.isPropertyAccessExpression(callee)
              ? callee.name.text
              : undefined;
      if (name !== undefined && TAG_PARSES.has(name)) {
         n++;
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

/**
 * The fields of a compiled query or source read by destructuring
 * (`const { structRef, pipeline } = query`): each `pipeline` or `structRef`
 * a binding pattern names, which a `.pipeline` text match does not see.
 */
function destructuredIRWalks(code: string, file: string): number {
   const sf = ts.createSourceFile(file, code, ts.ScriptTarget.Latest, true);
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (ts.isBindingElement(node) && ts.isObjectBindingPattern(node.parent)) {
         const key = node.propertyName ?? node.name;
         if (
            ts.isIdentifier(key) &&
            (key.text === "pipeline" || key.text === "structRef")
         ) {
            n++;
         }
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

/** The tag parsers only the declaration reader calls. */
const TAG_PARSES = new Set([
   "parseRouteTag",
   "routeHasKey",
   "parseMotly",
   "motlyTag",
   "tagText",
   "tagNumeric",
]);

/** How many times `pattern` matches in `lines`. */
function matchesIn(lines: string[], pattern: RegExp): number {
   let n = 0;
   for (const line of lines) {
      n += (line.match(new RegExp(pattern.source, "g")) ?? []).length;
   }
   return n;
}

/**
 * file → how many matches of `pattern` its code holds read as one text, so
 * an expression broken over lines still counts.
 */
function countTextMatches(
   files: string[],
   pattern: RegExp,
): Record<string, number> {
   const out: Record<string, number> = {};
   for (const file of files) {
      const text = codeLines(file).join("\n");
      const n = (text.match(new RegExp(pattern.source, "g")) ?? []).length;
      if (n > 0) out[srcRel(file)] = n;
   }
   return out;
}

/** file → how many code lines match `pattern`, over `files`. */
function countMatches(
   files: string[],
   pattern: RegExp,
): Record<string, number> {
   const out: Record<string, number> = {};
   for (const file of files) {
      const n = matchesIn(codeLines(file), pattern);
      if (n > 0) out[srcRel(file)] = n;
   }
   return out;
}

/** Malloy's registered dialects, the dialect table's rows, as alternatives. */
const REGISTERED = Object.keys(CAPABILITIES).join("|");

/** A JavaScript type test (`typeof dialect !== "string"`), not a dialect. */
const TYPE_TEST =
   /typeof\s+[\w.]+\s*[!=]==?\s*["'`](string|undefined|object|number|boolean|function|symbol|bigint)["'`]/g;

/**
 * A dialect-named value compared to a string literal that is not a registered
 * dialect (one that is, is counted as a literal), either way round.
 */
const DIALECT_COMPARISON = new RegExp(
   `\\b\\w*[dD]ialect\\w*\\s*[!=]==?\\s*["'\`](?!(?:${REGISTERED})["'\`])[a-z_]+["'\`]` +
      `|["'\`](?!(?:${REGISTERED})["'\`])[a-z_]+["'\`]\\s*[!=]==?\\s*[\\w.]*[dD]ialect\\w*\\b`,
);

/**
 * A string literal exactly a registered dialect, quoted any way, whatever
 * surrounds it: a comparison on any name, a `case` label, an element of an
 * array or a set on any line, a type, an argument.
 */
const DIALECT_LITERAL = new RegExp(`["'\`](${REGISTERED})["'\`]`);

/** A registered dialect as a bare object key (`{ postgres: 50 }`). */
const DIALECT_KEY = new RegExp(`(?<![\\w$."'\`])(${REGISTERED})\\s*:(?!:)`);

/**
 * How many dialect literals `lines` hold, once type tests are taken out: every
 * string literal that is exactly a registered dialect, every bare object key
 * that is one, and every comparison of a dialect-named value to another
 * literal.
 */
function dialectLiterals(lines: string[]): number {
   const code = lines.map((l) => l.replace(TYPE_TEST, ""));
   return (
      matchesIn(code, DIALECT_COMPARISON) +
      matchesIn(code, DIALECT_LITERAL) +
      matchesIn(code, DIALECT_KEY)
   );
}

/** Every configured connection type, the registry's keys, as alternatives. */
const CONNECTION_TYPES = Object.keys(CONNECTION_DIALECTS).join("|");

/** A string literal exactly a connection type, quoted any way. */
const CONNECTION_TYPE_LITERAL = new RegExp(`["'\`](${CONNECTION_TYPES})["'\`]`);

/** A connection type as a bare object key (`{ ducklake: ... }`). */
const CONNECTION_TYPE_KEY = new RegExp(
   `(?<![\\w$."'\`-])(${CONNECTION_TYPES})\\s*:(?!:)`,
);

/**
 * How many connection-type literals `lines` hold: every string literal that
 * is exactly a configured connection type (a `case` label, an element, a
 * comparison, a type) and every bare object key that is one. Counted apart
 * from the dialect literals, since `duckdb`, `motherduck` and `ducklake` share
 * one dialect and the branches keyed on them are keyed on the type.
 */
function connectionTypeLiterals(lines: string[]): number {
   return (
      matchesIn(lines, CONNECTION_TYPE_LITERAL) +
      matchesIn(lines, CONNECTION_TYPE_KEY)
   );
}

/**
 * The connection modules whose branches on a connection type move into the
 * registry (service/connections/types/), counted beside materialization's own files.
 */
const CONNECTION_MODULES = [
   "service/connections/connection.ts",
   "service/connections/connection_config.ts",
   "usecases/connections.ts",
   "service/connections/db_utils.ts",
   "service/connections/destination_overlap.ts",
   "service/core/quoting.ts",
   "controller/connection.controller.ts",
];

/**
 * Files that left materialization for the module that uses them, still
 * counted by the ratchets that held them there: the query pipeline's live
 * rounding and float4 text, and the admin API's table load.
 */
const LEFT_MATERIALIZATION = [
   "service/query/live_big_integers.ts",
   "service/query/live_float4.ts",
   "service/admin/storage_table_load.ts",
   "service/admin/storage_table_sql.ts",
].map((f) => path.join(SRC_DIR, f));

/** A dialect's own SQL text: its port row, outside the literal counts. */
const DIALECT_PORT = /^service\/materialization\/run\/sql\//;

function expectCounts(
   name: string,
   actual: Record<string, number>,
   listed: Record<string, { count: number; step: string }>,
): void {
   expectExact(name, actual, listed);
   for (const [file, entry] of Object.entries(listed)) {
      expect({ list: name, file, count: actual[file] }).toEqual({
         list: name,
         file,
         count: entry.count,
      });
      expect(entry.step).toMatch(STEP);
   }
}

describe("the ratchets", () => {
   it("annotation payloads are read only by the declaration reader", () => {
      const files = [...mzFiles(), ...extractsFiles()].filter(
         (f) => srcRel(f) !== "service/materialization/plan/declaration.ts",
      );
      const actual: Record<string, number> = {};
      for (const file of files) {
         const n = annotationReads(fs.readFileSync(file, "utf8"), file);
         if (n > 0) actual[srcRel(file)] = n;
      }
      expectCounts("annotation reads", actual, lists.RATCHET_ANNOTATION_READS);
   });

   it("counts a route regex however its sigil is written", () => {
      const reads = (code: string) => annotationReads(code, "fixture.ts");
      for (const code of [
         "const A = /^#@\\s*persist\\b/;",
         "const A = /^#@ persist\\b/;",
         "const A = /^#@[ \\t]*persist/;",
         "const A = /^#@persist/;",
         "const A = /#\\(extract\\)/;",
         "const A = tagText(note);",
         "const A = tag.tagText(note);",
         'const A = new RegExp("^#@\\\\s*persist\\\\b");',
         'const A = RegExp("^#@\\\\s*persist");',
         "const A = new RegExp(`#\\\\(${route}\\\\)`);",
         'const A = new RegExp("#\\\\(extract\\\\)", "m");',
      ]) {
         expect({ code, reads: reads(code) }).toEqual({ code, reads: 1 });
      }
      for (const code of [
         // A message, a comment and a regex over something else.
         'const M = "write #@ persist on the source";',
         "// a #@ persist line\nconst A = /^\\s*x/;",
         'const A = new RegExp("^\\\\s*x");',
      ]) {
         expect({ code, reads: reads(code) }).toEqual({ code, reads: 0 });
      }
   });

   it("Malloy runtimes are made only by the Compiler port", () => {
      const port = new Set([
         "service/materialization/text/generated_files.ts",
         "service/materialization/text/package_files.ts",
      ]);
      const files = mzFiles().filter((f) => !port.has(srcRel(f)));
      expect(
         countMatches(files, /\bcreateModelRuntime\(|\bnew Runtime\(/),
      ).toEqual({});
   });

   it("the compiler's IR is read only under model/ir", () => {
      expectCounts(
         "IR reads",
         countMatches(
            [...mzFiles(), ...extractsFiles()],
            /\._(modelDef|query|sourceDef|explore)\b/,
         ),
         lists.RATCHET_IR_READS,
      );
   });

   it("the compiled IR is walked only under model/ir and reads/", () => {
      // reads/ is the layer that walks what an expression reads; every other
      // walk over a compiled query or source belongs in model/ir.
      const files = [
         ...mzFiles(),
         ...extractsFiles(),
         ...LEFT_MATERIALIZATION,
      ].filter((f) => !/^service\/materialization\/reads\//.test(srcRel(f)));
      const actual = countMatches(files, /\.(pipeline|structRef)\b/);
      for (const file of files) {
         const n = destructuredIRWalks(fs.readFileSync(file, "utf8"), file);
         if (n > 0) actual[srcRel(file)] = (actual[srcRel(file)] ?? 0) + n;
      }
      expectCounts("IR walks", actual, lists.RATCHET_IR_WALKS);
   });

   it("counts a compiled walk however its fields are read", () => {
      const walks = (code: string) =>
         destructuredIRWalks(code, "fixture.ts") +
         (code.match(/\.(pipeline|structRef)\b/g) ?? []).length;
      for (const [code, n] of [
         ["const p = q.pipeline;", 1],
         ["const { pipeline } = q;", 1],
         ["const { structRef, pipeline } = query as Q;", 2],
         ["const { pipeline: stages } = q;", 1],
         ["function f({ structRef }: Q) {}", 1],
         ["const { fields, name } = q;", 0],
      ] as const) {
         expect({ code, walks: walks(code) }).toEqual({ code, walks: n });
      }
   });

   it("serve/ and domain/ read no clock", () => {
      const files = mzFiles().filter((f) =>
         /^service\/materialization\/(serve|domain)\//.test(srcRel(f)),
      );
      expectCounts(
         "clock reads",
         countMatches(
            files,
            /\bDate\.now\(\)|\bnew Date\(\)|\bperformance\.now\(\)/,
         ),
         lists.RATCHET_CLOCK_READS,
      );
   });

   it("a dialect literal is counted wherever it is", () => {
      const actual: Record<string, number> = {};
      const files = [...mzFiles(), ...LEFT_MATERIALIZATION].filter(
         (f) => !DIALECT_PORT.test(srcRel(f)),
      );
      for (const file of files) {
         const n = dialectLiterals(codeLines(file));
         if (n > 0) actual[srcRel(file)] = n;
      }
      expectCounts("dialect literals", actual, lists.RATCHET_DIALECT_LITERALS);
   });

   it("a connection-type literal is counted wherever it is", () => {
      const actual: Record<string, number> = {};
      const files = [
         ...mzFiles(),
         ...LEFT_MATERIALIZATION,
         ...CONNECTION_MODULES.map((f) => path.join(SRC_DIR, f)),
      ].filter((f) => !DIALECT_PORT.test(srcRel(f)));
      for (const file of files) {
         const n = connectionTypeLiterals(codeLines(file));
         if (n > 0) actual[srcRel(file)] = n;
      }
      expectCounts(
         "connection-type literals",
         actual,
         lists.RATCHET_CONNECTION_TYPE_LITERALS,
      );
   });

   it("the connection-type count reads literals and keys, not longer words", () => {
      expect(connectionTypeLiterals([`case "ducklake":`])).toBe(1);
      expect(connectionTypeLiterals([`type === 'motherduck'`])).toBe(1);
      expect(connectionTypeLiterals([`["bigquery", "postgres"]`])).toBe(2);
      expect(connectionTypeLiterals([`{ bigquery: 1, ducklake: 2 }`])).toBe(2);
      expect(connectionTypeLiterals([`a.bigquery: 1`, `"bigquery_x"`])).toBe(0);
      expect(connectionTypeLiterals([`"malloy-publisher:table"`])).toBe(0);
      // A dialect name that is no connection type is not counted here.
      expect(connectionTypeLiterals([`"standardsql"`, `"presto"`])).toBe(0);
   });

   it("the dialect-literal count reads a type test as no dialect", () => {
      // A type test goes; a dialect after `typeof` does not.
      expect(dialectLiterals([`typeof dialect === "postgres"`])).toBe(1);
      expect(dialectLiterals([`typeof dialect !== "string"`])).toBe(0);
      expect(dialectLiterals([`typeof d.dialect !== "string"`])).toBe(0);
      expect(dialectLiterals([`typeof args.dialect === "undefined"`])).toBe(0);
      // A comparison either way round, a case label and a bracketed literal.
      expect(dialectLiterals([`if (dialect === "mysql") {`])).toBe(1);
      expect(dialectLiterals([`"mysql" !== args.dialectName`])).toBe(1);
      expect(dialectLiterals([`case "snowflake":`])).toBe(1);
      expect(dialectLiterals([`new Set(["sqlserver"])`])).toBe(1);
      // A literal counts wherever it is: a multi-line set, a later element,
      // a comparison on a name that does not say dialect.
      expect(dialectLiterals([`new Set([`, `   "postgres",`, `])`])).toBe(1);
      expect(dialectLiterals([`["bigquery", "postgres"]`])).toBe(1);
      expect(dialectLiterals([`d === 'postgres'`, "x(`trino`)"])).toBe(2);
      // A bare object key counts; a property read or a longer word does not.
      expect(dialectLiterals([`{ postgres: 50, mysql: 1 }`])).toBe(2);
      expect(dialectLiterals([`a.postgres: 1`, `"postgres_x"`])).toBe(0);
      // Only a registered dialect counts as a literal.
      expect(dialectLiterals([`case "bigquery":`])).toBe(0);
      expect(dialectLiterals([`if (dialect === "bigquery") {`])).toBe(1);
   });

   it("no function is over 200 lines", () => {
      const scope = [
         ...mzFiles(),
         path.join(SRC_DIR, "service/package/model.ts"),
         path.join(SRC_DIR, "service/query/query_serving.ts"),
      ];
      const actual: Record<string, number> = {};
      for (const file of scope) {
         const sf = parse(file);
         const lineOf = (pos: number) =>
            sf.getLineAndCharacterOfPosition(pos).line;
         const visit = (n: ts.Node, owner?: string): void => {
            let name: string | undefined;
            if (
               (ts.isFunctionDeclaration(n) ||
                  ts.isMethodDeclaration(n) ||
                  ts.isGetAccessorDeclaration(n)) &&
               n.name
            ) {
               name = n.name.getText(sf);
            } else if (ts.isConstructorDeclaration(n)) {
               name = "constructor";
            } else if (
               (ts.isArrowFunction(n) || ts.isFunctionExpression(n)) &&
               (ts.isVariableDeclaration(n.parent) ||
                  ts.isPropertyAssignment(n.parent) ||
                  ts.isPropertyDeclaration(n.parent)) &&
               n.parent.name
            ) {
               name = n.parent.name.getText(sf);
            }
            if (name && (n as ts.FunctionLikeDeclaration).body) {
               const lines = lineOf(n.getEnd()) - lineOf(n.getStart(sf)) + 1;
               const key = `${srcRel(file)}#${owner ? `${owner}.` : ""}${name}`;
               if (lines > 200) actual[key] = lines;
            }
            const nextOwner =
               ts.isClassDeclaration(n) && n.name ? n.name.text : owner;
            ts.forEachChild(n, (c) => visit(c, nextOwner));
         };
         visit(sf);
      }
      const listed = lists.RATCHET_LONG_FUNCTIONS as Record<string, string>;
      expectExact("long functions", actual, listed);
      for (const step of Object.values(listed))
         expect(stepOf(step)).toMatch(STEP);
   });
});

// ---------------------------------------------------------------------------
// The domain model's ratchets: one switch read, one tier decision, one table
// identity, one admission, one vocabulary, a serve layer that runs no SQL,
// and the names the plan deleted staying deleted.
// ---------------------------------------------------------------------------

/** Every non-spec module of the server, test helpers aside. */
const serverFiles = () =>
   walk(SRC_DIR).filter(
      (f) => !isSpec(f) && !srcRel(f).startsWith("test_helpers/"),
   );

/** The query pipeline's shells, which the domain-model rules also cover. */
const SHELLS = [
   "service/package/model.ts",
   "service/environment/environment.ts",
   "service/query/query_serving.ts",
];

/** A switch read: the settings the domain model's `Switches` hold. */
const SWITCH_READ =
   /\b(getPersistStorageMode|gateSwitches|getMaterializeEnabled|getPersistAddressIncludesDestination)\(/;

/**
 * A tier decided in place: a `? "storage" : "database"` ternary (either
 * way round, over line breaks), or a destination tested beside the storage
 * mode (not beside any other mode, such as a run's).
 */
const TIER_DECISION =
   /\?\s*["'`](storage|database)["'`]\s*:\s*["'`](database|storage)["'`]|\bdestination\w*\s*&&[^;\n]*(\bgetPersistStorageMode\(|\b\w*[sS]torageMode\b)/;

/**
 * A table name compared outside the identity module: case-folded, its quotes
 * stripped by a regex, or joined into a key with NUL or a colon.
 */
const TABLE_IDENTITY = new RegExp(
   [
      String.raw`\b\w*(?:[tT]able|tablePath)\w*\??\.to(?:Locale)?(?:Lower|Upper)Case\(`,
      String.raw`\b\w*(?:[tT]able|tablePath)\w*\??\.replace\(\s*\/[^/\n]*["'\x60][^/\n]*\/g?\s*,\s*(?:""|''|\x60\x60)\s*\)`,
      String.raw`\$\{[^}]*[tT]able\w*[^}]*\}(?:\\u0000|:)\$\{`,
      String.raw`(?:\\u0000|:)\$\{[^}]*[tT]able\w*[^}]*\}`,
   ].join("|"),
);

/** A regex literal over a stored column's type name. */
const STORED_TYPE_PATTERN =
   /\/(?:[^/\n\\]|\\.)*\b(DOUBLE|FLOAT|INT128|HUGEINT|TIMESTAMPTZ|VARCHAR)\b(?:[^/\n\\]|\\.)*\/[gimsuy]*/;

/** SQL or a connection reached from serve/, in any of the runner's forms. */
const SERVE_IO = /\.run(?:Raw)?SQL\w*\(|\blookupConnection\(/;

/** The words of domain/vocabulary.ts: a kind, a tier or a leg. */
const VOCABULARY = new Set<string>([...TABLE_KINDS, ...TIERS, ...LEGS]);

/**
 * How many unions and `as const` lists `sf` declares of vocabulary words
 * alone (two or more): a kind, tier or leg set written out again rather than
 * derived from domain/vocabulary.ts (`Extract<Tier, …>`, an index type).
 */
function vocabularyRestatements(sf: ts.SourceFile): number {
   const words = (items: readonly ts.Node[]): string[] | undefined => {
      const out: string[] = [];
      for (const item of items) {
         const lit = ts.isLiteralTypeNode(item) ? item.literal : item;
         if (!ts.isStringLiteral(lit)) return undefined;
         out.push(lit.text);
      }
      return out;
   };
   const restates = (w: string[] | undefined) =>
      w !== undefined && w.length >= 2 && w.every((x) => VOCABULARY.has(x));
   let n = 0;
   const visit = (node: ts.Node): void => {
      if (ts.isUnionTypeNode(node) && restates(words(node.types))) n++;
      if (
         ts.isAsExpression(node) &&
         node.type.getText(sf) === "const" &&
         ts.isArrayLiteralExpression(node.expression) &&
         restates(words(node.expression.elements))
      ) {
         n++;
      }
      ts.forEachChild(node, visit);
   };
   visit(sf);
   return n;
}

/** The non-spec files among `files` that reach the frozen gate-policy rows. */
function frozenRowsImporters(files: string[]): string[] {
   const target = /gate_policy_frozen_rows["'`]/;
   return files
      .filter((f) => {
         const sf = parse(f);
         let reached = false;
         const visit = (n: ts.Node): void => {
            const spec =
               (ts.isImportDeclaration(n) || ts.isExportDeclaration(n)) &&
               n.moduleSpecifier
                  ? n.moduleSpecifier
                  : ts.isCallExpression(n) &&
                      n.expression.kind === ts.SyntaxKind.ImportKeyword
                    ? n.arguments[0]
                    : undefined;
            if (spec && target.test(spec.getText(sf))) reached = true;
            ts.forEachChild(n, visit);
         };
         visit(sf);
         return reached;
      })
      .map(srcRel);
}

describe("the domain model's ratchets", () => {
   it("the switches are read only by config.ts, the facade and the query pipeline", () => {
      // The rule is materialization's: its modules and the shells beside
      // them. Elsewhere in the server a switch is read where it is used.
      const free = new Set([
         "service/materialization/package_materialization.ts",
         "service/package/model.ts",
         "service/query/query_serving.ts",
      ]);
      expectCounts(
         "switch reads",
         countMatches(
            [...mzFiles(), ...SHELLS.map((f) => path.join(SRC_DIR, f))].filter(
               (f) => !free.has(srcRel(f)),
            ),
            SWITCH_READ,
         ),
         lists.RATCHET_SWITCH_READS,
      );
   });

   it("no code chooses between tiers", () => {
      const files = [...mzFiles(), ...SHELLS.map((f) => path.join(SRC_DIR, f))];
      expectCounts(
         "tier decisions",
         countTextMatches(files, TIER_DECISION),
         lists.RATCHET_TIER_DECISIONS,
      );
   });

   it("a table name is compared only by domain/physical_table.ts", () => {
      const identity = new Set([
         "service/materialization/domain/physical_table.ts",
         "service/materialization/domain/table_name.ts",
      ]);
      expectCounts(
         "table identity",
         countMatches(
            mzFiles().filter((f) => !identity.has(srcRel(f))),
            TABLE_IDENTITY,
         ),
         lists.RATCHET_TABLE_IDENTITY,
      );
   });

   it("a stored type is classed only by stored_column_types.ts", () => {
      const files = [
         ...mzFiles(),
         path.join(SRC_DIR, "service/query/query_serving.ts"),
      ].filter(
         (f) => srcRel(f) !== "service/materialization/stored_column_types.ts",
      );
      expectCounts(
         "stored-type patterns",
         countMatches(files, STORED_TYPE_PATTERN),
         lists.RATCHET_STORED_TYPE_PATTERNS,
      );
   });

   it("serve/ runs no SQL and reaches no connection", () => {
      expectCounts(
         "serve io",
         countMatches(
            mzFiles().filter((f) =>
               srcRel(f).startsWith("service/materialization/serve/"),
            ),
            SERVE_IO,
         ),
         lists.RATCHET_SERVE_IO,
      );
   });

   it("the gate policy is read only by admission, and admitRead only by its shell", () => {
      // name -> the one module that may import it.
      const owners: Record<string, string> = {
         answerKeepsGates: "service/materialization/domain/admission.ts",
         legMayPassGate: "service/materialization/domain/admission.ts",
         tableKeepsGates: "service/materialization/domain/admission.ts",
         gateColumnsExact: "service/materialization/domain/admission.ts",
         admitRead: "service/materialization/serve/read_admission.ts",
      };
      const actual: Record<string, true> = {};
      // The modules that define them; a namespace import, a re-export or a
      // dynamic import of one reaches them as surely as a named import.
      const homes = /\/domain\/(gate_policy|admission)["'`]$/;
      for (const file of serverFiles()) {
         const sf = parse(file);
         const rel = srcRel(file);
         const reach = (name: string) => {
            if (name in owners && owners[name] !== rel) {
               actual[`${rel}#${name}`] = true;
            }
         };
         for (const st of sf.statements) {
            if (ts.isImportDeclaration(st)) {
               const b = st.importClause?.namedBindings;
               if (b && ts.isNamedImports(b)) {
                  for (const e of b.elements)
                     reach((e.propertyName ?? e.name).text);
               } else if (
                  b &&
                  ts.isNamespaceImport(b) &&
                  homes.test(st.moduleSpecifier.getText(sf))
               ) {
                  const ns = b.name.text;
                  const text = sf.getFullText();
                  for (const name of Object.keys(owners)) {
                     if (new RegExp(`\\b${ns}\\.${name}\\b`).test(text))
                        reach(name);
                  }
               }
            }
            if (ts.isExportDeclaration(st) && st.moduleSpecifier) {
               const b = st.exportClause;
               if (b && ts.isNamedExports(b)) {
                  for (const e of b.elements)
                     reach((e.propertyName ?? e.name).text);
               } else if (!b && homes.test(st.moduleSpecifier.getText(sf))) {
                  for (const name of Object.keys(owners)) reach(name);
               }
            }
         }
         const visit = (n: ts.Node): void => {
            if (
               ts.isCallExpression(n) &&
               n.expression.kind === ts.SyntaxKind.ImportKeyword &&
               n.arguments[0] &&
               homes.test(n.arguments[0].getText(sf)) &&
               !Object.values(owners).includes(rel)
            ) {
               actual[`${rel}#import()`] = true;
            }
            ts.forEachChild(n, visit);
         };
         visit(sf);
      }
      const listed = lists.RATCHET_ADMISSION_IMPORTS as Record<string, string>;
      expectExact("admission imports", actual, listed);
      for (const step of Object.values(listed)) expect(step).toMatch(STEP);
   });

   it("the frozen gate-policy rows are read only by specs", () => {
      // Spec data: a module that read them would make the frozen list a
      // runtime input, editable without the security review.
      expect(
         frozenRowsImporters(walk(SRC_DIR).filter((f) => !isSpec(f))),
      ).toEqual([]);
   });

   it("kinds, tiers and legs are spelled out only in domain/vocabulary.ts", () => {
      const actual: Record<string, number> = {};
      for (const file of [
         ...mzFiles(),
         path.join(SRC_DIR, "materialization_metrics.ts"),
      ]) {
         if (srcRel(file) === "service/materialization/domain/vocabulary.ts")
            continue;
         const n = vocabularyRestatements(parse(file));
         if (n > 0) actual[srcRel(file)] = n;
      }
      expectCounts(
         "vocabulary restatements",
         actual,
         lists.RATCHET_VOCABULARY_UNIONS,
      );
   });

   it("the names the plan deleted outright stay deleted", () => {
      // docs/materialization-v2-plan.md, "Deleted outright" and its status
      // against code: each name deleted is gone from src/, or listed with the
      // step that deletes it. A name the status keeps for good (the router's
      // adapters, `FreshnessManifest`, `keyCheckCompilers`) is not here.
      const deleted = [
         "materialization_serve_transform",
         "StorageBindings",
         "BoundTable",
         "readCasts",
         "RoutedExtra",
         "routedAnswer",
         "explainDecline",
         "gateSwitches",
         "planSwitches",
         "PERSIST_LEG",
         "GateSwitches",
         "GATE_SWITCH_KEYS",
         "DEPLOYED_GATE_SWITCHES",
         "SERVING_GATE_CONTEXT",
         "databaseReadsKeepGates",
      ];
      const files = walk(SRC_DIR).filter((f) => !isSpec(f));
      const code = files.map((f) => codeLines(f).join("\n"));
      const actual: Record<string, true> = {};
      for (const name of deleted) {
         const word = new RegExp(`\\b${name}\\b`);
         if (
            files.some((f) => path.basename(f, ".ts") === name) ||
            code.some((text) => word.test(text))
         ) {
            actual[name] = true;
         }
      }
      const listed = lists.DELETED_NAMES_PENDING as Record<string, string>;
      expectExact("deleted names", actual, listed);
      for (const step of Object.values(listed)) expect(step).toMatch(STEP);
   });

   it("each pattern catches what it names, and only that", () => {
      expect(SWITCH_READ.test("if (getMaterializeEnabled()) {")).toBe(true);
      expect(SWITCH_READ.test("const enabled = switches.materialize;")).toBe(
         false,
      );
      expect(TIER_DECISION.test(`tier: d ? "storage" : "database",`)).toBe(
         true,
      );
      expect(TIER_DECISION.test(`x ? "database" : "storage"`)).toBe(true);
      expect(
         TIER_DECISION.test(`destinations && getPersistStorageMode() === "on"`),
      ).toBe(true);
      expect(TIER_DECISION.test(`tier: placement.tier,`)).toBe(false);
      expect(
         TIER_DECISION.test(`tier: d\n   ? "storage"\n   : "database",`),
      ).toBe(true);
      expect(
         TIER_DECISION.test(`destinationName && run.mode === "orchestrated"`),
      ).toBe(false);
      expect(TIER_DECISION.test(`destination && storageMode !== "off"`)).toBe(
         true,
      );
      expect(TABLE_IDENTITY.test("tableName.toLocaleLowerCase()")).toBe(true);
      expect(SERVE_IO.test("connection.runSQLStream(sql)")).toBe(true);
      expect(SERVE_IO.test("connection.runRawSQL(sql)")).toBe(true);
      expect(TABLE_IDENTITY.test("physicalTableName.toLowerCase()")).toBe(true);
      expect(TABLE_IDENTITY.test(`tableName.replace(/["\`]/g, "")`)).toBe(true);
      expect(TABLE_IDENTITY.test("`${conn}\\u0000${physicalTableName}`")).toBe(
         true,
      );
      expect(TABLE_IDENTITY.test("`${connection}:${table}`")).toBe(true);
      expect(TABLE_IDENTITY.test("c.name.toLowerCase()")).toBe(false);
      // Escaping a quote for SQL is not stripping it.
      expect(TABLE_IDENTITY.test(`tablePath.replace(/'/g, "''")`)).toBe(false);
      expect(STORED_TYPE_PATTERN.test("/^(DOUBLE|FLOAT)$/i.test(t)")).toBe(
         true,
      );
      expect(STORED_TYPE_PATTERN.test(`t === "DOUBLE"`)).toBe(false);
      expect(SERVE_IO.test("await connection.runSQL(sql)")).toBe(true);
      expect(SERVE_IO.test("connections.lookupConnection(name)")).toBe(true);
      const sf = (code: string) =>
         ts.createSourceFile("x.ts", code, ts.ScriptTarget.Latest, true);
      expect(
         vocabularyRestatements(
            sf(
               `type T = "persist" | "materialize";\nconst K = ["view", "query"] as const;`,
            ),
         ),
      ).toBe(2);
      expect(
         vocabularyRestatements(
            sf(
               `type T = Extract<Tier, "storage">;\ntype U = "database" | "other";\nconst one = ["view"] as const;`,
            ),
         ),
      ).toBe(0);
   });
});
