// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

/**
 * Pins the module-state lint rule (`publisher/module-state`, defined in
 * eslint.config.mjs; docs/design/server-domain.md §1.2 and §2.2): fixtures
 * prove what it reports and what it leaves alone, and linting the real tree
 * with an EMPTY allowlist reports exactly what MODULE_STATE_ALLOWLIST names,
 * so new module state fails here and a stale entry does too. The config is
 * read through ESLint itself, as `bun run lint` runs it.
 */

// No @types/eslint in the tree: type only the surface used here.
type LintMessage = { ruleId: string | null; message: string; fatal?: boolean };
type ResolvedConfig = {
   plugins?: Record<string, unknown>;
   languageOptions?: { parser?: unknown };
   rules?: Record<string, unknown>;
};
type ESLintInstance = {
   calculateConfigForFile(file: string): Promise<ResolvedConfig | undefined>;
};
type LinterInstance = {
   verify(
      code: string,
      config: Record<string, unknown>[],
      filename: string,
   ): LintMessage[];
};
// eslint is CommonJS; require keeps tsc from asking for its declarations.
// eslint-disable-next-line @typescript-eslint/no-require-imports
const eslintApi = require("eslint") as {
   loadESLint(opts: {
      useFlatConfig: boolean;
      cwd: string;
   }): Promise<new (opts: { cwd: string }) => ESLintInstance>;
   Linter: new (opts: { configType: "flat"; cwd: string }) => LinterInstance;
};

const RULE = "publisher/module-state";
const SERVER_DIR = path.resolve(__dirname, "..");
const SRC_DIR = path.join(SERVER_DIR, "src");

let eslint: ESLintInstance;
let linter: LinterInstance;
let plugin: unknown;
let parser: unknown;
let allowlist: Record<string, string>;

beforeAll(async () => {
   const ESLint = await eslintApi.loadESLint({
      useFlatConfig: true,
      cwd: SERVER_DIR,
   });
   eslint = new ESLint({ cwd: SERVER_DIR });
   linter = new eslintApi.Linter({ configType: "flat", cwd: SERVER_DIR });
   const config = await eslint.calculateConfigForFile(
      path.join(SRC_DIR, "service", "environment", "environment.ts"),
   );
   plugin = config?.plugins?.publisher;
   parser = config?.languageOptions?.parser;
   const entry = config?.rules?.[RULE] as
      | [unknown, { allow: Record<string, string> }]
      | undefined;
   allowlist = entry?.[1].allow ?? {};
   expect(plugin).toBeDefined();
   expect(Object.keys(allowlist).length).toBeGreaterThan(0);
});

function lint(srcRelative: string, code: string): string[] {
   return linter
      .verify(
         code,
         [
            {
               files: ["**/*.ts"],
               plugins: { publisher: plugin },
               languageOptions: { parser },
               rules: { [RULE]: ["error", { allow: {} }] },
            },
         ],
         path.join(SRC_DIR, srcRelative),
      )
      .filter((m) => {
         // A parse error must not pass as "no state".
         expect(m.fatal ?? false).toBe(false);
         return m.ruleId === RULE;
      })
      .map((m) => /\(([^()]+ -> [^()]+)\)$/.exec(m.message)![1]);
}

describe("publisher/module-state", () => {
   it("reports an empty map or set, a lock, and a static field holding one", () => {
      expect(
         lint(
            "service/x.ts",
            [
               "const cache = new Map<string, number>();",
               "export const seen = new WeakSet<object>();",
               "let pending = new Set();",
               'const lock = new KeyedLock("tableName");',
               "class Holder { static readonly open = new Set<string>(); }",
               "const fromEmpty = new Map<string, number>([]);",
               "class Hidden { static #byName = new Map(); }",
               "class Hidden2 { static readonly #held = new WeakMap([]); }",
            ].join("\n"),
         ),
      ).toEqual([
         "service/x.ts -> cache",
         "service/x.ts -> seen",
         "service/x.ts -> pending",
         "service/x.ts -> lock",
         "service/x.ts -> Holder.open",
         "service/x.ts -> fromEmpty",
         "service/x.ts -> Hidden.#byName",
         "service/x.ts -> Hidden2.#held",
      ]);
   });

   it("leaves a table built from content, a local and an instance field alone", () => {
      expect(
         lint(
            "service/x.ts",
            [
               'const KINDS = new Set(["a", "b"]);',
               "const BY = new Map([[1, 2]]);",
               "function f() { const local = new Map(); return local; }",
               "class Holder { private readonly byName = new Map(); }",
               "class Holder2 { #byName = new Map([]); }",
            ].join("\n"),
         ),
      ).toEqual([]);
   });
});

function listTs(dir: string): string[] {
   return fs
      .readdirSync(dir, { recursive: true, encoding: "utf8" })
      .filter((f) => f.endsWith(".ts"))
      .map((f) => path.join(dir, f));
}

/**
 * The allowlist's size. The exactness test below fails on state no entry
 * names, but new state added together with its entry would pass it; this
 * pin makes that a deliberate, reviewed change. Lower it when an entry goes;
 * never raise it.
 */
const ALLOWLIST_SIZE = 191;

describe("the module-state allowlist", () => {
   it("only shrinks", () => {
      expect(Object.keys(allowlist).length).toBe(ALLOWLIST_SIZE);
   });

   it("names exactly today's module state, each tagged with its phase", async () => {
      const found = new Set<string>();
      for (const file of listTs(SRC_DIR)) {
         const config = await eslint.calculateConfigForFile(file);
         if (!config?.rules?.[RULE]) continue; // exempt by the config
         for (const key of lint(
            path.relative(SRC_DIR, file),
            fs.readFileSync(file, "utf8"),
         )) {
            found.add(key);
         }
      }
      const listed = Object.keys(allowlist).sort();
      const actual = [...found].sort();
      // Unlisted: new module state. Make it a field of its owner.
      expect(actual.filter((k) => !listed.includes(k))).toEqual([]);
      // Stale: the state is gone. Delete the entry.
      expect(listed.filter((k) => !actual.includes(k))).toEqual([]);
      for (const tag of Object.values(allowlist)) {
         expect(tag).toMatch(/^SD-(P7|P8|B5)$/);
      }
   });
});
