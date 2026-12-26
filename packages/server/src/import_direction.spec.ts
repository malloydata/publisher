// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

/**
 * Pins the layer import-direction lint rule (`publisher/import-direction`,
 * defined in eslint.config.mjs) two ways:
 *
 *  1. Fixtures: deliberately violating (and deliberately allowed) imports,
 *     linted as if they lived at a path under src/, prove each of R1-R20
 *     and H5 to H7 fires, and that type-only, non-relative and look-alike imports
 *     do not where the rule allows them.
 *  2. The allowlist is exact: linting the real tree with an EMPTY allowlist
 *     reports precisely the pairs IMPORT_DIRECTION_ALLOWLIST names. A new
 *     violation fails here (fix the import), and so does a stale entry whose
 *     import is gone (delete the entry; the list only shrinks).
 *
 * The config is read through ESLint itself, so this exercises the rule exactly
 * as `bun run lint` runs it.
 */

// No @types/eslint in the tree: type only the surface used here.
type LintMessage = {
   ruleId: string | null;
   message: string;
   fatal?: boolean;
};
type RuleEntry = [number | string, { allow: Record<string, string> }];
type FlatConfig = Record<string, unknown>;
type ResolvedConfig = {
   plugins?: Record<string, unknown>;
   languageOptions?: { parser?: unknown };
   rules?: Record<string, unknown>;
};
type ESLintInstance = {
   calculateConfigForFile(file: string): Promise<ResolvedConfig | undefined>;
   lintText(
      code: string,
      options: { filePath: string },
   ): Promise<{ messages: LintMessage[] }[]>;
};
type LinterInstance = {
   verify(code: string, config: FlatConfig[], filename: string): LintMessage[];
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

const RULE = "publisher/import-direction";
const SERVER_DIR = path.resolve(__dirname, "..");
const SRC_DIR = path.join(SERVER_DIR, "src");

let eslint: ESLintInstance;
let linter: LinterInstance;
let plugin: unknown;
let parser: unknown;
let allowlist: Record<string, string>;

/**
 * Lints `code` as if it lived at `srcRelative`. R21 (a module's public
 * files, module_public.mjs) keeps its own ratchet and fires on most synthetic
 * imports, so its messages are dropped unless `withR21` asks for them.
 */
function lint(
   srcRelative: string,
   code: string,
   allow: Record<string, string> = {},
   withR21 = false,
): string[] {
   return linter
      .verify(
         code,
         [
            {
               files: ["**/*.ts"],
               plugins: { publisher: plugin },
               languageOptions: { parser },
               rules: { [RULE]: ["error", { allow }] },
            },
         ],
         path.join(SRC_DIR, srcRelative),
      )
      .filter((m) => {
         // A parse error must not pass as "no violation". Other messages are
         // the real files' eslint-disable comments naming rules this one-rule
         // config does not load.
         expect(m.fatal ?? false).toBe(false);
         return m.ruleId === RULE;
      })
      .map((m) => m.message)
      .filter((m) => withR21 || !m.startsWith("Import direction R21:"));
}

function ruleIds(messages: string[]): string[] {
   return messages.map(
      (m) => /Import direction ((?:R|H)\d+)/.exec(m)?.[1] ?? m,
   );
}

beforeAll(async () => {
   const ESLint = await eslintApi.loadESLint({
      useFlatConfig: true,
      cwd: SERVER_DIR,
   });
   eslint = new ESLint({ cwd: SERVER_DIR });
   linter = new eslintApi.Linter({ configType: "flat", cwd: SERVER_DIR });
   const config = await eslint.calculateConfigForFile(
      path.join(SRC_DIR, "service", "package.ts"),
   );
   plugin = config?.plugins?.publisher;
   parser = config?.languageOptions?.parser;
   const entry = config?.rules?.[RULE] as RuleEntry | undefined;
   expect(plugin).toBeDefined();
   expect(entry).toBeDefined();
   allowlist = entry![1].allow;
});

describe("import-direction rule: fixtures", () => {
   it("R1: the domain may not import an adapter, by value or by type", () => {
      expect(
         ruleIds(lint("service/x.ts", `import { a } from "../mcp/tools/y";`)),
      ).toEqual(["R1"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `import type { C } from "../controller/c.controller";`,
            ),
         ),
      ).toEqual(["R1"]);
      expect(
         ruleIds(
            lint("service/entities/x.ts", `import { r } from "../../routes";`),
         ),
      ).toEqual(["R1"]);
      expect(
         ruleIds(lint("retrieval/search/x.ts", `import "../../mcp/server";`)),
      ).toEqual(["R1"]);
      expect(
         ruleIds(lint("service/x.ts", `export * from "../mcp/handler_utils";`)),
      ).toEqual(["R1"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `export { a } from "../mcp/handler_utils.js";`,
            ),
         ),
      ).toEqual(["R1"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `export async function f() { return import("../mcp/server"); }`,
            ),
         ),
      ).toEqual(["R1"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `export type T = import("../mcp/server").McpServer;`,
            ),
         ),
      ).toEqual(["R1"]);
      // The files that left service/ in the reorganisation are still domain.
      expect(
         ruleIds(
            lint(
               "usecases/x.ts",
               `import { a } from "../controller/c.controller";`,
            ),
         ),
      ).toEqual(["R1"]);
      expect(
         ruleIds(lint("duckdb_fatal.ts", `import { a } from "./mcp/server";`)),
      ).toEqual(["R1"]);
      expect(
         ruleIds(
            lint("http_retry.ts", `import type { R } from "./routes/api";`),
         ),
      ).toEqual(["R1"]);
   });

   it("R2: an MCP tool may import a controller's type, never its value", () => {
      expect(
         ruleIds(
            lint(
               "mcp/tools/x_tool.ts",
               `import { CompileController } from "../../controller/compile.controller";`,
            ),
         ),
      ).toEqual(["R2"]);
      expect(
         ruleIds(
            lint(
               "mcp/tools/x_tool.ts",
               `import { type A, B } from "../../controller/compile.controller";`,
            ),
         ),
      ).toEqual(["R2"]);
      expect(
         lint(
            "mcp/tools/x_tool.ts",
            `import type { CompileController } from "../../controller/compile.controller";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "mcp/tools/x_tool.ts",
            `import { type CompileController } from "../../controller/compile.controller";`,
         ),
      ).toEqual([]);
   });

   it("R3: governance may not import service/package/model.ts", () => {
      expect(
         ruleIds(
            lint(
               "service/governance/x.ts",
               `import { Model } from "../package/model";`,
            ),
         ),
      ).toEqual(["R3"]);
      expect(
         ruleIds(
            lint(
               "service/model/ir/x.ts",
               `import type { Model } from "../../package/model";`,
            ),
         ),
      ).toEqual(["R3"]);
      expect(
         lint(
            "service/governance/x.ts",
            `import { y } from "../model/model_policy";`,
         ),
      ).toEqual([]);
   });

   it("R4: the domain may not import the retrieval module, by value or by type", () => {
      expect(
         ruleIds(
            lint(
               "service/package.ts",
               `import { a } from "../retrieval/llm/chat_model_slot";`,
            ),
         ),
      ).toEqual(["R4"]);
      expect(
         ruleIds(
            lint(
               "service/entities/x.ts",
               `import type { T } from "../../retrieval/model/types";`,
            ),
         ),
      ).toEqual(["R4"]);
      expect(
         ruleIds(lint("service/x.ts", `export * from "../retrieval";`)),
      ).toEqual(["R4"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `export type T = import("../retrieval/config").RetrievalConfig;`,
            ),
         ),
      ).toEqual(["R4"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `export async function f() { return import("../retrieval/registry"); }`,
            ),
         ),
      ).toEqual(["R4"]);
      expect(
         ruleIds(
            lint("usecases/x.ts", `import { a } from "../retrieval/registry";`),
         ),
      ).toEqual(["R4"]);
      expect(
         ruleIds(
            lint(
               "duckdb_fatal.ts",
               `import type { T } from "./retrieval/service";`,
            ),
         ),
      ).toEqual(["R4"]);
      expect(
         ruleIds(
            lint("http_retry.ts", `import { r } from "./retrieval/registry";`),
         ),
      ).toEqual(["R4"]);
      // The other direction is the intended one.
      expect(
         lint(
            "retrieval/index/x.ts",
            `import { s } from "../../service/package_retrieval_settings";`,
         ),
      ).toEqual([]);
      // Look-alikes and layers outside service/ are not R4's business.
      expect(
         lint(
            "service/x.ts",
            `import { r } from "./retrieval_local";\nimport { c } from "../retrieval_config";`,
         ),
      ).toEqual([]);
      expect(
         lint("package_load/x.ts", `import { r } from "../retrieval/config";`),
      ).toEqual([]);
   });

   it("R5: materialization/domain/ imports only itself and api.ts", () => {
      const at = "service/materialization/domain/x.ts";
      expect(
         ruleIds(lint(at, `import { a } from "../plan/build_plan";`)),
      ).toEqual(["R5"]);
      expect(
         ruleIds(lint(at, `import type { M } from "../../model";`)),
      ).toEqual(["R5"]);
      expect(
         lint(
            at,
            `import { b } from "./freshness";\nimport type { components } from "../../../api";\nimport { Tag } from "@malloydata/malloy";`,
         ),
      ).toEqual([]);
   });

   it("R6: materialization/text/ imports only domain/, governance/ir and the text leaves", () => {
      const at = "service/materialization/text/x.ts";
      expect(
         ruleIds(lint(at, `import { s } from "../plan/source_map";`)),
      ).toEqual(["R6"]);
      expect(ruleIds(lint(at, `import { l } from "../../../logger";`))).toEqual(
         ["R6", "H5"],
      );
      expect(
         lint(
            at,
            [
               `import { a } from "./malloy_lexer";`,
               `import { b } from "../domain/types";`,
               `import { c } from "../../model/ir/source_graph";`,
               `import { d } from "../../core/malloy_text";`,
               `import { e } from "../../core/overlay_key";`,
               `import { f } from "../../core/annotations/annotation_reader";`,
            ].join("\n"),
         ),
      ).toEqual([]);
   });

   it("R11: materialization/reads/ imports only domain/, governance/ir and the read leaves", () => {
      const at = "service/materialization/reads/x.ts";
      expect(
         ruleIds(lint(at, `import { s } from "../serve/query_path";`)),
      ).toEqual(["R11"]);
      expect(
         ruleIds(lint(at, `import type { M } from "../text/source_map";`)),
      ).toEqual(["R11"]);
      expect(
         lint(
            at,
            [
               `import { a } from "./gate_paths";`,
               `import { b } from "../domain/types";`,
               `import { c } from "../../model/ir/prepared_query";`,
               `import { d } from "../../core/query_text";`,
               `import { e } from "../../governance/gate_classification";`,
            ].join("\n"),
         ),
      ).toEqual([]);
      // plan/ and serve/ both read through it.
      expect(
         lint(
            "service/materialization/plan/x.ts",
            `import { r } from "../reads/gate_reads";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/materialization/serve/x.ts",
            `import { r } from "../reads/gate_reads";`,
         ),
      ).toEqual([]);
   });

   it("R7 and R8: plan/, run/ and serve/ never import one another, by value or by type", () => {
      expect(
         ruleIds(
            lint(
               "service/materialization/plan/x.ts",
               `import type { T } from "../run/source_build";\nimport { m } from "../../package/model";`,
            ),
         ),
      ).toEqual(["R7", "R7"]);
      expect(
         ruleIds(
            lint(
               "service/materialization/run/x.ts",
               `import type { P } from "../plan/build_plan";\nimport { s } from "../serve/query_path";`,
            ),
         ),
      ).toEqual(["R8", "R8"]);
      expect(
         ruleIds(
            lint(
               "service/materialization/serve/x.ts",
               `import { r } from "../run/reclaimer";`,
            ),
         ),
      ).toEqual(["R8"]);
      // What they share may not reach a sibling either.
      expect(
         ruleIds(
            lint(
               "service/materialization/host.ts",
               `import type { P } from "./plan/build_plan";`,
            ),
         ),
      ).toEqual(["R8"]);
      // Within a layer, and down to the leaves, is the intended direction.
      expect(
         lint(
            "service/materialization/serve/x.ts",
            `import { a } from "./query_path";\nimport { b } from "../domain/types";\nimport { c } from "../text/source_map";`,
         ),
      ).toEqual([]);
   });

   it("R9: governance imports nothing of materialization but domain/", () => {
      expect(
         ruleIds(
            lint(
               "service/governance/x.ts",
               `import { s } from "../materialization/serve/query_path";`,
            ),
         ),
      ).toEqual(["R9", "R10"]);
      expect(
         lint(
            "service/governance/x.ts",
            `import type { T } from "../materialization/domain/types";`,
         ),
      ).toEqual([]);
   });

   it("R10: outside the module, only materialization/index.ts and domain/", () => {
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `import { P } from "./materialization/package_materialization";`,
            ),
         ),
      ).toEqual(["R10"]);
      expect(
         lint(
            "service/x.ts",
            `import { P } from "./materialization";\nimport { Q } from "./materialization/index";\nimport type { T } from "./materialization/domain/types";`,
         ),
      ).toEqual([]);
   });

   it("R10: service/extracts reads the annotation reader, and nothing else of plan/", () => {
      expect(
         lint(
            "service/extracts/x.ts",
            `import { readRoute, declares, storageOf } from "../materialization/plan/declaration";`,
         ),
      ).toEqual([]);
      // Only those three names: any other, or a namespace or default import,
      // or a re-export, is refused.
      for (const code of [
         `import { readRoute, tableOwnerOf } from "../materialization/plan/declaration";`,
         `import * as d from "../materialization/plan/declaration";`,
         `import d from "../materialization/plan/declaration";`,
         `export { readRoute } from "../materialization/plan/declaration";`,
      ]) {
         expect({
            code,
            ids: ruleIds(lint("service/extracts/x.ts", code)),
         }).toEqual({
            code,
            ids: ["R10"],
         });
      }
      expect(
         ruleIds(
            lint(
               "service/extracts/x.ts",
               `import { p } from "../materialization/plan/build_plan";`,
            ),
         ),
      ).toEqual(["R10"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `import { readRoute } from "./materialization/plan/declaration";`,
            ),
         ),
      ).toEqual(["R10"]);
   });

   it("R10's two exceptions are written down with their reasons", () => {
      const readme = fs
         .readFileSync(
            path.join(__dirname, "service/materialization/README.md"),
            "utf8",
         )
         .replace(/\s+/g, " ");
      expect(readme).toContain(
         "with two exceptions R10 names. First, `service/extracts` also imports the declaration reader, `plan/declaration.ts`",
      );
      expect(readme).toContain(
         "Through `index.ts` it would be an import cycle",
      );
      expect(readme).toContain(
         "Second, `service/compile/saves` imports `plan/stored_tables.ts`",
      );
   });

   it("R10: only the maker of saves imports the stored tables' planner", () => {
      const ids = (from: string, module: string) =>
         ruleIds(
            lint(from, `import { x } from "../../materialization/${module}";`),
         );
      expect(ids("service/compile/saves/x.ts", "plan/stored_tables")).toEqual(
         [],
      );
      expect(ids("service/compile/saves/x.ts", "plan/build_plan")).toEqual([
         "R10",
      ]);
      expect(ids("service/package/load/x.ts", "plan/stored_tables")).toEqual([
         "R10",
      ]);
   });

   it("R12: materialization imports only the listed extract modules", () => {
      expect(
         ruleIds(
            lint(
               "service/materialization/run/x.ts",
               `import { b } from "../../extracts/extract_binding";`,
            ),
         ),
      ).toEqual(["R12"]);
      expect(
         lint(
            "service/materialization/run/x.ts",
            `import { renameIdentifiers } from "../../extracts/extract_rename";\nimport type { T } from "../../extracts/extract_types";`,
         ),
      ).toEqual([]);
   });

   it("H5: logger and metrics only in run/, the facade and the query pipeline", () => {
      expect(
         ruleIds(
            lint(
               "service/materialization/serve/x.ts",
               `import { logger } from "../../../logger";\nimport { r } from "../../../materialization_metrics";`,
            ),
         ),
      ).toEqual(["H5", "H5"]);
      expect(
         lint(
            "service/materialization/run/x.ts",
            `import { logger } from "../../../logger";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/materialization/package_materialization.ts",
            `import { logger } from "../../logger";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/query_serving.ts",
            `import { logger } from "../logger";`,
         ),
      ).toEqual([]);
   });

   it("H7: run/ counts through run_telemetry.ts alone", () => {
      expect(
         ruleIds(
            lint(
               "service/materialization/run/x.ts",
               `import { recordKeyCheck } from "../../../materialization_metrics";`,
            ),
         ),
      ).toEqual(["H7"]);
      expect(
         lint(
            "service/materialization/run/x.ts",
            `import type { BuildTier } from "../../../materialization_metrics";\nimport { recordKeyCheck } from "./run_telemetry";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/materialization/run/run_telemetry.ts",
            `import { recordKeyCheck } from "../../../materialization_metrics";`,
         ),
      ).toEqual([]);
   });

   it("H6: plan/, serve/, domain/ and text/ never import config", () => {
      // domain/ and text/ are leaves, so their own rows fire too.
      for (const [layer, ids] of [
         ["plan", ["H6"]],
         ["serve", ["H6"]],
         ["domain", ["H6", "R5"]],
         ["text", ["H6", "R6"]],
      ] as const) {
         expect(
            ruleIds(
               lint(
                  `service/materialization/${layer}/x.ts`,
                  `import { getMaterializeEnabled } from "../../../config";`,
               ),
            ).sort(),
         ).toEqual([...ids]);
      }
      expect(
         lint(
            "service/materialization/run/x.ts",
            `import { getMaterializeEnabled } from "../../../config";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/materialization/package_materialization.ts",
            `import { getMaterializeEnabled } from "../../config";`,
         ),
      ).toEqual([]);
   });

   it("R15 (SD-R13): service/core imports only core, materialization/domain, settings, locks, deprecations, the hash primitives and root leaves", () => {
      const at = "service/core/x.ts";
      for (const code of [
         `import { p } from "../package";`,
         `import type { E } from "../environment_store";`,
         `import { s } from "../../storage/StorageManager";`,
         `import { m } from "../../boot/main_server";`,
         `import { r } from "../materialization/run/table_claims";`,
         `import { a } from "../address/stored_address";`,
      ]) {
         expect({ code, ids: ruleIds(lint(at, code)) }).toEqual({
            code,
            ids: expect.arrayContaining(["R15"]),
         });
      }
      expect(
         lint(
            at,
            [
               `import { a } from "./malloy_text";`,
               `import { b } from "../materialization/domain/types";`,
               `import { settings } from "../../settings/settings";`,
               `import { logger } from "../../logger";`,
               `import type { components } from "../../api";`,
               `import { Lock } from "../locks";`,
               `import { noteDeprecated } from "../../deprecations/registry";`,
               `import { sha256 } from "../address/digest";`,
            ].join("\n"),
         ),
      ).toEqual([]);
   });

   it("R16 (SD-R14): an adapter never imports service/environment, by value or by type", () => {
      for (const [at, code] of [
         [
            "controller/x.controller.ts",
            `import type { Environment } from "../service/environment";`,
         ],
         [
            "mcp/tools/x_tool.ts",
            `import { Environment } from "../../service/environment/environment";`,
         ],
         ["usecases/x.ts", `import { E } from "../service/environment";`],
         [
            "boot/server.ts",
            `import type { Environment } from "../service/environment";`,
         ],
         [
            "boot/main_server.ts",
            `import { E } from "../service/environment/environment";`,
         ],
      ]) {
         expect({ at, ids: ruleIds(lint(at, code)) }).toEqual({
            at,
            ids: ["R16"],
         });
      }
      expect(
         lint(
            "controller/x.controller.ts",
            `import type { EnvironmentView } from "../service/server_root/environment_ports";\nimport { s } from "../service/server_root/environment_store";`,
         ),
      ).toEqual([]);
   });

   it("R21: a module is imported through its public files", () => {
      // boot/ declares only server.ts public (module_public.mjs).
      expect(
         ruleIds(
            lint(
               "routes/x.ts",
               `import { l } from "../boot/listen";`,
               {},
               true,
            ),
         ),
      ).toEqual(["R21"]);
      expect(
         lint("routes/x.ts", `import { s } from "../boot/server";`, {}, true),
      ).toEqual([]);
      // An open library is public throughout.
      expect(
         lint(
            "routes/x.ts",
            `import { q } from "../service/core/quoting";`,
            {},
            true,
         ),
      ).toEqual([]);
   });

   it("R17 (SD-R15): materialization never imports versions/, by value or by type", () => {
      expect(
         ruleIds(
            lint(
               "service/materialization/run/x.ts",
               `import type { W } from "../../versions/materialization_scope";`,
            ),
         ),
      ).toEqual(["R17"]);
      expect(
         ruleIds(
            lint(
               "service/materialization/x.ts",
               `import { v } from "../versions/version_service";`,
            ),
         ),
      ).toEqual(["R17"]);
      // The other direction is not R17's business.
      expect(
         lint(
            "service/versions/x.ts",
            `import { m } from "../materialization";`,
         ),
      ).toEqual([]);
   });

   it("R18 (SD-R16): inside service/environment/, only environment.ts and package_node.ts compose", () => {
      expect(
         ruleIds(
            lint(
               "service/environment/version_slot.ts",
               `import type { P } from "./package_node";`,
            ),
         ),
      ).toEqual(["R18"]);
      expect(
         ruleIds(
            lint(
               "service/environment/inputs_coordinator.ts",
               `import { C } from "./connection_set";`,
            ),
         ),
      ).toEqual(["R18"]);
      expect(
         ruleIds(
            lint(
               "service/environment/binding/binding_coordinator.ts",
               `import { q } from "../plan_refresh_queue";`,
            ),
         ),
      ).toEqual(["R18"]);
      // The directory's index, by either spelling.
      expect(
         ruleIds(
            lint(
               "service/environment/version_slot.ts",
               `import { E } from ".";`,
            ),
         ),
      ).toEqual(["R18"]);
      expect(
         ruleIds(
            lint(
               "service/environment/inputs_coordinator.ts",
               `import { E } from "../environment";`,
            ),
         ),
      ).toEqual(["R18"]);
      // From outside, never a coordinator.
      expect(
         ruleIds(
            lint(
               "service/package/x.ts",
               `import { I } from "../environment/inputs_coordinator";`,
            ),
         ),
      ).toEqual(["R18"]);
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `import type { B } from "./environment/binding/binding_sources";`,
            ),
         ),
      ).toEqual(["R18"]);
      expect(
         lint(
            "service/package/x.ts",
            [
               `import { E } from "../environment";`,
               `import { F } from "../environment/environment";`,
               `import type { P } from "../environment/package_node";`,
               `import type { V } from "../environment/version_slot";`,
            ].join("\n"),
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/environment/inputs_coordinator.ts",
            `import type { VersionSlot } from "./version_slot";\nimport type { EnvironmentView } from "../environment_ports";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/environment/binding/binding_coordinator.ts",
            `import { s } from "./binding_sources";\nimport type { V } from "../version_slot";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/environment/package_node.ts",
            `import { C } from "./connection_set";\nimport { I } from "./inputs_coordinator";`,
         ),
      ).toEqual([]);
   });

   it("R20: the hash primitives import nothing from src/", () => {
      expect(
         ruleIds(
            lint(
               "service/address/digest.ts",
               `import { compareText } from "../../compare_text";`,
            ),
         ),
      ).toEqual(["R20"]);
      expect(
         ruleIds(
            lint(
               "service/address/digest.ts",
               `import type { components } from "../../api";`,
            ),
         ),
      ).toEqual(["R20"]);
      expect(
         lint(
            "service/address/digest.ts",
            `import { createHash } from "crypto";`,
         ),
      ).toEqual([]);
      expect(
         lint(
            "service/materialization/domain/x.ts",
            `import { sha256Hex } from "../../address/digest";`,
         ),
      ).toEqual([]);
   });

   it("R19 (SD-R17): only service/locks/ imports a mutex", () => {
      expect(
         ruleIds(lint("service/x.ts", `import { Mutex } from "async-mutex";`)),
      ).toEqual(["R19"]);
      expect(
         ruleIds(
            lint(
               "service/versions/x.ts",
               `import type { MutexInterface } from "async-mutex";`,
            ),
         ),
      ).toEqual(["R19"]);
      // A subpath is its package.
      expect(
         ruleIds(
            lint(
               "service/x.ts",
               `import { Mutex } from "async-mutex/lib/Mutex";`,
            ),
         ),
      ).toEqual(["R19"]);
      expect(
         lint("service/x.ts", `import { Mutex } from "async-mutex/lib/Mutex";`),
      ).toEqual([expect.stringContaining("(service/x.ts -> async-mutex)")]);
      expect(
         lint("service/locks/lock.ts", `import { Mutex } from "async-mutex";`),
      ).toEqual([]);
      // Anywhere in src/, not only service/.
      expect(
         ruleIds(lint("storage/x.ts", `import { Mutex } from "async-mutex";`)),
      ).toEqual(["R19"]);
      expect(
         ruleIds(lint("x.ts", `import { Semaphore } from "async-mutex";`)),
      ).toEqual(["R19"]);
      // Other packages are not R19's business.
      expect(
         lint("service/x.ts", `import { Tag } from "@malloydata/malloy";`),
      ).toEqual([]);
   });

   it("leaves look-alikes, packages and other layers alone", () => {
      expect(
         lint(
            "service/x.ts",
            [
               `import { a } from "../mcp_config";`,
               `import { b } from "./mcp/local";`,
               `import { c } from "@modelcontextprotocol/sdk/server/mcp.js";`,
               `import { d } from "../storage/DatabaseInterface";`,
            ].join("\n"),
         ),
      ).toEqual([]);
      // Adapters and the composition root may import anything.
      expect(
         lint(
            "routes/x.ts",
            `import { c } from "../controller/compile.controller";`,
         ),
      ).toEqual([]);
      expect(
         lint("main_server.ts", `import { m } from "./mcp/server";`),
      ).toEqual([]);
   });

   it("an allowlist entry excepts exactly its file pair", () => {
      const allow = {
         "service/package.ts -> mcp/skills/package_skills": "U2",
      };
      const code = [
         `import { a } from "../mcp/skills/package_skills";`,
         `import { b } from "../mcp/skills/build_skills_bundle";`,
      ].join("\n");
      expect(lint("service/package.ts", code, allow)).toEqual([
         expect.stringContaining(
            "(service/package.ts -> mcp/skills/build_skills_bundle)",
         ),
      ]);
      expect(lint("service/other.ts", code, allow)).toHaveLength(2);
   });

   it("is wired into the real config, which exempts specs", async () => {
      const code = `import { initializeMcpServer } from "../mcp/server";\nexport const x = initializeMcpServer;\n`;
      const [prod] = await eslint.lintText(code, {
         filePath: path.join(SRC_DIR, "service", "__fixture__.ts"),
      });
      expect(prod.messages.map((m) => m.ruleId)).toContain(RULE);
      const [spec] = await eslint.lintText(code, {
         filePath: path.join(SRC_DIR, "service", "__fixture__.spec.ts"),
      });
      expect(spec.messages.map((m) => m.ruleId)).not.toContain(RULE);
   });
});

function listTs(dir: string): string[] {
   return fs
      .readdirSync(dir, { recursive: true, encoding: "utf8" })
      .filter((f) => f.endsWith(".ts"))
      .map((f) => path.join(dir, f));
}

/**
 * The allowlist's size, by kind of tag: materialization's steps and the
 * server-domain phases (SD-P…). The exactness test below fails on a violation
 * no entry names, but a new violation added together with its entry would
 * pass it; this pin makes that a deliberate, reviewed change. Lower a count
 * when an entry goes; never raise it.
 */
const ALLOWLIST_SIZE = {
   materialization: 44,
   serverDomain: 8,
};

describe("import-direction allowlist", () => {
   it("only shrinks", () => {
      const tags = Object.values(allowlist);
      expect({
         materialization: tags.filter((t) => !t.startsWith("SD-")).length,
         serverDomain: tags.filter((t) => t.startsWith("SD-")).length,
      }).toEqual(ALLOWLIST_SIZE);
   });

   it("names exactly today's violations, each tagged with its slice", async () => {
      const found = new Set<string>();
      for (const file of listTs(SRC_DIR)) {
         const config = await eslint.calculateConfigForFile(file);
         if (!config?.rules?.[RULE]) continue; // exempt by the config
         for (const message of lint(
            path.relative(SRC_DIR, file),
            fs.readFileSync(file, "utf8"),
         )) {
            found.add(/\(([^()]+ -> [^()]+)\)$/.exec(message)![1]);
         }
      }
      const listed = Object.keys(allowlist).sort();
      const actual = [...found].sort();
      // Unlisted: a new violation. Fix the import; do not extend the list.
      expect(actual.filter((k) => !listed.includes(k))).toEqual([]);
      // Stale: the import is gone. Delete the entry.
      expect(listed.filter((k) => !actual.includes(k))).toEqual([]);
      for (const slice of Object.values(allowlist)) {
         // An architecture-plan slice, a materialization phase 5 step, or a
         // live server-domain phase (docs/design/server-domain.md, section
         // 5.2; SD-P2b, SD-P4 and SD-P9 are dropped, SD-Q11).
         expect(slice).toMatch(
            /^(U[1-4]|D[1-6]|V[1-5]|C[1-4]|L|R|2[a-r]|2g\.[1-4]|5|SD-P(1|1L|1b|2a|2c|3|5|6|7|8))$/,
         );
      }
   });
});

/**
 * No production module imports a test helper. A test helper can hold an
 * unguarded test seam (test_helpers/conformance reaches
 * `recordConnectionsAsForConformanceHarness`), so a production import of any
 * module under test_helpers/ could carry one into the server. Specs, test
 * helpers themselves and the package-load worker's test fixtures are exempt.
 * Matches static `from "…"`, `import("…")` and `require("…")`, resolved
 * against the importing file; build.ts checks the bundle for what a
 * specifier scan cannot see.
 */
describe("test_helpers import ratchet", () => {
   const SPECIFIER =
      /(?:\bfrom\s*|\bimport\s*\(\s*|\brequire\s*\(\s*|^\s*import\s+)["']([^"']+)["']/gm;
   const TEST_HELPERS = path.join(SRC_DIR, "test_helpers");
   const exempt = (rel: string) =>
      /\.spec\.tsx?$/.test(rel) ||
      rel.startsWith("test_helpers/") ||
      rel.startsWith("package_load/test_fixtures/");
   const importsTestHelpers = (file: string, code: string): string[] =>
      [...code.matchAll(SPECIFIER)]
         .map((m) => m[1])
         .filter((spec) => spec.startsWith("."))
         .filter((spec) => {
            const target = path.resolve(path.dirname(file), spec);
            return (
               target === TEST_HELPERS ||
               target.startsWith(TEST_HELPERS + path.sep)
            );
         });

   it("matches each import form, and only paths under test_helpers/", () => {
      const file = path.join(SRC_DIR, "service", "x.ts");
      const code = [
         `import { a } from "../test_helpers/conformance/package_runner";`,
         `const b = await import("../test_helpers/temp_package");`,
         `const c = require("../test_helpers");`,
         `import "../test_helpers/side_effect";`,
         `import { d } from "./test_helpers_lookalike";`,
         `import { e } from "../service/test_helpers";`,
         `import { f } from "test_helpers/not_relative";`,
      ].join("\n");
      expect(importsTestHelpers(file, code)).toEqual([
         "../test_helpers/conformance/package_runner",
         "../test_helpers/temp_package",
         "../test_helpers",
         "../test_helpers/side_effect",
      ]);
   });

   it("finds no production module that imports one", () => {
      const offenders: string[] = [];
      for (const file of listTs(SRC_DIR)) {
         const rel = path.relative(SRC_DIR, file).split(path.sep).join("/");
         if (exempt(rel)) continue;
         for (const spec of importsTestHelpers(
            file,
            fs.readFileSync(file, "utf8"),
         )) {
            offenders.push(`${rel} -> ${spec}`);
         }
      }
      expect(offenders).toEqual([]);
   });
});
