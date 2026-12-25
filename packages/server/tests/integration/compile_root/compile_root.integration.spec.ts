// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * Where a package is placed on disk is no part of what it compiles to, and
 * nobody outside the server can tell.
 *
 * One package's files, published as two versions in two environments, so in
 * four folders:
 *
 *  - each copy compiles to the same models;
 *  - its stored tables keep the addresses they have had;
 *  - every answer that names a file names it in the version's own folder, and
 *    a `sourceID` in that form, sent back by a host, still finds its source;
 *  - an import still reads the package's own file by its absolute path, and
 *    is still refused when it leaves the package.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { pathToFileURL } from "url";
import {
   parseEnvironmentName,
   parsePackageName,
} from "../../../src/service/core/identity";
import type { Package } from "../../../src/service/package/package";
import { writePackageFiles } from "../../../src/test_helpers/temp_package";
import { IMPORT_OUTSIDE_PACKAGE_MESSAGE } from "../../../src/utils";
import { bootedServers, bootMainServer } from "../../harness/main_server";
import {
   deleteLeftoverEnvironment,
   RestE2EEnv,
   startRestE2E,
} from "../../harness/rest_e2e";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

const ENVIRONMENTS = ["compile-root-a", "compile-root-b"];
const VERSIONS = ["1.0.0", "2.0.0"];
const PACKAGE = "placed";

const DATA = { "data/orders.csv": "id,amount,category\n1,10,A\n2,5,B\n" };

/** Every kind of stored table, one of each across an import, and one refused. */
const MODELS = {
   "shared/base.malloy": `source: raw is duckdb.table("data/orders.csv")

#(materialize)
source: orders is raw -> {
  group_by: id, category
  aggregate: total is amount.sum()
}
`,
   "model.malloy": `import "shared/base.malloy"

#(materialize)
source: by_category is orders -> { group_by: category; aggregate: n is count() }

source: rolled is orders extend {
  #(rollup) grain=["category"]
  measure: revenue is total.sum()
  #(materialize)
  view: top is { group_by: category; aggregate: revenue }
}
`,
   // Two sources at one address: only a sourceID tells them apart.
   "twins.malloy": `#(materialize)
source: twin_a is duckdb.table("data/orders.csv") -> { group_by: amount }

#(materialize)
source: twin_b is duckdb.table("data/orders.csv") -> { group_by: amount }
`,
   // A stored source its file does not export is refused.
   "sealed.malloy": `#(materialize)
source: hidden is duckdb.table("data/orders.csv") -> { group_by: amount }
source: shown is hidden extend { measure: c is count() }
export { shown }
`,
};

/** One published copy: where it is, and the package the server holds. */
interface Copy {
   environment: string;
   version: string;
   folder: string;
   pkg: Package;
}

/** Each planned table's address in the second environment, as 0.30.0 gives it. */
const ADDRESSES = {
   by_category:
      "4495deb120e966050b49a85a360cb3b45b4f63d871320d16de1187db9a8c8e34",
   orders: "215ae3bfcfad227c77b16acd188de814b70909d9390f0e1f54e6f47fcce040ed",
   rolled__rollup__category__24f4f68c:
      "47f56cc9b04b5cf4b2c18c74261693f6ee742f9be79aaa85fd253792a609a1f9",
   rolled__top__view:
      "46149274344404bc0559f122580361e8338348aadb1ee2a459271683b56bf2be",
   twin_a: "d63363a9dbfec68b2ff4bafcec541091532b9914f8613660df88dd87b11cdc6e",
   twin_b: "d63363a9dbfec68b2ff4bafcec541091532b9914f8613660df88dd87b11cdc6e",
};
/** The table Publisher names for each; the twins share one. */
const TABLES = {
   by_category: "placed__model__by_category__p518d37c8",
   orders: "placed__base__orders__p7eb28faf",
   rolled__rollup__category__24f4f68c:
      "placed__model__rolled_by_category__p80f820e3",
   rolled__top__view: "placed__model__rolled_top__pbc12212a",
   twin_a: "placed__twins__twin_a__p97551bce",
};

const copies: Copy[] = [];
let env: (RestE2EEnv & { stop(): Promise<void> }) | undefined;
let root = "";

const api = (copy: Pick<Copy, "environment">) =>
   `${env!.baseUrl}/api/v0/environments/${copy.environment}/packages/${PACKAGE}`;

const post = (url: string, body: unknown) =>
   fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
   });

async function answered<T>(res: Response, status = 200): Promise<T> {
   const text = await res.text();
   expect([res.status, text]).toEqual([status, text]);
   return JSON.parse(text) as T;
}

/** `file`'s URL in the folder `copy` is served from. */
const urlIn = (copy: Copy, file: string) =>
   pathToFileURL(path.join(copy.folder, file)).href;

interface Problem {
   code?: string;
   message?: string;
   data?: { url?: string; message?: string };
}

/** The problems of `source` compiled as `copy`'s model.malloy. */
async function problemsOf(copy: Copy, source: string): Promise<Problem[]> {
   const answer = await answered<{ problems?: Problem[] }>(
      await post(
         `${api(copy)}/models/model.malloy/compile?versionId=${copy.version}`,
         {
            source,
            scope: "file",
         },
      ),
   );
   return answer.problems ?? [];
}

interface PlannedSource {
   name: string;
   sourceID: string;
   sourceEntityId: string;
}

/** `copy`'s build plan, as the API answers it. */
const planOf = async (copy: Pick<Copy, "environment" | "version">) =>
   answered<{
      sources: Record<string, PlannedSource>;
      refusedSources: Record<string, { name: string; sourceID: string }>;
   }>(await fetch(`${api(copy)}/build-plan?versionId=${copy.version}`));

interface Run {
   status: string;
   targets?: { physicalTableName: string; entry?: { sourceName?: string } }[];
}

/** A run of `copy`'s builds, once it has built them. */
async function runOf(
   copy: Pick<Copy, "environment" | "version">,
   request: object,
): Promise<Run> {
   const runs = `${api(copy)}/materializations`;
   const { id } = await answered<{ id: string }>(
      await post(runs, { ...request, versionId: copy.version }),
      201,
   );
   const run = await pollFor(
      async () => (await (await fetch(`${runs}/${id}`)).json()) as Run,
      (r) => TERMINAL_STATUSES.includes(r.status),
      `run ${id} never settled`,
      60_000,
   );
   expect(run.status).toBe("MANIFEST_FILE_READY");
   return run;
}

/** The table `run` built for each source. */
const tablesOf = (run: Run) =>
   Object.fromEntries(
      (run.targets ?? []).map((t) => [
         t.entry?.sourceName,
         t.physicalTableName,
      ]),
   );

beforeAll(async () => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "compile-root-")),
   );
   env = await startRestE2E();
   const { environmentStore } = await bootMainServer();
   for (const environment of ENVIRONMENTS) {
      await deleteLeftoverEnvironment(env.baseUrl, environment);
      await answered(
         await post(`${env.baseUrl}/api/v0/environments`, {
            name: environment,
            packages: [],
            connections: [],
         }),
      );
      for (const version of VERSIONS) {
         const location = path.join(root, environment, version);
         writePackageFiles(
            location,
            { ...MODELS, ...DATA },
            {
               manifest: { name: PACKAGE, version },
            },
         );
         await answered(
            await post(
               `${env.baseUrl}/api/v0/environments/${environment}/packages`,
               { name: PACKAGE, location },
            ),
         );
         const held = await environmentStore.getEnvironment(
            parseEnvironmentName(environment),
         );
         const pkg = held.peekVersion(parsePackageName(PACKAGE), version);
         if (!pkg) throw new Error(`${environment} ${version} is not loaded`);
         copies.push({
            environment,
            version,
            folder: pkg.getPackagePath(),
            pkg,
         });
      }
   }
}, 180_000);

afterAll(async () => {
   if (env) {
      for (const environment of ENVIRONMENTS) {
         await deleteLeftoverEnvironment(env.baseUrl, environment);
      }
      await env.stop();
   }
   fs.rmSync(root, { recursive: true, force: true });
});

/**
 * Each model as `copy` compiled it, as text, by its path. Malloy gives a
 * query source a random name on every compile, so each is numbered instead, in
 * the order it is met.
 */
function compiled(copy: Copy): Record<string, string> {
   const numbered = (text: string) => {
      const names = new Map<string, string>();
      return text.replace(/QuerySource-[0-9a-f-]{36}/g, (name) => {
         if (!names.has(name)) names.set(name, `QuerySource-${names.size}`);
         return names.get(name)!;
      });
   };
   return Object.fromEntries(
      Object.keys(MODELS).map((modelPath) => {
         const modelDef = copy.pkg.getModel(modelPath)?.getModelDef();
         if (!modelDef) throw new Error(`${modelPath} has no compiled model`);
         return [modelPath, numbered(JSON.stringify(modelDef))];
      }),
   );
}

describe("what one package's files compile to", () => {
   it("differs between folders and versions in nothing but the folder's name", () => {
      expect(new Set(copies.map((c) => c.folder)).size).toBe(4);
      const [first, ...others] = copies.map((copy) =>
         Object.values(compiled(copy)).map((text) =>
            text.replaceAll(pathToFileURL(copy.folder).href, "<folder>"),
         ),
      );
      for (const other of others) expect(other).toEqual(first);
   });

   it("is the same in every folder and version", () => {
      const [first, ...others] = copies.map(compiled);
      for (const [i, other] of others.entries()) {
         const { environment, version } = copies[i + 1];
         const differ = Object.keys(MODELS).filter(
            (modelPath) => other[modelPath] !== first[modelPath],
         );
         // The names only: the models themselves are too long to print.
         expect({ environment, version, differ }).toEqual({
            environment,
            version,
            differ: [],
         });
      }
   });
});

describe("the addresses of stored tables", () => {
   it("are the ones they have had, and so are the tables' names, whatever the version", async () => {
      // A changed value here means every built table is built again.
      for (const copy of copies.slice(2)) {
         const plan = await planOf(copy);
         expect(
            Object.fromEntries(
               Object.values(plan.sources).map((s) => [
                  s.name,
                  s.sourceEntityId,
               ]),
            ),
         ).toEqual(ADDRESSES);
      }
      // Publisher names the tables only for the latest version.
      const run = await runOf(copies[3], {});
      expect(tablesOf(run)).toEqual(TABLES);
   }, 180_000);
});

describe("a file in an answer", () => {
   /** Every file URL in `answer`, once each. */
   const fileURLsIn = (answer: string) => [
      ...new Set(answer.match(/file:\/\/[^"'\\\s]*/g) ?? []),
   ];

   it("is named in the version's own folder, in a model and in a build plan", async () => {
      for (const copy of copies) {
         for (const [route, named] of [
            ["models/model.malloy", ["model.malloy", "shared/base.malloy"]],
            [
               "build-plan",
               [
                  "model.malloy",
                  "model.malloy.persist-view.malloy",
                  "model.malloy.preaggregate.malloy",
                  "sealed.malloy",
                  "shared/base.malloy",
                  "twins.malloy",
               ],
            ],
         ] as const) {
            const res = await fetch(
               `${api(copy)}/${route}?versionId=${copy.version}`,
            );
            const text = await res.text();
            expect(res.status).toBe(200);
            expect(fileURLsIn(text).sort()).toEqual(
               named.map((file) => urlIn(copy, file)).sort(),
            );
         }
      }
   });

   it("is the sourceID a build plan has always given", async () => {
      const [copy] = copies;
      const plan = await planOf(copy);
      for (const [entries, expected] of [
         [
            plan.sources,
            [
               `orders@${urlIn(copy, "shared/base.malloy")}`,
               `by_category@${urlIn(copy, "model.malloy")}`,
               `twin_a@${urlIn(copy, "twins.malloy")}`,
               `twin_b@${urlIn(copy, "twins.malloy")}`,
            ],
         ],
         [plan.refusedSources, [`hidden@${urlIn(copy, "sealed.malloy")}`]],
      ] as const) {
         expect(Object.keys(entries)).toEqual(
            expect.arrayContaining([...expected]),
         );
         for (const [key, entry] of Object.entries(entries)) {
            expect(entry.sourceID).toBe(key);
         }
      }
   });

   it("is named in the version's own folder in a compile problem, over REST and MCP", async () => {
      const [copy] = copies;
      const missing = 'import "shared/nope.malloy"\n';
      const [problem] = await problemsOf(copy, missing);
      expect(problem.data?.url).toBe(urlIn(copy, "shared/nope.malloy"));
      expect(problem.data?.message).toContain(
         path.join(copy.folder, "shared", "nope.malloy"),
      );
      expect(problem.message).toContain("'shared/nope.malloy'");
      expect(problem.message).not.toContain(copy.folder);

      const { mcp } = await bootedServers();
      const { port } = mcp!.address() as { port: number };
      const res = await fetch(`http://127.0.0.1:${port}/mcp`, {
         method: "POST",
         headers: {
            "content-type": "application/json",
            accept: "application/json, text/event-stream",
         },
         body: JSON.stringify({
            jsonrpc: "2.0",
            id: 1,
            method: "tools/call",
            params: {
               name: "compile_model",
               arguments: {
                  environmentName: copy.environment,
                  packageName: PACKAGE,
                  modelPath: "model.malloy",
                  source: missing,
                  scope: "file",
               },
            },
         }),
      });
      const text = await res.text();
      expect(text).toContain("shared/nope.malloy");
      // An agent is told the package's own name for the file, and no other.
      expect(text).not.toContain("file://");
      expect(text).not.toContain(copy.folder);
   });
});

describe("a sourceID a host sends back", () => {
   it("finds its source, where the address alone could not", async () => {
      for (const copy of copies.slice(0, 2)) {
         const { sources } = await planOf(copy);
         const twins = ["twin_a", "twin_b"].map((name) => {
            const sourceID = `${name}@${urlIn(copy, "twins.malloy")}`;
            return {
               sourceID,
               sourceEntityId: sources[sourceID].sourceEntityId,
               materializedTableId: `mt-${name}`,
               generation: 1,
               physicalTableName: `built_${name}`,
               realization: "COPY",
            };
         });
         expect(twins[0].sourceEntityId).toBe(twins[1].sourceEntityId);
         const run = await runOf(copy, {
            buildInstructions: { sources: twins },
         });
         expect(tablesOf(run)).toEqual({
            twin_a: "built_twin_a",
            twin_b: "built_twin_b",
         });
      }
   }, 180_000);
});

describe("an import", () => {
   const importing = (spelled: string) =>
      `import "${spelled.replaceAll("\\", "\\\\")}"\nsource: s is orders\n`;

   it("reads the package's own file by its absolute path, or by its folder's own name", async () => {
      for (const copy of copies) {
         const own = pathToFileURL(
            path.join(copy.folder, "shared", "base.malloy"),
         );
         for (const spelled of [
            own.pathname,
            own.href,
            `../${path.basename(copy.folder)}/shared/base.malloy`,
         ]) {
            expect([
               spelled,
               await problemsOf(copy, importing(spelled)),
            ]).toEqual([spelled, []]);
         }
      }
   });

   it("by the package's own folder is warned of, and does not find what is stored there", async () => {
      // A second URL for one file: warned of at publish and at load, and
      // never a wrong answer.
      const environment = ENVIRONMENTS[0];
      const version = "3.0.0";
      const location = path.join(root, environment, version);
      writePackageFiles(
         location,
         {
            ...MODELS,
            ...DATA,
            "model.malloy": MODELS["model.malloy"].replace(
               "shared/base.malloy",
               `../${version}/shared/base.malloy`,
            ),
         },
         { manifest: { name: PACKAGE, version } },
      );
      interface Warned {
         warnings?: { code?: string; model?: string; message?: string }[];
      }
      const publish = await answered<Warned>(
         await post(
            `${env!.baseUrl}/api/v0/environments/${environment}/packages`,
            { name: PACKAGE, location },
         ),
      );
      const loaded = await answered<Warned>(
         await fetch(`${api({ environment })}?versionId=${version}`),
      );
      for (const { warnings } of [publish, loaded]) {
         const own = (warnings ?? []).filter(
            (w) => w.code === "import-by-own-folder",
         );
         expect(own.map((w) => w.model)).toEqual(["model.malloy"]);
         expect(own[0].message).toEndWith('Write import "shared/base.malloy"');
         // Each stored thing left unbuilt has a warning of its own too.
         expect((warnings ?? []).map((w) => w.code)).toEqual(
            expect.arrayContaining([
               "materialize-view-not-built",
               "rollup-not-built",
            ]),
         );
      }
      const copy = { environment, version };
      const plan = await planOf(copy);
      const plain = await planOf(copies[0]);
      const addresses = (of: typeof plan, unbuilt: string[] = []) =>
         Object.values(of.sources)
            .filter((s) => !unbuilt.includes(s.name))
            .map((s) => [s.name, s.sourceEntityId])
            .sort();
      const unbuilt = [
         "rolled__rollup__category__24f4f68c",
         "rolled__top__view",
      ];
      expect(addresses(plan)).toEqual(addresses(plain, unbuilt));
      expect(
         Object.values(plan.refusedSources)
            .map((s) => s.name)
            .sort(),
      ).toEqual(["hidden", ...unbuilt]);
      await runOf(copy, {});
      for (const [query, servedFrom, rows] of [
         [
            "run: by_category -> { select: * }",
            "database",
            [
               { category: "A", n: 1 },
               { category: "B", n: 1 },
            ],
         ],
         [
            "run: orders -> { select: * }",
            null,
            [
               { category: "A", id: 1, total: 10 },
               { category: "B", id: 2, total: 5 },
            ],
         ],
         [
            "run: rolled -> top",
            null,
            [
               { category: "A", revenue: 10 },
               { category: "B", revenue: 5 },
            ],
         ],
      ] as const) {
         const answer = await answered<{ result: string; servedFrom: unknown }>(
            await post(`${api(copy)}/models/model.malloy/query`, {
               query,
               compactJson: true,
               versionId: version,
            }),
         );
         expect([query, answer.servedFrom]).toEqual([query, servedFrom]);
         expect(JSON.parse(answer.result)).toEqual(rows);
      }
   }, 180_000);

   it("is refused when it climbs out of the package, however it is spelled", async () => {
      const [copy, sibling] = copies;
      const up = "../".repeat(40);
      for (const [spelled, target] of [
         ["../base.malloy", "../base.malloy"],
         ["%2e%2e/base.malloy", "../base.malloy"],
         [".%2E/shared/../base.malloy", "../base.malloy"],
         ["..\\base.malloy", "../base.malloy"],
         ["shared\\..\\%2e%2e\\base.malloy", "../base.malloy"],
         // Another version's file, which is there.
         [
            `../${path.basename(sibling.folder)}/shared/base.malloy`,
            `../${path.basename(sibling.folder)}/shared/base.malloy`,
         ],
      ]) {
         const [problem] = await problemsOf(copy, importing(spelled));
         expect([spelled, problem?.data]).toEqual([
            spelled,
            {
               message: IMPORT_OUTSIDE_PACKAGE_MESSAGE,
               url: urlIn(copy, target),
            },
         ]);
      }
      // Past the top of the disk, which a URL stops at: never back inside.
      for (const spelled of [
         `${up}shared/base.malloy`,
         `${up}model.malloy`,
         `${"%2e%2e/".repeat(40)}shared/base.malloy`,
         `${"..\\".repeat(40)}shared\\base.malloy`,
      ]) {
         const [problem] = await problemsOf(copy, importing(spelled));
         expect([spelled, problem?.data?.message]).toEqual([
            spelled,
            IMPORT_OUTSIDE_PACKAGE_MESSAGE,
         ]);
      }
      // An encoded separator separates nothing: no such file, in or out.
      for (const spelled of ["..%2fbase.malloy", "..%5Cbase.malloy"]) {
         const problems = await problemsOf(copy, importing(spelled));
         expect([spelled, problems[0]?.code]).toEqual([
            spelled,
            "import-error",
         ]);
      }
   });
});
