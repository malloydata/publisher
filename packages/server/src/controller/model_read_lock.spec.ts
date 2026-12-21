// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `GET …/models/{path}` withholds a source the caller cannot enter with
 * everything it shows: its entry in `sources` and `sourceInfos`, the named
 * queries over it, its `modelDef` and `modelInfo` entries (its SQL, its
 * fields, its gate), and a file text that names it. A source locked with
 * `#(authorize) false` is withheld from every caller, givens or not. An
 * admitted caller reads it as before.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import type { PackageLookup } from "../service/server_root/environment_ports";
import { Environment } from "../service/environment/environment";
import { fakeOf } from "../test_helpers/store_fakes";
import { writePackageFiles } from "../test_helpers/temp_package";
import { ModelController, type ModelReadInclude } from "./model.controller";

const BASE = `##! experimental.givens
#(secure)
given: ROLES :: string[]

#(authorize) false
source: people is duckdb.sql("select 'PEOPLE_SQL_MARKER' as person_marker")

#(authorize) 'admin' in $ROLES
source: payroll is duckdb.sql("select 'PAYROLL_SQL_MARKER' as marker, 100 as salary") extend {
  dimension: payroll_secret_dim is concat(marker, '_DIM')
}

query: payroll_q is payroll -> { select: salary }

source: open_src is duckdb.sql("select 1 as visible_col")
`;

/** A package whose file declares a source every caller is denied, beside an open one sharing its name as a field. */
const DENIED_ALL = `##! experimental.givens
#(secure)
given: ROLES :: string[]

#(authorize) false
source: vault is duckdb.sql("select 'VAULT_SQL_MARKER' as v")

#(authorize) 'admin' in $ROLES
source: payroll is duckdb.sql("select 100 as salary")

source: open_src is duckdb.sql("select 1 as payroll") extend {
  dimension: payroll_copy is payroll
}
`;

const FLAT = `##! experimental.givens
#(secure)
given: ROLES :: string[]

#(authorize) 'admin' in $ROLES
source: payroll is duckdb.sql("select 'PAYROLL_SQL_MARKER' as marker, 100 as salary") extend {
  dimension: payroll_secret_dim is concat(marker, '_DIM')
}

source: open_src is duckdb.sql("select 1 as visible_col")
`;

/**
 * A file that imports the gated `payroll` (so it is in scope, and locked for
 * an analyst) and never names it as a source: its own source has a field
 * named `payroll`.
 */
const OPEN_ONLY = `import "m.malloy"

source: other is duckdb.sql("select 1 as payroll") extend {
  dimension: payroll_copy is payroll
}
`;

/** What a denied caller's read must not contain, anywhere. */
const LOCKED = [
   "PEOPLE_SQL_MARKER",
   "person_marker",
   "PAYROLL_SQL_MARKER",
   "payroll_secret_dim",
   "'admin' in $ROLES",
   "payroll",
   "people",
];

let root: string;
let env: Environment;
let controller: ModelController;

beforeAll(async () => {
   root = await fs.realpath(
      await fs.mkdtemp(path.join(os.tmpdir(), "publisher-model-read-lock-")),
   );
   const envPath = path.join(root, "env");
   writePackageFiles(
      path.join(envPath, "pkg"),
      {
         "base.malloy": BASE,
         "index.malloy": `import "base.malloy"\nrun: payroll -> { group_by: payroll_secret_dim }\nrun: open_src -> { group_by: visible_col }\nexport { open_src, payroll, people, payroll_q }\n`,
      },
      { manifest: { name: "pkg" } },
   );
   // A package with no surface, whose one file declares a gated source.
   writePackageFiles(
      path.join(envPath, "flat"),
      { "m.malloy": FLAT },
      { manifest: { name: "flat" } },
   );
   writePackageFiles(
      path.join(envPath, "denied"),
      { "m.malloy": DENIED_ALL, "open.malloy": OPEN_ONLY },
      { manifest: { name: "denied" } },
   );
   env = await Environment.create("testEnv", envPath, []);
   await env.addPackage("pkg");
   await env.addPackage("flat");
   await env.addPackage("denied");
   controller = new ModelController(
      fakeOf<PackageLookup>({ getEnvironment: async () => env } as never),
   );
});

afterAll(async () => {
   await env?.closeAllConnections().catch(() => {});
   await fs.rm(root, { recursive: true, force: true }).catch(() => {});
});

const read = (
   modelPath: string,
   options: Parameters<ModelController["getModel"]>[3],
   packageName = "pkg",
) => controller.getModel("testEnv", packageName, modelPath, options);

function expectNoLocked(answer: unknown, locked: readonly string[]): void {
   const text = JSON.stringify(answer);
   for (const marker of locked) expect(text).not.toContain(marker);
}

describe("GET …/models/{path} for a caller a lock denies", () => {
   it("hides exactly what a full read hides when the read names its parts, and keeps the run over an open source", async () => {
      const analyst = { ROLES: ["analyst"] };
      const full = await read("index.malloy", { givens: analyst });
      const includes: ReadonlySet<ModelReadInclude>[] = [
         new Set(["modelInfo", "sourceInfos"]),
         new Set(["modelInfo"]),
         new Set(["sourceInfos", "content"]),
      ];
      for (const include of includes) {
         const answer = await read("index.malloy", {
            givens: analyst,
            include,
         });
         expect("modelDef" in answer).toBe(false);
         expect(answer.sources).toEqual(full.sources);
         expect(answer.queries).toEqual(full.queries);
         if (include.has("sourceInfos"))
            expect(answer.sourceInfos).toEqual(full.sourceInfos);
         if (include.has("modelInfo")) {
            // The same entries and the same run over open_src, read with no
            // modelDef in the response.
            expect(answer.modelInfo).toEqual(full.modelInfo);
            const info = JSON.parse(answer.modelInfo!) as {
               anonymous_queries: unknown[];
            };
            expect(info.anonymous_queries).toHaveLength(1);
         }
         expectNoLocked(answer, LOCKED);
      }
   });

   it("withholds the locked sources' schema, SQL and gate from modelDef and modelInfo", async () => {
      const answer = await read("index.malloy", {
         givens: { ROLES: ["analyst"] },
      });
      expect(answer.sources?.map((s) => s.name)).toEqual(["open_src"]);
      const modelDef = JSON.parse(
         (answer as { modelDef: string }).modelDef,
      ) as { contents: Record<string, unknown>; exports: string[] };
      expect(Object.keys(modelDef.contents)).toEqual(["open_src"]);
      expect(modelDef.exports).toEqual(["open_src"]);
      const modelInfo = JSON.parse(answer.modelInfo!) as {
         entries: { name: string }[];
      };
      expect(modelInfo.entries.map((e) => e.name)).toEqual(["open_src"]);
      expectNoLocked(answer, LOCKED);
   });

   it("withholds a top-level run over a locked source, and keeps one over an open source", async () => {
      const answer = await read("index.malloy", {
         givens: { ROLES: ["analyst"] },
      });
      const modelDef = JSON.parse(
         (answer as { modelDef: string }).modelDef,
      ) as {
         queryList: { structRef: string | { as?: string } }[];
         references: unknown[];
      };
      expect(
         modelDef.queryList.map((q) =>
            typeof q.structRef === "string" ? q.structRef : q.structRef.as,
         ),
      ).toEqual(["open_src"]);
      expect(modelDef.references).toEqual([]);
      const modelInfo = JSON.parse(answer.modelInfo!) as {
         anonymous_queries: unknown[];
      };
      expect(modelInfo.anonymous_queries).toHaveLength(1);
      expect(JSON.stringify(modelInfo.anonymous_queries)).toContain(
         "visible_col",
      );
      expectNoLocked(answer, LOCKED);
      // An admitted caller reads both runs.
      const admitted = await read("index.malloy", {
         givens: { ROLES: ["admin"] },
      });
      const admittedInfo = JSON.parse(admitted.modelInfo!) as {
         anonymous_queries: unknown[];
      };
      expect(admittedInfo.anonymous_queries).toHaveLength(2);
      expect(JSON.stringify(admitted)).toContain("payroll_secret_dim");
   });

   it("withholds a file text that names a locked source, even when hidden files are asked for", async () => {
      const inline = await read(
         "m.malloy",
         { givens: { ROLES: ["analyst"] } },
         "flat",
      );
      expect(inline.sourceText).toBeUndefined();
      expectNoLocked(inline, LOCKED);
      const hidden = await read("base.malloy", {
         givens: { ROLES: ["analyst"] },
         includeHiddenFilesAndSources: true,
      });
      expect(hidden.sourceText).toBeUndefined();
      expectNoLocked(hidden, LOCKED);
   });

   it("never lists a source locked with #(authorize) false, with no givens sent", async () => {
      const answer = await read("index.malloy", {});
      expect(answer.sources?.map((s) => s.name).sort()).toEqual([
         "open_src",
         "payroll",
      ]);
      expectNoLocked(answer, ["PEOPLE_SQL_MARKER", "person_marker"]);
      // The gated source is listed, as before: no givens decide nothing.
      expect(JSON.stringify(answer)).toContain("PAYROLL_SQL_MARKER");
   });
});

describe("GET …/models/{path} and the file's text", () => {
   it("keeps the text for an admitted caller of a file that declares a source every caller is denied", async () => {
      const answer = await read(
         "m.malloy",
         { givens: { ROLES: ["admin"] } },
         "denied",
      );
      expect(answer.sourceText).toBe(DENIED_ALL);
      // The denied-to-all source is still withheld from the compiled model.
      expect(answer.sources?.map((s) => s.name).sort()).toEqual([
         "open_src",
         "payroll",
      ]);
   });

   it("keeps the text when a field only shares a locked source's name", async () => {
      const answer = await read(
         "open.malloy",
         { givens: { ROLES: ["analyst"] } },
         "denied",
      );
      // The gated source is in scope, and withheld from this caller.
      expect(answer.sources?.map((x) => x.name)).toContain("other");
      expect(answer.sources?.map((x) => x.name)).not.toContain("payroll");
      expect(JSON.stringify(answer)).not.toContain("'admin' in $ROLES");
      // A field that only shares its name does not withhold the text.
      expect(answer.sourceText).toBe(OPEN_ONLY);
   });
});

describe("GET …/models/{path} for a caller a lock admits", () => {
   it("reads the gated source, and its file's text, as before", async () => {
      const answer = await read(
         "m.malloy",
         { givens: { ROLES: ["admin"] } },
         "flat",
      );
      const plain = await read("m.malloy", {}, "flat");
      // As a read that decides no lock answers it.
      expect(answer).toEqual(plain);
      expect(answer.sources?.map((s) => s.name).sort()).toEqual([
         "open_src",
         "payroll",
      ]);
      const text = JSON.stringify(answer);
      expect(text).toContain("PAYROLL_SQL_MARKER");
      expect(text).toContain("payroll_secret_dim");
      expect(answer.sourceText).toBe(FLAT);
   });
});
