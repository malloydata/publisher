// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A wrapper whose own table does not compile in the served copy must cost only
// itself: that source steps back and answers live, and the copy is compiled
// again without it. Without that, one bad wrapper sends every stored source of
// the model live.
//
// The LIVE relation behind the fact is empty, so a wrapper answering with rows
// is provably reading the stored table, and one answering with none fell back.
import { unrecordedAudit } from "../governance/access_record";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   modelDefToModelInfo,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import type { Binding } from "../materialization/domain/binding";
import { compileURL } from "../core/compile_root";
import { Model } from "./model";
import { contractsOf } from "../../test_helpers/contract_fixture";
import { installSettings } from "../../test_helpers/settings_env";
import { recordModelCapabilities } from "../../test_helpers/string_capability";
import { QueryPrivileges } from "../query/model_query_request";

/** Puts back the settings the current test installed. */
let restoreSettings: (() => void) | undefined;

/** Install the default settings for this test, before its model is built. */
function useDefaultSettings(): void {
   restoreSettings?.();
   restoreSettings = installSettings({}).restore;
}

afterEach(() => {
   restoreSettings?.();
   restoreSettings = undefined;
});

/**
 * `good` reads only the fact, and `joined` also the fact's own join to a source
 * that nothing stores. `broken` has a table of its own, which holds the column
 * that it hides under another case: its `except:` does not compile over it.
 */
const MODEL = `##! experimental.persistence
source: other is duckdb.sql("SELECT 1 AS id, 'x' AS label")
source: raw is duckdb.sql("SELECT 0 AS id, 0 AS amount, '' AS note WHERE false")

#(materialize) name="mz_fact"
source: fact is raw -> { select: * } extend {
  join_one: j is other on id = j.id
}

source: good is fact -> { select: id, amount }
source: joined is fact -> { group_by: j.label; aggregate: n is count() }

#(materialize) name="mz_broken"
source: broken is raw extend { except: note }
`;

const STORED = `CREATE OR REPLACE TABLE mz_fact AS
   SELECT * FROM (VALUES (1, 10, 'a'), (1, 20, 'b')) AS t(id, amount, note);
CREATE OR REPLACE TABLE mz_broken AS
   SELECT id, amount, note AS "NOTE" FROM mz_fact`;

const BINDING: Binding = {
   kind: "persist",
   tier: "database",
   sourceName: "fact",
   connectionName: "duckdb",
   virtualHandle: "h_fact",
   tablePath: "mz_fact",
   schema: [
      { name: "id", type: "BIGINT" },
      { name: "amount", type: "BIGINT" },
      { name: "note", type: "VARCHAR" },
   ],
};
const BROKEN: Binding = {
   ...BINDING,
   sourceName: "broken",
   virtualHandle: "h_broken",
   tablePath: "mz_broken",
   schema: [
      { name: "id", type: "BIGINT" },
      { name: "amount", type: "BIGINT" },
      { name: "NOTE", type: "VARCHAR" },
   ],
};

let dir: string;
let modelUrl: URL;

beforeAll(async () => {
   // On disk rather than in memory only: a lift is carried as the author's
   // declaration text, which the serve path reads from the model file.
   dir = await fs.mkdtemp(path.join(os.tmpdir(), "lift-isolation-"));
   await fs.writeFile(path.join(dir, "m.malloy"), MODEL);
   modelUrl = compileURL("m.malloy");
});

afterAll(async () => {
   await fs.rm(dir, { recursive: true, force: true });
});

async function buildModel(): Promise<Model> {
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   await duckdb.runSQL(STORED);
   const connMap = new Map<string, DuckDBConnection>([["duckdb", duckdb]]);
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(new Map([[modelUrl.href, MODEL]])),
      connections: new FixedConnectionMap(connMap, "duckdb"),
   });
   const mm = runtime.loadModel(modelUrl);
   const compiled = await mm.getModel();
   // eslint-disable-next-line @typescript-eslint/no-explicit-any
   const modelDef = (compiled as any)._modelDef;
   const model = new Model({
      packageName: "pkg",
      modelPath: "m.malloy",
      dataStyles: {},
      modelType: "model",
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      modelMaterializer: mm as any,
      modelDef,
      givens: [],
      modelInfo: modelDefToModelInfo(modelDef),
   });
   model.setServedCopyContext(dir, connMap);
   await recordModelCapabilities(model);
   const bindings = [BINDING, BROKEN];
   model.setServeBindings(bindings, contractsOf(bindings));
   return model;
}

async function rows(model: Model, query: string): Promise<unknown[]> {
   const res = await model.runQuery(
      unrecordedAudit(),
      { query, filterParams: {} },
      QueryPrivileges.of({ bypassFilters: true }),
   );
   return res.compactResult as unknown as unknown[];
}

describe("a wrapper that does not compile costs only itself", () => {
   it("keeps serving its neighbours from the stored table, and answers live itself", async () => {
      useDefaultSettings();
      const model = await buildModel();

      // Two stored rows. Live is empty, so two rows means the wrapper was on
      // the copy; none means one bad sibling took it off.
      expect(
         await rows(model, "run: good -> { aggregate: s is amount.sum() }"),
      ).toEqual([{ s: 30 }]);
      expect(
         await rows(model, "run: joined -> { aggregate: t is n.sum() }"),
      ).toEqual([{ t: 2 }]);
      // The broken wrapper still answers: live, from the empty relation.
      expect(
         await rows(model, "run: broken -> { aggregate: n is count() }"),
      ).toEqual([{ n: 0 }]);
      expect(model.servedCopyProblems()).toEqual([
         expect.objectContaining({
            sourceName: "broken",
            reason: "reroot_not_compiled",
         }),
      ]);
   });
});
