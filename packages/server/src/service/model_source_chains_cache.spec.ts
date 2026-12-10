// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A model's source chains (the path report's `notConsidered`) are read with
 * both lookups the cross-file walk takes: the declaration of a source, and
 * the compiled model of the file declaring it. A context that changes either
 * reads them again; one that changes neither keeps them.
 */
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   InMemoryURLReader,
   modelDefToModelInfo,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
import { materializationFixture } from "../test_helpers/materialization_fixture";
import { Model } from "./model";

const mz = materializationFixture();
afterAll(() => mz.close());

async function buildModel() {
   const duckdb = new DuckDBConnection("duckdb", ":memory:");
   const connMap = new Map<string, DuckDBConnection>([["duckdb", duckdb]]);
   const files = mz.servedCopy({
      "m.malloy": `source: base is duckdb.sql("SELECT 1 AS n")
source: ext is base extend { measure: c is count() }`,
   });
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(files.byUrl),
      connections: new FixedConnectionMap(connMap, "duckdb"),
   });
   const mm = runtime.loadModel(new URL(files.urlOf("m.malloy")), {
      importBaseURL: new URL(files.root),
   });
   // eslint-disable-next-line @typescript-eslint/no-explicit-any
   const modelDef = ((await mm.getModel()) as any)._modelDef;
   const model = new Model({
      packageName: "pkg",
      modelPath: "m.malloy",
      dataStyles: {},
      modelType: "model",
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      modelMaterializer: mm as any,
      modelDef,
      modelInfo: modelDefToModelInfo(modelDef),
   });
   return { model, dir: files.dir, connMap };
}

const chainsOf = (model: Model) =>
   (
      model as unknown as {
         sourceChains(): ReadonlyMap<string, readonly string[]>;
      }
   ).sourceChains();

describe("a model's source chains", () => {
   it("are read again when the declaring-model lookup changes, and kept when nothing does", async () => {
      const { model, dir, connMap } = await buildModel();
      const plans = {};
      const declarationOf = () => undefined;
      const walks = spyOn(model, "refinementChain");
      try {
         model.setServedCopyContext(dir, connMap, plans, declarationOf);
         const first = chainsOf(model);
         const walked = walks.mock.calls.length;
         expect(walked).toBeGreaterThan(0);

         // The same context again: the chains are kept.
         model.setServedCopyContext(dir, connMap, plans, declarationOf);
         expect(chainsOf(model)).toBe(first);
         expect(walks.mock.calls.length).toBe(walked);

         // Only the declaring-model lookup arrives: a chain may now reach a
         // base resolved in its declaring file, so they are read again.
         model.setServedCopyContext(
            dir,
            connMap,
            plans,
            declarationOf,
            () => undefined,
         );
         expect(chainsOf(model)).not.toBe(first);
         expect(walks.mock.calls.length).toBe(2 * walked);
      } finally {
         walks.mockRestore();
      }
   });
});
