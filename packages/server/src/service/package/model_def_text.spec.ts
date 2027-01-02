import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import fs from "fs";
import os from "os";
import path from "path";
import sinon from "sinon";
import request from "supertest";
import { ModelController } from "../../controller/model.controller";
import { API_PREFIX, buildRouteApp } from "../../test_helpers/route_app";
import { isTooLargeToSerialize } from "../query/model_limits";
import { stringifyOrUndefined } from "./model";
import { modelFromFile } from "../../test_helpers/model_from_file";

describe("stringifyOrUndefined", () => {
   it("is JSON.stringify for a value the runtime can write", () => {
      const value = { a: [1, "two", null, { b: true }], c: "d" };
      expect(stringifyOrUndefined(value)).toBe(JSON.stringify(value));
   });

   it("is undefined when the runtime cannot build the text", () => {
      // The error JSON.stringify raises past the string length limit.
      const tooLong = {
         toJSON() {
            throw new RangeError("Invalid string length");
         },
      };
      expect(
         stringifyOrUndefined({ contents: { s: tooLong } }),
      ).toBeUndefined();
   });

   it("throws any other error, as JSON.stringify does", () => {
      expect(() => stringifyOrUndefined({ n: 1n })).toThrow(TypeError);
   });

   it("throws a stack overflow, which is nesting, not size", () => {
      const deep = {
         toJSON() {
            throw new RangeError("Maximum call stack size exceeded");
         },
      };
      expect(() => stringifyOrUndefined(deep)).toThrow(RangeError);
      expect(isTooLargeToSerialize(new RangeError("Out of memory"))).toBe(true);
   });
});

describe("a model whose modelDef is too large to write", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "model-def-text-"));
   let duckdb: DuckDBConnection;
   const tooLarge = {
      toJSON() {
         throw new RangeError("Invalid string length");
      },
   };

   /** A real compiled model whose served definition cannot be written. */
   const unwritableModel = async () => {
      const model = await modelFromFile({
         packageName: "pkg",
         packagePath: dir,
         modelPath: "m.malloy",
         connections: new Map<string, Connection>([["duckdb", duckdb]]),
      });
      // The definition the GET serves, as a layered model's comes out: one
      // the runtime cannot turn into a string.
      const built = sinon
         .stub(
            model as unknown as { publishedModelDef: () => unknown },
            "publishedModelDef",
         )
         .returns({ contents: { s: tooLarge } });
      return { model, built };
   };

   beforeAll(() => {
      fs.writeFileSync(
         path.join(dir, "m.malloy"),
         `source: s is duckdb.sql("select 1 as x")\n`,
      );
      duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   });
   afterAll(async () => {
      sinon.restore();
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("is read without modelDef, the rest whole, and is not built again", async () => {
      const { model, built } = await unwritableModel();
      const first = (await model.getModel()) as {
         modelDef?: unknown;
         sources?: { name?: string }[];
      };
      expect(first.modelDef).toBeUndefined();
      expect(first.sources?.map((s) => s.name)).toEqual(["s"]);
      await model.getModel();
      expect(built.callCount).toBe(1);
   });

   it("answers the model GET 200 without modelDef", async () => {
      const { model } = await unwritableModel();
      const store = {
         getEnvironment: async () => ({
            getPackage: async () => ({
               getModel: () => model,
               getModelFileText: async () => "",
               hiddenSources: async () => new Set(),
               importedModelPaths: () => [],
               isBuildPlanUnavailable: () => true,
            }),
         }),
      };
      const res = await request(
         buildRouteApp({
            modelController: new ModelController(store as never),
         }),
      ).get(`${API_PREFIX}/environments/env/packages/pkg/models/m.malloy`);
      expect(res.status).toBe(200);
      expect(res.body.modelDef).toBeUndefined();
      expect(res.body.sources.map((s: { name: string }) => s.name)).toEqual([
         "s",
      ]);
   });
});
