// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   Runtime,
   type Connection,
   type LookupConnection,
   type SQLSourceDef,
   type TableSourceDef,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { GivenSchemas, type GivenInput } from "./given_schemas";
import {
   InputsNotWholeError,
   InputsRefusedError,
   ModelKeys,
} from "./model_keys";

const on = { connection: "wh", dialect: "postgres" };
const fields = [{ type: "string", name: "state" }] as TableSourceDef["fields"];
const ORDERS: GivenInput = {
   ...on,
   kind: "table",
   name: "shop.orders",
   schema: {
      type: "table",
      name: "wh:shop.orders",
      tablePath: "shop.orders",
      connection: "wh",
      dialect: "postgres",
      fields,
   },
};
const STATES: GivenInput = {
   ...on,
   kind: "sql",
   sql: "SELECT 'CA' AS state",
   schema: {
      type: "sql_select",
      name: "states",
      selectStr: "SELECT 'CA' AS state",
      connection: "wh",
      dialect: "postgres",
      fields,
   } as SQLSourceDef,
};
const TEXT = `source: orders is wh.table('shop.orders')
source: states is wh.sql("""SELECT 'CA' AS state""")`;

const compile =
   (text: string) => async (connections: LookupConnection<Connection>) =>
      (
         await new Runtime({
            connections,
            urlReader: { readURL: () => Promise.reject(new Error("no file")) },
         })
            .loadModel(text)
            .getModel()
      )._modelDef;

/** What the key of a text that names `wh` holds. */
const WH = new Set(["wh"]);

describe("a compile over a version's schemas", () => {
   it("fails when the inputs lack an SQL text the model reads", async () => {
      const given = new GivenSchemas([ORDERS], [{ name: "wh" }]);
      // The parse tells it too, so there is no key.
      const file = new URL("fixed://package/orders.malloy");
      const keys = new ModelKeys({
         inputs: given.inputs,
         connections: ["wh"],
         queriesLimited: false,
         compilerOutput: "one",
         urlOf: () => file,
         pathOf: () => undefined,
         textOf: async () => TEXT,
         stylesOf: async () => [],
         declaresUnbound: async () => false,
      });
      await expect(keys.ofFile("orders.malloy")).rejects.toThrow(
         `sql "SELECT 'CA' AS state" on "wh"`,
      );

      const make = given.over(compile(TEXT), WH);
      await expect(make).rejects.toBeInstanceOf(InputsNotWholeError);
      await expect(make).rejects.toThrow(`sql "SELECT 'CA' AS state" on "wh"`);
      // A failure is a save too, but not this one.
      await expect(
         given.over(
            (connections) =>
               compile(TEXT)(connections).catch(() => "a failure to save"),
            WH,
         ),
      ).rejects.toBeInstanceOf(InputsNotWholeError);
   });

   it("fails when the inputs lack a table or a connection", async () => {
      await expect(
         new GivenSchemas([STATES], [{ name: "wh" }]).over(compile(TEXT), WH),
      ).rejects.toThrow('table "shop.orders" on "wh"');
      await expect(
         new GivenSchemas([], [{ name: "wh" }]).over(compile(TEXT), WH),
      ).rejects.toThrow('the dialect of "wh"');
   });

   it("gives the model of a whole list, and lets no compile write to it", async () => {
      const given = new GivenSchemas([ORDERS, STATES], [{ name: "wh" }]);
      const before = JSON.stringify([ORDERS, STATES]);
      expect(await given.over(compile(TEXT), WH)).toHaveProperty(
         "contents.orders",
      );
      expect(JSON.stringify([ORDERS, STATES])).toBe(before);
   });

   it("gives the failure of a text that names no connection of the version", async () => {
      const failed = new GivenSchemas([], []).over(compile(TEXT), WH);
      await expect(failed).rejects.not.toBeInstanceOf(InputsNotWholeError);
   });

   it("fails when an input could not be read", async () => {
      const given = new GivenSchemas(
         [ORDERS, { ...STATES, schema: null, refused: "it is gone" }],
         [{ name: "wh" }],
      );
      const failed = given.over(compile(TEXT), WH);
      await expect(failed).rejects.not.toBeInstanceOf(InputsNotWholeError);
      await expect(failed).rejects.toBeInstanceOf(InputsRefusedError);
      // A failure that a compile made of it is no failure of the text.
      const made = given.over(
         (c) => compile(TEXT)(c).catch(() => "a failure"),
         WH,
      );
      await expect(made).rejects.toBeInstanceOf(InputsRefusedError);
   });

   it("keeps the reason out of what the keys are made from", () => {
      const of = (refused: string) =>
         JSON.stringify(
            new GivenSchemas([{ ...STATES, schema: null, refused }], []).inputs,
         );
      expect(of("one")).toBe(of("two"));
   });
});
