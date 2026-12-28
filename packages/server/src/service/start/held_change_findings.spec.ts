// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a held version says of a table that changed in more than one way. */

import { afterEach, beforeEach, expect, it } from "bun:test";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer();
});
afterEach(() => stand.close());

it("tells each kind of change once, and whether a load or a later check found it", async () => {
   const { server } = stand;
   await server.publish({
      "m.malloy": "source: o is warehouse.table('orders')",
      "other.malloy": "source: c is warehouse.table('customers')",
   });
   for (const change of [
      "DROP region",
      "ALTER id TYPE VARCHAR",
      "ADD more INT",
   ]) {
      await server.warehouse.runSQL(`ALTER TABLE orders ${change}`);
   }
   const found = async () =>
      (await server.loaded()).getInputFindings().map((f) => ({
         code: f.code as string,
         severity: f.severity as string,
         phase: f.phase as string,
         columns: (f.detail?.columnsAdded ?? f.detail?.tableColumns) as unknown,
      }));
   const each = (phase: string) => [
      {
         code: "load-type-field-missing",
         severity: "error",
         phase,
         columns: ["region"],
      },
      {
         code: "load-type-field-mismatch",
         severity: "error",
         phase,
         columns: ["id"],
      },
      {
         code: "load-input-columns-added",
         severity: "info",
         phase,
         columns: ["more"],
      },
   ];
   await (await server.loaded()).checkInputs();
   expect(await found()).toEqual(each("query"));
   await stand.restart();
   await (await server.loaded()).checkInputs();
   expect(await found()).toEqual(each("load"));
});

it("says that nothing is served while each source is refused, and no longer once one is not", async () => {
   const { server } = stand;
   await server.publish({
      "m.malloy": "source: o is warehouse.table('orders')",
   });
   const found = async () => {
      const version = await server.loaded();
      await version.checkInputs();
      return version
         .getInputFindings()
         .map(({ code, phase }): unknown[] => [code, phase]);
   };
   const change = (sql: string) =>
      server.warehouse.runSQL(`ALTER TABLE orders ${sql}`);
   expect(await found()).toEqual([]);
   await change("RENAME id TO other");
   expect(await found()).toEqual([
      ["load-type-field-missing", "query"],
      ["load-input-columns-added", "query"],
      ["load-nothing-servable", "query"],
   ]);
   await change("RENAME other TO id");
   expect(await found()).toEqual([]);
});
